package adapter

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	cockerrors "github.com/cockroachdb/errors"
	"github.com/tidwall/redcon"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type xreadRequest struct {
	block    time.Duration
	hasBlock bool
	count    int
	keys     [][]byte
	afterIDs []string
}

type xreadOptions struct {
	block        time.Duration
	hasBlock     bool
	count        int
	streamsIndex int
}

type xreadResult struct {
	key     []byte
	entries []redisStreamEntry
}

type xaddRequest struct {
	// maxLen is -1 when no MAXLEN clause was given, 0 for explicit MAXLEN 0,
	// or a positive value for MAXLEN <n>.
	maxLen int
	id     string
	fields []string
}

func parseXAddMaxLen(args [][]byte) (int, int, error) {
	argIndex := redisPairWidth
	if len(args) < 5 || !strings.EqualFold(string(args[argIndex]), "MAXLEN") {
		return -1, argIndex, nil
	}

	argIndex++
	if argIndex < len(args) && string(args[argIndex]) == "~" {
		argIndex++
	}
	if argIndex >= len(args) {
		return 0, 0, errors.New("ERR syntax error")
	}

	maxLen, err := strconv.Atoi(string(args[argIndex]))
	if err != nil || maxLen < 0 {
		return 0, 0, errors.New("ERR syntax error")
	}
	return maxLen, argIndex + 1, nil
}

func parseXAddFields(args [][]byte, argIndex int) ([]string, error) {
	if argIndex >= len(args) {
		return nil, errors.New("ERR syntax error")
	}
	if (len(args)-argIndex)%redisPairWidth != 0 {
		return nil, errors.New("ERR wrong number of arguments for 'XADD' command")
	}

	fields := make([]string, 0, len(args)-argIndex)
	for _, arg := range args[argIndex:] {
		fields = append(fields, string(arg))
	}
	return fields, nil
}

func parseXAddRequest(args [][]byte) (xaddRequest, error) {
	maxLen, argIndex, err := parseXAddMaxLen(args)
	if err != nil {
		return xaddRequest{}, err
	}
	if argIndex >= len(args) {
		return xaddRequest{}, errors.New("ERR syntax error")
	}
	fields, err := parseXAddFields(args, argIndex+1)
	if err != nil {
		return xaddRequest{}, err
	}
	return xaddRequest{maxLen: maxLen, id: string(args[argIndex]), fields: fields}, nil
}

// nextXAddID computes the ID the next XADD should assign.
//
// hasLast reports whether the stream currently tracks a "last" ID (i.e. at
// least one XADD has ever succeeded). last{Ms,Seq} must be the highest ID
// the stream has ever seen — not merely the current tail — so that XADD '*'
// stays strictly monotonic even after XTRIM removes the current tail.
func nextXAddID(hasLast bool, lastMs, lastSeq uint64, requested string) (string, error) {
	if requested != "*" {
		requestedID, requestedValid := tryParseRedisStreamID(requested)
		if !requestedValid {
			return "", errors.New("ERR Invalid stream ID specified as stream command argument")
		}
		// Redis rejects IDs <= 0-0 unconditionally; a stream entry with
		// ID "0-0" is unreachable via XREAD ... 0 (which means "after 0-0").
		if requestedID.ms == 0 && requestedID.seq == 0 {
			return "", errors.New("ERR The ID specified in XADD must be greater than 0-0")
		}
		if hasLast && compareStreamIDs(requestedID.ms, requestedID.seq, lastMs, lastSeq) <= 0 {
			return "", errors.New("ERR The ID specified in XADD is equal or smaller than the target stream top item")
		}
		return requested, nil
	}
	return autoXAddID(safeUnixMilliToUint64(time.Now().UnixMilli()), hasLast, lastMs, lastSeq)
}

// autoXAddID resolves XADD '*' to a concrete stream ID given a wall-clock
// nowMs. Pulled out of nextXAddID so the auto-ID branch is testable
// without depending on time.Now() — the only un-injectable dependency is
// already isolated in the caller.
//
// Two corner cases the caller cannot rely on the wall clock to avoid:
//
//   - nowMs == 0 on a fresh stream (!hasLast). A naive "<nowMs>-0" reply
//     yields "0-0", which Redis explicitly rejects as a stream ID and
//     which XREAD ... 0 would treat as the empty after-marker. Bump the
//     seq to 1 so the first auto-generated entry is "0-1" — strictly
//     greater than 0-0 and reachable via XREAD ... 0. (This case fires
//     only when safeUnixMilliToUint64 clamped a pre-epoch clock to 0;
//     under any sane clock, nowMs is well above 0.)
//
//   - nowMs <= lastMs. Advance past lastMs/lastSeq via bumpStreamID so
//     the stream stays strictly monotonic even across a backwards clock
//     step or a corrupted meta where lastMs is far in the future.
func autoXAddID(nowMs uint64, hasLast bool, lastMs, lastSeq uint64) (string, error) {
	if !hasLast || nowMs > lastMs {
		seq := uint64(0)
		if nowMs == 0 {
			seq = 1
		}
		return strconv.FormatUint(nowMs, 10) + "-" + strconv.FormatUint(seq, 10), nil
	}
	// Either nowMs == lastMs (same millisecond), or lastMs is in the future
	// (monotonic guarantee across a backwards clock step or a corrupted
	// meta). Advance past lastMs-lastSeq via bumpStreamID; if the ID space
	// is exhausted, surface an error rather than wrap to 0.
	ms, seq, err := bumpStreamID(lastMs, lastSeq)
	if err != nil {
		return "", err
	}
	return strconv.FormatUint(ms, 10) + "-" + strconv.FormatUint(seq, 10), nil
}

// safeUnixMilliToUint64 returns ms as uint64, clamping any negative value
// (caused by a system clock set before the Unix epoch) to 0. Without this
// clamp, a direct uint64 cast of a negative int64 would yield a value
// near math.MaxUint64, which would then make nextXAddID's "future-ms"
// branch chase that pathological value forever — effectively wedging
// every subsequent XADD '*' on the stream until the clock recovers.
// The lastMs/lastSeq monotonic guarantee carries the stream forward
// from there via bumpStreamID.
func safeUnixMilliToUint64(ms int64) uint64 {
	if ms < 0 {
		return 0
	}
	return uint64(ms) //nolint:gosec // negative values handled above
}

// bumpStreamID returns the strictly-greater successor of (ms, seq) within
// the uint64-uint64 stream ID space. Bumps seq; on seq overflow carries
// to ms+1, seq=0; on ms overflow returns an error (no representable
// successor) instead of wrapping to 0-0, which would produce a duplicate
// or non-monotonic ID.
func bumpStreamID(ms, seq uint64) (uint64, uint64, error) {
	switch {
	case seq < ^uint64(0):
		return ms, seq + 1, nil
	case ms < ^uint64(0):
		return ms + 1, 0, nil
	default:
		return 0, 0, errors.New("ERR The stream has exhausted the ID space")
	}
}

func compareStreamIDs(lms, lseq, rms, rseq uint64) int {
	switch {
	case lms < rms:
		return -1
	case lms > rms:
		return 1
	case lseq < rseq:
		return -1
	case lseq > rseq:
		return 1
	default:
		return 0
	}
}

func (r *RedisServer) xadd(conn redcon.Conn, cmd redcon.Command) {
	if !r.requireRequestContext(conn) {
		return
	}

	if r.proxyToLeader(conn, cmd, cmd.Args[1]) {
		return
	}
	req, err := parseXAddRequest(cmd.Args)
	if err != nil {
		writeRedisError(conn, err)
		return
	}

	ctx, cancel := context.WithTimeout(r.handlerContext(conn),
		redisDispatchTimeout)
	defer cancel()
	var id string
	if r.onePhaseTxnDedup {
		id, err = r.xaddTxnWithDedup(ctx, cmd.Args[1], req)
	} else {
		err = r.retryRedisWrite(ctx, func() error {
			id, err = r.xaddTxn(ctx, cmd.Args[1], req)
			return err
		})
	}
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	conn.WriteBulkString(id)
}

func (r *RedisServer) xaddTxn(ctx context.Context, key []byte, req xaddRequest) (string, error) {
	prepared, err := r.prepareXAdd(ctx, key, req)
	if err != nil {
		return "", err
	}
	return prepared.id, r.dispatchAndSignalStreamWithReadTimestamp(ctx, true, prepared.readTimestamp, prepared.elems, prepared.readKeys, key)
}

// preparedXAdd is one XADD attempt: the stream ID, the snapshot it was
// resolved at, and the exact write and read sets.
type preparedXAdd struct {
	id            string
	readTimestamp kv.ReadTimestamp
	elems         []*kv.Elem[kv.OP]
	readKeys      [][]byte
}

// prepareXAdd fixes one XADD attempt's stream ID and exact write set at a
// single read snapshot. The dedup path retains this result across retries so a
// forwarded ambiguous conflict cannot resolve "*" again and append a second
// entry after the first attempt already landed.
func (r *RedisServer) prepareXAdd(
	ctx context.Context,
	key []byte,
	req xaddRequest,
) (preparedXAdd, error) {
	readTimestamp, readTS, typ, legacyCleanup, meta, metaFound, err := r.prepareXAddBase(ctx, key)
	if err != nil {
		return preparedXAdd{}, err
	}

	id, parsedID, err := resolveXAddID(meta, metaFound, req.id)
	if err != nil {
		return preparedXAdd{}, err
	}

	if err := xaddEnforceMaxWideColumn(key, meta.Length, req.maxLen); err != nil {
		return preparedXAdd{}, err
	}

	entryValue, err := marshalStreamEntry(newRedisStreamEntry(id, req.fields))
	if err != nil {
		return preparedXAdd{}, err
	}

	// Capacity hint covers: stream cleanup Dels + one entry Put + one meta
	// Put + the trim Dels. Cleanup is usually at most one legacy Del, but can
	// include existing wide-column stream rows when XADD recreates an expired
	// stream before the sweeper has physically removed it.
	const xaddFixedElemCount = 2
	elems := make([]*kv.Elem[kv.OP], 0,
		len(legacyCleanup)+xaddFixedElemCount+estimateXAddTrimCount(req.maxLen, meta.Length))
	elems = append(elems, legacyCleanup...)
	elems = append(elems, &kv.Elem[kv.OP]{
		Op:    kv.Put,
		Key:   store.StreamEntryKey(key, parsedID.ms, parsedID.seq),
		Value: entryValue,
	})

	nextMeta, trim, err := r.xaddTrimIfNeeded(ctx, key, readTS, req.maxLen, meta)
	if err != nil {
		return preparedXAdd{}, err
	}
	elems = append(elems, trim...)
	elems = appendMaxLenZeroSelfDel(elems, req.maxLen, key, parsedID)
	if req.maxLen == 0 {
		nextMeta.TrimmedMs, nextMeta.TrimmedSeq = parsedID.ms, parsedID.seq
	}

	nextMeta.LastMs = parsedID.ms
	nextMeta.LastSeq = parsedID.seq
	metaBytes, err := store.MarshalStreamMeta(nextMeta)
	if err != nil {
		return preparedXAdd{}, cockerrors.WithStack(err)
	}
	elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Put, Key: store.StreamMetaKey(key), Value: metaBytes})
	createFences, readKeys := redisAbsentKeyCreateGuard(key, typ)
	elems = append(elems, createFences...)

	return preparedXAdd{id: id, readTimestamp: readTimestamp, elems: elems, readKeys: readKeys}, nil
}

// prepareXAddBase fixes an XADD attempt's snapshot and returns the key's
// logical type at it (redisTypeNone or redisTypeStream) with the stream state
// the append builds on.
func (r *RedisServer) prepareXAddBase(
	ctx context.Context,
	key []byte,
) (kv.ReadTimestamp, uint64, redisValueType, []*kv.Elem[kv.OP], store.StreamMeta, bool, error) {
	readTimestamp, err := r.xaddReadTimestamp(ctx, key)
	if err != nil {
		return kv.ReadTimestamp{}, 0, redisTypeNone, nil, store.StreamMeta{}, false, err
	}
	readTS := readTimestamp.Timestamp()
	typ, err := r.streamTypeForXAdd(ctx, key, readTS)
	if err != nil {
		return kv.ReadTimestamp{}, 0, redisTypeNone, nil, store.StreamMeta{}, false, err
	}
	legacyCleanup, meta, metaFound, err := r.streamWriteBase(ctx, key, readTS)
	if err != nil {
		return kv.ReadTimestamp{}, 0, redisTypeNone, nil, store.StreamMeta{}, false, err
	}
	legacyCleanup, meta, metaFound, err = r.streamCleanupForExpiredRecreate(
		ctx, key, readTS, typ, legacyCleanup, meta, metaFound)
	if err != nil {
		return kv.ReadTimestamp{}, 0, redisTypeNone, nil, store.StreamMeta{}, false, err
	}
	return readTimestamp, readTS, typ, legacyCleanup, meta, metaFound, nil
}

// reusableXAdd captures the exact ID, write set and read set from an XADD
// attempt. A retry carries commitTS as PrevCommitTS so the FSM can no-op when
// that attempt already landed instead of resolving "*" against newer stream
// metadata and appending a duplicate entry. The read set travels with it so a
// reuse of an absent-key create still conflicts with a concurrent create of
// another type.
type reusableXAdd struct {
	elems         []*kv.Elem[kv.OP]
	attemptID     []byte
	readKeys      [][]byte
	readTimestamp kv.ReadTimestamp
	startTS       uint64
	commitTS      uint64
	probeKey      []byte
	observedRoute redisReadFenceRouteVersion
	id            string
}

// xaddTxnWithDedup retries XADD only through exact write-set reuse. This is the
// opt-in counterpart to retryRedisWrite's fail-closed treatment of raw wire
// errors: the retained write set and PrevCommitTS permit a proven conflict
// retry, but a lost Forward response remains unknown.
func (r *RedisServer) xaddTxnWithDedup(ctx context.Context, key []byte, req xaddRequest) (string, error) {
	var id string
	var pending *reusableXAdd
	err := r.retryRedisWrite(ctx, func() error {
		if pending != nil {
			nextID, drop, reuseErr := r.dispatchXAddReuse(ctx, key, pending)
			if drop {
				pending = nil
			}
			if reuseErr != nil {
				return reuseErr
			}
			id = nextID
			return nil
		}

		nextID, next, firstErr := r.firstXAddAttempt(ctx, key, req)
		if next != nil {
			pending = next
		}
		if firstErr != nil {
			return firstErr
		}
		id = nextID
		return nil
	})
	return id, err
}

func (r *RedisServer) firstXAddAttempt(
	ctx context.Context,
	key []byte,
	req xaddRequest,
) (string, *reusableXAdd, error) {
	routeVersion := r.redisReadFenceRouteVersion()
	prepared, err := r.prepareXAdd(ctx, key, req)
	if err != nil {
		return "", nil, err
	}
	readTS := prepared.readTimestamp.Timestamp()
	startTS := normalizeStartTS(readTS)
	commitTS, err := r.nextCommitTSAfter(ctx, startTS, "redis xadd first-attempt: allocate commitTS")
	if err != nil {
		return "", nil, cockerrors.WithStack(err)
	}
	if err := r.ensureRedisReadFenceRouteStable(routeVersion); err != nil {
		return "", nil, err
	}
	attemptCtx := prepared.readTimestamp.WithDispatchVoucher(ctx)
	attemptID, dispErr := r.dispatchInitialAttempt(attemptCtx, &kv.OperationGroup[kv.OP]{
		IsTxn: true,

		StartTS:              startTS,
		CommitTS:             commitTS,
		ReadKeys:             prepared.readKeys,
		Elems:                prepared.elems,
		ObservedRouteVersion: routeVersion.attemptRouteVersion(),
	})
	if dispErr == nil {
		r.streamWaiters.Signal(key)
		return prepared.id, nil, nil
	}

	// The exact ID and write set permit retry only after the KV boundary has
	// returned a typed, proven conflict.
	dispErr = normalizeRetryableRedisTxnErr(dispErr)
	if len(attemptID) == 0 || !shouldPreserveRedisTxnAttempt(dispErr) {
		return "", nil, cockerrors.WithStack(dispErr)
	}
	return "", &reusableXAdd{
		elems:         prepared.elems,
		attemptID:     attemptID,
		readKeys:      prepared.readKeys,
		readTimestamp: prepared.readTimestamp,
		startTS:       startTS,
		commitTS:      commitTS,
		probeKey:      kv.PrimaryKeyForElems(prepared.elems),
		observedRoute: routeVersion,
		id:            prepared.id,
	}, cockerrors.WithStack(dispErr)
}

// dispatchXAddReuse re-dispatches one captured XADD write set. A conflict on
// the fresh commitTS is probed before pending is dropped: if the apply landed,
// returning success is the only outcome that avoids appending the same logical
// request again; if it did not land, a fresh snapshot may safely recompute.
func (r *RedisServer) dispatchXAddReuse(
	ctx context.Context,
	key []byte,
	pending *reusableXAdd,
) (id string, drop bool, err error) {
	if err := r.ensureXAddReuseReady(ctx, pending); err != nil {
		return "", false, err
	}
	commitTS, allocErr := r.nextCommitTSAfter(ctx, pending.startTS, "redis xadd reuse: allocate commitTS")
	if allocErr != nil {
		return "", false, cockerrors.WithStack(allocErr)
	}
	attemptCtx := pending.readTimestamp.WithDispatchVoucher(ctx)
	_, dispErr := kv.DispatchWithReadTimestamp(attemptCtx, r.coordinator, &kv.OperationGroup[kv.OP]{
		IsTxn:                true,
		TxnAttemptID:         pending.attemptID,
		StartTS:              pending.startTS,
		CommitTS:             commitTS,
		PrevCommitTS:         pending.commitTS,
		ReadKeys:             pending.readKeys,
		Elems:                pending.elems,
		ObservedRouteVersion: pending.observedRoute.attemptRouteVersion(),
	})
	if dispErr == nil {
		r.streamWaiters.Signal(key)
		return pending.id, false, nil
	}

	dispErr = normalizeRetryableRedisTxnErr(dispErr)
	if errors.Is(dispErr, kv.ErrTransactionOutcomeUnknown) {
		return "", false, dispErr
	}
	if errors.Is(dispErr, store.ErrWriteConflict) {
		landed, probeErr := r.confirmRedisReuse(ctx, pending.elems, pending.attemptID, commitTS, pending.observedRoute.attemptRouteVersion())
		if routeErr := r.ensureRedisReadFenceRouteStable(pending.observedRoute); routeErr != nil {
			return "", false, errors.Join(kv.ErrTransactionOutcomeUnknown, routeErr)
		}
		if probeErr != nil {
			// Whether this reuse applied is unknowable. Fail closed rather than
			// recompute and risk a duplicate append.
			return "", false, cockerrors.Wrap(probeErr, "redis xadd reuse: self-conflict probe")
		}
		if landed {
			pending.commitTS = commitTS
			r.streamWaiters.Signal(key)
			return pending.id, false, nil
		}
		return "", true, cockerrors.WithStack(dispErr)
	}
	if shouldPreserveRedisTxnAttempt(dispErr) {
		// A lock response did not apply, but carrying the fresh commitTS keeps
		// the retry correct if a future retryable transport shape is added.
		pending.commitTS = commitTS
	}
	return "", false, cockerrors.WithStack(dispErr)
}

func (r *RedisServer) ensureXAddReuseReady(ctx context.Context, pending *reusableXAdd) error {
	if err := r.ensureRedisReadFenceRouteStable(pending.observedRoute); err != nil {
		return errors.Join(kv.ErrTransactionOutcomeUnknown, err)
	}
	return r.requireTxnAttemptCapability(ctx, pending.probeKey)
}

func redisTTLMillisExpired(ttlMs uint64) bool {
	return ttlMs != 0 && !redisTimeFromMillis(ttlMs).After(time.Now())
}

func (r *RedisServer) streamCleanupForExpiredRecreate(
	ctx context.Context,
	key []byte,
	readTS uint64,
	typ redisValueType,
	cleanup []*kv.Elem[kv.OP],
	meta store.StreamMeta,
	metaFound bool,
) ([]*kv.Elem[kv.OP], store.StreamMeta, bool, error) {
	if typ != redisTypeNone || !metaFound || !redisTTLMillisExpired(meta.ExpireAt) {
		return cleanup, meta, metaFound, nil
	}
	cleanup, err := r.deleteStreamWideColumnElems(ctx, key, readTS)
	if err != nil {
		return nil, store.StreamMeta{}, false, err
	}
	cleanup = append(cleanup, &kv.Elem[kv.OP]{Op: kv.Del, Key: redisTTLKey(key)})
	return cleanup, store.StreamMeta{}, false, nil
}

func (r *RedisServer) xaddReadTimestamp(ctx context.Context, key []byte) (kv.ReadTimestamp, error) {
	readTimestamp, err := r.beginCollectionWriteTimestamp(ctx, key,
		redisTxnReadFenceRanges(key),
		"redis xadd: begin read timestamp")
	if err != nil {
		return kv.ReadTimestamp{}, cockerrors.WithStack(err)
	}
	readTS := readTimestamp.Timestamp()
	typ, err := r.keyTypeAtExpect(ctx, key, readTS, redisTypeStream)
	if err != nil {
		return kv.ReadTimestamp{}, err
	}
	if typ != redisTypeNone && typ != redisTypeStream {
		return kv.ReadTimestamp{}, wrongTypeError()
	}
	return readTimestamp, nil
}

func (r *RedisServer) dispatchAndSignalStreamWithReadTimestamp(
	ctx context.Context,
	isTxn bool,
	readTimestamp kv.ReadTimestamp,
	elems []*kv.Elem[kv.OP],
	readKeys [][]byte,
	streamKey []byte,
) error {
	if len(elems) == 0 {
		return nil
	}
	dispatchCtx := readTimestamp.WithDispatchVoucher(ctx)
	_, err := kv.DispatchWithReadTimestamp(dispatchCtx, r.coordinator, &kv.OperationGroup[kv.OP]{
		IsTxn:    isTxn,
		StartTS:  normalizeStartTS(readTimestamp.Timestamp()),
		ReadKeys: readKeys,
		Elems:    elems,
	})
	if err != nil {
		return cockerrors.WithStack(err)
	}
	r.streamWaiters.Signal(streamKey)
	return nil
}

// appendMaxLenZeroSelfDel handles the MAXLEN 0 edge case. The trim loop
// runs scans at readTS and therefore cannot see the entry we just queued,
// so without this follow-up Del the freshly-added entry would survive
// while meta.Length said 0. The coordinator applies elems in order at a
// single commitTS, so appending Del after the Put tombstones it cleanly.
func appendMaxLenZeroSelfDel(elems []*kv.Elem[kv.OP], maxLen int, key []byte, parsedID redisStreamID) []*kv.Elem[kv.OP] {
	if maxLen != 0 {
		return elems
	}
	return append(elems, &kv.Elem[kv.OP]{
		Op:  kv.Del,
		Key: store.StreamEntryKey(key, parsedID.ms, parsedID.seq),
	})
}

// xaddEnforceMaxWideColumn rejects an XADD that would push the stream past
// maxWideColumnItems when no MAXLEN clause could rescue it. A MAXLEN >= 0
// and <= the cap keeps the committed length bounded even when meta.Length is
// already at the ceiling, so we only reject on the ungated path.
func xaddEnforceMaxWideColumn(key []byte, currentLength int64, maxLen int) error {
	if maxLen >= 0 && maxLen <= maxWideColumnItems {
		return nil
	}
	if currentLength < int64(maxWideColumnItems) {
		return nil
	}
	return cockerrors.Wrapf(ErrCollectionTooLarge,
		"stream %q would exceed %d entries", key, maxWideColumnItems)
}

// xaddTrimIfNeeded returns (finalLength, trimElems, err) for an XADD.
// estimateXAddTrimCount returns how many entries the XADD's MAXLEN trim
// will remove, or 0 when maxLen is unset or the current length fits under
// it. Used only as a capacity hint for the elems slice; the actual trim
// list is computed by xaddTrimIfNeeded.
func estimateXAddTrimCount(maxLen int, currentLength int64) int {
	if maxLen < 0 {
		return 0
	}
	nextLen := currentLength + 1
	if nextLen <= int64(maxLen) {
		return 0
	}
	// Compute in int64 and clamp at maxWideColumnItems. A capacity hint
	// of math.MaxInt would let make() try to allocate ~16 EiB on 64-bit
	// targets and either panic or OOM; capping at the wide-column ceiling
	// keeps the hint useful (saves slice growth in the common case) while
	// preventing pathological allocation when meta.Length is corrupted.
	// xaddTrimIfNeeded enforces the same cap on the actual trim count;
	// this hint just sizes the elems slice.
	diff := nextLen - int64(maxLen)
	if diff <= 0 {
		return 0
	}
	if diff > int64(maxWideColumnItems) {
		return maxWideColumnItems
	}
	return int(diff)
}

// When maxLen < 0 (unset) or the new length fits under it, no trim is
// emitted and trimElems is nil; otherwise Del operations for the oldest
// entries are returned and finalLength equals maxLen. All scans use the
// caller's ctx and readTS so the trim happens at the same MVCC snapshot
// as the write.
func (r *RedisServer) xaddTrimIfNeeded(
	ctx context.Context,
	key []byte,
	readTS uint64,
	maxLen int,
	meta store.StreamMeta,
) (store.StreamMeta, []*kv.Elem[kv.OP], error) {
	candidateLen := meta.Length + 1
	nextMeta := meta
	if maxLen < 0 || candidateLen <= int64(maxLen) {
		nextMeta.Length = candidateLen
		return nextMeta, nil, nil
	}
	// int64 arithmetic + clamp at maxWideColumnItems. A single XADD must
	// not emit more than maxWideColumnItems Del operations: it would risk
	// exceeding the Raft message-size limit and would force a single
	// commit to materialise an unbounded list of keys. The cap is loose
	// enough that it never bites in normal operation (xaddEnforceMaxWideColumn
	// rejects streams whose committed length is already at the ceiling),
	// but defends against a corrupted meta.Length feeding the trim path.
	diff := candidateLen - int64(maxLen)
	if diff <= 0 {
		nextMeta.Length = candidateLen
		return nextMeta, nil, nil
	}
	count := maxWideColumnItems
	if diff <= int64(maxWideColumnItems) {
		count = int(diff)
	}
	trim, trimmedThrough, err := r.buildXTrimHeadElems(ctx, key, readTS, count, meta)
	if err != nil {
		return store.StreamMeta{}, nil, err
	}
	if trimmedThrough.ok {
		nextMeta.TrimmedMs, nextMeta.TrimmedSeq = trimmedThrough.ms, trimmedThrough.seq
	}
	// Final length must reflect the trim that actually committed, not
	// the requested maxLen, so that meta.Length stays consistent with
	// the entries on disk when the cap kicks in or the scan returns
	// fewer rows than requested. MAXLEN 0 is a special case: the
	// freshly-added entry is removed by appendMaxLenZeroSelfDel in the
	// caller, so the post-commit length is 0 regardless of what trim
	// did to the pre-existing rows.
	if maxLen == 0 {
		nextMeta.Length = 0
		return nextMeta, trim, nil
	}
	nextMeta.Length = candidateLen - int64(len(trim))
	return nextMeta, trim, nil
}

// streamWriteBase prepares a write to a stream. Returns the loaded meta
// (zero value when the stream has never been written) and, when a legacy
// single-blob key is still present on disk, a Del elem that the caller
// must include in the write transaction. No migration is performed:
// legacy entries are discarded, not re-materialised into the new layout.
// This matches the PR #620 operator directive that pre-migration data is
// expendable and is cleared explicitly rather than saved.
func (r *RedisServer) streamWriteBase(ctx context.Context, key []byte, readTS uint64) ([]*kv.Elem[kv.OP], store.StreamMeta, bool, error) {
	meta, metaFound, err := r.loadStreamMetaAt(ctx, key, readTS)
	if err != nil {
		return nil, store.StreamMeta{}, false, err
	}
	if metaFound {
		return nil, meta, true, nil
	}
	legacyCleanup, err := r.legacyStreamCleanupElems(ctx, key, readTS)
	if err != nil {
		return nil, store.StreamMeta{}, false, err
	}
	if len(legacyCleanup) == 0 {
		return nil, store.StreamMeta{}, false, nil
	}
	ttlMs, expired, err := legacyTTLMillisForMigrationAt(ctx, r.store, key, readTS)
	if err != nil {
		return nil, store.StreamMeta{}, false, err
	}
	if expired {
		legacyCleanup = append(legacyCleanup, &kv.Elem[kv.OP]{Op: kv.Del, Key: redisTTLKey(key)})
		ttlMs = 0
	}
	return legacyCleanup, store.StreamMeta{ExpireAt: ttlMs}, false, nil
}

// legacyStreamCleanupElems returns a Del elem for the legacy single-blob
// key if one is still present on disk, or nil otherwise. Called by
// streamWriteBase and deleteStreamWideColumnElems so every write or delete
// that touches a stream also evicts any stale legacy data.
func (r *RedisServer) legacyStreamCleanupElems(ctx context.Context, key []byte, readTS uint64) ([]*kv.Elem[kv.OP], error) {
	legacyKey := redisStreamKey(key)
	exists, err := requestExistsAt(ctx, r.store, legacyKey, readTS)
	if err != nil {
		return nil, cockerrors.WithStack(err)
	}
	if !exists {
		return nil, nil
	}
	return []*kv.Elem[kv.OP]{{Op: kv.Del, Key: legacyKey}}, nil
}

// resolveXAddID resolves the requested ID (possibly '*') against the current
// stream meta and returns the assigned string ID plus its parsed form.
func resolveXAddID(meta store.StreamMeta, hasMeta bool, requested string) (string, redisStreamID, error) {
	var (
		hasLast         bool
		lastMs, lastSeq uint64
	)
	if hasMeta {
		// LastMs/LastSeq carry the highest ID ever assigned even when the
		// stream was trimmed to empty, so auto-ID generation stays
		// monotonic across MAXLEN=0 / XDEL-all cycles.
		hasLast = meta.Length > 0 || meta.LastMs != 0 || meta.LastSeq != 0
		lastMs, lastSeq = meta.LastMs, meta.LastSeq
	}
	id, err := nextXAddID(hasLast, lastMs, lastSeq, requested)
	if err != nil {
		return "", redisStreamID{}, err
	}
	parsed, ok := tryParseRedisStreamID(id)
	if !ok {
		return "", redisStreamID{}, errors.New("ERR Invalid stream ID specified as stream command argument")
	}
	return id, parsed, nil
}

// buildXTrimHeadElems emits Del operations for the oldest `count` entries
// in the entry-per-key layout via a bounded range scan at the caller's
// MVCC snapshot (ctx, readTS). Mixing a later timestamp here would let us
// tombstone keys the caller's view never saw.
func (r *RedisServer) buildXTrimHeadElems(
	ctx context.Context,
	key []byte,
	readTS uint64,
	count int,
	meta store.StreamMeta,
) ([]*kv.Elem[kv.OP], streamTrimCursor, error) {
	if count <= 0 {
		return nil, streamTrimCursor{}, nil
	}
	// Defense-in-depth cap on the per-trim scan so a caller that asked
	// for math.MaxInt (corrupted meta upstream) cannot try to materialise
	// an unbounded list of Del elems in a single transaction. Callers
	// (xaddTrimIfNeeded, xtrimTxn) already cap; this is a belt-and-braces
	// guard on the boundary that actually allocates.
	if count > maxWideColumnItems {
		count = maxWideColumnItems
	}
	prefix := store.StreamEntryScanPrefix(key)
	end := store.PrefixScanEnd(prefix)
	kvs, err := requestScanAt(ctx, r.store, store.StreamEntryScanStart(key, meta), end, count, readTS)
	if err != nil {
		return nil, streamTrimCursor{}, cockerrors.WithStack(err)
	}
	elems := make([]*kv.Elem[kv.OP], 0, len(kvs))
	trimmedThrough := streamTrimCursor{}
	for _, pair := range kvs {
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: append([]byte(nil), pair.Key...)})
		trimmedThrough = streamTrimCursorFromEntryKey(pair.Key)
	}
	return elems, trimmedThrough, nil
}

type streamTrimCursor struct {
	ms  uint64
	seq uint64
	ok  bool
}

func streamTrimCursorFromEntryKey(key []byte) streamTrimCursor {
	if len(key) < store.StreamIDBytes {
		return streamTrimCursor{}
	}
	suffix := key[len(key)-store.StreamIDBytes:]
	return streamTrimCursor{
		ms:  binary.BigEndian.Uint64(suffix[0:8]),
		seq: binary.BigEndian.Uint64(suffix[8:16]),
		ok:  true,
	}
}

func parseXTrimMaxLen(args [][]byte) (int, error) {
	if !strings.EqualFold(string(args[2]), "MAXLEN") {
		return 0, errors.New("ERR syntax error")
	}

	argIndex := 3
	if argIndex < len(args) && (string(args[argIndex]) == "~" || string(args[argIndex]) == "=") {
		argIndex++
	}
	if argIndex != len(args)-1 {
		return 0, errors.New("ERR syntax error")
	}

	maxLen, err := strconv.Atoi(string(args[argIndex]))
	if err != nil || maxLen < 0 {
		return 0, errors.New("ERR syntax error")
	}
	return maxLen, nil
}

func (r *RedisServer) xtrim(conn redcon.Conn, cmd redcon.Command) {
	if !r.requireRequestContext(conn) {
		return
	}

	if r.proxyToLeader(conn, cmd, cmd.Args[1]) {
		return
	}
	maxLen, err := parseXTrimMaxLen(cmd.Args)
	if err != nil {
		conn.WriteError("ERR syntax error")
		return
	}

	ctx, cancel := context.WithTimeout(r.handlerContext(conn),
		redisDispatchTimeout)
	defer cancel()
	var removed int
	if err := r.retryRedisWrite(ctx, func() error {
		var err error
		removed, err = r.xtrimTxn(ctx, cmd.Args[1], maxLen)
		return err
	}); err != nil {
		writeRedisError(conn, err)
		return
	}
	conn.WriteInt(removed)
}

// streamTypeForWrite returns (true, nil) when the key is either absent
// (no-op write) or already a stream, (false, nil) when the caller should
// short-circuit with "no stream here", and (_, err) for wrong-type or
// store errors. Extracted from xtrimTxn so the outer function stays
// within the cyclop budget.
func (r *RedisServer) streamTypeForWrite(ctx context.Context, key []byte, readTS uint64) (bool, error) {
	typ, err := r.keyTypeAtExpect(ctx, key, readTS, redisTypeStream)
	if err != nil {
		return false, err
	}
	switch typ {
	case redisTypeNone:
		return false, nil
	case redisTypeStream:
		return true, nil
	case redisTypeString, redisTypeList, redisTypeHash, redisTypeSet, redisTypeZSet:
		return false, wrongTypeError()
	default:
		return false, wrongTypeError()
	}
}

func (r *RedisServer) streamTypeForXAdd(ctx context.Context, key []byte, readTS uint64) (redisValueType, error) {
	typ, err := r.keyTypeAtExpect(ctx, key, readTS, redisTypeStream)
	if err != nil {
		return redisTypeNone, err
	}
	switch typ {
	case redisTypeNone, redisTypeStream:
		return typ, nil
	case redisTypeString, redisTypeList, redisTypeHash, redisTypeSet, redisTypeZSet:
		return typ, wrongTypeError()
	default:
		return typ, wrongTypeError()
	}
}

func (r *RedisServer) flushLegacyCleanupOnTrimNoOpReadTimestamp(
	ctx context.Context, readTimestamp kv.ReadTimestamp, key []byte,
	meta store.StreamMeta, legacyCleanup []*kv.Elem[kv.OP],
) (int, error) {
	if len(legacyCleanup) == 0 {
		return 0, nil
	}
	metaBytes, err := store.MarshalStreamMeta(meta)
	if err != nil {
		return 0, cockerrors.WithStack(err)
	}
	elems := make([]*kv.Elem[kv.OP], 0, len(legacyCleanup)+1)
	elems = append(elems, legacyCleanup...)
	elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Put, Key: store.StreamMetaKey(key), Value: metaBytes})
	return 0, r.dispatchReadTimestampElems(ctx, readTimestamp, elems)
}

func (r *RedisServer) xtrimTxn(ctx context.Context, key []byte, maxLen int) (int, error) {
	readTimestamp, err := r.beginTxnReadTimestamp(ctx, "redis xtrim: begin read timestamp")
	if err != nil {
		return 0, cockerrors.WithStack(err)
	}
	readTS := readTimestamp.Timestamp()
	proceed, err := r.streamTypeForWrite(ctx, key, readTS)
	if err != nil || !proceed {
		return 0, err
	}

	legacyCleanup, meta, _, err := r.streamWriteBase(ctx, key, readTS)
	if err != nil {
		return 0, err
	}

	if meta.Length <= int64(maxLen) {
		return r.flushLegacyCleanupOnTrimNoOpReadTimestamp(ctx, readTimestamp, key, meta, legacyCleanup)
	}

	// Cap the trim request at maxWideColumnItems so a single XTRIM cannot
	// emit an unbounded list of Del operations in one Raft commit. int64
	// arithmetic upfront also keeps a corrupted meta.Length (>MaxInt)
	// from wrapping into a negative scan count.
	diff := meta.Length - int64(maxLen)
	requestedRemoved := maxWideColumnItems
	if diff <= int64(maxWideColumnItems) {
		requestedRemoved = int(diff)
	}
	trim, trimmedThrough, err := r.buildXTrimHeadElems(ctx, key, readTS, requestedRemoved, meta)
	if err != nil {
		return 0, err
	}

	// Use len(trim) — the actual entries we are about to delete — for
	// both the meta.Length update and the XTRIM return value. The
	// requested count and the actual count can diverge when the trim
	// hits the per-txn cap or the underlying scan returns fewer rows
	// than requested (concurrent writes / partial consistency); using
	// the actual count keeps meta.Length consistent with on-disk state
	// and reports the truth back to the client.
	actualRemoved := len(trim)
	elems := make([]*kv.Elem[kv.OP], 0, len(legacyCleanup)+actualRemoved+1)
	elems = append(elems, legacyCleanup...)
	elems = append(elems, trim...)
	meta.Length -= int64(actualRemoved)
	if trimmedThrough.ok {
		meta.TrimmedMs, meta.TrimmedSeq = trimmedThrough.ms, trimmedThrough.seq
	}
	metaBytes, err := store.MarshalStreamMeta(meta)
	if err != nil {
		return 0, cockerrors.WithStack(err)
	}
	elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Put, Key: store.StreamMetaKey(key), Value: metaBytes})
	return actualRemoved, r.dispatchReadTimestampElems(ctx, readTimestamp, elems)
}

func (r *RedisServer) xrange(conn redcon.Conn, cmd redcon.Command) {
	if !r.requireRequestContext(conn) {
		return
	}

	if r.proxyToLeader(conn, cmd, cmd.Args[1]) {
		return
	}
	r.rangeStream(conn, cmd, false)
}

func (r *RedisServer) xrevrange(conn redcon.Conn, cmd redcon.Command) {
	if !r.requireRequestContext(conn) {
		return
	}

	if r.proxyToLeader(conn, cmd, cmd.Args[1]) {
		return
	}
	r.rangeStream(conn, cmd, true)
}

func parseXReadCountArg(args [][]byte, index int) (int, error) {
	if index+1 >= len(args) {
		return 0, errors.New("ERR syntax error")
	}
	count, err := strconv.Atoi(string(args[index+1]))
	if err != nil || count <= 0 {
		return 0, errors.New("ERR syntax error")
	}
	// Clamp client-supplied COUNT to the wide-column ceiling so a single
	// XREAD cannot pre-allocate a maxInt-sized []redisStreamEntry slice or
	// pull more entries than the store will return for the equivalent
	// uncapped scan. Cap is silent (Redis-compatible): the client always
	// sees at most maxWideColumnItems entries per stream per call.
	if count > maxWideColumnItems {
		count = maxWideColumnItems
	}
	return count, nil
}

func parseXReadBlockArg(args [][]byte, index int) (time.Duration, error) {
	if index+1 >= len(args) {
		return 0, errors.New("ERR syntax error")
	}
	ms, err := strconv.Atoi(string(args[index+1]))
	if err != nil || ms < 0 {
		return 0, errors.New("ERR syntax error")
	}
	return time.Duration(ms) * time.Millisecond, nil
}

func parseXReadOptions(args [][]byte) (xreadOptions, error) {
	opts := xreadOptions{count: -1, streamsIndex: -1}
	for i := 1; i < len(args); {
		next, done, err := parseXReadOption(&opts, args, i)
		if err != nil {
			return xreadOptions{}, err
		}
		if done {
			return opts, nil
		}
		i = next
	}
	return opts, nil
}

func parseXReadOption(opts *xreadOptions, args [][]byte, i int) (int, bool, error) {
	switch strings.ToUpper(string(args[i])) {
	case redisKeywordCount:
		count, err := parseXReadCountArg(args, i)
		if err != nil {
			return 0, false, err
		}
		opts.count = count
		return i + redisPairWidth, false, nil
	case "BLOCK":
		block, err := parseXReadBlockArg(args, i)
		if err != nil {
			return 0, false, err
		}
		opts.block = block
		opts.hasBlock = true
		return i + redisPairWidth, false, nil
	case "STREAMS":
		opts.streamsIndex = i + 1
		return len(args), true, nil
	default:
		return 0, false, errors.New("ERR syntax error")
	}
}

func splitXReadStreams(args [][]byte, streamsIndex int) ([][]byte, []string, error) {
	if streamsIndex < 0 || streamsIndex >= len(args) {
		return nil, nil, errors.New("ERR syntax error")
	}
	remaining := len(args) - streamsIndex
	if remaining%redisPairWidth != 0 {
		return nil, nil, errors.New("ERR syntax error")
	}

	streamCount := remaining / redisPairWidth
	keys := make([][]byte, streamCount)
	afterIDs := make([]string, streamCount)
	for i := range streamCount {
		keys[i] = args[streamsIndex+i]
		afterIDs[i] = string(args[streamsIndex+streamCount+i])
	}
	return keys, afterIDs, nil
}

func parseXReadRequest(args [][]byte) (xreadRequest, error) {
	opts, err := parseXReadOptions(args)
	if err != nil {
		return xreadRequest{}, err
	}
	keys, afterIDs, err := splitXReadStreams(args, opts.streamsIndex)
	if err != nil {
		return xreadRequest{}, err
	}
	return xreadRequest{block: opts.block, hasBlock: opts.hasBlock, count: opts.count, keys: keys, afterIDs: afterIDs}, nil
}

func (r *RedisServer) resolveXReadAfterIDs(ctx context.Context, req *xreadRequest) error {
	var keys [][]byte
	for i, afterID := range req.afterIDs {
		if afterID == "$" {
			keys = append(keys, req.keys[i])
		}
	}
	if len(keys) == 0 {
		return nil
	}
	route, err := r.leaseRedisOwners(ctx, keys)
	if err != nil {
		return err
	}
	for i, afterID := range req.afterIDs {
		if afterID != "$" {
			continue
		}
		r.observeBlockingRedisKeys(ctx, [][]byte{req.keys[i]})
		resolved, err := r.resolveXReadDollarID(ctx, req.keys[i], route)
		if err != nil {
			return err
		}
		req.afterIDs[i] = resolved
	}
	return nil
}

// resolveXReadDollarID resolves the "$" after-ID for a single stream by
// asking the store for the highest ID ever assigned. The new-layout meta
// answers in one read; when meta is absent the stream is treated as
// empty — legacy single-blob data is intentionally ignored under the
// "discard-on-read, delete-on-write" contract documented on
// dollarIDFromState (and matching loadStreamAt). Returns streamZeroID
// for non-existent and empty-never-written streams. ctx threads through
// the caller's cancellation/deadline so the resolve step doesn't survive
// past a BLOCK-window cancel.
func (r *RedisServer) resolveXReadDollarID(ctx context.Context, key []byte, route redisReadFenceRouteVersion) (string, error) {
	// Each bounded read owns its snapshots; an idle BLOCK command must not
	// retain earlier polling timestamps or pin unrelated MVCC history.
	readRequest := kv.NewReadRequest(ctx, r.coordinator, r.store, r.readTracker)
	defer readRequest.Close()
	ctx = readRequest.Context()

	readTS, err := r.snapshotAfterRedisLease(ctx, route)
	if err != nil {
		return "", err
	}
	typ, err := r.keyTypeAtExpect(ctx, key, readTS, redisTypeStream)
	if err != nil {
		return "", err
	}
	if typ == redisTypeNone {
		return streamZeroID, nil
	}
	if typ != redisTypeStream {
		return "", wrongTypeError()
	}
	return r.dollarIDFromState(ctx, key, readTS)
}

// dollarIDFromState returns the highest-ever-assigned stream ID as a string.
// Reads the new-layout meta record (O(1)); when meta is absent the stream
// is treated as empty — legacy single-blob data is intentionally ignored
// under the "discard-on-read, delete-on-write" contract (see loadStreamAt
// and the PR #620 writeup), so $ resolves to streamZeroID for any stream
// that has never been written in the new layout.
func (r *RedisServer) dollarIDFromState(ctx context.Context, key []byte, readTS uint64) (string, error) {
	meta, found, err := r.loadStreamMetaAt(ctx, key, readTS)
	if err != nil {
		return "", err
	}
	if !found {
		return streamZeroID, nil
	}
	if meta.Length == 0 && meta.LastMs == 0 && meta.LastSeq == 0 {
		return streamZeroID, nil
	}
	return strconv.FormatUint(meta.LastMs, 10) + "-" + strconv.FormatUint(meta.LastSeq, 10), nil
}

func (r *RedisServer) xreadOnce(ctx context.Context, req xreadRequest) ([]xreadResult, error) {
	route, err := r.leaseRedisOwners(ctx, req.keys)
	if err != nil {
		return nil, err
	}
	// Each bounded read owns its snapshots; an idle BLOCK command must not
	// retain earlier polling timestamps or pin unrelated MVCC history.
	readRequest := kv.NewReadRequest(ctx, r.coordinator, r.store, r.readTracker)
	defer readRequest.Close()
	ctx = readRequest.Context()

	results := make([]xreadResult, 0, len(req.keys))
	for i, key := range req.keys {
		r.observeBlockingRedisKeys(ctx, [][]byte{key})
		readTS, err := r.snapshotAfterRedisLease(ctx, route)
		if err != nil {
			return nil, err
		}
		typ, err := r.keyTypeAtExpect(ctx, key, readTS, redisTypeStream)
		if err != nil {
			return nil, err
		}
		if typ == redisTypeNone {
			continue
		}
		if typ != redisTypeStream {
			return nil, wrongTypeError()
		}

		entries, err := r.readStreamAfter(ctx, key, readTS, req.afterIDs[i], req.count)
		if err != nil {
			return nil, err
		}
		if len(entries) > 0 {
			results = append(results, xreadResult{key: key, entries: entries})
		}
	}
	return results, nil
}

// readStreamAfter returns up to `count` entries with ID strictly greater
// than afterID via the entry-per-key range scan. When the meta key is
// absent the stream is treated as empty; legacy single-blob data is
// intentionally ignored under the "discard-on-read, delete-on-write"
// contract documented on loadStreamAt. A subsequent XADD or XTRIM will
// delete any lingering legacy blob in the same transaction, so a stream
// whose meta is still missing here cannot have live legacy data from the
// caller's perspective.
func (r *RedisServer) readStreamAfter(ctx context.Context, key []byte, readTS uint64, afterID string, count int) ([]redisStreamEntry, error) {
	meta, found, err := r.loadStreamMetaAt(ctx, key, readTS)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, nil
	}
	return r.scanStreamEntriesAfter(ctx, key, readTS, meta, afterID, count)
}

// scanStreamEntriesAfter runs a [strictly-after(afterID), ∞) range scan over
// entry keys, capped by count (when positive) or maxWideScanLimit otherwise.
// When count is non-positive, we mirror scanStreamEntriesAt's guard: request
// maxWideScanLimit (which is maxWideColumnItems+1) and reject if the scan
// filled, so an XREAD without COUNT cannot OOM the server on a pathological
// stream.
//
// afterID must be a parseable stream ID in either the strict "ms-seq" form or
// the shorthand "ms" form (no dash), which Redis normalises to "ms-0".
// Genuinely malformed IDs are rejected immediately so the caller never
// receives a full-stream result set for invalid input.
func (r *RedisServer) scanStreamEntriesAfter(
	ctx context.Context,
	key []byte,
	readTS uint64,
	meta store.StreamMeta,
	afterID string,
	count int,
) ([]redisStreamEntry, error) {
	afterID, ok := normalizeStreamAfterID(afterID)
	if !ok {
		return nil, errors.New("ERR Invalid stream ID specified as stream command argument")
	}
	prefix := store.StreamEntryScanPrefix(key)
	end := store.PrefixScanEnd(prefix)
	start := streamScanStartForAfter(prefix, afterID)
	start = laterScanStart(start, store.StreamEntryScanStart(key, meta))
	limit := count
	unbounded := limit <= 0
	if unbounded {
		limit = maxWideScanLimit
	}
	kvs, err := requestScanAt(ctx, r.store, start, end, limit, readTS)
	if err != nil {
		return nil, cockerrors.WithStack(err)
	}
	if unbounded && len(kvs) > maxWideColumnItems {
		return nil, cockerrors.Wrapf(ErrCollectionTooLarge, "stream %q exceeds %d entries", key, maxWideColumnItems)
	}
	entries := make([]redisStreamEntry, 0, len(kvs))
	for _, pair := range kvs {
		entry, err := unmarshalStreamEntry(pair.Value)
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

// streamScanStartForAfter returns the inclusive start key to use for an
// XREAD-style "after afterID" range scan. If afterID parses cleanly we
// start at ID+1 so the scan is exclusive of afterID. Callers must validate
// afterID before calling this function; if afterID is unparseable, the
// returned prefix is the entry-prefix start, which gives a full scan.
//
// Edge case: if afterID is (math.MaxUint64-math.MaxUint64), there is no
// successor ID inside the entry-prefix keyspace, so the correct start is
// one past the prefix (empty scan). Returning the afterID key itself
// would make the inclusive scan include it, which is the opposite of
// "strictly after."
func streamScanStartForAfter(prefix []byte, afterID string) []byte {
	parsed, ok := tryParseRedisStreamID(afterID)
	if !ok {
		return prefix
	}
	ms, seq := parsed.ms, parsed.seq
	switch {
	case seq < ^uint64(0):
		seq++
	case ms < ^uint64(0):
		ms++
		seq = 0
	default:
		// afterID is the largest representable stream ID. No entry can be
		// strictly after it; return the scan-end sentinel so the scan is
		// empty instead of silently inclusive.
		return store.PrefixScanEnd(prefix)
	}
	start := make([]byte, 0, len(prefix)+store.StreamIDBytes)
	start = append(start, prefix...)
	start = append(start, store.EncodeStreamID(ms, seq)...)
	return start
}

// normalizeStreamAfterID normalises an XREAD afterID to the strict "ms-seq"
// form used by tryParseRedisStreamID. Redis accepts a shorthand "ms" form
// (no dash) as meaning "ms-0". Truly invalid IDs — those that are neither
// valid "ms-seq" strings nor parseable as a bare uint64 — return ("", false).
func normalizeStreamAfterID(id string) (string, bool) {
	if strings.IndexByte(id, '-') >= 0 {
		_, ok := tryParseRedisStreamID(id)
		return id, ok
	}
	// Shorthand: bare millisecond component only. Redis treats "ms" as "ms-0"
	// for XREAD after-IDs (entries strictly after ms-0).
	if _, err := strconv.ParseUint(id, 10, 64); err != nil {
		return "", false
	}
	return id + "-0", true
}

func writeStreamEntry(conn redcon.Conn, entry redisStreamEntry) {
	conn.WriteArray(redisPairWidth)
	conn.WriteBulkString(entry.ID)
	conn.WriteArray(len(entry.Fields))
	for _, field := range entry.Fields {
		conn.WriteBulkString(field)
	}
}

func writeStreamEntries(conn redcon.Conn, entries []redisStreamEntry) {
	conn.WriteArray(len(entries))
	for _, entry := range entries {
		writeStreamEntry(conn, entry)
	}
}

func writeXReadResults(conn redcon.Conn, results []xreadResult) {
	conn.WriteArray(len(results))
	for _, result := range results {
		conn.WriteArray(redisPairWidth)
		conn.WriteBulk(result.key)
		writeStreamEntries(conn, result.entries)
	}
}

// isXReadIterCtxError reports whether err originates from the per-iteration
// XREAD context firing (BLOCK budget consumed mid-call). The check covers
// the bare context sentinels, cockroachdb/errors-wrapped variants, and
// gRPC's status.Error(codes.DeadlineExceeded / codes.Canceled, ...) which
// is what bubbles up through coordinator.Dispatch when the iter ctx fires
// during a Raft-mediated read. Hits on this path must be silently
// translated to "empty iteration" so the BLOCK-window null contract holds.
func isXReadIterCtxError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	if cockerrors.Is(err, context.DeadlineExceeded) || cockerrors.Is(err, context.Canceled) {
		return true
	}
	switch status.Code(err) { //nolint:exhaustive // only the two ctx-related codes matter; the rest must propagate as real errors
	case codes.DeadlineExceeded, codes.Canceled:
		return true
	default:
		return false
	}
}

// A remote deadline on a live request is a read failure, not BLOCK expiry.
// Call before the iteration's cancel function changes ctx.Err().
func expiredXReadPoll(ctx context.Context, err error) bool {
	return ctx.Err() != nil && isXReadIterCtxError(err)
}

func (r *RedisServer) xreadFinalTypeCheck(conn redcon.Conn, req xreadRequest) bool {
	ctx, cancel := context.WithTimeout(r.handlerContext(conn),
		redisFinalTypeCheckTimeout)
	defer cancel()
	var err error
	if ok := r.runWithHeavyCommandSlot(func() {
		err = r.xreadCheckTypes(ctx, req)
	}); !ok {
		return false
	}
	if err != nil {
		writeRedisError(conn, err)
		return true
	}
	return false
}

func (r *RedisServer) xreadCheckTypes(ctx context.Context, req xreadRequest) error {
	route, err := r.leaseRedisOwners(ctx, req.keys)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return cockerrors.WithStack(err)
	}
	// Only the original best-effort type probe may time out as an empty
	// BLOCK result. The final owner leases must first have succeeded.
	err = r.xreadCheckLeasedTypes(ctx, req, route)
	if expiredXReadPoll(ctx, err) {
		return nil
	}
	return err
}

func (r *RedisServer) xreadCheckLeasedTypes(ctx context.Context, req xreadRequest, route redisReadFenceRouteVersion) error {
	for _, key := range req.keys {
		r.observeBlockingRedisKeys(ctx, [][]byte{key})
		readTS, err := r.snapshotAfterRedisLease(ctx, route)
		if err != nil {
			return err
		}
		typ, err := r.keyTypeAtExpect(ctx, key, readTS, redisTypeStream)
		if err != nil {
			return err
		}
		if typ != redisTypeNone && typ != redisTypeStream {
			return wrongTypeError()
		}
	}
	return nil
}

func (r *RedisServer) writeXReadFinalOrNull(conn redcon.Conn, req xreadRequest) {
	if r.xreadFinalTypeCheck(conn, req) {
		return
	}
	conn.WriteArray(-1)
}

func (r *RedisServer) xread(conn redcon.Conn, cmd redcon.Command) {
	if !r.requireRequestContext(conn) {
		return
	}

	req, err := parseXReadRequest(cmd.Args)
	if err != nil {
		writeRedisError(conn, err)
		return
	}

	blockDuration := req.block
	// block=0 means infinite wait in Redis; cap at redisDispatchTimeout to prevent goroutine leak.
	if blockDuration == 0 {
		blockDuration = redisDispatchTimeout
	}
	deadline := time.Now().Add(blockDuration)

	// $ resolution uses a short fixed timeout rather than the BLOCK
	// window: it's a single bounded read per key, not a wait. A tight
	// BLOCK (e.g. `BLOCK 1`) used to turn any slow $-resolve into a
	// protocol-level error on this path; use redisDispatchTimeout so
	// the resolve either succeeds quickly or fails cleanly, leaving
	// the BLOCK-window timeout semantics (null on expiry) to the
	// busy-poll below.
	//
	// Parent on r.handlerContext() (not context.Background()) so an
	// in-flight resolve aborts promptly when the server is shutting
	// down — otherwise the per-resolve ScanAt could survive past
	// graceful-shutdown's drain window.
	resolveCtx, resolveCancel := context.WithTimeout(r.handlerContext(conn),
		redisDispatchTimeout)
	if ok := r.runWithHeavyCommandSlot(func() {
		err = r.resolveXReadAfterIDs(resolveCtx, &req)
	}); !ok {
		resolveCancel()
		conn.WriteError(errRedisHeavyCommandPoolFull.Error())
		return
	}
	resolveCancel()
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	if !req.hasBlock {
		r.xreadWithoutBlock(conn, req)
		return
	}

	r.xreadBusyPoll(conn, req, deadline)
}

func (r *RedisServer) xreadWithoutBlock(conn redcon.Conn, req xreadRequest) {
	ctx, cancel := context.WithTimeout(r.handlerContext(conn),
		redisDispatchTimeout)
	defer cancel()
	var results []xreadResult
	var err error
	if ok := r.runWithHeavyCommandSlot(func() {
		results, err = r.xreadOnce(ctx, req)
	}); !ok {
		conn.WriteError(errRedisHeavyCommandPoolFull.Error())
		return
	}
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	if len(results) == 0 {
		conn.WriteArray(-1)
		return
	}
	writeXReadResults(conn, results)
}

// xreadBusyPoll runs the BLOCK-window wait loop. Extracted from xread so
// the parent function stays under the cyclop budget. Uses an event-driven
// signal from the in-process XADD path with a fallback timer for paths
// that bypass the signal (Lua flush, follower-side FSM apply).
//
// Registration happens BEFORE the first xreadOnce so a signal that fires
// between the check and the wait cannot be lost: the buffered channel
// holds it, and the next select wakes immediately.
func (r *RedisServer) xreadBusyPoll(conn redcon.Conn, req xreadRequest, deadline time.Time) {
	handlerCtx := r.handlerContext(conn)

	w, release := r.streamWaiters.Register(req.keys)
	defer release()
	for {
		// Server-shutdown short-circuit: if the parent handlerContext
		// has been cancelled, abandon the wait loop immediately rather
		// than block until the BLOCK deadline. iterCtx below is rooted
		// in handlerCtx, so it would cancel-on-call too — but routing
		// through isXReadIterCtxError silently translates that into an
		// empty iteration and the loop would otherwise wait at
		// the configured block fallback cadence until the deadline.
		if handlerCtx.Err() != nil {
			conn.WriteArray(-1)
			return
		}
		// BLOCK-expired before the loop body: respect the Redis contract
		// that a BLOCK timeout returns null, not an error. If we fell
		// through here without remaining time (very small BLOCK, or
		// $-resolution consumed the budget) creating an
		// already-expired context.WithTimeout would make xreadOnce
		// return DeadlineExceeded, which we'd then surface as an error.
		iterTimeout := time.Until(deadline)
		if iterTimeout <= 0 {
			r.writeXReadFinalOrNull(conn, req)
			return
		}
		// Cap each iteration at redisDispatchTimeout to avoid holding
		// storage resources longer than a single dispatch.
		if iterTimeout > redisDispatchTimeout {
			iterTimeout = redisDispatchTimeout
		}
		// iterCtx is rooted in handlerCtx so its underlying storage
		// scans abort promptly on server shutdown rather than running
		// until iterTimeout fires. The handlerCtx.Err() guard at the
		// top of each iteration prevents the loop from spinning once
		// the parent ctx is cancelled.
		iterCtx, iterCancel := context.WithTimeout(handlerCtx, iterTimeout)
		var results []xreadResult
		var err error
		if ok := r.runWithHeavyCommandSlot(func() {
			results, err = r.xreadOnce(iterCtx, req)
		}); !ok {
			iterCancel()
			conn.WriteError(errRedisHeavyCommandPoolFull.Error())
			return
		}
		expired := expiredXReadPoll(iterCtx, err)
		iterCancel()
		if err != nil && !expired {
			writeRedisError(conn, err)
			return
		}
		if len(results) > 0 {
			writeXReadResults(conn, results)
			return
		}

		if !time.Now().Before(deadline) {
			r.writeXReadFinalOrNull(conn, req)
			return
		}
		waitForBlockedCommandUpdate(handlerCtx, w, deadline, r.blockWaitFallback)
	}
}

func (r *RedisServer) xlen(conn redcon.Conn, cmd redcon.Command) {
	if !r.requireRequestContext(conn) {
		return
	}

	if r.proxyToLeader(conn, cmd, cmd.Args[1]) {
		return
	}
	readTS, err := r.leasedSnapshotReadTS(r.handlerContext(conn), cmd.Args[1])
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	typ, err := r.keyTypeAtExpect(r.handlerContext(conn),
		cmd.Args[1], readTS, redisTypeStream)
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	if typ == redisTypeNone {
		conn.WriteInt(0)
		return
	}
	if typ != redisTypeStream {
		conn.WriteError(wrongTypeMessage)
		return
	}
	meta, found, err := r.loadStreamMetaAt(r.handlerContext(conn),
		cmd.Args[1], readTS)
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	if found {
		conn.WriteInt64(meta.Length)
		return
	}
	stream, err := r.loadStreamAt(r.handlerContext(conn),
		cmd.Args[1], readTS)
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	conn.WriteInt64(int64(len(stream.Entries)))
}

// xrangeOptionsIndex is the index of the first option after
// XRANGE/XREVRANGE key start end.
const xrangeOptionsIndex = 4

func parseRangeStreamCount(args [][]byte) (int, error) {
	count := -1
	// Options start after XRANGE key start end. Walk them as a shrinking
	// slice so every index is bounded by an explicit length check.
	var opts [][]byte
	if len(args) > xrangeOptionsIndex {
		opts = args[xrangeOptionsIndex:]
	}
	for len(opts) > 0 {
		if len(opts) < redisPairWidth || !strings.EqualFold(string(opts[0]), redisKeywordCount) {
			return 0, errors.New("ERR syntax error")
		}
		nextCount, err := strconv.Atoi(string(opts[1]))
		if err != nil || nextCount < 0 {
			return 0, errors.New("ERR syntax error")
		}
		count = nextCount
		opts = opts[redisPairWidth:]
	}
	// Clamp client-supplied COUNT for XRANGE / XREVRANGE the same way XREAD
	// clamps it (parseXReadCountArg). The negative sentinel -1 (no COUNT)
	// is preserved unchanged so the unbounded path still trips
	// maxWideColumnItems guard inside rangeStreamNewLayout.
	if count > maxWideColumnItems {
		count = maxWideColumnItems
	}
	return count, nil
}

func streamEntryMatchesRange(entryID, startRaw, endRaw string, reverse bool) bool {
	if reverse {
		return streamWithinUpper(entryID, startRaw) && streamWithinLower(entryID, endRaw)
	}
	return streamWithinLower(entryID, startRaw) && streamWithinUpper(entryID, endRaw)
}

func selectForwardStreamRangeEntries(entries []redisStreamEntry, startRaw, endRaw string, count int) []redisStreamEntry {
	selected := make([]redisStreamEntry, 0, len(entries))
	for _, entry := range entries {
		if !streamEntryMatchesRange(entry.ID, startRaw, endRaw, false) {
			continue
		}
		selected = append(selected, entry)
		if count >= 0 && len(selected) >= count {
			break
		}
	}
	return selected
}

func selectReverseStreamRangeEntries(entries []redisStreamEntry, startRaw, endRaw string, count int) []redisStreamEntry {
	selected := make([]redisStreamEntry, 0, len(entries))
	for i := len(entries) - 1; i >= 0; i-- {
		if !streamEntryMatchesRange(entries[i].ID, startRaw, endRaw, true) {
			continue
		}
		selected = append(selected, entries[i])
		if count >= 0 && len(selected) >= count {
			break
		}
	}
	return selected
}

func selectStreamRangeEntries(entries []redisStreamEntry, startRaw, endRaw string, reverse bool, count int) []redisStreamEntry {
	if reverse {
		return selectReverseStreamRangeEntries(entries, startRaw, endRaw, count)
	}
	return selectForwardStreamRangeEntries(entries, startRaw, endRaw, count)
}

func (r *RedisServer) rangeStream(conn redcon.Conn, cmd redcon.Command, reverse bool) {
	if !r.requireRequestContext(conn) {
		return
	}

	count, err := parseRangeStreamCount(cmd.Args)
	if err != nil {
		writeRedisError(conn, err)
		return
	}

	readTS, err := r.leasedSnapshotReadTS(r.handlerContext(conn), cmd.Args[1])
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	r.rangeStreamAt(conn, cmd, reverse, count, readTS)
}

func (r *RedisServer) rangeStreamAt(conn redcon.Conn, cmd redcon.Command, reverse bool, count int, readTS uint64) {
	typ, err := r.keyTypeAtExpect(r.handlerContext(conn),
		cmd.Args[1], readTS, redisTypeStream)
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	if typ == redisTypeNone {
		conn.WriteArray(0)
		return
	}
	if typ != redisTypeStream {
		conn.WriteError(wrongTypeMessage)
		return
	}

	startRaw, endRaw := string(cmd.Args[2]), string(cmd.Args[3])

	meta, metaFound, err := r.loadStreamMetaAt(r.handlerContext(conn),
		cmd.Args[1], readTS)
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	if metaFound {
		selected, err := r.rangeStreamNewLayout(r.handlerContext(conn),
			cmd.Args[1], readTS, meta, startRaw, endRaw, reverse, count)
		if err != nil {
			writeRedisError(conn, err)
			return
		}
		writeStreamEntries(conn, selected)
		return
	}

	stream, err := r.loadStreamAt(r.handlerContext(conn),
		cmd.Args[1], readTS)
	if err != nil {
		writeRedisError(conn, err)
		return
	}
	selected := selectStreamRangeEntries(stream.Entries, startRaw, endRaw, reverse, count)
	writeStreamEntries(conn, selected)
}

// rangeStreamNewLayout serves XRANGE / XREVRANGE from the entry-per-key
// layout via a bounded range scan. The (start, end) inputs are the raw
// command bounds — "-", "+", "(1000-0", or "1000-0" — and are converted to
// binary scan bounds so only the selected entries are unmarshaled.
func (r *RedisServer) rangeStreamNewLayout(
	ctx context.Context, key []byte, readTS uint64,
	meta store.StreamMeta,
	startRaw, endRaw string, reverse bool, count int,
) ([]redisStreamEntry, error) {
	prefix := store.StreamEntryScanPrefix(key)
	kvs, err := r.scanStreamRangeKVs(ctx, key, prefix, meta, readTS, startRaw, endRaw, reverse, count)
	if err != nil {
		return nil, err
	}
	entries := make([]redisStreamEntry, 0, len(kvs))
	for _, pair := range kvs {
		entry, err := unmarshalStreamEntry(pair.Value)
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

func (r *RedisServer) scanStreamRangeKVs(
	ctx context.Context, key, prefix []byte, meta store.StreamMeta, readTS uint64,
	startRaw, endRaw string, reverse bool, count int,
) ([]*store.KVPair, error) {
	scanStart, scanEnd, ok, err := streamScanBounds(prefix, startRaw, endRaw, reverse)
	if err != nil || !ok {
		return nil, err
	}
	scanStart = laterScanStart(scanStart, store.StreamEntryScanStart(key, meta))
	if scanEnd != nil && bytes.Compare(scanStart, scanEnd) >= 0 {
		return nil, nil
	}
	limit := count
	unbounded := limit <= 0
	if unbounded {
		limit = maxWideScanLimit
	}
	var kvs []*store.KVPair
	if reverse {
		kvs, err = requestReverseScanAt(ctx, r.store, scanStart, scanEnd, limit, readTS)
	} else {
		kvs, err = requestScanAt(ctx, r.store, scanStart, scanEnd, limit, readTS)
	}
	if err != nil {
		return nil, cockerrors.WithStack(err)
	}
	// An XRANGE/XREVRANGE without COUNT on a pathological stream must
	// not be able to pull maxWideScanLimit entries into a single reply.
	// Mirror scanStreamEntriesAt's guard.
	if unbounded && len(kvs) > maxWideColumnItems {
		return nil, cockerrors.Wrapf(ErrCollectionTooLarge, "stream %q exceeds %d entries", key, maxWideColumnItems)
	}
	return kvs, nil
}

func laterScanStart(a, b []byte) []byte {
	if bytes.Compare(a, b) < 0 {
		return b
	}
	return a
}

// streamScanBounds maps the raw XRANGE / XREVRANGE bounds to half-open
// [start, end) scan bounds over the entry prefix. For reverse scans,
// the ReverseScanAt convention is still [start, end) with results in
// descending order starting from just-before(end).
//
// Returns ok=false when the bounds define an empty range (e.g. start > end),
// in which case the caller should emit an empty array.
func streamScanBounds(prefix []byte, startRaw, endRaw string, reverse bool) ([]byte, []byte, bool, error) {
	var lowRaw, highRaw string
	if reverse {
		// XREVRANGE takes (high, low).
		highRaw, lowRaw = startRaw, endRaw
	} else {
		lowRaw, highRaw = startRaw, endRaw
	}

	start, err := streamBoundLow(prefix, lowRaw)
	if err != nil {
		return nil, nil, false, err
	}
	end, err := streamBoundHigh(prefix, highRaw)
	if err != nil {
		return nil, nil, false, err
	}
	if bytes.Compare(start, end) >= 0 {
		return nil, nil, false, nil
	}
	return start, end, true, nil
}

// streamBoundLow returns the inclusive lower bound of the scan in binary form.
// When the bound is "(ID" (exclusive) and ID is the largest representable
// stream ID, the scan-end sentinel is returned so streamScanBounds'
// start >= end check collapses the range to empty; otherwise the scan
// would silently include the exclusive bound entry.
func streamBoundLow(prefix []byte, raw string) ([]byte, error) {
	if raw == "-" {
		return prefix, nil
	}
	exclusive := strings.HasPrefix(raw, "(")
	if exclusive {
		raw = raw[1:]
	}
	ms, seq, ok := parseStreamBoundID(raw, false, exclusive)
	if !ok {
		return nil, errors.New("ERR Invalid stream ID specified as stream command argument")
	}
	if exclusive {
		switch {
		case seq < ^uint64(0):
			seq++
		case ms < ^uint64(0):
			ms++
			seq = 0
		default:
			return store.PrefixScanEnd(prefix), nil
		}
	}
	return appendStreamKey(prefix, ms, seq), nil
}

// streamBoundHigh returns the exclusive upper bound of the scan in binary form.
func streamBoundHigh(prefix []byte, raw string) ([]byte, error) {
	if raw == "+" {
		return store.PrefixScanEnd(prefix), nil
	}
	exclusive := strings.HasPrefix(raw, "(")
	if exclusive {
		raw = raw[1:]
	}
	ms, seq, ok := parseStreamBoundID(raw, true, exclusive)
	if !ok {
		return nil, errors.New("ERR Invalid stream ID specified as stream command argument")
	}
	if !exclusive {
		switch {
		case seq < ^uint64(0):
			seq++
		case ms < ^uint64(0):
			ms++
			seq = 0
		default:
			return store.PrefixScanEnd(prefix), nil
		}
	}
	return appendStreamKey(prefix, ms, seq), nil
}

// parseStreamBoundID accepts both the strict ms-seq form and the shorthand
// "ms" form that Redis XRANGE/XREVRANGE allow. Redis interprets a shorthand
// ID differently depending on position and exclusivity:
//
//   - Lower bound inclusive ("5"): expand to 5-0; scan starts at 5-0.
//   - Lower bound exclusive ("(5"): expand to 5-0; caller shifts +1 → 5-1.
//   - Upper bound inclusive ("5"): expand to 5-MaxUint64; caller shifts +1 → 6-0 (exclusive upper).
//   - Upper bound exclusive ("(5"): expand to 5-0; scan stops at 5-0 (excludes all ms=5 entries).
//
// The rule is: seq = MaxUint64 when upper && !exclusive (need to include the
// full ms row before the caller's inclusive→exclusive shift), seq = 0
// otherwise. Full ms-seq IDs pass through unchanged.
func parseStreamBoundID(raw string, upper, exclusive bool) (uint64, uint64, bool) {
	if strings.IndexByte(raw, '-') >= 0 {
		parsed, ok := tryParseRedisStreamID(raw)
		if !ok {
			return 0, 0, false
		}
		return parsed.ms, parsed.seq, true
	}
	ms, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	// Upper inclusive bounds need seq=MaxUint64 so the caller's +1 shift
	// produces (ms+1)-0, covering the entire ms row. All other
	// combinations use seq=0: lower inclusive starts at ms-0, lower
	// exclusive starts at ms-0 then the caller shifts to ms-1, and upper
	// exclusive stops before ms-0 (excluding the whole ms).
	if upper && !exclusive {
		return ms, ^uint64(0), true
	}
	return ms, 0, true
}

func appendStreamKey(prefix []byte, ms, seq uint64) []byte {
	out := make([]byte, 0, len(prefix)+store.StreamIDBytes)
	out = append(out, prefix...)
	out = append(out, store.EncodeStreamID(ms, seq)...)
	return out
}

func streamWithinLower(entryID, raw string) bool {
	if raw == "-" {
		return true
	}
	exclusive := strings.HasPrefix(raw, "(")
	if exclusive {
		raw = raw[1:]
	}
	cmp := compareRedisStreamID(entryID, raw)
	if exclusive {
		return cmp > 0
	}
	return cmp >= 0
}

func streamWithinUpper(entryID, raw string) bool {
	if raw == "+" {
		return true
	}
	exclusive := strings.HasPrefix(raw, "(")
	if exclusive {
		raw = raw[1:]
	}
	cmp := compareRedisStreamID(entryID, raw)
	if exclusive {
		return cmp < 0
	}
	return cmp <= 0
}
