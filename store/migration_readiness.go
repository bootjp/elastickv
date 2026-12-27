package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"
	"sort"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const (
	targetReadinessCodecVersionV1    byte = 1
	targetReadinessCodecVersion      byte = 2
	targetReadinessGuardCodecVersion byte = 3
	targetReadinessArmedFlag         byte = 1
	targetReadinessSourceWrite       byte = 1
	targetReadinessSourceRead        byte = 2
	targetReadinessTrackWrites       byte = 4
	targetReadinessTransferSizeGuard byte = 8
)

// MigrationTransferSizeGuardVersion is independent of the ownership protocol
// and does not change the admission contract of legacy write trackers.
const MigrationTransferSizeGuardVersion uint32 = 1

// invalidReadinessState marks a validation verdict so apply can tell it apart
// from a replica-local persistence failure: the former is a pure function of
// the request and must stay an ordinary rejection, the latter must halt.
func invalidReadinessState(msg string) error {
	return errors.WithStack(errors.Mark(errors.New(msg), ErrInvalidReadinessState))
}

func validateTargetStagedReadinessState(state TargetStagedReadinessState) error {
	switch {
	case state.JobID == 0:
		return invalidReadinessState("target staged readiness job_id is required")
	case state.MigrationJobID == 0:
		return invalidReadinessState("target staged readiness migration_job_id is required")
	case state.Armed && state.MinWriteTSExclusive == 0:
		return invalidReadinessState("target staged readiness min_write_ts_exclusive is required when armed")
	case state.RouteEnd != nil && bytes.Compare(state.RouteStart, state.RouteEnd) >= 0:
		return invalidReadinessState("target staged readiness route range is invalid")
	}
	return validateSourceMigrationControlState(state)
}

func validateSourceMigrationControlState(state TargetStagedReadinessState) error {
	if err := validateMigrationTransferSizeGuard(state); err != nil {
		return err
	}
	if state.SourceReadFence && !state.SourceWriteFence {
		return invalidReadinessState("source read fence requires source write fence")
	}
	if (state.SourceWriteFence || state.SourceReadFence) && state.RetentionPinTS == 0 {
		return invalidReadinessState("source migration control retention pin is required")
	}
	if state.TrackWrites && state.RetentionPinTS == 0 {
		return invalidReadinessState("migration write tracker retention pin is required")
	}
	return nil
}

func validateMigrationTransferSizeGuard(state TargetStagedReadinessState) error {
	if state.TransferSizeGuardVersion != 0 &&
		(state.TransferSizeGuardVersion != MigrationTransferSizeGuardVersion || !state.Armed || !state.TrackWrites) {
		return invalidReadinessState("transfer size guard requires supported version and armed source tracker")
	}
	return nil
}

func (s *mvccStore) ApplyTargetStagedReadiness(ctx context.Context, state TargetStagedReadinessState) error {
	if sc := s.memoryEntryScope(ctx); sc != nil {
		return s.stageMemoryReadiness(ctx, sc, state, 0)
	}
	if err := validateTargetStagedReadinessState(state); err != nil {
		return err
	}
	s.applyMu.Lock()
	s.mtx.Lock()
	defer s.applyMu.Unlock()
	defer s.mtx.Unlock()
	if _, retired := s.migrationRetired[state.JobID]; retired {
		return errors.WithStack(ErrMigrationRetired)
	}
	cloned := cloneTargetStagedReadinessState(state)
	s.migrationReadiness[state.JobID] = cloned
	s.migrationReadinessCache = upsertTargetStagedReadinessStateCache(s.migrationReadinessCache, cloned)
	if state.Armed {
		s.lastCommitTS = max(s.lastCommitTS, state.MinWriteTSExclusive)
		s.migrationHLCFloors[state.JobID] = max(s.migrationHLCFloors[state.JobID], state.MinWriteTSExclusive)
	}
	return nil
}

func (s *mvccStore) ApplyTargetStagedReadinessAt(ctx context.Context, state TargetStagedReadinessState, index uint64) error {
	if sc := s.memoryEntryScope(ctx); sc != nil {
		return s.stageMemoryReadiness(ctx, sc, state, index)
	}
	return s.ApplyTargetStagedReadiness(ctx, state)
}

func (s *mvccStore) MigrationTargetReadinessStates(ctx context.Context) ([]TargetStagedReadinessState, error) {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.MigrationTargetReadinessStates(ctx)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	return mergedEntryReadiness(s.migrationReadinessCache, s.readinessOverlay), nil
}

func (s *pebbleStore) ApplyTargetStagedReadiness(ctx context.Context, state TargetStagedReadinessState) error {
	if sc := s.raftEntryScopeFrom(ctx); sc != nil {
		return s.stageEntryReadiness(ctx, sc, state, 0)
	}
	return s.applyTargetStagedReadiness(state, 0, false)
}

func (s *pebbleStore) ApplyTargetStagedReadinessAt(ctx context.Context, state TargetStagedReadinessState, appliedIndex uint64) error {
	if sc := s.raftEntryScopeFrom(ctx); sc != nil {
		return s.stageEntryReadiness(ctx, sc, state, appliedIndex)
	}
	return s.applyTargetStagedReadiness(state, appliedIndex, true)
}

func (s *pebbleStore) applyTargetStagedReadiness(state TargetStagedReadinessState, appliedIndex uint64, raftApply bool) error {
	if err := validateTargetStagedReadinessState(state); err != nil {
		return err
	}
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.checkMigrationNotRetiredLocked(state.JobID); err != nil {
		return err
	}

	writeAppliedIndex, err := s.shouldWriteAppliedIndexLocked(appliedIndex)
	if err != nil {
		return err
	}

	batch := s.db.NewBatch()
	defer func() { _ = batch.Close() }()
	if err := s.keys.stageTargetReadinessGuard(batch, state, appliedIndex, writeAppliedIndex); err != nil {
		return err
	}

	// The clock floor must survive the same crash boundary as the guard and
	// applied index, even when the moved range contains no imported versions.
	floor := uint64(0)
	if state.Armed {
		floor = state.MinWriteTSExclusive
	}
	unlock, lastTS, err := s.stageMigrationClockMetadata(batch, state.JobID, floor)
	if err != nil {
		return err
	}
	defer unlock()
	writeOpts := s.directApplyWriteOpts()
	if raftApply {
		writeOpts = s.raftApplyWriteOpts()
	}
	if err := batch.Commit(writeOpts); err != nil {
		return errors.WithStack(err)
	}
	s.lastCommitTS = lastTS
	s.migrationReadinessCache = upsertTargetStagedReadinessStateCache(s.migrationReadinessCache, state)
	return nil
}

func (f pebbleKeyFormat) stageTargetReadinessGuard(batch *pebble.Batch, state TargetStagedReadinessState, appliedIndex uint64, writeAppliedIndex bool) error {
	if err := batch.Set(f.meta(migrationReadyKey(state.JobID)), encodeTargetStagedReadinessState(state), nil); err != nil {
		return errors.WithStack(err)
	}
	if writeAppliedIndex {
		return setPebbleUint64InBatch(batch, f.meta(metaAppliedIndexBytes), appliedIndex)
	}
	return nil
}

func (s *pebbleStore) MigrationTargetReadinessStates(ctx context.Context) ([]TargetStagedReadinessState, error) {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if sc := s.raftEntryScopeFrom(ctx); sc != nil {
		return mergedEntryReadiness(s.migrationReadinessCache, sc.readiness), nil
	}
	return cloneTargetStagedReadinessStates(s.migrationReadinessCache), nil
}

func (s *pebbleStore) loadPebbleTargetReadinessStatesFromDB() ([]TargetStagedReadinessState, error) {
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: s.keys.meta([]byte(migrationReadyPrefix)),
		UpperBound: PrefixScanEnd(s.keys.meta([]byte(migrationReadyPrefix))),
	})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer iter.Close()

	var out []TargetStagedReadinessState
	for valid := iter.First(); valid; valid = iter.Next() {
		if !isTargetReadinessRecordKey(s.keys.rawMetadata(iter.Key())) {
			continue
		}
		state, ok := decodeTargetStagedReadinessState(iter.Value())
		if !ok {
			return nil, errors.New("corrupt target staged readiness state")
		}
		out = append(out, state)
	}
	if err := iter.Error(); err != nil {
		return nil, errors.WithStack(err)
	}
	sortTargetStagedReadinessStates(out)
	return out, nil
}

func isTargetReadinessRecordKey(rawKey []byte) bool {
	return len(rawKey) == len(migrationReadyPrefix)+migrationUint64Bytes &&
		bytes.HasPrefix(rawKey, []byte(migrationReadyPrefix))
}

func encodeTargetStagedReadinessState(state TargetStagedReadinessState) []byte {
	buf := make([]byte, 0, targetReadinessEncodedSize(state))
	buf = append(buf, targetReadinessCodecVersion)
	if state.TransferSizeGuardVersion != 0 {
		buf[0] = targetReadinessGuardCodecVersion
	}
	if state.Armed {
		buf = append(buf, targetReadinessArmedFlag)
	} else {
		buf = append(buf, 0)
	}
	var sourceFlags byte
	if state.SourceWriteFence {
		sourceFlags |= targetReadinessSourceWrite
	}
	if state.SourceReadFence {
		sourceFlags |= targetReadinessSourceRead
	}
	if state.TrackWrites {
		sourceFlags |= targetReadinessTrackWrites
	}
	if state.TransferSizeGuardVersion == MigrationTransferSizeGuardVersion {
		sourceFlags |= targetReadinessTransferSizeGuard
	}
	buf = append(buf, sourceFlags)
	buf = binary.BigEndian.AppendUint64(buf, state.JobID)
	buf = binary.BigEndian.AppendUint64(buf, state.ExpectedCutoverVersion)
	buf = binary.BigEndian.AppendUint64(buf, state.MigrationJobID)
	buf = binary.BigEndian.AppendUint64(buf, state.MinWriteTSExclusive)
	buf = binary.BigEndian.AppendUint64(buf, state.RetentionPinTS)
	buf = binary.BigEndian.AppendUint64(buf, state.MinAdmittedTS)
	buf = appendVarBytes(buf, state.RouteStart)
	if state.RouteEnd == nil {
		buf = append(buf, 0)
		return buf
	}
	buf = append(buf, 1)
	return appendVarBytes(buf, state.RouteEnd)
}

func decodeTargetStagedReadinessState(data []byte) (TargetStagedReadinessState, bool) {
	state, rest, ok := decodeTargetReadinessHeader(data)
	if !ok {
		return TargetStagedReadinessState{}, false
	}
	if !decodeTargetReadinessRange(&state, rest) {
		return TargetStagedReadinessState{}, false
	}
	if err := validateTargetStagedReadinessState(state); err != nil {
		return TargetStagedReadinessState{}, false
	}
	return state, true
}

func decodeTargetReadinessHeader(data []byte) (TargetStagedReadinessState, []byte, bool) {
	if len(data) == 0 {
		return TargetStagedReadinessState{}, nil, false
	}
	if data[0] == targetReadinessCodecVersionV1 {
		return decodeTargetReadinessHeaderV1(data)
	}
	if len(data) < 3+6*migrationUint64Bytes || (data[0] != targetReadinessCodecVersion && data[0] != targetReadinessGuardCodecVersion) {
		return TargetStagedReadinessState{}, nil, false
	}
	if data[1] != 0 && data[1] != targetReadinessArmedFlag {
		return TargetStagedReadinessState{}, nil, false
	}
	sourceFlags := data[2]
	if !validTargetReadinessSourceFlags(data[0], sourceFlags) {
		return TargetStagedReadinessState{}, nil, false
	}
	state := TargetStagedReadinessState{
		Armed:            data[1] == targetReadinessArmedFlag,
		SourceWriteFence: sourceFlags&targetReadinessSourceWrite != 0,
		SourceReadFence:  sourceFlags&targetReadinessSourceRead != 0,
		TrackWrites:      sourceFlags&targetReadinessTrackWrites != 0,
	}
	if sourceFlags&targetReadinessTransferSizeGuard != 0 {
		state.TransferSizeGuardVersion = MigrationTransferSizeGuardVersion
	}
	rest := data[3:]
	state.JobID = binary.BigEndian.Uint64(rest[:migrationUint64Bytes])
	rest = rest[migrationUint64Bytes:]
	state.ExpectedCutoverVersion = binary.BigEndian.Uint64(rest[:migrationUint64Bytes])
	rest = rest[migrationUint64Bytes:]
	state.MigrationJobID = binary.BigEndian.Uint64(rest[:migrationUint64Bytes])
	rest = rest[migrationUint64Bytes:]
	state.MinWriteTSExclusive = binary.BigEndian.Uint64(rest[:migrationUint64Bytes])
	rest = rest[migrationUint64Bytes:]
	state.RetentionPinTS = binary.BigEndian.Uint64(rest[:migrationUint64Bytes])
	rest = rest[migrationUint64Bytes:]
	state.MinAdmittedTS = binary.BigEndian.Uint64(rest[:migrationUint64Bytes])
	rest = rest[migrationUint64Bytes:]
	return state, rest, true
}

func validTargetReadinessSourceFlags(version, sourceFlags byte) bool {
	allowedFlags := targetReadinessSourceWrite | targetReadinessSourceRead | targetReadinessTrackWrites
	if version == targetReadinessGuardCodecVersion {
		allowedFlags |= targetReadinessTransferSizeGuard
		if sourceFlags&targetReadinessTransferSizeGuard == 0 {
			return false
		}
	}
	return sourceFlags & ^allowedFlags == 0
}

func decodeTargetReadinessHeaderV1(data []byte) (TargetStagedReadinessState, []byte, bool) {
	if len(data) < 2+4*migrationUint64Bytes || data[1] != 0 && data[1] != targetReadinessArmedFlag {
		return TargetStagedReadinessState{}, nil, false
	}
	state := TargetStagedReadinessState{Armed: data[1] == targetReadinessArmedFlag}
	rest := data[2:]
	state.JobID = binary.BigEndian.Uint64(rest[:migrationUint64Bytes])
	rest = rest[migrationUint64Bytes:]
	state.ExpectedCutoverVersion = binary.BigEndian.Uint64(rest[:migrationUint64Bytes])
	rest = rest[migrationUint64Bytes:]
	state.MigrationJobID = binary.BigEndian.Uint64(rest[:migrationUint64Bytes])
	rest = rest[migrationUint64Bytes:]
	state.MinWriteTSExclusive = binary.BigEndian.Uint64(rest[:migrationUint64Bytes])
	rest = rest[migrationUint64Bytes:]
	return state, rest, true
}

func decodeTargetReadinessRange(state *TargetStagedReadinessState, data []byte) bool {
	routeStart, rest, ok := readVarBytes(data)
	if !ok || len(rest) == 0 {
		return false
	}
	state.RouteStart = routeStart
	endPresent := rest[0]
	rest = rest[1:]
	if endPresent == 0 {
		return len(rest) == 0
	}
	if endPresent != 1 {
		return false
	}
	state.RouteEnd, rest, ok = readVarBytes(rest)
	return ok && len(rest) == 0
}

func targetReadinessEncodedSize(state TargetStagedReadinessState) int {
	size := 3 + 6*migrationUint64Bytes + binary.MaxVarintLen64 + len(state.RouteStart) + 1
	if state.RouteEnd != nil {
		size += binary.MaxVarintLen64 + len(state.RouteEnd)
	}
	return size
}

func appendVarBytes(dst []byte, value []byte) []byte {
	dst = binary.AppendUvarint(dst, lenAsUint64(len(value)))
	return append(dst, value...)
}

func readVarBytes(data []byte) ([]byte, []byte, bool) {
	l, n := binary.Uvarint(data)
	if n <= 0 {
		return nil, nil, false
	}
	rest := data[n:]
	if l > lenAsUint64(len(rest)) {
		return nil, nil, false
	}
	return bytes.Clone(rest[:l]), rest[l:], true
}

func cloneTargetStagedReadinessState(state TargetStagedReadinessState) TargetStagedReadinessState {
	return TargetStagedReadinessState{
		JobID:                    state.JobID,
		RouteStart:               bytes.Clone(state.RouteStart),
		RouteEnd:                 bytes.Clone(state.RouteEnd),
		ExpectedCutoverVersion:   state.ExpectedCutoverVersion,
		MigrationJobID:           state.MigrationJobID,
		MinWriteTSExclusive:      state.MinWriteTSExclusive,
		Armed:                    state.Armed,
		SourceWriteFence:         state.SourceWriteFence,
		SourceReadFence:          state.SourceReadFence,
		RetentionPinTS:           state.RetentionPinTS,
		TrackWrites:              state.TrackWrites,
		MinAdmittedTS:            state.MinAdmittedTS,
		TransferSizeGuardVersion: state.TransferSizeGuardVersion,
	}
}

func cloneTargetStagedReadinessStates(states []TargetStagedReadinessState) []TargetStagedReadinessState {
	if len(states) == 0 {
		return nil
	}
	out := make([]TargetStagedReadinessState, 0, len(states))
	for _, state := range states {
		out = append(out, cloneTargetStagedReadinessState(state))
	}
	return out
}

func upsertTargetStagedReadinessStateCache(cache []TargetStagedReadinessState, state TargetStagedReadinessState) []TargetStagedReadinessState {
	cache = slices.Clone(cache)
	cloned := cloneTargetStagedReadinessState(state)
	for i := range cache {
		if cache[i].JobID == cloned.JobID {
			cache[i] = cloned
			return cache
		}
	}
	cache = append(cache, cloned)
	sortTargetStagedReadinessStates(cache)
	return cache
}

func sortTargetStagedReadinessStates(states []TargetStagedReadinessState) {
	sort.Slice(states, func(i, j int) bool {
		return states[i].JobID < states[j].JobID
	})
}

var _ MigrationTargetReadinessReader = (*mvccStore)(nil)
var _ MigrationTargetReadinessReader = (*pebbleStore)(nil)
var _ MigrationTargetReadinessWriter = (*mvccStore)(nil)
var _ MigrationTargetReadinessWriter = (*pebbleStore)(nil)
var _ MigrationTargetReadinessRaftWriter = (*mvccStore)(nil)
var _ MigrationTargetReadinessRaftWriter = (*pebbleStore)(nil)

// MigrationReadinessForJob returns the guard from the current indexed view.
func (s *pebbleStore) MigrationReadinessForJob(ctx context.Context, job uint64) (TargetStagedReadinessState, error) {
	if err := ctx.Err(); err != nil {
		return TargetStagedReadinessState{}, errors.WithStack(err)
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return TargetStagedReadinessState{}, err
	}
	var reader pebble.Reader = s.db
	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		if scope.db != s.db {
			return TargetStagedReadinessState{}, ErrRaftEntryStoreSwapped
		}
		reader = scope.batch
	}
	raw, closer, err := reader.Get(s.keys.meta(migrationReadyKey(job)))
	if errors.Is(err, pebble.ErrNotFound) {
		return TargetStagedReadinessState{}, ErrKeyNotFound
	}
	if err != nil {
		return TargetStagedReadinessState{}, errors.WithStack(err)
	}
	state, valid := decodeTargetStagedReadinessState(raw)
	state = cloneTargetStagedReadinessState(state)
	if err := closer.Close(); err != nil {
		return TargetStagedReadinessState{}, errors.WithStack(err)
	}
	if !valid || state.JobID != job {
		return TargetStagedReadinessState{}, errors.WithStack(ErrMigrationOwnership)
	}
	return state, nil
}

var ErrV4TxnLockScanBudget = errors.New("V4 source lock scan exceeded its legacy physical work limit")

// ScanV4TxnLocks visits a bounded number of candidates, including invisible
// rows. The local leader submits the resulting logical cursor to Raft.
func (s *pebbleStore) ScanV4TxnLocks(ctx context.Context, start []byte, limit int) ([]*KVPair, []byte, error) {
	if start == nil {
		start = txnLockKeyPrefix
	}
	const maxTxnLockCandidates = 1024
	if !bytes.HasPrefix(start, txnLockKeyPrefix) || limit <= 0 || limit > maxTxnLockCandidates {
		return nil, nil, errors.WithStack(ErrMigrationOwnership)
	}
	var last []byte
	// The legacy version-skip probe has a separate fixed bound per
	// invocation. This budget also counts fallback iterator steps,
	// interleaved exact lookups, and prefix recovery.
	legacyWork := limit * scanVersionProbeLimit
	rows, more, err := s.scanPageWithPhysicalLimit(ctx, pebbleScanOptions{
		start: start, end: PrefixScanEnd(txnLockKeyPrefix), readTS: ^uint64(0),
		limit: limit + 1, workLimit: limit, lastCandidate: &last, legacyWork: &legacyWork,
	})
	if err != nil || !more {
		return rows, nil, err
	}
	if last == nil {
		return nil, nil, errors.WithStack(ErrMigrationOwnership)
	}
	return rows, append(last, 0), nil
}

const (
	maxV4ReadinessRecords    = 64
	maxV4ReadinessFloorBytes = 4096
	maxV4ReadinessRouteBytes = 1 << 20
)

// CheckV4MigrationReadinessBudget bounds callers that use legacy readiness
// enumeration before publishing a protected participant record. Its callers
// run under serialized Raft application.
func (s *pebbleStore) CheckV4MigrationReadinessBudget(ctx context.Context, next *TargetStagedReadinessState) error {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if !s.v4ReadinessCacheFits(next) {
		return errors.WithStack(ErrMigrationOwnership)
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return err
	}
	raw, closer, err := s.raftEntryReader(ctx).Get(s.keys.meta(migrationHLCFloorMetaKeyBytes))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	defer closer.Close()
	return checkV4ReadinessFloorBudget(raw, next)
}

func checkV4ReadinessFloorBudget(raw []byte, next *TargetStagedReadinessState) error {
	if len(raw) > maxV4ReadinessFloorBytes {
		return errors.WithStack(ErrMigrationOwnership)
	}
	if next == nil {
		return nil
	}
	floors, valid := decodeMigrationHLCFloors(raw)
	if !valid {
		return errors.New("corrupt migration HLC floor metadata")
	}
	floors[next.JobID] = max(floors[next.JobID], next.MinWriteTSExclusive)
	if len(encodeMigrationHLCFloors(floors)) > maxV4ReadinessFloorBytes {
		return errors.WithStack(ErrMigrationOwnership)
	}
	return nil
}

func (s *pebbleStore) v4ReadinessCacheFits(next *TargetStagedReadinessState) bool {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	count := len(s.migrationReadinessCache)
	if count > maxV4ReadinessRecords {
		return false
	}
	size := 0
	for _, state := range s.migrationReadinessCache {
		if next != nil && state.JobID == next.JobID {
			count--
			continue
		}
		size += len(state.RouteStart) + len(state.RouteEnd)
	}
	if next != nil {
		count++
		size += len(next.RouteStart) + len(next.RouteEnd)
	}
	return count <= maxV4ReadinessRecords && size <= maxV4ReadinessRouteBytes
}

const scanVersionProbeLimit = 128
