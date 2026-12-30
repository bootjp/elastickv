package kv

import (
	"bytes"
	"context"
	"reflect"
	"sync"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

var ErrReadSnapshotScope = errors.New("read snapshot does not belong to this request")
var ErrReadRequestClosed = errors.New("read request is closed")
var ErrReadSnapshotKeyScope = errors.New("read key is outside the fenced snapshot scope")
var ErrReadSnapshotUnissued = errors.New("read snapshot was not issued by this request")

type readRequestKey struct{}

// ReadSnapshot is a request-local capability, not an integer timestamp. Its
// zero value is invalid. Copying a snapshot does not extend its owner's lifetime.
type ReadSnapshot struct {
	owner         *ReadRequest
	timestamp     ReadTimestamp
	keys          [][]byte
	groups        map[uint64]struct{}
	stableTargets bool
}

// Timestamp exposes the value for transaction metadata and diagnostics only.
// Get and Scan require the capability itself.
func (s ReadSnapshot) Timestamp() uint64                   { return s.timestamp.Timestamp() }
func (s ReadSnapshot) TransactionTimestamp() ReadTimestamp { return s.timestamp }

// ReadRequest owns snapshots and joins its reads before releasing their pins.
// Create one at ingress and defer Close; use Context for every derived context.
// A later request always has a different identity, even with the same parent.
type ReadRequest struct {
	mu           sync.RWMutex
	childrenMu   sync.Mutex
	parent       *ReadRequest
	children     map[*ReadRequest]struct{}
	closeDone    chan struct{}
	ctx          context.Context
	cancel       context.CancelFunc
	coord        Coordinator
	st           store.MVCCStore
	shards       *ShardStore
	tracker      *ActiveTimestampTracker
	closed       bool
	sharded      bool // Preserve a type match even for a typed nil *ShardStore.
	issued       map[uint64]ReadSnapshot
	prepareProof map[uint64]snapshotPrepareBoundary
	pins         []*ActiveTimestampToken
}

func NewReadRequest(ctx context.Context, coord Coordinator, st store.MVCCStore, tracker *ActiveTimestampTracker) *ReadRequest {
	parent, cancel := context.WithCancel(ctx)
	r := &ReadRequest{cancel: cancel, coord: coord, st: st, tracker: tracker, issued: make(map[uint64]ReadSnapshot), children: make(map[*ReadRequest]struct{}), closeDone: make(chan struct{})}
	r.shards, r.sharded = st.(*ShardStore)
	r.ctx = context.WithValue(parent, readRequestKey{}, r)
	if enclosing, ok := ReadRequestFromContext(ctx); ok {
		enclosing.childrenMu.Lock()
		if enclosing.ctx.Err() == nil {
			enclosing.children[r] = struct{}{}
			r.parent = enclosing
		} else {
			cancel()
		}
		enclosing.childrenMu.Unlock()
	}
	return r
}

func (r *ReadRequest) Context() context.Context { return r.ctx }
func ReadRequestFromContext(ctx context.Context) (*ReadRequest, bool) {
	if ctx == nil {
		return nil, false
	}
	r, ok := ctx.Value(readRequestKey{}).(*ReadRequest)
	return r, ok
}

// MatchesStore prevents a request's snapshot from being resolved against a
// different adapter/store. Store implementations must have stable identities.
func (r *ReadRequest) MatchesStore(st any) bool {
	return st != nil && r.st != nil && reflect.TypeOf(st).Comparable() && reflect.TypeOf(r.st).Comparable() && st == r.st
}

func (r *ReadRequest) Close() {
	if r.cancel != nil {
		r.cancel()
	}
	r.mu.Lock()
	if r.closed {
		done := r.closeDone
		r.mu.Unlock()
		if done != nil {
			<-done
		}
		return
	}
	r.closed = true
	if r.closeDone == nil {
		r.closeDone = make(chan struct{})
	}
	pins := r.pins
	r.pins = nil
	r.issued = nil
	r.mu.Unlock()
	r.childrenMu.Lock()
	children := r.children
	r.children = nil
	r.childrenMu.Unlock()
	for child := range children {
		child.Close()
	}
	for _, pin := range pins {
		pin.Release()
	}
	if r.parent != nil {
		r.parent.childrenMu.Lock()
		delete(r.parent.children, r)
		r.parent.childrenMu.Unlock()
	}
	close(r.closeDone)
}

func (r *ReadRequest) validate(ctx context.Context) error {
	if r.closed {
		return errors.WithStack(ErrReadRequestClosed)
	}
	owner, ok := ReadRequestFromContext(ctx)
	if !ok || owner != r {
		return errors.WithStack(ErrReadSnapshotScope)
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if err := r.ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if r.sharded && r.prepareProof != nil {
		return r.shards.validateSnapshotPrepareProof(r.prepareProof)
	}
	return nil
}

// Latest fences the affected groups before sampling their applied watermark.
// There is no timestamp or timestamp-selection callback in this interface.
func (r *ReadRequest) Latest(ctx context.Context, label string, keys ...[]byte) (ReadSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.validate(ctx); err != nil {
		return ReadSnapshot{}, err
	}
	keys = requestFenceKeys(r.st, keys)
	ts, groups, err := requestCommittedFloorProof(ctx, r.coord, r.st, keys)
	if err != nil {
		return ReadSnapshot{}, errors.Wrap(err, label+": read fence")
	}
	stamp, err := r.bindAppliedBoundary(ctx, label, ts)
	if err != nil {
		return ReadSnapshot{}, err
	}
	snapshot := r.scopedSnapshot(stamp, keys)
	snapshot.groups = groups
	r.remember(snapshot)
	return snapshot, nil
}

func requestCommittedFloorProof(ctx context.Context, coord Coordinator, st store.MVCCStore, keys [][]byte) (uint64, map[uint64]struct{}, error) {
	if proof, ok := st.(interface {
		CommittedTimestampFloorForKeysWithTargets(context.Context, [][]byte) (uint64, []ReadFenceTarget, error)
	}); ok && len(keys) > 0 {
		ts, targets, err := proof.CommittedTimestampFloorForKeysWithTargets(ctx, keys)
		if err != nil {
			return 0, nil, errors.WithStack(err)
		}
		groups := make(map[uint64]struct{}, len(targets))
		for _, target := range targets {
			if target.GroupID == 0 {
				return 0, nil, errors.WithStack(ErrReadSnapshotUnissued)
			}
			groups[target.GroupID] = struct{}{}
		}
		if len(groups) == 0 {
			return 0, nil, errors.WithStack(ErrReadSnapshotUnissued)
		}
		return max(ts, 1), groups, nil
	}
	ts, err := requestCommittedFloor(ctx, coord, st, keys)
	return ts, nil, err
}

func requestCommittedFloor(ctx context.Context, coord Coordinator, st store.MVCCStore, keys [][]byte) (uint64, error) {
	var ts uint64
	var err error
	switch floor := st.(type) {
	case interface {
		CommittedTimestampFloorForKeys(context.Context, [][]byte) (uint64, error)
	}:
		if len(keys) > 0 {
			ts, err = floor.CommittedTimestampFloorForKeys(ctx, keys)
			break
		}
		fallthroughStore, ok := st.(interface {
			GlobalCommittedTimestampFloor(context.Context) (uint64, error)
		})
		if !ok {
			return 0, errors.WithStack(ErrReadSnapshotUnissued)
		}
		ts, err = fallthroughStore.GlobalCommittedTimestampFloor(ctx)
	case interface {
		GlobalCommittedTimestampFloor(context.Context) (uint64, error)
	}:
		ts, err = floor.GlobalCommittedTimestampFloor(ctx)
	default:
		return requestLocalCommittedFloor(ctx, coord, st)
	}
	if err != nil {
		return 0, errors.WithStack(err)
	}
	return max(ts, 1), nil
}

func requestLocalCommittedFloor(ctx context.Context, coord Coordinator, st store.MVCCStore) (uint64, error) {
	if coord == nil || st == nil {
		return 0, errors.WithStack(ErrReadSnapshotUnissued)
	}
	if _, err := coord.LinearizableRead(ctx); err != nil {
		return 0, errors.WithStack(err)
	}
	if err := ctx.Err(); err != nil {
		return 0, errors.WithStack(err)
	}
	return max(st.LastCommitTS(), 1), nil
}

func (r *ReadRequest) register(stamp ReadTimestamp) ReadSnapshot {
	return ReadSnapshot{owner: r, timestamp: stamp}
}

func (s ReadSnapshot) unscoped() bool {
	return len(s.keys) == 0 && len(s.groups) == 0
}

func (r *ReadRequest) remember(snapshot ReadSnapshot) {
	old, exists := r.issued[snapshot.Timestamp()]
	if !exists {
		r.issued[snapshot.Timestamp()] = snapshot
		if r.tracker != nil {
			r.pins = append(r.pins, r.tracker.Pin(snapshot.Timestamp()))
		}
		return
	}
	// The protected constructor already fences the union before replacing
	// a remembered scope. Ordinary and historical constructors may not
	// expand a protected snapshot at the same timestamp.
	if snapshot.stableTargets {
		r.issued[snapshot.Timestamp()] = snapshot
		return
	}
	if old.stableTargets {
		return
	}
	if old.unscoped() || snapshot.unscoped() {
		snapshot.keys = nil
		snapshot.groups = nil
		r.issued[snapshot.Timestamp()] = snapshot
		return
	}
	snapshot.keys = append(append([][]byte(nil), old.keys...), snapshot.keys...)
	merged := make(map[uint64]struct{}, len(old.groups)+len(snapshot.groups))
	for group := range old.groups {
		merged[group] = struct{}{}
	}
	for group := range snapshot.groups {
		merged[group] = struct{}{}
	}
	snapshot.groups = merged
	r.issued[snapshot.Timestamp()] = snapshot
}

// Historical is explicitly separate from Latest. It is for an existing MVCC
// version supplied by a historical RPC or transaction protocol, not freshness.
func (r *ReadRequest) Historical(ctx context.Context, ts uint64, keys ...[]byte) (ReadSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.validate(ctx); err != nil {
		return ReadSnapshot{}, err
	}
	snapshot := r.scopedSnapshot(ReadTimestamp{timestamp: ts}, keys)
	r.remember(snapshot)
	return snapshot, nil
}

// Issued resolves legacy transaction metadata without granting authority to an
// arbitrary number. It never creates a snapshot, including when lookup fails.
func (r *ReadRequest) Issued(ctx context.Context, ts uint64) (ReadSnapshot, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if err := r.validate(ctx); err != nil {
		return ReadSnapshot{}, err
	}
	s, ok := r.issued[ts]
	if !ok {
		return ReadSnapshot{}, errors.WithStack(ErrReadSnapshotUnissued)
	}
	return s, nil
}

func (r *ReadRequest) validateSnapshot(ctx context.Context, s ReadSnapshot) error {
	if err := r.validate(ctx); err != nil {
		return err
	}
	if s.owner != r {
		return errors.WithStack(ErrReadSnapshotScope)
	}
	return nil
}

func (r *ReadRequest) Get(ctx context.Context, s ReadSnapshot, key []byte) ([]byte, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if err := r.validateSnapshot(ctx, s); err != nil {
		return nil, err
	}
	if err := r.validateKeyScope(s, key); err != nil {
		return nil, err
	}
	value, err := r.st.GetAt(ctx, key, s.Timestamp())
	if scopeErr := r.validate(ctx); scopeErr != nil {
		return nil, scopeErr
	}
	return value, errors.WithStack(err)
}

func (r *ReadRequest) Scan(ctx context.Context, s ReadSnapshot, start, end []byte, limit int) ([]*store.KVPair, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if err := r.validateSnapshot(ctx, s); err != nil {
		return nil, err
	}
	if err := r.validateRangeScope(s, start, end, 0); err != nil {
		return nil, err
	}
	values, err := r.st.ScanAt(ctx, start, end, limit, s.Timestamp())
	if scopeErr := r.validate(ctx); scopeErr != nil {
		return nil, scopeErr
	}
	return values, errors.WithStack(err)
}

func (r *ReadRequest) validateKeyScope(s ReadSnapshot, key []byte) error {
	if len(s.keys) == 0 && len(s.groups) == 0 {
		return nil
	}
	if resolver, ok := r.coord.(interface{ EngineGroupIDForKey([]byte) uint64 }); ok && s.groups != nil {
		if _, allowed := s.groups[resolver.EngineGroupIDForKey(key)]; allowed {
			return nil
		}
	}
	for _, allowed := range s.keys {
		if bytes.Equal(allowed, key) {
			return nil
		}
	}
	return errors.WithStack(ErrReadSnapshotKeyScope)
}

// A keyed barrier without complete group identities only authorizes its exact
// keys. It must not silently expand into a global barrier or broader authority.
func requestFenceKeys(st store.MVCCStore, keys [][]byte) [][]byte {
	if _, keyed := st.(interface {
		CommittedTimestampFloorForKeys(context.Context, [][]byte) (uint64, error)
	}); !keyed {
		return nil
	}
	return keys
}

func (r *ReadRequest) validateGroupScope(s ReadSnapshot, groupID uint64, key []byte) error {
	if groupID == 0 {
		return r.validateKeyScope(s, key)
	}
	if len(s.keys) == 0 && len(s.groups) == 0 {
		return nil
	}
	if _, ok := s.groups[groupID]; ok {
		return nil
	}
	return errors.WithStack(ErrReadSnapshotKeyScope)
}

func (r *ReadRequest) validateRangeScope(s ReadSnapshot, start, end []byte, groupID uint64) error {
	if len(s.keys) == 0 && len(s.groups) == 0 {
		return nil
	}
	if groupID != 0 {
		if _, ok := s.groups[groupID]; ok {
			return nil
		}
		return errors.WithStack(ErrReadSnapshotKeyScope)
	}
	if resolver, ok := r.st.(interface {
		ReadFenceTargetsForRange([]byte, []byte) []ReadFenceTarget
	}); ok && s.groups != nil {
		targets := resolver.ReadFenceTargetsForRange(start, end)
		for _, target := range targets {
			if _, allowed := s.groups[target.GroupID]; !allowed {
				return errors.WithStack(ErrReadSnapshotKeyScope)
			}
		}
		if len(targets) > 0 {
			return nil
		}
	}
	return errors.WithStack(ErrReadSnapshotKeyScope)
}

// LatestTargets preserves physical group identity for legacy wide columns.
func (r *ReadRequest) LatestTargets(ctx context.Context, label string, targets []ReadFenceTarget) (ReadSnapshot, error) {
	return r.latestTargets(ctx, label, targets, false)
}

// LatestStableTargets makes a common timestamp safe for reads on all covered
// groups before issuing the snapshot. Only server-derived floors are used.
func (r *ReadRequest) LatestStableTargets(ctx context.Context, label string, targets []ReadFenceTarget) (ReadSnapshot, error) {
	return r.latestTargets(ctx, label, targets, true)
}

func (r *ReadRequest) latestTargets(ctx context.Context, label string, targets []ReadFenceTarget, stable bool) (ReadSnapshot, error) {
	if len(targets) == 0 {
		if stable && r.sharded && (r.shards == nil || r.shards.snapshotPrepareDrain != nil) {
			return ReadSnapshot{}, errors.WithStack(ErrReadSnapshotUnissued)
		}
		return r.Latest(ctx, label)
	}
	reader, ok := r.st.(interface {
		GroupCommittedTimestampFloor(context.Context, uint64) (uint64, error)
	})
	if !ok {
		keys := make([][]byte, 0, len(targets))
		for _, target := range targets {
			keys = append(keys, target.Key)
		}
		return r.Latest(ctx, label, keys...)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.validate(ctx); err != nil {
		return ReadSnapshot{}, err
	}
	return r.latestTargetsLocked(ctx, label, targets, reader, stable)
}

func (r *ReadRequest) latestTargetsLocked(ctx context.Context, label string, targets []ReadFenceTarget, reader interface {
	GroupCommittedTimestampFloor(context.Context, uint64) (uint64, error)
}, stable bool) (ReadSnapshot, error) {
	var keys [][]byte
	var physical []ReadFenceTarget
	for _, target := range targets {
		if target.GroupID != 0 {
			physical = append(physical, target)
			continue
		}
		if len(target.Key) == 0 {
			return ReadSnapshot{}, errors.WithStack(ErrReadSnapshotUnissued)
		}
		keys = append(keys, target.Key)
	}
	ts, groups, err := requestTargetFloor(ctx, reader, physical)
	if err != nil {
		return ReadSnapshot{}, err
	}
	var scopeKeys [][]byte
	global := false
	if len(keys) > 0 {
		scopeKeys = requestFenceKeys(r.st, keys)
		keyTS, keyGroups, keyErr := requestCommittedFloorProof(ctx, r.coord, r.st, scopeKeys)
		if keyErr != nil {
			return ReadSnapshot{}, keyErr
		}
		ts = max(ts, keyTS)
		for group := range keyGroups {
			groups[group] = struct{}{}
		}
		global = len(scopeKeys) == 0
	}
	return r.bindTargetSnapshot(ctx, label, max(ts, 1), scopeKeys, groups, global, stable)
}

func (r *ReadRequest) bindTargetSnapshot(ctx context.Context, label string, ts uint64,
	scopeKeys [][]byte, groups map[uint64]struct{}, global, stable bool,
) (ReadSnapshot, error) {
	stableTargets := stable && r.sharded
	if stableTargets {
		if global || len(groups) == 0 {
			return ReadSnapshot{}, errors.WithStack(ErrReadSnapshotUnissued)
		}
		scopeKeys, groups = r.stableSnapshotScope(ts, scopeKeys, groups)
		if err := r.trackSnapshotPrepareProof(ctx, groups); err != nil {
			return ReadSnapshot{}, err
		}
		if err := r.shards.fenceReadSnapshotGroups(ctx, groups, ts); err != nil {
			return ReadSnapshot{}, err
		}
	}
	stamp, err := r.bindAppliedBoundary(ctx, label, ts)
	if err != nil {
		return ReadSnapshot{}, err
	}
	snapshot := r.scopedSnapshot(stamp, scopeKeys)
	snapshot.stableTargets = stableTargets
	if !global {
		snapshot.groups = groups
	}
	r.remember(snapshot)
	return snapshot, nil
}

func (r *ReadRequest) stableSnapshotScope(ts uint64, keys [][]byte, groups map[uint64]struct{}) ([][]byte, map[uint64]struct{}) {
	prior := r.issued[ts]
	if !prior.stableTargets || len(prior.groups) == 0 {
		return keys, groups
	}
	union := make(map[uint64]struct{}, len(prior.groups)+len(groups))
	for id := range prior.groups {
		union[id] = struct{}{}
	}
	for id := range groups {
		union[id] = struct{}{}
	}
	return append(append([][]byte(nil), prior.keys...), keys...), union
}

// Track the precise generation before advancing watermarks. A request that
// has read one generation cannot replace it with another under the same pin.
func (r *ReadRequest) trackSnapshotPrepareProof(ctx context.Context, groups map[uint64]struct{}) error {
	proof, err := r.shards.snapshotPrepareProof(ctx, groups)
	if err != nil {
		return err
	}
	if r.prepareProof == nil {
		r.prepareProof = proof
		return nil
	}
	for id, boundary := range proof {
		if prior, exists := r.prepareProof[id]; exists && prior != boundary {
			return ErrSnapshotPrepareDrainPending
		}
		r.prepareProof[id] = boundary
	}
	return nil
}

// CheckGet authorizes a legacy forwarding boundary before any remote read.
func (r *ReadRequest) CheckGet(ctx context.Context, snapshot ReadSnapshot, key []byte) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if err := r.validateSnapshot(ctx, snapshot); err != nil {
		return err
	}
	return r.validateKeyScope(snapshot, key)
}

func (r *ReadRequest) scopedSnapshot(stamp ReadTimestamp, keys [][]byte) ReadSnapshot {
	snapshot := r.register(stamp)
	if len(keys) > 0 {
		snapshot.keys = make([][]byte, len(keys))
		for i, key := range keys {
			snapshot.keys[i] = bytes.Clone(key)
		}
	}

	return snapshot
}

func requestTargetFloor(ctx context.Context, reader interface {
	GroupCommittedTimestampFloor(context.Context, uint64) (uint64, error)
}, targets []ReadFenceTarget) (uint64, map[uint64]struct{}, error) {
	groups := make(map[uint64]struct{}, len(targets))
	var ts uint64
	for _, target := range targets {
		if _, seen := groups[target.GroupID]; seen {
			continue
		}
		var floor uint64
		var err error
		if authoritative, ok := reader.(interface {
			AuthoritativeGroupCommittedTimestampFloor(context.Context, uint64) (uint64, error)
		}); ok {
			floor, err = authoritative.AuthoritativeGroupCommittedTimestampFloor(ctx, target.GroupID)
		} else {
			floor, err = reader.GroupCommittedTimestampFloor(ctx, target.GroupID)
		}
		if err != nil {
			return 0, nil, errors.WithStack(err)
		}
		ts = max(ts, floor)
		groups[target.GroupID] = struct{}{}
	}
	return ts, groups, nil
}

// The caller holds mu and has already established the authoritative barrier.
// Only public Latest/LatestTargets obtain that proof; no caller-supplied time
// is accepted by either public constructor.
func (r *ReadRequest) bindAppliedBoundary(ctx context.Context, label string, ts uint64) (ReadTimestamp, error) {
	if err := r.validate(ctx); err != nil {
		return ReadTimestamp{}, err
	}
	if r.coord != nil && r.coord.Clock() != nil {
		r.coord.Clock().Observe(ts)
	}
	stamp, err := r.bindAdmittedReadTimestamp(ctx, ts, label)
	if err != nil {
		return ReadTimestamp{}, errors.WithStack(err)
	}
	if err := r.validate(ctx); err != nil {
		return ReadTimestamp{}, err
	}
	return stamp, nil
}

func (r *ReadRequest) bindAdmittedReadTimestamp(ctx context.Context, ts uint64, label string) (ReadTimestamp, error) {
	if r.sharded && engineForGroup(r.shards.groups[0]) != nil {
		return beginReadTimestampThrough(ctx, r.coord, ts, label, r.shards.operationAdmission)
	}
	return BeginReadTimestampThrough(ctx, r.coord, ts, label)
}
