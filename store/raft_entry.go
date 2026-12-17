package store

import (
	"context"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// RaftEntryApplier is implemented by stores that can apply every Raft-apply
// write issued inside one callback as a single atomic batch.
//
// kvFSM.Apply uses it for a batched Raft entry (several requests in one
// RaftCommand). Without it each request commits its own Pebble batch, and
// the first one already persists the entry's applied index, so a crash
// between two requests leaves a replica whose durable applied index names
// an entry it only half applied: on restart the engine seeds its applied
// index from that value and drops the entry as a duplicate without calling
// the FSM, so the tail is never applied on that replica while every other
// replica applied all of it (serializable isolation audit, G17).
//
// Inside fn, ApplyMutationsRaftAt, DeletePrefixesAtRaftAt and migration
// readiness tracker updates stage into one
// indexed batch and validate through it, so a later request observes an
// earlier request's writes exactly as it would after a per-request commit.
// The batch is committed once, with one applied-index write, after fn
// returns nil. A non-nil error from fn, or a failure while staging, discards
// the whole batch: nothing of the entry becomes durable. Per-request
// verdicts (a write conflict, an invalid mutation; see IsApplyVerdict) are
// returned to the caller of the staging call and leave the batch untouched,
// so the per-request result semantics of a batched entry are unchanged. An
// operational failure while staging (a Pebble read or iterator error, an
// encryption failure) is replica-local, so it fails the whole scope rather
// than one request: committing the rest of the entry would diverge from
// the replicas where the request succeeded (found in review).
// Other typed migration commands are dispatched before this scope by kvFSM;
// they are not supported within the callback. Direct non-indexed writers must
// run outside the callback, and wait for applyMu like unrelated writers.
type RaftEntryApplier interface {
	ApplyRaftEntry(ctx context.Context, appliedIndex uint64, fn func(ctx context.Context) error) error
}

// IsApplyVerdict reports whether err is a deterministic verdict of the
// apply path, a function of the entry and the replicated state that every
// replica reaches identically: a write conflict, an unknown op, an
// oversized value, or a key that collides with the store's metadata
// namespace. Every other error from a staging call is operational and
// replica-local. kvFSM uses it to keep verdicts per request and to halt
// on anything else.
func IsApplyVerdict(err error) bool {
	return errors.Is(err, ErrWriteConflict) ||
		errors.Is(err, ErrUnknownOp) ||
		errors.Is(err, ErrValueTooLarge) ||
		errors.Is(err, ErrMigrationRetired) ||
		errors.Is(err, ErrMVCCReclaimedVersion) ||
		errors.Is(err, errMVCCMetadataKeyCollision)
}

// ErrRaftEntryStoreSwapped is returned when the Pebble DB was replaced (a
// snapshot restore) while a Raft entry scope was open. The engine applies
// entries and restores snapshots on one goroutine, so this cannot happen
// in a running node; the check keeps the scope from committing into a
// closed DB if that ever changes.
var ErrRaftEntryStoreSwapped = errors.New("store: pebble db replaced while a raft entry scope was open")

// ErrRaftEntryIndexMismatch is returned when a staging call inside a Raft
// entry scope carries a different applied index than the scope itself.
var ErrRaftEntryIndexMismatch = errors.New("store: raft entry scope applied index mismatch")

type raftEntryScopeKey struct{}

// raftEntryScope is the per-entry staging state carried through the
// context of ApplyRaftEntry's callback. It is owned by the goroutine that
// runs the callback and is never shared.
type raftEntryScope struct {
	v4Measured   v4MeasuredUsage
	store        *pebbleStore
	db           *pebble.DB
	batch        *pebble.Batch
	appliedIndex uint64
	closed       bool // v4 scoped readers expire when the owning callback exits
	// OCC counts every staged version, including non-advertised projections.
	// Only advertised commits may advance the data watermark at publication.
	minStagedTS           uint64 // lowest timestamp that could become visible before sync
	maxStagedTS           uint64
	maxAdvertisedCommitTS uint64
	// advance records that at least one staged request advances
	// lastCommitTS, mirroring the advanceLastCommitTS argument of the
	// per-request path.
	advance bool
	// touched records staged writes, observations, or explicit entry
	// progress. A rejection-only entry commits its index when its caller
	// stages progress explicitly.
	touched             bool
	dataAttempted       bool // includes no-ops and per-request verdicts
	dataTouched         bool
	participantReceipt  bool
	forceSync           bool
	controlOnly         bool
	readiness           map[uint64]TargetStagedReadinessState
	versionRetirement   *versionRetirementState
	capture             *migrationCaptureCollector
	mvccActivationIndex uint64
	drainPublication    bool
	// failed is the first staging error; once set, every later staging call
	// and the commit return it, so a partially staged request can never
	// land.
	failed error
}

func (s *pebbleStore) beginFenceGC(ctx context.Context) (*raftEntryScope, error) {
	scope := s.raftEntryScopeFrom(ctx)
	if scope == nil || scope.appliedIndex == 0 || scope.controlOnly {
		return nil, s.restoreErrorOr(errors.WithStack(ErrRaftControlScopeRequired))
	}
	return scope, scope.beginDataOperation()
}

func (s *pebbleStore) raftEntryScopeFrom(ctx context.Context) *raftEntryScope {
	if ctx == nil {
		return nil
	}
	scope, _ := ctx.Value(raftEntryScopeKey{}).(*raftEntryScope)
	if scope == nil || scope.store != s {
		return nil
	}
	return scope
}

// The caller holds dbMu.RLock. Scoped reads must observe earlier staged writes.
func (s *pebbleStore) raftEntryReader(ctx context.Context) pebble.Reader {
	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		return scope.batch
	}
	return s.db
}

func (sc *raftEntryScope) observe(commitTS uint64, advance bool) {
	sc.touched = true
	if !sc.dataTouched || commitTS < sc.minStagedTS {
		sc.minStagedTS = commitTS
	}
	sc.dataTouched = true
	sc.maxStagedTS = max(sc.maxStagedTS, commitTS)
	if !advance {
		return
	}
	sc.advance = true
	sc.maxAdvertisedCommitTS = max(sc.maxAdvertisedCommitTS, commitTS)
}

func (sc *raftEntryScope) fail(err error) error {
	if sc.failed == nil {
		sc.failed = err
	}
	return err
}

// hasCommitsAfter mirrors pebbleStore.hasCommitsAfter but also counts the
// commits staged earlier in this entry, which the in-memory lastCommitTS
// does not see until the entry commits; a request below an earlier
// request's timestamp is therefore still validated against it, exactly as
// it is after a per-request commit.
func (sc *raftEntryScope) hasCommitsAfter(startTS uint64) bool {
	return sc.store.hasCommitsAfter(startTS) || sc.maxStagedTS > startTS
}

func (sc *raftEntryScope) checkIndex(appliedIndex uint64) error {
	if appliedIndex != sc.appliedIndex {
		return sc.fail(errors.Wrapf(ErrRaftEntryIndexMismatch, "scope index=%d call index=%d", sc.appliedIndex, appliedIndex))
	}
	return nil
}

func (sc *raftEntryScope) checkDataIndex(index uint64) error {
	if err := sc.beginDataOperation(); err != nil {
		return err
	}
	return sc.checkIndex(index)
}

func (sc *raftEntryScope) beginDataOperation() error {
	if sc.failed != nil {
		return sc.failed
	}
	if sc.controlOnly {
		return sc.fail(errors.Wrap(ErrNotSupported, "data mutation in journal-only scope"))
	}
	if sc.drainPublication {
		return sc.fail(errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "inventory requires a dedicated Raft entry"))
	}
	sc.dataAttempted = true
	return nil
}

// ApplyRaftEntry implements RaftEntryApplier. It holds applyMu from before
// the batch is created until the batch has committed, so every other
// applier (a direct write, a prefix delete, a migration import or promote,
// the SST checkpoint) waits for the whole entry: a request's conflict check
// and the entry's commit are one critical section, exactly as a request's
// check and commit are on the per-request path, and nothing can commit
// between a staged request and the entry's commit (found in review: with
// applyMu taken per staging call, a direct write could pass its conflict
// check against the DB after a request had staged a lower version of the
// same key and both would succeed). applyMu is ordered before dbMu (see
// the lock ordering on pebbleStore), so holding it across the callback
// while each staging call and the commit take dbMu.RLock is the canonical
// order; the callback's own reads take dbMu.RLock too and nest under no
// held read lock. The nested staging calls detect the scope through ctx
// and take neither lock again.
func (s *pebbleStore) ApplyRaftEntry(ctx context.Context, appliedIndex uint64, fn func(ctx context.Context) error) error {
	return s.applyRaftEntry(ctx, appliedIndex, false, fn)
}

func (s *pebbleStore) applyRaftEntry(ctx context.Context, appliedIndex uint64, controlOnly bool, fn func(ctx context.Context) error) error {
	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		if err := s.restoreErrorOr(nil); err != nil {
			return scope.fail(err)
		}
		if scope.controlOnly != controlOnly {
			return scope.fail(errors.WithStack(ErrRaftControlScopeRequired))
		}
		if err := scope.checkIndex(appliedIndex); err != nil {
			return err
		}
		if err := fn(ctx); err != nil {
			return scope.fail(err)
		}
		return scope.failed
	}
	s.applyMu.Lock()
	defer s.applyMu.Unlock()

	scope, err := s.newRaftEntryScope(appliedIndex)
	if err != nil {
		return err
	}
	scope.controlOnly = controlOnly
	defer func() { _ = scope.batch.Close() }()
	defer func() { scope.closed = true }()

	if err := fn(context.WithValue(ctx, raftEntryScopeKey{}, scope)); err != nil {
		return err
	}
	if scope.failed != nil {
		return scope.failed
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	return s.commitMeasuredEntry(scope)
}

func (s *pebbleStore) commitMeasuredEntry(scope *raftEntryScope) error {
	if err := s.commitRaftEntryScope(scope); err != nil {
		s.v4Measured = v4MeasuredUsage{}
		return err
	}
	s.v4Measured = scope.v4Measured
	return nil
}

func (s *pebbleStore) newRaftEntryScope(appliedIndex uint64) (*raftEntryScope, error) {
	if err := s.lockOpenDB(); err != nil {
		return nil, err
	}
	defer s.dbMu.RUnlock()
	return &raftEntryScope{
		v4Measured:   s.v4Measured,
		store:        s,
		db:           s.db,
		batch:        s.db.NewIndexedBatch(),
		appliedIndex: appliedIndex,
	}, nil
}

// commitRaftEntryScope writes the entry's lastCommitTS and applied index
// into the staged batch and commits it once. The caller holds applyMu.
// The in-memory lastCommitTS advances only after the commit, as it does on
// the per-request path, so no reader sees a watermark above durable state.
func (s *pebbleStore) commitRaftEntryScope(scope *raftEntryScope) error {
	if scope.drainPublication && scope.batch.Count() != 1 {
		return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "inventory requires a dedicated Raft entry")
	}
	if !scope.touched {
		return nil
	}
	// Receipt readers, prefix iterators and snapshot pins all acquire dbMu.
	// Hold it exclusively through the synced commit: Pebble can publish a
	// sequence before its WAL sync returns.
	if scope.needsExclusivePublication() {
		s.dbMu.Lock()
		defer s.dbMu.Unlock()
	} else {
		s.dbMu.RLock()
		defer s.dbMu.RUnlock()
	}
	if s.db == nil {
		return s.unavailableDBError()
	}
	if s.db != scope.db {
		return errors.WithStack(ErrRaftEntryStoreSwapped)
	}
	if err := s.validateRaftControlIndex(scope); err != nil {
		return err
	}
	// A rejected entry may persist only progress. It changes no readable
	// data or watermark, so WAL sync must not hold their publication lock.
	if scope.onlyRaftEntryProgress() {
		return s.commitRaftEntryProgress(scope)
	}
	watermark := s.LastCommitTS()
	if scope.canCommitWithoutMetadataLock(watermark) {
		return s.commitIndexedRaftDataBatch(scope.batch, s.raftApplyWriteOpts(), max(watermark, scope.maxAdvertisedCommitTS), scope.appliedIndex)
	}
	return s.commitRaftEntryMetadata(scope)
}

func (sc *raftEntryScope) needsExclusivePublication() bool {
	return sc.versionRetirement != nil || sc.participantReceipt
}

// The caller holds applyMu and dbMu through the commit and publication.
func (s *pebbleStore) commitRaftEntryMetadata(scope *raftEntryScope) error {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	newLastTS := s.lastCommitTS
	if scope.advance {
		newLastTS = max(newLastTS, scope.maxAdvertisedCommitTS)
	}
	if err := stageRaftEntryCommitMetadata(scope, newLastTS); err != nil {
		return err
	}
	opts := s.raftApplyWriteOpts()
	if scope.forceSync {
		opts = pebble.Sync
	}
	if err := scope.batch.Commit(opts); err != nil {
		return errors.WithStack(err)
	}
	s.publishRaftEntryMirrors(scope, newLastTS)
	return nil
}

func (sc *raftEntryScope) onlyRaftEntryProgress() bool {
	return sc.appliedIndex != 0 && !sc.controlOnly && !sc.advance &&
		!sc.dataTouched && !sc.forceSync && len(sc.readiness) == 0 &&
		sc.versionRetirement == nil && sc.batch.Empty()
}

func (s *pebbleStore) commitRaftEntryProgress(scope *raftEntryScope) error {
	if err := s.keys.stageAppliedIndex(scope.batch, scope.appliedIndex); err != nil {
		return err
	}
	return errors.WithStack(scope.batch.Commit(s.raftApplyWriteOpts()))
}

func (sc *raftEntryScope) canCommitWithoutMetadataLock(watermark uint64) bool {
	// A snapshot taken at watermark must exclude every staged version while
	// Pebble can make the batch visible ahead of WAL sync.
	return sc.appliedIndex != 0 && sc.advance && !sc.forceSync &&
		len(sc.readiness) == 0 && sc.minStagedTS > watermark
}

func (s *pebbleStore) publishRaftEntryMirrors(scope *raftEntryScope, newLastTS uint64) {
	if scope.versionRetirement != nil {
		s.versionRetirement = *scope.versionRetirement
	}
	if scope.mvccActivationIndex != 0 {
		s.mvccActivationIndex.Store(scope.mvccActivationIndex)
	}
	if scope.advance {
		s.updateLastCommitTS(newLastTS)
	}
	for _, state := range scope.readiness {
		s.migrationReadinessCache = upsertTargetStagedReadinessStateCache(s.migrationReadinessCache, state)
	}
}

func (s *pebbleStore) validateRaftControlIndex(scope *raftEntryScope) error {
	if !scope.forceSync || scope.controlOnly || scope.appliedIndex == 0 {
		return nil
	}
	index, present, err := s.readAppliedIndexLocked()
	if err != nil {
		return err
	}
	if present && index > scope.appliedIndex {
		return errors.WithStack(ErrRaftControlStaleIndex)
	}
	return nil
}

func stageRaftEntryCommitMetadata(scope *raftEntryScope, lastTS uint64) error {
	if scope.advance {
		if err := setPebbleUint64InBatch(scope.batch, scope.store.keys.meta(metaLastCommitTSBytes), lastTS); err != nil {
			return err
		}
	}
	return scope.store.keys.stageAppliedIndex(scope.batch, scope.appliedIndex)
}

// stageMutationsInRaftEntry is ApplyMutationsRaftAt inside a Raft entry
// scope: the replay probe and the conflict checks read through the scope's
// indexed batch, the mutations are encoded before anything is staged so a
// validation failure leaves the batch untouched, and nothing is committed.
func (s *pebbleStore) stageMutationsInRaftEntry(ctx context.Context, scope *raftEntryScope, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS, appliedIndex uint64) error {
	return s.stageMutationsInRaftEntryWithFence(ctx, scope, mutations, readKeys, startTS, commitTS, appliedIndex, false)
}

func (s *pebbleStore) stageMutationsInRaftEntryWithFence(ctx context.Context, scope *raftEntryScope, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS, appliedIndex uint64, fenced bool) error {
	if err := scope.checkDataIndex(appliedIndex); err != nil {
		return err
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return err
	}
	if s.db != scope.db {
		return scope.fail(errors.WithStack(ErrRaftEntryStoreSwapped))
	}

	landed, observe, err := s.raftEntryMutationAlreadyLanded(ctx, scope, mutations, commitTS, appliedIndex, fenced)
	if err != nil {
		return scope.failUnlessVerdict(err)
	}
	if landed {
		if observe {
			scope.observe(commitTS, true)
		}
		return nil
	}
	if err := s.checkRaftEntryMutationConflicts(ctx, scope, mutations, readKeys, startTS, commitTS, fenced); err != nil {
		return scope.failUnlessVerdict(err)
	}
	encoded, err := s.stageRaftMutationData(scope, mutations, commitTS)
	if err != nil {
		return err
	}
	if err := captureStagedMigrationMutations(scope, encoded); err != nil {
		return scope.fail(err)
	}
	scope.observe(commitTS, true)
	return nil
}

func (s *pebbleStore) stageRaftMutationData(scope *raftEntryScope, mutations []*KVPairMutation, commitTS uint64) ([]encodedMutation, error) {
	encoded, err := s.encodeMutationsForBatch(mutations, commitTS, false)
	if err != nil {
		return nil, scope.failUnlessVerdict(err)
	}
	if err := stageEncodedMutations(scope.batch, encoded); err != nil {
		return nil, scope.fail(err)
	}
	if err := s.stageRedisKeyIndex(scope.batch, scope.batch, mutations, false); err != nil {
		return nil, scope.fail(err)
	}
	return encoded, nil
}

func (s *pebbleStore) checkRaftEntryMutationConflicts(ctx context.Context, scope *raftEntryScope, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS uint64, fenced bool) error {
	if err := checkCommitTSFence(mutations, commitTS, s.LastCommitTS(), fenced); err != nil {
		return err
	}
	return s.checkApplyConflictsWith(ctx, scope.batch, scope.hasCommitsAfter, mutations, readKeys, startTS, false)
}

func (s *pebbleStore) stagePreservingMutationsInRaftEntry(ctx context.Context, scope *raftEntryScope, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error {
	if scope.capture != nil {
		return scope.fail(errors.WithStack(ErrNotSupported))
	}
	if err := scope.beginDataOperation(); err != nil {
		return err
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return err
	}
	if s.db != scope.db {
		return scope.fail(errors.WithStack(ErrRaftEntryStoreSwapped))
	}
	if err := s.checkApplyConflictsWith(ctx, scope.batch, scope.hasCommitsAfter, mutations, readKeys, startTS, true); err != nil {
		return scope.failUnlessVerdict(err)
	}
	if _, err := s.stageRaftMutationData(scope, mutations, commitTS); err != nil {
		return err
	}
	scope.observe(commitTS, false)
	return nil
}

func (s *pebbleStore) raftEntryMutationAlreadyLanded(ctx context.Context, scope *raftEntryScope, mutations []*KVPairMutation, commitTS, appliedIndex uint64, fenced bool) (bool, bool, error) {
	if appliedIndex == 0 {
		return false, false, s.versionRetirementFor(ctx).validateMutations(mutations, commitTS)
	}
	persisted, present, err := s.readAppliedIndexLocked()
	if err != nil {
		return false, false, err
	}
	if present && appliedIndex < persisted {
		return true, false, nil
	}
	if err := s.versionRetirementFor(ctx).validateMutations(mutations, commitTS); err != nil {
		return false, false, err
	}
	if (present && appliedIndex == persisted) || (scope.dataTouched && !fenced) {
		landed, err := s.raftApplyAlreadyLandedWith(scope.batch, mutations, commitTS)
		return landed, landed, err
	}
	return false, false, nil
}

// failUnlessVerdict returns a per-request verdict untouched and fails the
// scope for any other error, which is operational.
func (sc *raftEntryScope) failUnlessVerdict(err error) error {
	if IsApplyVerdict(err) {
		return err
	}
	return sc.fail(err)
}

// stagePrefixDeletesInRaftEntry is DeletePrefixesAtRaftAt inside a Raft
// entry scope. The scan iterates the scope's indexed batch, so a key an
// earlier request of the same entry wrote is tombstoned exactly as it is
// after a per-request commit; the iterator does not observe the tombstones
// this call stages, which matches the DB iterator of the per-request path.
func (s *pebbleStore) stagePrefixDeletesInRaftEntry(ctx context.Context, scope *raftEntryScope, deletes []PrefixDelete, commitTS, appliedIndex uint64) error {
	if err := scope.beginDataOperation(); err != nil {
		return err
	}
	if len(deletes) == 0 {
		return nil
	}
	if err := scope.checkIndex(appliedIndex); err != nil {
		return err
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return err
	}
	if s.db != scope.db {
		return scope.fail(errors.WithStack(ErrRaftEntryStoreSwapped))
	}

	iter, err := s.newDeletePrefixesIteratorWith(scope.batch, deletes)
	if err != nil {
		return scope.fail(errors.WithStack(err))
	}
	defer iter.Close()

	if err := s.stageCaptureSafePrefixDeletes(ctx, scope, iter, deletes, commitTS); err != nil {
		return scope.fail(err)
	}
	scope.observe(commitTS, true)
	return nil
}
