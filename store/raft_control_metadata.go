package store

import (
	"bytes"
	"context"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// RaftControlMetadataPrefix is a raw, non-MVCC namespace beneath the already
// reserved transaction metadata family. It is not a new user-key namespace.
const RaftControlMetadataPrefix = "!txn|meta|raft-control|"
const RaftControlReceiptKeyPrefix = "R/"

var ErrRaftControlScopeRequired = errors.New("store: control metadata requires an indexed raft entry scope")
var ErrRaftControlKey = errors.New("store: invalid raft control metadata key")
var ErrRaftControlProjectionKey = errors.New("store: unsupported raft control projection key")
var ErrRaftControlStaleIndex = errors.New("store: protected raft entry would regress applied index")
var ErrExternalSnapshotControlState = errors.New("store: protected control state requires explicit v5 external rebase")

// RaftControlMetadataStore stages opaque policy, reservation, receipt, journal
// and learner records in the SAME transaction as inner indexed mutations.
// Record keys are nonempty suffixes, not physical namespace-prefixed keys.
// Staging requires ApplyRaftEntry with a nonzero index and its callback context.
// Read returns private bytes and ErrKeyNotFound for a missing record. The
// caller owns record codecs, provenance, duplicate validation and retention.
// A rejection receipt is staged followed by a nil callback result; returning
// any callback error aborts ALL changes, including the receipt.
type RaftControlMetadataStore interface {
	// ApplyRaftControlMetadata is a synced metadata-only transaction for J's
	// PREPARED/PUBLISHED phases. It cannot mutate data or advance applied index.
	ApplyRaftControlMetadata(context.Context, func(context.Context) error) error
	// StageRaftEntryMutationsPreservingLastCommitTS stages an inner MVCC
	// configuration projection without advertising a new data watermark.
	// Only the exact MigrationConfigurationIndexKey is supported, not adjacent
	// keys or arbitrary data. Invalid/mixed key lists fail the entire scope
	// before staging any mutation, even if the caller ignores the error.
	// Unlike the unchanged direct auxiliary-write API, it requires an indexed scope.
	StageRaftEntryMutationsPreservingLastCommitTS(context.Context, []*KVPairMutation, [][]byte, uint64, uint64) error
	ReadRaftControlMetadata(context.Context, []byte) ([]byte, error)
	StageRaftControlMetadata(context.Context, []byte, []byte) error
	DeleteRaftControlMetadata(context.Context, []byte) error
}

func (s *pebbleStore) StageRaftEntryMutationsPreservingLastCommitTS(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error {
	scope := s.raftEntryScopeFrom(ctx)
	if scope == nil {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	if scope.appliedIndex == 0 {
		return scope.fail(errors.WithStack(ErrRaftControlScopeRequired))
	}
	if err := validateRaftControlProjection(mutations); err != nil {
		return scope.fail(err)
	}
	scope.forceSync = true
	return s.stagePreservingMutationsInRaftEntry(ctx, scope, mutations, readKeys, startTS, commitTS)
}

func (s *mvccStore) StageRaftEntryMutationsPreservingLastCommitTS(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error {
	scope := s.memoryEntryScope(ctx)
	if scope == nil {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	if scope.index == 0 {
		return scope.fail(errors.WithStack(ErrRaftControlScopeRequired))
	}
	if err := scope.allowData(); err != nil {
		return err
	}
	if err := validateRaftControlProjection(mutations); err != nil {
		return scope.fail(err)
	}
	return scope.result(scope.staged.ApplyMutationsPreservingLastCommitTS(ctx, mutations, readKeys, startTS, commitTS))
}

func validateRaftControlProjection(mutations []*KVPairMutation) error {
	for _, mutation := range mutations {
		if mutation == nil || !bytes.Equal(mutation.Key, MigrationConfigurationIndexKey()) {
			return errors.WithStack(ErrRaftControlProjectionKey)
		}
	}
	return nil
}

func (s *pebbleStore) ApplyRaftControlMetadata(ctx context.Context, fn func(context.Context) error) error {
	return s.applyRaftEntry(ctx, 0, true, fn)
}

func (s *mvccStore) ApplyRaftControlMetadata(ctx context.Context, fn func(context.Context) error) error {
	return s.applyMemoryRaftEntry(ctx, 0, true, fn)
}

func IsRaftControlMetadataKey(key []byte) bool {
	return bytes.HasPrefix(key, []byte(RaftControlMetadataPrefix))
}

func raftControlKey(key []byte) ([]byte, error) {
	if len(key) == 0 || len(key) > maxSnapshotKeySize-len(RaftControlMetadataPrefix) {
		return nil, errors.WithStack(ErrRaftControlKey)
	}
	return append([]byte(RaftControlMetadataPrefix), key...), nil
}

func reservedTransferKey(key []byte) bool {
	if bytes.HasPrefix(key, []byte(generationPrefix)) {
		return true
	}
	return bytes.HasPrefix(key, []byte("migration-v4/")) || bytes.HasPrefix(key, []byte("migration-v4-index/")) || string(key) == v4ControlBudgetKey || string(key) == v4IsolatedBudgetKey || bytes.HasPrefix(key, []byte(v4JobBudgetPrefix)) || bytes.HasPrefix(key, []byte(v4JobAllowancePrefix))
}

func validateRaftControlStage(ctx context.Context, key, value []byte) ([]byte, error) {
	if string(key) == routeActivationKey && ctx.Value(routeActivationStageKey{}) != true {
		return nil, errors.WithStack(ErrRaftControlScopeRequired)
	}
	if bytes.Equal(key, []byte(migrationDrainInventoryKey)) && ctx.Value(migrationDrainStageKey{}) != true {
		return nil, errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "inventory requires typed Raft publication")
	}
	if reservedTransferKey(key) && ctx.Value(v4MetadataScope{}) != true {
		return nil, errors.WithStack(ErrRaftControlScopeRequired)
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	if err := validateValueSize(value); err != nil {
		return nil, err
	}
	return raftControlKey(key)
}

func validateOrdinaryControlKey(key []byte) error {
	if IsRaftControlMetadataKey(key) {
		return errors.WithStack(errMVCCMetadataKeyCollision)
	}
	return nil
}

func validateControlVersionKey(key []byte, timestamp uint64) error {
	if err := validateOrdinaryControlKey(key); err != nil {
		return err
	}
	// A short logical key can borrow the inverted timestamp suffix to collide
	// with a raw metadata row. Long keys were checked without allocating above.
	if len(key) < len(RaftControlMetadataPrefix) && len(key)+timestampSize >= len(RaftControlMetadataPrefix) && IsRaftControlMetadataKey(encodeKey(key, timestamp)) {
		return errors.WithStack(errMVCCMetadataKeyCollision)
	}
	return nil
}

// preEntryControlRead selects published metadata while retaining the entry's
// scope checks. Ordinary control reads see mutations staged by the callback.
type preEntryControlRead struct{}

func (s *pebbleStore) ReadRaftControlMetadata(ctx context.Context, key []byte) ([]byte, error) {
	physical, err := raftControlKey(key)
	if err != nil {
		return nil, s.failControlRead(ctx, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, s.failControlRead(ctx, errors.WithStack(err))
	}
	// The snapshot owner already pins dbMu. Acquiring another RLock here
	// can deadlock with a concurrent restore waiting for the write lock.
	if sc := s.raftEntryScopeFrom(ctx); sc != nil && sc.generationSnapshot != nil {
		if sc.closed {
			return nil, ErrRaftControlScopeRequired
		}
		return s.readControlFrom(ctx, sc.generationSnapshot, physical)
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.readControlLocked(ctx, physical)
}

func (s *pebbleStore) readControlLocked(ctx context.Context, physical []byte) ([]byte, error) {
	if err := s.requireOpenDBLocked(); err != nil {
		return nil, s.failControlRead(ctx, err)
	}
	var reader pebble.Reader = s.db
	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		if scope.failed != nil {
			return nil, scope.failed
		}
		if s.db != scope.db {
			return nil, scope.fail(errors.WithStack(ErrRaftEntryStoreSwapped))
		}
		if ctx.Value(preEntryControlRead{}) != true {
			reader = scope.batch
		}
	}
	return s.readControlFrom(ctx, reader, physical)
}

func (s *pebbleStore) readControlFrom(ctx context.Context, reader pebble.Reader, physical []byte) ([]byte, error) {
	if budget := ReadBudgetFromContext(ctx); budget != nil {
		value, err := s.readControlWithinBudget(reader, s.keys.meta(physical), budget)
		if err != nil && !errors.Is(err, ErrKeyNotFound) {
			return nil, s.failControlRead(ctx, err)
		}
		return value, err
	}
	value, closer, err := reader.Get(s.keys.meta(physical))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, ErrKeyNotFound
	}
	if err != nil {
		return nil, s.failControlRead(ctx, errors.WithStack(err))
	}
	decoded, err := s.decodeRaftControlValue(s.keys.meta(physical), value)
	err = errors.Join(err, errors.WithStack(closer.Close()))
	if err != nil {
		return nil, s.failControlRead(ctx, err)
	}
	return decoded, nil
}

// The V4 control namespace includes copied data rows and event pages.
// A point Get would fetch a separated value before we can check its size.
func (s *pebbleStore) readControlWithinBudget(reader pebble.Reader, key []byte, budget *ReadByteBudget) ([]byte, error) {
	it, err := reader.NewIter(&pebble.IterOptions{LowerBound: key})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer it.Close()
	if !it.SeekGE(key) || !bytes.Equal(key, it.Key()) {
		if err := it.Error(); err != nil {
			return nil, errors.WithStack(err)
		}
		return nil, ErrKeyNotFound
	}
	return s.controlValueAt(it, budget)
}

func (s *pebbleStore) controlValueAt(it *pebble.Iterator, budget *ReadByteBudget) ([]byte, error) {
	if err := budget.reserveStoredValue(it); err != nil {
		return nil, err
	}
	value, err := it.ValueAndErr()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return s.decodeControlWithinBudget(it.Key(), value, budget)
}

func (s *pebbleStore) failControlRead(ctx context.Context, err error) error {
	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		return scope.fail(err)
	}
	return err
}

func (s *pebbleStore) decodeRaftControlValue(key, value []byte) ([]byte, error) {
	return s.decodeControlWithinBudget(key, value, nil)
}

func (s *pebbleStore) decodeControlWithinBudget(key, value []byte, budget *ReadByteBudget) ([]byte, error) {
	sv, err := decodeValue(value)
	if err != nil {
		return nil, err
	}
	if sv.Tombstone || sv.ExpireAt != 0 {
		return nil, errors.New("store: corrupt raft control metadata value")
	}
	plain, flag, err := s.decryptAuthenticatedForKey(key, sv, sv.Value)
	if err != nil {
		return nil, err
	}
	plain, err = decompressWithinBudget(plain, flag, budget)
	return bytes.Clone(plain), err
}

func (s *pebbleStore) StageRaftControlMetadata(ctx context.Context, key, value []byte) error {
	return s.stageRaftControlMetadata(ctx, key, value, false)
}

func (s *pebbleStore) DeleteRaftControlMetadata(ctx context.Context, key []byte) error {
	return s.stageRaftControlMetadata(ctx, key, nil, true)
}

func (sc *raftEntryScope) writableControlScope() bool {
	return sc != nil && !sc.closed && sc.generationSnapshot == nil
}

func (s *pebbleStore) stageRaftControlMetadata(ctx context.Context, key, value []byte, remove bool) error {
	scope := s.raftEntryScopeFrom(ctx)
	if !scope.writableControlScope() {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	if err := validateRaftControlScope(scope.appliedIndex, scope.controlOnly, key); err != nil {
		return scope.fail(err)
	}
	if scope.failed != nil {
		return scope.failed
	}
	physical, err := s.validatePebbleControlStage(ctx, key, value)
	if err != nil {
		return scope.fail(err)
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if s.db != scope.db {
		return scope.fail(errors.WithStack(ErrRaftEntryStoreSwapped))
	}
	physical = s.keys.meta(physical)
	if err := scope.v4Measured.replace(scope, physical, key, value, remove); err != nil {
		return scope.fail(err)
	}
	if remove {
		err = scope.batch.Delete(physical, nil)
	} else {
		var body []byte
		var state byte
		body, state, err = s.encryptForKey(physical, value, 0, false)
		if err == nil {
			err = scope.batch.Set(physical, encodeValue(body, false, 0, state), nil)
		}
	}
	if err != nil {
		return scope.fail(errors.WithStack(err))
	}
	scope.invalidateGenerationForControlKey(key)
	scope.touched = true
	scope.forceSync = true
	return nil
}

func (scope *raftEntryScope) invalidateGenerationForControlKey(key []byte) {
	if reservedTransferKey(key) && !scope.generationChanged {
		scope.generationChanged = true
		scope.store.generationVerification.invalidate()
	}
}

func (s *mvccStore) ReadRaftControlMetadata(ctx context.Context, key []byte) ([]byte, error) {
	if scope := s.memoryEntryScope(ctx); scope != nil {
		if scope.failed != nil {
			return nil, scope.failed
		}
		reader := scope.staged
		if ctx.Value(preEntryControlRead{}) == true {
			reader = s
		}
		value, err := reader.readControlMetadata(ctx, key)
		if err != nil && !errors.Is(err, ErrKeyNotFound) {
			return nil, scope.fail(err)
		}
		return value, err
	}
	return s.readControlMetadata(ctx, key)
}

func (s *mvccStore) readControlMetadata(ctx context.Context, key []byte) ([]byte, error) {
	if _, err := raftControlKey(key); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if change, ok := s.controlOverlay[string(key)]; ok {
		if change.removed {
			return nil, ErrKeyNotFound
		}
		return bytes.Clone(change.value), nil
	}
	value, ok := s.raftControl[string(key)]
	if !ok {
		return nil, ErrKeyNotFound
	}
	return bytes.Clone(value), nil
}

func (s *mvccStore) StageRaftControlMetadata(ctx context.Context, key, value []byte) error {
	return s.stageMemoryControlMetadata(ctx, key, value, false)
}

func (s *mvccStore) DeleteRaftControlMetadata(ctx context.Context, key []byte) error {
	return s.stageMemoryControlMetadata(ctx, key, nil, true)
}

func (s *mvccStore) stageMemoryControlMetadata(ctx context.Context, key, value []byte, remove bool) error {
	scope := s.memoryEntryScope(ctx)
	if scope == nil {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	if err := validateRaftControlScope(scope.index, scope.controlOnly, key); err != nil {
		return scope.fail(err)
	}
	if scope.failed != nil {
		return scope.failed
	}
	if !scope.controlOnly && scope.index < scope.staged.controlAppliedIndex {
		return scope.fail(errors.WithStack(ErrRaftControlStaleIndex))
	}
	if _, err := validateRaftControlStage(ctx, key, value); err != nil {
		return scope.fail(err)
	}
	if remove {
		scope.staged.controlOverlay[string(key)] = memoryControlValue{removed: true}
	} else {
		scope.staged.controlOverlay[string(key)] = memoryControlValue{value: bytes.Clone(value)}
	}
	scope.staged.controlAppliedIndex = max(scope.staged.controlAppliedIndex, scope.index)
	scope.touched = true
	return nil
}

func validateRaftControlScope(index uint64, controlOnly bool, key []byte) error {
	if index == 0 && (!controlOnly || bytes.HasPrefix(key, []byte(RaftControlReceiptKeyPrefix))) {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	return nil
}
