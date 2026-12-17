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
// Participant receipts, history holds and the V4 budget ledger have typed
// writers. Generic sets and deletes of those keys abort the transaction.
// A rejection receipt is staged followed by a nil callback result; returning
// any callback error aborts ALL changes, including the receipt.
type RaftControlMetadataStore interface {
	RaftControlMetadataReader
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
	StageRaftControlMetadata(context.Context, []byte, []byte) error
	DeleteRaftControlMetadata(context.Context, []byte) error
}

// RaftControlMetadataReader reads committed control metadata.
type RaftControlMetadataReader interface {
	ReadRaftControlMetadata(context.Context, []byte) ([]byte, error)
}

func (s *pebbleStore) StageRaftEntryMutationsPreservingLastCommitTS(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error {
	scope := s.raftEntryScopeFrom(ctx)
	if scope == nil {
		return s.restoreErrorOr(errors.WithStack(ErrRaftControlScopeRequired))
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

func validateV4ControlStage(ctx context.Context, key []byte) error {
	if bytes.HasPrefix(key, []byte(v4DataPrefix)) && ctx.Value(v4MetadataScope{}) != true {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	if (bytes.HasPrefix(key, []byte("migration-v4/")) || bytes.HasPrefix(key, []byte("migration-v4-index/"))) && ctx.Value(v4MetadataScope{}) != true {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	if bytes.Equal(key, []byte(v4ControlBudgetKey)) {
		return errors.WithStack(ErrInvalidExportBudget)
	}
	if bytes.HasPrefix(key, []byte(v4ParticipantPrefix)) {
		return errors.WithStack(errV4ParticipantEvidence)
	}
	return nil
}

func validateRaftControlStage(ctx context.Context, key, value []byte) error {
	if err := validateV4ControlStage(ctx, key); err != nil {
		return err
	}
	if isMVCCHistoryControlKey(key) {
		return errors.WithStack(ErrStaleMVCCHistoryHold)
	}
	if bytes.Equal(key, []byte(migrationDrainInventoryKey)) && ctx.Value(migrationDrainStageKey{}) != true {
		return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "inventory requires typed Raft publication")
	}
	if (bytes.Equal(key, []byte(versionRetirementMetadataKey)) || bytes.Equal(key, []byte(versionAdoptionMetadataKey))) && ctx.Value(versionRetirementStageKey{}) != true {
		return errors.WithStack(ErrVersionRetirementConflict)
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	return validateValueSize(value)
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
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if s.db == nil {
		return nil, s.failControlRead(ctx, s.unavailableDBError())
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
	return s.readControlFrom(ctx, reader, s.keys.meta(physical))
}

func (s *pebbleStore) readControlFrom(ctx context.Context, reader pebble.Reader, key []byte) ([]byte, error) {
	value, closer, err := reader.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, ErrKeyNotFound
	}
	if err != nil {
		return nil, s.failControlRead(ctx, errors.WithStack(err))
	}
	decoded, err := s.decodeRaftControlValue(key, value)
	err = errors.Join(err, errors.WithStack(closer.Close()))
	if err != nil {
		return nil, s.failControlRead(ctx, err)
	}
	return decoded, nil
}

func (s *pebbleStore) failControlRead(ctx context.Context, err error) error {
	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		return scope.fail(err)
	}
	return err
}

func (s *pebbleStore) decodeRaftControlValue(key, value []byte) ([]byte, error) {
	sv, err := decodeValue(value)
	if err != nil {
		return nil, err
	}
	if sv.Tombstone || sv.ExpireAt != 0 || sv.AdoptionEpoch != 0 {
		return nil, errors.New("store: corrupt raft control metadata value")
	}
	plain, flag, err := s.decryptAuthenticatedForKey(key, sv, sv.Value)
	if err != nil {
		return nil, err
	}
	plain, err = decompressAuthenticatedValue(plain, flag)
	return bytes.Clone(plain), err
}

func (s *pebbleStore) StageRaftControlMetadata(ctx context.Context, key, value []byte) error {
	return s.stageRaftControlMetadata(ctx, key, value, false)
}

func (s *pebbleStore) DeleteRaftControlMetadata(ctx context.Context, key []byte) error {
	return s.stageRaftControlMetadata(ctx, key, nil, true)
}

func (s *pebbleStore) stageRaftControlMetadata(ctx context.Context, key, value []byte, remove bool) error {
	physical, err := raftControlKey(key)
	scope := s.raftEntryScopeFrom(ctx)
	if scope == nil {
		return s.restoreErrorOr(errors.WithStack(ErrRaftControlScopeRequired))
	}
	if scope.failed != nil {
		return scope.failed
	}
	if err != nil {
		return scope.fail(err)
	}
	key = physical[len(RaftControlMetadataPrefix):]
	if err := validateRaftControlScope(scope.appliedIndex, scope.controlOnly, key); err != nil {
		return scope.fail(err)
	}
	if err := validateRaftControlStage(ctx, key, value); err != nil {
		return scope.fail(err)
	}
	if string(key) == migrationMarker {
		if err := s.checkMigrationMarkerWrite(ctx, value); err != nil {
			return scope.fail(err)
		}
	}
	return scope.writeControlMetadata(physical, value, remove)
}

func (scope *raftEntryScope) writeControlMetadata(physical, value []byte, remove bool) error {
	s := scope.store
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if s.db != scope.db {
		return scope.fail(errors.WithStack(ErrRaftEntryStoreSwapped))
	}
	key := physical[len(RaftControlMetadataPrefix):]
	physical = s.keys.meta(physical)
	if err := scope.v4Measured.replace(scope, physical, key, value, remove); err != nil {
		return scope.fail(err)
	}
	var err error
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
	scope.touched = true
	scope.forceSync = true
	return nil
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
	physical, err := raftControlKey(key)
	scope := s.memoryEntryScope(ctx)
	if scope == nil {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	if scope.failed != nil {
		return scope.failed
	}
	if err != nil {
		return scope.fail(err)
	}
	key = physical[len(RaftControlMetadataPrefix):]
	if err := validateRaftControlScope(scope.index, scope.controlOnly, key); err != nil {
		return scope.fail(err)
	}
	if !scope.controlOnly && scope.index < scope.staged.controlAppliedIndex {
		return scope.fail(errors.WithStack(ErrRaftControlStaleIndex))
	}
	if err := validateRaftControlStage(ctx, key, value); err != nil {
		return scope.fail(err)
	}
	if err := scope.checkMemoryMarker(ctx, key, value); err != nil {
		return scope.fail(err)
	}
	scope.writeControlMetadata(key, value, remove)
	return nil
}

func (scope *memoryRaftEntry) checkMemoryMarker(ctx context.Context, key, value []byte) error {
	if string(key) == migrationMarker {
		if len(value) > 1 && value[0] == RouteScopedVersion {
			return errors.WithStack(ErrRaftControlScopeRequired)
		}
		old, err := scope.staged.readControlMetadata(ctx, key)
		if err != nil && !errors.Is(err, ErrKeyNotFound) {
			return err
		}
		if len(old) > 1 && old[0] == RouteScopedVersion {
			return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "V4 marker is immutable")
		}
	}
	return nil
}

func (scope *memoryRaftEntry) writeControlMetadata(key, value []byte, remove bool) {
	if remove {
		scope.staged.controlOverlay[string(key)] = memoryControlValue{removed: true}
	} else {
		scope.staged.controlOverlay[string(key)] = memoryControlValue{value: bytes.Clone(value)}
	}
	scope.staged.controlAppliedIndex = max(scope.staged.controlAppliedIndex, scope.index)
	scope.touched = true
}

func validateRaftControlScope(index uint64, controlOnly bool, key []byte) error {
	if index == 0 && (!controlOnly || bytes.HasPrefix(key, []byte(RaftControlReceiptKeyPrefix))) {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	return nil
}
