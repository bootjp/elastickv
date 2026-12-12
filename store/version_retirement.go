package store

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"sort"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const versionRetirementMetadataKey = "version-retirement/v1"
const maxVersionRetirementRecords = 4096
const maxVersionRetirementMetadataBytes = 8 << 20

var ErrVersionRetirementUnavailable = errors.New("store: version retirement selector is unavailable")

// ErrLegacyAliasMigration requires a route-scoped absence barrier unavailable in v3.
var ErrLegacyAliasMigration = errors.New("migration of legacy list aliases requires route-scoped absence barriers")

var ErrVersionRetirementConflict = errors.New("store: version retirement identity conflict")

// VersionRetirement is an immutable, replicated source-retirement decision.
// Selector is an opaque, versioned description owned by the routing layer.
// Its compiler must be installed before a recovered store can serve the range.
type VersionRetirement struct {
	ID                 string
	JobID              uint64
	GroupID            uint64
	ConfigurationIndex uint64
	Generation         string
	CommitCeiling      uint64
	StartKey           []byte
	EndKey             []byte
	Selector           []byte
	Epoch              uint64 `json:",omitempty"`
	NoReclaim          bool   `json:",omitempty"`
	// For V4 the immutable record is also the terminal bracket result. ID is
	// the stable bracket slot and Epoch is the epoch returned on retry.
	V4Request []byte `json:",omitempty"`
}

type VersionRetirementSelector struct {
	// AuthorizeCutover checks the durable serving state and applied configuration
	// before either physical cleanup or logical retirement.
	AuthorizeCutover  func(MigrationServingState, uint64, VersionRetirement) error
	AuthorizeV4Source func(MigrationServingState, uint64, VersionRetirement) error
	CheckV4Record     func(VersionRetirement) bool
	Match             func(key, value []byte) bool
	// Recover the required physical anchor policy even for records written
	// before NoReclaim was persisted.
	NoReclaim bool
}

type VersionRetirementCompiler func([]byte) (VersionRetirementSelector, error)

type VersionRetirementStore interface {
	ConfigureVersionRetirement(VersionRetirementCompiler) error
	ValidateVersionRetirement(context.Context, VersionRetirement) error
	StageVersionRetirement(context.Context, VersionRetirement) error
	ReclaimVersionRetirement(context.Context, uint64, string) (CleanupVersionsResult, error)
	StageVersionAdoptionActivation(context.Context) error
	VersionAdoptionReady(context.Context) error
}

type compiledVersionRetirement struct {
	record VersionRetirement
	// Keep the committed encoding separate from slices exposed to callbacks.
	encoded json.RawMessage
	match   func(key, value []byte) bool
}

type versionRetirementState struct {
	compiler VersionRetirementCompiler
	records  []compiledVersionRetirement
	// Local, disposable progress. Rebuilt on restore/reopen; never replicated
	// or used as a logical visibility decision.
	reclamation   map[string]CleanupVersionsResult
	adoptionEpoch uint64
}

type versionRetirementStageKey struct{}

func encodeVersionRetirements(records []compiledVersionRetirement) ([]byte, error) {
	values := make([]json.RawMessage, len(records))
	for i, entry := range records {
		values[i] = entry.encoded
	}
	data, err := json.Marshal(values)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if len(data) > maxVersionRetirementMetadataBytes {
		return nil, errors.WithStack(ErrValueTooLarge)
	}
	return data, nil
}

func decodeVersionRetirements(data []byte, compiler VersionRetirementCompiler) (versionRetirementState, error) {
	state := versionRetirementState{compiler: compiler}
	if len(data) == 0 {
		return state, nil
	}
	if len(data) > maxVersionRetirementMetadataBytes {
		return state, errors.WithStack(ErrValueTooLarge)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var records []VersionRetirement
	if err := decoder.Decode(&records); err != nil {
		return state, errors.Wrap(err, "decode version retirements")
	}
	if records == nil {
		return state, errors.New("null version retirement metadata")
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return state, errors.New("trailing version retirement data")
	}
	for _, record := range records {
		var err error
		state, err = state.append(record)
		if err != nil {
			return versionRetirementState{}, err
		}
	}
	if len(state.records) != len(records) {
		return versionRetirementState{}, errors.WithStack(ErrVersionRetirementConflict)
	}
	return state, nil
}

func validVersionRetirement(record VersionRetirement) bool {
	return record.ID != "" && record.JobID != 0 && record.GroupID != 0 &&
		record.ConfigurationIndex != 0 && record.Generation != "" && record.CommitCeiling != 0 &&
		validVersionRetirementBounds(record) && validV4RetirementRecord(record)
}

func validVersionRetirementBounds(record VersionRetirement) bool {
	return len(record.ID) <= maxSnapshotKeySize && len(record.Generation) <= maxSnapshotKeySize &&
		len(record.StartKey) <= maxSnapshotKeySize && len(record.EndKey) <= maxSnapshotKeySize &&
		len(record.Selector) <= maxVersionRetirementMetadataBytes &&
		len(record.Selector) != 0 && (len(record.EndKey) == 0 || bytes.Compare(record.StartKey, record.EndKey) < 0)
}

func (state versionRetirementState) append(record VersionRetirement) (versionRetirementState, error) {
	if !validVersionRetirement(record) {
		return state, errors.WithStack(ErrVersionRetirementConflict)
	}
	selector, err := compileVersionRetirement(state.compiler, record.Selector)
	if err != nil {
		return state, err
	}
	if state.compiler != nil && !selector.validV4Binding(record) {
		return state, errors.WithStack(ErrVersionRetirementConflict)
	}
	record.NoReclaim = record.NoReclaim || selector.NoReclaim
	encoded, err := json.Marshal(record)
	if err != nil {
		return state, errors.WithStack(err)
	}
	if existing := state.retirementByID(record.ID); existing != nil {
		if !bytes.Equal(existing.encoded, encoded) {
			return state, errors.WithStack(ErrVersionRetirementConflict)
		}
		return state, nil
	}
	if len(state.records) >= maxVersionRetirementRecords {
		return state, errors.WithStack(ErrValueTooLarge)
	}
	entry := compiledVersionRetirement{record: record.clone(), encoded: encoded, match: selector.Match}
	state.records = append(append([]compiledVersionRetirement(nil), state.records...), entry)
	sort.Slice(state.records, func(i, j int) bool { return state.records[i].record.ID < state.records[j].record.ID })
	return state, nil
}

func (record VersionRetirement) clone() VersionRetirement {
	record.StartKey, record.EndKey = bytes.Clone(record.StartKey), bytes.Clone(record.EndKey)
	record.Selector, record.V4Request = bytes.Clone(record.Selector), bytes.Clone(record.V4Request)
	return record
}

func (state versionRetirementState) retirementByID(id string) *compiledVersionRetirement {
	for i := range state.records {
		if state.records[i].record.ID == id {
			return &state.records[i]
		}
	}
	return nil
}

func compileVersionRetirement(compiler VersionRetirementCompiler, selector []byte) (VersionRetirementSelector, error) {
	if compiler == nil {
		return VersionRetirementSelector{}, nil
	}
	match, err := compiler(bytes.Clone(selector))
	if err != nil {
		return VersionRetirementSelector{}, err
	}
	if match.Match == nil {
		return VersionRetirementSelector{}, errors.WithStack(ErrVersionRetirementUnavailable)
	}
	return match, nil
}

func (state versionRetirementState) retired(key, value []byte, commitTS uint64, adoptionEpoch uint64) (bool, error) {
	if adoptionEpoch > state.adoptionEpoch {
		return false, errors.WithStack(ErrVersionRetirementUnavailable)
	}
	for _, entry := range state.records {
		record := entry.record
		if adoptionEpoch > record.Epoch || commitTS > record.CommitCeiling || bytes.Compare(key, record.StartKey) < 0 ||
			(len(record.EndKey) != 0 && bytes.Compare(key, record.EndKey) >= 0) {
			continue
		}
		if entry.match == nil {
			return false, errors.WithStack(ErrVersionRetirementUnavailable)
		}
		if entry.match(key, value) {
			return true, nil
		}
	}
	return false, nil
}

func (s *pebbleStore) versionRetirementFor(ctx context.Context) versionRetirementState {
	if scope := s.raftEntryScopeFrom(ctx); scope != nil && scope.versionRetirement != nil {
		return *scope.versionRetirement
	}
	return s.versionRetirement
}

func (s *pebbleStore) retiredIteratorEntry(ctx context.Context, iter *pebble.Iterator) (bool, error) {
	state := s.versionRetirementFor(ctx)
	raw := iter.Value()
	if len(state.records) == 0 && (len(raw) == 0 || raw[0]&adoptedVersionMask == 0) {
		return false, nil
	}
	key, timestamp := s.keys.decode(iter.Key())
	if key == nil {
		return false, errors.WithStack(ErrVersionRetirementUnavailable)
	}
	value, err := decodeValueView(iter.Value())
	if err != nil {
		return false, err
	}
	plain, flag, err := s.decryptAuthenticatedForKey(iter.Key(), value, value.Value)
	if err != nil {
		return false, err
	}
	plain, err = finishAuthenticatedValue(plain, flag)
	if err != nil {
		return false, err
	}
	if value.Tombstone {
		plain = nil
	}
	return state.retired(key, plain, timestamp, value.AdoptionEpoch)
}

func (s *pebbleStore) requireRetainedIteratorEntry(ctx context.Context, iter *pebble.Iterator) error {
	retired, err := s.retiredIteratorEntry(ctx, iter)
	if err != nil {
		return err
	}
	if retired {
		return ErrKeyNotFound
	}
	return nil
}

func (s *pebbleStore) retainedConflictResult(ctx context.Context, iter *pebble.Iterator, ts uint64, exists bool, err error) (uint64, bool, error) {
	if err != nil || !exists {
		return ts, exists, err
	}
	retired, err := s.retiredIteratorEntry(ctx, iter)
	if err != nil || retired {
		return 0, false, err
	}
	return ts, exists, nil
}

func (s *pebbleStore) retainedCommittedVersionAt(ctx context.Context, key []byte, ts uint64) (bool, error) {
	physical := s.keys.point(key, ts)
	if s.keys.isMeta(physical) {
		return false, nil
	}
	iter, err := s.raftEntryReader(ctx).NewIter(&pebble.IterOptions{LowerBound: physical, UpperBound: s.keys.versionEnd(key)})
	if err != nil {
		return false, errors.WithStack(err)
	}
	defer iter.Close()
	if !iter.First() || !bytes.Equal(iter.Key(), physical) {
		return false, errors.WithStack(iter.Error())
	}
	retired, err := s.retiredIteratorEntry(ctx, iter)
	return !retired, err
}

func (s *mvccStore) visibleRetainedValue(key []byte, versions []VersionedValue, ts uint64) ([]byte, bool, error) {
	version := versionAt(versions, ts)
	if version == nil {
		return nil, false, nil
	}
	retired, err := s.versionRetirement.retired(key, version.Value, version.TS, version.adoptionEpoch)
	if err != nil || retired {
		return nil, false, err
	}
	value, visible := version.valueAt(ts)
	return value, visible, nil
}

func (s *mvccStore) appendMemoryScanKV(key []byte, versions []VersionedValue, ts uint64, result *[]*KVPair) error {
	value, visible, err := s.visibleRetainedValue(key, versions, ts)
	if err != nil {
		return err
	}
	if visible {
		*result = append(*result, &KVPair{Key: bytes.Clone(key), Value: bytes.Clone(value)})
	}
	return nil
}

func (state versionRetirementState) validateImport(versions []MVCCVersion, logicalKey func([]byte) []byte) error {
	if len(state.records) == 0 {
		return nil
	}
	for _, version := range versions {
		key := version.Key
		if logicalKey != nil {
			key = logicalKey(key)
		}
		retired, err := state.retired(key, version.Value, version.CommitTS, version.adoptionEpoch)
		if err != nil {
			return err
		}
		if retired {
			return errors.WithStack(ErrMigrationRetired)
		}
	}
	return nil
}

func (state versionRetirementState) validateWrite(key, value []byte, ts uint64) error {
	retired, err := state.retired(key, value, ts, 0)
	if err != nil {
		return err
	}
	if retired {
		return errors.WithStack(ErrMigrationRetired)
	}
	return nil
}

func (state versionRetirementState) validateMutations(mutations []*KVPairMutation, ts uint64) error {
	if len(state.records) == 0 {
		return nil
	}
	for _, mutation := range mutations {
		if mutation == nil {
			continue
		}
		value := mutation.Value
		if mutation.Op == OpTypeDelete {
			value = nil
		}
		if err := state.validateWrite(mutation.Key, value, ts); err != nil {
			return err
		}
	}
	return nil
}

func (s *mvccStore) validateRetirementAndCommitFence(mutations []*KVPairMutation, ts uint64, fenced bool) error {
	if err := s.versionRetirement.validateMutations(mutations, ts); err != nil {
		return err
	}
	return checkCommitTSFence(mutations, ts, s.lastCommitTS, fenced)
}

func (s *pebbleStore) loadVersionRetirements() error {
	epochBytes, err := s.readRetirementMetadata(versionAdoptionMetadataKey)
	if err != nil {
		return err
	}
	epoch, err := decodeVersionAdoptionEpoch(epochBytes)
	if err != nil {
		return err
	}
	data, err := s.readRetirementMetadata(versionRetirementMetadataKey)
	if err != nil {
		return err
	}
	state, err := recoverVersionRetirements(s, data, s.versionRetirement.compiler)
	if err != nil {
		return err
	}
	s.versionRetirement, err = validateVersionRetirementEpochs(state, epoch)
	if err != nil {
		return err
	}
	return nil
}

func (s *pebbleStore) readRetirementMetadata(name string) ([]byte, error) {
	raw, err := raftControlKey([]byte(name))
	if err != nil {
		return nil, err
	}
	key := s.keys.meta(raw)
	value, closer, err := s.db.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	data, err := s.decodeRaftControlValue(key, value)
	if err := errors.Join(err, closer.Close()); err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return nil, errors.WithStack(ErrVersionRetirementUnavailable)
	}
	return data, nil
}

func (s *pebbleStore) ConfigureVersionRetirement(compiler VersionRetirementCompiler) error {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	if s.db == nil {
		return s.unavailableDBError()
	}
	data, err := encodeVersionRetirements(s.versionRetirement.records)
	if err != nil {
		return err
	}
	state, err := recoverVersionRetirements(s, data, compiler)
	if err == nil {
		s.versionRetirement, err = validateVersionRetirementEpochs(state, s.versionRetirement.adoptionEpoch)
	}
	return err
}

func (record *VersionRetirement) cleanupAuthorityOptions() CleanupVersionsOptions {
	return CleanupVersionsOptions{JobID: record.JobID, StartKey: record.StartKey, EndKey: record.EndKey, Retirement: record}
}

func (s *pebbleStore) StageVersionRetirement(ctx context.Context, record VersionRetirement) error {
	scope := s.raftEntryScopeFrom(ctx)
	if scope == nil || scope.appliedIndex == 0 || scope.controlOnly {
		return s.restoreErrorOr(errors.WithStack(ErrRaftControlScopeRequired))
	}
	if record.V4Request != nil {
		return scope.fail(ErrMigrationCleanupCutover)
	}
	if err := s.lockOpenDB(); err != nil {
		return scope.fail(err)
	}
	state := s.versionRetirementFor(ctx)
	err := s.checkCleanupJobLocked(ctx, record.cleanupAuthorityOptions())
	s.dbMu.RUnlock()
	if err != nil {
		return scope.fail(err)
	}
	state, record, err = prepareVersionRetirementEpoch(state, record)
	if err != nil {
		return scope.fail(err)
	}
	return s.stagePreparedVersionRetirement(ctx, state, record)
}

func (s *pebbleStore) stagePreparedVersionRetirement(ctx context.Context, state versionRetirementState, record VersionRetirement) error {
	scope := s.raftEntryScopeFrom(ctx)
	state, err := state.append(record)
	if err != nil {
		return scope.fail(err)
	}
	data, err := encodeVersionRetirements(state.records)
	if err != nil {
		return scope.fail(err)
	}
	stageCtx := context.WithValue(ctx, versionRetirementStageKey{}, true)
	if err := stageVersionAdoptionEpoch(stageCtx, s, state.adoptionEpoch); err != nil {
		return err
	}
	if err := s.StageRaftControlMetadata(stageCtx, []byte(versionRetirementMetadataKey), data); err != nil {
		return err
	}
	scope.versionRetirement = &state
	return nil
}

func validateVersionRetirementState(state versionRetirementState, record VersionRetirement) error {
	if state.compiler == nil {
		return errors.WithStack(ErrVersionRetirementUnavailable)
	}
	state, record, err := prepareVersionRetirementEpoch(state, record)
	if err != nil {
		return err
	}
	state, err = state.append(record)
	if err != nil {
		return err
	}
	_, err = encodeVersionRetirements(state.records)
	return err
}

func (s *pebbleStore) ValidateVersionRetirement(ctx context.Context, record VersionRetirement) error {
	if err := s.lockOpenDB(); err != nil {
		return err
	}
	defer s.dbMu.RUnlock()
	return validateVersionRetirementState(s.versionRetirementFor(ctx), record)
}

func (s *mvccStore) ValidateVersionRetirement(ctx context.Context, record VersionRetirement) error {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.ValidateVersionRetirement(ctx, record)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	return validateVersionRetirementState(s.versionRetirement, record)
}

func (s *mvccStore) ConfigureVersionRetirement(compiler VersionRetirementCompiler) error {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.mtx.Lock()
	defer s.mtx.Unlock()
	state, err := recoverVersionRetirements(s, s.raftControl[versionRetirementMetadataKey], compiler)
	if err == nil {
		epoch, epochErr := decodeVersionAdoptionEpoch(s.raftControl[versionAdoptionMetadataKey])
		if epochErr != nil {
			return epochErr
		}
		s.versionRetirement, err = validateVersionRetirementEpochs(state, epoch)
	}
	return err
}

func (s *mvccStore) StageVersionRetirement(ctx context.Context, record VersionRetirement) error {
	scope := s.memoryEntryScope(ctx)
	if scope == nil || scope.index == 0 || scope.controlOnly {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	if record.V4Request != nil {
		return scope.fail(ErrMigrationCleanupCutover)
	}
	if err := scope.staged.checkCleanupJobLocked(record.cleanupAuthorityOptions()); err != nil {
		return scope.fail(err)
	}
	state := scope.staged.versionRetirement
	state, record, err := prepareVersionRetirementEpoch(state, record)
	if err != nil {
		return scope.fail(err)
	}
	return s.stagePreparedVersionRetirement(ctx, state, record)
}

func (s *mvccStore) stagePreparedVersionRetirement(ctx context.Context, state versionRetirementState, record VersionRetirement) error {
	scope := s.memoryEntryScope(ctx)
	state, err := state.append(record)
	if err != nil {
		return scope.fail(err)
	}
	data, err := encodeVersionRetirements(state.records)
	if err != nil {
		return scope.fail(err)
	}
	stageCtx := context.WithValue(ctx, versionRetirementStageKey{}, true)
	if err := stageVersionAdoptionEpoch(stageCtx, s, state.adoptionEpoch); err != nil {
		return err
	}
	if err := s.StageRaftControlMetadata(stageCtx, []byte(versionRetirementMetadataKey), data); err != nil {
		return err
	}
	scope.staged.versionRetirement = state
	return nil
}

func (opts ExportVersionsOptions) excludesExportKey(key []byte) bool {
	return (opts.ExcludeLegacyAliases && ExtractLegacyListUserKeyFromDelta(key) != nil) ||
		(opts.AcceptKey != nil && !opts.AcceptKey(key))
}

// V3 has no route-scoped absence event to send in place of a retired head.
func (opts ExportVersionsOptions) checkLegacyExport() error {
	if opts.ExcludeLegacyAliases || !MigrationRangeTouchesLegacyAlias(opts.StartKey, opts.EndKey) {
		return nil
	}
	for _, entry := range opts.retirement.records {
		record := entry.record
		if (record.NoReclaim || entry.match == nil) && record.overlapsAliasExport(opts) {
			return errors.WithStack(ErrVersionRetirementUnavailable)
		}
	}
	return nil
}

func (record VersionRetirement) overlapsAliasExport(opts ExportVersionsOptions) bool {
	return MigrationRangeTouchesLegacyAlias(record.StartKey, record.EndKey) &&
		(len(opts.EndKey) == 0 || bytes.Compare(record.StartKey, opts.EndKey) < 0) &&
		(len(record.EndKey) == 0 || bytes.Compare(opts.StartKey, record.EndKey) < 0)
}
