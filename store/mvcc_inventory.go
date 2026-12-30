package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// OfflineMVCCInventory only exposes format and progress metadata. A nil
// History is unknown, for example when control records require decryption.
type OfflineMVCCInventory struct {
	EncryptedRowsOrRegistry bool                   `json:"encrypted_rows_or_registry"`
	Comparer                string                 `json:"comparer"`
	FormatDigest            string                 `json:"format_sha256"`
	AppliedIndex            uint64                 `json:"applied_index,string"`
	ConfigurationMembers    []uint64               `json:"-"`
	ConfigurationIndex      uint64                 `json:"configuration_index,string,omitempty"`
	EncryptionCheckpoint    bool                   `json:"encryption_checkpoint"`
	ProtectedEvidence       bool                   `json:"protected_evidence"`
	Replay                  string                 `json:"startup_replay"`
	Activation              *OfflineMVCCActivation `json:"activation,omitempty"`
	History                 *OfflineMVCCHistory    `json:"history,omitempty"`
}

type OfflineMVCCActivation struct {
	Group              uint64 `json:"group,string"`
	Index              uint64 `json:"index,string"`
	Term               uint64 `json:"term,string"`
	ConfigurationIndex uint64 `json:"configuration_index,string"`
	Lineage            string `json:"lineage"`
	EntryDigest        string `json:"entry_sha256"`
}

type OfflineMVCCHistory struct {
	Rebased             bool `json:"rebased"`
	Held                bool `json:"held"`
	HasCursor           bool `json:"has_cursor"`
	PendingCompaction   bool `json:"pending_compaction"`
	PendingReclamations int  `json:"pending_reclamations"`
	UnfinishedMigration bool `json:"unfinished_migration"`
	reclamations        []mvccReclamationState
}

// InspectOfflineMVCC requires exclusive ownership and a read-only handle
// opened with OfflineMVCCComparer. Never run startup or exchange a candidate.
// The commit index is from the native WAL in the same stopped copy.
func InspectOfflineMVCC(ctx context.Context, dir string, db *pebble.DB, commit uint64) (*OfflineMVCCInventory, error) {
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	if db == nil {
		return nil, errors.New("missing stopped FSM")
	}
	s := &pebbleStore{db: db, dir: dir, keys: pebbleMemComparableKeys}
	out, format, err := s.offlineMVCCFormat()
	if err != nil {
		return nil, err
	}
	record, err := s.readStartupReplayRecord()
	if err != nil {
		return nil, err
	}
	out.Replay = inventoryReplayStatus(record)
	out.EncryptedRowsOrRegistry, err = s.inventoryRowEvidence(ctx, out)
	if err != nil || out.EncryptedRowsOrRegistry || out.EncryptionCheckpoint {
		return out, err
	}
	out.ConfigurationIndex, err = s.offlineConfigurationIndex(ctx, out)
	if err != nil {
		return nil, err
	}
	if err := s.inspectInventoryActivation(out, format, record, commit); err != nil {
		return nil, err
	}
	out.History, err = s.inspectOfflineHistory(ctx, out.AppliedIndex)
	return out, err
}

// Inspect the newest physical version. A visibility read would treat a
// deleted or expiring projection like a store that never recorded an epoch.
func (s *pebbleStore) offlineConfigurationIndex(ctx context.Context, out *OfflineMVCCInventory) (index uint64, err error) {
	key := MigrationConfigurationIndexKey()
	it, err := s.db.NewIterWithContext(ctx, &pebble.IterOptions{
		LowerBound: s.keys.versionStart(key), UpperBound: s.keys.versionEnd(key),
	})
	if err != nil {
		return 0, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	if !it.First() {
		return 0, errors.WithStack(it.Error())
	}
	if _, exact := s.keys.exactVersion(it.Key(), key); !exact {
		return 0, errors.New("invalid durable configuration key")
	}
	raw, err := it.ValueAndErr()
	if err != nil {
		return 0, errors.WithStack(err)
	}
	state, err := decodeInventoryConfiguration(raw)
	if state.Index > out.AppliedIndex {
		return 0, errors.New("durable configuration is ahead of the FSM")
	}
	out.ConfigurationMembers = state.Members
	return state.Index, err
}

func decodeInventoryConfiguration(raw []byte) (MigrationNamespaceConfiguration, error) {
	value, err := decodeValueView(raw)
	if err != nil {
		return MigrationNamespaceConfiguration{}, errors.WithStack(err)
	}
	if value.Tombstone || value.ExpireAt != 0 || value.EncState != encStateCleartext {
		return MigrationNamespaceConfiguration{}, errors.New("unverifiable durable configuration")
	}
	return DecodeMigrationNamespaceConfiguration(value.Value)
}

func inventoryReplayStatus(record *mvccStartupReplayRecord) string {
	switch {
	case record == nil:
		return "absent"
	case record.Committed:
		return "committed"
	default:
		return "pending"
	}
}

func (s *pebbleStore) offlineMVCCFormat() (*OfflineMVCCInventory, MemComparableMigrationResult, error) {
	var format MemComparableMigrationResult
	body, err := readMigrationSmallFile(filepath.Join(s.dir, mvccV2FormatFile))
	if err != nil {
		return nil, format, err
	}
	if err := json.Unmarshal(body, &format); err != nil || format.Format != mvccV2ComparerName {
		return nil, format, errors.Join(errors.New("invalid MVCC format declaration"), err)
	}
	digest := sha256.Sum256(body)
	index, err := s.offlineAppliedIndex()
	if err != nil {
		return nil, format, err
	}
	_, encrypted, err := readEncryptionSnapshotCheckpoint(s.db, s.keys)
	if err != nil {
		return nil, format, err
	}
	return &OfflineMVCCInventory{Comparer: format.Format, FormatDigest: hex.EncodeToString(digest[:]), AppliedIndex: index,
		EncryptionCheckpoint: encrypted, ProtectedEvidence: format.ProtectedEvidence != ""}, format, nil
}

func (s *pebbleStore) offlineAppliedIndex() (uint64, error) {
	value, closer, err := s.db.Get(s.keys.meta(metaAppliedIndexBytes))
	if err != nil {
		return 0, errors.WithStack(err)
	}
	index, err := baselineUint64(value)
	if err = errors.Join(err, closer.Close()); err != nil || index == 0 {
		return 0, errors.Join(errors.New("invalid durable applied index"), err)
	}
	return index, nil
}

func (o *OfflineMVCCInventory) checkReplay(format MemComparableMigrationResult, record *mvccStartupReplayRecord, a MVCCActivation, commit uint64) error {
	if a.Index > o.AppliedIndex || (format.ReplayActivation != 0 && a.Index != format.ReplayActivation) {
		return errors.New("MVCC activation does not match the FSM")
	}
	if format.Cut.AppliedIndex > o.AppliedIndex || format.Cut.AppliedIndex > commit {
		return errors.New("MVCC format cut is ahead of the stopped generation")
	}
	if record == nil {
		if format.ReplayGeneration != "" {
			return errors.New("MVCC startup publication record missing")
		}
		return nil
	}
	if record.Committed {
		return o.checkPublication(format, *record, a, commit)
	}
	return nil
}

func (o *OfflineMVCCInventory) checkPublication(format MemComparableMigrationResult, record mvccStartupReplayRecord, a MVCCActivation, commit uint64) error {
	if record.Cut.Activation != a || record.Cut.Commit > commit || record.Cut.Commit > o.AppliedIndex || !matchesRecordedMVCCStartupFormat(format, record, commit) {
		return errors.New("MVCC startup generation mismatch")
	}
	return nil
}

func (s *pebbleStore) inspectOfflineHistory(ctx context.Context, applied uint64) (*OfflineMVCCHistory, error) {
	rebased, err := s.readMVCCRebasedLogicalRules()
	if err != nil {
		return nil, err
	}
	hold, held, err := s.readMVCCHistoryHold()
	if err != nil {
		return nil, err
	}
	if held {
		if err := s.verifySnapshotMVCCHistoryHold(s.db, applied); err != nil {
			return nil, err
		}
	}
	states, err := s.readMVCCReclamations(s.db, applied)
	if err != nil {
		return nil, err
	}
	if err := s.verifyReclaimedRows(ctx, s.db, states); err != nil {
		return nil, err
	}
	if err := s.readMVCCReclamationReceipts(); err != nil {
		return nil, err
	}
	pending, err := s.findPendingMinRetainedTS()
	if err != nil {
		return nil, err
	}
	h := &OfflineMVCCHistory{Rebased: rebased, Held: held, HasCursor: len(hold.Cursor) > 0, PendingCompaction: pending != 0, reclamations: states}
	h.PendingReclamations = s.countPendingInventoryReclamations(states)
	h.UnfinishedMigration, err = s.offlineMigrationPending(ctx)
	if err != nil {
		return nil, err
	}
	return h, nil
}

func (s *pebbleStore) countPendingInventoryReclamations(states []mvccReclamationState) int {
	pending := 0
	for _, state := range states {
		if !s.reclamationOpen(state) {
			pending++
		}
	}
	return pending
}

func (s *pebbleStore) offlineMigrationPending(ctx context.Context) (bool, error) {
	if err := s.verifyV4IsolatedCapacity(ctx); err != nil {
		return false, err
	}
	if _, err := s.readMigrationOwnershipPartitions(); err != nil {
		return false, err
	}
	acks, err := s.readMigrationImportAcks()
	if err != nil {
		return false, err
	}
	if len(acks) != 0 {
		return true, nil
	}
	err = s.checkLegacyMVCCHistoryDrainedAfterOpen()
	if err == nil {
		err = s.checkDrainedControls(ctx, s.db)
	}
	if errors.Is(err, ErrMVCCHistoryNotDrained) {
		return true, nil
	}
	return false, err
}

// InspectMVCCSnapshot classifies the inner store stream, independently of
// the Raft token's CRC. For v2, verify ordering, checksum and applied index
// without installing the image or retaining the row contents.
func InspectMVCCSnapshot(ctx context.Context, input io.Reader, index uint64) (string, error) {
	return InspectMVCCSnapshotRange(ctx, input, index, index)
}

// InspectMVCCSnapshotRange accepts the embedded applied index within the
// caller's bounds. Native restore pins the frozen FSM to the Raft cut.
func InspectMVCCSnapshotRange(ctx context.Context, input io.Reader, minimum, index uint64) (string, error) {
	format, _, err := InspectMVCCSnapshotEvidence(ctx, input, minimum, index, false)
	return format, err
}

type OfflineMVCCSnapshotEvidence struct {
	Activation           *OfflineMVCCActivation
	ConfigurationMembers []uint64
	ConfigurationIndex   uint64
	reclamations         []mvccReclamationState
}

// VerifyRetainedReclamations checks that the snapshot carries boundaries
// already committed at its cut in the stopped FSM.
func (e *OfflineMVCCSnapshotEvidence) VerifyRetainedReclamations(history *OfflineMVCCHistory, cut uint64) error {
	if history == nil {
		return nil
	}
	if err := verifyRetainedMVCCReclamations(history.reclamations, e.reclamations, cut); err != nil {
		return err
	}
	return verifyRetainedMVCCReclamations(e.reclamations, history.reclamations, cut)
}

// InspectMVCCSnapshotEvidence also returns control evidence of a verified v2 image.
func InspectMVCCSnapshotEvidence(ctx context.Context, input io.Reader, minimum, index uint64, external bool) (string, *OfflineMVCCSnapshotEvidence, error) {
	magic, watermark, err := readPebbleNativeHeader(input)
	if err != nil {
		return "", nil, err
	}
	switch magic {
	case pebbleSnapshotMagic, pebbleSSTIngestSnapshotMagic:
		return string(magic[:]), nil, nil
	case pebbleSnapshotV2Magic:
		a, err := verifyInventorySnapshot(ctx, input, watermark, minimum, index, external)
		if err != nil {
			return "", nil, err
		}
		return string(magic[:]), a, nil
	default:
		return "unknown", nil, nil
	}
}

// ErrInventorySnapshotEncryption indicates that the inner snapshot requires
// independent encryption checks even if the outer header is absent.
var ErrInventorySnapshotEncryption = errors.New("snapshot contains encryption evidence")

// ErrInventorySnapshotProtection indicates policy or preparation records in a snapshot.
var ErrInventorySnapshotProtection = errors.New("snapshot contains protection evidence")

type inventorySnapshotRows struct {
	appliedKey, activationKey, holdKey, reclamationKey []byte
	isolatedBudgetKey                                  []byte
	applied                                            uint64
	configurationKey                                   []byte
	configuration                                      MigrationNamespaceConfiguration
	configurationSeen                                  bool
	activation                                         MVCCActivation
	hold                                               *MVCCHistoryHold
	reclamations                                       []mvccReclamationState
	reclaimedAnchors                                   map[string]uint64
	minRetained, pendingRetained                       uint64
	encrypted, protection                              bool
}

func verifyInventorySnapshot(ctx context.Context, input io.Reader, watermark, minimum, index uint64, external bool) (*OfflineMVCCSnapshotEvidence, error) {
	activation, err := raftControlKey(mvccActivationKey)
	if err != nil {
		return nil, err
	}
	hold, err := raftControlKey(mvccHistoryHoldKey)
	if err != nil {
		return nil, err
	}
	reclamation, err := raftControlKey(mvccHistoryReclamationKey)
	if err != nil {
		return nil, err
	}
	rows := inventorySnapshotRows{
		reclamationKey:    pebbleMemComparableKeys.meta(reclamation),
		holdKey:           pebbleMemComparableKeys.meta(hold),
		appliedKey:        pebbleMemComparableKeys.meta(metaAppliedIndexBytes),
		activationKey:     pebbleMemComparableKeys.meta(activation),
		isolatedBudgetKey: pebbleMemComparableKeys.meta([]byte(RaftControlMetadataPrefix + v4IsolatedBudgetKey)),
	}
	if !external {
		rows.configurationKey = MigrationConfigurationIndexKey()
	}
	if err := verifyBaselineBody(ctx, input, watermark, rows.visit); err != nil {
		return nil, err
	}
	if !external && !validInventoryApplied(rows.applied, minimum, index) {
		return nil, errors.New("snapshot payload does not match Raft index")
	}
	metadataIndex := index
	if external {
		metadataIndex = rows.applied
	}
	if err := rows.verifyAppliedMetadata(metadataIndex); err != nil {
		return nil, err
	}
	return &OfflineMVCCSnapshotEvidence{
		Activation:           offlineInventoryActivation(rows.activation),
		ConfigurationMembers: rows.configuration.Members,
		ConfigurationIndex:   rows.configuration.Index,
		reclamations:         rows.reclamations,
	}, rows.unsupportedEvidence()
}

func (r *inventorySnapshotRows) unsupportedEvidence() error {
	var err error
	if r.encrypted {
		err = ErrInventorySnapshotEncryption
	}
	if r.protection {
		err = errors.Join(err, ErrInventorySnapshotProtection)
	}
	return err
}

func (r *inventorySnapshotRows) verifyAppliedMetadata(index uint64) error {
	if r.configuration.Index > index {
		return errors.New("snapshot configuration is ahead of the Raft cut")
	}
	if r.activation.Index > index {
		return errors.New("snapshot activation is ahead of its applied index")
	}
	if r.hold != nil && (r.hold.PrepareIndex > index || (r.hold.Floor != 0 && (r.minRetained != r.hold.Floor || r.pendingRetained != 0))) {
		return errors.WithStack(ErrStaleMVCCHistoryHold)
	}
	return validateRecoveredMVCCReclamations(r.reclamations, index)
}

func (r *inventorySnapshotRows) visit(raw, value []byte) error {
	if _, err := validateMemComparableSnapshotKey(nil, raw); err != nil {
		return err
	}
	encrypted, err := inventoryRowEncryption(raw, value)
	if err != nil {
		return err
	}
	r.encrypted = r.encrypted || encrypted
	r.protection = r.protection || inventoryProtectedKey(raw)
	if !encrypted {
		switch {
		case bytes.Equal(raw, r.activationKey):
			r.activation, err = inventorySnapshotActivation(raw, value)
			return err
		case bytes.Equal(raw, r.holdKey):
			r.hold, err = inventorySnapshotHistoryHold(raw, value)
			return err
		case bytes.Equal(raw, r.reclamationKey):
			return r.readReclamations(raw, value)
		}
	}
	if bytes.Equal(raw, r.appliedKey) {
		r.applied, err = baselineUint64(value)
		return err
	}
	return r.visitSnapshotProjection(raw, value, encrypted)
}

func (r *inventorySnapshotRows) visitSnapshotProjection(raw, value []byte, encrypted bool) error {
	if !pebbleMemComparableKeys.isMeta(raw) && r.reclaimedAnchors != nil {
		prefix, suffix := raw[:len(raw)-timestampSize], raw[len(raw)-timestampSize:]
		if anchor := r.reclaimedAnchors[string(prefix)]; anchor != 0 && ^binary.BigEndian.Uint64(suffix) <= anchor {
			return errors.WithStack(ErrMVCCHistoryRangeFence)
		}
	}
	if r.configurationKey != nil && !r.configurationSeen {
		if _, match := pebbleMemComparableKeys.exactVersion(raw, r.configurationKey); match {
			r.configurationSeen = true
			if !encrypted {
				cfg, err := decodeInventoryConfiguration(value)
				r.configuration = cfg
				return err
			}
		}
	}
	return r.visitSnapshotMetadata(raw, value, encrypted)
}

func (r *inventorySnapshotRows) readReclamations(key, value []byte) error {
	var decoder pebbleStore
	body, err := decoder.decodeRaftControlValue(key, value)
	if err != nil {
		return err
	}
	if err := decodeOnlineTransfer(body, &r.reclamations); err != nil {
		return err
	}
	// Native rows sort the metadata namespace before the user versions.
	// Retain only the encoded key prefix and the largest reclaimed anchor.
	r.reclaimedAnchors = make(map[string]uint64, len(r.reclamations))
	for _, state := range r.reclamations {
		raw := pebbleMemComparableKeys.point(state.Key, state.AnchorTS)
		prefix := string(raw[:len(raw)-timestampSize])
		r.reclaimedAnchors[prefix] = max(r.reclaimedAnchors[prefix], state.AnchorTS)
	}
	return nil
}

func (r *inventorySnapshotRows) visitSnapshotMetadata(key, value []byte, encrypted bool) error {
	if !pebbleMemComparableKeys.isMeta(key) {
		return nil
	}
	var err error
	switch raw := pebbleMemComparableKeys.rawMetadata(key); {
	case !encrypted && bytes.Equal(key, r.isolatedBudgetKey):
		return inventorySnapshotIsolatedBudget(key, value)
	case bytes.Equal(raw, metaMinRetainedTSBytes):
		r.minRetained, err = baselineUint64(value)
	case bytes.Equal(raw, metaPendingMinRetainedTSBytes):
		r.pendingRetained, err = baselineUint64(value)
	case bytes.Equal(raw, mvccRebasedLogicalRulesKey):
		if !validMVCCRebasedLogicalRulesValue(value) {
			return errors.New("invalid rebased MVCC logical-rules marker")
		}
	case bytes.Equal(raw, migrationOwnershipPartitionMetaKey):
		_, err = decodeMigrationOwnershipPartitions(value)
	}
	return err
}

func inventorySnapshotHistoryHold(key, value []byte) (*MVCCHistoryHold, error) {
	var decoder pebbleStore
	body, err := decoder.decodeRaftControlValue(key, value)
	if err != nil {
		return nil, err
	}
	var state mvccHistoryState
	if err := decodeOnlineTransfer(body, &state); err != nil {
		return nil, errors.Join(ErrStaleMVCCHistoryHold, err)
	}
	if !state.Hold.valid() {
		return nil, errors.WithStack(ErrStaleMVCCHistoryHold)
	}
	return &state.Hold, nil
}

func inventorySnapshotIsolatedBudget(key, value []byte) error {
	var decoder pebbleStore
	body, err := decoder.decodeRaftControlValue(key, value)
	if err != nil {
		return err
	}
	budget := newV4ControlBudget()
	budget.isolated = true
	return budget.loadIsolatedLedger(body)
}

func inventorySnapshotActivation(key, value []byte) (MVCCActivation, error) {
	// This decoder receives cleartext only. The inventory handles encrypted
	// rows separately without opening a key provider.
	var decoder pebbleStore
	body, err := decoder.decodeRaftControlValue(key, value)
	if err != nil {
		return MVCCActivation{}, err
	}
	return decodeMVCCActivation(body)
}

func (s *pebbleStore) inspectInventoryActivation(out *OfflineMVCCInventory, format MemComparableMigrationResult, record *mvccStartupReplayRecord, commit uint64) error {
	a, found, err := s.readMVCCActivation(s.db)
	if err != nil {
		return err
	}
	// Route activation is separate from logical format activation.
	if _, err := s.routeControlReader(s.db)(routeActivationKey); !errors.Is(err, ErrKeyNotFound) {
		if err != nil {
			return err
		}
		if _, err := s.verifyRecoveredRoute(s.db, out.AppliedIndex); err != nil {
			return err
		}
	}
	if !found && format.requiresActivation() {
		return errors.New("migrated FSM has no durable activation")
	}
	if err := out.checkReplay(format, record, a, commit); err != nil {
		return err
	}
	if found {
		out.Activation = offlineInventoryActivation(a)
	}
	return nil
}

func inventoryRowEncryption(key, value []byte) (bool, error) {
	if pebbleMemComparableKeys.isMeta(key) {
		raw := pebbleMemComparableKeys.rawMetadata(key)
		if bytes.Equal(raw, metaPendingMinRetainedTSBytes) && len(value) < timestampSize {
			return false, errors.New("truncated pending MVCC retention marker")
		}
		if bytes.Equal(raw, metaMinRetainedTSBytes) && len(value) != timestampSize {
			return false, errors.New("invalid MVCC retention marker length")
		}
		if !IsRaftControlMetadataKey(raw) {
			return bytes.Equal(raw, encryptionCheckpointKey) || encryption.IsRegistryKey(raw), nil
		}
	}
	_, _, state, err := decodeValueHeader(value)
	return state != encStateCleartext, err
}

// Preparation precedes marker publication. Applied policy and baseline
// keys carry a 16-byte cluster identity followed by an 8-byte group.
func inventoryProtectedKey(key []byte) bool {
	if !pebbleMemComparableKeys.isMeta(key) {
		return false
	}
	raw := pebbleMemComparableKeys.rawMetadata(key)
	suffix, ok := bytes.CutPrefix(raw, []byte(RaftControlMetadataPrefix))
	if !ok {
		return false
	}
	if bytes.Equal(suffix, []byte(routeActivationKey)) || bytes.HasPrefix(suffix, []byte("J/activation-prepared/")) {
		return true
	}
	for _, prefix := range []string{"P/", "B/activation/"} {
		if len(suffix) == len(prefix)+24 && bytes.HasPrefix(suffix, []byte(prefix)) {
			return true
		}
	}
	return false
}

// Check every retained key, even after finding an encryption registry.
// Protection records may sort after the registry in the same database.
func (s *pebbleStore) inventoryRowEvidence(ctx context.Context, out *OfflineMVCCInventory) (found bool, err error) {
	it, err := s.db.NewIterWithContext(ctx, &pebble.IterOptions{KeyTypes: pebble.IterKeyTypePointsAndRanges})
	if err != nil {
		return false, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	checkpoint := s.keys.meta(encryptionCheckpointKey)
	for ok := it.First(); ok; ok = it.Next() {
		if err := ctx.Err(); err != nil {
			return false, errors.WithStack(err)
		}
		if err := validateInventoryPoint(it); err != nil {
			return false, err
		}
		value, err := it.ValueAndErr()
		if err != nil {
			return false, errors.WithStack(err)
		}
		out.ProtectedEvidence = out.ProtectedEvidence || inventoryProtectedKey(it.Key())
		if bytes.Equal(it.Key(), checkpoint) {
			continue
		}
		encrypted, err := inventoryRowEncryption(it.Key(), value)
		if err != nil {
			return false, err
		}
		found = found || encrypted
	}
	return found, errors.WithStack(it.Error())
}

func validInventoryApplied(applied, minimum, index uint64) bool {
	return index != 0 && applied >= minimum && applied <= index
}

func validateInventoryPoint(it *pebble.Iterator) error {
	if _, hasRange := it.HasPointAndRange(); hasRange {
		return errors.New("unexpected MVCC range key")
	}
	_, err := validateMemComparableSnapshotKey(nil, it.Key())
	return err
}

func offlineInventoryActivation(a MVCCActivation) *OfflineMVCCActivation {
	if a.Index == 0 {
		return nil
	}
	return &OfflineMVCCActivation{Group: a.Group, Index: a.Index, Term: a.Term, ConfigurationIndex: a.ConfigurationIndex,
		Lineage: hex.EncodeToString(a.Lineage[:]), EntryDigest: hex.EncodeToString(a.EntryDigest[:])}
}
