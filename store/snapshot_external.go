package store

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"github.com/emirpasic/gods/maps/treemap"
)

// ExternalSnapshotRestorer rebases a snapshot without importing migration
// evidence from a different Raft lineage. Restore remains the same-lineage API.
type ExternalSnapshotRestorer interface {
	RestoreExternal(context.Context, io.Reader) error
}

var ErrExternalSnapshotMigrationState = errors.New("external snapshot contains migration state")

func (s *mvccStore) RestoreExternal(ctx context.Context, r io.Reader) error {
	return s.restoreSnapshot(&externalSnapshotReader{ctx: ctx, r: r}, func(tree *treemap.Map, meta *mvccSnapshotMigrationMetadata) error {
		return validateExternalMVCCTree(ctx, tree, meta)
	})
}

func (s *mvccStore) RestoreExternalCheckedWithCandidateValidation(ctx context.Context, r io.Reader,
	_ encryption.SnapshotCheckpoint, validate func(MVCCStore) error,
) error {
	if validate == nil {
		return errors.New("external snapshot candidate validator is required")
	}
	return s.restoreSnapshot(&externalSnapshotReader{ctx: ctx, r: r}, func(tree *treemap.Map, meta *mvccSnapshotMigrationMetadata) error {
		if err := validateExternalMVCCTree(ctx, tree, meta); err != nil {
			return err
		}
		candidate := &mvccStore{tree: tree, raftControl: meta.raftControl, controlAppliedIndex: meta.controlAppliedIndex,
			migrationAcks: meta.acks, migrationHLCFloors: meta.floors, migrationPromotions: meta.promotions,
			migrationReadiness: targetReadinessStateMap(meta.readiness), migrationRetired: meta.retired,
			migrationOwnership: meta.ownership, migrationPartitions: meta.partitions}
		return validate(candidate)
	})
}

func (s *pebbleStore) RestoreExternal(ctx context.Context, r io.Reader) error {
	return s.restoreExternal(ctx, r, nil)
}

// ValidateExternalSnapshotMetadata is for a disposable TSO compatibility
// validator. It checks the snapshot framing and control state but does not
// authorize publication of KV data without the source decryption keys.
func (*pebbleStore) ValidateExternalSnapshotMetadata(ctx context.Context, r io.Reader) (retErr error) {
	// This method may be called on a live store. Always run the format and
	// control-state validation in a throwaway store, never on the receiver.
	temp, err := os.MkdirTemp("", "elastickv-external-metadata-*")
	if err != nil {
		return errors.WithStack(err)
	}
	defer os.RemoveAll(temp)
	probeStore, err := NewPebbleStore(filepath.Join(temp, "fsm"))
	if err != nil {
		return err
	}
	probe, ok := probeStore.(*pebbleStore)
	if !ok {
		return errors.Join(errors.New("unexpected external snapshot validator store"), probeStore.Close())
	}
	defer func() { retErr = errors.Join(retErr, probe.Close()) }()
	return probe.restoreExternal(ctx, r, &snapshotRestoreCommit{external: true, validationOnly: true, metadataOnly: true})
}

func (s *pebbleStore) RestoreExternalChecked(ctx context.Context, r io.Reader,
	checkpoint encryption.SnapshotCheckpoint,
) error {
	return s.restoreExternal(ctx, r, &snapshotRestoreCommit{checkpoint: &checkpoint, validationOnly: true, external: true})
}

// RestoreExternalCheckedWithCandidateValidation verifies FSM control state on
// the isolated candidate before the destination directory is exchanged.
func (s *pebbleStore) RestoreExternalCheckedWithCandidateValidation(ctx context.Context, r io.Reader,
	checkpoint encryption.SnapshotCheckpoint, validate func(MVCCStore) error,
) error {
	if validate == nil {
		return errors.New("external snapshot candidate validator is required")
	}
	return s.restoreExternal(ctx, r, &snapshotRestoreCommit{
		checkpoint: &checkpoint, validationOnly: true, external: true, validateCandidate: validate,
	})
}

// RestorePinnedExternalCheckedWithCandidateValidation permits a valid catalog
// record to share the envelope byte shape only when the external payload was
// pinned to an operator-supplied digest before publication.
func (s *pebbleStore) RestorePinnedExternalCheckedWithCandidateValidation(ctx context.Context, r io.Reader,
	checkpoint encryption.SnapshotCheckpoint, validate func(MVCCStore) error,
) error {
	if validate == nil {
		return errors.New("external snapshot candidate validator is required")
	}
	return s.restoreExternal(ctx, r, &snapshotRestoreCommit{
		checkpoint: &checkpoint, validationOnly: true, external: true,
		validateCandidate: validate, pinnedPayloadDigest: true,
	})
}

func (s *pebbleStore) restoreExternal(ctx context.Context, r io.Reader, commit *snapshotRestoreCommit) error {
	br := bufio.NewReader(&externalSnapshotReader{ctx: ctx, r: r})
	if commit == nil {
		commit = &snapshotRestoreCommit{external: true}
	} else {
		commit.external = true
	}
	return s.restoreSnapshotWithCommit(br, func(dir string) error {
		return s.validateExternalPebbleDB(ctx, dir, true, !commit.metadataOnly, commit.pinnedPayloadDigest)
	}, commit)
}

type externalSnapshotReader struct {
	ctx context.Context
	r   io.Reader
}

func (r *externalSnapshotReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, errors.WithStack(err)
	}
	n, err := r.r.Read(p)
	return n, errors.WithStack(err)
}

func validateRestoreTempDB(dir string, validate func(string) error) error {
	if validate == nil {
		return nil
	}
	if err := validate(dir); err != nil {
		_ = atomicdir.RemoveAll(dir)
		return err
	}
	return nil
}

func validateExternalMVCCTree(ctx context.Context, tree *treemap.Map, meta *mvccSnapshotMigrationMetadata) error {
	if err := stripExternalMVCCActivation(meta); err != nil {
		return err
	}
	if len(meta.acks)+len(meta.floors)+len(meta.promotions)+len(meta.readiness)+len(meta.retired)+len(meta.ownership) != 0 || partitionHasEvidence(meta.partitions) {
		return errors.WithStack(ErrExternalSnapshotMigrationState)
	}
	iter := tree.Iterator()
	for iter.Next() {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		key, _ := iter.Key().([]byte)
		if err := validateExternalTypedMigrationKey(key); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	tree.Remove(MigrationConfigurationIndexKey())
	return nil
}

func stripExternalMVCCActivation(meta *mvccSnapshotMigrationMetadata) error {
	if len(meta.raftControl) > 1 || (len(meta.raftControl) == 1 && meta.raftControl[string(mvccActivationKey)] == nil) ||
		(len(meta.raftControl) == 0 && meta.controlAppliedIndex != 0) {
		return errors.WithStack(ErrExternalSnapshotControlState)
	}
	delete(meta.raftControl, string(mvccActivationKey))
	meta.controlAppliedIndex = 0
	return nil
}

func (s *pebbleStore) validateExternalPebbleDB(ctx context.Context, dir string, allowActivation, authenticate, pinnedPayloadDigest bool) (retErr error) {
	opts, cache := defaultPebbleOptionsWithCache(false)
	opts.Comparer = mvccV2Comparer
	db, err := pebble.Open(dir, opts)
	if err != nil {
		cache.Unref()
		return errors.WithStack(err)
	}
	defer cache.Unref()
	defer func() {
		retErr = errors.Join(retErr, errors.WithStack(db.Close()), errors.WithStack(ctx.Err()))
	}()
	if err := s.validateExternalPebbleRows(ctx, db, allowActivation, authenticate, pinnedPayloadDigest); err != nil {
		return err
	}
	if allowActivation {
		key, err := raftControlKey(mvccActivationKey)
		if err != nil {
			return err
		}
		if err := db.Delete(pebbleMemComparableKeys.meta(key), pebble.Sync); err != nil {
			return errors.WithStack(err)
		}
	}
	return sanitizeExternalConfigurationEpoch(ctx, db)
}

func (s *pebbleStore) validateExternalPebbleRows(ctx context.Context, db *pebble.DB, allowActivation, authenticate, pinnedPayloadDigest bool) error {
	iter, err := db.NewIter(nil)
	if err != nil {
		return errors.WithStack(err)
	}
	defer iter.Close()
	activationKey, err := raftControlKey(mvccActivationKey)
	if err != nil {
		return err
	}
	for valid := iter.First(); valid; valid = iter.Next() {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		if err := s.validateExternalPebbleSnapshotRow(iter.Key(), iter.Value(), activationKey, allowActivation, authenticate, pinnedPayloadDigest); err != nil {
			return err
		}
	}
	return errors.Join(errors.WithStack(iter.Error()), errors.WithStack(ctx.Err()))
}

func (s *pebbleStore) validateExternalPebbleSnapshotRow(key, value, activationKey []byte, allowActivation, authenticate, pinnedPayloadDigest bool) error {
	key = pebbleMemComparableKeys.rawMetadata(key)
	if bytes.Equal(key, mvccRebasedLogicalRulesKey) {
		if !validMVCCRebasedLogicalRulesValue(value) {
			return errors.New("invalid rebased MVCC logical-rules marker")
		}
		return nil
	}
	if allowActivation && bytes.Equal(key, activationKey) {
		return nil
	}
	return s.validateExternalPebbleRow(key, value, authenticate, pinnedPayloadDigest)
}

func (s *pebbleStore) validateExternalPebbleRow(key, value []byte, authenticate, pinnedPayloadDigest bool) error {
	if IsRaftControlMetadataKey(key) {
		return errors.WithStack(ErrExternalSnapshotControlState)
	}
	if isMigrationMetadataKey(key) {
		return validateExternalMigrationRow(key, value)
	}
	if isPebbleMetaKey(key) {
		return nil
	}
	userKey, _ := pebbleMemComparableKeys.decode(key)
	if userKey == nil {
		return errors.New("invalid external snapshot MVCC key")
	}
	// Decoded MVCC keys are logical keys, not the raw metadata namespace.
	// In particular, _migack/_mighlc/_migpromote remain ordinary user keys.
	if err := validateExternalTypedMigrationKey(userKey); err != nil {
		return err
	}
	if !authenticate {
		return nil
	}
	return s.authenticateExternalSnapshotValue(key, value, pinnedPayloadDigest)
}

func (s *pebbleStore) authenticateExternalSnapshotValue(key, value []byte, pinnedPayloadDigest bool) error {
	row, err := decodeValue(value)
	if err != nil {
		return err
	}
	// Catalog codecs can be indistinguishable from an envelope even after full
	// decoding. Only a payload pinned to an operator-supplied digest may use
	// the catalog exception; all other ambiguous values fail closed.
	if row.EncState == encStateCleartext {
		pinnedCatalog := pinnedPayloadDigest && isKnownPlaintextCatalogRecord(key, row.Value)
		if _, err := encryption.DecodeEnvelope(row.Value); err == nil && !pinnedCatalog {
			return errors.Wrap(ErrEncryptedReadIntegrity, "external snapshot contains cleartext-labelled envelope")
		}
		if !pinnedCatalog && s.externalSnapshotRequiresStorageEncryption() && (!row.Tombstone || len(row.Value) != 0) {
			return errors.New("cleartext row in a storage-encrypted external restore")
		}
	}
	_, _, err = s.decryptAuthenticatedForKey(key, row, row.Value)
	return err
}

func (s *pebbleStore) externalSnapshotRequiresStorageEncryption() bool {
	if s.storageEnvelopeActive != nil {
		return s.storageEnvelopeActive()
	}
	if s.cipher == nil || s.activeStorageKeyID == nil {
		return false
	}
	_, active := s.activeStorageKeyID()
	return active
}

func isKnownPlaintextCatalogRecord(rawKey, value []byte) bool {
	key, _ := pebbleMemComparableKeys.decode(rawKey)
	return isKnownCatalogDelta(key, value) || isKnownCatalogRoute(key, value)
}

func isKnownCatalogDelta(key, value []byte) bool {
	const (
		versionSize = 8
		prefix      = "!dist|delta|"
		headerSize  = 1 + 3*versionSize
	)
	if len(key) != len(prefix)+versionSize || !bytes.HasPrefix(key, []byte(prefix)) ||
		len(value) < headerSize || value[0] != 1 {
		return false
	}
	version := binary.BigEndian.Uint64(key[len(prefix):])
	previous := binary.BigEndian.Uint64(value[1 : 1+versionSize])
	return version != 0 && previous == version-1 &&
		binary.BigEndian.Uint64(value[1+versionSize:1+2*versionSize]) == version &&
		validCatalogDeltaValue(value)
}

func isKnownCatalogRoute(key, value []byte) bool {
	const (
		versionSize = 8
		prefix      = "!dist|route|"
		headerSize  = 1 + 4*versionSize + 2
		maxVersion  = 3
	)
	if len(key) != len(prefix)+versionSize || !bytes.HasPrefix(key, []byte(prefix)) ||
		len(value) < headerSize || value[0] < 1 || value[0] > maxVersion {
		return false
	}
	id := binary.BigEndian.Uint64(key[len(prefix):])
	return id != 0 && binary.BigEndian.Uint64(value[1:1+versionSize]) == id &&
		validCatalogRouteValue(value, id)
}

func validateExternalMigrationRow(key, value []byte) error {
	switch {
	case IsMigrationOwnershipPartitionMetadataKey(key):
		return validateExternalPartitionRow(value)
	case bytes.Equal(key, migrationOwnershipMetaKeyBytes):
		states, err := decodeMigrationOwnership(value)
		if err != nil {
			return err
		}
		return externalMigrationCollection(len(states), true)
	case bytes.Equal(key, migrationRetiredMetaKeyBytes):
		states, ok := decodeMigrationRetiredJobs(value)
		return externalMigrationCollection(len(states), ok)
	case bytes.Equal(key, migrationAckMetaKeyBytes):
		states, ok := decodeMigrationImportAcks(value)
		return externalMigrationCollection(len(states), ok)
	case bytes.Equal(key, migrationHLCFloorMetaKeyBytes):
		states, ok := decodeMigrationHLCFloors(value)
		return externalMigrationCollection(len(states), ok)
	case bytes.Equal(key, migrationPromoteMetaKeyBytes):
		states, ok := decodeMigrationPromotionStates(value)
		return externalMigrationCollection(len(states), ok)
	case isTargetReadinessRecordKey(key):
		_, ok := decodeTargetStagedReadinessState(value)
		return externalMigrationCollection(1, ok)
	default:
		return validateExternalTypedMigrationKey(key)
	}
}

func validateExternalPartitionRow(value []byte) error {
	state, err := decodeMigrationOwnershipPartitions(value)
	if err != nil {
		return err
	}
	return externalMigrationCollection(len(state.Partitions)+len(state.Receipts), true)
}

func externalMigrationCollection(size int, valid bool) error {
	if !valid {
		return errors.New("corrupt external snapshot migration metadata")
	}
	if size != 0 {
		return errors.WithStack(ErrExternalSnapshotMigrationState)
	}
	return nil
}

func validateExternalTypedMigrationKey(key []byte) error {
	if IsRaftControlMetadataKey(key) {
		return errors.WithStack(ErrExternalSnapshotControlState)
	}
	// Keep these logical-key guards aligned with distribution's migration-only
	// control namespaces. Raw store metadata is decoded separately above.
	for _, prefix := range []string{"!dist|migstage|", migrationStagedKeyPrefix, "!migwrite|", "!migfence|", "!dist|meta|ownership_partition/"} {
		if bytes.HasPrefix(key, []byte(prefix)) {
			return errors.WithStack(ErrExternalSnapshotMigrationState)
		}
	}
	return nil
}

var _ ExternalSnapshotRestorer = (*mvccStore)(nil)
var _ ExternalSnapshotRestorer = (*pebbleStore)(nil)
