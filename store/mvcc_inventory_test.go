package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestMVCCInventoryFSM(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	_, err := InspectOfflineMVCC(ctx, st.dir, st.db, 10)
	require.Error(t, err, "no durable applied index")
	require.NoError(t, st.SetDurableAppliedIndex(4))
	plain, err := InspectOfflineMVCC(ctx, st.dir, st.db, 4)
	require.NoError(t, err)
	require.Equal(t, uint64(4), plain.AppliedIndex)
	require.False(t, plain.EncryptionCheckpoint)
	require.Nil(t, plain.Activation)
	require.NotEmpty(t, plain.FormatDigest)
	require.NotNil(t, plain.History)
	require.False(t, plain.History.Held)
	prepareTestHistoryHold(t, st)
	info, err := InspectOfflineMVCC(ctx, st.dir, st.db, 12)
	require.NoError(t, err)
	require.Equal(t, uint64(12), info.AppliedIndex)
	require.NotNil(t, info.Activation)
	require.Equal(t, uint64(2), info.Activation.Group)
	require.Equal(t, uint64(11), info.Activation.Index)
	require.Equal(t, uint64(3), info.Activation.Term)
	require.Equal(t, uint64(1), info.Activation.ConfigurationIndex)
	require.Equal(t, "01000000000000000000000000000000", info.Activation.Lineage)
	require.Equal(t, "0200000000000000000000000000000000000000000000000000000000000000", info.Activation.EntryDigest)
	require.True(t, info.History.Held)
	require.False(t, info.History.HasCursor)
	require.Equal(t, plain.FormatDigest, info.FormatDigest)
}

func TestMVCCInventoryRejectsTruncatedPendingRetention(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, st.SetDurableAppliedIndex(4))
	key := st.keys.meta(metaPendingMinRetainedTSBytes)
	require.NoError(t, st.db.Set(key, []byte{1}, pebble.Sync))
	_, err := InspectOfflineMVCC(t.Context(), st.dir, st.db, 4)
	require.ErrorContains(t, err, "truncated pending MVCC retention marker")
	require.NoError(t, st.db.Set(key, binary.LittleEndian.AppendUint64(nil, 1), pebble.Sync))
	report, err := InspectOfflineMVCC(t.Context(), st.dir, st.db, 4)
	require.NoError(t, err)
	require.True(t, report.History.PendingCompaction)

	batch := st.db.NewBatch()
	require.NoError(t, st.keys.stageCompactionCursor(batch, 1, st.keys.point([]byte("cursor"), 1), nil))
	require.NoError(t, batch.Commit(pebble.Sync))
	require.NoError(t, batch.Close())
	report, err = InspectOfflineMVCC(t.Context(), st.dir, st.db, 4)
	require.NoError(t, err)
	require.Equal(t, uint64(4), report.AppliedIndex)
	require.True(t, report.History.PendingCompaction)
}

func TestMVCCInventoryRequiresExactMinimumRetentionLength(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, st.SetDurableAppliedIndex(4))
	key := st.keys.meta(metaMinRetainedTSBytes)
	for _, size := range []int{timestampSize - 1, timestampSize + 1} {
		require.NoError(t, st.db.Set(key, make([]byte, size), pebble.Sync))
		_, err := InspectOfflineMVCC(t.Context(), st.dir, st.db, 4)
		require.ErrorContains(t, err, "invalid MVCC retention marker length")
	}
	require.NoError(t, st.db.Set(key, make([]byte, timestampSize), pebble.Sync))
	_, err := InspectOfflineMVCC(t.Context(), st.dir, st.db, 4)
	require.NoError(t, err)
}

func TestMVCCInventoryHistoryCursor(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	for _, key := range []string{"private-key-a", "private-key-b"} {
		require.NoError(t, st.PutAt(ctx, []byte(key), []byte("older"), 1, 0))
		require.NoError(t, st.PutAt(ctx, []byte(key), []byte("anchor"), 2, 0))
	}
	hold := prepareTestHistoryHold(t, st)
	hold.Floor = 2
	_, err := st.ApplyMVCCHistoryHold(ctx, 13, hold, MVCCHistoryConfirm)
	require.NoError(t, err)
	opts := CleanupVersionsOptions{JobID: hold.Source.JobID, MaxVersions: 1, MaxBytes: 1024,
		AcceptVersion: func(_, _ []byte) bool { return true }}
	plan, err := st.PlanMVCCCleanup(ctx, opts, hold, nil)
	require.NoError(t, err)
	require.False(t, plan.Done)
	require.NotEmpty(t, plan.Next)
	opts.AppliedIndex = 14
	_, err = st.ApplyMVCCCleanupPlan(ctx, opts, plan)
	require.NoError(t, err)

	info, err := InspectOfflineMVCC(ctx, st.dir, st.db, 14)
	require.NoError(t, err)
	require.NotNil(t, info.History)
	require.True(t, info.History.Held)
	require.True(t, info.History.HasCursor)
	body, err := json.Marshal(info)
	require.NoError(t, err)
	cursor, err := json.Marshal(plan.Next)
	require.NoError(t, err)
	require.NotContains(t, string(body), string(cursor))
	require.NotContains(t, string(body), "private-key")
}

func TestMVCCInventoryInvalidEvidence(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"short", "overlong", "zero", "conflicting activation", "checkpoint"} {
		t.Run(name, func(t *testing.T) {
			st := openTestMemComparableStore(t, pebbleMemComparableKeys)
			key := st.keys.meta(metaAppliedIndexBytes)
			raw := make([]byte, 8)
			switch name {
			case "short":
				raw = raw[:7]
			case "overlong":
				raw = make([]byte, 9)
				raw[0] = 1
			case "conflicting activation":
				prepareTestHistoryHold(t, st)
				raw[0] = 1
			case "checkpoint":
				require.NoError(t, st.SetDurableAppliedIndex(4))
				key = st.keys.meta(encryptionCheckpointKey)
				raw = []byte("invalid")
			}
			require.NoError(t, st.db.Set(key, raw, pebble.Sync))
			_, err := InspectOfflineMVCC(t.Context(), st.dir, st.db, 12)
			require.Error(t, err)
		})
	}
}

func TestMVCCInventorySnapshot(t *testing.T) {
	t.Parallel()
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, s.SetDurableAppliedIndex(8))
	snap, err := s.Snapshot()
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snap.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	original := image.Bytes()
	format, err := InspectMVCCSnapshot(t.Context(), bytes.NewReader(original), 8)
	require.NoError(t, err)
	require.Equal(t, "EKVPBBL2", format)
	_, err = InspectMVCCSnapshot(t.Context(), bytes.NewReader(original), 9)
	require.Error(t, err, "snapshot and applied index differ")
	_, err = InspectMVCCSnapshotRange(t.Context(), bytes.NewReader(original), 8, 9)
	require.NoError(t, err)
	_, err = InspectMVCCSnapshotRange(t.Context(), bytes.NewReader(original), 6, 7)
	require.Error(t, err)
	format, _, err = InspectMVCCSnapshotEvidence(t.Context(), bytes.NewReader(original), 42, 42, true)
	require.NoError(t, err)
	require.Equal(t, "EKVPBBL2", format)
	damaged := bytes.Clone(original)
	damaged[len(damaged)-1] ^= 1
	_, err = InspectMVCCSnapshot(t.Context(), bytes.NewReader(damaged), 8)
	require.ErrorIs(t, err, ErrInvalidChecksum)
	for _, prefix := range []string{"EKVPBBL1", "EKVSSTI1", "unknown!"} {
		old := bytes.Clone(original)
		copy(old, prefix)
		format, err = InspectMVCCSnapshot(t.Context(), bytes.NewReader(old), 8)
		require.NoError(t, err)
		expected := prefix
		if prefix == "unknown!" {
			expected = "unknown"
		}
		require.Equal(t, expected, format)
	}
}

func TestMVCCInventoryPublicationCut(t *testing.T) {
	t.Parallel()
	activation := MVCCActivation{Group: 1, Index: 4, Term: 2, ConfigurationIndex: 1, Lineage: [16]byte{1}, EntryDigest: [32]byte{2}}
	format := MemComparableMigrationResult{Format: mvccV2ComparerName, ReplayActivation: 4, ReplayGeneration: "stage", Cut: MemComparableMigrationCut{AppliedIndex: 6}}
	record := &mvccStartupReplayRecord{Stage: "stage", Committed: true, Cut: MVCCStartupCut{Activation: activation, Commit: 6}, Format: format}
	o := OfflineMVCCInventory{AppliedIndex: 6}
	require.NoError(t, o.checkReplay(format, record, activation, 7))
	t.Run("different generation at same cut", func(t *testing.T) {
		otherFormat := format
		otherFormat.ReplayGeneration = "other-stage"
		require.Error(t, o.checkReplay(otherFormat, record, activation, 7))
	})
	t.Run("different lineage at same cut", func(t *testing.T) {
		otherRecord := *record
		otherRecord.Cut.Activation.Lineage = [16]byte{3}
		require.Error(t, o.checkReplay(format, &otherRecord, activation, 7))
	})
	require.NoError(t, o.checkReplay(format, record, activation, 7))
	require.Error(t, o.checkReplay(format, nil, activation, 7))
	require.Error(t, o.checkReplay(format, record, activation, 5))
	o.AppliedIndex = 5
	require.Error(t, o.checkReplay(format, record, activation, 7), "the canonical store predates the committed cut")
	format.ReplayGeneration = ""
	require.Error(t, o.checkReplay(format, nil, activation, 7), "historical cut ahead of the canonical store")
	o.AppliedIndex = 6
	require.NoError(t, o.checkReplay(format, nil, activation, 7))
}

func TestMVCCInventoryReadsCommittedPublication(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	cut := startupMigrationCutFixture()
	require.NoError(t, s.ApplyRaftEntry(ctx, cut.Activation.Index, func(tx context.Context) error {
		return s.StageMVCCActivation(tx, cut.Activation)
	}))
	require.NoError(t, s.SetDurableAppliedIndex(cut.Commit))
	stage := startupReplayStagePrefix(s.dir) + "inventory"
	format := MemComparableMigrationResult{
		Format: mvccV2ComparerName, ReplayGeneration: stage, ReplayActivation: cut.Activation.Index,
		Cut: MemComparableMigrationCut{AppliedIndex: cut.Commit, RaftDigest: hex.EncodeToString(cut.WALDigest[:])},
	}
	record := mvccStartupReplayRecord{
		Version: 1, Committed: true, Stage: stage, SourceGeneration: [32]byte{1}, Cut: cut, Format: format,
	}
	require.NoError(t, writeMigrationFormat(s.dir, format))
	path := filepath.Join(filepath.Dir(s.dir), startupReplayRecordName(s.dir))
	body, err := json.Marshal(record)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, body, 0o600))

	out, err := InspectOfflineMVCC(ctx, s.dir, s.db, cut.Commit)
	require.NoError(t, err)
	require.Equal(t, "committed", out.Replay)
	require.Equal(t, cut.Activation.Index, out.Activation.Index)

	record.Cut.Activation.Lineage[0]++
	body, err = json.Marshal(record)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, body, 0o600))
	_, err = InspectOfflineMVCC(ctx, s.dir, s.db, cut.Commit)
	require.ErrorContains(t, err, "MVCC startup generation mismatch")
}

func TestMVCCInventoryLegacyImportReceipts(t *testing.T) {
	for _, mode := range []string{"absent", "empty", "pending", "malformed"} {
		t.Run(mode, func(t *testing.T) {
			st := openTestMemComparableStore(t, pebbleMemComparableKeys)
			require.NoError(t, st.SetDurableAppliedIndex(4))
			if mode != "absent" {
				acks := map[migrationAckID]migrationImportAck{}
				if mode == "pending" {
					acks[migrationAckID{jobID: 1, bracketID: 1}] = migrationImportAck{batchSeq: 1, cursor: []byte("private cursor")}
				}
				raw := encodeMigrationImportAcks(acks)
				if mode == "malformed" {
					raw = []byte("invalid")
				}
				require.NoError(t, st.db.Set(st.keys.meta(migrationAckMetaKeyBytes), raw, pebble.Sync))
			}
			result, err := InspectOfflineMVCC(t.Context(), st.dir, st.db, 4)
			if mode == "malformed" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, mode == "pending", result.History.UnfinishedMigration)
		})
	}
}

func TestMVCCInventoryOnlineControlResidue(t *testing.T) {
	for _, kind := range []string{"empty", "frame", "receipt"} {
		t.Run(kind, func(t *testing.T) {
			st := openTestMemComparableStore(t, pebbleMemComparableKeys)
			require.NoError(t, st.SetDurableAppliedIndex(4))
			if kind != "empty" {
				// A transfer row alone is pending, even after its manifest and
				// legacy import acknowledgments have disappeared.
				key := onlineMigrationKey(kind, 7, 1)
				require.NoError(t, st.ApplyRaftEntry(t.Context(), 5, func(ctx context.Context) error {
					return st.StageRaftControlMetadata(ctx, key, []byte("private transfer residue"))
				}))
				_, err := st.ReadRaftControlMetadata(t.Context(), key)
				require.NoError(t, err)
			}
			result, err := InspectOfflineMVCC(t.Context(), st.dir, st.db, 5)
			require.NoError(t, err)
			require.NotNil(t, result.History)
			require.Equal(t, kind != "empty", result.History.UnfinishedMigration)
			require.False(t, result.History.Held)
			require.Zero(t, result.History.PendingReclamations)
		})
	}
}

func TestMVCCInventoryPendingReclamations(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	reclaimed, _ := prepareMVCCReclamation(t, st)
	states := []mvccReclamationState{{MVCCHistoryReclamation: reclaimed, ReleaseIndex: 13}}
	for i := uint64(0); i < 2; i++ {
		pending := reclaimed
		pending.Key = []byte{'b', byte('1' + i)}
		pending.AnchorDigest = MVCCPromotionDigest(MVCCVersion{Key: pending.Key, CommitTS: pending.AnchorTS, Tombstone: true})
		pending.DeleteIndex = 14 + i
		states = append(states, mvccReclamationState{MVCCHistoryReclamation: pending})
	}
	body, err := json.Marshal(states)
	require.NoError(t, err)
	require.NoError(t, st.ApplyRaftEntry(t.Context(), 16, func(ctx context.Context) error {
		return st.StageRaftControlMetadata(ctx, mvccHistoryReclamationKey, body)
	}))
	observed, err := st.readMVCCReclamations(st.db, 16)
	require.NoError(t, err)
	require.Len(t, observed, 3)
	result, err := InspectOfflineMVCC(t.Context(), st.dir, st.db, 16)
	require.NoError(t, err)
	require.Equal(t, 2, result.History.PendingReclamations)
}

func TestMVCCInventoryConfiguration(t *testing.T) {
	legacy, err := EncodeMigrationNamespaceConfiguration(MigrationNamespaceConfiguration{Index: 2})
	require.NoError(t, err)
	current, err := EncodeMigrationNamespaceConfiguration(MigrationNamespaceConfiguration{
		Index: 4, Version: MigrationNamespaceVersion, ActivatedAt: 3, Members: []uint64{7},
	})
	require.NoError(t, err)
	row := func(value []byte) []byte { return encodeValue(value, false, 0, encStateCleartext) }
	for _, tc := range []struct {
		name          string
		versions      [][]byte
		applied, want uint64
		invalid       bool
	}{
		{"absent", nil, 4, 0, false},
		{"legacy", [][]byte{row(legacy)}, 4, 2, false},
		{"namespace", [][]byte{row(legacy), row(current)}, 4, 4, false},
		{"malformed head", [][]byte{row(legacy), row([]byte{1})}, 4, 0, true},
		{"malformed namespace", [][]byte{row(current[:len(current)-1])}, 4, 0, true},
		{"ahead of applied", [][]byte{row(current)}, 3, 0, true},
		{"deleted", [][]byte{row(legacy), encodeValue(nil, true, 0, encStateCleartext)}, 4, 0, true},
		{"expiring", [][]byte{encodeValue(legacy, false, 10, encStateCleartext)}, 4, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := openTestMemComparableStore(t, pebbleMemComparableKeys)
			for i, v := range tc.versions {
				key := st.keys.point(MigrationConfigurationIndexKey(), uint64(i+1))
				require.NoError(t, st.db.Set(key, v, pebble.Sync))
			}
			require.NoError(t, st.SetDurableAppliedIndex(tc.applied))
			got, err := InspectOfflineMVCC(t.Context(), st.dir, st.db, 4)
			if tc.invalid {
				require.Error(t, err)
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got.ConfigurationIndex)
			if tc.name == "namespace" {
				require.Equal(t, []uint64{7}, got.ConfigurationMembers)
			} else {
				require.Empty(t, got.ConfigurationMembers)
			}
		})
	}
}

func TestMVCCInventoryCheckpointInBody(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, s.SaveEncryptionSnapshotCheckpoint(encryption.SnapshotCheckpoint{Index: 3, State: [32]byte{1}}))
	require.NoError(t, s.SetDurableAppliedIndex(8))
	live, err := InspectOfflineMVCC(t.Context(), s.dir, s.db, 8)
	require.NoError(t, err)
	require.True(t, live.EncryptionCheckpoint)
	require.False(t, live.EncryptedRowsOrRegistry)
	require.Nil(t, live.History)
	check := func() {
		t.Helper()
		snap, err := s.Snapshot()
		require.NoError(t, err)
		var image bytes.Buffer
		_, err = snap.WriteTo(&image)
		require.NoError(t, err)
		require.NoError(t, snap.Close())
		_, err = InspectMVCCSnapshot(t.Context(), &image, 8)
		require.ErrorIs(t, err, ErrInventorySnapshotEncryption)
	}
	check()
	registry, err := WriterRegistryFor(s)
	require.NoError(t, err)
	require.NoError(t, registry.SetRegistryRow(encryption.RegistryKey(5, 3), encryption.EncodeRegistryValue(encryption.RegistryValue{})))
	combined, err := InspectOfflineMVCC(t.Context(), s.dir, s.db, 8)
	require.NoError(t, err)
	require.True(t, combined.EncryptionCheckpoint)
	require.True(t, combined.EncryptedRowsOrRegistry)
	check()
}

func TestMVCCInventoryMissingActivation(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, st.SetDurableAppliedIndex(4))
	format, err := readMigrationFormat(st.dir)
	require.NoError(t, err)
	format.Cut.AppliedIndex = 4
	data, err := json.Marshal(format)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(st.dir, mvccV2FormatFile), data, 0o600))
	_, err = InspectOfflineMVCC(t.Context(), st.dir, st.db, 4)
	require.ErrorContains(t, err, "no durable activation")
}

func TestMVCCInventoryEncryptedSnapshotRow(t *testing.T) {
	f := newEncryptedStoreFixture(t, 9)
	require.NoError(t, f.mvcc.PutAt(t.Context(), []byte("secret"), []byte("private"), 10, 0))
	st, ok := f.mvcc.(interface{ SetDurableAppliedIndex(uint64) error })
	require.True(t, ok)
	require.NoError(t, st.SetDurableAppliedIndex(2))
	ps, ok := f.mvcc.(*pebbleStore)
	require.True(t, ok)
	key, err := ps.keys.encodeVersion([]byte("secret"), 20)
	require.NoError(t, err)
	require.NoError(t, ps.db.Set(key, encodeValue([]byte("cleartext"), false, 0, encStateCleartext), pebble.Sync))
	latest, err := ps.GetAt(t.Context(), []byte("secret"), 20)
	require.NoError(t, err)
	require.Equal(t, "cleartext", string(latest))
	live, err := InspectOfflineMVCC(t.Context(), ps.dir, ps.db, 2)
	require.NoError(t, err)
	require.False(t, live.EncryptionCheckpoint)
	require.True(t, live.EncryptedRowsOrRegistry)
	snap, err := f.mvcc.Snapshot()
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snap.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	_, err = InspectMVCCSnapshot(t.Context(), &image, 2)
	require.ErrorIs(t, err, ErrInventorySnapshotEncryption)
}

func TestMVCCInventoryRegistryOnly(t *testing.T) {
	for _, value := range [][]byte{encryption.EncodeRegistryValue(encryption.RegistryValue{}), {1}} {
		st := openTestMemComparableStore(t, pebbleMemComparableKeys)
		require.NoError(t, st.SetDurableAppliedIndex(2))
		reg, err := WriterRegistryFor(st)
		require.NoError(t, err)
		require.NoError(t, reg.SetRegistryRow(encryption.RegistryKey(5, 3), value))
		live, err := InspectOfflineMVCC(t.Context(), st.dir, st.db, 2)
		require.NoError(t, err)
		require.True(t, live.EncryptedRowsOrRegistry)
		snap, err := st.Snapshot()
		require.NoError(t, err)
		var data bytes.Buffer
		_, err = snap.WriteTo(&data)
		require.NoError(t, err)
		require.NoError(t, snap.Close())
		_, err = InspectMVCCSnapshot(t.Context(), &data, 2)
		require.ErrorIs(t, err, ErrInventorySnapshotEncryption)
	}
}

func TestMVCCInventoryReclamationAfterRestore(t *testing.T) {
	source := openTestMemComparableStore(t, pebbleMemComparableKeys)
	reclaim, _ := prepareMVCCReclamation(t, source)
	target := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, target.RestoreRaftSnapshotGeneration(snapshotReclamation(t, source), 13, []byte("new-raft-generation"), func() error { return nil }))
	check := func(want int) {
		t.Helper()
		report, err := InspectOfflineMVCC(t.Context(), target.dir, target.db, 13)
		require.NoError(t, err)
		require.NotNil(t, report.History)
		require.Equal(t, want, report.History.PendingReclamations)
	}
	check(1)
	require.NoFileExists(t, filepath.Join(target.dir, mvccReclamationReceiptFile))
	_, err := target.RecheckMVCCHistoryReclamation(t.Context(), reclaim, 1)
	require.NoError(t, err)
	check(0)
	// An older version can reappear independently of the local receipt.
	require.NoError(t, target.db.Set(target.keys.point(reclaim.Key, reclaim.AnchorTS-1),
		encodeValue([]byte("must be absent"), false, 0, encStateCleartext), pebble.Sync))
	_, err = InspectOfflineMVCC(t.Context(), target.dir, target.db, 13)
	require.ErrorIs(t, err, ErrMVCCHistoryRangeFence)
}

func TestMVCCInventorySnapshotChecksRetainedReclamationBoundaries(t *testing.T) {
	live := openTestMemComparableStore(t, pebbleMemComparableKeys)
	prepareMVCCReclamation(t, live)
	report, err := InspectOfflineMVCC(t.Context(), live.dir, live.db, 13)
	require.NoError(t, err)

	_, matching, err := InspectMVCCSnapshotEvidence(t.Context(), snapshotReclamation(t, live), 0, 13, false)
	require.NoError(t, err)
	require.NoError(t, matching.VerifyRetainedReclamations(report.History, 13))

	earlier := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, earlier.SetDurableAppliedIndex(11))
	_, missing, err := InspectMVCCSnapshotEvidence(t.Context(), bytes.NewReader(inventorySnapshotBytes(t, earlier)), 0, 13, false)
	require.NoError(t, err)
	require.NoError(t, missing.VerifyRetainedReclamations(report.History, 11))
	require.ErrorContains(t, missing.VerifyRetainedReclamations(report.History, 13), "omits a committed MVCC reclamation boundary")

	require.NoError(t, earlier.SetDurableAppliedIndex(13))
	withoutBoundary, err := InspectOfflineMVCC(t.Context(), earlier.dir, earlier.db, 13)
	require.NoError(t, err)
	require.ErrorContains(t, matching.VerifyRetainedReclamations(withoutBoundary.History, 13), "omits a committed MVCC reclamation boundary")
}

func TestMVCCInventoryMixedPhysicalKeys(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, s.PutAt(t.Context(), []byte("k"), []byte("v"), 1, 0))
	require.NoError(t, s.SetDurableAppliedIndex(2))
	_, err := InspectOfflineMVCC(t.Context(), s.dir, s.db, 2)
	require.NoError(t, err)
	require.NoError(t, s.db.Set(encodeKey([]byte("k"), 1), encodeValue([]byte("v"), false, 0, encStateCleartext), pebble.Sync))
	_, err = InspectOfflineMVCC(t.Context(), s.dir, s.db, 2)
	require.Error(t, err)
}

func TestMVCCInventoryInvalidControls(t *testing.T) {
	for _, kind := range []string{"route", "range"} {
		t.Run(kind, func(t *testing.T) {
			s := openTestMemComparableStore(t, pebbleMemComparableKeys)
			require.NoError(t, s.SetDurableAppliedIndex(2))
			if kind == "route" {
				key := s.keys.meta([]byte(RaftControlMetadataPrefix + routeActivationKey))
				require.NoError(t, s.db.Set(key, encodeValue([]byte("partial"), false, 0, encStateCleartext), pebble.Sync))
				_, err := s.loadMVCCActivationIndex()
				require.Error(t, err)
			} else {
				require.NoError(t, s.db.RangeKeySet([]byte("a"), []byte("b"), nil, []byte("range"), pebble.Sync))
			}
			_, err := InspectOfflineMVCC(t.Context(), s.dir, s.db, 2)
			require.Error(t, err)
		})
	}
}

func TestMVCCInventoryRejectsMalformedCapacityLedger(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, s.SetDurableAppliedIndex(2))
	_, err := InspectOfflineMVCC(t.Context(), s.dir, s.db, 2)
	require.NoError(t, err)

	require.NoError(t, s.ApplyRaftEntry(t.Context(), 3, func(tx context.Context) error {
		return stageV4Metadata(tx, s, []byte(v4IsolatedBudgetKey), []byte{1})
	}))
	_, err = InspectOfflineMVCC(t.Context(), s.dir, s.db, 3)
	require.ErrorIs(t, err, errV4StoredCapacity)
	_, err = InspectMVCCSnapshot(t.Context(), bytes.NewReader(inventorySnapshotBytes(t, s)), 3)
	require.ErrorIs(t, err, errV4StoredCapacity)
}

func TestMVCCInventoryValidatesSnapshotMigrationMetadata(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{"legacy ownership", migrationOwnershipMetaKeyBytes},
		{"ownership partitions", migrationOwnershipPartitionMetaKey},
		{"retirement", migrationRetiredMetaKeyBytes},
		{"import acknowledgement", migrationAckMetaKeyBytes},
		{"HLC floor", migrationHLCFloorMetaKeyBytes},
		{"promotion", migrationPromoteMetaKeyBytes},
		{"readiness", migrationReadyKey(7)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := openTestMemComparableStore(t, pebbleMemComparableKeys)
			require.NoError(t, s.SetDurableAppliedIndex(2))
			require.NoError(t, s.db.Set(s.keys.meta(tc.key), []byte{0xff}, pebble.Sync))
			_, err := InspectMVCCSnapshot(t.Context(), bytes.NewReader(inventorySnapshotBytes(t, s)), 2)
			require.Error(t, err)
		})
	}
}

func TestMVCCInventoryAllowsRetainedSnapshotMigrationWitnesses(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, s.SetDurableAppliedIndex(2))
	require.NoError(t, s.db.Set(s.keys.meta(migrationRetiredMetaKeyBytes), encodeMigrationRetiredJobs(map[uint64]struct{}{7: {}}), pebble.Sync))
	format, err := InspectMVCCSnapshot(t.Context(), bytes.NewReader(inventorySnapshotBytes(t, s)), 2)
	require.NoError(t, err)
	require.Equal(t, "EKVPBBL2", format)
}

func TestMVCCInventorySnapshotLedgerAccountsForItself(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	require.NoError(t, s.ApplyRaftEntry(ctx, 3, func(tx context.Context) error {
		return stageV4Metadata(tx, s, []byte(v4IsolatedBudgetKey), make([]byte, v4ControlBudgetBytes))
	}))
	_, err := InspectMVCCSnapshot(ctx, bytes.NewReader(inventorySnapshotBytes(t, s)), 3)
	require.ErrorIs(t, err, errV4StoredCapacity)
}

func TestMVCCInventoryDeclarationDigest(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, s.SetDurableAppliedIndex(2))
	path := filepath.Join(s.dir, mvccV2FormatFile)
	check := func() string {
		t.Helper()
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		want := sha256.Sum256(raw)
		report, err := InspectOfflineMVCC(t.Context(), s.dir, s.db, 2)
		require.NoError(t, err)
		require.Equal(t, hex.EncodeToString(want[:]), report.FormatDigest)
		return report.FormatDigest
	}
	before := check()
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, append(raw, ' '), 0o600))
	require.NotEqual(t, before, check())
}

func TestMVCCInventoryPendingCompaction(t *testing.T) {
	s := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, s.SetDurableAppliedIndex(2))
	for _, pending := range []uint64{0, 5} {
		require.NoError(t, s.savePendingMinRetainedTS(pending, pebble.Sync))
		report, err := InspectOfflineMVCC(t.Context(), s.dir, s.db, 2)
		require.NoError(t, err)
		require.NotNil(t, report.History)
		require.Equal(t, pending != 0, report.History.PendingCompaction)
	}
}

func TestMVCCInventorySnapshotWithoutEmbeddedIndex(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	image, err := st.Snapshot()
	require.NoError(t, err)
	var body bytes.Buffer
	_, err = image.WriteTo(&body)
	require.NoError(t, err)
	require.NoError(t, image.Close())
	format, err := InspectMVCCSnapshotRange(t.Context(), &body, 0, 2)
	require.NoError(t, err)
	require.Equal(t, "EKVPBBL2", format)
}

func TestMVCCInventorySnapshotRejectsInvalidReclamationMetadata(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, st.ApplyRaftEntry(t.Context(), 4, func(ctx context.Context) error {
		return st.StageRaftControlMetadata(ctx, mvccHistoryReclamationKey, []byte("{"))
	}))
	image, err := st.Snapshot()
	require.NoError(t, err)
	var body bytes.Buffer
	_, err = image.WriteTo(&body)
	require.NoError(t, err)
	require.NoError(t, image.Close())
	_, err = InspectMVCCSnapshot(t.Context(), &body, 4)
	require.Error(t, err)
}

func TestMVCCInventorySnapshotRejectsReclamationReleaseBeyondCut(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	hold := prepareTestHistoryHold(t, st)
	hold.Floor = 2
	reclamation := MVCCHistoryReclamation{
		Hold: hold, Key: []byte("key"), AnchorTS: 2, AnchorDigest: [32]byte{1}, DeleteIndex: 14,
	}
	raw, err := json.Marshal([]mvccReclamationState{{MVCCHistoryReclamation: reclamation, ReleaseIndex: 16}})
	require.NoError(t, err)
	require.NoError(t, st.ApplyRaftEntry(t.Context(), 14, func(ctx context.Context) error {
		return st.StageRaftControlMetadata(ctx, mvccHistoryReclamationKey, raw)
	}))
	body := inventorySnapshotBytes(t, st)
	_, err = InspectMVCCSnapshotRange(t.Context(), bytes.NewReader(body), 0, 15)
	require.ErrorIs(t, err, ErrStaleMVCCHistoryHold)
	_, err = InspectMVCCSnapshotRange(t.Context(), bytes.NewReader(body), 0, 16)
	require.NoError(t, err)
	require.NoError(t, st.PutAt(t.Context(), reclamation.Key, []byte("retained"), reclamation.AnchorTS+1, 0))
	_, err = InspectMVCCSnapshotRange(t.Context(), bytes.NewReader(inventorySnapshotBytes(t, st)), 0, 16)
	require.NoError(t, err)
	require.NoError(t, st.PutAt(t.Context(), reclamation.Key, []byte("must be absent"), reclamation.AnchorTS, 0))
	_, err = InspectMVCCSnapshotRange(t.Context(), bytes.NewReader(inventorySnapshotBytes(t, st)), 0, 16)
	require.ErrorIs(t, err, ErrMVCCHistoryRangeFence)
	require.NoError(t, st.db.Delete(st.keys.point(reclamation.Key, reclamation.AnchorTS), pebble.Sync))
	require.NoError(t, st.PutAt(t.Context(), reclamation.Key, []byte("older version"), reclamation.AnchorTS-1, 0))
	_, err = InspectMVCCSnapshotRange(t.Context(), bytes.NewReader(inventorySnapshotBytes(t, st)), 0, 16)
	require.ErrorIs(t, err, ErrMVCCHistoryRangeFence)
}

func TestMVCCInventorySnapshotChecksNewestConfiguration(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	key := MigrationConfigurationIndexKey()
	require.NoError(t, st.SetDurableAppliedIndex(4))
	require.NoError(t, st.db.Set(st.keys.point(key, 1), encodeValue([]byte{1}, false, 0, encStateCleartext), pebble.Sync))
	_, err := InspectMVCCSnapshot(t.Context(), bytes.NewReader(inventorySnapshotBytes(t, st)), 4)
	require.Error(t, err)
	require.NoError(t, st.db.Set(st.keys.point(key, 2),
		encodeValue(binary.BigEndian.AppendUint64(nil, 5), false, 0, encStateCleartext), pebble.Sync))
	body := inventorySnapshotBytes(t, st)
	_, err = InspectMVCCSnapshot(t.Context(), bytes.NewReader(body), 4)
	require.ErrorContains(t, err, "snapshot configuration is ahead of the Raft cut")
	_, err = InspectMVCCSnapshotRange(t.Context(), bytes.NewReader(body), 0, 5)
	require.NoError(t, err)
}

func TestMVCCInventorySnapshotReportsStandaloneRouteActivation(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := context.WithValue(t.Context(), routeActivationStageKey{}, true)
	require.NoError(t, st.ApplyRaftEntry(ctx, 4, func(ctx context.Context) error {
		return st.StageRaftControlMetadata(ctx, []byte(routeActivationKey), []byte{1})
	}))
	_, err := InspectMVCCSnapshot(t.Context(), bytes.NewReader(inventorySnapshotBytes(t, st)), 4)
	require.ErrorIs(t, err, ErrInventorySnapshotProtection)
}

func TestMVCCInventorySnapshotValidatesRebasedLogicalRulesMarker(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, st.SetDurableAppliedIndex(4))
	key := st.keys.meta(mvccRebasedLogicalRulesKey)
	for _, value := range []byte{1, 2} {
		require.NoError(t, st.db.Set(key, encodeValue([]byte{value}, false, 0, encStateCleartext), pebble.Sync))
		_, evidence, err := InspectMVCCSnapshotEvidence(t.Context(), bytes.NewReader(inventorySnapshotBytes(t, st)), 4, 4, false)
		if value == 1 {
			require.NoError(t, err)
			require.True(t, evidence.Rebased)
		} else {
			require.ErrorContains(t, err, "invalid rebased MVCC logical-rules marker")
		}
	}
}

func TestMVCCInventoryRejectsMalformedOwnershipPartitions(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, st.SetDurableAppliedIndex(4))
	key := st.keys.meta(migrationOwnershipPartitionMetaKey)
	require.NoError(t, st.db.Set(key, []byte("invalid"), pebble.Sync))
	_, err := InspectOfflineMVCC(t.Context(), st.dir, st.db, 4)
	require.Error(t, err)
	_, err = InspectMVCCSnapshot(t.Context(), bytes.NewReader(inventorySnapshotBytes(t, st)), 4)
	require.Error(t, err)
}

func inventorySnapshotBytes(t *testing.T, st *pebbleStore) []byte {
	t.Helper()
	image, err := st.Snapshot()
	require.NoError(t, err)
	defer func() { require.NoError(t, image.Close()) }()
	var body bytes.Buffer
	_, err = image.WriteTo(&body)
	require.NoError(t, err)
	return body.Bytes()
}

func TestMVCCInventorySnapshotHistoryHold(t *testing.T) {
	for _, applied := range []uint64{11, 12} {
		s := openTestMemComparableStore(t, pebbleMemComparableKeys)
		prepareTestHistoryHold(t, s)
		// Exercise a coherently encoded snapshot whose history hold may
		// disagree with the durable applied index in that payload.
		require.NoError(t, s.db.Set(s.keys.meta(metaAppliedIndexBytes), binary.LittleEndian.AppendUint64(nil, applied), pebble.Sync))
		image, err := s.Snapshot()
		require.NoError(t, err)
		var body bytes.Buffer
		_, err = image.WriteTo(&body)
		require.NoError(t, err)
		require.NoError(t, image.Close())
		format, err := InspectMVCCSnapshot(t.Context(), bytes.NewReader(body.Bytes()), applied)
		if applied == 11 {
			require.ErrorIs(t, err, ErrStaleMVCCHistoryHold)
			format, err = InspectMVCCSnapshotRange(t.Context(), bytes.NewReader(body.Bytes()), 0, 12)
			require.NoError(t, err)
			require.Equal(t, "EKVPBBL2", format)
		} else {
			require.NoError(t, err)
			require.Equal(t, "EKVPBBL2", format)
		}
	}
}

func TestMVCCInventorySnapshotChecksConfirmedHistoryFloor(t *testing.T) {
	st := openTestMemComparableStore(t, pebbleMemComparableKeys)
	ctx := t.Context()
	hold := prepareTestHistoryHold(t, st)
	hold.Floor = 2
	_, err := st.ApplyMVCCHistoryHold(ctx, 13, hold, MVCCHistoryConfirm)
	require.NoError(t, err)
	snapshotFormat := func() (string, error) {
		t.Helper()
		image, err := st.Snapshot()
		require.NoError(t, err)
		var body bytes.Buffer
		_, err = image.WriteTo(&body)
		require.NoError(t, err)
		require.NoError(t, image.Close())
		return InspectMVCCSnapshot(ctx, &body, 13)
	}
	format, err := snapshotFormat()
	require.NoError(t, err)
	require.Equal(t, "EKVPBBL2", format)

	floorKey := st.keys.meta(metaMinRetainedTSBytes)
	require.NoError(t, st.db.Set(floorKey, binary.LittleEndian.AppendUint64(nil, 3), pebble.Sync))
	_, err = snapshotFormat()
	require.ErrorIs(t, err, ErrStaleMVCCHistoryHold)

	require.NoError(t, st.db.Set(floorKey, binary.LittleEndian.AppendUint64(nil, 2), pebble.Sync))
	pendingKey := st.keys.meta(metaPendingMinRetainedTSBytes)
	require.NoError(t, st.db.Set(pendingKey, binary.LittleEndian.AppendUint64(nil, 3), pebble.Sync))
	_, err = snapshotFormat()
	require.ErrorIs(t, err, ErrStaleMVCCHistoryHold)
}

func TestMVCCInventorySnapshotActivation(t *testing.T) {
	for _, tc := range []struct {
		index, raftIndex uint64
		bad              bool
	}{{8, 8, false}, {8, 10, false}, {9, 8, false}, {9, 10, false}, {8, 8, true}} {
		s := openTestMemComparableStore(t, pebbleMemComparableKeys)
		require.NoError(t, s.SetDurableAppliedIndex(8))
		a := MVCCActivation{Group: 1, Index: tc.index, Term: 2, ConfigurationIndex: 1, Lineage: [16]byte{1}, EntryDigest: [32]byte{2}}
		value := a.encode()
		if tc.bad {
			value = []byte("partial")
		}
		key, err := raftControlKey(mvccActivationKey)
		require.NoError(t, err)
		require.NoError(t, s.db.Set(s.keys.meta(key), encodeValue(value, false, 0, encStateCleartext), pebble.Sync))
		snap, err := s.Snapshot()
		require.NoError(t, err)
		var body bytes.Buffer
		_, err = snap.WriteTo(&body)
		require.NoError(t, err)
		require.NoError(t, snap.Close())
		format, err := InspectMVCCSnapshotRange(t.Context(), &body, 8, tc.raftIndex)
		if tc.bad || tc.index > 8 {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			require.Equal(t, "EKVPBBL2", format)
		}
	}
}
