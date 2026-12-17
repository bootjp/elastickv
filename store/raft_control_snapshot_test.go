package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"maps"
	"os"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/stretchr/testify/require"
)

func TestV4ControlSnapshotActivationCut(t *testing.T) {
	f := openParticipantFixture(t, "memory", "", "target")
	_, e := f.seed(t, "target")
	memory, ok := f.MVCCStore.(*mvccStore)
	require.True(t, ok)
	key, err := raftbootstrap.PolicyMetadataKey(e.Local)
	require.NoError(t, err)
	rows := memory.raftControl
	read := func(records map[string][]byte, applied uint64) error {
		var image bytes.Buffer
		require.NoError(t, writeRaftControlSnapshot(&image, records, applied))
		_, _, err := readRaftControlSnapshot(&image, mvccSnapshotVersionV9)
		return err
	}
	require.NoError(t, read(rows, 8))
	require.Error(t, read(rows, 4))
	for _, k := range []string{string(key), migrationMarker, migrationDrainInventoryKey, string(mvccActivationKey), versionAdoptionMetadataKey} {
		incomplete := maps.Clone(rows)
		delete(incomplete, k)
		require.Error(t, read(incomplete, 8), "missing %q", k)
	}
	r, err := snapshotRouteRecord(rows)
	require.NoError(t, err)
	r.Attempt[0]++
	changed := maps.Clone(rows)
	changed[migrationMarker], err = r.MarshalBinary()
	require.NoError(t, err)
	require.Error(t, read(changed, 8))
	require.Error(t, f.Restore(bytes.NewReader(legacyHoldImage(t, f))))
	require.NoError(t, read(memory.raftControl, 8))
}

func TestV4SnapshotRejectsStalePrepareOnEmptyReplica(t *testing.T) {
	source := openParticipantFixture(t, "memory", "", "target")
	p, _ := source.seed(t, "target")
	_, err := applyV4ParticipantPrepare(t.Context(), source, 9, p)
	require.NoError(t, err)
	valid := participantImage(t, source)
	m, ok := source.MVCCStore.(*mvccStore)
	require.True(t, ok)
	r, err := snapshotRouteRecord(m.raftControl)
	require.NoError(t, err)
	r.Entry.EntryDigest[0]++
	m.raftControl[migrationMarker], err = r.MarshalBinary()
	require.NoError(t, err)
	changed := participantImage(t, source)
	for _, backend := range []string{"memory", "pebble"} {
		f := openParticipantFixture(t, backend, t.TempDir(), "target")
		require.ErrorIs(t, f.Restore(bytes.NewReader(changed)), errV4ParticipantEvidence)
		require.NoError(t, f.Restore(bytes.NewReader(valid)))
	}
}

func TestV4ConflictingRestore(t *testing.T) {
	source := openParticipantFixture(t, "memory", "", "target")
	_, e := source.seed(t, "target")
	image := participantImage(t, source)
	m, ok := source.MVCCStore.(*mvccStore)
	require.True(t, ok)
	r, err := snapshotRouteRecord(m.raftControl)
	require.NoError(t, err)
	r.Entry.EntryDigest[0]++
	m.raftControl[migrationMarker], err = r.MarshalBinary()
	require.NoError(t, err)
	changed := participantImage(t, source)
	for _, backend := range []string{"memory", "pebble"} {
		f := openParticipantFixture(t, backend, t.TempDir(), "target")
		require.NoError(t, f.Restore(bytes.NewReader(image)))
		require.ErrorIs(t, f.Restore(bytes.NewReader(changed)), ErrMigrationDrainEvidenceUnavailable)
		require.NoError(t, f.Restore(bytes.NewReader(image)))
	}
	prior := r.Logical
	prior.EntryDigest[0]++
	current := map[string][]byte{string(mvccActivationKey): prior.encode()}
	require.ErrorIs(t, verifyMemoryRouteRestore(current, m.raftControl), ErrMigrationDrainEvidenceUnavailable)
	require.ErrorIs(t, e.checkConfiguration(t.Context(), source, 8), errV4ParticipantEvidence)
}

func TestRaftControlMetadataSnapshotRetention(t *testing.T) {
	t.Parallel()
	for _, format := range []string{"memory", "native", "sst"} {
		t.Run(format, func(t *testing.T) {
			var source MVCCStore
			if format == "memory" {
				source = NewMVCCStore()
				t.Cleanup(func() { require.NoError(t, source.Close()) })
			} else {
				source = openSSTSnapshotTestStore(t, t.TempDir(), WithSSTIngestSnapshots(format == "sst"))
			}
			control := raftMetadata(t, source)
			require.NoError(t, raftEntryApplier(t, source).ApplyRaftEntry(t.Context(), 11, func(ctx context.Context) error {
				for _, key := range []string{"P", "reservation", "R/11", "J/11", "D/learner", "tombstone/member"} {
					if err := control.StageRaftControlMetadata(ctx, []byte(key), []byte("original/"+key)); err != nil {
						return err
					}
				}
				return source.ApplyMutationsRaftAt(ctx, raftEntryPut("inner", "value"), nil, 10, 10, 11)
			}))
			require.NoError(t, source.Compact(t.Context(), 20))
			snapshot, err := source.Snapshot()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, snapshot.Close()) })
			require.NoError(t, raftEntryApplier(t, source).ApplyRaftEntry(t.Context(), 12, func(ctx context.Context) error {
				return control.StageRaftControlMetadata(ctx, []byte("P"), []byte("after-snapshot"))
			}))
			var payload bytes.Buffer
			_, err = snapshot.WriteTo(&payload)
			require.NoError(t, err)
			if format == "memory" {
				require.Equal(t, mvccSnapshotVersionV8, binary.LittleEndian.Uint32(payload.Bytes()[8:12]))
			}
			var target MVCCStore
			if format == "memory" {
				target = NewMVCCStore()
				t.Cleanup(func() { require.NoError(t, target.Close()) })
			} else {
				target = openSSTSnapshotTestStore(t, t.TempDir())
			}
			require.NoError(t, target.Restore(bytes.NewReader(payload.Bytes())))
			for _, key := range []string{"P", "reservation", "R/11", "J/11", "D/learner", "tombstone/member"} {
				got, readErr := raftMetadata(t, target).ReadRaftControlMetadata(t.Context(), []byte(key))
				require.NoError(t, readErr)
				require.Equal(t, []byte("original/"+key), got)
			}
			require.Equal(t, uint64(10), target.LastCommitTS())
			if format != "memory" {
				index, present := raftEntryAppliedIndex(t, target)
				require.True(t, present)
				require.Equal(t, uint64(11), index)
			} else {
				// The portable memory codec must retain raw control rows when
				// converted to a native Pebble store as well.
				pebbleTarget := openSSTSnapshotTestStore(t, t.TempDir())
				require.NoError(t, pebbleTarget.Restore(bytes.NewReader(payload.Bytes())))
				got, readErr := pebbleTarget.ReadRaftControlMetadata(t.Context(), []byte("D/learner"))
				require.NoError(t, readErr)
				require.Equal(t, []byte("original/D/learner"), got)
				index, present := raftEntryAppliedIndex(t, pebbleTarget)
				require.True(t, present)
				require.Equal(t, uint64(11), index)
			}
			external, ok := target.(ExternalSnapshotRestorer)
			require.True(t, ok)
			require.ErrorIs(t, external.RestoreExternal(t.Context(), bytes.NewReader(payload.Bytes())), ErrExternalSnapshotControlState)
			got, readErr := raftMetadata(t, target).ReadRaftControlMetadata(t.Context(), []byte("P"))
			require.NoError(t, readErr)
			require.Equal(t, []byte("original/P"), got, "rejected external restore must not swap the live store")
		})
	}
}

func TestRaftControlMetadataEncryptedSnapshotAndReopen(t *testing.T) {
	t.Parallel()
	fixture := newEncryptedStoreFixture(t, 1)
	api := raftMetadata(t, fixture.mvcc)
	value := []byte("protected control payload not stored in plaintext")
	require.NoError(t, raftEntryApplier(t, fixture.mvcc).ApplyRaftEntry(t.Context(), 7, func(ctx context.Context) error {
		return api.StageRaftControlMetadata(ctx, []byte("P"), value)
	}))
	physical, err := raftControlKey([]byte("P"))
	require.NoError(t, err)
	stored, closer, err := pebbleStoreApplied(t, fixture.mvcc).db.Get(physical)
	require.NoError(t, err)
	require.NotContains(t, string(stored), string(value))
	require.NoError(t, closer.Close())
	snapshot, err := fixture.mvcc.Snapshot()
	require.NoError(t, err)
	var payload bytes.Buffer
	_, err = snapshot.WriteTo(&payload)
	require.NoError(t, err)
	require.NoError(t, snapshot.Close())
	fixture.closeIfOpen(t)
	fixture.reopen(t)
	got, err := raftMetadata(t, fixture.mvcc).ReadRaftControlMetadata(t.Context(), []byte("P"))
	require.NoError(t, err)
	require.Equal(t, value, got)
	require.NoError(t, fixture.mvcc.Restore(bytes.NewReader(payload.Bytes())))
	got, err = raftMetadata(t, fixture.mvcc).ReadRaftControlMetadata(t.Context(), []byte("P"))
	require.NoError(t, err)
	require.Equal(t, value, got)
	require.Zero(t, fixture.mvcc.LastCommitTS())
}

func TestRaftControlSnapshotBoundsAndCanonicalKeys(t *testing.T) {
	t.Parallel()
	var payload bytes.Buffer
	require.NoError(t, binary.Write(&payload, binary.LittleEndian, uint64(1)))
	require.NoError(t, binary.Write(&payload, binary.LittleEndian, uint64(1)))
	require.NoError(t, binary.Write(&payload, binary.LittleEndian, ^uint64(0)))
	_, _, err := readRaftControlSnapshot(&payload, mvccSnapshotVersionV8)
	require.Error(t, err)
	payload.Reset()
	require.NoError(t, binary.Write(&payload, binary.LittleEndian, uint64(1)))
	require.NoError(t, binary.Write(&payload, binary.LittleEndian, uint64(2)))
	for range 2 {
		require.NoError(t, writeMVCCSnapshotBytes(&payload, []byte("P")))
		require.NoError(t, writeMVCCSnapshotBytes(&payload, []byte("value")))
	}
	_, _, err = readRaftControlSnapshot(&payload, mvccSnapshotVersionV8)
	require.Error(t, err)
}

func TestRaftControlMemorySnapshotTracksLaterInnerIndex(t *testing.T) {
	t.Parallel()
	s := NewMVCCStore()
	defer s.Close()
	require.NoError(t, raftEntryApplier(t, s).ApplyRaftEntry(t.Context(), 7, func(ctx context.Context) error {
		return raftMetadata(t, s).StageRaftControlMetadata(ctx, []byte("P"), []byte("protected"))
	}))
	require.NoError(t, raftEntryApplier(t, s).ApplyRaftEntry(t.Context(), 8, func(ctx context.Context) error {
		return s.ApplyMutationsRaftAt(ctx, nil, nil, 10, 10, 8)
	}))
	snapshot, err := s.Snapshot()
	require.NoError(t, err)
	defer snapshot.Close()
	var payload bytes.Buffer
	_, err = snapshot.WriteTo(&payload)
	require.NoError(t, err)
	target := openSSTSnapshotTestStore(t, t.TempDir())
	require.NoError(t, target.Restore(&payload))
	index, present := raftEntryAppliedIndex(t, target)
	require.True(t, present)
	require.Equal(t, uint64(8), index)
	require.Equal(t, uint64(10), target.LastCommitTS())
}

func TestNativeControlSSTPreservesAppliedMarker(t *testing.T) {
	src := openSSTSnapshotTestStore(t, t.TempDir(), WithSSTIngestSnapshots(true))
	require.NoError(t, src.ApplyRaftEntry(t.Context(), 11, func(ctx context.Context) error {
		return src.StageRaftControlMetadata(ctx, []byte("R/11"), []byte("receipt"))
	}))
	image, snap := snapshotBytesForTest(t, src)
	require.NoError(t, snap.Close())
	require.True(t, bytes.HasPrefix(image, pebbleSSTIngestSnapshotMagic[:]))

	dir := t.TempDir()
	dst := openSSTSnapshotTestStore(t, dir)
	require.NoError(t, dst.RestoreRaftControlSnapshot(t.Context(), bytes.NewReader(image), func(applied uint64, read func([]byte) ([]byte, error)) error {
		require.EqualValues(t, 11, applied)
		value, err := read([]byte("R/11"))
		require.NoError(t, err)
		require.Equal(t, []byte("receipt"), value)
		return nil
	}))
	require.NoError(t, dst.Close())
	reopened := openSSTSnapshotTestStore(t, dir)
	applied, present := raftEntryAppliedIndex(t, reopened)
	require.True(t, present)
	require.EqualValues(t, 11, applied)
	value, err := reopened.ReadRaftControlMetadata(t.Context(), []byte("R/11"))
	require.NoError(t, err)
	require.Equal(t, []byte("receipt"), value)
}

func TestControlSSTRejectsManifestMarkerMismatch(t *testing.T) {
	src := openSSTSnapshotTestStore(t, t.TempDir(), WithSSTIngestSnapshots(true))
	require.NoError(t, src.SetDurableAppliedIndex(11))
	snap, err := src.Snapshot()
	require.NoError(t, err)
	sst, ok := snap.(*pebbleSSTIngestSnapshot)
	require.True(t, ok)
	sst.metadata.AppliedIndex = 12 // SST checkpoint still contains marker 11.
	var image bytes.Buffer
	_, err = snap.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	require.True(t, bytes.HasPrefix(image.Bytes(), pebbleSSTIngestSnapshotMagic[:]))

	dst := openSSTSnapshotTestStore(t, t.TempDir())
	require.NoError(t, dst.SetDurableAppliedIndex(4))
	err = dst.RestoreRaftControlSnapshot(t.Context(), &image, func(uint64, func([]byte) ([]byte, error)) error {
		t.Error("inconsistent SST reached the control validator")
		return nil
	})
	require.Error(t, err)
	applied, present := raftEntryAppliedIndex(t, dst)
	require.True(t, present)
	require.EqualValues(t, 4, applied)
}

func TestRaftControlSnapshotSupportedMigrationFloors(t *testing.T) {
	cluster := raftbootstrap.UUID{1}
	policyKey := string(binary.BigEndian.AppendUint64(append([]byte("P/"), cluster[:]...), 1))
	policy, err := raftbootstrap.InitialActivationPolicy(raftbootstrap.BaselineContext{
		Identity: raftbootstrap.Identity{Cluster: cluster, Group: 1},
		Minimum:  raftbootstrap.Versions{Entry: 1, Snapshot: 1, Session: 1},
		Configuration: raftbootstrap.Configuration{Index: 1,
			State:   raftbootstrap.ConfState{Voters: []uint64{1}},
			Members: []raftbootstrap.Member{{ID: 1, Address: "node:9000", PublicKeyDigest: sha256.Sum256([]byte("key"))}},
		},
	}, 2)
	require.NoError(t, err)
	for _, version := range []uint32{1, 2, 3} {
		policy.Version = version
		body, err := raftbootstrap.MarshalPolicyRecord(policy)
		require.NoError(t, err)
		records := map[string][]byte{policyKey: body, "migration-version-identity": {byte(version)}}
		var image bytes.Buffer
		require.NoError(t, writeRaftControlSnapshot(&image, records, 2))
		got, index, err := readRaftControlSnapshot(&image, mvccSnapshotVersionV8)
		require.NoError(t, err)
		require.EqualValues(t, 2, index)
		require.Equal(t, records, got)
	}
}

func TestSnapshotRestoreRejectsMigrationV4Floor(t *testing.T) {
	// A future policy frame with a valid checksum and its own identity-scoped key.
	frame := binary.BigEndian.AppendUint32([]byte("EKVBP001"), 4)
	frame = binary.BigEndian.AppendUint32(frame, 0)
	checksum := sha256.Sum256(frame)
	for _, tc := range []struct {
		name, key string
		value     []byte
		wantErr   string
	}{
		{"marker", "migration-version-identity", []byte{4}, "reader/apply floor"},
		{"policy", "P/" + string(make([]byte, 24)), append(frame, checksum[:]...), "reader/apply policy floor"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stage := func(st MVCCStore, index uint64) error {
				return raftEntryApplier(t, st).ApplyRaftEntry(t.Context(), index, func(ctx context.Context) error {
					return raftMetadata(t, st).StageRaftControlMetadata(ctx, []byte(tc.key), tc.value)
				})
			}
			unexpectedPublish := func() error {
				t.Error("published incompatible recovery source")
				return nil
			}
			checkPredecessor := func(st MVCCStore) {
				t.Helper()
				got, err := st.GetAt(t.Context(), []byte("old"), 1)
				require.NoError(t, err)
				require.Equal(t, []byte("live"), got)
				_, err = raftMetadata(t, st).ReadRaftControlMetadata(t.Context(), []byte(tc.key))
				require.ErrorIs(t, err, ErrKeyNotFound)
			}
			t.Run("memory", func(t *testing.T) {
				source := externalTestMemory(t)
				defer source.Close()
				require.NoError(t, stage(source, 1))
				// Model a V8 producer that treats these control rows as opaque.
				image, err := os.CreateTemp(t.TempDir(), "v8-snapshot")
				require.NoError(t, err)
				defer image.Close()
				offset, err := writeMVCCSnapshotHeader(image, mvccSnapshotVersionV8)
				require.NoError(t, err)
				sum, err := source.writeSnapshotBodyLocked(image, mvccSnapshotVersionV8)
				require.NoError(t, err)
				require.NoError(t, finalizeMVCCSnapshotFile(image, offset, sum))
				target, ok := NewMVCCStore().(*mvccStore)
				require.True(t, ok)
				defer target.Close()
				require.NoError(t, target.PutAt(t.Context(), []byte("old"), []byte("live"), 1, 0))
				err = target.RestoreWithRaftSnapshotCommit(image, unexpectedPublish)
				require.ErrorContains(t, err, tc.wantErr)
				checkPredecessor(target)
			})
			t.Run("unindexed-encrypted", func(t *testing.T) {
				fixture := newEncryptedStoreFixture(t, 1)
				require.NoError(t, stage(fixture.mvcc, 1))
				image, snap := snapshotBytesForTest(t, pebbleStoreApplied(t, fixture.mvcc))
				require.NoError(t, snap.Close())
				target := openTestMemComparableStore(t, pebbleLegacyKeys, WithEncryption(fixture.cipher,
					encryption.NewDeterministicNonceFactory(2, 2), func() (uint32, bool) { return 1, true }))
				require.NoError(t, target.PutAt(t.Context(), []byte("old"), []byte("live"), 1, 0))
				err := target.RestoreWithRaftSnapshotCommit(bytes.NewReader(image), unexpectedPublish)
				require.ErrorContains(t, err, tc.wantErr)
				err = target.RestoreRaftControlSnapshot(t.Context(), bytes.NewReader(image), func(uint64, func([]byte) ([]byte, error)) error {
					t.Error("exposed incompatible control records")
					return nil
				})
				require.ErrorContains(t, err, tc.wantErr)
				checkPredecessor(target)
			})
			t.Run("candidate-tail", func(t *testing.T) {
				target := openTestMemComparableStore(t, pebbleMemComparableKeys)
				image, snap := snapshotBytesForTest(t, target)
				require.NoError(t, snap.Close())
				require.NoError(t, target.PutAt(t.Context(), []byte("old"), []byte("live"), 1, 0))
				replayed := false
				err := target.RestoreRaftSnapshotCandidateTail(bytes.NewReader(image), 1, 2, []byte("candidate"), func(candidate MVCCStore) error {
					replayed = true
					return stage(candidate, 2)
				}, unexpectedPublish)
				require.True(t, replayed, "tail not reached: %v", err)
				require.ErrorContains(t, err, tc.wantErr)
				checkPredecessor(target)
			})
		})
	}
}
