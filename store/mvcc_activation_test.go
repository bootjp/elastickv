package store

import (
	"bytes"
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func TestMVCCActivationCodecProperty(t *testing.T) {
	t.Parallel()
	rapid.Check(t, func(t *rapid.T) {
		configuration := rapid.Uint64Range(1, math.MaxUint64-1).Draw(t, "configuration index")
		activation := MVCCActivation{
			Group: rapid.Uint64().Draw(t, "group"), ConfigurationIndex: configuration,
			Index: rapid.Uint64Range(configuration+1, math.MaxUint64).Draw(t, "activation index"),
			Term:  rapid.Uint64Range(1, math.MaxUint64).Draw(t, "term"),
		}
		copy(activation.Lineage[:], rapid.SliceOfN(rapid.Byte(), len(activation.Lineage), len(activation.Lineage)).Draw(t, "lineage"))
		copy(activation.EntryDigest[:], rapid.SliceOfN(rapid.Byte(), len(activation.EntryDigest), len(activation.EntryDigest)).Draw(t, "entry digest"))
		activation.Lineage[0] |= 1
		activation.EntryDigest[0] |= 1
		encoded := activation.encode()
		decoded, err := decodeMVCCActivation(encoded)
		require.NoError(t, err)
		require.Equal(t, activation, decoded)
		require.Equal(t, encoded, decoded.encode())

		cut := rapid.IntRange(0, len(encoded)-1).Draw(t, "truncation")
		_, err = decodeMVCCActivation(encoded[:cut])
		require.ErrorContains(t, err, "invalid MVCC activation record")
		_, err = decodeMVCCActivation(append([]byte{0}, encoded[1:]...))
		require.ErrorContains(t, err, "invalid MVCC activation record")
		_, err = decodeMVCCActivation(append(encoded, 0))
		require.ErrorContains(t, err, "invalid MVCC activation record")

		activation.Index = configuration
		_, err = decodeMVCCActivation(activation.encode())
		require.ErrorContains(t, err, "incomplete MVCC activation provenance")
	})
}

func TestMigrationFloorStartupAndRestore(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version byte
		wantErr bool
	}{{"adoption", 3, false}, {"route-scoped", 4, true}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			source, err := NewPebbleStore(dir)
			require.NoError(t, err)
			control := raftMetadata(t, source)
			require.NoError(t, raftEntryApplier(t, source).ApplyRaftEntry(t.Context(), 10, func(ctx context.Context) error {
				return control.StageRaftControlMetadata(ctx, []byte("migration-version-identity"), []byte{tc.version})
			}))
			snap, err := source.Snapshot()
			require.NoError(t, err)
			var image bytes.Buffer
			_, err = snap.WriteTo(&image)
			require.NoError(t, err)
			require.NoError(t, snap.Close())
			require.NoError(t, source.Close())
			reopened, err := NewPebbleStore(dir)
			if tc.wantErr {
				require.ErrorContains(t, err, "reader/apply floor")
				require.Nil(t, reopened)
			} else {
				require.NoError(t, err)
				require.NoError(t, reopened.Close())
			}

			target := openTestMemComparableStore(t, pebbleLegacyKeys)
			published := false
			err = target.RestoreWithRaftSnapshotCommitAt(bytes.NewReader(image.Bytes()), 10, func() error { published = true; return nil })
			require.Equal(t, !tc.wantErr, published)
			if tc.wantErr {
				require.ErrorContains(t, err, "reader/apply floor")
				err = target.RestoreRaftSnapshotCandidateTail(bytes.NewReader(image.Bytes()), 10, 11, []byte("candidate"), func(MVCCStore) error {
					t.Fatal("tail replay started before the candidate floor was checked")
					return nil
				}, func() error {
					t.Fatal("published incompatible candidate")
					return nil
				})
				require.ErrorContains(t, err, "reader/apply floor")
				require.ErrorContains(t, target.Restore(bytes.NewReader(image.Bytes())), "reader/apply floor")
				_, err = target.ReadRaftControlMetadata(t.Context(), []byte("migration-version-identity"))
				require.ErrorIs(t, err, ErrKeyNotFound)
			} else {
				require.NoError(t, err)
				got, err := target.ReadRaftControlMetadata(t.Context(), []byte("migration-version-identity"))
				require.NoError(t, err)
				require.Equal(t, []byte{tc.version}, got)
			}
		})
	}
}

func TestRouteScopedMigrationJobEvidence(t *testing.T) {
	for _, format := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		s := openTestMemComparableStore(t, format)
		require.ErrorIs(t, s.CheckRouteScopedMigrationJobs(t.Context(), 10, [32]byte{2}), ErrRaftControlScopeRequired)
		for _, tc := range []struct {
			state PromotionState
			want  error
		}{
			{PromotionState{Cursor: []byte("partial"), PromotedRows: 1}, ErrMVCCHistoryNotDrained},
			{PromotionState{Done: true, PromotedRows: 2}, ErrMigrationDrainEvidenceUnavailable},
		} {
			err := s.ApplyRaftEntry(t.Context(), 10, func(ctx context.Context) error {
				raw := encodeMigrationPromotionStates(map[uint64]PromotionState{7: tc.state})
				scope := s.raftEntryScopeFrom(ctx)
				if err := scope.batch.Set(s.keys.meta(migrationPromoteMetaKeyBytes), raw, nil); err != nil {
					return err
				}
				return s.CheckRouteScopedMigrationJobs(ctx, 10, [32]byte{2})
			})
			require.ErrorIs(t, err, tc.want)
		}
	}
}
