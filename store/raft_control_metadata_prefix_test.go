package store

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestRaftControlMetadataPrefixVisibility(t *testing.T) {
	stores := absenceTestStores(t)
	stores["pebble-v2"] = func(t *testing.T) MVCCStore { return openTestMemComparableStore(t, pebbleMemComparableKeys) }
	for name, factory := range stores {
		t.Run(name, func(t *testing.T) {
			s := factory(t)
			meta := raftMetadata(t, s)
			reader, ok := s.(interface {
				HasRaftControlMetadataPrefix(context.Context, []byte) (bool, error)
			})
			require.True(t, ok)
			check := func(ctx context.Context, prefix string, want bool) {
				t.Helper()
				found, err := reader.HasRaftControlMetadataPrefix(ctx, []byte(prefix))
				require.NoError(t, err)
				require.Equal(t, want, found, "prefix %x", prefix)
			}
			const prefix = "R/\x00\xff"
			check(t.Context(), prefix, false)
			apply := raftEntryApplier(t, s).ApplyRaftEntry
			require.NoError(t, apply(t.Context(), 1, func(ctx context.Context) error {
				for _, key := range []string{prefix, prefix + "/1", "R/\x01"} {
					require.NoError(t, meta.StageRaftControlMetadata(ctx, []byte(key), []byte("receipt")))
				}
				check(ctx, prefix, true)
				check(t.Context(), prefix, false)
				return nil
			}))
			value, err := meta.ReadRaftControlMetadata(t.Context(), []byte(prefix+"/1"))
			require.NoError(t, err)
			require.Equal(t, []byte("receipt"), value)
			check(t.Context(), prefix, true)
			require.NoError(t, apply(t.Context(), 2, func(ctx context.Context) error {
				require.NoError(t, meta.DeleteRaftControlMetadata(ctx, []byte(prefix)))
				check(ctx, prefix, true)
				require.NoError(t, meta.DeleteRaftControlMetadata(ctx, []byte(prefix+"/1")))
				check(ctx, prefix, false)
				check(t.Context(), prefix, true)
				require.NoError(t, meta.StageRaftControlMetadata(ctx, []byte(prefix+"/2"), nil))
				check(ctx, prefix, true)
				return meta.DeleteRaftControlMetadata(ctx, []byte(prefix+"/2"))
			}))
			check(t.Context(), prefix, false)
			check(t.Context(), "R/\x01", true)
		})
	}
}

func TestRaftControlMetadataPrefixReadErrorAbortsEntry(t *testing.T) {
	for name, factory := range absenceTestStores(t) {
		t.Run(name, func(t *testing.T) {
			s := factory(t)
			meta := raftMetadata(t, s)
			reader, ok := s.(interface {
				HasRaftControlMetadataPrefix(context.Context, []byte) (bool, error)
			})
			require.True(t, ok)
			for _, tc := range []struct {
				name   string
				prefix []byte
				want   error
			}{
				{"empty", nil, ErrRaftControlKey},
				{"oversized", make([]byte, maxSnapshotKeySize-len(RaftControlMetadataPrefix)+1), ErrRaftControlKey},
				{"canceled", []byte("R/"), context.Canceled},
			} {
				t.Run(tc.name, func(t *testing.T) {
					err := raftEntryApplier(t, s).ApplyRaftEntry(t.Context(), 1, func(ctx context.Context) error {
						require.NoError(t, meta.StageRaftControlMetadata(ctx, []byte("R/1"), nil))
						canceled, cancel := context.WithCancel(ctx)
						cancel()
						found, err := reader.HasRaftControlMetadataPrefix(canceled, tc.prefix)
						require.False(t, found)
						require.ErrorIs(t, err, tc.want)
						_, err = reader.HasRaftControlMetadataPrefix(ctx, []byte("R/"))
						require.ErrorIs(t, err, tc.want)
						return nil // Even an ignored read error must abort the entry.
					})
					require.ErrorIs(t, err, tc.want)
					found, err := reader.HasRaftControlMetadataPrefix(t.Context(), []byte("R/"))
					require.NoError(t, err)
					require.False(t, found)
				})
			}
		})
	}
}

func TestRaftControlMetadataPrefixPebbleErrors(t *testing.T) {
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	s := pebbleStoreApplied(t, st)
	key, err := raftControlKey([]byte("R/1"))
	require.NoError(t, err)
	require.NoError(t, s.db.Set(key, []byte{0}, pebble.Sync))
	_, pointErr := s.ReadRaftControlMetadata(t.Context(), []byte("R/1"))
	require.Error(t, pointErr)
	err = s.ApplyRaftEntry(t.Context(), 1, func(ctx context.Context) error {
		found, err := s.HasRaftControlMetadataPrefix(ctx, []byte("R/"))
		require.False(t, found)
		require.EqualError(t, err, pointErr.Error())
		return nil
	})
	require.EqualError(t, err, pointErr.Error())

	other := pebbleStoreApplied(t, absenceTestStores(t)["pebble"](t))
	stale := &raftEntryScope{store: s, db: other.db}
	ctx := context.WithValue(t.Context(), raftEntryScopeKey{}, stale)
	found, err := s.HasRaftControlMetadataPrefix(ctx, []byte("R/"))
	require.False(t, found)
	require.ErrorIs(t, err, ErrRaftEntryStoreSwapped)
	require.ErrorIs(t, stale.failed, ErrRaftEntryStoreSwapped)

	require.NoError(t, s.Close())
	found, err = s.HasRaftControlMetadataPrefix(t.Context(), []byte("R/"))
	require.False(t, found)
	require.ErrorIs(t, err, pebble.ErrClosed)
	fence := errors.New("restore fenced")
	fenced := &pebbleStore{restoreFence: fence}
	found, err = fenced.HasRaftControlMetadataPrefix(t.Context(), []byte("R/"))
	require.False(t, found)
	require.ErrorIs(t, err, fence)
}
