package store

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPromotionRejectsLegacyAliasSourceWithoutJob(t *testing.T) {
	check := func(t *testing.T, st MVCCStore) {
		t.Helper()
		ctx := t.Context()
		// This physical key is a base metadata key and also parses as an old
		// list delta key. Removing the later version can expose the base.
		key := LegacyListMetaDeltaKey([]byte("other-route"), 20, 1)
		target := []byte("target")
		promoter, ok := st.(MigrationPromoter)
		require.True(t, ok)
		opts := PromoteVersionsOptions{
			StartKey: key, EndKey: PrefixScanEnd(key), MaxVersions: 1,
			TargetKey: func([]byte) ([]byte, bool) {
				t.Error("alias source range reached the target mapper")
				return target, true
			},
		}
		_, err := promoter.PromoteVersions(ctx, opts)
		require.ErrorIs(t, err, ErrLegacyAliasMigration, "empty alias ranges also require authority")

		require.NoError(t, st.PutAt(ctx, key, []byte("base"), 10, 0))
		require.NoError(t, st.PutAt(ctx, key, []byte("anchor"), 20, 0))
		_, err = promoter.PromoteVersions(ctx, opts)
		require.ErrorIs(t, err, ErrLegacyAliasMigration)
		value, err := st.GetAt(ctx, key, 20)
		require.NoError(t, err)
		require.Equal(t, []byte("anchor"), value)
		_, err = st.GetAt(ctx, target, 20)
		require.ErrorIs(t, err, ErrKeyNotFound)
	}
	forEachRetirementStore(t, check)
	t.Run("memcomparable", func(t *testing.T) {
		check(t, openTestMemComparableStore(t, pebbleMemComparableKeys))
	})
}
