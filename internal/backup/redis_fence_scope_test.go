package backup

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRedisConflictFencesAreOutsideLogicalBackup(t *testing.T) {
	for _, kind := range []string{"hash", "set", "list", "zset"} {
		key := []byte("!redis|txn-wide-" + kind + "|example")
		_, included, err := ScopeForKey(key)
		require.NoError(t, err)
		require.False(t, included)
		_, known := AdapterForKey(key)
		require.False(t, known)
	}
}
