//go:build unix

package store

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/bootjp/elastickv/internal/txnrecord"
	"github.com/stretchr/testify/require"
)

func TestTxnDecisionGCOwners(t *testing.T) {
	t.Parallel()
	st, err := NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	s, ok := st.(*pebbleStore)
	require.True(t, ok)
	const version = uint64(20)
	var expected []InternalRecordTombstone
	for _, commit := range []bool{true, false} {
		prefix := txnDecisionRollbackPrefix
		plain := []byte{1}
		if commit {
			prefix = txnDecisionCommitPrefix
			plain = binary.BigEndian.AppendUint64(plain, version)
		}
		for _, owner := range []txnrecord.Owner{{}, {1}} {
			key := binary.BigEndian.AppendUint64([]byte(prefix+"k"), 10+uint64(owner[0]))
			v := txnrecord.WithOwner(bytes.Clone(plain), owner)
			require.NoError(t, s.PutAt(t.Context(), key, v, version, 0))
			expected = append(expected, InternalRecordTombstone{Key: key, CommitTS: version})
			require.False(t, validTxnDecisionValue(key, append(bytes.Clone(v), 0), version, false))
			if commit {
				require.False(t, validTxnDecisionValue(key, v, version+1, false))
			}
			if owner[0] != 0 {
				clear(v[len(plain):])
				require.False(t, validTxnDecisionValue(key, v, version, false))
			}
		}
	}
	page, err := s.PlanTxnDecisionGC(t.Context(), nil, version, false)
	require.NoError(t, err)
	require.NotEmpty(t, page.Cursor)
	rollback, err := s.PlanTxnDecisionGC(t.Context(), page.Cursor, version, false)
	require.NoError(t, err)
	require.Empty(t, rollback.Cursor)
	require.ElementsMatch(t, expected, append(page.Candidates, rollback.Candidates...))
}
