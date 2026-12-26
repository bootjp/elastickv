package s3keys_test

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func TestChunkBlobPinKey(t *testing.T) {
	t.Parallel()
	rapid.Check(t, func(rt *rapid.T) {
		sha := [sha256.Size]byte(rapid.SliceOfN(rapid.Byte(), sha256.Size, sha256.Size).Draw(rt, "sha"))
		const width = s3keys.ChunkBlobPinNonceSize
		nonce := [width]byte(rapid.SliceOfN(rapid.Byte(), width, width).Draw(rt, "nonce"))
		key := s3keys.ChunkBlobPinKey(sha, nonce)
		got, ok := s3keys.ChunkBlobPinSHA(key)
		require.True(rt, ok)
		require.Equal(rt, sha, got)
		prefix := s3keys.ChunkBlobPinScanPrefix(sha)
		require.True(rt, bytes.HasPrefix(key, prefix))
		nonce[0] ^= 1
		next := s3keys.ChunkBlobPinKey(sha, nonce)
		require.NotEqual(rt, key, next)
		require.True(rt, bytes.HasPrefix(next, prefix))
		sha[0] ^= 1
		require.False(rt, bytes.HasPrefix(s3keys.ChunkBlobPinKey(sha, nonce), prefix))
		require.False(rt, s3keys.ValidChunkBlobPinKey(key[:len(key)-1]))
		require.False(rt, s3keys.ValidChunkBlobPinKey(append(key, '0')))
		key[rapid.IntRange(0, len(key)-1).Draw(rt, "position")] = '?'
		require.False(rt, s3keys.ValidChunkBlobPinKey(key))
	})
}

func TestChunkBlobPinKeyMalformed(t *testing.T) {
	t.Parallel()
	sha := sha256.Sum256([]byte("chunk"))
	key := s3keys.ChunkBlobPinKey(sha, [s3keys.ChunkBlobPinNonceSize]byte{0xaf})
	for _, pos := range []int{0, len(s3keys.ChunkBlobPinPrefix), len(s3keys.ChunkBlobPinScanPrefix(sha)) - 1, len(key) - 1} {
		damaged := bytes.Clone(key)
		damaged[pos] = 'z'
		require.False(t, s3keys.ValidChunkBlobPinKey(damaged))
	}
	start := len(s3keys.ChunkBlobPinScanPrefix(sha))
	key[start] = 'A'
	require.False(t, s3keys.ValidChunkBlobPinKey(key))
}
