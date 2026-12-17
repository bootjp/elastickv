package distribution

import (
	"crypto/sha256"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestV4ReadyKeyAndEncoding(t *testing.T) {
	key := CatalogV4ReadyKey(1)
	require.True(t, IsCatalogV4PrepareKey(key))
	require.NotEqual(t, CatalogV4PrepareKey(1), key)
	require.NotEqual(t, CatalogV4ReadyKey(2), key)

	raw := []byte{1, '{', '}'}
	hash := sha256.Sum256(raw)
	digest := [32]byte{1, 2, 3}
	value := encodeV4Ready(raw, digest)
	require.Len(t, value, 1+len(hash)+len(digest))
	require.Equal(t, byte(1), value[0])
	require.Equal(t, hash[:], value[1:1+len(hash)])
	require.Equal(t, digest[:], value[1+len(hash):])
}
