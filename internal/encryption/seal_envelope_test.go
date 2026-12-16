package encryption_test

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/encryptiontest"
	"github.com/stretchr/testify/require"
)

func TestSealEnvelope(t *testing.T) {
	c := encryptiontest.NewCipher(t, testKeyID)
	for _, h := range []encryption.Envelope{
		{Version: encryption.EnvelopeVersionV1, KeyID: testKeyID},
		{Version: encryption.EnvelopeVersionV2, Flag: encryption.FlagCompressed, KeyID: testKeyID},
	} {
		copy(h.Nonce[:], newRandomNonce(t))
		prefix := []byte("version-header")
		aad := []byte("bound-header-and-key")
		data := bytes.Repeat([]byte("data"), 1024)
		raw, err := c.SealEnvelope(h, prefix, data, aad)
		require.NoError(t, err)
		require.Equal(t, prefix, raw[:len(prefix)])
		decoded, err := encryption.DecodeEnvelope(raw[len(prefix):])
		require.NoError(t, err)
		plain, err := c.Decrypt(decoded.Body, aad, decoded.KeyID, decoded.Nonce[:])
		require.NoError(t, err)
		require.Equal(t, data, plain)
		h.Body = decoded.Body
		old, err := h.Encode()
		require.NoError(t, err)
		require.Equal(t, old, raw[len(prefix):])
		clear(prefix)
		clear(data)
		require.Equal(t, "version-header", string(raw[:len(prefix)]))
		require.Equal(t, old, raw[len(prefix):])
	}
}

func BenchmarkSealStorageValue(b *testing.B) {
	data := make([]byte, 64<<20)
	prefix := make([]byte, 9)
	aad := []byte("bound-header-and-key")
	for _, name := range []string{"separate", "combined"} {
		b.Run(name, func(b *testing.B) {
			c := encryptiontest.NewCipher(b, testKeyID)
			h := encryption.Envelope{Version: encryption.EnvelopeVersionV1, KeyID: testKeyID}
			b.ReportAllocs()
			b.SetBytes(int64(len(data)))
			b.ResetTimer()
			for i := range b.N {
				binary.BigEndian.PutUint64(h.Nonce[:8], uint64(i))
				if name == "combined" {
					if _, err := c.SealEnvelope(h, prefix, data, aad); err != nil {
						b.Fatal(err)
					}
					continue
				}
				body, err := c.Encrypt(data, aad, h.KeyID, h.Nonce[:])
				if err != nil {
					b.Fatal(err)
				}
				h.Body = body
				raw, err := h.Encode()
				if err != nil {
					b.Fatal(err)
				}
				value := make([]byte, len(prefix)+len(raw))
				copy(value, prefix)
				copy(value[len(prefix):], raw)
			}
		})
	}
}
