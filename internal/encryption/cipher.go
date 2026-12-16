package encryption

import (
	"crypto/cipher"

	"github.com/cockroachdb/errors"
)

// Cipher is the AES-256-GCM primitive over a Keystore.
//
// Cipher does NOT compose AAD — callers in store/ (§4.1 AAD) and
// internal/raftengine/etcd/ (§4.2 AAD) supply the full AAD bytes. This
// keeps the cipher narrow and lets each layer choose the right AAD
// without baking storage/raft assumptions into the foundation package.
//
// AES key expansion and GCM initialization happen once per DEK at
// Keystore.Set time; the hot path only needs an atomic.Pointer load
// and a Seal/Open call.
//
// The zero value is NOT safe to use: Encrypt/Decrypt return
// ErrNilKeystore for a zero-value or nil Cipher rather than nil-deref
// panicking. Always construct via NewCipher.
type Cipher struct {
	keystore *Keystore
}

// NewCipher returns a Cipher backed by ks.
//
// Returns ErrNilKeystore if ks is nil. Catching this at construction
// time turns a wiring mistake into a typed error during process
// startup or DEK rotation, rather than a nil-deref panic on the first
// Encrypt/Decrypt — important for the dynamic dependency-wiring paths
// where the encryption stack may be re-initialised after a sidecar
// resync (§5.5) or rotation (§5.2).
func NewCipher(ks *Keystore) (*Cipher, error) {
	if ks == nil {
		return nil, errors.WithStack(ErrNilKeystore)
	}
	return &Cipher{keystore: ks}, nil
}

// Encrypt produces (ciphertext ‖ tag) for plaintext under the DEK
// identified by keyID and the supplied nonce. aad is treated verbatim.
//
// Constraints:
//   - keyID must not be ReservedKeyID; otherwise ErrReservedKeyID.
//   - nonce must be NonceSize bytes; otherwise ErrBadNonceSize.
//   - keyID must be present in the Keystore; otherwise ErrUnknownKeyID.
//
// CRITICAL: callers MUST NOT reuse the same (keyID, nonce) pair with
// any two distinct plaintexts. Nonce reuse under AES-GCM is
// catastrophic: it leaks the XOR of the two plaintexts and enables
// authentication-key recovery. The §4.1 storage-layer integration
// uses the nonce construction (node_id ‖ local_epoch ‖ write_count)
// to guarantee uniqueness by construction; do not substitute a
// different nonce scheme in that layer without a corresponding
// uniqueness proof. (For tests / benchmarks, fresh crypto/rand
// nonces are perfectly safe.)
//
// The returned slice has length len(plaintext) + TagSize. It is
// freshly allocated; the caller may retain it indefinitely.
func (c *Cipher) Encrypt(plaintext, aad []byte, keyID uint32, nonce []byte) ([]byte, error) {
	aead, err := c.aeadFor(keyID, nonce)
	if err != nil {
		return nil, err
	}
	return aead.Seal(nil, nonce, plaintext, aad), nil
}

// SealEnvelope returns prefix || envelope in a single owned allocation.
// The caller supplies the header fields (not Body), the complete AAD and
// a fresh nonce under the same uniqueness contract as Encrypt.
func (c *Cipher) SealEnvelope(header Envelope, prefix, plaintext, aad []byte) ([]byte, error) {
	if header.Body != nil {
		return nil, errors.New("seal envelope: unexpected body")
	}
	if err := validateEnvelopeVersionFlag(header.Version, header.Flag); err != nil {
		return nil, err
	}
	aead, err := c.aeadFor(header.KeyID, header.Nonce[:])
	if err != nil {
		return nil, err
	}
	n := len(prefix) + HeaderSize
	out := make([]byte, n, n+len(plaintext)+aead.Overhead())
	copy(out, prefix)
	header.writeHeader(out[len(prefix):])
	return aead.Seal(out, header.Nonce[:], plaintext, aad), nil
}

// Decrypt verifies and decrypts (ciphertext ‖ tag) using the DEK
// identified by keyID, the supplied nonce, and the same aad bytes that
// were passed to Encrypt.
//
// On GCM tag mismatch, Decrypt returns an error wrapping ErrIntegrity.
// Per §4.1, callers MUST treat this as a typed read error and never
// silently zero or retry. The original Open error is attached as a
// secondary cause for diagnostic logging.
func (c *Cipher) Decrypt(ciphertextAndTag, aad []byte, keyID uint32, nonce []byte) ([]byte, error) {
	aead, err := c.aeadFor(keyID, nonce)
	if err != nil {
		return nil, err
	}
	plaintext, err := aead.Open(nil, nonce, ciphertextAndTag, aad)
	if err != nil {
		// Wrap ErrIntegrity (the typed error callers match via errors.Is)
		// and attach the original GCM Open error as a secondary cause for
		// diagnostic logging. Per §4.1, callers MUST treat this as a
		// typed read error and never silently zero or retry.
		return nil, errors.Wrap(
			errors.WithSecondaryError(ErrIntegrity, err),
			"encryption: aead.Open",
		)
	}
	return plaintext, nil
}

// LoadedKeyIDs returns the sorted list of key_ids currently loaded in
// the underlying keystore. Used by the storage layer's rebadge guard
// to trial-decrypt a cleartext-labelled body against every candidate
// DEK — rotation leaves multiple DEKs active at once, and the
// on-disk envelope's key_id field can be rewritten by an attacker,
// so the guard must iterate rather than trust it.
//
// Returns nil for a nil receiver or zero-value Cipher; callers
// MUST NOT treat that as "no keys" without considering the
// surrounding context.
func (c *Cipher) LoadedKeyIDs() []uint32 {
	if c == nil || c.keystore == nil {
		return nil
	}
	return c.keystore.IDs()
}

// aeadFor validates keyID and nonce length, then returns the
// pre-initialized AEAD from the keystore. The hot path here is a single
// atomic.Pointer load + a map lookup; AES key expansion happened once
// at Keystore.Set time.
//
// A nil receiver or zero-value Cipher (i.e. c.keystore == nil) is
// rejected with ErrNilKeystore so a caller that bypasses NewCipher and
// uses var c encryption.Cipher gets a typed error instead of a
// nil-deref panic on the first Encrypt/Decrypt.
func (c *Cipher) aeadFor(keyID uint32, nonce []byte) (cipher.AEAD, error) {
	if c == nil || c.keystore == nil {
		return nil, errors.WithStack(ErrNilKeystore)
	}
	if keyID == ReservedKeyID {
		return nil, errors.WithStack(ErrReservedKeyID)
	}
	if len(nonce) != NonceSize {
		return nil, errors.Wrapf(ErrBadNonceSize, "got %d bytes, want %d", len(nonce), NonceSize)
	}
	aead, ok := c.keystore.AEAD(keyID)
	if !ok {
		return nil, errors.Wrapf(ErrUnknownKeyID, "key_id=%d", keyID)
	}
	return aead, nil
}
