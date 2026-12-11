package raftbootstrap

import (
	"bytes"
	"crypto"
	"crypto/sha256"
	"crypto/x509"
	"io"

	"github.com/cockroachdb/errors"
)

// KVCheckpointCut describes an independently verified committed prefix.
// ConfigurationIndex is the last applied configuration change at CutIndex.
type KVCheckpointCut struct {
	Identity           Identity
	VerifiedBaseID     Digest
	CutIndex, SlotTerm uint64
	ConfigurationIndex uint64
	ConfState          ConfState
}

// KVCheckpointStatement commits to the complete inner KV envelope and body.
// SourceKeyID is SHA-256 of the source member's canonical SPKI DER.
type KVCheckpointStatement struct {
	KVCheckpointCut
	SourceMemberID uint64
	SourceKeyID    Digest
	PayloadLength  int64
	PayloadSHA256  Digest
}

// KVCheckpointProof carries the exact canonical statement bytes and their
// detached member signature. Trust anchors stay with the verifier.
type KVCheckpointProof struct {
	Statement []byte
	Signature []byte
}

// SignKVCheckpoint signs only after the caller has exported an immutable
// verified capture at cut. Supply its complete stream and exact byte length.
func SignKVCheckpoint(cut KVCheckpointCut, source Member, signer crypto.Signer, payload io.Reader, size int64) (KVCheckpointProof, error) {
	if signer == nil {
		return KVCheckpointProof{}, ErrInvalid
	}
	der, err := x509.MarshalPKIXPublicKey(signer.Public())
	if err != nil {
		return KVCheckpointProof{}, ErrInvalid
	}
	key, err := kvCheckpointSourceKey(source, der)
	if err != nil {
		return KVCheckpointProof{}, err
	}
	statement := KVCheckpointStatement{KVCheckpointCut: cut, SourceMemberID: source.ID, SourceKeyID: source.PublicKeyDigest, PayloadLength: size}
	message, err := statement.marshalPrefix()
	if err != nil {
		return KVCheckpointProof{}, err
	}
	digest, err := kvCheckpointPayloadDigest(payload, size)
	if err != nil {
		return KVCheckpointProof{}, err
	}
	message = append(message, digest[:]...)
	signature, err := signBaselineMessage(signer, message)
	if err != nil {
		return KVCheckpointProof{}, err
	}
	if len(signature) == 0 || len(signature) > baselineSignatureLimit {
		return KVCheckpointProof{}, ErrInvalid
	}
	if err := verifyBaselineSignature(key, message, signature); err != nil {
		return KVCheckpointProof{}, err
	}
	return KVCheckpointProof{Statement: message, Signature: signature}, nil
}

func (p KVCheckpointProof) validSize() bool {
	return len(p.Statement) >= sha256.Size && len(p.Statement) <= MaxFileSize &&
		len(p.Signature) > 0 && len(p.Signature) <= baselineSignatureLimit
}

// VerifyKVCheckpoint requires the receiver's independently established cut,
// member authorized to attest that cut, and provisioned SPKI DER. size is
// the locally measured length of the bounded payload stage. The reader must
// cover exactly the same immutable bytes that the receiver will install.
func VerifyKVCheckpoint(proof KVCheckpointProof, expected KVCheckpointCut, source Member, publicKeyDER []byte, payload io.Reader, size int64) error {
	if !proof.validSize() {
		return ErrInvalid
	}
	key, err := kvCheckpointSourceKey(source, publicKeyDER)
	if err != nil {
		return err
	}
	statement := KVCheckpointStatement{KVCheckpointCut: expected, SourceMemberID: source.ID, SourceKeyID: source.PublicKeyDigest, PayloadLength: size}
	prefix, err := statement.marshalPrefix()
	if err != nil {
		return err
	}
	// Byte equality checks every metadata field and its canonical encoding
	// without allocating from any sender-controlled count.
	end := len(proof.Statement) - sha256.Size
	if !bytes.Equal(prefix, proof.Statement[:end]) {
		return ErrInconsistent
	}
	if err := verifyBaselineSignature(key, proof.Statement, proof.Signature); err != nil {
		return err
	}
	var signedDigest Digest
	copy(signedDigest[:], proof.Statement[end:])
	digest, err := kvCheckpointPayloadDigest(payload, size)
	if err != nil {
		return err
	}
	if digest != signedDigest {
		return ErrInconsistent
	}
	return nil
}

func kvCheckpointSourceKey(member Member, der []byte) (crypto.PublicKey, error) {
	if len(der) == 0 || len(der) > baselineKeyLimit || sha256.Sum256(der) != member.PublicKeyDigest {
		return nil, ErrInvalid
	}
	key, err := x509.ParsePKIXPublicKey(der)
	if err != nil {
		return nil, ErrInvalid
	}
	canonical, err := x509.MarshalPKIXPublicKey(key)
	if err != nil || !bytes.Equal(canonical, der) {
		return nil, ErrInvalid
	}
	return key, nil
}

// The caller has already checked size is positive. Probe for EOF so a valid
// prefix of a larger stage cannot authorize its trailing bytes.
func kvCheckpointPayloadDigest(payload io.Reader, size int64) (Digest, error) {
	if payload == nil {
		return Digest{}, ErrInvalid
	}
	hash := sha256.New()
	n, err := io.Copy(hash, io.LimitReader(payload, size))
	if err != nil {
		return Digest{}, errors.Wrap(err, "hash KV checkpoint payload")
	}
	if n != size {
		return Digest{}, ErrInconsistent
	}
	extra, err := io.Copy(io.Discard, io.LimitReader(payload, 1))
	if err != nil {
		return Digest{}, errors.Wrap(err, "check KV checkpoint payload end")
	}
	if extra != 0 {
		return Digest{}, ErrInconsistent
	}
	var digest Digest
	hash.Sum(digest[:0])
	return digest, nil
}
