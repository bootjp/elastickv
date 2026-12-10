package raftbootstrap

import (
	"crypto"
	"crypto/sha256"
	"crypto/x509"
)

const mvccMigrationSignatureDomain = "elastickv/bootstrap/mvcc-format-migration/v1\x00"

func SignMVCCMigrationEvidence(signer crypto.Signer, evidence []byte, pin Digest) (public, signature []byte, err error) {
	if signer == nil {
		return nil, nil, ErrInvalid
	}
	public, err = x509.MarshalPKIXPublicKey(signer.Public())
	if err != nil || sha256.Sum256(public) != pin {
		return nil, nil, ErrInvalid
	}
	signature, err = signBaselineMessage(signer, append([]byte(mvccMigrationSignatureDomain), evidence...))
	return public, signature, err
}

func VerifyMVCCMigrationEvidence(public, signature, evidence []byte, pin Digest) error {
	if sha256.Sum256(public) != pin {
		return ErrInvalid
	}
	key, err := x509.ParsePKIXPublicKey(public)
	if err != nil {
		return ErrInvalid
	}
	return verifyBaselineSignature(key, append([]byte(mvccMigrationSignatureDomain), evidence...), signature)
}
