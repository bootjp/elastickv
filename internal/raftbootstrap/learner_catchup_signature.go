package raftbootstrap

import (
	"crypto"
	"crypto/sha256"
	"crypto/x509"
)

const learnerCatchupSignatureDomain = "elastickv/bootstrap/learner-catchup/v1\x00"

type LearnerCatchupSignature struct {
	PublicKey []byte
	Value     []byte
}

func SignLearnerCatchup(signer crypto.Signer, body []byte, pin Digest) (LearnerCatchupSignature, error) {
	if signer == nil || len(body) == 0 || len(body) > MaxFileSize {
		return LearnerCatchupSignature{}, ErrInvalid
	}
	public, err := x509.MarshalPKIXPublicKey(signer.Public())
	if err != nil || sha256.Sum256(public) != pin {
		return LearnerCatchupSignature{}, ErrInvalid
	}
	sig, err := signBaselineMessage(signer, append([]byte(learnerCatchupSignatureDomain), body...))
	return LearnerCatchupSignature{PublicKey: public, Value: sig}, err
}

func (s LearnerCatchupSignature) Verify(body []byte, pin Digest) error {
	if len(body) == 0 || len(body) > MaxFileSize || len(s.PublicKey) > baselineKeyLimit ||
		len(s.Value) > baselineSignatureLimit || sha256.Sum256(s.PublicKey) != pin {
		return ErrInvalid
	}
	key, err := x509.ParsePKIXPublicKey(s.PublicKey)
	if err != nil {
		return ErrInvalid
	}
	return verifyBaselineSignature(key, append([]byte(learnerCatchupSignatureDomain), body...), s.Value)
}
