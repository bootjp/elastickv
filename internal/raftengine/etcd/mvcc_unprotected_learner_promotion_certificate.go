package etcd

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
)

const (
	mvccPromotionCertificateDomain         = "elastickv/mvcc/unprotected-learner-promotion\x00"
	mvccPromotionCertificateVersion uint16 = 1
)

var errMVCCPromotionCertificate = errors.New("invalid MVCC unprotected learner promotion certificate")

// MVCCPromotionParticipant identifies a pinned peer and its participation in
// the predecessor configuration. A bootstrap voter may have zero Participation.
type MVCCPromotionParticipant struct {
	ID            uint64
	PublicKey     [ed25519.PublicKeySize]byte
	Participation [sha256.Size]byte
}

// MVCCUnprotectedLearnerPromotion is the statement signed by the issuer.
type MVCCUnprotectedLearnerPromotion struct {
	Group                   uint64
	Lineage                 [16]byte
	Issuer, Candidate       MVCCPromotionParticipant
	LearnerAdd              raftengine.AppliedEntryIdentity
	PredecessorConfigIndex  uint64
	PredecessorConfigDigest [sha256.Size]byte
	Promotion               raftengine.AppliedEntryIdentity
	SuccessorConfigDigest   [sha256.Size]byte
}

// MVCCUnprotectedLearnerPromotionTrust supplies the expected transition from
// independently validated Raft and enrollment state, including both key pins.
// IssuerWasVoter must come from the trusted predecessor configuration.
type MVCCUnprotectedLearnerPromotionTrust struct {
	Expected       MVCCUnprotectedLearnerPromotion
	IssuerWasVoter bool
}

// V1 wire format is the domain prefix, this fixed-width body in field order
// (big-endian integers), and a 64-byte Ed25519 signature over prefix and body.
type mvccPromotionCertificateV1 struct {
	Version   uint16
	Statement MVCCUnprotectedLearnerPromotion
}

var mvccPromotionCertificateSignedSize = len(mvccPromotionCertificateDomain) + binary.Size(mvccPromotionCertificateV1{})

// SignMVCCUnprotectedLearnerPromotionCertificate encodes and signs a statement
// with the issuer's pinned key. The caller must first validate the committed
// transition and the issuer's voter authorization.
func SignMVCCUnprotectedLearnerPromotionCertificate(statement MVCCUnprotectedLearnerPromotion, key ed25519.PrivateKey) ([]byte, error) {
	if err := statement.validate(); err != nil {
		return nil, err
	}
	if len(key) != ed25519.PrivateKeySize || !bytes.Equal(key[ed25519.SeedSize:], statement.Issuer.PublicKey[:]) {
		return nil, errors.Wrap(errMVCCPromotionCertificate, "wrong issuer signing key")
	}
	if !ed25519.NewKeyFromSeed(key[:ed25519.SeedSize]).Equal(key) {
		return nil, errors.Wrap(errMVCCPromotionCertificate, "inconsistent issuer signing key")
	}
	body := mvccPromotionCertificateV1{Version: mvccPromotionCertificateVersion, Statement: statement}
	signed, err := binary.Append([]byte(mvccPromotionCertificateDomain), binary.BigEndian, body)
	if err != nil {
		return nil, errors.Wrap(err, "encode MVCC promotion certificate")
	}
	return append(signed, ed25519.Sign(key, signed)...), nil
}

// ParseMVCCUnprotectedLearnerPromotionCertificate decodes untrusted hints for
// locating local verification state. The decoded statement is unauthenticated.
func ParseMVCCUnprotectedLearnerPromotionCertificate(wire []byte) (MVCCUnprotectedLearnerPromotion, error) {
	if len(wire) != mvccPromotionCertificateSignedSize+ed25519.SignatureSize ||
		!bytes.HasPrefix(wire, []byte(mvccPromotionCertificateDomain)) {
		return MVCCUnprotectedLearnerPromotion{}, errors.Wrap(errMVCCPromotionCertificate, "invalid wire frame")
	}
	var body mvccPromotionCertificateV1
	if _, err := binary.Decode(wire[len(mvccPromotionCertificateDomain):mvccPromotionCertificateSignedSize], binary.BigEndian, &body); err != nil {
		return MVCCUnprotectedLearnerPromotion{}, errors.Wrap(errMVCCPromotionCertificate, "invalid wire body")
	}
	if body.Version != mvccPromotionCertificateVersion {
		return MVCCUnprotectedLearnerPromotion{}, errors.Wrap(errMVCCPromotionCertificate, "unsupported version")
	}
	if err := body.Statement.validate(); err != nil {
		return MVCCUnprotectedLearnerPromotion{}, err
	}
	return body.Statement, nil
}

// VerifyMVCCUnprotectedLearnerPromotionCertificate authenticates the exact
// expected transition against the prior voter and current enrollment. The
// caller remains responsible for deciding whether any Raft message is admissible.
func VerifyMVCCUnprotectedLearnerPromotionCertificate(wire []byte, trust MVCCUnprotectedLearnerPromotionTrust) error {
	statement, err := ParseMVCCUnprotectedLearnerPromotionCertificate(wire)
	if err != nil {
		return err
	}
	if !trust.IssuerWasVoter || statement != trust.Expected {
		return errors.Wrap(errMVCCPromotionCertificate, "does not match trusted voter and transition")
	}
	key := ed25519.PublicKey(trust.Expected.Issuer.PublicKey[:])
	if !ed25519.Verify(key, wire[:mvccPromotionCertificateSignedSize], wire[mvccPromotionCertificateSignedSize:]) {
		return errors.Wrap(errMVCCPromotionCertificate, "invalid issuer signature")
	}
	return nil
}

func (s MVCCUnprotectedLearnerPromotion) validate() error {
	if s.Lineage == [16]byte{} || s.Issuer.ID == 0 || s.Candidate.ID == 0 || s.Issuer.ID == s.Candidate.ID {
		return errors.Wrap(errMVCCPromotionCertificate, "invalid lineage or participant IDs")
	}
	if s.Issuer.PublicKey == [ed25519.PublicKeySize]byte{} || s.Candidate.PublicKey == [ed25519.PublicKeySize]byte{} ||
		s.Issuer.PublicKey == s.Candidate.PublicKey || s.Candidate.Participation == [sha256.Size]byte{} {
		return errors.Wrap(errMVCCPromotionCertificate, "invalid key pins or candidate participation")
	}
	return s.validateTransition()
}

func (s MVCCUnprotectedLearnerPromotion) validateTransition() error {
	if !validMVCCLearnerAdd(s.LearnerAdd) || !validMVCCPromotionEntry(s.Promotion) ||
		s.LearnerAdd.Index > s.PredecessorConfigIndex || s.PredecessorConfigIndex >= s.Promotion.Index || s.LearnerAdd.Term > s.Promotion.Term {
		return errors.Wrap(errMVCCPromotionCertificate, "invalid configuration entry identities or order")
	}
	if s.PredecessorConfigDigest == [sha256.Size]byte{} || s.SuccessorConfigDigest == [sha256.Size]byte{} ||
		s.PredecessorConfigDigest == s.SuccessorConfigDigest {
		return errors.Wrap(errMVCCPromotionCertificate, "invalid configuration digests")
	}
	return nil
}

func validMVCCLearnerAdd(add raftengine.AppliedEntryIdentity) bool {
	return validMVCCPromotionEntry(add) || (add.Index != 0 && add.Term == 0 && add.Type == 0 && add.Digest == [sha256.Size]byte{})
}

func validMVCCPromotionEntry(entry raftengine.AppliedEntryIdentity) bool {
	kind := raftpb.EntryType(entry.Type)
	if kind != raftpb.EntryConfChange && kind != raftpb.EntryConfChangeV2 {
		return false
	}
	return entry.Index != 0 && entry.Term != 0 && entry.Digest != [sha256.Size]byte{}
}
