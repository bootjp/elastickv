package etcd

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
)

func TestMVCCUnprotectedLearnerPromotionCertificateRoundTrip(t *testing.T) {
	t.Parallel()
	statement, key := mvccPromotionCertificateFixture()
	wire, err := SignMVCCUnprotectedLearnerPromotionCertificate(statement, key)
	require.NoError(t, err)
	decoded, err := ParseMVCCUnprotectedLearnerPromotionCertificate(wire)
	require.NoError(t, err)
	require.Equal(t, statement, decoded)
	require.NoError(t, VerifyMVCCUnprotectedLearnerPromotionCertificate(wire, MVCCUnprotectedLearnerPromotionTrust{
		Expected: statement, IssuerWasVoter: true,
	}))
	again, err := SignMVCCUnprotectedLearnerPromotionCertificate(decoded, key)
	require.NoError(t, err)
	require.Equal(t, wire, again)
	// Pin the V1 frame layout, including its signing domain, and signature.
	require.Equal(t, "df71fa432ea9e37a0a0df8dac1e8b9cd6375f76cb68af496101966c6ea5f8a9e", fmt.Sprintf("%x", sha256.Sum256(wire)))
}

func TestMVCCLegacyLearnerPromotionCertificateBindsEnrollmentIndex(t *testing.T) {
	t.Parallel()
	statement, key := mvccPromotionCertificateFixture()
	statement.LearnerAdd = raftengine.AppliedEntryIdentity{Index: statement.LearnerAdd.Index}
	wire, err := SignMVCCUnprotectedLearnerPromotionCertificate(statement, key)
	require.NoError(t, err)
	require.NoError(t, VerifyMVCCUnprotectedLearnerPromotionCertificate(wire, MVCCUnprotectedLearnerPromotionTrust{
		Expected: statement, IssuerWasVoter: true,
	}))
	wrong := statement
	wrong.LearnerAdd.Index++
	require.ErrorIs(t, VerifyMVCCUnprotectedLearnerPromotionCertificate(wire, MVCCUnprotectedLearnerPromotionTrust{
		Expected: wrong, IssuerWasVoter: true,
	}), errMVCCPromotionCertificate)
	partial := statement
	partial.LearnerAdd.Term = 2
	_, err = SignMVCCUnprotectedLearnerPromotionCertificate(partial, key)
	require.ErrorIs(t, err, errMVCCPromotionCertificate)
}

func TestMVCCUnprotectedLearnerPromotionCertificateTamper(t *testing.T) {
	t.Parallel()
	statement, key := mvccPromotionCertificateFixture()
	wire, err := SignMVCCUnprotectedLearnerPromotionCertificate(statement, key)
	require.NoError(t, err)
	for i := range wire {
		tampered := bytes.Clone(wire)
		tampered[i] ^= 1
		decoded, err := ParseMVCCUnprotectedLearnerPromotionCertificate(tampered)
		if err != nil {
			require.ErrorIs(t, err, errMVCCPromotionCertificate, "byte %d", i)
			continue
		}
		// Match the altered payload so the original signature is the check
		// that fails even when a different transition is expected locally.
		require.ErrorIs(t, VerifyMVCCUnprotectedLearnerPromotionCertificate(tampered, MVCCUnprotectedLearnerPromotionTrust{
			Expected: decoded, IssuerWasVoter: true,
		}), errMVCCPromotionCertificate, "byte %d", i)
	}
	unsigned := wire[:len(wire)-ed25519.SignatureSize]
	foreignSig := ed25519.Sign(key, unsigned[len(mvccPromotionCertificateDomain):])
	foreign := append(bytes.Clone(unsigned), foreignSig...)
	require.ErrorIs(t, VerifyMVCCUnprotectedLearnerPromotionCertificate(foreign, MVCCUnprotectedLearnerPromotionTrust{
		Expected: statement, IssuerWasVoter: true,
	}), errMVCCPromotionCertificate)
}

func TestMVCCUnprotectedLearnerPromotionCertificateRequiresExactTrust(t *testing.T) {
	t.Parallel()
	statement, key := mvccPromotionCertificateFixture()
	wire, err := SignMVCCUnprotectedLearnerPromotionCertificate(statement, key)
	require.NoError(t, err)
	for _, test := range []struct {
		name   string
		change func(*MVCCUnprotectedLearnerPromotionTrust)
	}{
		{"issuer is not a prior voter", func(v *MVCCUnprotectedLearnerPromotionTrust) { v.IssuerWasVoter = false }},
		{"wrong group", func(v *MVCCUnprotectedLearnerPromotionTrust) { v.Expected.Group++ }},
		{"wrong lineage", func(v *MVCCUnprotectedLearnerPromotionTrust) { v.Expected.Lineage[0]++ }},
		{"wrong issuer ID", func(v *MVCCUnprotectedLearnerPromotionTrust) { v.Expected.Issuer.ID++ }},
		{"wrong issuer key", func(v *MVCCUnprotectedLearnerPromotionTrust) { v.Expected.Issuer.PublicKey[0]++ }},
		{"wrong issuer participation", func(v *MVCCUnprotectedLearnerPromotionTrust) { v.Expected.Issuer.Participation[0]++ }},
		{"wrong candidate ID", func(v *MVCCUnprotectedLearnerPromotionTrust) { v.Expected.Candidate.ID++ }},
		{"wrong candidate key", func(v *MVCCUnprotectedLearnerPromotionTrust) { v.Expected.Candidate.PublicKey[0]++ }},
		{"prior enrollment", func(v *MVCCUnprotectedLearnerPromotionTrust) {
			v.Expected.Candidate.Participation[0]++
			v.Expected.LearnerAdd.Index++
		}},
		{"wrong candidate participation", func(v *MVCCUnprotectedLearnerPromotionTrust) { v.Expected.Candidate.Participation[0]++ }},
		{"wrong learner add", func(v *MVCCUnprotectedLearnerPromotionTrust) { v.Expected.LearnerAdd.Digest[0]++ }},
		{"wrong predecessor index", func(v *MVCCUnprotectedLearnerPromotionTrust) { v.Expected.PredecessorConfigIndex++ }},
		{"wrong predecessor digest", func(v *MVCCUnprotectedLearnerPromotionTrust) { v.Expected.PredecessorConfigDigest[0]++ }},
		{"wrong promotion", func(v *MVCCUnprotectedLearnerPromotionTrust) { v.Expected.Promotion.Digest[0]++ }},
		{"wrong successor", func(v *MVCCUnprotectedLearnerPromotionTrust) { v.Expected.SuccessorConfigDigest[0]++ }},
	} {
		t.Run(test.name, func(t *testing.T) {
			trust := MVCCUnprotectedLearnerPromotionTrust{Expected: statement, IssuerWasVoter: true}
			test.change(&trust)
			require.ErrorIs(t, VerifyMVCCUnprotectedLearnerPromotionCertificate(wire, trust), errMVCCPromotionCertificate)
		})
	}
}

func TestMVCCUnprotectedLearnerPromotionCertificateRejectsMalformedWire(t *testing.T) {
	t.Parallel()
	statement, key := mvccPromotionCertificateFixture()
	wire, err := SignMVCCUnprotectedLearnerPromotionCertificate(statement, key)
	require.NoError(t, err)
	unknownVersion := bytes.Clone(wire)
	unknownVersion[len(mvccPromotionCertificateDomain)+1]++
	for _, malformed := range [][]byte{nil, wire[:len(wire)-1], append(bytes.Clone(wire), 0), unknownVersion} {
		_, err := ParseMVCCUnprotectedLearnerPromotionCertificate(malformed)
		require.ErrorIs(t, err, errMVCCPromotionCertificate)
	}
}

func TestMVCCUnprotectedLearnerPromotionCertificateSignValidation(t *testing.T) {
	t.Parallel()
	statement, key := mvccPromotionCertificateFixture()
	badKey := bytes.Clone(key)
	badKey[0] ^= 1
	for _, invalid := range []ed25519.PrivateKey{nil, ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize)), badKey} {
		_, err := SignMVCCUnprotectedLearnerPromotionCertificate(statement, invalid)
		require.ErrorIs(t, err, errMVCCPromotionCertificate)
	}
	beforeAdd := statement
	beforeAdd.PredecessorConfigIndex = statement.LearnerAdd.Index - 1
	_, err := SignMVCCUnprotectedLearnerPromotionCertificate(beforeAdd, key)
	require.ErrorIs(t, err, errMVCCPromotionCertificate)
	bootstrap := statement
	bootstrap.Group = 0
	bootstrap.Issuer.Participation = [32]byte{}
	bootstrap.PredecessorConfigIndex = bootstrap.LearnerAdd.Index
	wire, err := SignMVCCUnprotectedLearnerPromotionCertificate(bootstrap, key)
	require.NoError(t, err)
	require.NoError(t, VerifyMVCCUnprotectedLearnerPromotionCertificate(wire, MVCCUnprotectedLearnerPromotionTrust{
		Expected: bootstrap, IssuerWasVoter: true,
	}))
}

func mvccPromotionCertificateFixture() (MVCCUnprotectedLearnerPromotion, ed25519.PrivateKey) {
	issuerKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{1}, ed25519.SeedSize))
	candidateKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{2}, ed25519.SeedSize))
	return MVCCUnprotectedLearnerPromotion{
		Group: 7, Lineage: [16]byte{3},
		Issuer: MVCCPromotionParticipant{
			ID: 11, PublicKey: [ed25519.PublicKeySize]byte(issuerKey[ed25519.SeedSize:]), Participation: [32]byte{4},
		},
		Candidate: MVCCPromotionParticipant{
			ID: 12, PublicKey: [ed25519.PublicKeySize]byte(candidateKey[ed25519.SeedSize:]), Participation: [32]byte{5},
		},
		LearnerAdd:              raftengine.NewAppliedEntryIdentity(13, 2, int32(raftpb.EntryConfChange), []byte("add learner")),
		PredecessorConfigIndex:  14,
		PredecessorConfigDigest: sha256.Sum256([]byte("predecessor")),
		Promotion:               raftengine.NewAppliedEntryIdentity(16, 3, int32(raftpb.EntryConfChangeV2), []byte("promote learner")),
		SuccessorConfigDigest:   sha256.Sum256([]byte("successor")),
	}, issuerKey
}
