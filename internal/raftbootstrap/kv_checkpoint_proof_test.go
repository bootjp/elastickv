package raftbootstrap

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
)

func checkpointCutFixture() KVCheckpointCut {
	return KVCheckpointCut{
		Identity: Identity{Cluster: UUID{1}, Group: 7}, VerifiedBaseID: Digest{2},
		CutIndex: 11, SlotTerm: 3, ConfigurationIndex: 8,
		ConfState: ConfState{Voters: []uint64{2, 1}, VotersOutgoing: []uint64{3, 1},
			Learners: []uint64{4}, LearnersNext: []uint64{3}, AutoLeave: true},
	}
}

func checkpointTestMember(t *testing.T, id uint64, signer crypto.Signer) (Member, []byte) {
	t.Helper()
	der, err := x509.MarshalPKIXPublicKey(signer.Public())
	require.NoError(t, err)
	return Member{ID: id, PublicKeyDigest: sha256.Sum256(der)}, der
}

type mutatingProofReader struct {
	data   *bytes.Reader
	mutate func()
}

func (r *mutatingProofReader) Read(p []byte) (int, error) {
	if r.mutate != nil {
		r.mutate()
		r.mutate = nil
	}
	return r.data.Read(p)
}

func TestKVCheckpointStatementWire(t *testing.T) {
	t.Parallel()
	s := KVCheckpointStatement{KVCheckpointCut: checkpointCutFixture(), SourceMemberID: 2, SourceKeyID: Digest{4}, PayloadLength: 5, PayloadSHA256: Digest{6}}
	raw, err := MarshalKVCheckpointStatement(s)
	require.NoError(t, err)
	want := []byte("elastickv/kv-checkpoint/v1\x00")
	fields, err := hex.DecodeString(
		"01" + strings.Repeat("00", 15) + "0000000000000007" +
			"02" + strings.Repeat("00", 31) + "0000000000000002" + "04" + strings.Repeat("00", 31) +
			"000000000000000b0000000000000003000000000000000801" +
			"0000000200000000000000010000000000000002" +
			"0000000200000000000000010000000000000003" +
			"000000010000000000000004000000010000000000000003" +
			"000000000000000506" + strings.Repeat("00", 31))
	require.NoError(t, err)
	require.Equal(t, append(want, fields...), raw)
	require.Equal(t, []uint64{2, 1}, s.ConfState.Voters)
	s.ConfState.Voters = []uint64{1, 2}
	s.ConfState.VotersOutgoing = []uint64{1, 3}
	got, err := ParseKVCheckpointStatement(raw)
	require.NoError(t, err)
	require.Equal(t, s, got)
}

func TestKVCheckpointSignVerify(t *testing.T) {
	t.Parallel()
	_, ed, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	ec, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	rk, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	joint := checkpointCutFixture()
	stable := joint
	stable.ConfigurationIndex = stable.CutIndex
	stable.ConfState = ConfState{Voters: []uint64{1, 2, 3}}
	for _, tc := range []struct {
		name   string
		cut    KVCheckpointCut
		id     uint64
		signer crypto.Signer
	}{
		{"stable three voters at configuration entry", stable, 1, ed},
		{"incoming voter", joint, 2, ed}, {"outgoing voter", joint, 3, ec}, {"authorized learner", joint, 4, rk},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cut := tc.cut
			member, der := checkpointTestMember(t, tc.id, tc.signer)
			payload := []byte("envelope\x00body")
			size := int64(len(payload))
			proof, err := SignKVCheckpoint(cut, member, tc.signer, iotest.OneByteReader(bytes.NewReader(payload)), size)
			require.NoError(t, err)
			s, err := ParseKVCheckpointStatement(proof.Statement)
			require.NoError(t, err)
			require.Equal(t, member.PublicKeyDigest, s.SourceKeyID)
			require.Equal(t, member.ID, s.SourceMemberID)
			require.Equal(t, size, s.PayloadLength)
			require.Equal(t, Digest(sha256.Sum256(payload)), s.PayloadSHA256)
			require.NoError(t, VerifyKVCheckpoint(proof, cut, member, der, bytes.NewReader(payload), size))
		})
	}
}

func TestKVCheckpointRejectsForeignContext(t *testing.T) {
	t.Parallel()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	source, der := checkpointTestMember(t, 1, key)
	const payload = "envelope+body"
	proof, err := SignKVCheckpoint(checkpointCutFixture(), source, key, strings.NewReader(payload), int64(len(payload)))
	require.NoError(t, err)
	for name, mutate := range map[string]func(*KVCheckpointCut){
		"cluster":             func(c *KVCheckpointCut) { c.Identity.Cluster[0]++ },
		"group":               func(c *KVCheckpointCut) { c.Identity.Group++ },
		"verified base":       func(c *KVCheckpointCut) { c.VerifiedBaseID[0]++ },
		"cut":                 func(c *KVCheckpointCut) { c.CutIndex++ },
		"slot term":           func(c *KVCheckpointCut) { c.SlotTerm++ },
		"configuration index": func(c *KVCheckpointCut) { c.ConfigurationIndex++ },
		"voters":              func(c *KVCheckpointCut) { c.ConfState.Voters[0] = 5 },
		"outgoing voters":     func(c *KVCheckpointCut) { c.ConfState.VotersOutgoing[1] = 5 },
		"learners":            func(c *KVCheckpointCut) { c.ConfState.Learners[0]++ },
		"learners next":       func(c *KVCheckpointCut) { c.ConfState.LearnersNext = nil },
		"auto leave":          func(c *KVCheckpointCut) { c.ConfState.AutoLeave = false },
	} {
		t.Run(name, func(t *testing.T) {
			expected := checkpointCutFixture()
			mutate(&expected)
			require.Error(t, VerifyKVCheckpoint(proof, expected, source, der, strings.NewReader(payload), int64(len(payload))))
		})
	}
	_, other, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	replacement, otherDER := checkpointTestMember(t, 1, other)
	for _, tc := range []struct {
		name   string
		member Member
		keyDER []byte
	}{
		{"key rotated", replacement, otherDER},
		{"wrong public key", source, otherDER},
		{"wrong fingerprint", replacement, der},
		{"missing public key", source, nil},
		{"oversized public key", source, make([]byte, baselineKeyLimit+1)},
		{"different member same key", Member{ID: 2, PublicKeyDigest: source.PublicKeyDigest}, der},
		{"member outside configuration", Member{ID: 5, PublicKeyDigest: source.PublicKeyDigest}, der},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Error(t, VerifyKVCheckpoint(proof, checkpointCutFixture(), tc.member, tc.keyDER, strings.NewReader(payload), int64(len(payload))))
		})
	}
	_, err = SignKVCheckpoint(checkpointCutFixture(), source, other, strings.NewReader(payload), int64(len(payload)))
	require.Error(t, err)
}

func TestKVCheckpointRejectsMalformedStatement(t *testing.T) {
	t.Parallel()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	source, der := checkpointTestMember(t, 1, key)
	cut := checkpointCutFixture()
	proof, err := SignKVCheckpoint(cut, source, key, strings.NewReader("x"), 1)
	require.NoError(t, err)
	// Offset after domain, identity, base, source ID, key ID, cut, term and config index.
	const flag = len(kvCheckpointDomain) + 24 + 32 + 8 + 32 + 3*8
	const count = flag + 1
	const first = count + 4
	for name, mutate := range map[string]func([]byte) []byte{
		"other domain":         func(b []byte) []byte { b[0]++; return b },
		"truncated statement":  func(b []byte) []byte { return b[:len(b)-1] },
		"trailing byte":        func(b []byte) []byte { return append(b, 0) },
		"duplicate digest":     func(b []byte) []byte { return append(b, b[len(b)-sha256.Size:]...) },
		"noncanonical boolean": func(b []byte) []byte { b[flag] = 2; return b },
		"unsorted voters":      func(b []byte) []byte { b[first+7], b[first+15] = 2, 1; return b },
		"duplicate voter":      func(b []byte) []byte { b[first+15] = 1; return b },
		"zero voter":           func(b []byte) []byte { b[first+7] = 0; return b },
		"impossible count":     func(b []byte) []byte { binary.BigEndian.PutUint32(b[count:], ^uint32(0)); return b },
	} {
		t.Run(name, func(t *testing.T) {
			raw := mutate(bytes.Clone(proof.Statement))
			_, err := ParseKVCheckpointStatement(raw)
			require.Error(t, err)
			// A real authorized signature must not excuse malformed wire bytes.
			bad := KVCheckpointProof{Statement: raw, Signature: ed25519.Sign(key, raw)}
			require.Error(t, VerifyKVCheckpoint(bad, cut, source, der, strings.NewReader("x"), 1))
		})
	}
	oversized := make([]byte, MaxFileSize+1)
	copy(oversized, proof.Statement)
	_, err = ParseKVCheckpointStatement(oversized)
	require.Error(t, err)
	require.Error(t, VerifyKVCheckpoint(KVCheckpointProof{oversized, proof.Signature}, cut, source, der, strings.NewReader("x"), 1))
}

func TestKVCheckpointRejectsPayloadOrSignatureChange(t *testing.T) {
	t.Parallel()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	source, der := checkpointTestMember(t, 1, key)
	cut := checkpointCutFixture()
	const payload = "header:body"
	size := int64(len(payload))
	proof, err := SignKVCheckpoint(cut, source, key, strings.NewReader(payload), size)
	require.NoError(t, err)
	for name, input := range map[string]string{
		"changed envelope": "Header:body", "changed body": "header:Body",
		"missing envelope": "body", "truncated": "header:bod", "appended bytes": "header:body!",
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, VerifyKVCheckpoint(proof, cut, source, der, strings.NewReader(input), size))
			require.Error(t, VerifyKVCheckpoint(proof, cut, source, der, strings.NewReader(input), int64(len(input))))
		})
	}
	for name, sig := range map[string][]byte{"missing": nil, "oversized": make([]byte, baselineSignatureLimit+1),
		"tampered": bytes.Repeat([]byte{1}, len(proof.Signature)), "different domain": ed25519.Sign(key, []byte(preparedSignatureDomain))} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, VerifyKVCheckpoint(KVCheckpointProof{proof.Statement, sig}, cut, source, der, strings.NewReader(payload), size))
		})
	}
	bad := bytes.Clone(proof.Statement)
	bad[len(bad)-1]++
	require.Error(t, VerifyKVCheckpoint(KVCheckpointProof{bad, proof.Signature}, cut, source, der, strings.NewReader(payload), size))
	for name, input := range map[string]io.Reader{
		"missing reader": nil, "early EOF": strings.NewReader(""), "trailing": strings.NewReader(payload + "!"),
		"read error":       iotest.ErrReader(io.ErrUnexpectedEOF),
		"failed EOF check": io.MultiReader(strings.NewReader(payload), iotest.ErrReader(io.ErrUnexpectedEOF)),
	} {
		t.Run(name, func(t *testing.T) {
			p, err := SignKVCheckpoint(cut, source, key, input, size)
			require.Error(t, err)
			require.Empty(t, p)
		})
	}
}

func TestKVCheckpointRejectsReusedStatementBuffer(t *testing.T) {
	t.Parallel()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	source, der := checkpointTestMember(t, 1, key)
	cut := checkpointCutFixture()
	proof, err := SignKVCheckpoint(cut, source, key, strings.NewReader("a"), 1)
	require.NoError(t, err)
	otherDigest := sha256.Sum256([]byte("b"))
	reader := &mutatingProofReader{
		data: bytes.NewReader([]byte("b")),
		mutate: func() {
			copy(proof.Statement[len(proof.Statement)-sha256.Size:], otherDigest[:])
		},
	}
	require.ErrorIs(t, VerifyKVCheckpoint(proof, cut, source, der, reader, 1), ErrInconsistent)
}

func TestKVCheckpointRejectsInvalidCut(t *testing.T) {
	t.Parallel()
	for name, mutate := range map[string]func(*KVCheckpointStatement){
		"missing cluster":         func(s *KVCheckpointStatement) { s.Identity.Cluster = UUID{} },
		"missing base":            func(s *KVCheckpointStatement) { s.VerifiedBaseID = Digest{} },
		"missing member":          func(s *KVCheckpointStatement) { s.SourceMemberID = 0 },
		"missing key":             func(s *KVCheckpointStatement) { s.SourceKeyID = Digest{} },
		"nonmember":               func(s *KVCheckpointStatement) { s.SourceMemberID = 99 },
		"zero cut":                func(s *KVCheckpointStatement) { s.CutIndex = 0 },
		"zero term":               func(s *KVCheckpointStatement) { s.SlotTerm = 0 },
		"missing config index":    func(s *KVCheckpointStatement) { s.ConfigurationIndex = 0 },
		"future configuration":    func(s *KVCheckpointStatement) { s.ConfigurationIndex = s.CutIndex + 1 },
		"zero payload length":     func(s *KVCheckpointStatement) { s.PayloadLength = 0 },
		"negative payload length": func(s *KVCheckpointStatement) { s.PayloadLength = -1 },
		"conflicting learner":     func(s *KVCheckpointStatement) { s.ConfState.Learners = []uint64{1} },
		"missing voters":          func(s *KVCheckpointStatement) { s.ConfState.Voters = nil },
	} {
		t.Run(name, func(t *testing.T) {
			s := KVCheckpointStatement{KVCheckpointCut: checkpointCutFixture(), SourceMemberID: 1, SourceKeyID: Digest{4}, PayloadLength: 1}
			mutate(&s)
			_, err := MarshalKVCheckpointStatement(s)
			require.Error(t, err)
		})
	}
}
