package server

import (
	"crypto/ed25519"
	"crypto/x509"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
)

func TestMVCCPeerAuthenticationRequiresTrustWhenEnabled(t *testing.T) {
	t.Setenv(mvccRaftPeerAuthEnv, "1")
	auth, err := loadMVCCRaftPeerAuthentication(nil, 7, 2)
	require.ErrorContains(t, err, "requires activation trust for group 7")
	require.Nil(t, auth)

	t.Setenv(mvccRaftPeerAuthEnv, "")
	auth, err = loadMVCCRaftPeerAuthentication(nil, 7, 2)
	require.NoError(t, err)
	require.Nil(t, auth)
}

func TestMVCCLearnerProvisionCLIValidatesVoterPins(t *testing.T) {
	const id = "learner"
	peer := raftengine.DeriveNodeID(id)
	voter := raftengine.DeriveNodeID("voter")
	artifacts, signing := t.TempDir(), t.TempDir()
	localPublic, localKey, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	voterPublic, _, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	key, err := x509.MarshalPKCS8PrivateKey(localKey)
	require.NoError(t, err)
	multiEnablementPEM(t, filepath.Join(signing, "group-7.pem"), "PRIVATE KEY", key)
	t.Setenv(mvccActivationDirEnv, artifacts)
	t.Setenv(mvccRaftPeerAuthEnv, "1")
	t.Setenv(mvccLearnerSigningDirEnv, signing)

	enrollment := mvccLearnerEnrollment{
		Request: raftengine.LearnerSnapshotRequest{Group: 7, Peer: peer, Lineage: [16]byte{1},
			AddedIndex: 21, Minimum: 21, Participation: [32]byte{2}},
		Activation: raftengine.AppliedEntryIdentity{Index: 12, Term: 2, Digest: [32]byte{3}},
		Voters:     []uint64{voter},
	}
	writeMVCCActivationTestJSON(t, artifacts, "enrollment.json", enrollment)
	trust := mvccActivationTrust{Group: enrollment.Request.Group, Lineage: enrollment.Request.Lineage,
		Members: map[uint64][]byte{peer: localPublic}}
	target := filepath.Join(t.TempDir(), "raft")
	provision := t.TempDir()
	args := []string{"provision-mvcc-learner", "--raft-data-dir", target, "--provision-dir", provision,
		"--raft-id", id, "--enrollment-file", filepath.Join(artifacts, "enrollment.json")}

	writeMVCCActivationTestJSON(t, artifacts, "group-7.trust.json", trust)
	handled, err := DispatchMVCCMigration(args, io.Discard, io.Discard)
	require.True(t, handled)
	require.ErrorContains(t, err, "initial learner voter has no independent Raft signing key")
	require.NoDirExists(t, target)
	files, err := os.ReadDir(provision)
	require.NoError(t, err)
	require.Empty(t, files)

	trust.Members[voter] = voterPublic
	writeMVCCActivationTestJSON(t, artifacts, "group-7.trust.json", trust)
	handled, err = DispatchMVCCMigration(args, io.Discard, io.Discard)
	require.True(t, handled)
	require.NoError(t, err)
	require.FileExists(t, filepath.Join(provision, "group-7.json"))
}
