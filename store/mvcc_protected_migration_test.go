package store

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
)

func TestMVCCProtectedMigrationRequiresSignedCandidateOnRestart(t *testing.T) {
	ctx := t.Context()
	scope, signer, cut := protectedMVCCMigrationFixture(t)
	dir := filepath.Join(t.TempDir(), "fsm.db")
	st, err := NewPebbleStore(dir, WithProtectedMVCCMigration(scope, signer))
	require.NoError(t, err)
	require.NoError(t, st.PutAt(ctx, []byte("signed"), []byte("value"), 1, 0))
	a := cut.Activation
	require.NoError(t, testutil.RequireType[RaftEntryApplier](t, st).ApplyRaftEntry(ctx, 10, func(tx context.Context) error {
		return testutil.RequireType[MVCCActivationStore](t, st).StageMVCCActivation(tx, a)
	}))
	require.NoError(t, st.Close())
	require.NoError(t, SignProtectedV2Cut(ctx, dir, nil, WithProtectedMVCCMigration(scope, signer), func(a MVCCActivation, index uint64) ([32]byte, error) {
		require.Equal(t, cut.Activation, a)
		require.Equal(t, cut.Commit, index)
		return cut.WALDigest, nil
	}))

	reopen := func() MVCCStore {
		t.Helper()
		node, err := OpenRecoveredRaftPebbleStore(dir, WithProtectedMVCCMigration(scope, signer))
		require.NoError(t, err)
		return node
	}
	node := reopen()
	require.NoError(t, testutil.RequireType[MVCCStartupMigrator](t, node).CompleteMVCCStartupMigration(ctx, cut))
	path := filepath.Join(dir, mvccProtectedMigrationProofFile)
	original, err := os.ReadFile(path)
	require.NoError(t, err)
	handle, err := node.Snapshot()
	require.NoError(t, err)
	var snapshot bytes.Buffer
	_, err = handle.WriteTo(&snapshot)
	require.NoError(t, err)
	require.NoError(t, handle.Close())
	cut.Commit++
	require.NoError(t, testutil.RequireType[*pebbleStore](t, node).RestoreRaftSnapshotGeneration(&snapshot, cut.Commit, []byte("received"), func() error { return nil }))
	copied, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, original, copied)
	require.NoError(t, node.Close())
	node = reopen()
	require.NoError(t, testutil.RequireType[MVCCStartupMigrator](t, node).CompleteMVCCStartupMigration(ctx, cut))
	require.NoError(t, node.Close())
	require.NoError(t, os.Remove(path))

	node = reopen()
	defer func() { require.NoError(t, node.Close()) }()
	require.Error(t, testutil.RequireType[MVCCStartupMigrator](t, node).CompleteMVCCStartupMigration(ctx, cut))
}

func protectedMVCCMigrationFixture(t *testing.T) (ProtectedMVCCMigrationScope, ed25519.PrivateKey, MVCCStartupCut) {
	t.Helper()
	pub, signer, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	der, err := x509.MarshalPKIXPublicKey(pub)
	require.NoError(t, err)
	scope := ProtectedMVCCMigrationScope{Identity: raftbootstrap.Identity{Group: 2, Cluster: [16]byte{3}},
		Replica: 4, SignerPin: sha256.Sum256(der), BaselineManifest: [32]byte{5},
		BaselineData: [32]byte{6}, BaselineCommit: 7}
	a := MVCCActivation{Group: 2, Index: 10, Term: 2, ConfigurationIndex: 8, Lineage: [16]byte{3}, EntryDigest: [32]byte{7}}
	cut := MVCCStartupCut{Activation: a, Commit: 10, WALDigest: [32]byte{8}}
	return scope, signer, cut
}
