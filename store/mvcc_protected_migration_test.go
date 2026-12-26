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
	verifyCut := func(a MVCCActivation, index uint64) ([32]byte, error) {
		require.Equal(t, cut.Activation, a)
		require.Equal(t, cut.Commit, index)
		return cut.WALDigest, nil
	}
	path := filepath.Join(dir, mvccProtectedMigrationProofFile)
	require.NoError(t, os.Symlink("interrupted-proof", path))
	require.ErrorContains(t, SignProtectedV2Cut(ctx, dir, nil, WithProtectedMVCCMigration(scope, signer), verifyCut), "invalid protected MVCC proof file")
	target, err := os.Readlink(path)
	require.NoError(t, err)
	require.Equal(t, "interrupted-proof", target)
	require.NoError(t, os.Remove(path))
	require.NoError(t, SignProtectedV2Cut(ctx, dir, nil, WithProtectedMVCCMigration(scope, signer), verifyCut))
	require.ErrorContains(t, SignProtectedV2Cut(ctx, dir, nil, WithProtectedMVCCMigration(scope, signer), func(MVCCActivation, uint64) ([32]byte, error) {
		return [32]byte{9}, nil
	}), "differs from the existing signed cut")
	format, err := readMigrationFormat(dir)
	require.NoError(t, err)
	badFormat := format
	badFormat.ProtectedEvidence = "unexpected digest"
	require.NoError(t, writeMigrationFormat(dir, badFormat))
	require.ErrorContains(t, SignProtectedV2Cut(ctx, dir, nil, WithProtectedMVCCMigration(scope, signer), verifyCut),
		"differs from the existing format marker")
	retainedFormat, err := readMigrationFormat(dir)
	require.NoError(t, err)
	require.Equal(t, badFormat, retainedFormat)
	require.NoError(t, writeMigrationFormat(dir, format))

	reopen := func() MVCCStore {
		t.Helper()
		node, err := OpenRecoveredRaftPebbleStore(dir, WithProtectedMVCCMigration(scope, signer))
		require.NoError(t, err)
		return node
	}
	node := reopen()
	require.NoError(t, testutil.RequireType[MVCCStartupMigrator](t, node).CompleteMVCCStartupMigration(ctx, cut))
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

func TestMVCCProtectedProofDistinguishesMissingDirectoryFromAbsentProof(t *testing.T) {
	dir := t.TempDir()
	_, err := readProtectedMVCCProofBytes(dir)
	require.ErrorIs(t, err, errProtectedMVCCProofAbsent)
	_, err = readProtectedMVCCProofBytes(filepath.Join(dir, "missing"))
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NotErrorIs(t, err, errProtectedMVCCProofAbsent)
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
