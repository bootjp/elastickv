package encryptionwiring

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestReceivedRegistryStageCrash(t *testing.T) {
	const childRoot = "ELASTICKV_TEST_REGISTRY_STAGE"
	keys := encryption.NewKeystore()
	require.NoError(t, keys.Set(1, make([]byte, encryption.KeySize)))
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	if root := os.Getenv(childRoot); root != "" {
		stage, err := PreparePendingRegistryStage(root)
		require.NoError(t, err)
		body, err := os.Open(filepath.Join(root, "test-image"))
		require.NoError(t, err)
		err = inspectCandidateRegistry(stage, 1, body, cipher, func(st store.MVCCStore) error {
			value, err := st.GetAt(t.Context(), []byte("encrypted"), 1)
			require.NoError(t, err)
			require.Equal(t, "value", string(value))
			os.Exit(41) // DB is open; defers and ordinary cleanup do not run.
			return nil
		})
		t.Fatalf("inspection did not reach crash point: %v", err)
	}
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "received-snapshot.pending"), []byte("operation one"), 0600))
	source, err := store.NewPebbleStore(t.TempDir(), store.WithEncryption(cipher, encryption.NewDeterministicNonceFactory(1, 1), func() (uint32, bool) { return 1, true }))
	require.NoError(t, err)
	require.NoError(t, source.PutAt(t.Context(), []byte("encrypted"), []byte("value"), 1, 0))
	tracker := kv.NewActiveTimestampTracker()
	defer tracker.Close()
	sm := kv.NewKvFSMWithHLCAndTracker(source, nil, tracker, kv.WithRouteHistory(nil, 1))
	snapshot, err := sm.Snapshot()
	require.NoError(t, err)
	out, err := os.Create(filepath.Join(root, "test-image"))
	require.NoError(t, err)
	_, err = snapshot.WriteTo(out)
	require.NoError(t, err)
	require.NoError(t, out.Close())
	require.NoError(t, snapshot.Close())
	require.NoError(t, source.Close())
	for range 2 {
		child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestReceivedRegistryStageCrash$")
		child.Env = append(os.Environ(), childRoot+"="+root)
		out, err := child.CombinedOutput()
		var exit *exec.ExitError
		require.ErrorAs(t, err, &exit, "%s", out)
		require.Equal(t, 41, exit.ExitCode(), "%s", out)
		require.DirExists(t, filepath.Join(root, registryStageName, "fsm.db"))
	}
	_, err = PreparePendingRegistryStage(root)
	require.NoError(t, err)
	require.NoDirExists(t, filepath.Join(root, registryStageName))
	require.NoFileExists(t, filepath.Join(root, registryStageName+".owner"))
}

func TestReceivedRegistryStageRefusesUnownedDirectory(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "received-snapshot.pending"), []byte("pending"), 0600))
	dir := filepath.Join(root, registryStageName)
	require.NoError(t, os.Mkdir(dir, 0700))
	path := filepath.Join(dir, "unrelated")
	require.NoError(t, os.WriteFile(path, []byte("preserve"), 0600))
	_, err := PreparePendingRegistryStage(root)
	require.Error(t, err)
	require.FileExists(t, path)
	// An unrelated operation can have identical bytes. Only the verified
	// pending inode under this root proves ownership.
	require.NoError(t, os.WriteFile(dir+".owner", []byte("pending"), 0600))
	_, err = PreparePendingRegistryStage(root)
	require.ErrorContains(t, err, "differs from pending installation")
	require.FileExists(t, path)
}

func TestRegistryStageKeepsScratchOnDescriptorReplacement(t *testing.T) {
	root := t.TempDir()
	anchor := "snap/0000000000000007-0000000000000014.snap"
	path := filepath.Join(root, anchor)
	require.NoError(t, os.Mkdir(filepath.Dir(path), 0700))
	require.NoError(t, os.WriteFile(path, []byte("selected"), 0600))
	pin, err := os.Lstat(path)
	require.NoError(t, err)
	require.NoError(t, os.Rename(path, path+".original"))
	require.NoError(t, os.WriteFile(path, []byte("selected"), 0600))
	require.NoError(t, os.Link(path, filepath.Join(root, registryStageOwner)))
	scratch := filepath.Join(root, registryStageName)
	require.NoError(t, os.Mkdir(scratch, 0700))
	_, err = prepareRegistryStage(root, anchor, pin)
	require.Error(t, err)
	require.DirExists(t, scratch)
	require.FileExists(t, filepath.Join(root, registryStageOwner))
}
