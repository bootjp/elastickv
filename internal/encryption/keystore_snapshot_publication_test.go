package encryption

import (
	"bytes"
	"errors"
	"path/filepath"
	"runtime/pprof"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSnapshotCandidateSerializesKeystoreWriters(t *testing.T) {
	const retired, active, added = 1, 2, 3
	var keys Keystore
	dek := [KeySize]byte{active}
	require.NoError(t, keys.Set(retired, dek[:]))
	fork, baseline := keys.snapshotFork()
	require.NoError(t, fork.Set(active, dek[:]))
	require.False(t, keys.Has(active))

	live := &Applier{keystore: &keys, sidecarPath: filepath.Join(t.TempDir(), "keys.json"), stateCache: NewStateCache()}
	next := &Sidecar{
		RaftAppliedIndex: 5,
		Active:           ActiveKeys{Storage: active},
		Keys:             map[string]SidecarKey{"2": {Purpose: SidecarPurposeStorage}},
	}
	addedDEK := [KeySize]byte{added}
	setDone := make(chan error, 1)
	deleteDone := make(chan struct{})
	candidate := &Applier{keystore: fork}
	candidate.sealedSnapshot = &snapshotPublication{live: live, nextKeys: fork.snap.Load(), baseKeys: baseline, next: next, changed: true}
	func() {
		guard := live.LockSnapshotGeneration()
		defer guard.Release()
		publish, err := guard.PreparePublication(candidate)
		require.NoError(t, err)
		go func() { setDone <- keys.Set(added, addedDEK[:]) }()
		go func() {
			keys.Delete(retired)
			close(deleteDone)
		}()
		waitForSnapshotKeyWriters(t)
		require.Equal(t, []uint32{retired}, keys.IDs(), "predecessor keys must survive until receipt")
		require.NoFileExists(t, live.sidecarPath)
		require.NoError(t, publish(func() {
			require.False(t, live.stateCache.sidecarMutation.TryLock(), "rotation must remain excluded during runtime publication")
			require.False(t, keys.writeMu.TryLock(), "direct key writers must remain excluded during runtime publication")
		}))
	}()
	require.NoError(t, <-setDone)
	<-deleteDone

	sc, err := ReadSidecar(live.sidecarPath)
	require.NoError(t, err)
	require.Equal(t, next.RaftAppliedIndex, sc.RaftAppliedIndex)
	require.Equal(t, sc.RaftAppliedIndex, live.stateCache.SidecarRaftAppliedIndex())
	require.Equal(t, uint32(active), sc.Active.Storage)
	got, ok := keys.DEK(sc.Active.Storage)
	require.True(t, ok)
	require.Equal(t, dek, got)
	require.Equal(t, []uint32{active, added}, keys.IDs())
	require.Equal(t, []uint32{retired, active}, fork.IDs())
}

func TestSnapshotCandidateUnchangedPublication(t *testing.T) {
	live := &Applier{keystore: NewKeystore(), sidecarPath: filepath.Join(t.TempDir(), "keys.json"), stateCache: NewStateCache()}
	fork, baseline := live.keystore.snapshotFork()
	candidate := &Applier{keystore: fork}
	candidate.sealedSnapshot = &snapshotPublication{live: live, nextKeys: fork.snap.Load(), baseKeys: baseline}
	publish := func() error {
		guard := live.LockSnapshotGeneration()
		defer guard.Release()
		install, err := guard.PreparePublication(candidate)
		if err != nil {
			return err
		}
		return install(func() {
			require.False(t, live.stateCache.sidecarMutation.TryLock())
			require.False(t, live.keystore.writeMu.TryLock())
		})
	}
	require.NoError(t, publish())
	require.NoError(t, live.keystore.Set(3, make([]byte, KeySize)))
	require.ErrorContains(t, publish(), "live keystore changed")
}

func TestSnapshotGenerationGuardRejectsUnsealedOrForeignCandidate(t *testing.T) {
	live := &Applier{sidecarPath: filepath.Join(t.TempDir(), "keys.json"), stateCache: NewStateCache()}
	guard := live.LockSnapshotGeneration()
	defer guard.Release()
	for _, candidate := range []*Applier{{}, {sealedSnapshot: &snapshotPublication{live: &Applier{}}}} {
		publish, err := guard.PreparePublication(candidate)
		require.Error(t, err)
		require.Nil(t, publish)
	}
}

// WithSnapshotDirectorySync injects the last durability barrier of live
// sidecar publication without changing candidate replay or other appliers.
func WithSnapshotDirectorySync(syncDir func(string) error) ApplierOption {
	return func(a *Applier) { a.snapshotSidecarSync = syncDir }
}

// Observe both real mutex waits before allowing the sidecar write. A
// goroutine-start signal alone could arrive before either mutation begins.
func waitForSnapshotKeyWriters(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		var stacks bytes.Buffer
		if err := pprof.Lookup("goroutine").WriteTo(&stacks, 2); err != nil {
			return false
		}
		var set, del bool
		for _, stack := range strings.Split(stacks.String(), "\n\n") {
			if strings.Contains(stack, "TestSnapshotCandidateSerializesKeystoreWriters.func") &&
				strings.Contains(stack, "[sync.Mutex.Lock") {
				set = set || strings.Contains(stack, "(*Keystore).Set(")
				del = del || strings.Contains(stack, "(*Keystore).Delete(")
			}
		}
		return set && del
	}, 5*time.Second, time.Millisecond, "Set and Delete must both wait at publication")
}

func TestSnapshotExchangeDrainsAdmittedWrite(t *testing.T) {
	cache := NewStateCache()
	live := &Applier{stateCache: cache, sidecarPath: filepath.Join(t.TempDir(), "keys.json"), snapshotRegistrationAuthority: true}
	guard := live.LockSnapshotGeneration()
	defer guard.Release()
	failed := errors.New("directory exchange failed")
	require.ErrorIs(t, guard.ExchangeSnapshot(func() error { return failed }), failed)
	require.Zero(t, cache.RegistrationGeneration())
	require.True(t, cache.BeginSnapshotWrite(), "failed directory exchange preserves the predecessor")
	// Hold a predecessor write past the point at which exchange requests
	// exclusive ownership. A queued RWMutex writer excludes new readers.
	release := sync.OnceFunc(cache.EndSnapshotWrite)
	defer release()
	exchanged := make(chan bool, 1)
	done := make(chan error, 1)
	go func() {
		done <- guard.ExchangeSnapshot(func() error { exchanged <- true; return nil })
	}()
	require.Eventually(t, func() bool {
		if !cache.snapshotWrites.TryRLock() {
			return true
		}
		cache.snapshotWrites.RUnlock()
		return false
	}, 5*time.Second, time.Millisecond)
	require.Empty(t, exchanged)
	release()
	require.NoError(t, <-done)
	require.True(t, <-exchanged)
	require.False(t, cache.BeginSnapshotWrite())
	require.EqualValues(t, 1, cache.RegistrationGeneration())
}

func TestDelayedSnapshotPublicationCannotReleaseNewWriterFence(t *testing.T) {
	cache := NewStateCache()
	live := &Applier{stateCache: cache, sidecarPath: filepath.Join(t.TempDir(), "keys.json"), snapshotRegistrationAuthority: true}
	exchange := func() *SnapshotGenerationGuard {
		g := live.LockSnapshotGeneration()
		defer g.Release()
		require.NoError(t, g.ExchangeSnapshot(func() error { return nil }))
		return g
	}
	first := exchange()
	second := exchange()
	first.CompletePublication()
	require.True(t, cache.SnapshotWritesFenced())
	second.CompletePublication()
	require.False(t, cache.SnapshotWritesFenced())
}
