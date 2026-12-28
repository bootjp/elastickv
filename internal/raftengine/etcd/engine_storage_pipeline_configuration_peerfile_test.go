//go:build unix

package etcd

import (
	"bytes"
	"context"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestEnginePipelineConfigurationRealPeerMetadataIODoesNotBlockOwner(t *testing.T) {
	h, _, gate, _ := newPipelineConfigurationRuntime(t, "record", nil, false)
	proposeNativePipelineConfiguration(t, h, true)
	index := asyncStorageAwait(t, h, gate.entered, "configuration before disk peer metadata")
	path := peersFilePath(h.engine.dataDir)
	previous, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, os.Remove(path))
	require.NoError(t, unix.Mkfifo(path, 0o600))
	entered, finished, publish := holdConfigurationPeerPipe(path)
	t.Cleanup(func() {
		close(publish)
		select {
		case err := <-finished:
			if !errors.Is(err, context.Canceled) {
				require.NoError(t, err)
			}
		case <-time.After(5 * time.Second):
			t.Error("peer metadata pipe writer did not join")
		}
	})
	gate.unblock()
	// A successful nonblocking open means the FIFO has a reader. Withhold
	// the bytes until we verify heartbeat progress during the peer-file read.
	require.NoError(t, asyncStorageAwait(t, h, entered, "actual peer metadata reader"))
	h.verifyBlockedHeartbeats(t, func() {
		require.Less(t, h.engine.AppliedIndex(), index)
		require.Less(t, h.engine.currentConfigIndex(), index)
		require.True(t, h.engine.LastQuorumAck().IsZero())
	})
	publish <- previous
	result := asyncStorageAwait(t, h, h.propose([]byte("after-configuration")), "tail after real peer-file I/O")
	require.NoError(t, result.err)
	require.Equal(t, index, h.engine.currentConfigIndex())
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.True(t, info.Mode().IsRegular(), "the actual atomic peer-file replacement must complete")
}

// Send the metadata only after entered reports a connection. Closing publish
// without sending cancels the writer, even if it has already opened the FIFO.
func holdConfigurationPeerPipe(path string) (<-chan error, <-chan error, chan<- []byte) {
	entered, finished := make(chan error, 1), make(chan error, 1)
	publish := make(chan []byte, 1)
	go func() {
		writer, err := openConfigurationPeerPipe(path, publish)
		entered <- err
		if err != nil {
			finished <- err
			return
		}
		data, ok := <-publish
		if ok {
			_, err = io.Copy(writer, bytes.NewReader(data))
		}
		err = errors.CombineErrors(err, writer.Close())
		if !ok && err == nil {
			err = context.Canceled
		}
		finished <- err
	}()
	return entered, finished, publish
}

func openConfigurationPeerPipe(path string, publish <-chan []byte) (*os.File, error) {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-publish:
			return nil, context.Canceled
		default:
		}
		writer, err := os.OpenFile(path, os.O_WRONLY|unix.O_NONBLOCK, 0)
		if !errors.Is(err, unix.ENXIO) {
			return writer, err
		}
		select {
		case <-publish:
			return nil, context.Canceled
		case <-ticker.C:
		}
	}
}

func TestEnginePipelineConfigurationPeerPipeJoinsAfterEarlyFailure(t *testing.T) {
	failure := errors.New("configuration record failed before peer metadata reader")
	h, _, gate, _ := newPipelineConfigurationRuntime(t, "record", failure, false)
	proposeNativePipelineConfiguration(t, h, true)
	asyncStorageAwait(t, h, gate.entered, "actual configuration record before reader")
	path := peersFilePath(h.engine.dataDir)
	require.NoError(t, os.Remove(path))
	require.NoError(t, unix.Mkfifo(path, 0o600))
	_, finished, publish := holdConfigurationPeerPipe(path)
	joined := false
	cancel := sync.OnceFunc(func() { close(publish) })
	t.Cleanup(func() {
		cancel()
		if joined {
			return
		}
		// A failed regression must also join the original uncancellable helper.
		fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK, 0)
		require.NoError(t, err)
		defer unix.Close(fd)
		select {
		case <-finished:
		case <-time.After(5 * time.Second):
			t.Error("peer pipe rescue did not join writer")
		}
	})
	gate.unblock()
	select {
	case <-h.engine.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("configuration failure did not join before peer-file reader phase")
	}
	require.ErrorIs(t, h.engine.Err(), failure)
	cancel()
	select {
	case err := <-finished:
		joined = true
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Error("peer pipe writer did not join after cancellation before reader open")
	}
}

func TestConfigurationPeerPipeCancelsAfterReaderDisconnects(t *testing.T) {
	path := peersFilePath(t.TempDir())
	require.NoError(t, unix.Mkfifo(path, 0o600))
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK, 0)
	require.NoError(t, err)
	entered, finished, publish := holdConfigurationPeerPipe(path)
	select {
	case err = <-entered:
	case <-time.After(storageLifecycleTimeout):
		t.Error("peer pipe writer did not connect")
	}
	closeErr := unix.Close(fd)
	close(publish)
	result := storageLifecycleReceive(t, finished)
	require.NoError(t, err)
	require.NoError(t, closeErr)
	require.ErrorIs(t, result, context.Canceled)
}
