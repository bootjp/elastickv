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
	published := false
	t.Cleanup(func() {
		close(publish)
		select {
		case err := <-finished:
			if published {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, context.Canceled)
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
	published = true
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
	return startConfigurationPeerPipe(func(publish <-chan []byte) (io.WriteCloser, error) {
		return openConfigurationPeerPipe(path, publish)
	})
}

func startConfigurationPeerPipe(open func(<-chan []byte) (io.WriteCloser, error)) (<-chan error, <-chan error, chan<- []byte) {
	entered, finished := make(chan error, 1), make(chan error, 1)
	publish := make(chan []byte, 1)
	go func() {
		writer, err := open(publish)
		entered <- err
		if err != nil {
			finished <- err
			return
		}
		finished <- finishConfigurationPeerPipe(writer, publish)
	}()
	return entered, finished, publish
}

func finishConfigurationPeerPipe(writer io.WriteCloser, publish <-chan []byte) error {
	data, ok := <-publish
	if !ok {
		if err := writer.Close(); err != nil {
			return err
		}
		return context.Canceled
	}
	_, err := io.Copy(writer, bytes.NewReader(data))
	return errors.CombineErrors(err, writer.Close())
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
	closeReader := sync.OnceFunc(func() { require.NoError(t, unix.Close(fd)) })
	t.Cleanup(closeReader)

	entered, finished, publish := holdConfigurationPeerPipe(path)
	cancel := sync.OnceFunc(func() { close(publish) })
	t.Cleanup(cancel)
	require.NoError(t, storageLifecycleReceive(t, entered))
	closeReader()
	cancel()
	require.ErrorIs(t, storageLifecycleReceive(t, finished), context.Canceled)
}

func runConfigurationPeerWriter(t *testing.T, writer io.WriteCloser, payload string) error {
	t.Helper()
	entered, finished, publish := startConfigurationPeerPipe(func(<-chan []byte) (io.WriteCloser, error) {
		return writer, nil
	})
	cancel := sync.OnceFunc(func() { close(publish) })
	t.Cleanup(cancel)
	require.NoError(t, storageLifecycleReceive(t, entered))
	if payload != "" {
		publish <- []byte(payload)
	}
	cancel()
	return storageLifecycleReceive(t, finished)
}

func TestConfigurationPeerPipeReportsOpenFailure(t *testing.T) {
	entered, finished, publish := holdConfigurationPeerPipe(peersFilePath(t.TempDir()))
	defer close(publish)
	require.ErrorIs(t, storageLifecycleReceive(t, entered), os.ErrNotExist)
	require.ErrorIs(t, storageLifecycleReceive(t, finished), os.ErrNotExist)
}

func TestConfigurationPeerPipeReportsDisconnectedWrite(t *testing.T) {
	// A named FIFO can have incidental readers. Use a private pipe so
	// closing this reader guarantees there is no one left to receive.
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	require.NoError(t, reader.Close())
	require.ErrorIs(t, runConfigurationPeerWriter(t, writer, "saved metadata"), unix.EPIPE)
	require.ErrorIs(t, writer.Close(), os.ErrClosed)
}

type peerPipeCloseFailure struct {
	bytes.Buffer
	writeErr error
	closeErr error
	closes   int
}

func (w *peerPipeCloseFailure) Write(p []byte) (int, error) {
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	return w.Buffer.Write(p)
}

func (w *peerPipeCloseFailure) Close() error {
	w.closes++
	return w.closeErr
}

func TestConfigurationPeerPipeReportsCloseFailure(t *testing.T) {
	for _, payload := range []string{"", "saved metadata"} {
		closeErr := errors.New("peer pipe close failed")
		writer := &peerPipeCloseFailure{closeErr: closeErr}
		err := runConfigurationPeerWriter(t, writer, payload)
		require.ErrorIs(t, err, closeErr)
		require.NotErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, writer.closes)
		require.Equal(t, payload, writer.String())
	}
}

func TestConfigurationPeerPipePreservesWriteFailureOnClose(t *testing.T) {
	writeErr := errors.New("peer metadata transfer interrupted")
	writer := &peerPipeCloseFailure{writeErr: writeErr, closeErr: unix.EIO}
	err := runConfigurationPeerWriter(t, writer, "unsaved metadata")
	require.ErrorIs(t, err, writeErr)
	require.Equal(t, 1, writer.closes)
	require.Zero(t, writer.Len())
}

func TestConfigurationPeerPipeClosesConnectedWriter(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload string
		wantErr error
	}{
		{name: "cancel", wantErr: context.Canceled},
		{name: "publish", payload: "saved metadata"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Only this reader can receive bytes on this pipe.
			reader, writer, err := os.Pipe()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reader.Close()) })
			t.Cleanup(func() { _ = writer.Close() })
			require.ErrorIs(t, runConfigurationPeerWriter(t, writer, tc.payload), tc.wantErr)
			// Verify closure before ReadAll so a leak cannot hang this test.
			require.ErrorIs(t, writer.Close(), os.ErrClosed)
			got, err := io.ReadAll(reader)
			require.NoError(t, err)
			require.Equal(t, tc.payload, string(got))
		})
	}
}
