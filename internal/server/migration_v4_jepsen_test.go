package server

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

type protectedV4JepsenRun struct {
	movedWrites atomic.Uint64
	done        chan struct{}
	err         error
}

type protectedV4JepsenLog struct {
	run     *protectedV4JepsenRun
	partial []byte
}

func (log *protectedV4JepsenLog) Write(raw []byte) (int, error) {
	written := len(raw)
	for len(raw) > 0 {
		line, rest, complete := bytes.Cut(raw, []byte{'\n'})
		log.partial = append(log.partial, line...)
		if !complete {
			break
		}
		if bytes.Contains(log.partial, []byte("\t:ok\t:txn\t")) && bytes.Contains(log.partial, []byte(`[:append "z-`)) {
			log.run.movedWrites.Add(1)
		}
		log.partial = log.partial[:0]
		raw = rest
	}
	return written, nil
}

func startProtectedV4Jepsen(t *testing.T, ctx context.Context, ingress *redis.Client) *protectedV4JepsenRun {
	t.Helper()
	if os.Getenv("ELASTICKV_PROTECTED_V4_JEPSEN") != "1" {
		return nil
	}
	host, port, err := net.SplitHostPort(ingress.Options().Addr)
	require.NoError(t, err)
	lein := os.Getenv("LEIN")
	if lein == "" {
		lein = "lein"
	}
	workload, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	command := exec.CommandContext(workload, lein, "run", "-m", "elastickv.redis-gc-workload",
		"--local", "--host", host, "--ports", port, "--topology", "protected-v4",
		"--time-limit", "40", "--rate", "20", "--concurrency", "6", "--key-count", "24", "--max-writes-per-key", "128")
	command.Dir = filepath.Join("..", "..", "jepsen")
	run := &protectedV4JepsenRun{done: make(chan struct{})}
	log := io.MultiWriter(os.Stdout, &protectedV4JepsenLog{run: run})
	command.Stdout, command.Stderr = log, log
	require.NoError(t, command.Start())
	go func() {
		defer close(run.done)
		run.err = command.Wait()
	}()
	t.Cleanup(func() {
		cancel()
		<-run.done
	})
	return run
}

func (run *protectedV4JepsenRun) waitForMovedWrite(t *testing.T, ctx context.Context, after uint64) {
	t.Helper()
	attempt, stop := context.WithTimeout(ctx, time.Minute)
	defer stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for run.movedWrites.Load() <= after {
		select {
		case <-run.done:
			require.NoError(t, run.err)
			t.Fatal("Jepsen finished before the next successful moved-range EXEC write")
		case <-attempt.Done():
			t.Fatal("Jepsen did not confirm a moved-range EXEC write before the deadline")
		case <-ticker.C:
		}
	}
}

func TestProtectedV4JepsenLogCountsOnlySuccessfulMovedAppends(t *testing.T) {
	t.Parallel()
	run := &protectedV4JepsenRun{}
	log := &protectedV4JepsenLog{run: run}
	_, err := log.Write([]byte("3\t:ok\t:txn\t[[:append \"a-1\" 1]]\n5\t:info\t:txn\t[[:append \"z-1\" 1]]\n"))
	require.NoError(t, err)
	require.Zero(t, run.movedWrites.Load())
	_, err = log.Write([]byte("7\t:ok\t:txn\t[[:append "))
	require.NoError(t, err)
	require.Zero(t, run.movedWrites.Load())
	_, err = log.Write([]byte("\"z-1\" 2]]\n"))
	require.NoError(t, err)
	require.EqualValues(t, 1, run.movedWrites.Load())
}
