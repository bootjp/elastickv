package server

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func startProtectedV4Jepsen(t *testing.T, ctx context.Context, ingress *redis.Client) (wait func(), finished <-chan struct{}) {
	t.Helper()
	if os.Getenv("ELASTICKV_PROTECTED_V4_JEPSEN") != "1" {
		return func() {}, nil
	}
	host, port, err := net.SplitHostPort(ingress.Options().Addr)
	require.NoError(t, err)
	lein := os.Getenv("LEIN")
	if lein == "" {
		lein = "lein"
	}
	workload, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	run := exec.CommandContext(workload, lein, "run", "-m", "elastickv.redis-gc-workload",
		"--local", "--host", host, "--ports", port, "--topology", "protected-v4",
		"--time-limit", "40", "--rate", "20", "--concurrency", "6", "--key-count", "24", "--max-writes-per-key", "128")
	run.Dir = filepath.Join("..", "..", "jepsen")
	run.Stdout, run.Stderr = os.Stdout, os.Stderr
	require.NoError(t, run.Start())
	done := make(chan struct{})
	var result error
	go func() {
		defer close(done)
		result = run.Wait()
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return func() {
		<-done
		require.NoError(t, result)
	}, done
}
