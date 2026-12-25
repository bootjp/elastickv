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

func runProtectedV4Jepsen(t *testing.T, ctx context.Context, ingress *redis.Client) {
	t.Helper()
	if os.Getenv("ELASTICKV_PROTECTED_V4_JEPSEN") != "1" {
		return
	}
	host, port, err := net.SplitHostPort(ingress.Options().Addr)
	require.NoError(t, err)
	lein := os.Getenv("LEIN")
	if lein == "" {
		lein = "lein"
	}
	run := exec.CommandContext(ctx, lein, "run", "-m", "elastickv.redis-gc-workload",
		"--local", "--host", host, "--ports", port, "--topology", "protected-v4",
		"--time-limit", "40", "--rate", "20", "--concurrency", "6", "--key-count", "24", "--max-writes-per-key", "128")
	run.Dir = filepath.Join("..", "..", "jepsen")
	run.Stdout, run.Stderr = os.Stdout, os.Stderr
	require.NoError(t, run.Run())
}
