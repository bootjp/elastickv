package perfcheck

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMeasurementContainerIsRemovedAfterCancellation(t *testing.T) {
	root := t.TempDir()
	t.Setenv("PATH", root+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("PERFCHECK_TEST_DOCKER", root)
	id := strings.Repeat("a", 64)
	t.Setenv("PERFCHECK_TEST_ID", id)
	contents := `#!/bin/sh
case "$1" in
    create) printf '%s\n' "$PERFCHECK_TEST_ID" ;;
    start)
        printf '%s\n' "$*" > "$PERFCHECK_TEST_DOCKER/started"
        exec sleep 30
        ;;
    rm) printf '%s\n' "$*" > "$PERFCHECK_TEST_DOCKER/removed" ;;
    *) exit 99 ;;
esac
`
	require.NoError(t, os.WriteFile(filepath.Join(root, "docker"), []byte(contents), dirMode))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := runContainer(ctx, filepath.Join(root, "docker.log"), "test-image")
		done <- err
	}()
	started := filepath.Join(root, "started")
	require.Eventually(t, func() bool {
		_, err := os.Stat(started)
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("container cleanup did not finish after cancellation")
	}
	removed, err := os.ReadFile(filepath.Join(root, "removed"))
	require.NoError(t, err)
	require.Equal(t, "rm --force --volumes "+id+"\n", string(removed))
}
