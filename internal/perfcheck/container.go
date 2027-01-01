package perfcheck

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os/exec"
	"regexp"
	"strings"
	"time"
)

var containerID = regexp.MustCompile(`^[0-9a-f]{64}$`)

const (
	containerCreateTimeout  = 2 * time.Minute
	containerCleanupTimeout = 15 * time.Second
)

// runContainer acquires the container identity before attaching. The daemon
// can keep a container running after a canceled Docker CLI exits.
func runContainer(ctx context.Context, log string, args ...string) (exit int, err error) {
	if err := ctx.Err(); err != nil {
		return failedExit, fmt.Errorf("create measurement container: %w", err)
	}
	name := "elastickv-perfcheck-" + strings.ToLower(rand.Text())
	identity := name
	defer func() {
		if cleanupErr := removeContainer(ctx, identity); cleanupErr != nil {
			exit, err = failedExit, join(err, cleanupErr)
		}
	}()
	// Preserve the create response when the caller cancels, while bounding an
	// unresponsive daemon. The reserved name also covers an interrupted create.
	createCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), containerCreateTimeout)
	id, err := command(createCtx, "", "docker", append([]string{"create", "--name", name}, args...)...)
	cancel()
	if err != nil {
		return failedExit, err
	}
	if !containerID.MatchString(id) {
		return failedExit, errors.New("missing container ID from Docker")
	}
	identity = id
	if err := ctx.Err(); err != nil {
		return failedExit, fmt.Errorf("start measurement container: %w", err)
	}
	err = logged(ctx, "", log, "docker", "start", "--attach", id)
	if cancelErr := ctx.Err(); cancelErr != nil {
		return failedExit, fmt.Errorf("measurement container canceled: %w", cancelErr)
	}
	if err == nil {
		return 0, nil
	}
	var status *exec.ExitError
	if errors.As(err, &status) {
		return status.ExitCode(), nil
	}
	return failedExit, err
}

func removeContainer(ctx context.Context, identity string) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), containerCleanupTimeout)
	defer cancel()
	if _, err := command(cleanup, "", "docker", "rm", "--force", "--volumes", identity); err != nil &&
		!strings.Contains(err.Error(), "No such container") {
		return fmt.Errorf("clean up measurement container: %w", err)
	}
	return nil
}
