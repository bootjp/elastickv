package server

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/kv"
	"github.com/stretchr/testify/require"
)

// This opt-in test needs Leiningen and the JSON-line client. It exercises the
// public API on three real protected voters, not the single-voter RPC fixture.
func TestVersionCASJepsenStress(t *testing.T) {
	secondsText := os.Getenv("ELASTICKV_CAS_JEPSEN_SECONDS")
	if secondsText == "" {
		t.Skip("set ELASTICKV_CAS_JEPSEN_SECONDS and ELASTICKV_CAS_JEPSEN_CLIENT to run")
	}
	seconds, err := strconv.Atoi(secondsText)
	require.NoError(t, err)
	require.GreaterOrEqual(t, seconds, 30)
	require.LessOrEqual(t, seconds, 1800)
	client := os.Getenv("ELASTICKV_CAS_JEPSEN_CLIENT")
	require.NotEmpty(t, client)
	client, err = filepath.Abs(client)
	require.NoError(t, err)
	lein, err := exec.LookPath("lein")
	require.NoError(t, err)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")

	base := t.TempDir()
	identities := multiEnablementIdentities(t, base)
	processes := startVersionCASStressCluster(t, base, identities)
	defer multiEnablementStop(t, processes)
	ctx, cancel := context.WithTimeout(t.Context(), time.Duration(seconds+180)*time.Second)
	defer cancel()
	ports := make([]string, 0, len(identities))
	for _, identity := range identities {
		ports = append(ports, strings.TrimPrefix(identity.address, "127.0.0.1:"))
	}
	args := []string{"-o"}
	if source := os.Getenv("ELASTICKV_JEPSEN_REDIS_SOURCE"); source != "" {
		args = append(args, "update-in", ":source-paths", "conj", strconv.Quote(source), "--")
	}
	args = append(args, "run", "-m", "elastickv.grpc-workload", "--local", "--host", "127.0.0.1",
		"--nodes", "n1,n2,n3", "--grpc-ports", strings.Join(ports, ","), "--grpc-api", "version-cas",
		"--grpc-tls-ca-file", identities[0].raw.CA, "--grpc-client-bin", client,
		"--concurrency", "6", "--rate", "10", "--time-limit", secondsText)
	command := exec.CommandContext(ctx, lein, args...)
	command.Dir = filepath.Join("..", "..", "jepsen")
	command.Stdout, command.Stderr = os.Stdout, os.Stderr
	t.Logf("Jepsen parameters: duration=%ds rate=10 concurrency=6 voters=3 TLS=true; histories: jepsen/store", seconds)
	require.NoError(t, command.Start())
	waited := false
	defer func() {
		if !waited {
			_ = command.Process.Kill()
			_ = command.Wait()
		}
	}()
	// Leave startup and seed time before stopping a follower. Admission must
	// reject uncertain capability evidence while it is down and recover later.
	timer := time.NewTimer(time.Duration(seconds/2) * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-timer.C:
	}
	leader := multiEnablementLeader(t, processes)
	for i, process := range processes {
		if process == leader {
			continue
		}
		t.Logf("restarting follower %s with the same WAL and Pebble data", identities[i].id)
		multiEnablementStop(t, []*multiEnablementProcess{process})
		time.Sleep(2 * time.Second)
		servers, err := leader.runtime.Engine.Configuration(ctx)
		require.NoError(t, err)
		processes[i] = multiEnablementStartMember(t, base, identities[i], servers.Servers, true)
		require.Eventually(t, processes[i].runtime.PublicReady, bootstrapE2EWaitTimeout, 10*time.Millisecond)
		break
	}
	err = command.Wait()
	waited = true
	require.NoError(t, err, "Jepsen must return valid=true, not false or unknown")
	for _, process := range processes {
		require.Eventually(t, process.runtime.PublicReady, bootstrapE2EWaitTimeout, 10*time.Millisecond)
	}
}

func startVersionCASStressCluster(t *testing.T, base string, identities []*multiEnablementIdentity) []*multiEnablementProcess {
	t.Helper()
	legacy := multiEnablementStart(t, base, identities, false)
	multiEnablementPopulate(t, legacy)
	multiEnablementStop(t, legacy)
	manifest := multiEnablementBaseline(t, identities)
	acks := make([][]byte, 0, len(identities))
	for _, identity := range identities {
		acks = append(acks, multiEnablementPrepareAck(t, identity, manifest))
	}
	payload, err := clusterbootstrap.AssembleBootstrapActivation(manifest, manifest.BaselineContext, acks)
	require.NoError(t, err)
	activationPath := filepath.Join(t.TempDir(), "activation.bin")
	require.NoError(t, os.WriteFile(activationPath, payload, 0o600))
	for _, identity := range identities {
		identity.raw.ActivationFile = activationPath
		multiEnablementWriteConfig(t, identity)
	}
	processes := multiEnablementStart(t, base, identities, true)
	leader := multiEnablementLeader(t, processes)
	clusterbootstrap.StartBootstrapActivationWorkers(leader.ctx, leader.eg,
		[]*clusterbootstrap.GroupRuntime{leader.runtime}, map[uint64]*kv.ShardGroup{1: leader.shard})
	multiEnablementAssertActivePolicy(t, processes, manifest)
	ctx, cancel := context.WithTimeout(t.Context(), bootstrapE2EWaitTimeout)
	defer cancel()
	_, err = leader.coordinate.Dispatch(ctx, &kv.OperationGroup[kv.OP]{Elems: []*kv.Elem[kv.OP]{
		{Op: kv.Put, Key: []byte("protected-key"), Value: []byte("replicated-protected")},
	}})
	require.NoError(t, err)
	multiEnablementVersionCAS(t, processes, leader)
	t.Logf("protected CAS admission active on %d voters", len(processes))
	return processes
}
