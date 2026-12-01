package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/casbenchmark/meter"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestFailedMeterCollectionPreservesHistoryAndEndsReachableWindows(t *testing.T) {
	t.Parallel()
	output := t.TempDir()
	root, err := os.OpenRoot(output)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })
	var good, bad atomic.Int32
	c := &campaign{config: campaignConfig{Output: output}, root: root, connections: map[string]*grpc.ClientConn{
		"good": windowTestConnection(t, false, &good), "bad": windowTestConnection(t, true, &bad),
	}}
	spec := trialSpec{Name: "failed-window", Arm: armCAS, Cell: cellPrimary, Rate: 1, Duration: time.Second}
	records := []eventRecord{{arrival: arrival{ID: 0, Key: 0}, Outcome: outcomeUnknown, EndNS: int64(time.Second),
		Attempts: []attemptRecord{{Expected: 7, Result: outcomeUnknown, Code: codes.DeadlineExceeded.String()}}}}
	summary := summarize(spec, records, time.Second)
	require.Error(t, c.finishWindow(t.Context(), spec, records, summary))
	for _, file := range []string{spec.Name + ".jsonl", spec.Name + ".summary.json", spec.Name + ".meters.json", spec.Name + ".meter-errors.json"} {
		require.FileExists(t, filepath.Join(output, file))
	}
	var record eventRecord
	body, err := os.ReadFile(filepath.Join(output, spec.Name+".jsonl"))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(body, &record))
	require.Equal(t, records[0], record)
	var saved trialSummary
	body, err = os.ReadFile(filepath.Join(output, spec.Name+".summary.json"))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(body, &saved))
	require.Equal(t, summary, saved)
	var meters map[string]meter.Result
	body, err = os.ReadFile(filepath.Join(output, spec.Name+".meters.json"))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(body, &meters))
	require.Contains(t, meters, "good")
	require.NotContains(t, meters, "bad")
	var failures map[string]string
	body, err = os.ReadFile(filepath.Join(output, spec.Name+".meter-errors.json"))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(body, &failures))
	require.Contains(t, failures["bad"], codes.Unavailable.String())
	require.EqualValues(t, 1, good.Load())
	require.EqualValues(t, 1, bad.Load())
	require.False(t, c.report().Passed)
}

func windowTestConnection(t *testing.T, fail bool, calls *atomic.Int32) *grpc.ClientConn {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		request := new(wrapperspb.StringValue)
		if err := stream.RecvMsg(request); err != nil {
			return err
		}
		calls.Add(1)
		if fail {
			return status.Error(codes.Unavailable, "node lost")
		}
		body, err := json.Marshal(meter.Result{Name: "failed-window"})
		if err != nil {
			return err
		}
		return stream.SendMsg(wrapperspb.Bytes(body))
	}))
	done := make(chan struct{})
	go func() { _ = server.Serve(listener); close(done) }()
	t.Cleanup(func() {
		server.Stop()
		require.NoError(t, listener.Close())
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("window test server did not stop")
		}
	})
	conn, err := grpc.NewClient("passthrough:///window-test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return conn
}
