package kv

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/rawtrace"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func TestRawApplyTraceReportsPerRequestVerdictsWithoutPayload(t *testing.T) {
	t.Setenv("ELASTICKV_RAW_TRACE", "1")
	var output bytes.Buffer
	f := &kvFSM{
		log:                   slog.New(slog.NewJSONHandler(&output, nil)),
		pendingApplyIdx:       584,
		raftBootstrapIdentity: raftbootstrap.Identity{Group: 1},
	}
	reqs := []*pb.Request{
		{Ts: 10, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("private-key-a"), Value: []byte("private-value-a")}}},
		{Ts: 11, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("private-key-b"), Value: []byte("private-value-b")}}},
	}
	f.traceRawApply(reqs, &fsmApplyResponse{results: []error{nil, store.NewWriteConflictError(reqs[1].Mutations[0].Key)}})
	require.NotContains(t, output.String(), "private-key")
	require.NotContains(t, output.String(), "private-value")
	lines := bytes.Split(bytes.TrimSpace(output.Bytes()), []byte("\n"))
	require.Len(t, lines, 2)
	for i, line := range lines {
		var event map[string]any
		require.NoError(t, json.Unmarshal(line, &event))
		require.Equal(t, "raw apply trace", event["msg"])
		require.Equal(t, float64(1), event["group_id"])
		require.Equal(t, float64(584), event["entry_index"])
		require.Equal(t, rawtrace.Fingerprint(reqs[i].Mutations[0].Key), event["key_fp"])
		require.Equal(t, rawtrace.Fingerprint(reqs[i].Mutations[0].Value), event["value_fp"])
	}
	var first, second map[string]any
	require.NoError(t, json.Unmarshal(lines[0], &first))
	require.NoError(t, json.Unmarshal(lines[1], &second))
	require.Equal(t, "committed", first["outcome"])
	require.Equal(t, "rejected", second["outcome"])
	require.Equal(t, "write_conflict", second["failure_kind"])
	require.Equal(t, float64(10), first["commit_ts"])
	require.Equal(t, float64(11), second["commit_ts"])

	output.Reset()
	f.traceRawApply(reqs[:1], haltErr(errors.New("disk error")))
	require.Contains(t, output.String(), `"outcome":"halted"`)

	output.Reset()
	t.Setenv("ELASTICKV_RAW_TRACE", "0")
	f.traceRawApply(reqs[:1], nil)
	require.Empty(t, output.String())
}

func TestRawApplyTraceFollowsFSMCommit(t *testing.T) {
	t.Setenv("ELASTICKV_RAW_TRACE", "1")
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	var output bytes.Buffer
	f.log = slog.New(slog.NewJSONHandler(&output, nil))
	f.SetApplyIndex(584)
	req := &pb.Request{Ts: 20, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("private-key"), Value: []byte("private-value")}}}
	require.NoError(t, applyFSMRequest(t, f, req))
	got, err := st.GetAt(t.Context(), req.Mutations[0].Key, 20)
	require.NoError(t, err)
	require.Equal(t, req.Mutations[0].Value, got)
	require.Contains(t, output.String(), `"entry_index":584`)
	require.Contains(t, output.String(), `"commit_ts":20`)
	require.Contains(t, output.String(), `"outcome":"committed"`)
}
