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

func TestListApplyTraceDistinguishesHaltFromRejection(t *testing.T) {
	t.Setenv("ELASTICKV_LIST_TRACE", "1")
	t.Setenv("ELASTICKV_JEPSEN_LIST_FINGERPRINTS", "1")
	key, value := []byte("private-list"), []byte("private-token")
	for _, tc := range []struct {
		name    string
		err     error
		outcome string
	}{
		{"halt", errors.Wrap(errTxnAttemptReceiptRead, "probe"), "halted"},
		{"rejection", store.ErrWriteConflict, "rejected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			f := &kvFSM{log: slog.New(slog.NewJSONHandler(&output, nil)), shardGroupID: 7}
			muts := []*pb.Mutation{{Op: pb.Op_PUT, Key: store.ListItemKey(key, 15), Value: value}}
			f.traceListApply(muts, 10, 11, 0, 0, false, tc.err)
			var event map[string]any
			require.NoError(t, json.Unmarshal(output.Bytes(), &event))
			require.Equal(t, tc.outcome, event["outcome"])
			require.Equal(t, float64(7), event["group_id"])
			require.Equal(t, pb.Op_PUT.String(), event["op"])
			require.Equal(t, rawtrace.Fingerprint(key), event["key_fp"])
			require.Equal(t, rawtrace.Fingerprint(value), event["value_fp"])
			require.NotContains(t, output.String(), "private")
		})
	}
}

func TestListApplyTraceOmitsPayload(t *testing.T) {
	t.Setenv("ELASTICKV_LIST_TRACE", "1")
	f := newComposed1FSM(t, nil, 1)
	t.Cleanup(func() { require.NoError(t, f.store.Close()) })
	var output bytes.Buffer
	f.log = slog.New(slog.NewJSONHandler(&output, nil))
	f.SetApplyIndex(27)
	req := applyRouteContextTxn(pb.Phase_NONE, 10, 11, store.ListItemKey([]byte("private-key"), 15))
	req.Mutations[1].Value = []byte("private-value")
	require.NoError(t, applyObserverTestRequest(t, f, req))
	require.NotContains(t, output.String(), "private")
	require.Contains(t, output.String(), `"sequence":15`)
	require.Contains(t, output.String(), `"entry_index":27`)
	require.Contains(t, output.String(), `"outcome":"committed"`)
	output.Reset()
	t.Setenv("ELASTICKV_LIST_TRACE", "0")
	require.ErrorIs(t, applyObserverTestRequest(t, f, req), store.ErrWriteConflict)
	require.Empty(t, output.String())
}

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
		require.Equal(t, float64(i), event["request_index"])
		require.Equal(t, float64(0), event["mutation_index"])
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
	// Unprotected servers install the shard group without a bootstrap identity.
	f, ok := NewKvFSMWithHLC(st, NewHLC(), WithRouteHistory(WrapDistributionEngine(nil), 7)).(*kvFSM)
	require.True(t, ok)
	var output bytes.Buffer
	f.log = slog.New(slog.NewJSONHandler(&output, nil))
	f.SetApplyIndex(584)
	req := &pb.Request{Ts: 20, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("private-key"), Value: []byte("private-value")}}}
	require.NoError(t, applyFSMRequest(t, f, req))
	got, err := st.GetAt(t.Context(), req.Mutations[0].Key, 20)
	require.NoError(t, err)
	require.Equal(t, req.Mutations[0].Value, got)
	require.Contains(t, output.String(), `"group_id":7`)
	require.Contains(t, output.String(), `"entry_index":584`)
	require.Contains(t, output.String(), `"commit_ts":20`)
	require.Contains(t, output.String(), `"outcome":"committed"`)
}

func TestRawApplyTraceIdentifiesBatchPositions(t *testing.T) {
	t.Setenv("ELASTICKV_RAW_TRACE", "1")
	for _, tc := range []struct {
		name                   string
		shard, bootstrap, want uint64
	}{
		{"shard", 7, 0, 7},
		{"protected fallback", 0, 4, 4},
		{"shard is local owner", 7, 4, 7},
		{"unknown", 0, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			f := &kvFSM{log: slog.New(slog.NewJSONHandler(&buf, nil)), shardGroupID: tc.shard, raftBootstrapIdentity: raftbootstrap.Identity{Group: tc.bootstrap}}
			mut := &pb.Mutation{Op: pb.Op_PUT, Key: []byte("same"), Value: []byte("same")}
			f.traceRawApply([]*pb.Request{{IsTxn: true}, {Ts: 12, Mutations: []*pb.Mutation{nil, mut, mut}}}, nil)
			rows := bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n"))
			require.Len(t, rows, 2)
			for i, row := range rows {
				var event map[string]any
				require.NoError(t, json.Unmarshal(row, &event))
				require.Equal(t, float64(tc.want), event["group_id"])
				require.Equal(t, float64(1), event["request_index"])
				require.Equal(t, float64(i+1), event["mutation_index"])
			}
		})
	}
}

func TestListApplyTraceIdentifiesGroup(t *testing.T) {
	t.Setenv("ELASTICKV_LIST_TRACE", "1")
	t.Setenv("ELASTICKV_JEPSEN_LIST_FINGERPRINTS", "0")
	for _, tc := range []struct {
		name                   string
		shard, bootstrap, want uint64
	}{
		{"shard", 7, 0, 7},
		{"protected fallback", 0, 4, 4},
		{"shard is local owner", 7, 4, 7},
		{"unknown", 0, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			f := &kvFSM{
				log:                   slog.New(slog.NewJSONHandler(&output, nil)),
				shardGroupID:          tc.shard,
				raftBootstrapIdentity: raftbootstrap.Identity{Group: tc.bootstrap},
			}
			muts := []*pb.Mutation{{Op: pb.Op_PUT, Key: store.ListItemKey([]byte("list"), 15)}}
			f.traceListApply(muts, 10, 11, 0, 0, false, nil)
			var event map[string]any
			require.NoError(t, json.Unmarshal(output.Bytes(), &event))
			require.Equal(t, "list apply trace", event["msg"])
			require.Equal(t, float64(tc.want), event["group_id"])
		})
	}
}

func TestListApplyTraceSyntheticOnly(t *testing.T) {
	for _, tc := range []struct{ name, trace, fingerprints string }{
		{"trace only", "1", "0"},
		{"empty fingerprint flag", "1", ""},
		{"unexpected fingerprint flag", "1", "true"},
		{"fingerprints only", "0", "1"},
		{"synthetic workload", "1", "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("ELASTICKV_LIST_TRACE", tc.trace)
			t.Setenv("ELASTICKV_JEPSEN_LIST_FINGERPRINTS", tc.fingerprints)
			f := newComposed1FSM(t, nil, 9)
			t.Cleanup(func() { require.NoError(t, f.store.Close()) })
			var buf bytes.Buffer
			f.log = slog.New(slog.NewJSONHandler(&buf, nil))
			f.SetApplyIndex(27)
			first, second := []byte("private-first"), []byte("private-second")
			item := store.ListItemKey(first, 15)
			other := store.ListItemKey(second, 15)
			value := []byte("private-value")
			req := applyRouteContextTxn(pb.Phase_NONE, 10, 11, item)
			req.Mutations[1].Value = value
			req.Mutations = append(req.Mutations, &pb.Mutation{Op: pb.Op_PUT, Key: other, Value: value}, &pb.Mutation{Op: pb.Op_DEL, Key: item})
			require.NoError(t, applyObserverTestRequest(t, f, req))
			_, err := f.store.GetAt(t.Context(), item, 11)
			require.ErrorIs(t, err, store.ErrKeyNotFound)
			got, err := f.store.GetAt(t.Context(), other, 11)
			require.NoError(t, err)
			require.Equal(t, value, got)
			require.NotContains(t, buf.String(), "private")
			if tc.trace == "0" {
				require.Empty(t, buf.String())
				return
			}
			rows := bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n"))
			require.Len(t, rows, 3)
			for i, key := range [][]byte{first, second, first} {
				var event map[string]any
				require.NoError(t, json.Unmarshal(rows[i], &event))
				require.Equal(t, float64(9), event["group_id"])
				require.Equal(t, float64(15), event["sequence"])
				require.Equal(t, req.Mutations[i+1].Op.String(), event["op"])
				if tc.fingerprints != "1" {
					require.NotContains(t, event, "key_fp")
					require.NotContains(t, event, "value_fp")
					continue
				}
				require.Equal(t, rawtrace.Fingerprint(key), event["key_fp"])
				if req.Mutations[i+1].Op == pb.Op_PUT {
					require.Equal(t, rawtrace.Fingerprint(value), event["value_fp"])
				} else {
					require.NotContains(t, event, "value_fp")
				}
			}
		})
	}
}

func TestListApplyTraceRetryIsNotANewVersion(t *testing.T) {
	t.Setenv("ELASTICKV_LIST_TRACE", "1")
	t.Setenv("ELASTICKV_JEPSEN_LIST_FINGERPRINTS", "1")
	f := newComposed1FSM(t, nil, 7)
	t.Cleanup(func() { require.NoError(t, f.store.Close()) })
	var buf bytes.Buffer
	f.log = slog.New(slog.NewJSONHandler(&buf, nil))
	key := store.ListItemKey([]byte("synthetic-list"), 43)
	token := []byte("synthetic-token")
	require.NoError(t, applyFSMRequest(t, f, onePhaseReq(10, 20, 0, key, token)))
	buf.Reset()
	require.NoError(t, applyFSMRequest(t, f, onePhaseReq(30, 40, 20, key, token)))
	require.NotContains(t, buf.String(), "synthetic")
	var event map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &event))
	require.Equal(t, true, event["dedup"])
	require.Equal(t, float64(20), event["previous_ts"])
	require.Equal(t, rawtrace.Fingerprint(token), event["value_fp"])
	persisted, err := f.store.CommittedVersionAt(t.Context(), key, 40)
	require.NoError(t, err)
	require.False(t, persisted)
}

func TestListApplyTraceDistinctValues(t *testing.T) {
	t.Setenv("ELASTICKV_LIST_TRACE", "1")
	t.Setenv("ELASTICKV_JEPSEN_LIST_FINGERPRINTS", "1")
	f := newComposed1FSM(t, nil, 9)
	t.Cleanup(func() { require.NoError(t, f.store.Close()) })
	var output bytes.Buffer
	f.log = slog.New(slog.NewJSONHandler(&output, nil))
	keys := [][]byte{[]byte("private-first"), []byte("private-second")}
	values := [][]byte{[]byte("private-value-a"), []byte("private-value-b")}
	req := applyRouteContextTxn(pb.Phase_NONE, 10, 11, store.ListItemKey(keys[0], 15))
	req.Mutations[1].Value = values[0]
	req.Mutations = append(req.Mutations, &pb.Mutation{Op: pb.Op_PUT, Key: store.ListItemKey(keys[1], 15), Value: values[1]})
	require.NoError(t, applyObserverTestRequest(t, f, req))
	rows := bytes.Split(bytes.TrimSpace(output.Bytes()), []byte("\n"))
	require.Len(t, rows, len(keys))
	for i, row := range rows {
		var event map[string]any
		require.NoError(t, json.Unmarshal(row, &event))
		require.Equal(t, rawtrace.Fingerprint(keys[i]), event["key_fp"])
		require.Equal(t, rawtrace.Fingerprint(values[i]), event["value_fp"])
		got, err := f.store.GetAt(t.Context(), req.Mutations[i+1].Key, 11)
		require.NoError(t, err)
		require.Equal(t, values[i], got)
	}
	require.NotContains(t, output.String(), "private")
}

func TestListApplyTraceValueFingerprintFollowsOperation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		op    pb.Op
		value []byte
	}{
		{"empty put", pb.Op_PUT, []byte{}},
		{"delete with ignored value", pb.Op_DEL, []byte("private-ignored-value")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("ELASTICKV_LIST_TRACE", "1")
			t.Setenv("ELASTICKV_JEPSEN_LIST_FINGERPRINTS", "1")
			f := newComposed1FSM(t, nil, 9)
			t.Cleanup(func() { require.NoError(t, f.store.Close()) })
			var output bytes.Buffer
			f.log = slog.New(slog.NewJSONHandler(&output, nil))
			key := []byte("private-list")
			item := store.ListItemKey(key, 15)
			req := applyRouteContextTxn(pb.Phase_NONE, 10, 11, item)
			req.Mutations[1].Op = tc.op
			req.Mutations[1].Value = tc.value
			require.NoError(t, applyObserverTestRequest(t, f, req))
			got, err := f.store.GetAt(t.Context(), item, 11)
			if tc.op == pb.Op_PUT {
				require.NoError(t, err)
				require.Empty(t, got)
			} else {
				require.ErrorIs(t, err, store.ErrKeyNotFound)
			}
			var event map[string]any
			require.NoError(t, json.Unmarshal(output.Bytes(), &event))
			require.Equal(t, "committed", event["outcome"])
			require.Equal(t, tc.op.String(), event["op"])
			require.Equal(t, rawtrace.Fingerprint(key), event["key_fp"])
			if tc.op == pb.Op_PUT {
				require.Equal(t, rawtrace.Fingerprint(tc.value), event["value_fp"])
			} else {
				require.NotContains(t, event, "value_fp")
			}
			require.NotContains(t, output.String(), "private")
		})
	}
}
