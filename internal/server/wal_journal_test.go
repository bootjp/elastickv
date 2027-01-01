package server

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/encryptionwiring"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/monitoring"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestWALJournalOperatorServerRoundTrip(t *testing.T) {
	f := seedProvisionedMVCCGroup(t, false)
	registry := monitoring.NewRegistry(f.id, f.group.Address)
	commit := filepath.Join(f.dir, "mvcc-wal.commit")
	args := []string{"wal-journal", "convert", "--dir", f.dir, "--provision", f.provisionDir,
		"--group", strconv.FormatUint(f.group.ID, 10), "--raft-id", f.id, "--unencrypted", "--direction"}
	convert := func(direction string) error {
		t.Helper()
		handled, err := DispatchBootstrapOperator(append(args, direction), io.Discard)
		require.True(t, handled)
		return err
	}
	open := func(sidecar string) (*clusterbootstrap.GroupRuntime, error) {
		t.Helper()
		factory, err := newRaftFactory(noderuntime.RaftEngineEtcd, registry)
		require.NoError(t, err)
		r, _, err := buildShardGroups(f.id, f.root, []noderuntime.GroupSpec{f.group}, false, false,
			noderuntime.BootstrapConfig{}, factory, nil, kv.NewHLC(), nil, nil, nil, sidecar, encryptionwiring.WriteWiring{}, nil)
		if err != nil {
			return nil, err
		}
		require.Len(t, r, 1)
		t.Cleanup(r[0].Close)
		return r[0], nil
	}
	requireVersion := func(want int) {
		t.Helper()
		body, err := os.ReadFile(commit)
		require.NoError(t, err)
		var r struct{ Version int }
		require.NoError(t, json.Unmarshal(body, &r))
		require.Equal(t, want, r.Version)
	}

	require.Error(t, convert("upgrade"), "a pending provision cannot be converted")
	live, err := open("")
	require.NoError(t, err)
	requireVersion(0)
	require.Error(t, convert("upgrade"), "conversion requires a stopped replica")
	// Get a selected snapshot while the journal still uses v1.
	beforeApply := raftPhaseSamples(t, registry, "pipeline_apply")
	proposeWALJournalMarker(t, live, "before-conversion")
	require.Greater(t, raftPhaseSamples(t, registry, "pipeline_apply"), beforeApply)
	require.Eventually(t, func() bool { return live.Engine.Status().LastSnapshotIndex > 0 }, 10*time.Second, 20*time.Millisecond)
	live.Close()
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "10000")

	original, err := os.ReadFile(commit)
	require.NoError(t, err)
	err = convert("upgrade")
	if err != nil && err.Error() == "native WAL observer unavailable" && os.Getenv("ELASTICKV_REQUIRE_WAL_OBSERVER") != "1" {
		after, readErr := os.ReadFile(commit)
		require.NoError(t, readErr)
		require.Equal(t, original, after)
		return
	}
	require.NoError(t, err)
	checkWALJournalConversionRejections(t, f, commit)
	checkWALJournalSnapshotCLIRejection(t, f.dir, commit, convert)
	require.NoError(t, convert("upgrade"), "conversion is idempotent")
	requireVersion(2)

	_, err = open(filepath.Join(t.TempDir(), "keys.json"))
	require.ErrorContains(t, err, "unencrypted group")
	for _, verify := range []bool{false, true} {
		t.Setenv(walV2VerifyEverySaveEnv, strconv.FormatBool(verify))
		live, err = open("")
		require.NoError(t, err)
		before := raftPhaseSamples(t, registry, "wal_readback")
		key := "after-conversion-" + strconv.FormatBool(verify)
		payload, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{{Ts: 99,
			Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte(key), Value: []byte("v2")}},
		}}})
		require.NoError(t, err)
		_, err = live.Engine.Propose(t.Context(), payload)
		require.NoError(t, err)
		live.Close()
		after := raftPhaseSamples(t, registry, "wal_readback")
		if verify {
			require.Greater(t, after, before)
		} else {
			require.Equal(t, before, after)
		}
	}

	live, err = open("")
	require.NoError(t, err)
	value, err := live.Store.GetAt(t.Context(), []byte("after-conversion-false"), 99)
	require.NoError(t, err)
	require.Equal(t, "v2", string(value))
	live.Close()
	requireVersion(2)

	require.NoError(t, convert("rollback"))
	require.NoError(t, convert("rollback"), "rollback is idempotent")
	requireVersion(0)
	live, err = open("")
	require.NoError(t, err)
	value, err = live.Store.GetAt(t.Context(), []byte("after-conversion-true"), 99)
	require.NoError(t, err)
	require.Equal(t, "v2", string(value))
	live.Close()
	t.Setenv(walV2VerifyEverySaveEnv, strconv.FormatBool(false))
	require.NoError(t, convert("upgrade"))
	checkWALJournalInitialInspection(t, f, commit, open)

}

func raftPhaseSamples(t *testing.T, registry *monitoring.Registry, phase string) uint64 {
	t.Helper()
	families, err := registry.Gatherer().Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "elastickv_raft_phase_duration_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "phase" && label.GetValue() == phase {
					return metric.GetHistogram().GetSampleCount()
				}
			}
		}
	}
	t.Fatalf("Raft phase histogram %q is missing", phase)
	return 0
}

func checkWALJournalConversionRejections(t *testing.T, f provisionedMVCCGroupFixture, commit string) {
	t.Helper()
	canonical, err := os.ReadFile(commit)
	require.NoError(t, err)
	check := func(id, unencrypted, message string, expected []byte) {
		t.Helper()
		args := []string{"wal-journal", "convert", "--dir", f.dir, "--provision", f.provisionDir,
			"--group", strconv.FormatUint(f.group.ID, 10), "--raft-id", id, "--direction", "rollback"}
		if unencrypted != "" {
			args = append(args, unencrypted)
		}
		handled, err := DispatchBootstrapOperator(args, io.Discard)
		require.True(t, handled)
		require.ErrorContains(t, err, message)
		body, err := os.ReadFile(commit)
		require.NoError(t, err)
		require.Equal(t, expected, body)
	}

	check(f.id, "", "explicit --unencrypted", canonical)
	check("wrong-replica", "--unencrypted", "different Raft group or replica", canonical)
	for _, name := range []string{"keys.json", "keys.json.tmp", "encryption/keys.json", "encryption/keys.json.tmp"} {
		sidecar := filepath.Join(f.dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(sidecar), 0o700))
		require.NoError(t, os.WriteFile(sidecar, []byte("{}"), 0o600))
		check(f.id, "--unencrypted", "local encryption sidecar", canonical)
		require.NoError(t, os.Remove(sidecar))
	}
	marker := filepath.Join(f.dir, "raft-engine")
	require.NoError(t, os.Rename(marker, marker+".saved"))
	require.NoError(t, os.Symlink("raft-engine.saved", marker))
	check(f.id, "--unencrypted", "server-readable engine marker", canonical)
	require.NoError(t, os.Remove(marker))
	require.NoError(t, os.Rename(marker+".saved", marker))

	stage := filepath.Join(f.dir, ".mvcc-received-wal")
	require.NoError(t, os.Mkdir(stage, 0o700))
	check(f.id, "--unencrypted", "snapshot generation exchange", canonical)
	require.NoError(t, os.Remove(stage))

	corrupted := []byte("{")
	require.NoError(t, os.WriteFile(commit, corrupted, 0o600))
	check(f.id, "--unencrypted", "unexpected end of JSON input", corrupted)
	require.NoError(t, os.WriteFile(commit, canonical, 0o600))
}

func TestWALJournalSnapshotEncryptionBoundary(t *testing.T) {
	for _, tc := range []struct {
		name       string
		cutover    uint64
		checkpoint bool
	}{
		{name: "plaintext"},
		{name: "cutover only", cutover: 7},
		{name: "checkpoint only", checkpoint: true},
		{name: "both", cutover: 7, checkpoint: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := verifyPlainWALSnapshot(bytes.NewReader(walJournalTestSnapshotHeader(tc.cutover, tc.checkpoint)))
			if tc.cutover != 0 || tc.checkpoint {
				require.ErrorContains(t, err, "does not support an encryption snapshot checkpoint")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func walJournalTestSnapshotHeader(cutover uint64, checkpoint bool) []byte {
	payload := binary.BigEndian.AppendUint64(nil, 100)
	payload = binary.BigEndian.AppendUint64(payload, cutover)
	if checkpoint {
		payload = append(payload, "EKVENCP1"...)
		payload = binary.BigEndian.AppendUint64(payload, 8)
		state := [32]byte{1}
		payload = append(payload, state[:]...)
	}
	header := binary.BigEndian.AppendUint16([]byte("EKVTHLC2"), uint16(len(payload)))
	return append(header, payload...)
}

type walJournalTestReceipt struct {
	Binding  struct{ Generation [16]byte }
	Sequence uint64
	Boundary struct {
		SnapshotIndex, SnapshotTerm, Commit uint64
		LastSegment                         string
		LastRecordEnd                       int64
	}
}

func readWALJournalTestReceipt(t *testing.T, path string) ([]byte, walJournalTestReceipt) {
	t.Helper()
	body, err := os.ReadFile(path)
	require.NoError(t, err)
	var receipt walJournalTestReceipt
	require.NoError(t, json.Unmarshal(body, &receipt))
	return body, receipt
}

func checkWALJournalSnapshotCLIRejection(t *testing.T, dir, commit string, convert func(string) error) {
	t.Helper()
	before, receipt := readWALJournalTestReceipt(t, commit)
	base := receipt.Boundary
	require.NotZero(t, base.SnapshotIndex)
	snapDir := filepath.Join(dir, "snap")
	path := filepath.Join(snapDir, fmt.Sprintf("%016x-%016x.snap", base.SnapshotTerm, base.SnapshotIndex))
	original, err := os.ReadFile(path)
	require.NoError(t, err)
	defer func() { require.NoError(t, os.WriteFile(path, original, 0o600)) }()
	logger := zap.NewNop()
	snapshot, err := snap.Read(logger, path)
	require.NoError(t, err)
	snapshot.Data = walJournalTestSnapshotHeader(0, true)
	require.NoError(t, snap.New(logger, snapDir).SaveSnap(snapshot))
	require.ErrorContains(t, convert("rollback"), "does not support an encryption snapshot checkpoint")
	after, err := os.ReadFile(commit)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

type walJournalInspectionEvent struct {
	Message    string `json:"msg"`
	Generation string `json:"generation"`
	Commit     uint64 `json:"commit"`
	Mode       string `json:"mode"`
	Group      uint64 `json:"group_id"`
	Replica    uint64 `json:"replica_id"`
	Sequence   uint64 `json:"sequence"`
}

type walJournalInspectionLog chan walJournalInspectionEvent

func (events walJournalInspectionLog) Write(body []byte) (int, error) {
	var event walJournalInspectionEvent
	if json.Unmarshal(body, &event) == nil && event.Message == "WAL v2 initial inspection completed" {
		select {
		case events <- event:
		default:
		}
	}
	return len(body), nil
}

func checkWALJournalInitialInspection(t *testing.T, f provisionedMVCCGroupFixture, commit string, open func(string) (*clusterbootstrap.GroupRuntime, error)) {
	t.Helper()
	_, before := readWALJournalTestReceipt(t, commit)
	events := make(walJournalInspectionLog, 4)
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(events, nil)))
	defer slog.SetDefault(previous)
	live, err := open("")
	require.NoError(t, err)
	select {
	case event := <-events:
		require.Equal(t, f.group.ID, event.Group)
		require.Equal(t, raftengine.DeriveNodeID(f.id), event.Replica)
		require.Equal(t, "background", event.Mode)
		_, current := readWALJournalTestReceipt(t, commit)
		require.Equal(t, fmt.Sprintf("%x", before.Binding.Generation), event.Generation)
		require.Positive(t, event.Commit)
		require.GreaterOrEqual(t, event.Commit, before.Boundary.Commit)
		require.LessOrEqual(t, event.Commit, current.Boundary.Commit)
		require.GreaterOrEqual(t, event.Sequence, before.Sequence)
		require.LessOrEqual(t, event.Sequence, current.Sequence)
	case <-time.After(15 * time.Second):
		t.Fatal("converted server did not log its initial WAL inspection")
	}
	live.Close()
}

func proposeWALJournalMarker(t *testing.T, live *clusterbootstrap.GroupRuntime, marker string) {
	t.Helper()
	payload, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{{Ts: 120,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte(marker), Value: []byte(marker)}},
	}}})
	require.NoError(t, err)
	_, err = live.Engine.Propose(t.Context(), payload)
	require.NoError(t, err)
}
