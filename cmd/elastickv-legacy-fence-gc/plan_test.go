package main

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestLegacyFenceCLIPlanBindsInputAndCheckpoint(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	key := []byte("!redis|txn-wide-hash|fixture")
	data := []byte("ff\n" + hex.EncodeToString(key) + "\n")
	opts := options{group: 1, rate: maxRate, candidates: filepath.Join(dir, "candidates.gz"), plan: filepath.Join(dir, "plan"),
		checkpoint: filepath.Join(dir, "checkpoint.json"), manifest: filepath.Join(dir, "dry-run.json"),
		capture: filepath.Join(dir, "fsm.db"), captureSnapshot: "fixture", writerEvidence: filepath.Join(dir, "writer.json")}
	writeGzipFixture(t, opts.candidates, data)
	writeJSONFixture(t, opts.manifest, captureManifest{Snapshot: opts.captureSnapshot, Count: 2, SHA: hexDigest(data)})
	writeJSONFixture(t, opts.checkpoint, checkpoint{Cursor: 1, Absent: 1})
	writeJSONFixture(t, opts.writerEvidence, writerEvidence{Snapshot: opts.captureSnapshot, CandidateSHA: hexDigest(data),
		LegacyRedisWriterOnly: true, Source: "test-seeded Redis fence"})
	st, err := store.NewPebbleStore(opts.capture)
	require.NoError(t, err)
	require.NoError(t, st.ApplyMutationsRaftAt(ctx, []*store.KVPairMutation{{Op: store.OpTypePut, Key: key}}, nil, 1, 2, 3))
	require.NoError(t, st.Close())

	client := &lostReplyFenceClient{t: t}
	in, err := loadInputs(opts)
	require.NoError(t, err)
	report, err := dryRun(ctx, client, opts, in)
	require.NoError(t, err)
	require.EqualValues(t, 1, report.Examined)
	require.EqualValues(t, 1, report.Eligible)
	require.Zero(t, client.applyCalls)
	opts.planSHA = report.PlanSHA
	applied, err := applyPlan(ctx, client, opts, in)
	require.NoError(t, err)
	require.EqualValues(t, 1, applied.Acknowledged)
	require.EqualValues(t, 1, applied.Retired)
	require.Equal(t, 1, client.applyCalls)
	applied, err = applyPlan(ctx, client, opts, in)
	require.NoError(t, err)
	require.EqualValues(t, 1, applied.Acknowledged)
	require.Equal(t, 1, client.applyCalls, "a restart must honor the replicated receipt")

	writeJSONFixture(t, opts.checkpoint, checkpoint{Cursor: 1, Deleted: 1})
	in, err = loadInputs(opts)
	require.NoError(t, err)
	_, err = applyPlan(ctx, client, opts, in)
	require.ErrorContains(t, err, "does not match")
	require.Equal(t, 1, client.applyCalls)
}

func TestLegacyFenceCLIAmbiguousBatchNeverSkips(t *testing.T) {
	client := &lostReplyFenceClient{t: t, noCommit: true}
	request := &pb.ApplyLegacyRedisFencesRequest{GroupId: 1, End: 1}
	_, err := applyWithReceipt(t.Context(), client, request)
	require.ErrorContains(t, err, "cursor unchanged")
	require.Equal(t, 1, client.applyCalls)
	require.Equal(t, 1, client.progressCalls)
}

type lostReplyFenceClient struct {
	t             *testing.T
	applyCalls    int
	progressCalls int
	receipt       *pb.LegacyRedisFenceReceipt
	noCommit      bool
}

func (f *lostReplyFenceClient) inspect(_ context.Context, req *pb.InspectLegacyRedisFencesRequest) (*pb.InspectLegacyRedisFencesResponse, error) {
	f.t.Helper()
	require.Len(f.t, req.GetCandidates(), 1)
	require.NotZero(f.t, req.GetCandidates()[0].GetCommitTs())
	return &pb.InspectLegacyRedisFencesResponse{Observations: []*pb.LegacyRedisFenceObservation{
		{Disposition: pb.LegacyRedisFenceDisposition_LEGACY_REDIS_FENCE_DISPOSITION_ELIGIBLE, CommitTs: req.GetCandidates()[0].GetCommitTs()},
	}}, nil
}

func (f *lostReplyFenceClient) progress(context.Context, uint64, []byte) (*pb.LegacyRedisFenceReceipt, error) {
	f.progressCalls++
	return f.receipt, nil
}

func (f *lostReplyFenceClient) apply(_ context.Context, req *pb.ApplyLegacyRedisFencesRequest) (*pb.LegacyRedisFenceReceipt, error) {
	f.t.Helper()
	f.applyCalls++
	if !f.noCommit {
		wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
		require.NoError(f.t, err)
		digest := sha256.Sum256(wire)
		f.receipt = &pb.LegacyRedisFenceReceipt{Next: req.GetEnd(), RequestSha256: digest[:], Retired: req.GetEnd()}
	}
	return nil, status.Error(codes.Unavailable, "response lost")
}

func writeJSONFixture(t *testing.T, path string, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0o600))
}

func writeGzipFixture(t *testing.T, path string, data []byte) {
	t.Helper()
	f, err := os.Create(path)
	require.NoError(t, err)
	w := gzip.NewWriter(f)
	_, err = w.Write(data)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
}
