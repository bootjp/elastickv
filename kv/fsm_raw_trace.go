package kv

import (
	"log/slog"
	"os"

	"github.com/bootjp/elastickv/internal/rawtrace"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const rawApplyRejected = "rejected"

// The route-history option identifies the local group even on servers
// without a protected bootstrap. Never re-route the key after apply.
func (f *kvFSM) traceGroupID() uint64 {
	if f.shardGroupID != 0 {
		return f.shardGroupID
	}
	return f.raftBootstrapIdentity.Group
}

// Each event describes an input mutation and the transaction verdict.
// A successful dedup or a later mutation at the same physical key may
// leave no corresponding new value. Check the stored sequence separately.
func (f *kvFSM) traceListApply(muts []*pb.Mutation, start, commit, before, previous uint64, dedup bool, result error) {
	outcome := rawApplyTraceOutcome(applyErrorResponse(result), 0)
	// The caller already gates this path on ELASTICKV_LIST_TRACE.
	// Synthetic list tokens are enumerable. Keep ordinary traces anonymous.
	fingerprints := os.Getenv("ELASTICKV_JEPSEN_LIST_FINGERPRINTS") == "1"
	for _, mut := range muts {
		key := mut.GetKey()
		user := store.ExtractListUserKey(key)
		seq, ok := store.ExtractListItemSeq(key, user)
		if !ok {
			continue
		}
		logger := f.log
		if fingerprints {
			logger = logger.With("key_fp", rawtrace.Fingerprint(user))
			if mut.GetOp() == pb.Op_PUT {
				logger = logger.With("value_fp", rawtrace.Fingerprint(mut.GetValue()))
			}
		}
		logger.Warn("list apply trace", "group_id", f.traceGroupID(), "op", mut.GetOp().String(),
			"entry_index", f.pendingApplyIdx, "start_ts", start, "commit_ts", commit,
			"watermark", before, "previous_ts", previous, "sequence", seq, "dedup", dedup,
			"outcome", outcome, "failure_kind", rawApplyTraceFailureKind(result))
	}
}

// traceRawApply runs after the FSM has returned its per-request verdict. For a
// batched entry, this is after the store's atomic batch commit. It never logs
// original keys or values; this trace is enabled only for hosted grpc-raw Jepsen.
func (f *kvFSM) traceRawApply(reqs []*pb.Request, response any) {
	if !rawtrace.Enabled() {
		return
	}
	for i, req := range reqs {
		if req == nil || req.GetIsTxn() {
			continue
		}
		outcome := rawApplyTraceOutcome(response, i)
		failureKind := rawApplyTraceFailureKind(rawApplyTraceError(response, i))
		for j, mut := range req.GetMutations() {
			if mut == nil {
				continue
			}
			f.log.Warn("raw apply trace",
				slog.Uint64("group_id", f.traceGroupID()),
				slog.Int("request_index", i),
				slog.Int("mutation_index", j),
				slog.Uint64("entry_index", f.pendingApplyIdx),
				slog.Uint64("commit_ts", req.GetTs()),
				slog.String("outcome", outcome),
				slog.String("failure_kind", failureKind),
				slog.String("op", mut.GetOp().String()),
				slog.String("key_fp", rawtrace.Fingerprint(mut.GetKey())),
				slog.String("value_fp", rawtrace.Fingerprint(mut.GetValue())),
			)
		}
	}
}

func rawApplyTraceError(response any, offset int) error {
	switch result := response.(type) {
	case *fsmApplyResponse:
		if offset < len(result.results) {
			return result.results[offset]
		}
	case *haltApplyResponse:
		return result.HaltApply()
	case error:
		return result
	}
	return nil
}

func rawApplyTraceFailureKind(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, store.ErrWriteConflict):
		return "write_conflict"
	case errors.Is(err, ErrRouteWriteFenced):
		return "route_fenced"
	case errors.Is(err, ErrRouteWriteTimestampTooLow):
		return "route_timestamp_floor"
	case errors.Is(err, ErrRaftEntryApply):
		return "entry_apply"
	case errors.Is(err, ErrInvalidRequest):
		return "invalid_request"
	default:
		return "other"
	}
}

func rawApplyTraceOutcome(response any, offset int) string {
	switch result := response.(type) {
	case nil:
		return "committed"
	case *fsmApplyResponse:
		if offset < len(result.results) && result.results[offset] == nil {
			return "committed"
		}
		return rawApplyRejected
	case *haltApplyResponse:
		return "halted"
	case error:
		return rawApplyRejected
	default:
		return "unknown"
	}
}
