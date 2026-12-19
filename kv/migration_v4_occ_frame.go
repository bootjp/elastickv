package kv

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

type generationDataFrameKey struct{}

func marshalAdmittedRaftCommand(ctx context.Context, reqs []*pb.Request, cas bool) ([]byte, error) {
	if ctx.Value(generationDataFrameKey{}) != true {
		return marshalClassifiedRaftCommand(reqs, cas)
	}
	if cas || len(reqs) != 1 {
		return nil, ErrInvalidRequest
	}
	return marshalGenerationOnePhase(reqs[0])
}

func marshalGenerationOnePhase(req *pb.Request) ([]byte, error) {
	if !validGenerationOnePhase(req) {
		return nil, ErrInvalidRequest
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
	if err != nil || len(raw) >= maxMarshaledCommandSize-len(raftengine.GenerationOnePhaseFrame) {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	return append([]byte(raftengine.GenerationOnePhaseFrame), raw...), nil
}

func validGenerationOnePhase(req *pb.Request) bool {
	if !req.GetIsTxn() || req.GetPhase() != pb.Phase_NONE || requestUsesCAS(req) {
		return false
	}
	meta, muts, err := extractTxnMeta(req.GetMutations())
	return err == nil && len(muts) != 0 && meta.PrevCommitTS == 0 && !generationTxnHasLegacyAliases(muts, req.GetReadKeys())
}

// DecodeGenerationOnePhaseRaftPayload verifies the complete native frame.
func DecodeGenerationOnePhaseRaftPayload(payload []byte) (*pb.Request, error) {
	if !raftengine.IsGenerationOnePhaseFrame(payload) || len(payload) >= maxMarshaledCommandSize {
		return nil, ErrInvalidRequest
	}
	req := new(pb.Request)
	if err := proto.Unmarshal(payload[len(raftengine.GenerationOnePhaseFrame):], req); err != nil {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	canonical, err := marshalGenerationOnePhase(req)
	if err != nil || !bytes.Equal(canonical, payload) {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	return req, nil
}

func (f *kvFSM) applyGenerationOnePhaseFrame(ctx context.Context, payload []byte) any {
	_, err := DecodeGenerationOnePhaseRaftPayload(payload)
	if err != nil {
		return haltErr(err)
	}
	st, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return haltErr(errAppliedGenerationUnavailable)
	}
	policy, _, err := store.ReadRoutePolicy(ctx, st)
	if err != nil || policy.Identity != f.NativeGroupIdentity() {
		return haltErr(errors.Join(errAppliedGenerationUnavailable, err))
	}
	return f.applyRaftDataRequests(context.WithValue(ctx, generationDataFrameKey{}, true), payload)
}
