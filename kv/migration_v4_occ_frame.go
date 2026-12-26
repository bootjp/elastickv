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
	if hasTxnOwner(reqs) || hasDynamoItemAttempt(reqs) {
		if cas || len(reqs) != 1 || ctx.Value(generationDataFrameKey{}) == true {
			return nil, ErrInvalidRequest
		}
		if HasTxnOwnerMeta(reqs[0]) {
			return marshalTxnOwnerFrame(reqs[0])
		}
		return marshalDynamoItemFrame(reqs[0])
	}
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
	if HasTxnOwnerMeta(req) || HasDynamoItemMeta(req) || !req.GetIsTxn() || req.GetPhase() != pb.Phase_NONE || requestUsesCAS(req) {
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
	req, err := DecodeGenerationOnePhaseRaftPayload(payload)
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
	return f.applyDecodedRaftData(context.WithValue(ctx, generationDataFrameKey{}, true), payload, []*pb.Request{req})
}

func (f *kvFSM) validateGenerationOnePhaseProposal(ctx context.Context, group uint64, payload []byte, native *raftengine.NativeConfiguration) error {
	if err := f.verifyGenerationProposalPolicy(ctx, group, native); err != nil {
		return err
	}
	req, err := DecodeGenerationOnePhaseRaftPayload(payload)
	if err != nil {
		return err
	}
	admitted, err := migrationRequestAdmissionContext(ctx, f.store, group, req, false)
	if err != nil || admitted.Value(generationOnePhaseKey{}) == nil {
		return errors.Join(ErrRouteCutoverPending, err)
	}
	return nil
}

func (f *kvFSM) verifyGenerationProposalPolicy(ctx context.Context, group uint64, native *raftengine.NativeConfiguration) error {
	st, ok := f.store.(store.RaftControlMetadataStore)
	if !ok || native == nil || group == 0 {
		return ErrRouteCutoverPending
	}
	policy, _, err := store.ReadRoutePolicy(ctx, st)
	if err != nil || policy.Identity != f.NativeGroupIdentity() || policy.Identity.Group != group ||
		policy.Configuration.Index != native.Index || policy.Reservation != nil {
		return errors.Join(ErrRouteCutoverPending, err)
	}
	return nil
}
