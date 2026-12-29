package adapter

import (
	"context"
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestInternalForwardObservesCommittedWrites(t *testing.T) {
	t.Parallel()

	reqs := []*pb.Request{{
		Mutations: []*pb.Mutation{{
			Op:    pb.Op_PUT,
			Key:   []byte("hot"),
			Value: []byte("value"),
		}},
	}}
	txn := &forwardObserverTxn{}
	var observed []*pb.Request
	internal := NewInternalWithEngine(txn, forwardObserverLeader{}, nil, nil, WithInternalForwardWriteObserver(func(reqs []*pb.Request) {
		observed = reqs
	}))

	resp, err := internal.Forward(context.Background(), &pb.ForwardRequest{Requests: reqs})

	require.NoError(t, err)
	require.True(t, resp.Success)
	require.Equal(t, uint64(9), resp.CommitIndex)
	require.Len(t, observed, 1)
	require.Same(t, reqs[0], observed[0])
	require.Len(t, txn.reqs, 1)
	require.Same(t, reqs[0], txn.reqs[0])
	require.Equal(t, uint64(1), reqs[0].Ts)
}

type forwardConflictTxn struct{ err error }

func (t forwardConflictTxn) Commit(context.Context, []*pb.Request) (*kv.TransactionResponse, error) {
	return nil, t.err
}

func (forwardConflictTxn) Abort(context.Context, []*pb.Request) (*kv.TransactionResponse, error) {
	return &kv.TransactionResponse{}, nil
}

type forwardAppliedConflictProposer struct {
	index   uint64
	failure error
}

func (p forwardAppliedConflictProposer) Propose(context.Context, []byte) (*raftengine.ProposalResult, error) {
	failure := p.failure
	if failure == nil {
		failure = store.NewWriteConflictError([]byte("private-key"))
	}
	return &raftengine.ProposalResult{
		CommitIndex: p.index,
		Response:    failure,
	}, nil
}

func (p forwardAppliedConflictProposer) ProposeAdmin(ctx context.Context, data []byte) (*raftengine.ProposalResult, error) {
	return p.Propose(ctx, data)
}

func TestInternalForwardCertifiesOnlyIndexedOnePhaseApplyConflict(t *testing.T) {
	for _, tc := range []struct {
		name     string
		phase    pb.Phase
		index    uint64
		decision pb.ForwardDecisionClass
	}{
		{name: "one phase applied", phase: pb.Phase_NONE, index: 7, decision: pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_DEFINITIVELY_ABORTED},
		{name: "missing apply index", phase: pb.Phase_NONE, decision: pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_OUTCOME_UNKNOWN},
		{name: "prepare participant", phase: pb.Phase_PREPARE, index: 7, decision: pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_OUTCOME_UNKNOWN},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txn := kv.NewTransactionWithProposer(forwardAppliedConflictProposer{index: tc.index})
			t.Cleanup(txn.Close)
			server := NewInternalWithEngine(txn, forwardObserverLeader{}, nil, nil)
			req := &pb.Request{IsTxn: true, Phase: tc.phase, Mutations: []*pb.Mutation{
				{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k")})},
				{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")},
			}}
			_, err := server.Forward(t.Context(), &pb.ForwardRequest{IsTxn: true, Requests: []*pb.Request{req}, DecisionDetailVersion: kv.ForwardDecisionSchemaVersion})
			require.Error(t, err)
			phase, ok := kv.ForwardFailurePhaseForRequests([]*pb.Request{req})
			require.True(t, ok)
			reason, decision, ok := kv.DecodeForwardDecisionStatus(err, phase)
			require.True(t, ok)
			require.Equal(t, pb.ForwardFailureReason_FORWARD_FAILURE_REASON_CONFLICT, reason)
			require.Equal(t, tc.decision, decision)
			require.NotContains(t, status.Convert(err).Message(), "private-key")
		})
	}
}

func TestInternalForwardCertifiesOnlyIndexedOnePhaseApplyFence(t *testing.T) {
	for _, tc := range []struct {
		name     string
		phase    pb.Phase
		index    uint64
		decision pb.ForwardDecisionClass
	}{
		{name: "one phase applied", phase: pb.Phase_NONE, index: 7, decision: pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_DEFINITIVELY_ABORTED},
		{name: "missing apply index", phase: pb.Phase_NONE, decision: pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_OUTCOME_UNKNOWN},
		{name: "prepare participant", phase: pb.Phase_PREPARE, index: 7, decision: pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_OUTCOME_UNKNOWN},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txn := kv.NewTransactionWithProposer(forwardAppliedConflictProposer{
				index: tc.index, failure: errors.Wrap(kv.ErrRouteWriteFenced, "private-key"),
			})
			t.Cleanup(txn.Close)
			internal := NewInternalWithEngine(txn, forwardObserverLeader{}, nil, nil)
			req := &pb.Request{IsTxn: true, Phase: tc.phase, Mutations: []*pb.Mutation{
				{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k")})},
				{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")},
			}}
			_, err := internal.Forward(t.Context(), &pb.ForwardRequest{IsTxn: true, Requests: []*pb.Request{req}, DecisionDetailVersion: kv.ForwardDecisionSchemaVersion})
			require.Error(t, err)
			phase, ok := kv.ForwardFailurePhaseForRequests([]*pb.Request{req})
			require.True(t, ok)
			reason, decision, ok := kv.DecodeForwardDecisionStatus(err, phase)
			require.True(t, ok)
			require.Equal(t, pb.ForwardFailureReason_FORWARD_FAILURE_REASON_FENCE, reason)
			require.Equal(t, tc.decision, decision)
			require.NotContains(t, err.Error(), "private-key")
		})
	}
}

func TestInternalForwardPriorAttemptCannotCertifyOnePhaseRejection(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		cause  error
		reason pb.ForwardFailureReason
	}{
		{name: "conflict", cause: store.NewWriteConflictError([]byte("private-key")), reason: pb.ForwardFailureReason_FORWARD_FAILURE_REASON_CONFLICT},
		{name: "fence", cause: errors.Wrap(kv.ErrRouteWriteFenced, "private-key"), reason: pb.ForwardFailureReason_FORWARD_FAILURE_REASON_FENCE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txn := kv.NewTransactionWithProposer(forwardAppliedConflictProposer{index: 7, failure: tc.cause})
			t.Cleanup(txn.Close)
			internal := NewInternalWithEngine(txn, forwardObserverLeader{}, nil, nil)
			req := &pb.Request{IsTxn: true, Phase: pb.Phase_NONE, Mutations: []*pb.Mutation{
				{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(kv.TxnMeta{
					PrimaryKey: []byte("k"), PrevCommitTS: 17,
				})},
				{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")},
			}}
			_, err := internal.Forward(t.Context(), &pb.ForwardRequest{IsTxn: true, Requests: []*pb.Request{req}, DecisionDetailVersion: kv.ForwardDecisionSchemaVersion})
			require.Error(t, err)
			reason, decision, ok := kv.DecodeForwardDecisionStatus(err, pb.ForwardFailurePhase_FORWARD_FAILURE_PHASE_ONE_PHASE_APPLY)
			require.True(t, ok)
			require.Equal(t, tc.reason, reason)
			require.Equal(t, pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_OUTCOME_UNKNOWN, decision)
			require.NotContains(t, err.Error(), "private-key")
		})
	}
}

func TestInternalForwardMixedFenceEvidenceStaysUnknown(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		cause  error
		reason pb.ForwardFailureReason
	}{
		{cause: errors.Join(kv.ErrRouteWriteFenced, store.ErrWriteConflict), reason: pb.ForwardFailureReason_FORWARD_FAILURE_REASON_CONFLICT},
		{cause: errors.Join(kv.ErrRouteWriteFenced, kv.ErrTransactionOutcomeUnknown), reason: pb.ForwardFailureReason_FORWARD_FAILURE_REASON_FENCE},
	} {
		txn := kv.NewTransactionWithProposer(forwardAppliedConflictProposer{index: 7, failure: tc.cause})
		t.Cleanup(txn.Close)
		internal := NewInternalWithEngine(txn, forwardObserverLeader{}, nil, nil)
		_, err := internal.Forward(t.Context(), &pb.ForwardRequest{DecisionDetailVersion: kv.ForwardDecisionSchemaVersion, Requests: []*pb.Request{{
			Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")}},
		}}})
		require.Error(t, err)
		reason, decision, ok := kv.DecodeForwardDecisionStatus(err, pb.ForwardFailurePhase_FORWARD_FAILURE_PHASE_ONE_PHASE_APPLY)
		require.True(t, ok)
		require.Equal(t, tc.reason, reason)
		require.Equal(t, pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_OUTCOME_UNKNOWN, decision)
	}
}

func TestInternalForwardAppliedConflictStatusSurvivesGRPC(t *testing.T) {
	txn := kv.NewTransactionWithProposer(forwardAppliedConflictProposer{index: 7})
	t.Cleanup(txn.Close)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	pb.RegisterInternalServer(server, NewInternalWithEngine(txn, forwardObserverLeader{}, nil, nil))
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(func() {
		server.Stop()
		_ = lis.Close()
	})
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = pb.NewInternalClient(conn).Forward(t.Context(), &pb.ForwardRequest{IsTxn: true, DecisionDetailVersion: kv.ForwardDecisionSchemaVersion, Requests: []*pb.Request{{
		IsTxn: true, Phase: pb.Phase_NONE, Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k")})},
			{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")},
		},
	}}})
	require.Error(t, err)
	require.Equal(t, codes.Aborted, status.Code(err))
	reason, decision, ok := kv.DecodeForwardDecisionStatus(err, pb.ForwardFailurePhase_FORWARD_FAILURE_PHASE_ONE_PHASE_APPLY)
	require.True(t, ok)
	require.Equal(t, pb.ForwardFailureReason_FORWARD_FAILURE_REASON_CONFLICT, reason)
	require.Equal(t, pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_DEFINITIVELY_ABORTED, decision)
	require.NotContains(t, err.Error(), "private-key")
}

func TestInternalForwardDecisionDetailVersionGateOverGRPC(t *testing.T) {
	txn := kv.NewTransactionWithProposer(forwardAppliedConflictProposer{index: 7})
	t.Cleanup(txn.Close)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	pb.RegisterInternalServer(server, NewInternalWithEngine(txn, forwardObserverLeader{}, nil, nil))
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(func() {
		server.Stop()
		_ = lis.Close()
	})
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	for _, tc := range []struct {
		name    string
		version uint32
		code    codes.Code
		proof   bool
	}{
		{name: "legacy receiver", code: codes.Unknown},
		{name: "current receiver", version: kv.ForwardDecisionSchemaVersion, code: codes.Aborted, proof: true},
		{name: "unknown future receiver", version: kv.ForwardDecisionSchemaVersion + 1, code: codes.Unknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := pb.NewInternalClient(conn).Forward(t.Context(), &pb.ForwardRequest{
				IsTxn: true, DecisionDetailVersion: tc.version, Requests: []*pb.Request{{
					IsTxn: true, Phase: pb.Phase_NONE, Mutations: []*pb.Mutation{
						{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k")})},
						{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")},
					},
				}},
			})
			require.Error(t, err)
			require.Equal(t, tc.code, status.Code(err))
			_, decision, ok := kv.DecodeForwardDecisionStatus(err, pb.ForwardFailurePhase_FORWARD_FAILURE_PHASE_ONE_PHASE_APPLY)
			require.Equal(t, tc.proof, ok)
			if tc.proof {
				require.Equal(t, pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_DEFINITIVELY_ABORTED, decision)
			} else {
				require.Empty(t, status.Convert(err).Details())
			}
			require.NotContains(t, err.Error(), "private-key")
		})
	}
}

func TestInternalForwardAppliedFenceStatusSurvivesGRPC(t *testing.T) {
	txn := kv.NewTransactionWithProposer(forwardAppliedConflictProposer{
		index: 7, failure: errors.Wrap(kv.ErrRouteWriteFenced, "private-key"),
	})
	t.Cleanup(txn.Close)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	pb.RegisterInternalServer(server, NewInternalWithEngine(txn, forwardObserverLeader{}, nil, nil))
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(func() {
		server.Stop()
		_ = lis.Close()
	})
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = pb.NewInternalClient(conn).Forward(t.Context(), &pb.ForwardRequest{IsTxn: true, DecisionDetailVersion: kv.ForwardDecisionSchemaVersion, Requests: []*pb.Request{{
		IsTxn: true, Phase: pb.Phase_NONE, Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k")})},
			{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")},
		},
	}}})
	require.Error(t, err)
	require.Equal(t, codes.Aborted, status.Code(err))
	reason, decision, ok := kv.DecodeForwardDecisionStatus(err, pb.ForwardFailurePhase_FORWARD_FAILURE_PHASE_ONE_PHASE_APPLY)
	require.True(t, ok)
	require.Equal(t, pb.ForwardFailureReason_FORWARD_FAILURE_REASON_FENCE, reason)
	require.Equal(t, pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_DEFINITIVELY_ABORTED, decision)
	require.NotContains(t, err.Error(), "private-key")
}

func TestInternalForwardDoesNotCertifyConflictWithoutAttemptEvidence(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name string
		err  error
	}{
		{name: "apply conflict", err: store.ErrWriteConflict},
		{name: "unknown with conflict", err: errors.Join(kv.ErrTransactionOutcomeUnknown, store.ErrWriteConflict)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			internal := NewInternalWithEngine(forwardConflictTxn{err: tt.err}, forwardObserverLeader{}, nil, nil)
			_, err := internal.Forward(t.Context(), &pb.ForwardRequest{DecisionDetailVersion: kv.ForwardDecisionSchemaVersion, Requests: []*pb.Request{{
				Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")}},
			}}})
			require.Error(t, err)
			require.Equal(t, codes.Unknown, status.Code(err))
			reason, decision, ok := kv.DecodeForwardDecisionStatus(err, pb.ForwardFailurePhase_FORWARD_FAILURE_PHASE_ONE_PHASE_APPLY)
			require.True(t, ok)
			require.Equal(t, pb.ForwardFailureReason_FORWARD_FAILURE_REASON_CONFLICT, reason)
			require.Equal(t, pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_OUTCOME_UNKNOWN, decision)
		})
	}
}

func TestForwardUnknownStatusKeepsLockCauseWithoutCertifyingOutcome(t *testing.T) {
	reqs := []*pb.Request{{IsTxn: true, Phase: pb.Phase_PREPARE}}
	for _, cause := range []error{kv.NewTxnLockedError([]byte("key")), errors.Join(kv.ErrTransactionOutcomeUnknown, kv.ErrTxnLocked)} {
		err := forwardUnknownStatus(reqs, cause)
		reason, decision, ok := kv.DecodeForwardDecisionStatus(err, pb.ForwardFailurePhase_FORWARD_FAILURE_PHASE_PREPARE)
		require.True(t, ok)
		require.Equal(t, pb.ForwardFailureReason_FORWARD_FAILURE_REASON_CONFLICT, reason)
		require.Equal(t, pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_OUTCOME_UNKNOWN, decision)
		require.Equal(t, codes.Unknown, status.Code(err))
	}
}

func TestForwardUnknownStatusOmitsDecisionForMixedBatch(t *testing.T) {
	reqs := []*pb.Request{{IsTxn: true, Phase: pb.Phase_PREPARE}, {IsTxn: true, Phase: pb.Phase_COMMIT}}
	err := forwardUnknownStatus(reqs, store.NewWriteConflictError([]byte("private-key")))
	require.Equal(t, codes.Unknown, status.Code(err))
	require.Empty(t, status.Convert(err).Details())
	require.NotContains(t, err.Error(), "private-key")
}

func TestInternalForwardConflictStatusSurvivesGRPC(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{name: "text envelope", key: []byte("desc = user key")},
		{name: "binary key", key: []byte{0xff, 0xfe, 0x00}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			server := grpc.NewServer()
			pb.RegisterInternalServer(server, NewInternalWithEngine(
				forwardConflictTxn{err: store.NewWriteConflictError(tc.key)},
				forwardObserverLeader{}, nil, nil,
			))
			go func() { _ = server.Serve(lis) }()
			t.Cleanup(func() {
				server.Stop()
				_ = lis.Close()
			})
			conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			_, err = pb.NewInternalClient(conn).Forward(t.Context(), &pb.ForwardRequest{DecisionDetailVersion: kv.ForwardDecisionSchemaVersion, Requests: []*pb.Request{{
				Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")}},
			}}})
			require.Error(t, err)
			reason, decision, ok := kv.DecodeForwardDecisionStatus(err, pb.ForwardFailurePhase_FORWARD_FAILURE_PHASE_ONE_PHASE_APPLY)
			require.True(t, ok)
			require.Equal(t, pb.ForwardFailureReason_FORWARD_FAILURE_REASON_CONFLICT, reason)
			require.Equal(t, pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_OUTCOME_UNKNOWN, decision)
			require.NotContains(t, err.Error(), string(tc.key))
			require.Equal(t, "forward conflict", status.Convert(err).Message())
			require.Len(t, status.Convert(err).Details(), 1)
		})
	}
}

func TestInternalForwardLockStatusSurvivesGRPC(t *testing.T) {
	t.Parallel()
	key := []byte{0xff, 0x00, 0xfe}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	pb.RegisterInternalServer(server, NewInternalWithEngine(
		forwardConflictTxn{err: kv.NewTxnLockedErrorWithDetail(key, "owner \xfe")},
		forwardObserverLeader{}, nil, nil,
	))
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(func() {
		server.Stop()
		_ = lis.Close()
	})
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = pb.NewInternalClient(conn).Forward(t.Context(), &pb.ForwardRequest{DecisionDetailVersion: kv.ForwardDecisionSchemaVersion, Requests: []*pb.Request{{
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")}},
	}}})
	require.Error(t, err)
	reason, decision, ok := kv.DecodeForwardDecisionStatus(err, pb.ForwardFailurePhase_FORWARD_FAILURE_PHASE_ONE_PHASE_APPLY)
	require.True(t, ok)
	require.Equal(t, pb.ForwardFailureReason_FORWARD_FAILURE_REASON_CONFLICT, reason)
	require.Equal(t, pb.ForwardDecisionClass_FORWARD_DECISION_CLASS_OUTCOME_UNKNOWN, decision)
	require.NotContains(t, err.Error(), string(key))
	require.Equal(t, "forward conflict", status.Convert(err).Message())
	require.Len(t, status.Convert(err).Details(), 1)
}

func TestStampTxnTimestamps_RejectsMaxStartTS(t *testing.T) {
	t.Parallel()

	i := &Internal{}
	reqs := []*pb.Request{
		{
			IsTxn: true,
			Phase: pb.Phase_COMMIT,
			Ts:    ^uint64(0),
			Mutations: []*pb.Mutation{
				{
					Op:    pb.Op_PUT,
					Key:   []byte(kv.TxnMetaPrefix),
					Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: 0}),
				},
			},
		},
	}

	_, err := i.stampTxnTimestamps(context.Background(), reqs)
	require.ErrorIs(t, err, ErrTxnTimestampOverflow)
}

func TestFillForwardedTxnCommitTS_RejectsOverflow(t *testing.T) {
	t.Parallel()

	i := &Internal{}
	reqs := []*pb.Request{
		{
			IsTxn: true,
			Phase: pb.Phase_COMMIT,
			Mutations: []*pb.Mutation{
				{
					Op:    pb.Op_PUT,
					Key:   []byte(kv.TxnMetaPrefix),
					Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: 0}),
				},
			},
		},
	}

	_, err := i.fillForwardedTxnCommitTS(context.Background(), reqs, ^uint64(0))
	require.ErrorIs(t, err, ErrTxnTimestampOverflow)
}

func TestFillForwardedTxnCommitTS_AssignsCommitTS(t *testing.T) {
	t.Parallel()

	i := &Internal{}
	startTS := uint64(10)
	reqs := []*pb.Request{
		{
			IsTxn: true,
			Phase: pb.Phase_COMMIT,
			Mutations: []*pb.Mutation{
				{
					Op:    pb.Op_PUT,
					Key:   []byte(kv.TxnMetaPrefix),
					Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: 0}),
				},
			},
		},
	}

	commitTS, err := i.fillForwardedTxnCommitTS(context.Background(), reqs, startTS)
	require.NoError(t, err)

	meta, err := kv.DecodeTxnMeta(reqs[0].Mutations[0].Value)
	require.NoError(t, err)
	require.Equal(t, startTS+1, meta.CommitTS)
	require.Equal(t, meta.CommitTS, commitTS)
}

func TestFillForwardedTxnCommitTS_PreservesExistingCommitTS(t *testing.T) {
	t.Parallel()

	i := &Internal{}
	reqs := []*pb.Request{
		{
			IsTxn: true,
			Phase: pb.Phase_COMMIT,
			Mutations: []*pb.Mutation{
				{
					Op:    pb.Op_PUT,
					Key:   []byte(kv.TxnMetaPrefix),
					Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: 42}),
				},
			},
		},
	}

	commitTS, err := i.fillForwardedTxnCommitTS(context.Background(), reqs, 10)
	require.NoError(t, err)
	meta, err := kv.DecodeTxnMeta(reqs[0].Mutations[0].Value)
	require.NoError(t, err)
	require.Equal(t, uint64(42), meta.CommitTS)
	require.Equal(t, meta.CommitTS, commitTS)
}

func TestFillForwardedTxnCommitTS_AssignsCommitTSForOnePhaseTxn(t *testing.T) {
	t.Parallel()

	i := &Internal{}
	startTS := uint64(10)
	reqs := []*pb.Request{
		{
			IsTxn: true,
			Phase: pb.Phase_NONE,
			Mutations: []*pb.Mutation{
				{
					Op:    pb.Op_PUT,
					Key:   []byte(kv.TxnMetaPrefix),
					Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: 0}),
				},
				{
					Op:    pb.Op_PUT,
					Key:   []byte("k"),
					Value: []byte("v"),
				},
			},
		},
	}

	commitTS, err := i.fillForwardedTxnCommitTS(context.Background(), reqs, startTS)
	require.NoError(t, err)

	meta, err := kv.DecodeTxnMeta(reqs[0].Mutations[0].Value)
	require.NoError(t, err)
	require.Equal(t, startTS+1, meta.CommitTS)
	require.Equal(t, meta.CommitTS, commitTS)
}

func TestFillForwardedTxnCommitTS_StampsCommitTSValueOffset(t *testing.T) {
	t.Parallel()

	i := &Internal{}
	startTS := uint64(10)
	value := make([]byte, 16)
	reqs := []*pb.Request{
		{
			IsTxn: true,
			Phase: pb.Phase_NONE,
			Mutations: []*pb.Mutation{
				{
					Op:    pb.Op_PUT,
					Key:   []byte(kv.TxnMetaPrefix),
					Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: 0}),
				},
				{
					Op:                  pb.Op_PUT,
					Key:                 []byte("k"),
					Value:               value,
					CommitTsValueOffset: 4,
				},
			},
		},
	}

	commitTS, err := i.fillForwardedTxnCommitTS(context.Background(), reqs, startTS)
	require.NoError(t, err)
	require.Equal(t, startTS+1, commitTS)
	require.Equal(t, commitTS, binary.BigEndian.Uint64(value[4:12]))
	require.Zero(t, reqs[0].Mutations[1].CommitTsValueOffset)
}

func TestFillForwardedTxnCommitTS_PrepareAllowsAlreadyStampedOffsets(t *testing.T) {
	t.Parallel()

	i := &Internal{}
	value := make([]byte, 16)
	mut := &pb.Mutation{
		Op:                  pb.Op_PUT,
		Key:                 []byte("k"),
		Value:               value,
		CommitTsValueOffset: 4,
	}
	require.NoError(t, kv.StampMutationCommitTS([]*pb.Mutation{mut}, 42))

	reqs := []*pb.Request{
		{
			IsTxn:     true,
			Phase:     pb.Phase_PREPARE,
			Ts:        10,
			Mutations: []*pb.Mutation{mut},
		},
	}

	commitTS, err := i.fillForwardedTxnCommitTS(context.Background(), reqs, 10)
	require.NoError(t, err)
	require.Zero(t, commitTS)
	require.Equal(t, uint64(42), binary.BigEndian.Uint64(value[4:12]))
	require.Zero(t, mut.CommitTsValueOffset)
}

func TestStampTxnTimestamps_UsesSingleTxnStartTS(t *testing.T) {
	t.Parallel()

	i := &Internal{}
	prepare := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_PREPARE,
		Ts:    0,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k")})},
			{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")},
		},
	}
	commit := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    9,
		Mutations: []*pb.Mutation{
			{
				Op:    pb.Op_PUT,
				Key:   []byte(kv.TxnMetaPrefix),
				Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: 0}),
			},
			{Op: pb.Op_PUT, Key: []byte("k")},
		},
	}
	reqs := []*pb.Request{prepare, commit}

	commitTS, err := i.stampTxnTimestamps(context.Background(), reqs)
	require.NoError(t, err)
	require.Equal(t, uint64(9), prepare.Ts)
	require.Equal(t, uint64(9), commit.Ts)

	meta, err := kv.DecodeTxnMeta(commit.Mutations[0].Value)
	require.NoError(t, err)
	require.Greater(t, meta.CommitTS, uint64(9))
	require.Equal(t, meta.CommitTS, commitTS)
}

// recordingWriteGate stands in for the sharded coordinator's route-floor check.
type recordingWriteGate struct {
	floor     uint64
	calls     int
	lastTS    uint64
	lastMuts  int
	rejectErr error
}

func (g *recordingWriteGate) EnsureMutationsWriteAllowed(muts []*pb.Mutation, commitTS uint64) error {
	g.calls++
	g.lastTS = commitTS
	g.lastMuts = len(muts)
	if commitTS != 0 && commitTS <= g.floor {
		return g.rejectErr
	}
	return nil
}

// A follower cannot stamp a raw write (its stamping path bails out when the
// group engine is not leader), so the leader assigns the timestamp here. Before
// the gate existed, that write went to Raft with no route-floor check at all.
func TestStampRawTimestamps_AppliesRouteFloorToForwardedWrites(t *testing.T) {
	t.Parallel()

	rejected := errors.New("route min_write_ts_exclusive rejects commit_ts")

	tests := []struct {
		name      string
		floor     uint64
		requestTS uint64
		wantErr   bool
	}{
		{
			name:      "unstamped write above the floor is admitted",
			floor:     0,
			requestTS: 0,
			wantErr:   false,
		},
		{
			// Any timestamp the leader can mint is at or below this floor.
			name:      "unstamped write at or below the floor is rejected",
			floor:     ^uint64(0) - 1,
			requestTS: 0,
			wantErr:   true,
		},
		{
			name:      "pre-stamped write below the floor is rejected too",
			floor:     100,
			requestTS: 42,
			wantErr:   true,
		},
		{
			name:      "pre-stamped write above the floor is admitted",
			floor:     5,
			requestTS: 42,
			wantErr:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gate := &recordingWriteGate{floor: tt.floor, rejectErr: rejected}
			i := &Internal{clock: kv.NewHLC(), writeGate: gate}
			reqs := []*pb.Request{{
				IsTxn: false,
				Phase: pb.Phase_NONE,
				Ts:    tt.requestTS,
				Mutations: []*pb.Mutation{
					{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")},
				},
			}}

			err := i.stampRawTimestamps(context.Background(), reqs)
			if tt.wantErr {
				require.ErrorIs(t, err, rejected)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, 1, gate.calls)
			require.Equal(t, 1, gate.lastMuts)
			require.NotZero(t, gate.lastTS, "the gate must see the stamped timestamp, not zero")
			if tt.requestTS != 0 {
				require.Equal(t, tt.requestTS, gate.lastTS)
			}
		})
	}
}

// Deployments without a route table (the single-group coordinator) leave the
// gate unset; stamping must keep working there.
func TestStampRawTimestamps_WithoutWriteGate(t *testing.T) {
	t.Parallel()

	i := &Internal{}
	reqs := []*pb.Request{{
		IsTxn:     false,
		Phase:     pb.Phase_NONE,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")}},
	}}

	require.NoError(t, i.stampRawTimestamps(context.Background(), reqs))
	require.NotZero(t, reqs[0].Ts)
}

func TestStampTxnTimestamps_AppliesRouteFloorToForwardedCommitWrites(t *testing.T) {
	t.Parallel()

	rejected := errors.New("route min_write_ts_exclusive rejects commit_ts")
	gate := &recordingWriteGate{floor: 100, rejectErr: rejected}
	i := &Internal{writeGate: gate}
	reqs := []*pb.Request{{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    10,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("z"), CommitTS: 101})},
			{Op: pb.Op_PUT, Key: []byte("z"), Value: []byte("v")},
		},
	}}

	commitTS, err := i.stampTxnTimestamps(context.Background(), reqs)

	require.NoError(t, err)
	require.Equal(t, uint64(101), commitTS)
	require.Equal(t, 1, gate.calls)
	require.Equal(t, uint64(101), gate.lastTS)
	require.Equal(t, 1, gate.lastMuts, "txn metadata is not a user write and must not be gated")

	gate.floor = 101
	_, err = i.stampTxnTimestamps(context.Background(), reqs)
	require.ErrorIs(t, err, rejected)
}

func TestStampTxnTimestamps_DoesNotGatePrepareOrAbortCleanup(t *testing.T) {
	t.Parallel()

	rejected := errors.New("route min_write_ts_exclusive rejects commit_ts")
	gate := &recordingWriteGate{floor: 0, rejectErr: rejected}
	i := &Internal{writeGate: gate}
	reqs := []*pb.Request{
		{
			IsTxn: true,
			Phase: pb.Phase_PREPARE,
			Ts:    10,
			Mutations: []*pb.Mutation{
				{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("z")})},
				{Op: pb.Op_PUT, Key: []byte("z"), Value: []byte("v")},
			},
		},
		{
			IsTxn: true,
			Phase: pb.Phase_ABORT,
			Ts:    10,
			Mutations: []*pb.Mutation{
				{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("z"), CommitTS: 11})},
				{Op: pb.Op_DEL, Key: []byte("z")},
			},
		},
	}

	commitTS, err := i.stampTxnTimestamps(context.Background(), reqs)

	require.NoError(t, err)
	require.Equal(t, uint64(11), commitTS)
	require.Zero(t, gate.calls)
}

type forwardObserverLeader struct{}

func (forwardObserverLeader) State() raftengine.State { return raftengine.StateLeader }
func (forwardObserverLeader) Leader() raftengine.LeaderInfo {
	return raftengine.LeaderInfo{ID: "self", Address: "127.0.0.1:0"}
}
func (forwardObserverLeader) VerifyLeader(context.Context) error               { return nil }
func (forwardObserverLeader) LinearizableRead(context.Context) (uint64, error) { return 0, nil }

type forwardObserverTxn struct {
	reqs []*pb.Request
}

func (t *forwardObserverTxn) Commit(_ context.Context, reqs []*pb.Request) (*kv.TransactionResponse, error) {
	t.reqs = reqs
	return &kv.TransactionResponse{CommitIndex: 9}, nil
}

func (t *forwardObserverTxn) Abort(context.Context, []*pb.Request) (*kv.TransactionResponse, error) {
	return &kv.TransactionResponse{}, nil
}

func TestFillForwardedTxnCommitTS_FallsBackWhenRuntimeAllocatorLegacy(t *testing.T) {
	t.Parallel()

	clock := kv.NewHLC()
	clock.SetPhysicalCeiling(time.Now().Add(time.Minute).UnixMilli())
	i := NewInternalWithEngine(nil, nil, clock, nil, WithInternalTimestampAllocator(internalLegacyRuntimeAllocator{}))
	startTS := uint64(10)
	reqs := []*pb.Request{
		{
			IsTxn: true,
			Phase: pb.Phase_COMMIT,
			Mutations: []*pb.Mutation{
				{
					Op:    pb.Op_PUT,
					Key:   []byte(kv.TxnMetaPrefix),
					Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: 0}),
				},
			},
		},
	}

	commitTS, err := i.fillForwardedTxnCommitTS(context.Background(), reqs, startTS)
	require.NoError(t, err)
	require.Greater(t, commitTS, startTS)
}

func TestStampRawTimestamps_FallsBackWhenRuntimeAllocatorLegacy(t *testing.T) {
	t.Parallel()

	clock := kv.NewHLC()
	clock.SetPhysicalCeiling(time.Now().Add(time.Minute).UnixMilli())
	i := NewInternalWithEngine(nil, nil, clock, nil, WithInternalTimestampAllocator(internalLegacyRuntimeAllocator{}))
	reqs := []*pb.Request{{Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")}}}}

	require.NoError(t, i.stampRawTimestamps(context.Background(), reqs))
	require.NotZero(t, reqs[0].Ts)
}

type internalLegacyRuntimeAllocator struct{}

func (internalLegacyRuntimeAllocator) Next(context.Context) (uint64, error) {
	return 0, errors.WithStack(kv.ErrTSOAllocatorRequired)
}

func TestInternalForward_RejectedOnDedicatedTSOGroup(t *testing.T) {
	t.Parallel()

	i := NewInternalWithEngine(nil, nil, nil, nil, WithKVForwardRejected())

	resp, err := i.Forward(context.Background(), &pb.ForwardRequest{
		Requests: []*pb.Request{{
			IsTxn:     false,
			Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")}},
		}},
	})

	require.ErrorIs(t, err, ErrKVForwardNotSupported)
	require.Nil(t, resp)
}

func TestInternalForward_RejectionPrecedesLeaderCheck(t *testing.T) {
	t.Parallel()

	i := NewInternalWithEngine(nil, nil, nil, nil, WithKVForwardRejected())

	_, err := i.Forward(context.Background(), &pb.ForwardRequest{})

	require.ErrorIs(t, err, ErrKVForwardNotSupported)
	require.NotErrorIs(t, err, ErrNotLeader)
}

type phaseDForwardAllocator struct {
	floor uint64
	// ceiling stands in for the allocation floor: anything beyond it has not
	// been issued by group 0 yet. Zero means unbounded.
	ceiling       uint64
	next          uint64
	validateCalls int
}

func (a *phaseDForwardAllocator) Next(context.Context) (uint64, error) {
	a.next++
	return a.floor + a.next, nil
}

func (a *phaseDForwardAllocator) FreshAdmissionTimestamp(ctx context.Context) (uint64, error) {
	return a.Next(ctx)
}

func (a *phaseDForwardAllocator) NextAfter(_ context.Context, minTS uint64) (uint64, error) {
	a.next++
	ts := a.floor + a.next
	if ts <= minTS {
		ts = minTS + 1
	}
	return ts, nil
}

func (a *phaseDForwardAllocator) ValidateDurableTimestamp(_ context.Context, timestamp uint64) error {
	a.validateCalls++
	if timestamp == 0 || (a.ceiling != 0 && timestamp > a.ceiling) {
		return kv.ErrTSOTimestampInvalid
	}
	if timestamp <= a.floor {
		return errors.Join(kv.ErrTSOTimestampInvalid, kv.ErrTSOTimestampPrePhaseD)
	}
	return nil
}

func (a *phaseDForwardAllocator) PhaseDActive() bool   { return true }
func (a *phaseDForwardAllocator) PhaseDRequired() bool { return true }
func (a *phaseDForwardAllocator) PhaseDFloor() uint64  { return a.floor }

func TestForwardedTxnCreationWindowDoesNotBlockResolution(t *testing.T) {
	t.Parallel()
	const activationMs = uint64(1_700_000_000_000)
	const closedWindowMs = uint64(26 * 60 * 60 * 1000)
	floor := activationMs << kv.HLCLogicalBits
	alloc := &phaseDForwardAllocator{floor: floor, next: closedWindowMs << kv.HLCLogicalBits}
	i := NewInternalWithEngine(nil, nil, nil, nil, WithInternalTimestampAllocator(alloc))
	startTS := floor - 1

	prepare := []*pb.Request{{IsTxn: true, Phase: pb.Phase_PREPARE}}
	require.ErrorIs(t, i.validateForwardedTxnStartForPhase(context.Background(), prepare, startTS),
		kv.ErrPrePhaseDWindowClosed)
	for _, phase := range []pb.Phase{pb.Phase_COMMIT, pb.Phase_ABORT} {
		resolution := []*pb.Request{{IsTxn: true, Phase: phase}}
		require.NoError(t, i.validateForwardedTxnStartForPhase(context.Background(), resolution, startTS),
			"old intents must remain resolvable after the creation window closes")
	}
	mixed := []*pb.Request{{IsTxn: true, Phase: pb.Phase_COMMIT}, {IsTxn: true, Phase: pb.Phase_PREPARE}}
	require.ErrorIs(t, i.validateForwardedTxnStartForPhase(context.Background(), mixed, startTS),
		kv.ErrPrePhaseDWindowClosed)
}

func TestStampRawTimestamps_ValidatesForwardedTimestampUnderPhaseD(t *testing.T) {
	t.Parallel()

	alloc := &phaseDForwardAllocator{floor: 100}
	i := NewInternalWithEngine(nil, nil, nil, nil, WithInternalTimestampAllocator(alloc))

	stale := []*pb.Request{{Ts: 50, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k")}}}}
	err := i.stampRawTimestamps(context.Background(), stale)
	require.Error(t, err)
	require.ErrorIs(t, err, kv.ErrTSOTimestampPrePhaseD)
	require.Equal(t, 1, alloc.validateCalls)

	// A timestamp the allocator vouches for still passes through unchanged.
	fresh := []*pb.Request{{Ts: 101, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k")}}}}
	require.NoError(t, i.stampRawTimestamps(context.Background(), fresh))
	require.Equal(t, uint64(101), fresh[0].Ts)

	// An unset timestamp is allocated, not validated.
	before := alloc.validateCalls
	unset := []*pb.Request{{Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k")}}}}
	require.NoError(t, i.stampRawTimestamps(context.Background(), unset))
	require.NotZero(t, unset[0].Ts)
	require.Equal(t, before, alloc.validateCalls)
}

func TestFillForwardedTxnCommitTS_ValidatesForwardedCommitTSUnderPhaseD(t *testing.T) {
	t.Parallel()

	alloc := &phaseDForwardAllocator{floor: 100}
	i := NewInternalWithEngine(nil, nil, nil, nil, WithInternalTimestampAllocator(alloc))

	stamped := func(commitTS uint64) []*pb.Request {
		return []*pb.Request{{
			IsTxn: true,
			Phase: pb.Phase_COMMIT,
			Mutations: []*pb.Mutation{{
				Op:    pb.Op_PUT,
				Key:   []byte(kv.TxnMetaPrefix),
				Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: commitTS}),
			}},
		}}
	}

	_, err := i.fillForwardedTxnCommitTS(context.Background(), stamped(50), 150)
	require.Error(t, err)
	require.ErrorIs(t, err, kv.ErrTSOTimestampPrePhaseD)

	commitTS, err := i.fillForwardedTxnCommitTS(context.Background(), stamped(101), 150)
	require.NoError(t, err)
	require.Equal(t, uint64(101), commitTS)
}

func TestForwardedTimestamps_UnvalidatedWithoutPhaseD(t *testing.T) {
	t.Parallel()

	i := &Internal{}
	reqs := []*pb.Request{{Ts: 7, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k")}}}}
	require.NoError(t, i.stampRawTimestamps(context.Background(), reqs))
	require.Equal(t, uint64(7), reqs[0].Ts)
}

func TestFillForwardedTxnCommitTS_AllowsPrePhaseDResolutionReplay(t *testing.T) {
	t.Parallel()

	alloc := &phaseDForwardAllocator{floor: 100}
	i := NewInternalWithEngine(nil, nil, nil, nil, WithInternalTimestampAllocator(alloc),
		WithInternalPrimaryCommitEvidence(recordedPrimaryCommitEvidence(60)))

	resolution := func(commitTS uint64) []*pb.Request {
		return []*pb.Request{{
			IsTxn: true,
			Phase: pb.Phase_COMMIT,
			Mutations: []*pb.Mutation{{
				Op:    pb.Op_PUT,
				Key:   []byte(kv.TxnMetaPrefix),
				Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: commitTS}),
			}},
		}}
	}

	// Both halves predate Phase D: the whole transaction belongs to the legacy
	// era, so group 0 can never re-issue either value.
	commitTS, err := i.fillForwardedTxnCommitTS(context.Background(), resolution(60), 50)
	require.NoError(t, err)
	require.Equal(t, uint64(60), commitTS)

	// A post-Phase-D transaction may not claim a pre-Phase-D commit timestamp.
	_, err = i.fillForwardedTxnCommitTS(context.Background(), resolution(60), 150)
	require.ErrorIs(t, err, kv.ErrTSOTimestampPrePhaseD)
}

func TestFillForwardedTxnCommitTS_StillRejectsUnallocatedCommitTS(t *testing.T) {
	t.Parallel()

	alloc := &phaseDForwardAllocator{floor: 100, ceiling: 200}
	i := NewInternalWithEngine(nil, nil, nil, nil, WithInternalTimestampAllocator(alloc))

	reqs := []*pb.Request{{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Mutations: []*pb.Mutation{{
			Op:    pb.Op_PUT,
			Key:   []byte(kv.TxnMetaPrefix),
			Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: 5_000}),
		}},
	}}

	_, err := i.fillForwardedTxnCommitTS(context.Background(), reqs, 50)
	require.Error(t, err)
	require.ErrorIs(t, err, kv.ErrTSOTimestampInvalid)
	require.NotErrorIs(t, err, kv.ErrTSOTimestampPrePhaseD)
}

func TestFillForwardedTxnCommitTS_OnePhaseGetsNoLegacyExemption(t *testing.T) {
	t.Parallel()

	alloc := &phaseDForwardAllocator{floor: 100}
	i := NewInternalWithEngine(nil, nil, nil, nil, WithInternalTimestampAllocator(alloc))

	onePhase := []*pb.Request{{
		IsTxn: true,
		Phase: pb.Phase_NONE,
		Mutations: []*pb.Mutation{{
			Op:    pb.Op_PUT,
			Key:   []byte(kv.TxnMetaPrefix),
			Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: 60}),
		}},
	}}
	_, err := i.fillForwardedTxnCommitTS(context.Background(), onePhase, 50)
	require.Error(t, err)
	require.ErrorIs(t, err, kv.ErrTSOTimestampPrePhaseD)

	// The same pair on an ABORT resolution is still admitted.
	abort := []*pb.Request{{
		IsTxn: true,
		Phase: pb.Phase_ABORT,
		Mutations: []*pb.Mutation{{
			Op:    pb.Op_PUT,
			Key:   []byte(kv.TxnMetaPrefix),
			Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: 60}),
		}},
	}}
	commitTS, err := i.fillForwardedTxnCommitTS(context.Background(), abort, 50)
	require.NoError(t, err)
	require.Equal(t, uint64(60), commitTS)
}

func TestStampTxnTimestamps_ValidatesForwardedStartTS(t *testing.T) {
	t.Parallel()

	alloc := &phaseDForwardAllocator{floor: 100, ceiling: 200}
	i := NewInternalWithEngine(nil, nil, nil, nil, WithInternalTimestampAllocator(alloc))

	prepare := func(startTS uint64) []*pb.Request {
		return []*pb.Request{{
			IsTxn: true,
			Phase: pb.Phase_PREPARE,
			Ts:    startTS,
			Mutations: []*pb.Mutation{
				{Op: pb.Op_PUT, Key: []byte(kv.TxnMetaPrefix), Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k")})},
				{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")},
			},
		}}
	}

	// Beyond the allocation floor: group 0 has not issued this.
	_, err := i.stampTxnTimestamps(context.Background(), prepare(5_000))
	require.Error(t, err)
	require.ErrorIs(t, err, kv.ErrTSOTimestampInvalid)
	require.NotErrorIs(t, err, kv.ErrTSOTimestampPrePhaseD)

	// An allocated one passes through unchanged. stampTxnTimestamps returns the
	// commit timestamp, which a PREPARE has none of, so the start timestamp is
	// read back off the request it was stamped onto.
	reqs := prepare(150)
	_, err = i.stampTxnTimestamps(context.Background(), reqs)
	require.NoError(t, err)
	require.Equal(t, uint64(150), reqs[0].Ts)

	// A transaction that began before Phase D may still prepare its intents.
	legacy := prepare(50)
	_, err = i.stampTxnTimestamps(context.Background(), legacy)
	require.NoError(t, err)
	require.Equal(t, uint64(50), legacy[0].Ts)
}

func TestFillForwardedTxnCommitTS_MixedPhaseBatchGetsNoLegacyExemption(t *testing.T) {
	t.Parallel()

	alloc := &phaseDForwardAllocator{floor: 100}
	i := NewInternalWithEngine(nil, nil, nil, nil, WithInternalTimestampAllocator(alloc),
		WithInternalPrimaryCommitEvidence(recordedPrimaryCommitEvidence(60)))

	meta := func(phase pb.Phase, commitTS uint64) *pb.Request {
		return &pb.Request{
			IsTxn: true,
			Phase: phase,
			Mutations: []*pb.Mutation{{
				Op:    pb.Op_PUT,
				Key:   []byte(kv.TxnMetaPrefix),
				Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: commitTS}),
			}},
		}
	}

	// One-phase first, resolution second: the batch must not inherit the
	// resolution's exemption.
	mixed := []*pb.Request{meta(pb.Phase_NONE, 60), meta(pb.Phase_COMMIT, 60)}
	_, err := i.fillForwardedTxnCommitTS(context.Background(), mixed, 50)
	require.Error(t, err)
	require.ErrorIs(t, err, kv.ErrTSOTimestampPrePhaseD)

	// Resolutions only still pass.
	resolutions := []*pb.Request{meta(pb.Phase_ABORT, 60), meta(pb.Phase_COMMIT, 60)}
	commitTS, err := i.fillForwardedTxnCommitTS(context.Background(), resolutions, 50)
	require.NoError(t, err)
	require.Equal(t, uint64(60), commitTS)
}

func TestStampTimestamps_RejectsInconsistentForwardEnvelope(t *testing.T) {
	t.Parallel()

	alloc := &phaseDForwardAllocator{floor: 100, ceiling: 200}
	i := NewInternalWithEngine(nil, nil, nil, nil, WithInternalTimestampAllocator(alloc))

	inner := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_NONE,
		Ts:    150,
		Mutations: []*pb.Mutation{{
			Op:    pb.Op_PUT,
			Key:   []byte(kv.TxnMetaPrefix),
			Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: 5_000}),
		}},
	}

	_, err := i.stampTimestamps(context.Background(), &pb.ForwardRequest{
		IsTxn:    false,
		Requests: []*pb.Request{inner},
	})
	require.ErrorIs(t, err, kv.ErrInvalidRequest)

	// The consistent envelope reaches the transactional path, where the meta's
	// unissued commit timestamp is caught.
	_, err = i.stampTimestamps(context.Background(), &pb.ForwardRequest{
		IsTxn:    true,
		Requests: []*pb.Request{inner},
	})
	require.ErrorIs(t, err, kv.ErrTSOTimestampInvalid)

	// A genuinely raw envelope is unaffected.
	_, err = i.stampTimestamps(context.Background(), &pb.ForwardRequest{
		IsTxn: false,
		Requests: []*pb.Request{{
			Ts:        150,
			Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")}},
		}},
	})
	require.NoError(t, err)
}

func TestStampTimestamps_RejectsRawRequestInsideTxnEnvelope(t *testing.T) {
	t.Parallel()

	alloc := &phaseDForwardAllocator{floor: 100, ceiling: 200}
	i := NewInternalWithEngine(nil, nil, nil, nil, WithInternalTimestampAllocator(alloc),
		WithInternalPrimaryCommitEvidence(recordedPrimaryCommitEvidence(60)))

	resolution := &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_COMMIT,
		Ts:    50,
		Mutations: []*pb.Mutation{{
			Op:    pb.Op_PUT,
			Key:   []byte(kv.TxnMetaPrefix),
			Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: 60}),
		}},
	}
	raw := &pb.Request{Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("k"), Value: []byte("v")}}}

	_, err := i.stampTimestamps(context.Background(), &pb.ForwardRequest{
		IsTxn:    true,
		Requests: []*pb.Request{raw, resolution},
	})
	require.ErrorIs(t, err, kv.ErrInvalidRequest)

	// The all-transactional batch is unaffected.
	_, err = i.stampTimestamps(context.Background(), &pb.ForwardRequest{
		IsTxn:    true,
		Requests: []*pb.Request{resolution},
	})
	require.NoError(t, err)
}

func TestFillForwardedTxnCommitTS_ZeroValuedOnePhaseMetaBlocksExemption(t *testing.T) {
	t.Parallel()

	alloc := &phaseDForwardAllocator{floor: 100}
	i := NewInternalWithEngine(nil, nil, nil, nil, WithInternalTimestampAllocator(alloc))

	meta := func(phase pb.Phase, commitTS uint64) *pb.Request {
		return &pb.Request{
			IsTxn: true,
			Phase: phase,
			Mutations: []*pb.Mutation{{
				Op:    pb.Op_PUT,
				Key:   []byte(kv.TxnMetaPrefix),
				Value: kv.EncodeTxnMeta(kv.TxnMeta{PrimaryKey: []byte("k"), CommitTS: commitTS}),
			}},
		}
	}

	// The one-phase meta carries no timestamp of its own; it would be filled
	// with the COMMIT's exempt one.
	mixed := []*pb.Request{meta(pb.Phase_NONE, 0), meta(pb.Phase_COMMIT, 60)}
	_, err := i.fillForwardedTxnCommitTS(context.Background(), mixed, 50)
	require.Error(t, err)
	require.ErrorIs(t, err, kv.ErrTSOTimestampPrePhaseD)
}

// The export defaults only fill in a bound the request left unset, so without a
// ceiling one ExportVersions call can scan and decode an arbitrary portion of
// the source store before producing its next streamed response. For a sparse
// family or route filter that accepts few rows, math.MaxUint64 removes the only
// work bound there is.
func TestExportRangeVersionsOptionsClampOversizedBounds(t *testing.T) {
	t.Parallel()

	i := &Internal{}
	opts := i.exportRangeVersionsOptions(&pb.ExportRangeVersionsRequest{
		ChunkBytes:      ^uint32(0),
		MaxScannedBytes: ^uint64(0),
	})

	require.Equal(t, uint64(maxMigrationExportChunkBytes), opts.MaxBytes)
	require.Equal(t, uint64(maxMigrationExportScanBytes), opts.MaxScannedBytes)
}

// Unset bounds still take the defaults, and a request under the ceiling passes
// through so a caller can still ask for smaller chunks.
func TestExportRangeVersionsOptionsKeepDefaultsAndSmallerRequests(t *testing.T) {
	t.Parallel()

	i := &Internal{}
	defaults := i.exportRangeVersionsOptions(&pb.ExportRangeVersionsRequest{})
	require.Equal(t, uint64(defaultMigrationExportChunkBytes), defaults.MaxBytes)
	require.Equal(t,
		uint64(defaultMigrationExportChunkBytes*defaultMigrationExportScanFactor),
		defaults.MaxScannedBytes)

	smaller := i.exportRangeVersionsOptions(&pb.ExportRangeVersionsRequest{
		ChunkBytes:      4096,
		MaxScannedBytes: 8192,
	})
	require.Equal(t, uint64(4096), smaller.MaxBytes)
	require.Equal(t, uint64(8192), smaller.MaxScannedBytes)
}

type recordingRelay struct {
	channel, message []byte
}

func (r *recordingRelay) Publish(channel, message []byte) int64 {
	r.channel, r.message = channel, message
	return 3
}

func TestInternalRelayPublishPassesOpaqueBytes(t *testing.T) {
	t.Parallel()
	relay := &recordingRelay{}
	server := NewInternalWithEngine(nil, nil, nil, relay)
	req := &pb.RelayPublishRequest{Channel: []byte{0, 255}, Message: []byte{1, 0, 254}}
	resp, err := server.RelayPublish(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, int64(3), resp.GetSubscribers())
	require.Equal(t, req.Channel, relay.channel)
	require.Equal(t, req.Message, relay.message)
}

func TestInternalRelayPublishWithoutRelay(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		relay PublishRelay
	}{
		{"nil interface", nil},
		{"typed nil", (*RedisPubSubRelay)(nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := NewInternalWithEngine(nil, nil, nil, tc.relay)
			resp, err := server.RelayPublish(t.Context(), &pb.RelayPublishRequest{Channel: []byte("channel")})
			require.NoError(t, err)
			require.NotNil(t, resp)
			require.Zero(t, resp.GetSubscribers())
		})
	}
}

type internalTimestampSource struct {
	next  uint64
	err   error
	calls int
}

func (s *internalTimestampSource) Next(context.Context) (uint64, error) {
	s.calls++
	return s.next, s.err
}

func TestInternalTimestampAfterSelection(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	src := &internalTimestampSource{next: 8}
	server := NewInternalWithEngine(nil, nil, nil, nil,
		WithInternalTimestampAllocator(&phaseDForwardAllocator{floor: 100}),
		WithInternalTimestampAllocator(src))
	_, err := server.nextTimestampAfter(ctx, ^uint64(0), "overflow")
	require.ErrorIs(t, err, kv.ErrTxnCommitTSRequired)
	require.Zero(t, src.calls)
	_, err = server.nextTimestampAfter(ctx, 8, "floor")
	require.ErrorIs(t, err, kv.ErrTxnCommitTSRequired)
	require.ErrorContains(t, err, "floor")
	require.Equal(t, 1, src.calls)
	src.next = 10
	ts, err := server.nextTimestampAfter(ctx, 8, "ordinary")
	require.NoError(t, err)
	require.Equal(t, uint64(10), ts)
	src.err = context.Canceled
	ts, err = server.nextTimestampAfter(ctx, 8, "canceled")
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, ts)
	src.err = kv.ErrTSOAllocatorRequired
	ts, err = server.nextTimestampAfter(ctx, 8, "legacy")
	require.NoError(t, err)
	require.Equal(t, uint64(9), ts)
	require.Equal(t, 4, src.calls)
	WithInternalTimestampAllocator(nil)(server)
	ts, err = server.nextTimestampAfter(ctx, 8, "cleared")
	require.NoError(t, err)
	require.Equal(t, uint64(9), ts)
	require.Equal(t, 4, src.calls)
}
