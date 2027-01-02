package kv

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestTxnOwnerCanonicalFrame(t *testing.T) {
	t.Parallel()
	requests := ownerPrepareRequests()
	owner, err := bindTxnOwner(requests, 2)
	require.NoError(t, err)
	plan := multiShardTxn{primaryKey: []byte("z"), owner: owner}
	for _, phase := range []pb.Phase{pb.Phase_PREPARE, pb.Phase_COMMIT, pb.Phase_ABORT} {
		req := proto.CloneOf(requests[1])
		req.Phase = phase
		if phase != pb.Phase_PREPARE {
			req.Mutations = []*pb.Mutation{plan.terminalMeta(30), {Key: []byte("a"), Op: pb.Op_PUT}}
		}
		payload, err := marshalAdmittedRaftCommand(t.Context(), []*pb.Request{req}, false)
		require.NoError(t, err)
		require.Equal(t, "\x06TOP\x01", string(payload[:5]))
		decoded, err := decodeRaftRequests(payload)
		require.NoError(t, err)
		require.Len(t, decoded, 1)
		require.True(t, proto.Equal(req, decoded[0]))
		for _, malformed := range [][]byte{payload[:5], append(append([]byte(nil), payload...), payload[5:]...), append(append([]byte(nil), payload...), 0xf8, 0x7f, 1)} {
			_, err = decodeRaftRequests(malformed)
			require.Error(t, err)
		}
		_, err = marshalAdmittedRaftCommand(t.Context(), []*pb.Request{req, req}, false)
		require.Error(t, err)
		_, err = marshalAdmittedRaftCommand(t.Context(), []*pb.Request{req}, true)
		require.Error(t, err)
		req.Phase = pb.Phase_NONE
		_, err = marshalAdmittedRaftCommand(t.Context(), []*pb.Request{req}, false)
		require.Error(t, err)
	}
}

func TestTxnOwnerBareAndUnactivatedApply(t *testing.T) {
	t.Parallel()
	requests := ownerPrepareRequests()
	_, err := bindTxnOwner(requests, 2)
	require.NoError(t, err)
	raw, err := proto.Marshal(requests[1])
	require.NoError(t, err)
	for _, data := range [][]byte{append([]byte{raftEncodeSingle}, raw...), append([]byte("\x06TOP\x01"), raw...)} {
		f := dynamoReceiptFixture(t)
		f.SetApplyIndex(1)
		require.IsType(t, (*haltApplyResponse)(nil), f.Apply(data))
		exists, readErr := f.store.ExistsAt(t.Context(), txnLockKey([]byte("a")), ^uint64(0))
		require.NoError(t, readErr)
		require.False(t, exists)
	}
}

func TestTxnOwnerExplicitAbortRequiresPrimary(t *testing.T) {
	t.Parallel()
	reqs := ownerPrepareRequests()
	owner, err := bindTxnOwner(reqs, 2)
	require.NoError(t, err)
	primary := abortRequestFor(reqs[2])
	require.NotNil(t, primary)
	encoded, err := marshalAdmittedRaftCommand(t.Context(), []*pb.Request{primary}, false)
	require.NoError(t, err)
	req, err := DecodeTxnOwnerRaftPayload(encoded)
	require.NoError(t, err)
	meta, muts, err := extractTxnMeta(req.Mutations)
	require.NoError(t, err)
	require.Equal(t, owner, meta.Owner)
	require.Empty(t, meta.OwnerManifest)
	require.Len(t, muts, 1)
	require.Empty(t, muts[0].Value)
	// TransactionManager.Abort cannot consult the primary from a secondary.
	// Only the coordinator and resolver have a confirmed rollback receipt.
	for _, manager := range []Transactional{&TransactionManager{}, &LeaderProxy{}} {
		_, err = manager.Abort(t.Context(), []*pb.Request{reqs[1]})
		require.ErrorIs(t, err, ErrTxnInvalidMeta)
		_, err = manager.Abort(t.Context(), []*pb.Request{reqs[2], reqs[1]})
		require.ErrorIs(t, err, ErrTxnInvalidMeta)
	}
	participant := newOwnerTestCluster(t, true).groups[2]
	_, err = participant.Commit(t.Context(), []*pb.Request{reqs[2]})
	require.NoError(t, err)
	_, err = abortOwnedPrimary(t.Context(), participant, []*pb.Request{reqs[2]})
	require.NoError(t, err)
	require.Len(t, participant.entries, 2)
	require.Equal(t, pb.Phase_ABORT, participant.entries[1].Phase)
	participant.readOwnerRecord(t, txnRollbackKey(meta.PrimaryKey, req.Ts))
}

func TestTxnOwnerRejectsCAS(t *testing.T) {
	t.Parallel()
	for name, prefix := range map[string]string{"point": versionCASFrame, "scoped": raftengine.ScopedCASFrame} {
		t.Run(name, func(t *testing.T) {
			req := casApplyRequest(20, 21, 12, "key", "replacement")
			if prefix == raftengine.ScopedCASFrame {
				req.Mutations[1].ExpectedCommitTs = 0
				req.Mutations[1].ExpectedScopedVersion = scopedCASOwner{scope: [32]byte{1}}.token(12)
			}
			require.NoError(t, ValidateCASProposalShape([]*pb.Request{req}))
			original, err := marshalRaftCommand([]*pb.Request{req})
			require.NoError(t, err)
			_, err = DecodeVersionCASRaftPayload(original)
			require.NoError(t, err)
			meta, _, err := extractTxnMeta(req.Mutations)
			require.NoError(t, err)
			meta.Owner = txnOwner{1}
			req.Mutations[0].Value = EncodeTxnMeta(meta)
			wire, err := proto.Marshal(req)
			require.NoError(t, err)
			_, replayErr := DecodeVersionCASRaftPayload(append([]byte(prefix), wire...))
			require.ErrorIs(t, replayErr, ErrInvalidRequest)
			require.ErrorIs(t, ValidateCASProposalShape([]*pb.Request{req}), ErrInvalidRequest)
		})
	}
}

func TestTxnOwnerRejectsPrivateManifest(t *testing.T) {
	t.Parallel()
	for i := range 2 {
		manifest := twoGroupPrepareFixture()
		require.True(t, ValidTwoGroupPrepareManifest(manifest))
		req := manifest.Participants[i].Prepare
		m, _, err := extractTxnMeta(req.Mutations)
		require.NoError(t, err)
		m.Owner = txnOwner{2}
		req.Mutations[0].Value = EncodeTxnMeta(m)
		require.False(t, ValidTwoGroupPrepareManifest(manifest))
	}
}

func TestTxnOwnerRejectsGuardedCatalog(t *testing.T) {
	t.Parallel()
	original := testGuardedCatalogInner(t)
	require.NoError(t, ValidateGuardedBootstrapInner(raftbootstrap.ControlGuardedCatalog, original))
	req := new(pb.Request)
	require.NoError(t, proto.Unmarshal(original[1:], req))
	meta, _, err := extractTxnMeta(req.Mutations)
	require.NoError(t, err)
	meta.Owner = txnOwner{1}
	req.Mutations[0].Value = EncodeTxnMeta(meta)
	wire, err := proto.Marshal(req)
	require.NoError(t, err)
	err = ValidateGuardedBootstrapInner(raftbootstrap.ControlGuardedCatalog, prependByte(raftEncodeSingle, wire))
	require.ErrorIs(t, err, ErrInvalidGuardedBootstrapInner)
}

func TestTxnOwnerRejectsTimestampBinding(t *testing.T) {
	t.Parallel()
	requests := ownerPrepareRequests()
	_, err := bindTxnOwner(requests, 2)
	require.NoError(t, err)
	request := requests[2]
	request.TimestampBindingOperationId = []byte("0123456789abcdef")
	request.TimestampBindingAdmissionTerm = 2
	require.ErrorIs(t, validateTimestampBindingRequest(request), ErrTimestampBindingInvalid)
}
