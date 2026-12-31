package kv

import (
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"google.golang.org/protobuf/proto"
)

// Reserve space for the frame and the largest Phase-D admission floor
// that a leader can add when forwarding the already hashed request.
const ownerFrameOverhead = len(raftengine.TxnOwnerFrame) + 11

func validOwnerPhase(r *pb.Request, m TxnMeta) bool {
	if !validOwnerHeader(r, m) || !validOwnerMutations(r.Mutations[1:]) {
		return false
	}
	switch r.Phase {
	case pb.Phase_PREPARE:
		return validOwnerPrepareMeta(m)
	case pb.Phase_ABORT, pb.Phase_COMMIT:
		return validOwnerTerminal(m, r.Mutations[1:])
	case pb.Phase_NONE:
		return false
	}
	return false
}

func validOwnerPrepareMeta(m TxnMeta) bool {
	return len(m.OwnerManifest) > 0 && m.LockTTLms > 0 && (m.PrepareCommitTS == 0 || m.PrepareCommitTS == m.CommitTS)
}

func validOwnerTerminal(m TxnMeta, keys []*pb.Mutation) bool {
	if len(m.OwnerManifest) != 0 || m.LockTTLms != 0 || m.PrepareCommitTS != 0 {
		return false
	}
	for _, k := range keys {
		if k.Op != pb.Op_PUT || len(k.Value) != 0 || k.RequireAbsent {
			return false
		}
	}
	return true
}

func validOwnerHeader(r *pb.Request, m TxnMeta) bool {
	if !r.GetIsTxn() || r.Ts == 0 || m.CommitTS <= r.Ts || len(r.Mutations) < 2 || m.Owner == (txnOwner{}) ||
		len(m.PrimaryKey) == 0 || isTxnInternalKey(m.PrimaryKey) {
		return false
	}
	return plainOwnerRequest(r) && proto.Equal(r.Mutations[0], &pb.Mutation{
		Op: pb.Op_PUT, Key: txnMetaPrefixBytes, Value: EncodeTxnMeta(m),
	})
}

func plainOwnerRequest(r *pb.Request) bool {
	return r.TimestampBindingAdmissionTerm == 0 && len(r.TimestampBindingOperationId) == 0 && r.VersionCasGroupId == 0 && len(r.ProtoReflect().GetUnknown()) == 0
}

func validOwnerMutations(ms []*pb.Mutation) bool {
	for _, m := range ms {
		if m == nil || len(m.Key) == 0 || isTxnInternalKey(m.Key) ||
			(m.Op != pb.Op_PUT && m.Op != pb.Op_DEL) || usesCAS(m) ||
			m.CommitTsValueOffset != 0 || len(m.ProtoReflect().GetUnknown()) != 0 {
			return false
		}
	}
	return true
}

func ownerMetaHeader(m *pb.Mutation) bool {
	return isTxnMetaKey(m.GetKey()) && len(m.GetValue()) > 0 && m.Value[0] == txnMetaVersionV6
}
