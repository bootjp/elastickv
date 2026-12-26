package kv

import (
	"bytes"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

// HasTxnOwnerMeta also catches a damaged V6 header. A legacy batch must
// never become a second path to owner-tagged state.
func HasTxnOwnerMeta(req *pb.Request) bool {
	return len(req.GetMutations()) > 0 && ownerMetaHeader(req.Mutations[0])
}

func hasTxnOwner(reqs []*pb.Request) bool {
	for _, r := range reqs {
		if HasTxnOwnerMeta(r) {
			return true
		}
	}
	return false
}

func marshalTxnOwnerFrame(req *pb.Request) ([]byte, error) {
	if !HasTxnOwnerMeta(req) {
		return nil, ErrInvalidRequest
	}
	meta, _, err := extractTxnMeta(req.Mutations)
	if err != nil || !validOwnerPhase(req, meta) {
		return nil, errors.Join(ErrTxnInvalidMeta, err)
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
	if err != nil || len(raw) >= maxMarshaledCommandSize-len(raftengine.TxnOwnerFrame) {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	return append([]byte(raftengine.TxnOwnerFrame), raw...), nil
}

// DecodeTxnOwnerRaftPayload checks the canonical envelope. The actual
// participant is known only at the destination, on admission and apply.
func DecodeTxnOwnerRaftPayload(data []byte) (*pb.Request, error) {
	if !raftengine.IsTxnOwnerFrame(data) || len(data) >= maxMarshaledCommandSize {
		return nil, ErrInvalidRequest
	}
	req := new(pb.Request)
	if err := proto.Unmarshal(data[len(raftengine.TxnOwnerFrame):], req); err != nil {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	canonical, err := marshalTxnOwnerFrame(req)
	if err != nil || !bytes.Equal(data, canonical) {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	return req, nil
}

func ownerRequestForGroup(data []byte, group uint64) (*pb.Request, error) {
	req, err := DecodeTxnOwnerRaftPayload(data)
	if err != nil {
		return nil, err
	}
	if req.Phase == pb.Phase_PREPARE {
		meta, _, err := extractTxnMeta(req.Mutations)
		if err != nil {
			return nil, err
		}
		if err := validateOwnerProjection(group, req, meta); err != nil {
			return nil, err
		}
	}
	return req, nil
}
