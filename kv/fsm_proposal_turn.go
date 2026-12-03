package kv

import (
	"bytes"
	"slices"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const maxProposalTurnPayloadSize = 128 << 10

var _ raftengine.ProposalTurnClassifier = (*kvFSM)(nil)

// IsProposalTurnPayload recognizes independent, already-stamped proposals.
// Classification uses only the frame. Admission and apply still run per entry.
func (*kvFSM) IsProposalTurnPayload(payload []byte) bool {
	if bytes.HasPrefix(payload, []byte(versionCASFrame)) {
		return len(payload) <= maxProposalTurnPayloadSize && proposalTurnCAS(payload)
	}
	return boundedProposalTurnPut(payload) != nil
}

func boundedProposalTurnPut(payload []byte) *pb.Request {
	if len(payload) < 2 || len(payload) > maxProposalTurnPayloadSize || payload[0] != raftEncodeSingle {
		return nil
	}
	requests, err := decodeRaftRequests(payload)
	if err != nil || !proposalTurnPutShape(requests[0], len(payload)-1) {
		return nil
	}
	return requests[0]
}

func proposalTurnCAS(payload []byte) bool {
	req, err := DecodeVersionCASRaftPayload(payload)
	if err != nil {
		return false
	}
	header, cas := req.Mutations[0], req.Mutations[1]
	// V2 CAS metadata can carry just the commit timestamp. The shared decoder
	// has already validated the version, header length and optional fields.
	if header.Value[0] == txnMetaVersionV2 && header.Value[1] != txnMetaFlagCommitTS {
		return false
	}
	return proposalTurnRequestFields(req, len(payload)-len(versionCASFrame), "is_txn", "ts", "mutations", "observed_route_version", "version_cas_group_id") &&
		proposalTurnFields(cas, "op", "key", "value", "expected_commit_ts") &&
		proposalTurnHeaderAndKey(header, cas.Key)
}

func proposalTurnPutShape(req *pb.Request, bodySize int) bool {
	if !req.IsTxn || req.Ts == 0 || len(req.Mutations) != 2 ||
		!proposalTurnRequestFields(req, bodySize, "is_txn", "ts", "mutations", "read_keys", "observed_route_version") {
		return false
	}
	header, put := req.Mutations[0], req.Mutations[1]
	if !proposalTurnFields(put, "key", "value") || !proposalTurnHeaderAndKey(header, put.Key) ||
		!proposalTurnReadSet(req.ReadKeys, put.Key) {
		return false
	}
	// The coordinator emits V1 for a fresh PUT. Retry and prepare metadata
	// have other versions.
	if header.Value[0] != txnMetaVersionV1 {
		return false
	}
	_, meta, ok := decodeCASRequestMeta(header, put)
	return ok && meta.CommitTS > req.Ts
}

func proposalTurnReadSet(keys [][]byte, written []byte) bool {
	return len(keys) == 0 || (len(keys) == 1 && bytes.Equal(keys[0], written))
}

func proposalTurnRequestFields(req *pb.Request, wireSize int, allowed ...protoreflect.Name) bool {
	return proto.Size(req) == wireSize && proposalTurnFields(req, allowed...)
}

func proposalTurnHeaderAndKey(header *pb.Mutation, key []byte) bool {
	// Logical routing keys (including partition-resolver keys) can themselves
	// resemble direct point keys. Leave namespace-prefixed keys to normal scheduling.
	return validCASHeader(header) && proposalTurnFields(header, "key", "value") &&
		versionCASDirectKey(key) && (key[0] != '!' || bytes.IndexByte(key, '|') < 0) &&
		appendBatchMetadataIsComplete(header.Value, key)
}

// Check populated fields by name so a newly generated proto field also falls
// back. The caller checks the decoded size against the wire size to catch
// overwritten singular fields and explicitly encoded defaults lost on decode.
func proposalTurnFields(message proto.Message, allowed ...protoreflect.Name) bool {
	m := message.ProtoReflect()
	if len(m.GetUnknown()) != 0 {
		return false
	}
	ok := true
	m.Range(func(field protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		ok = slices.Contains(allowed, field.Name())
		return ok
	})
	return ok
}
