package kv

import (
	"bytes"

	"github.com/bootjp/elastickv/internal/raftengine"
)

var _ raftengine.AppendBatchClassifier = (*kvFSM)(nil)

func (*kvFSM) IsAppendBatchPayload(payload []byte) bool {
	if put := boundedProposalTurnPut(payload); put != nil {
		// The validated read set is either empty or exactly the written key.
		return len(put.ReadKeys) == 1 && put.ObservedRouteVersion != 0
	}
	if len(payload) > maxMarshaledCommandSize || !bytes.HasPrefix(payload, []byte(versionCASFrame)) {
		return false
	}
	// The decoder checks the standalone CAS shape, including the user key and
	// route proof. An admission term belongs only to a timestamp-bound request.
	req, err := DecodeVersionCASRaftPayload(payload)
	if err != nil || req.GetTimestampBindingAdmissionTerm() != 0 || len(req.ProtoReflect().GetUnknown()) != 0 {
		return false
	}
	for _, mutation := range req.GetMutations() {
		if len(mutation.ProtoReflect().GetUnknown()) != 0 {
			return false
		}
	}
	return appendBatchMetadataIsComplete(req.Mutations[0].Value, req.Mutations[1].Key)
}

func appendBatchMetadataIsComplete(meta, primary []byte) bool {
	if len(meta) == 0 {
		return false
	}
	switch meta[0] {
	case txnMetaVersionV1:
		// Shape validation matched the decoded primary to the CAS key.
		// Legacy V1 reads allow a suffix after that primary.
		return len(meta)-txnMetaV1HeaderSize == len(primary)
	case txnMetaVersionV2:
		return true // The V2 decoder already checked for trailing bytes.
	default:
		return false
	}
}
