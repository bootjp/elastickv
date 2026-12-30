package clusterbootstrap

import (
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"google.golang.org/protobuf/proto"
)

// TimestampAdmissionPeerMethods reserves the native peer-session lane. Handler
// installation and all-member activation remain separate, default-off gates.
func TimestampAdmissionPeerMethods(group uint64) []peersession.Method {
	if group == noderuntime.DedicatedTSORaftGroupID {
		return []peersession.Method{issueBoundTimestampMethod(group)}
	}
	return []peersession.Method{lookupTimestampBindingMethod(group), proposeTwoGroupPrepareMethod(group),
		verifyTwoGroupPrepareMethod(group), proposeTwoGroupTerminalMethod(group), probeTwoGroupPrepareEvidenceMethod(group)}
}

// Check the session payload before the method-specific fields. Keep the
// original request available to replies that must match its group.
func timestampPeerMethod[Request, Reply proto.Message](group uint64, name string,
	validRequest func(Request) bool, validReply func(peersession.Message, Reply) bool,
) peersession.Method {
	return peersession.Method{
		Name: name,
		BoundRequest: func(binding peersession.RequestBinding, value any) (peersession.Message, error) {
			req, ok := value.(Request)
			if !ok || !bootstrapExactProto(req) || binding.Group != group || !validRequest(req) {
				return peersession.Message{}, peersession.ErrFormat
			}
			return bootstrapControlMessage(binding), nil
		},
		Reply: func(request peersession.Message, value any) (peersession.Message, error) {
			reply, ok := value.(Reply)
			if !ok || !bootstrapExactProto(reply) || !validReply(request, reply) {
				return peersession.Message{}, peersession.ErrFormat
			}
			return bootstrapControlReply(request), nil
		},
	}
}

func probeTwoGroupPrepareEvidenceMethod(group uint64) peersession.Method {
	return timestampPeerMethod(group, pb.Internal_ProbeTwoGroupPrepareEvidence_FullMethodName,
		func(req *pb.ProbeTwoGroupPrepareEvidenceRequest) bool {
			return req.GetVersion() == kv.TwoGroupPrepareEvidenceProbeVersion
		}, func(request peersession.Message, r *pb.ProbeTwoGroupPrepareEvidenceResponse) bool {
			return r.GetVersion() == kv.TwoGroupPrepareEvidenceProbeVersion &&
				r.GetGroupId() == request.Group && r.GetAppliedIndex() != 0 && r.GetLeaderTerm() != 0
		})
}

func verifyTwoGroupPrepareMethod(group uint64) peersession.Method {
	return timestampPeerMethod(group, pb.Internal_VerifyTwoGroupPrepare_FullMethodName,
		func(req *pb.VerifyTwoGroupPrepareRequest) bool { return validPeerManifest(req.GetManifest(), group) },
		func(_ peersession.Message, r *pb.VerifyTwoGroupPrepareResponse) bool {
			return r.GetAppliedIndex() != 0 && r.GetLeaderTerm() != 0
		})
}

func proposeTwoGroupTerminalMethod(group uint64) peersession.Method {
	return timestampPeerMethod(group, pb.Internal_ProposeTwoGroupTerminal_FullMethodName,
		func(req *pb.ProposeTwoGroupTerminalRequest) bool {
			return (req.GetDecision() == pb.Phase_COMMIT || req.GetDecision() == pb.Phase_ABORT) &&
				validPeerManifest(req.GetManifest(), group)
		}, func(_ peersession.Message, r *pb.ProposeTwoGroupTerminalResponse) bool {
			return r.GetCommitIndex() != 0 && r.GetLeaderTerm() != 0
		})
}

func proposeTwoGroupPrepareMethod(group uint64) peersession.Method {
	return timestampPeerMethod(group, pb.Internal_ProposeTwoGroupPrepare_FullMethodName,
		func(req *pb.ProposeTwoGroupPrepareRequest) bool { return validPeerManifest(req.GetManifest(), group) },
		func(_ peersession.Message, r *pb.ProposeTwoGroupPrepareResponse) bool {
			return r.GetCommitIndex() != 0 && r.GetLeaderTerm() != 0
		})
}

func validPeerManifest(manifest *pb.TwoGroupPrepareManifest, group uint64) bool {
	return kv.ValidTwoGroupPrepareManifest(manifest) && twoGroupManifestContainsGroup(manifest, group)
}

func twoGroupManifestContainsGroup(manifest *pb.TwoGroupPrepareManifest, group uint64) bool {
	for _, participant := range manifest.GetParticipants() {
		if participant.GetGroupId() == group {
			return true
		}
	}
	return false
}

func issueBoundTimestampMethod(group uint64) peersession.Method {
	return timestampPeerMethod(group, pb.Internal_IssueBoundTimestamp_FullMethodName,
		func(req *pb.IssueBoundTimestampRequest) bool {
			return req.GetPhysicalBandProtocolVersion() == kv.TSOPhysicalBandProtocolVersion
		}, validIssueBoundTimestampResponse)
}

func validIssueBoundTimestampResponse(_ peersession.Message, response *pb.IssueBoundTimestampResponse) bool {
	if response.GetTimestamp() == 0 ||
		response.GetPhysicalBandProtocolVersion() != kv.TSOPhysicalBandProtocolVersion ||
		response.GetCommittedBandEnd() < response.GetTimestamp() ||
		response.GetCommittedBandEnd()>>16 != response.GetTimestamp()>>16 {
		return false
	}
	return response.GetCommittedBandEnd()&0xffff == 0xffff &&
		response.GetPreviousIssuedCursor() < response.GetTimestamp() &&
		(response.GetPreviousIssuedCursor() == 0 || response.GetPreviousIssuedCursor()>>16 == response.GetTimestamp()>>16)
}

func lookupTimestampBindingMethod(group uint64) peersession.Method {
	return timestampPeerMethod(group, pb.Internal_LookupTimestampBinding_FullMethodName,
		func(req *pb.LookupTimestampBindingRequest) bool {
			return len(req.GetOperationId()) == 16 && req.GetHomeAdmissionVersion() <= kv.TwoGroupHomeDecisionLookupVersion
		}, validLookupTimestampBindingResponse)
}

func validLookupTimestampBindingResponse(_ peersession.Message, response *pb.LookupTimestampBindingResponse) bool {
	if !validLookupTimestampBindingVersion(response) {
		return false
	}
	if response.GetFound() {
		return response.GetTimestamp() != 0 && len(response.GetManifestDigest()) == 32
	}
	return response.GetTimestamp() == 0 && len(response.GetManifestDigest()) == 0 &&
		!response.GetIsTxn() && response.GetPhase() == pb.Phase_NONE
}

func validLookupTimestampBindingVersion(response *pb.LookupTimestampBindingResponse) bool {
	switch response.GetHomeAdmissionVersion() {
	case 0:
		return len(response.GetHomeAdmissionRecord()) == 0 && len(response.GetHomeTerminalRecord()) == 0 && response.GetLeaderTerm() == 0
	case kv.TwoGroupHomeAdmissionVersion:
		return len(response.GetHomeTerminalRecord()) == 0 && validTwoGroupLookupResponse(response)
	case kv.TwoGroupHomeDecisionLookupVersion:
		return validTwoGroupLookupResponse(response)
	default:
		return false
	}
}

func validTwoGroupLookupResponse(response *pb.LookupTimestampBindingResponse) bool {
	return response.GetLeaderTerm() != 0 && response.GetAppliedIndex() != 0 &&
		response.GetFound() == (len(response.GetHomeAdmissionRecord()) != 0)
}
