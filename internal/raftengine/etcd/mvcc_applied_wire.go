package etcd

import (
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
)

// This tag is retained in the signed protobuf body by older peers. It lets
// new peers report their applied configuration without changing the v1 frame
// statement, so a rolling upgrade keeps Raft traffic interoperable.
const mvccAppliedWireTag protowire.Number = 1001

func appendMVCCAppliedWire(msg *raftpb.Message, index uint64) error {
	_, _, found, err := scanMVCCAppliedWire(msg.ProtoReflect().GetUnknown())
	if err != nil || found {
		return errors.Join(errMVCCPeerParticipation, err)
	}
	if index == 0 {
		return nil
	}
	unknown := append([]byte(nil), msg.ProtoReflect().GetUnknown()...)
	unknown = protowire.AppendTag(unknown, mvccAppliedWireTag, protowire.VarintType)
	unknown = protowire.AppendVarint(unknown, index)
	msg.ProtoReflect().SetUnknown(unknown)
	return nil
}

func extractMVCCAppliedWire(unknown []byte) (uint64, []byte, error) {
	index, remaining, _, err := scanMVCCAppliedWire(unknown)
	return index, remaining, err
}

func scanMVCCAppliedWire(unknown []byte) (index uint64, remaining []byte, found bool, err error) {
	remaining = make([]byte, 0, len(unknown))
	for len(unknown) != 0 {
		number, kind, tagSize := protowire.ConsumeTag(unknown)
		if tagSize < 0 {
			return 0, nil, false, errors.WithStack(errMVCCPeerParticipation)
		}
		valueSize := protowire.ConsumeFieldValue(number, kind, unknown[tagSize:])
		if valueSize < 0 {
			return 0, nil, false, errors.WithStack(errMVCCPeerParticipation)
		}
		if number == mvccAppliedWireTag {
			if found || kind != protowire.VarintType {
				return 0, nil, false, errors.WithStack(errMVCCPeerParticipation)
			}
			index, _ = protowire.ConsumeVarint(unknown[tagSize:])
			if index == 0 {
				return 0, nil, false, errors.WithStack(errMVCCPeerParticipation)
			}
			found = true
		} else {
			remaining = append(remaining, unknown[:tagSize+valueSize]...)
		}
		unknown = unknown[tagSize+valueSize:]
	}
	return index, remaining, found, nil
}
