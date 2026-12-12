package etcd

import (
	"crypto/ed25519"
	"encoding/binary"
	"math"

	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
)

// Older Raft peers preserve unknown Message fields while verifying the v1
// signature. RaftContext remains byte-for-byte unchanged for ReadIndex and
// leadership transfer. The field is stripped only after admission and the
// second verification at the Raft owner.
const mvccPromotionWireTag protowire.Number = 1000
const mvccPromotionWireVersion byte = 1
const mvccPromotionWireHeaderSize = 5
const maxMVCCPromotionWireBytes = 1 << 20

func appendMVCCPromotionWire(msg *raftpb.Message, frame mvccPeerWireContext) error {
	if !frame.carriesPromotion() {
		return nil
	}
	payload, err := encodeMVCCPromotionWire(frame)
	if err != nil {
		return err
	}
	_, _, found, err := extractMVCCPromotionWire(msg)
	if err != nil || found {
		return errors.Join(errMVCCPeerParticipation, err)
	}
	unknown := append([]byte(nil), msg.ProtoReflect().GetUnknown()...)
	unknown = protowire.AppendTag(unknown, mvccPromotionWireTag, protowire.BytesType)
	unknown = protowire.AppendBytes(unknown, payload)
	msg.ProtoReflect().SetUnknown(unknown)
	return nil
}

func encodeMVCCPromotionWire(frame mvccPeerWireContext) ([]byte, error) {
	size := mvccPromotionCertificateSignedSize + ed25519.SignatureSize
	if len(frame.Promotion) != 0 && len(frame.Promotion) != size {
		return nil, errors.WithStack(errMVCCPeerParticipation)
	}
	if len(frame.Grants) > math.MaxUint16 {
		return nil, errors.WithStack(errMVCCPeerParticipation)
	}
	needed := mvccPromotionWireHeaderSize + len(frame.Promotion) + len(frame.Grants)*size
	if needed > maxMVCCPromotionWireBytes {
		return nil, errors.WithStack(errMVCCPeerParticipation)
	}
	for _, grant := range frame.Grants {
		if len(grant) != size {
			return nil, errors.WithStack(errMVCCPeerParticipation)
		}
	}
	payload := []byte{mvccPromotionWireVersion}
	payload = binary.BigEndian.AppendUint16(payload, uint16(len(frame.Promotion))) //nolint:gosec // Bound by the fixed certificate size above.
	payload = binary.BigEndian.AppendUint16(payload, uint16(len(frame.Grants)))    //nolint:gosec // Bounded by MaxUint16 above.
	payload = append(payload, frame.Promotion...)
	for _, grant := range frame.Grants {
		payload = append(payload, grant...)
	}
	return payload, nil
}

func decodeMVCCPromotionWire(payload []byte, maxGrants int) (promotion []byte, grants [][]byte, err error) {
	size := mvccPromotionCertificateSignedSize + ed25519.SignatureSize
	if !validMVCCPromotionWireHeader(payload, maxGrants, size) {
		return nil, nil, errors.WithStack(errMVCCPeerParticipation)
	}
	promotionSize := int(binary.BigEndian.Uint16(payload[1:3]))
	count := int(binary.BigEndian.Uint16(payload[3:5]))
	payload = payload[mvccPromotionWireHeaderSize:]
	if promotionSize != 0 {
		promotion = append([]byte(nil), payload[:promotionSize]...)
	}
	payload = payload[promotionSize:]
	grants = make([][]byte, 0, count)
	for range count {
		grants = append(grants, append([]byte(nil), payload[:size]...))
		payload = payload[size:]
	}
	return promotion, grants, nil
}

func validMVCCPromotionWireHeader(payload []byte, maxGrants, certificateSize int) bool {
	if len(payload) < mvccPromotionWireHeaderSize || len(payload) > maxMVCCPromotionWireBytes || payload[0] != mvccPromotionWireVersion {
		return false
	}
	promotionSize := int(binary.BigEndian.Uint16(payload[1:3]))
	count := int(binary.BigEndian.Uint16(payload[3:5]))
	return count <= maxGrants && (promotionSize == 0 || promotionSize == certificateSize) &&
		len(payload) == mvccPromotionWireHeaderSize+promotionSize+count*certificateSize && (promotionSize != 0 || count != 0)
}

func extractMVCCPromotionWire(msg *raftpb.Message) (payload, remaining []byte, found bool, err error) {
	unknown := msg.ProtoReflect().GetUnknown()
	remaining = make([]byte, 0, len(unknown))
	for len(unknown) != 0 {
		number, kind, tagSize := protowire.ConsumeTag(unknown)
		if tagSize < 0 {
			return nil, nil, false, errors.WithStack(errMVCCPeerParticipation)
		}
		valueSize := protowire.ConsumeFieldValue(number, kind, unknown[tagSize:])
		if valueSize < 0 {
			return nil, nil, false, errors.WithStack(errMVCCPeerParticipation)
		}
		field := unknown[:tagSize+valueSize]
		if number == mvccPromotionWireTag {
			if found || kind != protowire.BytesType {
				return nil, nil, false, errors.WithStack(errMVCCPeerParticipation)
			}
			value, n := protowire.ConsumeBytes(unknown[tagSize:])
			if n < 0 {
				return nil, nil, false, errors.WithStack(errMVCCPeerParticipation)
			}
			payload, found = value, true
		} else {
			remaining = append(remaining, field...)
		}
		unknown = unknown[tagSize+valueSize:]
	}
	return payload, remaining, found, nil
}
