package etcd

import (
	"bytes"
	"encoding/binary"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// A zero protobuf field number makes this header undecodable by a legacy
// Raft peer, including an old executable started on a pre-upgrade disk.
const receiptWireMagic = "\x00EKVR\x01"
const receiptWireSize = len(receiptWireMagic) + 8

var errReceiptWire = errors.New("incompatible Raft item receipt format or group")

// RequireDynamoReceipts runs before any listeners are exposed.
func (o *RaftDirectoryOwnership) RequireDynamoReceipts(dir string, expected *raftbootstrap.Intent) error {
	if o == nil || o.root == nil {
		return errors.WithStack(ErrOfflineBaseline)
	}
	if err := o.verify(dir); err != nil {
		return err
	}
	return errors.WithStack(raftbootstrap.NewStore(dir).RequireDynamoReceipts(expected))
}

func (e *Engine) configureReceiptWire() error {
	required, err := raftbootstrap.DynamoReceiptFence(e.dataDir)
	if err != nil {
		return errors.WithStack(err)
	}
	if required {
		if e.groupID == 0 {
			return errReceiptWire
		}
		e.dynamoReceiptGroup = e.groupID
	}
	return nil
}

// Check the replayed state before starting service. Restoring a newer
// WAL or database beside an old directory marker must not reopen the old wire.
func validateReceiptRecovery(fsm StateMachine, group uint64, required bool) error {
	if v, ok := fsm.(interface{ ValidateDynamoReceiptRecovery(uint64, bool) error }); ok {
		return errors.WithStack(v.ValidateDynamoReceiptRecovery(group, required))
	}
	return nil
}

func (e *Engine) RequiresDynamoItemReceipts() bool {
	return e != nil && e.dynamoReceiptGroup != 0
}

func receiptWireHeader(group uint64) []byte {
	if group == 0 {
		return nil
	}
	b := make([]byte, receiptWireSize)
	copy(b, receiptWireMagic)
	binary.BigEndian.PutUint64(b[len(receiptWireMagic):], group)
	return b
}

func marshalRaftMessage(group uint64, msg *raftpb.Message) ([]byte, error) {
	if group == 0 {
		data, err := proto.Marshal(msg)
		return data, errors.WithStack(err)
	}
	data := make([]byte, receiptWireSize, receiptWireSize+proto.Size(msg))
	copy(data, receiptWireMagic)
	binary.BigEndian.PutUint64(data[len(receiptWireMagic):], group)
	raw, err := (proto.MarshalOptions{}).MarshalAppend(data, msg)
	return raw, errors.WithStack(err)
}

func (t *GRPCTransport) receiptSnapshotHeader(header []byte) []byte {
	if t.dynamoReceiptGroup == 0 {
		return header
	}
	return append(receiptWireHeader(t.dynamoReceiptGroup), header...)
}

func unframeReceiptMessage(group uint64, data []byte) ([]byte, error) {
	if group == 0 {
		return data, nil
	}
	if len(data) <= receiptWireSize || !bytes.HasPrefix(data, []byte(receiptWireMagic)) ||
		binary.BigEndian.Uint64(data[len(receiptWireMagic):]) != group {
		return nil, errReceiptWire
	}
	return data[receiptWireSize:], nil
}

func (t *GRPCTransport) decodeRaftMessage(data []byte, msg *raftpb.Message) error {
	raw, err := unframeReceiptMessage(t.dynamoReceiptGroup, data)
	if err != nil {
		return err
	}
	return errors.WithStack(proto.Unmarshal(raw, msg))
}
