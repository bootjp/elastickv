package etcd

import (
	"bytes"
	"encoding/binary"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// A zero field number makes the prefix invalid legacy protobuf. Each
// combination has its own version. Requiring both must reject a peer
// prepared for just one, even on snapshots and membership removal.
const (
	featureWireMagic        = "\x00EKVR"
	receiptWireVersion byte = 1
	ownerWireVersion   byte = 2
	wireGroupOffset         = len(featureWireMagic) + 1
	featureWireSize         = wireGroupOffset + 8
)

var errReceiptWire = errors.New("incompatible Raft feature protocol or group")

type groupProtocol struct {
	group    uint64
	required raftbootstrap.RequiredFeatures
}

func (p groupProtocol) version() byte {
	var v byte
	if p.required.DynamoReceipts {
		v |= receiptWireVersion
	}
	if p.required.TxnOwners {
		v |= ownerWireVersion
	}
	return v
}

// RequireFeatures publishes a monotonic upgrade under exclusive directory
// ownership before any listener is exposed.
func (o *RaftDirectoryOwnership) RequireFeatures(dir string, expected *raftbootstrap.Intent, add raftbootstrap.RequiredFeatures) error {
	if o == nil || o.root == nil {
		return errors.WithStack(ErrOfflineBaseline)
	}
	if err := o.verify(dir); err != nil {
		return err
	}
	return errors.WithStack(raftbootstrap.NewStore(dir).RequireFeatures(expected, add))
}

func (e *Engine) configureFeatureWire() error {
	required, err := raftbootstrap.ReadRequiredFeatures(e.dataDir)
	if err != nil {
		return errors.WithStack(err)
	}
	if required != (raftbootstrap.RequiredFeatures{}) && e.groupID == 0 {
		return errReceiptWire
	}
	e.protocol = groupProtocol{group: e.groupID, required: required}
	return nil
}

// A newer snapshot, WAL or database alongside an old marker must not
// reopen the previous wire. Both recovery paths run the same checks.
func validateFeatureRecovery(fsm StateMachine, group uint64, required raftbootstrap.RequiredFeatures) error {
	if v, ok := fsm.(interface{ ValidateDynamoReceiptRecovery(uint64, bool) error }); ok {
		if err := v.ValidateDynamoReceiptRecovery(group, required.DynamoReceipts); err != nil {
			return errors.WithStack(err)
		}
	}
	if v, ok := fsm.(interface{ ValidateTxnOwnerRecovery(uint64, bool) error }); ok {
		return errors.WithStack(v.ValidateTxnOwnerRecovery(group, required.TxnOwners))
	}
	if required.TxnOwners {
		return errReceiptWire
	}
	return nil
}

func (e *Engine) RequiresDynamoItemReceipts() bool {
	return e != nil && e.protocol.required.DynamoReceipts
}
func (e *Engine) RequiresTxnOwners() bool {
	return e != nil && e.protocol.required.TxnOwners
}

func (p groupProtocol) header(extra int) []byte {
	version := p.version()
	if version == 0 {
		return nil
	}
	data := make([]byte, featureWireSize, featureWireSize+extra)
	copy(data, featureWireMagic)
	data[len(featureWireMagic)] = version
	binary.BigEndian.PutUint64(data[wireGroupOffset:], p.group)
	return data
}

func marshalRaftMessage(p groupProtocol, msg *raftpb.Message) ([]byte, error) {
	if p.version() == 0 {
		raw, err := proto.Marshal(msg)
		return raw, errors.WithStack(err)
	}
	raw, err := (proto.MarshalOptions{}).MarshalAppend(p.header(proto.Size(msg)), msg)
	return raw, errors.WithStack(err)
}

func (t *GRPCTransport) frameSnapshotHeader(header []byte) []byte {
	if t.protocol.version() == 0 {
		return header
	}
	return append(t.protocol.header(len(header)), header...)
}

// Peer-session routing validates the group and a known wire version.
// The transport additionally enforces exact equality with the disk mode.
func unframeFeatureMessage(group uint64, data []byte) ([]byte, byte, error) {
	if len(data) <= featureWireSize || !bytes.HasPrefix(data, []byte(featureWireMagic)) ||
		group == 0 || binary.BigEndian.Uint64(data[wireGroupOffset:]) != group {
		return nil, 0, errReceiptWire
	}
	version := data[len(featureWireMagic)]
	if version == 0 || version & ^(receiptWireVersion|ownerWireVersion) != 0 {
		return nil, 0, errReceiptWire
	}
	return data[featureWireSize:], version, nil
}

func (t *GRPCTransport) decodeRaftMessage(data []byte, msg *raftpb.Message) error {
	if required := t.protocol.version(); required != 0 {
		inner, version, err := unframeFeatureMessage(t.protocol.group, data)
		if err != nil || version != required {
			return errReceiptWire
		}
		data = inner
	}
	return errors.WithStack(proto.Unmarshal(data, msg))
}
