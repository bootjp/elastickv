package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"io"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const mvccPeerContextMagic = "EKV-Raft-MVCC-1\x00"

var errMVCCPeerParticipation = errors.New("invalid Raft peer signature or MVCC participation")

type MVCCPeerAuthentication struct {
	group, member uint64
	lineage       [16]byte
	key           ed25519.PrivateKey
	peers         map[uint64]ed25519.PublicKey
}

func NewMVCCPeerAuthentication(group uint64, lineage [16]byte, member uint64, key ed25519.PrivateKey,
	keys map[uint64][]byte,
) (*MVCCPeerAuthentication, error) {
	if lineage == [16]byte{} || member == 0 || len(key) != ed25519.PrivateKeySize || !bytes.Equal(key[ed25519.SeedSize:], keys[member]) {
		return nil, errors.WithStack(errMVCCPeerParticipation)
	}
	a := &MVCCPeerAuthentication{group: group, member: member, lineage: lineage,
		key: bytes.Clone(key), peers: make(map[uint64]ed25519.PublicKey, len(keys))}
	seen := make(map[[ed25519.PublicKeySize]byte]bool, len(keys))
	for id, public := range keys {
		if id == 0 || len(public) != ed25519.PublicKeySize || seen[[ed25519.PublicKeySize]byte(public)] {
			return nil, errors.WithStack(errMVCCPeerParticipation)
		}
		seen[[ed25519.PublicKeySize]byte(public)] = true
		a.peers[id] = bytes.Clone(public)
	}
	return a, nil
}

type mvccPeerParticipation struct {
	From, To [32]byte
}

type mvccPeerWireContext struct {
	Participation mvccPeerParticipation
	Payload       [32]byte
	RaftContext   []byte
	Signature     []byte
}

func (a *MVCCPeerAuthentication) statement(msg raftpb.Message, frame mvccPeerWireContext) ([]byte, error) {
	msg.Context = frame.RaftContext
	if msg.Snapshot != nil {
		snapshot := *msg.Snapshot
		snapshot.Data = nil // Streaming changes the in-memory snapshot representation.
		msg.Snapshot = &snapshot
	}
	body, err := proto.MarshalOptions{Deterministic: true}.Marshal(&msg)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	statement := binary.BigEndian.AppendUint64([]byte(mvccPeerContextMagic), a.group)
	statement = append(statement, a.lineage[:]...)
	statement = append(statement, frame.Participation.From[:]...)
	statement = append(statement, frame.Participation.To[:]...)
	statement = append(statement, frame.Payload[:]...)
	return append(statement, body...), nil
}

func (a *MVCCPeerAuthentication) sign(msg raftpb.Message, participation mvccPeerParticipation, digest [32]byte) (raftpb.Message, error) {
	if msg.GetFrom() != a.member || len(a.peers[msg.GetTo()]) != ed25519.PublicKeySize {
		return raftpb.Message{}, errors.WithStack(errMVCCPeerParticipation)
	}
	frame := mvccPeerWireContext{Participation: participation, Payload: digest, RaftContext: msg.Context}
	statement, err := a.statement(msg, frame)
	if err != nil {
		return raftpb.Message{}, err
	}
	frame.Signature = ed25519.Sign(a.key, statement)
	body, err := json.Marshal(frame)
	if err != nil {
		return raftpb.Message{}, errors.WithStack(err)
	}
	msg.Context = append([]byte(mvccPeerContextMagic), body...)
	return msg, nil
}

func (a *MVCCPeerAuthentication) verify(msg raftpb.Message) (mvccPeerWireContext, error) {
	encoded, ok := bytes.CutPrefix(msg.Context, []byte(mvccPeerContextMagic))
	key := a.peers[msg.GetFrom()]
	if !ok || msg.GetTo() != a.member || len(key) != ed25519.PublicKeySize {
		return mvccPeerWireContext{}, errors.WithStack(errMVCCPeerParticipation)
	}
	var frame mvccPeerWireContext
	if err := json.Unmarshal(encoded, &frame); err != nil {
		return frame, errors.Join(errMVCCPeerParticipation, err)
	}
	isSnapshot := msg.GetType() == raftpb.MsgSnap
	if isSnapshot != (msg.Snapshot != nil) || isSnapshot != (frame.Payload != [32]byte{}) {
		return frame, errors.WithStack(errMVCCPeerParticipation)
	}
	statement, err := a.statement(msg, frame)
	if err != nil {
		return frame, errors.Join(errMVCCPeerParticipation, err)
	}
	if !ed25519.Verify(key, statement, frame.Signature) {
		return frame, errors.WithStack(errMVCCPeerParticipation)
	}
	return frame, nil
}

type mvccPeerParticipationView struct {
	configuration uint64
	members       map[uint64]raftengine.LearnerSnapshotRequest
}

func (e *Engine) mvccParticipationView(ctx context.Context) (*mvccPeerParticipationView, error) {
	configuration := e.currentConfigIndex()
	if view := e.mvccPeerView.Load(); view != nil && view.configuration == configuration {
		return view, nil
	}
	fsm, ok := e.fsm.(interface {
		MVCCPeerParticipations(context.Context) ([]raftengine.LearnerSnapshotRequest, error)
	})
	if !ok {
		return nil, errors.New("Raft FSM does not expose its MVCC participations")
	}
	requests, err := fsm.MVCCPeerParticipations(ctx)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if configuration != e.currentConfigIndex() {
		return nil, errors.WithStack(errMVCCPeerParticipation)
	}
	view := &mvccPeerParticipationView{configuration: configuration, members: make(map[uint64]raftengine.LearnerSnapshotRequest, len(requests))}
	for _, request := range requests {
		if request.Group != e.peerMVCCAuth.group || request.Lineage != e.peerMVCCAuth.lineage || request.Participation == [32]byte{} {
			return nil, errors.WithStack(errMVCCPeerParticipation)
		}
		view.members[request.Peer] = request
	}
	e.mvccPeerView.Store(view)
	return view, nil
}

func (e *Engine) captureMVCCParticipation(msg raftpb.Message) (mvccPeerParticipation, error) {
	if waiting := e.awaitingMVCCLearner.Load(); waiting != nil {
		return mvccPeerParticipation{From: waiting.request.Participation, To: waiting.peers[msg.GetTo()]}, nil
	}
	view, err := e.mvccParticipationView(context.Background())
	if err != nil {
		return mvccPeerParticipation{}, err
	}
	return mvccPeerParticipation{From: view.members[msg.GetFrom()].Participation, To: view.members[msg.GetTo()].Participation}, nil
}

func (e *Engine) unwrapMVCCPeerMessage(ctx context.Context, msg raftpb.Message) (raftpb.Message, error) {
	if e.peerMVCCAuth == nil {
		return msg, nil
	}
	frame, err := e.verifyMVCCPeerContext(ctx, msg)
	if err != nil {
		return msg, err
	}
	msg.Context = frame.RaftContext
	return msg, nil
}

func (e *Engine) verifyMVCCPeerPayload(ctx context.Context, msg raftpb.Message) error {
	if e.peerMVCCAuth == nil {
		return nil
	}
	frame, err := e.verifyMVCCPeerContext(ctx, msg)
	if err != nil {
		return err
	}
	observed, err := e.mvccPeerSnapshotDigest(ctx, msg)
	if err != nil || observed != frame.Payload {
		return errors.Join(errMVCCPeerParticipation, err)
	}
	return nil
}

func (e *Engine) verifyMVCCPeerContext(ctx context.Context, msg raftpb.Message) (mvccPeerWireContext, error) {
	frame, err := e.peerMVCCAuth.verify(msg)
	if err != nil {
		return frame, err
	}
	return frame, e.verifyPeerParticipation(ctx, msg, frame.Participation)
}

func (e *Engine) verifyPeerParticipation(ctx context.Context, msg raftpb.Message, participation mvccPeerParticipation) error {
	if waiting := e.awaitingMVCCLearner.Load(); waiting != nil {
		return waiting.verifyPeerParticipation(msg, participation)
	}
	view, err := e.mvccParticipationView(ctx)
	if err != nil {
		return errors.Join(errMVCCPeerParticipation, err)
	}
	from, to := view.members[msg.GetFrom()], view.members[msg.GetTo()]
	if participation.From != from.Participation || participation.To != to.Participation {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	if msg.GetType() == raftpb.MsgAppResp && !msg.GetReject() && msg.GetIndex() != 0 && msg.GetIndex() < from.Minimum {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	return nil
}

func (w mvccWaitingLearner) verifyPeerParticipation(msg raftpb.Message, participation mvccPeerParticipation) error {
	from, known := w.peers[msg.GetFrom()]
	if !known || participation.From != from || participation.To != w.request.Participation || !w.admits(msg) {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	return nil
}

func (e *Engine) mvccPeerSnapshotDigest(ctx context.Context, msg raftpb.Message) (digest [32]byte, err error) {
	if msg.GetType() != raftpb.MsgSnap {
		return digest, nil
	}
	reader, err := openBaselineSnapshotPayload(e.dataDir, msg.GetSnapshot())
	if err != nil {
		return digest, err
	}
	defer func() { err = errors.Join(err, reader.Close()) }()
	hash := sha256.New()
	if _, err := io.Copy(hash, migrationContextReader{ctx, reader}); err != nil {
		return digest, errors.WithStack(err)
	}
	return [32]byte(hash.Sum(nil)), nil
}
