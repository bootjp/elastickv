package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"slices"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const mvccPeerContextMagic = "EKV-Raft-MVCC-1\x00"
const mvccPeerPromotionContextMagic = "EKV-Raft-MVCC-2\x00"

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
	Participation           mvccPeerParticipation
	AppliedIndex            uint64 `json:"-"`
	Payload                 [32]byte
	RaftContext             []byte
	Signature               []byte
	Promotion               []byte   `json:",omitempty"`
	Grants                  [][]byte `json:",omitempty"`
	unknownWithoutPromotion []byte
}

func (frame mvccPeerWireContext) carriesPromotion() bool {
	return len(frame.Promotion) != 0 || len(frame.Grants) != 0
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
	domain := mvccPeerContextMagic
	if frame.carriesPromotion() {
		domain = mvccPeerPromotionContextMagic
	}
	statement := binary.BigEndian.AppendUint64([]byte(domain), a.group)
	statement = append(statement, a.lineage[:]...)
	statement = append(statement, frame.Participation.From[:]...)
	statement = append(statement, frame.Participation.To[:]...)
	statement = append(statement, frame.Payload[:]...)
	if domain == mvccPeerPromotionContextMagic {
		statement = binary.BigEndian.AppendUint64(statement, uint64(len(frame.Promotion)))
		statement = append(statement, frame.Promotion...)
		statement = binary.BigEndian.AppendUint64(statement, uint64(len(frame.Grants)))
		for _, grant := range frame.Grants {
			statement = binary.BigEndian.AppendUint64(statement, uint64(len(grant)))
			statement = append(statement, grant...)
		}
	}
	return append(statement, body...), nil
}

func (a *MVCCPeerAuthentication) sign(msg raftpb.Message, participation mvccPeerParticipation, digest [32]byte) (raftpb.Message, error) {
	return a.signFrame(msg, mvccPeerWireContext{Participation: participation, Payload: digest})
}

func (a *MVCCPeerAuthentication) signFrame(msg raftpb.Message, frame mvccPeerWireContext) (raftpb.Message, error) {
	if msg.GetFrom() != a.member || len(a.peers[msg.GetTo()]) != ed25519.PublicKeySize {
		return raftpb.Message{}, errors.WithStack(errMVCCPeerParticipation)
	}
	frame.RaftContext = msg.Context
	if err := appendMVCCAppliedWire(&msg, frame.AppliedIndex); err != nil {
		return raftpb.Message{}, err
	}
	frame.AppliedIndex = 0
	if frame.carriesPromotion() {
		if err := appendMVCCPromotionWire(&msg, frame); err != nil {
			return raftpb.Message{}, err
		}
		frame.Promotion, frame.Grants = nil, nil
	}
	statement, err := a.statement(msg, frame)
	if err != nil {
		return raftpb.Message{}, err
	}
	frame.Signature = ed25519.Sign(a.key, statement)
	body, err := json.Marshal(frame)
	if err != nil {
		return raftpb.Message{}, errors.WithStack(err)
	}
	domain := mvccPeerContextMagic
	if frame.carriesPromotion() {
		domain = mvccPeerPromotionContextMagic
	}
	msg.Context = append([]byte(domain), body...)
	return msg, nil
}

func (a *MVCCPeerAuthentication) verify(msg raftpb.Message) (mvccPeerWireContext, error) {
	key := a.peers[msg.GetFrom()]
	if msg.GetTo() != a.member || len(key) != ed25519.PublicKeySize {
		return mvccPeerWireContext{}, errors.WithStack(errMVCCPeerParticipation)
	}
	frame, err := decodeMVCCPeerFrame(msg.Context, len(a.peers))
	if err != nil {
		return frame, err
	}
	if err := a.verifyMVCCPeerSignature(msg, frame, key); err != nil {
		return frame, err
	}
	return extractMVCCPeerPromotion(msg, frame, len(a.peers))
}

func (a *MVCCPeerAuthentication) verifyMVCCPeerSignature(msg raftpb.Message, frame mvccPeerWireContext,
	key ed25519.PublicKey,
) error {
	isSnapshot := msg.GetType() == raftpb.MsgSnap
	if isSnapshot != (msg.Snapshot != nil) || isSnapshot != (frame.Payload != [32]byte{}) {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	statement, err := a.statement(msg, frame)
	if err != nil {
		return errors.Join(errMVCCPeerParticipation, err)
	}
	if !ed25519.Verify(key, statement, frame.Signature) {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	return nil
}

func extractMVCCPeerPromotion(msg raftpb.Message, frame mvccPeerWireContext, maxGrants int) (mvccPeerWireContext, error) {
	payload, remaining, found, err := extractMVCCPromotionWire(&msg)
	if err != nil {
		return frame, err
	}
	if found {
		if frame.carriesPromotion() {
			return frame, errors.WithStack(errMVCCPeerParticipation)
		}
		frame.Promotion, frame.Grants, err = decodeMVCCPromotionWire(payload, maxGrants)
		if err != nil {
			return frame, err
		}
	}
	frame.AppliedIndex, frame.unknownWithoutPromotion, err = extractMVCCAppliedWire(remaining)
	if err != nil {
		return frame, err
	}
	return frame, nil
}

func decodeMVCCPeerFrame(context []byte, maxGrants int) (mvccPeerWireContext, error) {
	encoded, ok := bytes.CutPrefix(context, []byte(mvccPeerContextMagic))
	withPromotion := false
	if !ok {
		encoded, withPromotion = bytes.CutPrefix(context, []byte(mvccPeerPromotionContextMagic))
		ok = withPromotion
	}
	if !ok {
		return mvccPeerWireContext{}, errors.WithStack(errMVCCPeerParticipation)
	}
	var frame mvccPeerWireContext
	fields := struct {
		*mvccPeerWireContext
		Promotion, Grants mvccJSONField
	}{mvccPeerWireContext: &frame}
	if err := json.Unmarshal(encoded, &fields); err != nil {
		return mvccPeerWireContext{}, errors.Join(errMVCCPeerParticipation, err)
	}
	if err := frame.decodeJSONPromotions(fields.Promotion, fields.Grants, maxGrants); err != nil {
		return mvccPeerWireContext{}, err
	}
	if withPromotion != frame.carriesPromotion() {
		return mvccPeerWireContext{}, errors.WithStack(errMVCCPeerParticipation)
	}
	return frame, nil
}

// Borrow the field from the validated input until decodeMVCCPeerFrame returns.
// json.RawMessage copies the entire field before the receiver can bound it.
type mvccJSONField []byte

func (f *mvccJSONField) UnmarshalJSON(raw []byte) error {
	if *f != nil {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	*f = raw
	return nil
}

func (frame *mvccPeerWireContext) decodeJSONPromotions(promotion, grants mvccJSONField, maxGrants int) error {
	size := mvccPromotionCertificateSignedSize + ed25519.SignatureSize
	// A base64 character can occupy six bytes as a JSON Unicode escape.
	// This also accommodates encoding/json's numeric array form for []byte.
	maxEncoded := len(`""`) + len(`\u0058`)*base64.StdEncoding.EncodedLen(size)
	if len(promotion) != 0 {
		if len(promotion) > maxEncoded {
			return errors.WithStack(errMVCCPeerParticipation)
		}
		if err := json.Unmarshal(promotion, &frame.Promotion); err != nil ||
			(len(frame.Promotion) != 0 && len(frame.Promotion) != size) {
			return errors.Join(errMVCCPeerParticipation, err)
		}
	}
	// Charge the same header and certificate bytes as the binary format.
	limit := min(maxGrants, (maxMVCCPromotionWireBytes-mvccPromotionWireHeaderSize-len(frame.Promotion))/size)
	return frame.decodeJSONGrants(grants, size, maxEncoded, limit)
}

func (frame *mvccPeerWireContext) decodeJSONGrants(grants mvccJSONField, size, maxEncoded, limit int) error {
	if len(grants) == 0 || bytes.Equal(grants, []byte("null")) {
		return nil
	}
	// Include delimiters and whitespace in the aggregate wire budget.
	if grants[0] != '[' || len(grants) > len("[]")+limit*(maxEncoded+len(", ")) {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	// Unmarshal has validated the enclosing JSON. Walk its borrowed elements
	// without giving a decoder the rest of the array as a buffering budget.
	const whitespace = " \t\r\n"
	rest := bytes.TrimLeft(grants[1:len(grants)-1], whitespace)
	for len(rest) != 0 {
		if len(frame.Grants) >= limit {
			return errors.WithStack(errMVCCPeerParticipation)
		}
		raw, err := boundedMVCCJSONGrant(rest, maxEncoded)
		if err != nil {
			return err
		}
		var grant []byte
		if err := json.Unmarshal(raw, &grant); err != nil || len(grant) != size {
			return errors.Join(errMVCCPeerParticipation, err)
		}
		frame.Grants = append(frame.Grants, grant)
		// The enclosing JSON guarantees a comma between elements.
		rest = bytes.TrimLeft(rest[len(raw):], ","+whitespace)
	}
	return nil
}

func boundedMVCCJSONGrant(rest []byte, maxEncoded int) ([]byte, error) {
	// A valid base64 string cannot contain an escaped quote, and a flat
	// byte array cannot contain a nested array. Unmarshal checks the slice.
	var end byte
	switch rest[0] {
	case '"':
		end = '"'
	case '[':
		end = ']'
	default:
		return nil, errors.WithStack(errMVCCPeerParticipation)
	}
	n := bytes.IndexByte(rest[1:min(len(rest), maxEncoded)], end)
	if n < 0 {
		return nil, errors.WithStack(errMVCCPeerParticipation)
	}
	return rest[:n+2], nil
}

type mvccPeerParticipationView struct {
	configuration uint64
	conf          *raftpb.ConfState
	predecessor   uint64
	members       map[uint64]raftengine.LearnerSnapshotRequest
}

type mvccPeerAppliedReport struct {
	participation [32]byte
	index         uint64
}

func (e *Engine) mvccParticipationView(ctx context.Context) (*mvccPeerParticipationView, error) {
	configuration := e.currentConfigIndex()
	conf := e.mvccPeerConf.Load()
	if view := e.mvccPeerView.Load(); view != nil && view.configuration == configuration && view.conf == conf {
		return view, nil
	}
	view, err := e.loadMVCCParticipationView(ctx, configuration, conf)
	if err != nil {
		return nil, err
	}
	if configuration != e.currentConfigIndex() || conf != e.mvccPeerConf.Load() {
		return nil, errors.WithStack(errMVCCPeerParticipation)
	}
	e.mvccPeerView.Store(view)
	return view, nil
}

func (e *Engine) loadMVCCParticipationView(ctx context.Context, configuration uint64, conf *raftpb.ConfState) (*mvccPeerParticipationView, error) {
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
	predecessor := configuration
	if reader, ok := e.fsm.(raftengine.AppliedConfigurationAware); ok && reader.AppliedConfigurationIndex() != 0 {
		predecessor = reader.AppliedConfigurationIndex()
	}
	view := &mvccPeerParticipationView{configuration: configuration, conf: conf, predecessor: predecessor,
		members: make(map[uint64]raftengine.LearnerSnapshotRequest, len(requests))}
	for _, request := range requests {
		if request.Group != e.peerMVCCAuth.group || request.Lineage != e.peerMVCCAuth.lineage || request.Participation == [32]byte{} {
			return nil, errors.WithStack(errMVCCPeerParticipation)
		}
		view.members[request.Peer] = request
	}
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

func (e *Engine) captureMVCCDispatch(req *dispatchRequest) error {
	if !isFollowerResponse(req.msg.GetType()) && (e.protectedMVCCSenderIsLearner(req.msg.GetFrom()) ||
		mvccPeerIsLearner(e.mvccPeerConf.Load(), req.msg.GetFrom())) {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	participation, err := e.captureMVCCParticipation(req.msg)
	if err != nil {
		return err
	}
	req.participation = participation
	return e.captureMVCCPromotions(req)
}

func mvccPeerIsLearner(conf *raftpb.ConfState, id uint64) bool {
	return (slices.Contains(conf.GetLearners(), id) || slices.Contains(conf.GetLearnersNext(), id)) &&
		!mvccPeerCanVote(conf, id)
}

func mvccPeerCanVote(conf *raftpb.ConfState, id uint64) bool {
	return slices.Contains(conf.GetVoters(), id) || slices.Contains(conf.GetVotersOutgoing(), id)
}

func (e *Engine) unwrapMVCCPeerMessage(ctx context.Context, msg raftpb.Message) (raftpb.Message, error) {
	if e.peerMVCCAuth == nil {
		return msg, nil
	}
	frame, err := e.verifyMVCCPeerContext(ctx, msg)
	if err != nil {
		return msg, err
	}
	if e.rawNode != nil && isFollowerResponse(msg.GetType()) {
		basic := e.rawNode.BasicStatus()
		if err := e.verifyMVCCLearnerResponse(ctx, msg, frame, basic.GetTerm(), basic.RaftState == etcdraft.StateLeader); err != nil {
			return msg, err
		}
	}
	e.recordMVCCPeerApplied(msg, frame)
	msg.Context = frame.RaftContext
	msg.ProtoReflect().SetUnknown(frame.unknownWithoutPromotion)
	return msg, nil
}

func (e *Engine) recordMVCCPeerApplied(msg raftpb.Message, frame mvccPeerWireContext) {
	if !isFollowerResponse(msg.GetType()) || frame.AppliedIndex == 0 {
		return
	}
	if e.mvccPeerApplied == nil {
		e.mvccPeerApplied = make(map[uint64]mvccPeerAppliedReport)
	}
	if previous := e.mvccPeerApplied[msg.GetFrom()]; previous.participation == frame.Participation.From && previous.index >= frame.AppliedIndex {
		return
	}
	e.mvccPeerApplied[msg.GetFrom()] = mvccPeerAppliedReport{participation: frame.Participation.From, index: frame.AppliedIndex}
}

func (e *Engine) verifyMVCCPeerPayload(ctx context.Context, msg raftpb.Message) error {
	_, err := e.verifyMVCCPeerPayloadFrame(ctx, msg)
	return err
}

func (e *Engine) verifyMVCCPeerPayloadFrame(ctx context.Context, msg raftpb.Message) (mvccPeerWireContext, error) {
	if e.peerMVCCAuth == nil {
		return mvccPeerWireContext{}, nil
	}
	frame, err := e.verifyMVCCPeerContext(ctx, msg)
	if err != nil {
		return frame, err
	}
	if isFollowerResponse(msg.GetType()) {
		e.mu.RLock()
		term, leader := e.status.Term, e.status.State == raftengine.StateLeader
		e.mu.RUnlock()
		if err := e.verifyMVCCLearnerResponse(ctx, msg, frame, term, leader); err != nil {
			return frame, err
		}
	}
	observed, err := e.mvccPeerSnapshotDigest(ctx, msg)
	if err != nil || observed != frame.Payload {
		return frame, errors.Join(errMVCCPeerParticipation, err)
	}
	return frame, nil
}

func (e *Engine) verifyMVCCLearnerResponse(ctx context.Context, msg raftpb.Message, frame mvccPeerWireContext, term uint64, leader bool) error {
	if e.UsesProtectedMembership() {
		e.mu.RLock()
		learner := e.isLearnerNode[msg.GetFrom()]
		e.mu.RUnlock()
		return verifyPassiveMVCCLearnerResponse(msg, learner, term, leader)
	}
	// An acknowledgment in a higher term can step a voter down. An enrolled
	// sender needs the same evidence for that as for other voter traffic.
	if frame.Participation.From != [32]byte{} && term != 0 && msg.GetTerm() > term {
		if len(frame.Promotion) == 0 && e.isMVCCUnprotectedLearner(msg.GetFrom()) {
			return errors.WithStack(errMVCCPeerParticipation)
		}
		view, err := e.mvccParticipationView(ctx)
		if err != nil {
			return errors.Join(errMVCCPeerParticipation, err)
		}
		if view.members[msg.GetFrom()].Participation == [32]byte{} {
			return e.verifyUnknownPromotedSender(view, msg.GetFrom(), frame.Participation.From, frame.Promotion)
		}
		return e.verifyMVCCVoterSender(ctx, view, view.members[msg.GetFrom()], frame.Promotion)
	}
	return verifyPassiveMVCCLearnerResponse(msg, e.isMVCCUnprotectedLearner(msg.GetFrom()), term, leader)
}

func (e *Engine) isMVCCUnprotectedLearner(peer uint64) bool {
	return mvccPeerIsLearner(e.mvccPeerConf.Load(), peer)
}

func verifyPassiveMVCCLearnerResponse(msg raftpb.Message, learner bool, term uint64, leader bool) error {
	if learner && (!leader || msg.GetTerm() != term) {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	return nil
}

func (e *Engine) verifyMVCCPeerContext(ctx context.Context, msg raftpb.Message) (mvccPeerWireContext, error) {
	if !e.UsesProtectedMembership() && (e.configurationTransition.Load() || e.snapshotRestoring.Load()) {
		return mvccPeerWireContext{}, errors.WithStack(errMVCCPeerParticipation)
	}
	frame, err := e.peerMVCCAuth.verify(msg)
	if err != nil {
		return frame, err
	}
	return frame, e.verifyPeerParticipation(ctx, msg, frame)
}

func (e *Engine) verifyPeerParticipation(ctx context.Context, msg raftpb.Message, frame mvccPeerWireContext) error {
	participation := frame.Participation
	if waiting := e.awaitingMVCCLearner.Load(); waiting != nil {
		return waiting.verifyPeerParticipation(msg, participation)
	}
	view, err := e.mvccParticipationView(ctx)
	if err != nil {
		return errors.Join(errMVCCPeerParticipation, err)
	}
	if view.members[msg.GetFrom()].Participation == [32]byte{} && participation.From != [32]byte{} {
		return e.verifyUnknownMVCCPeerParticipation(view, msg, frame)
	}
	if acceptsLaggingMVCCVoterResponse(view, msg, frame, e.nodeID) {
		return nil
	}
	from, err := verifyMVCCPeerEnrollment(view, msg, participation)
	if err != nil {
		return err
	}
	if from.Participation == [32]byte{} {
		if e.mvccUnenrolledLearnerVoterMessage(view, msg) {
			return errors.WithStack(errMVCCPeerParticipation)
		}
		return nil
	}
	if isFollowerResponse(msg.GetType()) {
		return nil
	}
	return e.verifyMVCCVoterSender(ctx, view, from, frame.Promotion)
}

// A voter that has not learned the promoted member's enrollment signs a
// response with a zero destination participation. Its pinned voter identity
// and the receiver's applied voter role are sufficient to admit that reply.
func acceptsLaggingMVCCVoterResponse(view *mvccPeerParticipationView, msg raftpb.Message,
	frame mvccPeerWireContext, local uint64,
) bool {
	if !isFollowerResponse(msg.GetType()) || frame.Participation.To != [32]byte{} || view.conf == nil {
		return false
	}
	self := view.members[local]
	from := view.members[msg.GetFrom()]
	return self.Participation != [32]byte{} && mvccPeerCanVote(view.conf, local) &&
		mvccPeerCanVote(view.conf, msg.GetFrom()) &&
		frame.Participation.From == from.Participation && !belowMVCCPeerMinimum(msg, from.Minimum)
}

func (e *Engine) verifyUnknownMVCCPeerParticipation(view *mvccPeerParticipationView, msg raftpb.Message,
	frame mvccPeerWireContext,
) error {
	if frame.Participation.To != view.members[msg.GetTo()].Participation {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	if err := e.verifyUnknownPromotedSender(view, msg.GetFrom(), frame.Participation.From, frame.Promotion); err != nil {
		return errors.Join(errMVCCPeerParticipation, err)
	}
	return nil
}

func verifyMVCCPeerEnrollment(view *mvccPeerParticipationView, msg raftpb.Message,
	participation mvccPeerParticipation,
) (raftengine.LearnerSnapshotRequest, error) {
	from, to := view.members[msg.GetFrom()], view.members[msg.GetTo()]
	if participation.From != from.Participation || participation.To != to.Participation {
		return from, errors.WithStack(errMVCCPeerParticipation)
	}
	conf := mvccPromotionConfig(view.conf, view.predecessor)
	if view.conf != nil && !nativeConfigurationContains(conf, msg.GetFrom()) {
		return from, errors.WithStack(errMVCCPeerParticipation)
	}
	if belowMVCCPeerMinimum(msg, from.Minimum) {
		return from, errors.WithStack(errMVCCPeerParticipation)
	}
	return from, nil
}

func (e *Engine) mvccUnenrolledLearnerVoterMessage(view *mvccPeerParticipationView, msg raftpb.Message) bool {
	if isFollowerResponse(msg.GetType()) {
		return false
	}
	return e.protectedMVCCSenderIsLearner(msg.GetFrom()) || mvccPeerIsLearner(view.conf, msg.GetFrom())
}

func belowMVCCPeerMinimum(msg raftpb.Message, minimum uint64) bool {
	return msg.GetType() == raftpb.MsgAppResp && !msg.GetReject() && msg.GetIndex() != 0 && msg.GetIndex() < minimum
}

func (e *Engine) verifyMVCCVoterSender(ctx context.Context, view *mvccPeerParticipationView, from raftengine.LearnerSnapshotRequest, proof []byte) error {
	if e.UsesProtectedMembership() {
		if e.protectedMVCCSenderIsLearner(from.Peer) {
			return errors.WithStack(errMVCCPeerParticipation)
		}
		return nil
	}
	if err := e.verifyMVCCPromotion(ctx, view, from, proof); err != nil {
		return errors.Join(errMVCCPeerParticipation, err)
	}
	return nil
}

func (e *Engine) protectedMVCCSenderIsLearner(id uint64) bool {
	// Protected membership disallows in-band promotion. Unprotected receivers
	// can still see a learner after its promotion has committed elsewhere.
	if !e.UsesProtectedMembership() {
		return false
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.isLearnerNode[id]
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
