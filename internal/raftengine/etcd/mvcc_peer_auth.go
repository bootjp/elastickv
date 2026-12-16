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
	SenderID                string `json:"-"`
	SenderAddress           string `json:"-"`
	SnapshotPeers           []Peer `json:"-"`
	snapshotAddressUpdates  snapshotAddressUpdates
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
		msg.Snapshot = snapshotMetadataOnly(msg.Snapshot)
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
	if err := appendMVCCSenderRouteWire(&msg, frame.SenderID, frame.SenderAddress, frame.SnapshotPeers); err != nil {
		return raftpb.Message{}, err
	}
	frame.SenderID, frame.SenderAddress, frame.SnapshotPeers = "", "", nil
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
	frame.AppliedIndex, remaining, err = extractMVCCAppliedWire(remaining)
	if err != nil {
		return frame, err
	}
	frame.SenderID, frame.SenderAddress, frame.SnapshotPeers, frame.unknownWithoutPromotion, err = extractMVCCSenderRouteWire(remaining)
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
	view, err := e.loadMVCCParticipationView(ctx, configuration, conf, e.fsm)
	if err != nil {
		return nil, err
	}
	if configuration != e.currentConfigIndex() || conf != e.mvccPeerConf.Load() {
		return nil, errors.WithStack(errMVCCPeerParticipation)
	}
	e.mvccPeerView.Store(view)
	return view, nil
}

func (e *Engine) loadMVCCParticipationView(ctx context.Context, configuration uint64, conf *raftpb.ConfState, candidate StateMachine) (*mvccPeerParticipationView, error) {
	fsm, ok := candidate.(interface {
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
	if reader, ok := candidate.(raftengine.AppliedConfigurationAware); ok && reader.AppliedConfigurationIndex() != 0 {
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
	if err := e.captureMVCCPromotions(req); err != nil {
		return err
	}
	return e.captureMVCCSenderRoute(req)
}

func mvccPeerIsLearner(conf *raftpb.ConfState, id uint64) bool {
	return (slices.Contains(conf.GetLearners(), id) || slices.Contains(conf.GetLearnersNext(), id)) &&
		!mvccPeerCanVote(conf, id)
}

func mvccPeerCanVote(conf *raftpb.ConfState, id uint64) bool {
	return slices.Contains(conf.GetVoters(), id) || slices.Contains(conf.GetVotersOutgoing(), id)
}

type mvccInboundRoutes struct {
	snapshot      *snapshotRouteCandidate
	reply         verifiedPeerRoute
	electionReply string
}

func (e *Engine) unwrapMVCCPeerMessage(ctx context.Context, msg raftpb.Message) (raftpb.Message, mvccInboundRoutes, error) {
	if e.peerMVCCAuth == nil {
		return msg, mvccInboundRoutes{}, nil
	}
	frame, err := e.verifyMVCCPeerContext(ctx, msg)
	if err != nil {
		return msg, mvccInboundRoutes{}, err
	}
	routes, err := e.stageMVCCPeerRoutes(ctx, msg, frame)
	if err != nil {
		return msg, mvccInboundRoutes{}, err
	}
	if e.rawNode != nil && isFollowerResponse(msg.GetType()) {
		basic := e.rawNode.BasicStatus()
		if err := e.verifyMVCCLearnerResponse(ctx, msg, frame, basic.GetTerm(), basic.RaftState == etcdraft.StateLeader); err != nil {
			return msg, mvccInboundRoutes{}, err
		}
	}
	e.retainSnapshotAddressUpdates(&msg, routes.snapshot)
	e.recordMVCCPeerApplied(msg, frame)
	msg.Context = frame.RaftContext
	msg.ProtoReflect().SetUnknown(frame.unknownWithoutPromotion)
	return msg, routes, nil
}

func (e *Engine) stageMVCCPeerRoutes(ctx context.Context, msg raftpb.Message, frame mvccPeerWireContext) (mvccInboundRoutes, error) {
	if msg.GetType() == raftpb.MsgSnap {
		candidate, err := e.stageMVCCSnapshotRoutes(msg, frame)
		if err == nil {
			err = e.verifyResolvedSnapshotRoutes(msg, candidate)
		}
		return candidate.inboundRoutes(), err
	}
	if peer := e.stageMVCCLeaderReplyRoute(msg, frame); peer.NodeID != 0 {
		return mvccInboundRoutes{reply: e.verifiedMVCCPeerRoute(peer, frame)}, nil
	}
	if address := e.stageMVCCElectionReplyRoute(msg, frame); address != "" {
		return mvccInboundRoutes{electionReply: address}, nil
	}
	peer, err := e.stageProvisionalMVCCRoute(ctx, msg, frame)
	return mvccInboundRoutes{reply: e.verifiedMVCCPeerRoute(peer, frame)}, err
}

func (e *Engine) verifiedMVCCPeerRoute(peer Peer, frame mvccPeerWireContext) verifiedPeerRoute {
	route := verifiedPeerRoute{peer: peer, participation: frame.Participation.From}
	if view := e.mvccPeerView.Load(); view != nil {
		request := view.members[peer.NodeID]
		if request.Participation == route.participation {
			route.enrollment = request.AddedIndex
		}
	}
	if peer.NodeID != 0 && len(frame.Promotion) != 0 {
		if proof, err := e.peerMVCCAuth.parsePinnedPromotion(frame.Promotion); err == nil &&
			proof.statement.Candidate.ID == peer.NodeID && proof.statement.Candidate.Participation == route.participation {
			route.promotion = proof.statement.Promotion
			route.learnerAdd = proof.statement.LearnerAdd
			if route.enrollment == 0 {
				route.enrollment = proof.statement.LearnerAdd.Index
			}
		}
	}
	return route
}

// A lagging voter may still have this promoted candidate's old address.
// Use the signed endpoint only for the reply, including a rejection that
// tells the candidate the voter is already in a higher term.
func (e *Engine) stageMVCCElectionReplyRoute(msg raftpb.Message, frame mvccPeerWireContext) string {
	if !e.requiresMVCCSnapshotRoutes() || e.rawNode == nil || e.awaitingMVCCLearner.Load() != nil ||
		frame.Participation.From == [32]byte{} || frame.SenderAddress == "" {
		return ""
	}
	if kind := msg.GetType(); (kind == raftpb.MsgPreVote || kind == raftpb.MsgVote) && msg.GetTerm() != 0 &&
		e.knownMVCCReplyPeer(msg.GetFrom(), frame).Address != "" {
		return frame.SenderAddress
	}
	return ""
}

func (e *Engine) stepWithMVCCReplyRoute(msg *raftpb.Message, routes mvccInboundRoutes) error {
	if routes.electionReply != "" {
		return errors.WithStack(e.rawNode.StepWithVoteReplyContext(msg, []byte(routes.electionReply)))
	}
	before := e.rawNode.BasicStatus()
	if err := e.rawNode.Step(msg); err != nil {
		return errors.WithStack(err)
	}
	e.publishMVCCReplyRoute(*msg, routes.reply, before)
	return nil
}

// A known peer can have moved since our last applied configuration. For a
// peer still listed as a learner, verifyPeerParticipation has already checked
// its signed promotion. Stage its address until Raft confirms leadership.
func (e *Engine) stageMVCCLeaderReplyRoute(msg raftpb.Message, frame mvccPeerWireContext) Peer {
	if !e.canStageMVCCLeaderReplyRoute(msg) || frame.SenderAddress == "" {
		return Peer{}
	}
	peer := e.knownMVCCReplyPeer(msg.GetFrom(), frame)
	if peer.NodeID != 0 {
		peer.Address = frame.SenderAddress
	}
	return peer
}

func (e *Engine) knownMVCCReplyPeer(from uint64, frame mvccPeerWireContext) Peer {
	peer := e.peers[from]
	conf := e.mvccPeerConf.Load()
	promoted := len(frame.Promotion) != 0 && mvccPeerIsLearner(conf, from)
	if from == e.nodeID || peer.ID != frame.SenderID ||
		(!mvccPeerCanVote(conf, from) && !promoted) {
		return Peer{}
	}
	return peer
}

func (e *Engine) canStageMVCCLeaderReplyRoute(msg raftpb.Message) bool {
	if e.rawNode == nil || !e.requiresMVCCSnapshotRoutes() || e.awaitingMVCCLearner.Load() != nil ||
		!isMVCCLeaderRouteMessage(msg.GetType()) {
		return false
	}
	return canAcceptMVCCLeaderRoute(e.rawNode.BasicStatus(), msg)
}

func canAcceptMVCCLeaderRoute(status etcdraft.BasicStatus, msg raftpb.Message) bool {
	term := msg.GetTerm()
	return term != 0 && (term > status.GetTerm() ||
		(term == status.GetTerm() && (status.Lead == 0 || status.Lead == msg.GetFrom())))
}

// A lagging learner needs the promoted sender's route to answer an append
// before it applies the sender's enrollment. Validate before stepping Raft and
// publish only after the message establishes native authority for its term.
func (e *Engine) stageProvisionalMVCCRoute(ctx context.Context, msg raftpb.Message, frame mvccPeerWireContext) (Peer, error) {
	if e.UsesProtectedMembership() || e.awaitingMVCCLearner.Load() != nil ||
		len(frame.Promotion) == 0 || frame.SenderAddress == "" || !e.canStageProvisionalMVCCRoute(msg) {
		return Peer{}, nil
	}
	view, err := e.mvccParticipationView(ctx)
	if err != nil {
		return Peer{}, err
	}
	if view.members[msg.GetFrom()].Participation != [32]byte{} {
		return Peer{}, nil
	}
	if err := e.verifyUnknownPromotedSender(view, msg.GetFrom(), frame.Participation.From, frame.Promotion); err != nil {
		return Peer{}, errors.Join(errMVCCPeerParticipation, err)
	}
	sender := Peer{NodeID: msg.GetFrom(), ID: frame.SenderID, Address: frame.SenderAddress}
	if err := e.validateMVCCSnapshotPeer(sender); err != nil {
		return Peer{}, err
	}
	return sender, e.checkMVCCSnapshotPeerConflicts(sender, nil)
}

func (e *Engine) canStageProvisionalMVCCRoute(msg raftpb.Message) bool {
	if e.rawNode == nil || msg.GetTerm() == 0 {
		return false
	}
	status := e.rawNode.BasicStatus()
	from, term := msg.GetFrom(), msg.GetTerm()
	if term < status.GetTerm() {
		return false
	}
	if msg.GetType() == raftpb.MsgVote || msg.GetType() == raftpb.MsgPreVote {
		// Election replies may need a route before any leader is known.
		return e.peers[from].Address == ""
	}
	return e.peers[from].Address == "" && isMVCCLeaderRouteMessage(msg.GetType()) && canAcceptMVCCLeaderRoute(status, msg)
}

func isMVCCLeaderRouteMessage(kind raftpb.MessageType) bool {
	return kind == raftpb.MsgApp || kind == raftpb.MsgHeartbeat
}

func (e *Engine) publishMVCCReplyRoute(msg raftpb.Message, route verifiedPeerRoute, before etcdraft.BasicStatus) {
	if route.peer.NodeID == 0 || e.transport == nil {
		return
	}
	status := e.rawNode.BasicStatus()
	var ok bool
	route.term, ok = mvccReplyRouteTerm(before, status, msg)
	if !ok {
		return
	}
	e.expireUncommittedMVCCRoutes(status)
	route.observedTerm = status.GetTerm()
	id := route.peer.NodeID
	if route.term != 0 && route.term <= e.snapshotAddressUpdates[id].enrollmentTerm {
		return
	}
	route.recordable = route.term != 0 && e.peers[id].ID == route.peer.ID && mvccPeerCanVote(e.mvccPeerConf.Load(), id)
	if e.transport.rememberVerifiedRoute(route) {
		e.captureWALVerifiedRoutes(route)
		if e.peerDispatchers != nil {
			e.startPeerDispatcher(id)
		}
	}
}

func mvccReplyRouteTerm(before, after etcdraft.BasicStatus, msg raftpb.Message) (uint64, bool) {
	term, kind := msg.GetTerm(), msg.GetType()
	if isMVCCLeaderRouteMessage(kind) || kind == raftpb.MsgSnap {
		return term, canAcceptMVCCLeaderRoute(before, msg) && acceptedMVCCLeader(after, term, msg.GetFrom())
	}
	if kind == raftpb.MsgVote {
		return 0, after.GetTerm() == term && after.GetVote() == msg.GetFrom()
	}
	return 0, kind == raftpb.MsgPreVote && term > after.GetTerm()
}

func acceptedMVCCLeader(status etcdraft.BasicStatus, term, from uint64) bool {
	return status.RaftState == etcdraft.StateFollower && status.GetTerm() == term && status.Lead == from
}

func (e *Engine) expireUncommittedMVCCRoutes(status etcdraft.BasicStatus) {
	if e.transport == nil || !e.requiresMVCCSnapshotRoutes() {
		return
	}
	for _, id := range e.transport.expireUncommittedRoutes(status) {
		e.stopPeerDispatcher(id)
	}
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
		_, err := verifySnapshotAddressUpdateAuthority(msg.GetSnapshot(), false)
		return mvccPeerWireContext{}, err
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
	frame.snapshotAddressUpdates, err = verifySnapshotAddressUpdateAuthority(msg.GetSnapshot(),
		e.requiresMVCCSnapshotRoutes() && len(frame.SnapshotPeers) != 0)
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
		(mvccPeerCanVote(view.conf, msg.GetFrom()) || mvccPeerIsLearner(view.conf, msg.GetFrom())) &&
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
