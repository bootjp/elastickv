package etcd

import (
	"cmp"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"slices"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// This field is local to WAL HardState. In particular, it is never carried
// in SnapshotMetadata, where it could become another replica's authority.
const (
	walVerifiedRoutesTag        protowire.Number = 1001
	walVerifiedRouteHeaderBytes                  = 3*8 + 3*sha256.Size
	walRouteEntryIdentityBytes                   = 2*8 + 1 + sha256.Size
	walRoutePrefixWordBytes                      = 8
	walRouteIdentityPrefixBytes                  = 2 * walRoutePrefixWordBytes
	maxWALVerifiedRouteBytes                     = walRouteIdentityPrefixBytes + int(maxPersistedPeers)*(walVerifiedRouteHeaderBytes+2*walRouteEntryIdentityBytes+2+maxMVCCRouteAddressBytes)
)

type walVerifiedRoute struct {
	Node, Term, Enrollment          uint64
	Identity, Signer, Participation [32]byte
	Address                         string
	Promotion                       raftengine.AppliedEntryIdentity
	LearnerAdd                      raftengine.AppliedEntryIdentity
}

type walVerifiedRouteState struct {
	auth   *MVCCPeerAuthentication
	state  *raftpb.HardState
	routes []walVerifiedRoute
}

func (a *MVCCPeerAuthentication) walRouteStatement(state *raftpb.HardState, body []byte) []byte {
	stmt := binary.BigEndian.AppendUint64([]byte("elastickv/mvcc/wal-verified-routes/v1\x00"), a.group)
	stmt = append(stmt, a.lineage[:]...)
	stmt = binary.BigEndian.AppendUint64(stmt, a.member)
	stmt = binary.BigEndian.AppendUint64(stmt, state.GetTerm())
	stmt = binary.BigEndian.AppendUint64(stmt, state.GetVote())
	stmt = binary.BigEndian.AppendUint64(stmt, state.GetCommit())
	return append(stmt, body...)
}

func splitWALVerifiedRoutes(state *raftpb.HardState) (other, payload []byte, err error) {
	if state == nil {
		return nil, nil, nil
	}
	for fields := state.ProtoReflect().GetUnknown(); len(fields) > 0; {
		number, kind, n := protowire.ConsumeField(fields)
		if n < 0 {
			return nil, nil, errors.New("invalid WAL HardState extensions")
		}
		if number != walVerifiedRoutesTag {
			other = append(other, fields[:n]...)
		} else {
			if kind != protowire.BytesType || payload != nil {
				return nil, nil, errors.New("invalid WAL verified route field")
			}
			_, _, tag := protowire.ConsumeTag(fields)
			payload, _ = protowire.ConsumeBytes(fields[tag:n])
		}
		fields = fields[n:]
	}
	return other, payload, nil
}

func (s *walVerifiedRouteState) decode(state *raftpb.HardState) ([]walVerifiedRoute, error) {
	_, payload, err := splitWALVerifiedRoutes(state)
	if err != nil || payload == nil {
		return nil, err
	}
	if len(payload) <= ed25519.SignatureSize || len(payload) > maxWALVerifiedRouteBytes+ed25519.SignatureSize {
		return nil, errors.New("invalid WAL verified route payload size")
	}
	sig, body := payload[:ed25519.SignatureSize], payload[ed25519.SignatureSize:]
	if !ed25519.Verify(s.auth.peers[s.auth.member], s.auth.walRouteStatement(state, body), sig) {
		return nil, errors.New("WAL verified routes failed local signer or lineage authentication")
	}
	return decodeWALVerifiedRoutes(body, s.auth.member, state.GetTerm(), state.GetCommit())
}

func decodeWALVerifiedRoutes(body []byte, local, term, commit uint64) ([]walVerifiedRoute, error) {
	header, body := walVerifiedRouteInventoryHeader(body)
	var routes []walVerifiedRoute
	var previous uint64
	for len(body) >= header && len(routes) < int(maxPersistedPeers) {
		route, n := decodeWALVerifiedRoute(body, header)
		if n < 0 {
			return nil, errors.New("truncated WAL verified route")
		}
		if !route.valid(local, term, commit, previous) ||
			(header == walVerifiedRouteHeaderBytes+2*walRouteEntryIdentityBytes && !route.validLearnerAdd()) {
			return nil, errors.New("invalid WAL verified route descriptor")
		}
		routes, previous, body = append(routes, route), route.Node, body[n:]
	}
	if len(body) != 0 || len(routes) == 0 {
		return nil, errors.New("invalid WAL verified route inventory size")
	}
	if header == walVerifiedRouteHeaderBytes+walRouteEntryIdentityBytes {
		// The authenticated legacy descriptor lost the signed add identity.
		// Keep committed routes and discard pending endpoint authority.
		routes = slices.DeleteFunc(routes, func(route walVerifiedRoute) bool { return route.Promotion.Index != 0 })
	}
	return routes, nil
}

func walVerifiedRouteInventoryHeader(body []byte) (int, []byte) {
	// Node zero is invalid. One zero word precedes promotion-only records;
	// two precede records carrying both signed entry identities.
	header := walVerifiedRouteHeaderBytes
	for offset := 0; offset < walRouteIdentityPrefixBytes && len(body) >= walRoutePrefixWordBytes &&
		binary.BigEndian.Uint64(body) == 0; offset += walRoutePrefixWordBytes {
		header += walRouteEntryIdentityBytes
		body = body[walRoutePrefixWordBytes:]
	}
	return header, body
}

func decodeWALVerifiedRoute(body []byte, header int) (walVerifiedRoute, int) {
	route := walVerifiedRoute{
		Node: binary.BigEndian.Uint64(body), Term: binary.BigEndian.Uint64(body[8:]),
		Enrollment: binary.BigEndian.Uint64(body[16:]), Identity: [32]byte(body[24:56]),
		Signer: [32]byte(body[56:88]), Participation: [32]byte(body[88:120]),
	}
	if header > walVerifiedRouteHeaderBytes {
		route.Promotion = decodeWALRouteEntryIdentity(body[walVerifiedRouteHeaderBytes:])
	}
	if header > walVerifiedRouteHeaderBytes+walRouteEntryIdentityBytes {
		route.LearnerAdd = decodeWALRouteEntryIdentity(body[walVerifiedRouteHeaderBytes+walRouteEntryIdentityBytes:])
	}
	address, n := protowire.ConsumeString(body[header:])
	if n < 0 {
		return walVerifiedRoute{}, n
	}
	route.Address = address
	return route, header + n
}

func decodeWALRouteEntryIdentity(body []byte) raftengine.AppliedEntryIdentity {
	return raftengine.AppliedEntryIdentity{
		Index: binary.BigEndian.Uint64(body), Term: binary.BigEndian.Uint64(body[8:]),
		Type: int32(body[16]), Digest: [32]byte(body[17:walRouteEntryIdentityBytes]),
	}
}

func (r walVerifiedRoute) valid(local, term, commit, previous uint64) bool {
	return r.Node > previous && r.Node != local && r.Term != 0 && r.Term <= term &&
		(r.Promotion == (raftengine.AppliedEntryIdentity{}) || (validMVCCPromotionEntry(r.Promotion) &&
			r.Promotion.Index > max(r.Enrollment, commit) && r.Promotion.Term <= r.Term)) &&
		validMVCCSenderRoute(mvccSenderRoute{ID: "member", Address: r.Address})
}

func (r walVerifiedRoute) validLearnerAdd() bool {
	if r.Promotion.Index == 0 {
		return r.LearnerAdd == (raftengine.AppliedEntryIdentity{})
	}
	return validMVCCLearnerAdd(r.LearnerAdd) && r.LearnerAdd.Index == r.Enrollment && r.LearnerAdd.Term <= r.Promotion.Term
}

func (s *walVerifiedRouteState) encode(state *raftpb.HardState, routes []walVerifiedRoute) (*raftpb.HardState, error) {
	if routes == nil && len(s.routes) == 0 {
		return state, nil
	}
	if routes == nil {
		routes = s.routes
	}
	if etcdraft.IsEmptyHardState(state) {
		state = s.state
	}
	other, _, err := splitWALVerifiedRoutes(state)
	if err != nil {
		return nil, err
	}
	if len(routes) == 0 {
		out := proto.CloneOf(state)
		out.ProtoReflect().SetUnknown(other)
		return out, nil
	}
	if len(routes) > int(maxPersistedPeers) {
		return nil, errors.New("WAL verified route inventory exceeds its size limit")
	}
	body, err := encodeWALVerifiedRoutes(routes, s.auth.member, state.GetTerm(), state.GetCommit())
	if err != nil {
		return nil, err
	}
	sig := ed25519.Sign(s.auth.key, s.auth.walRouteStatement(state, body))
	out := proto.CloneOf(state)
	out.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(other, walVerifiedRoutesTag, protowire.BytesType), append(sig, body...)))
	return out, nil
}

func encodeWALVerifiedRoutes(routes []walVerifiedRoute, local, term, commit uint64) ([]byte, error) {
	body := make([]byte, 0, retainedWALVerifiedRouteBytes(routes))
	withPromotion := slices.ContainsFunc(routes, func(r walVerifiedRoute) bool { return r.Promotion.Index != 0 })
	if withPromotion {
		var prefix [walRouteIdentityPrefixBytes]byte
		body = append(body, prefix[:]...)
	}
	var previous uint64
	for _, route := range routes {
		// A response-only Ready can update a route only after its term has
		// been persisted by this same WAL writer.
		if !route.valid(local, term, commit, previous) || !route.validLearnerAdd() {
			return nil, errors.New("verified route does not match its WAL boundary")
		}
		body = binary.BigEndian.AppendUint64(body, route.Node)
		body = binary.BigEndian.AppendUint64(body, route.Term)
		body = binary.BigEndian.AppendUint64(body, route.Enrollment)
		body = append(body, route.Identity[:]...)
		body = append(body, route.Signer[:]...)
		body = append(body, route.Participation[:]...)
		if withPromotion {
			body = appendWALRouteEntryIdentity(body, route.Promotion)
			body = appendWALRouteEntryIdentity(body, route.LearnerAdd)
		}
		body = protowire.AppendString(body, route.Address)
		previous = route.Node
	}
	return body, nil
}

func appendWALRouteEntryIdentity(body []byte, entry raftengine.AppliedEntryIdentity) []byte {
	body = binary.BigEndian.AppendUint64(body, entry.Index)
	body = binary.BigEndian.AppendUint64(body, entry.Term)
	kind := byte(0)
	switch raftpb.EntryType(entry.Type) {
	case raftpb.EntryNormal:
		// Both identities are zero for a committed route.
	case raftpb.EntryConfChange:
		kind = byte(raftpb.EntryConfChange)
	case raftpb.EntryConfChangeV2:
		kind = byte(raftpb.EntryConfChangeV2)
	}
	body = append(body, kind)
	return append(body, entry.Digest[:]...)
}

// Verified routes belong to the native WAL. During configuration its
// storage is already attached, but the route state is still unset.
func (e *Engine) nativeWALRouteStorage() *nativeRaftStorage {
	native, _ := e.persist.(*nativeRaftStorage)
	return native
}

func (e *Engine) configureWALVerifiedRoutes(state *raftpb.HardState) error {
	native := e.nativeWALRouteStorage()
	if native == nil || !e.requiresMVCCSnapshotRoutes() {
		return nil
	}
	native.verifiedRouteState = &walVerifiedRouteState{auth: e.peerMVCCAuth}
	return native.verifiedRouteState.recover(state)
}

func (s *walVerifiedRouteState) recover(state *raftpb.HardState) error {
	routes, err := s.decode(state)
	if err != nil {
		return err
	}
	s.state, s.routes = state, routes
	return nil
}

type pendingWALPromotion struct {
	route     verifiedPeerRoute
	logged    bool
	recovered bool
}

func (e *Engine) captureWALVerifiedRoutes(route verifiedPeerRoute) {
	native := e.nativeWALRouteStorage()
	if native == nil || native.verifiedRouteState == nil {
		return
	}
	id := route.peer.NodeID
	if route.recordable {
		delete(e.pendingWALPromotions, id)
		e.pendingWALVerifiedRoutes = e.currentWALVerifiedRoutes(e.peers, true)
	} else if route.promotion.Index != 0 {
		e.rememberPendingWALPromotion(pendingWALPromotion{route: route})
	}
}

func (e *Engine) rememberPendingWALPromotion(pending pendingWALPromotion) {
	if e.pendingWALPromotions == nil {
		e.pendingWALPromotions = make(map[uint64]pendingWALPromotion)
	}
	id := pending.route.peer.NodeID
	previous := e.pendingWALPromotions[id]
	if previous.route.term >= pending.route.term {
		return
	}
	if previous.logged {
		// Rewrite the inventory even if the new proof never matches the log.
		e.pendingWALVerifiedRoutes = e.currentWALVerifiedRoutes(e.peers, true)
	}
	e.pendingWALPromotions[id] = pending
}

// Check the applied role, peer identity and enrollment before granting durable
// authority to an endpoint captured from an authenticated leader frame.
func validateVerifiedRoute(route verifiedPeerRoute, peer Peer, view *mvccPeerParticipationView, fence snapshotAddressUpdate) verifiedPeerRoute {
	id := route.peer.NodeID
	if route.term <= max(fence.term, fence.enrollmentTerm) ||
		!mvccPeerCanVote(view.conf, id) || peer.NodeID != id || peer.ID != route.peer.ID {
		return verifiedPeerRoute{}
	}
	member := view.members[id]
	if route.participation != member.Participation || route.enrollment != 0 && route.enrollment != member.AddedIndex {
		return verifiedPeerRoute{}
	}
	route.enrollment = member.AddedIndex
	return route
}

// Bind a candidate in the same WAL write as its accepted log entry. A
// commit-only Ready can resolve it from either stable or unstable storage.
func (e *Engine) capturePromotionWALRoutes() {
	if len(e.pendingWALPromotions) == 0 {
		return
	}
	commit := e.rawNode.BasicStatus().GetCommit()
	changed := false
	for _, pending := range e.pendingWALPromotions {
		changed = e.capturePendingWALPromotion(pending, commit) || changed
	}
	if changed {
		e.pendingWALVerifiedRoutes = e.currentWALVerifiedRoutes(e.peers, true)
	}
}

func (e *Engine) capturePendingWALPromotion(pending pendingWALPromotion, commit uint64) bool {
	route := pending.route
	id := route.peer.NodeID
	matches := e.matchesPendingWALPromotion(pending)
	switch {
	case route.promotion.Index <= commit:
		delete(e.pendingWALPromotions, id)
		if matches && (!pending.recovered || e.validateCommittedWALPromotion(route, commit)) {
			e.activateWALPromotion(route)
		} else {
			e.transport.discardProvisionalRoute(route)
		}
	case matches && !pending.logged:
		pending.logged = true
		e.pendingWALPromotions[id] = pending
	case !matches && pending.logged:
		delete(e.pendingWALPromotions, id)
		e.transport.discardProvisionalRoute(route)
	default:
		return false
	}
	return true
}

func (e *Engine) matchesPendingWALPromotion(pending pendingWALPromotion) bool {
	route := pending.route
	return matchesWALRoutePromotion(route, e.rawNode.LogEntry(route.promotion.Index), e.snapshotAddressUpdates[route.peer.NodeID]) &&
		(!pending.recovered || route.learnerAdd.Index <= e.currentConfigIndex() || e.matchesWALLearnerAdd(route))
}

func (e *Engine) matchesWALLearnerAdd(route verifiedPeerRoute) bool {
	peer := walLearnerAddPeer(e.rawNode.LogEntry(route.learnerAdd.Index), route.learnerAdd, route.peer.NodeID)
	return peer.ID != "" && peer.ID == route.peer.ID
}

func walLearnerAddPeer(entry *raftpb.Entry, identity raftengine.AppliedEntryIdentity, id uint64) Peer {
	if !matchesWALRouteEntry(entry, identity) {
		return Peer{}
	}
	change, err := baselineConfChange(entry)
	if err != nil || !slices.ContainsFunc(change.GetChanges(), func(add *raftpb.ConfChangeSingle) bool {
		return add.GetType() == raftpb.ConfChangeAddLearnerNode && add.GetNodeId() == id
	}) {
		return Peer{}
	}
	peer, _ := decodeConfChangePeerContext(id, change.GetContext())
	return peer
}

// The route and committing HardState are written together, before FSM apply.
// Replay the committed configuration suffix to check which enrollment and
// role will be installed by this WAL boundary.
func (e *Engine) validateCommittedWALPromotion(route verifiedPeerRoute, commit uint64) bool {
	base := max(e.currentConfigIndex(), e.appliedIndex.Load())
	conf := e.mvccPeerConf.Load()
	fence := e.snapshotAddressUpdates[route.peer.NodeID]
	if route.enrollment <= base {
		if !e.matchesAppliedWALLearner(route, conf) {
			return false
		}
		// The applied enrollment can predate snapshots that record this fence.
		fence.enrollmentIndex = max(fence.enrollmentIndex, route.enrollment)
	} else if !e.matchesWALParticipation(route) {
		return false
	}
	return e.replayWALPromotion(route, conf, fence, base, commit)
}

func (e *Engine) replayWALPromotion(route verifiedPeerRoute, conf *raftpb.ConfState, fence snapshotAddressUpdate, base, commit uint64) bool {
	id := route.peer.NodeID
	p := tracker.MakeProgressTracker(defaultMaxInflightMsg, 0)
	config, progress, err := confchange.Restore(confchange.Changer{Tracker: p, LastIndex: commit}, conf)
	if err != nil {
		return false
	}
	p.Config, p.Progress = config, progress
	updates := snapshotAddressUpdates{id: fence}
	peers := make(map[uint64]Peer, 1)
	if peer, ok := e.peers[id]; ok {
		peers[id] = peer
	}
	for index := base + 1; index <= commit; index++ {
		entry := e.rawNode.LogEntry(index)
		if entry == nil {
			return false
		}
		change, err := baselineConfChange(entry)
		if err != nil {
			return false
		}
		if change == nil {
			continue
		}
		if !applyWALPromotionChange(&p, change, route, index, commit) {
			return false
		}
		after := p.ConfState()
		updates.apply(change, conf, after, index, entry.GetTerm())
		for _, member := range change.GetChanges() {
			if member.GetNodeId() == id {
				applyConfigPeerChangeToMap(peers, member.GetType(), id, change.GetContext())
			}
		}
		conf = after
	}
	return matchesCommittedWALPromotion(route, peers[id], conf, updates[id])
}

func applyWALPromotionChange(p *tracker.ProgressTracker, change *raftpb.ConfChangeV2, route verifiedPeerRoute, index, commit uint64) bool {
	if index == route.promotion.Index && !mvccPeerIsLearner(p.ConfState(), route.peer.NodeID) {
		return false
	}
	return baselineApplyConfChange(p, change, commit) == nil
}

func matchesCommittedWALPromotion(route verifiedPeerRoute, peer Peer, conf *raftpb.ConfState, fence snapshotAddressUpdate) bool {
	return peer.ID == route.peer.ID && fence.enrollmentIndex == route.enrollment &&
		mvccPeerCanVote(conf, route.peer.NodeID) && route.term > max(fence.term, fence.enrollmentTerm)
}

func (e *Engine) matchesAppliedWALLearner(route verifiedPeerRoute, conf *raftpb.ConfState) bool {
	id := route.peer.NodeID
	if !mvccPeerIsLearner(conf, id) || e.peers[id].ID != route.peer.ID {
		return false
	}
	ctx := context.Background()
	view, err := e.loadMVCCParticipationView(ctx, e.currentConfigIndex(), conf, e.fsm)
	if err != nil || view.members[id].AddedIndex != route.enrollment || view.members[id].Participation != route.participation {
		return false
	}
	fsm, ok := e.fsm.(raftengine.MVCCLearnerPromotionStateMachine)
	if !ok {
		return false
	}
	add, found, err := fsm.MVCCLearnerAddIdentity(ctx, id)
	if err != nil {
		return false
	}
	if !found {
		return route.learnerAdd == (raftengine.AppliedEntryIdentity{Index: route.enrollment})
	}
	return compatibleMVCCPromotionAdd(add, route.learnerAdd)
}

func (e *Engine) matchesWALParticipation(route verifiedPeerRoute) bool {
	// Use the same participation identity as the FSM for a newly added learner.
	auth := e.peerMVCCAuth
	identity := append([]byte("elastickv/mvcc/learner-participation/v1\x00"), auth.lineage[:]...)
	identity = binary.BigEndian.AppendUint64(identity, auth.group)
	identity = binary.BigEndian.AppendUint64(identity, route.peer.NodeID)
	identity = binary.BigEndian.AppendUint64(identity, route.enrollment)
	return route.participation == sha256.Sum256(identity)
}

func (e *Engine) activateWALPromotion(route verifiedPeerRoute) {
	if peer := e.peers[route.peer.NodeID]; peer.ID != "" && peer.ID != route.peer.ID {
		return
	}
	e.transport.publishDurableVerifiedRoute(route)
}

func matchesWALRoutePromotion(route verifiedPeerRoute, entry *raftpb.Entry, fence snapshotAddressUpdate) bool {
	if route.term <= max(fence.term, fence.enrollmentTerm) || !matchesWALRouteEntry(entry, route.promotion) {
		return false
	}
	change, err := baselineConfChange(entry)
	if err != nil || !isSimpleMVCCPromotion(change) || change.GetChanges()[0].GetNodeId() != route.peer.NodeID {
		return false
	}
	// Check an explicit promotion endpoint against the advertisement before
	// persisting the route.
	peer, ok := decodeConfChangePeerContext(route.peer.NodeID, change.GetContext())
	return !ok || peer.Address == "" || (peer.ID == route.peer.ID && route.term > entry.GetTerm())
}

func matchesWALRouteEntry(entry *raftpb.Entry, identity raftengine.AppliedEntryIdentity) bool {
	return entry != nil && identity == raftengine.NewAppliedEntryIdentity(entry.GetIndex(), entry.GetTerm(), int32(entry.GetType()), entry.GetData())
}

func withWALVerifiedRoute(routes []walVerifiedRoute, descriptor walVerifiedRoute) []walVerifiedRoute {
	id := descriptor.Node
	at, found := slices.BinarySearchFunc(routes, id, func(route walVerifiedRoute, id uint64) int {
		return cmp.Compare(route.Node, id)
	})
	if found {
		routes[at] = descriptor
		return routes
	}
	return slices.Insert(routes, at, descriptor)
}

func (e *Engine) walVerifiedRoute(active verifiedPeerRoute) walVerifiedRoute {
	id := active.peer.NodeID
	return walVerifiedRoute{
		Node: id, Term: active.term, Enrollment: active.enrollment, Address: active.peer.Address,
		Identity: sha256.Sum256([]byte(active.peer.ID)), Signer: sha256.Sum256(e.peerMVCCAuth.peers[id]),
		Participation: active.participation,
	}
}

func (e *Engine) currentWALVerifiedRoutes(members map[uint64]Peer, live bool) []walVerifiedRoute {
	if e.transport == nil {
		return nil
	}
	e.transport.mu.RLock()
	defer e.transport.mu.RUnlock()
	routes := make([]walVerifiedRoute, 0, min(len(members), len(e.transport.verifiedRoutes)))
	for id, active := range e.transport.verifiedRoutes {
		if !active.recordable || !e.includeWALVerifiedRoute(members[id], active, live) {
			continue
		}
		routes = append(routes, e.walVerifiedRoute(active))
	}
	slices.SortFunc(routes, func(a, b walVerifiedRoute) int { return cmp.Compare(a.Node, b.Node) })
	return routes
}

func (e *Engine) includeWALVerifiedRoute(peer Peer, active verifiedPeerRoute, live bool) bool {
	if peer.ID == active.peer.ID && e.peers[peer.NodeID].ID == active.peer.ID {
		return true
	}
	// A lagging receiver may still have both the add and the promotion
	// queued for apply. Restore checks the final roster and enrollment.
	return live && peer.NodeID == 0 && active.promotion.Index > e.currentConfigIndex()
}

// The snapshot sender can advertise a newer provisional route during Step.
// Read the drained WAL inventory so that advertisement cannot replace the
// pending endpoint being evaluated against the candidate.
func (s *nativeRaftStorage) snapshotPendingWALRoutes() map[uint64]walVerifiedRoute {
	if s.verifiedRouteState == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var pending map[uint64]walVerifiedRoute
	for _, route := range s.verifiedRouteState.routes {
		if route.Promotion.Index != 0 {
			if pending == nil {
				pending = make(map[uint64]walVerifiedRoute)
			}
			pending[route.Node] = route
		}
	}
	return pending
}

func (e *Engine) takeWALSnapshotVerifiedRoutes(members []Peer) []walVerifiedRoute {
	native := e.nativeWALRouteStorage()
	if native == nil || native.verifiedRouteState == nil {
		return nil
	}
	e.pendingWALVerifiedRoutes = nil
	e.pendingWALPromotions = nil
	return e.currentWALVerifiedRoutes(makeSnapshotPeerMap(members), false)
}

func (e *Engine) restorePlainWALSnapshot(rd etcdraft.Ready, inventory receivedSnapshotInventory,
	sender verifiedPeerRoute, durable *map[uint64]verifiedPeerRoute,
) error {
	if e.persist == nil {
		return e.restoreReadySnapshotFSM(rd.Snapshot, nil)
	}
	var pending map[uint64]walVerifiedRoute
	if native := e.nativeWALRouteStorage(); native != nil {
		pending = native.snapshotPendingWALRoutes()
	}
	routes := e.takeWALSnapshotVerifiedRoutes(inventory.members)
	var installed map[uint64]verifiedPeerRoute
	commit := func() error {
		return e.persistPlainWALSnapshotRoutes(rd, inventory, routes, installed)
	}
	if len(pending) == 0 && (routes == nil || sender.term == 0) {
		return e.restoreReadySnapshotFSM(rd.Snapshot, commit)
	}
	conf := rd.Snapshot.GetMetadata().GetConfState()
	validate := func(candidate StateMachine) error {
		var err error
		installed, err = e.selectPlainWALSnapshotRoutes(candidate, rd, inventory, conf, sender, pending)
		*durable = installed
		return err
	}
	if restorer, ok := e.fsm.(raftengine.SnapshotCandidateCommitRestorer); ok {
		if err := e.withReadySnapshotReader(rd.Snapshot, func(r io.Reader) error {
			return restorer.RestoreWithRaftSnapshotCandidateCommit(r, inventory.index,
				namespaceApplyMembers(confStateValue(conf)), validate, commit)
		}); err != nil {
			return errors.WithStack(err)
		}
		return errors.Wrap(recoverNamespaceConfiguration(e.fsm, *rd.Snapshot), "recover snapshot namespace configuration")
	}
	if _, staged := e.fsm.(raftengine.SnapshotCommitRestorer); staged {
		return e.restoreReadySnapshotFSM(rd.Snapshot, commit)
	}
	return e.restoreReadySnapshotFSM(rd.Snapshot, func() error {
		if err := validate(e.fsm); err != nil {
			return err
		}
		return commit()
	})
}

func (e *Engine) persistPlainWALSnapshotRoutes(rd etcdraft.Ready, inventory receivedSnapshotInventory,
	routes []walVerifiedRoute, installed map[uint64]verifiedPeerRoute,
) error {
	for _, route := range installed {
		routes = withWALVerifiedRoute(routes, e.walVerifiedRoute(route))
	}
	// HardState both selects the snapshot and carries its verified routes.
	if err := persistReadyWithRoutes(e.persist, rd, e.snapshotWALPeers(inventory.members), routes); err != nil {
		return err
	}
	return errors.Wrap(e.persist.Sync(), "sync received snapshot WAL")
}

func (e *Engine) selectPlainWALSnapshotRoutes(candidate StateMachine, rd etcdraft.Ready,
	inventory receivedSnapshotInventory, conf *raftpb.ConfState, sender verifiedPeerRoute,
	pending map[uint64]walVerifiedRoute,
) (map[uint64]verifiedPeerRoute, error) {
	view, err := e.loadMVCCParticipationView(context.Background(), inventory.index, conf, candidate)
	if err != nil {
		return nil, err
	}
	install := &receivedSnapshotInstall{ready: rd, inventory: inventory,
		senderRoute: sender, pendingRoutes: pending}
	if err := e.selectSnapshotVerifiedRoutes(install, candidate, inventory.roster, view, inventory.addressUpdates); err != nil {
		return nil, err
	}
	return install.installedRoutes, nil
}

func (e *Engine) takeWALVerifiedRoutes() []walVerifiedRoute {
	routes := e.pendingWALVerifiedRoutes
	e.pendingWALVerifiedRoutes = nil
	if routes == nil {
		return nil
	}
	for _, pending := range e.pendingWALPromotions {
		if pending.logged {
			descriptor := e.walVerifiedRoute(pending.route)
			descriptor.Promotion = pending.route.promotion
			descriptor.LearnerAdd = pending.route.learnerAdd
			routes = withWALVerifiedRoute(routes, descriptor)
		}
	}
	return routes
}

// Restore after replay, before campaigning or accepting ingress. The WAL
// fence and final roster win over an obsolete locally verified route.
func (e *Engine) restoreWALVerifiedRoutes() error {
	native := e.nativeWALRouteStorage()
	if native == nil || native.verifiedRouteState == nil || e.transport == nil {
		return nil
	}
	native.mu.Lock()
	routes := native.verifiedRouteState.routes
	native.mu.Unlock()
	if len(routes) == 0 {
		return nil
	}
	view, err := e.loadMVCCParticipationView(context.Background(), e.currentConfigIndex(), e.mvccPeerConf.Load(), e.fsm)
	if err != nil {
		return err
	}
	retained := make([]walVerifiedRoute, 0, len(routes))
	for _, route := range routes {
		if route.Promotion.Index == 0 {
			e.restoreWALVerifiedRoute(route, view)
		} else if !e.restorePendingWALPromotion(route, view) {
			continue
		}
		retained = append(retained, route)
	}
	if len(retained) == len(routes) {
		return nil
	}
	// Rewrite the recovered HardState before ingress. A rejected descriptor
	// would otherwise be reused on the next commit and fail WAL encoding.
	return errors.Wrap(native.saveWithVerifiedRoutes(nil, nil, retained), "discard rejected pending WAL routes")
}

func (e *Engine) restorePendingWALPromotion(route walVerifiedRoute, view *mvccPeerParticipationView) bool {
	peer := e.peers[route.Node]
	fence := e.snapshotAddressUpdates[route.Node]
	beforeAdd := route.LearnerAdd.Index > e.rawNode.BasicStatus().GetCommit()
	switch {
	case beforeAdd:
		peer = walLearnerAddPeer(e.rawNode.LogEntry(route.LearnerAdd.Index), route.LearnerAdd, route.Node)
		if !e.matchesWALRoutePeer(route, peer, fence) {
			return false
		}
	case !e.matchesWALVerifiedRoute(route, peer, view.members[route.Node], fence) ||
		!mvccPeerIsLearner(view.conf, route.Node):
		return false
	}
	peer.Address = route.Address
	pending := verifiedPeerRoute{peer: peer, term: route.Term, participation: route.Participation,
		enrollment: route.Enrollment, promotion: route.Promotion, learnerAdd: route.LearnerAdd}
	if !matchesWALRoutePromotion(pending, e.rawNode.LogEntry(route.Promotion.Index), fence) {
		return false
	}
	e.rememberPendingWALPromotion(pendingWALPromotion{route: pending, logged: true, recovered: true})
	return true
}

func (e *Engine) restoreWALVerifiedRoute(route walVerifiedRoute, view *mvccPeerParticipationView) {
	peer := e.peers[route.Node]
	if !mvccPeerCanVote(view.conf, route.Node) || !e.matchesWALVerifiedRoute(route, peer, view.members[route.Node], e.snapshotAddressUpdates[route.Node]) {
		return
	}
	peer.Address = route.Address
	e.transport.rememberVerifiedRoute(verifiedPeerRoute{
		peer: peer, term: route.Term, participation: route.Participation, enrollment: route.Enrollment, recordable: true,
	})
}

func (e *Engine) matchesWALVerifiedRoute(route walVerifiedRoute, peer Peer, member raftengine.LearnerSnapshotRequest, fence snapshotAddressUpdate) bool {
	return route.Participation == member.Participation && route.Enrollment == member.AddedIndex &&
		e.matchesWALRoutePeer(route, peer, fence)
}

func (e *Engine) matchesWALRoutePeer(route walVerifiedRoute, peer Peer, fence snapshotAddressUpdate) bool {
	key := e.peerMVCCAuth.peers[route.Node]
	return peer.NodeID == route.Node && peer.ID != "" && route.Identity == sha256.Sum256([]byte(peer.ID)) &&
		len(key) == ed25519.PublicKeySize && route.Signer == sha256.Sum256(key) &&
		route.Term > max(fence.term, fence.enrollmentTerm)
}

func retainedWALVerifiedRouteBytes(routes []walVerifiedRoute) uint64 {
	// Count the string header and both in-memory entry identities with padding.
	const routeDescriptorBytes = walVerifiedRouteHeaderBytes + 2*8 + 2*(3*8+sha256.Size)
	size := uint64(cap(routes)) * routeDescriptorBytes
	for _, route := range routes {
		size += uint64(len(route.Address))
	}
	return size
}
