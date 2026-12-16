package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"maps"
	"slices"
	"strings"

	"github.com/cockroachdb/errors"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Only the Raft owner can turn a verified candidate into routes. The
// snapshot metadata survives RawNode's clone and inline payload normalization.
type snapshotRouteCandidate struct {
	metadata       *raftpb.SnapshotMetadata
	sender         Peer
	peers          []Peer
	addressUpdates snapshotAddressUpdates
	reply          verifiedPeerRoute
}

// peers is immutable and can outlive this record in queued dispatches.
type retainedSnapshotRoster struct {
	index uint64
	term  uint64
	peers []Peer
}

func newRetainedSnapshotRoster(snapshot *raftpb.Snapshot, peers []Peer) retainedSnapshotRoster {
	return retainedSnapshotRoster{index: snapshotIndex(snapshot), term: snapshot.GetMetadata().GetTerm(), peers: peers}
}

func (e *Engine) rememberSnapshotRoster(snapshot *raftpb.Snapshot, peers []Peer) {
	e.snapshotRosterMu.Lock()
	defer e.snapshotRosterMu.Unlock()
	e.snapshotRoster = newRetainedSnapshotRoster(snapshot, peers)
}

func (e *Engine) retainedSnapshotPeers(metadata *raftpb.SnapshotMetadata) []Peer {
	e.snapshotRosterMu.Lock()
	defer e.snapshotRosterMu.Unlock()
	roster := e.snapshotRoster
	if roster.index != metadata.GetIndex() || roster.term != metadata.GetTerm() {
		return nil
	}
	return roster.peers
}

// Legacy checkpoints can use the current descriptors while they still
// describe the snapshot prefix. A newer configuration needs a new checkpoint.
func (e *Engine) snapshotRosterNeedsCheckpoint(metadata *raftpb.SnapshotMetadata) bool {
	return max(e.currentConfigIndex(), e.persistedPeersIndex) > metadata.GetIndex()
}

// Bind the captured inventory to the dispatch before it leaves the owner.
func (e *Engine) captureMVCCSenderRoute(req *dispatchRequest) error {
	if e.UsesProtectedMembership() {
		return nil
	}
	route := mvccSenderRoute{ID: e.localID, Address: e.mvccSenderAddress()}

	if req.msg.GetType() == raftpb.MsgSnap && mvccPeerCanVote(e.mvccPeerConf.Load(), req.msg.GetFrom()) {
		return e.captureMVCCSnapshotSenderRoute(req, route)
	}
	advertise := len(req.promotionProof) != 0 || (isMVCCLeaderRouteMessage(req.msg.GetType()) &&
		mvccPeerCanVote(e.mvccPeerConf.Load(), req.msg.GetFrom()))
	if advertise && validMVCCSenderRoute(route) {
		req.senderRoute = route
	}
	return nil
}

func (e *Engine) mvccSenderAddress() string {
	if e.mvccSelfAddress != "" {
		return e.mvccSelfAddress
	}
	return e.localAddress
}

func (e *Engine) captureMVCCSnapshotSenderRoute(req *dispatchRequest, route mvccSenderRoute) error {
	metadata := req.msg.GetSnapshot().GetMetadata()
	state := metadata.GetConfState()
	peers := e.retainedSnapshotPeers(metadata)
	if len(peers) == 0 {
		if e.snapshotRosterNeedsCheckpoint(metadata) {
			return errors.WithStack(errMVCCPeerParticipation)
		}
		var err error
		peers, err = peerListForConfState(e.peers, confStateValue(state))
		if err != nil || len(peers) == 0 {
			return errors.Join(errMVCCPeerParticipation, err)
		}
	}
	sender := Peer{NodeID: e.nodeID, ID: route.ID, Address: route.Address}
	if !validMVCCSenderRoute(route) {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	if err := e.validateMVCCSnapshotPeerInventory(state, sender, peers); err != nil {
		return err
	}
	route.Peers = peers
	req.senderRoute = route
	return nil
}

func sameReceivedSnapshot(a, b *raftpb.SnapshotMetadata) bool {
	// Raft fills in an unset AutoLeave before it clones the snapshot.
	// Compare configurations using Raft's membership equivalence.
	return a.GetIndex() != 0 && a.GetIndex() == b.GetIndex() && a.GetTerm() == b.GetTerm() &&
		a.GetConfState().Equivalent(b.GetConfState()) == nil &&
		bytes.Equal(a.ProtoReflect().GetUnknown(), b.ProtoReflect().GetUnknown())
}

func (e *Engine) stageMVCCSnapshotRoutes(msg raftpb.Message, frame mvccPeerWireContext) (*snapshotRouteCandidate, error) {
	if e.UsesProtectedMembership() || frame.SenderAddress == "" ||
		(len(frame.Promotion) == 0 && len(frame.SnapshotPeers) == 0) {
		return nil, nil
	}
	if len(frame.Promotion) == 0 && e.awaitingMVCCLearner.Load() == nil &&
		!mvccPeerCanVote(e.mvccPeerConf.Load(), msg.GetFrom()) {
		return nil, errors.WithStack(errMVCCPeerParticipation)
	}
	// Participation was already verified, including the independently pinned
	// voter roster on a learner that has yet to install its first snapshot.
	metadata := msg.GetSnapshot().GetMetadata()
	sender := Peer{NodeID: msg.GetFrom(), ID: frame.SenderID, Address: frame.SenderAddress}
	if err := e.verifyMVCCSnapshotRoute(metadata.GetConfState(), sender, frame.SnapshotPeers); err != nil {
		return nil, err
	}
	reply := e.verifiedMVCCPeerRoute(sender, frame)
	reply.term = msg.GetTerm()
	return &snapshotRouteCandidate{metadata: proto.CloneOf(metadata), sender: sender, peers: frame.SnapshotPeers,
		addressUpdates: frame.snapshotAddressUpdates, reply: reply}, nil
}

func (candidate *snapshotRouteCandidate) inboundRoutes() mvccInboundRoutes {
	if candidate == nil {
		return mvccInboundRoutes{}
	}
	return mvccInboundRoutes{
		snapshot: candidate,
		reply:    candidate.reply,
	}
}

func (e *Engine) admitObsoleteMVCCSnapshot(ctx context.Context, msg raftpb.Message, digest [32]byte) error {
	if !e.requiresMVCCSnapshotRoutes() || snapshotIndex(msg.GetSnapshot()) > e.AppliedIndex() {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	frame, err := e.verifyMVCCPeerContext(ctx, msg)
	if err != nil {
		return err
	}
	if frame.Payload != digest {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	// AppliedIndex is a lower bound on the owner's commit. The owner will
	// recheck participation and step the metadata to generate the native ACK.
	msg.Snapshot.Data = nil
	return e.admitVerifiedTransportMessage(ctx, msg, frame)
}

func (e *Engine) verifyMVCCSnapshotRoute(state *raftpb.ConfState, sender Peer, peers []Peer) error {
	if err := e.validateMVCCSnapshotPeer(sender); err != nil {
		return err
	}
	if !validSnapshotPeerConfState(state) {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	if err := e.validateMVCCSnapshotPeerInventory(state, sender, peers); err != nil {
		return err
	}
	return e.checkMVCCSnapshotPeerConflicts(sender, peers)
}

// Resolve the roster before Step, including local address overrides and any
// routes needed when an older sender omits its inventory.
func (e *Engine) verifyResolvedSnapshotRoutes(msg raftpb.Message, candidate *snapshotRouteCandidate) error {
	if !e.requiresMVCCSnapshotRoutes() || e.rawNode == nil {
		return nil
	}
	status := e.rawNode.BasicStatus()
	if msg.GetTerm() < status.GetTerm() || msg.GetSnapshot().GetMetadata().GetIndex() <= status.GetCommit() {
		return nil
	}
	if _, err := e.resolveSnapshotInventory(msg.GetSnapshot(), candidate); err != nil {
		return errors.Join(errMVCCPeerParticipation, err)
	}
	return nil
}

func (e *Engine) validateMVCCSnapshotPeerInventory(state *raftpb.ConfState, sender Peer, peers []Peer) error {
	if len(peers) == 0 {
		return nil
	}
	if err := validateSnapshotPeerMembership(state, peers); err != nil {
		return errors.Join(errMVCCPeerParticipation, err)
	}
	for _, peer := range peers {
		if err := e.validateMVCCSnapshotPeer(peer); err != nil {
			return err
		}
		if peer.NodeID == sender.NodeID && peer.ID != sender.ID ||
			peer.NodeID != sender.NodeID && peer.ID == sender.ID {
			return errors.WithStack(errMVCCPeerParticipation)
		}
	}
	return nil
}

func validSnapshotPeerConfState(state *raftpb.ConfState) bool {
	if len(state.GetVoters()) == 0 || len(state.GetVotersOutgoing()) != 0 || len(state.GetLearnersNext()) != 0 || state.GetAutoLeave() {
		return false
	}
	members := namespaceApplyMembers(confStateValue(state))
	return members[0] != 0 && len(members) == len(state.GetVoters())+len(state.GetLearners())
}

func validSnapshotPeerDescriptor(peer Peer) bool {
	return peer.NodeID != 0 && strings.TrimSpace(peer.ID) != "" && strings.TrimSpace(peer.Address) != "" &&
		(peer.Suffrage == SuffrageVoter || peer.Suffrage == SuffrageLearner)
}

func validateSnapshotPeerMembership(state *raftpb.ConfState, peers []Peer) error {
	if !validSnapshotPeerConfState(state) || len(peers) != len(state.GetVoters())+len(state.GetLearners()) ||
		len(peers) > int(maxPersistedPeers) {
		return errors.Wrap(errClusterMismatch, "invalid snapshot peer counts")
	}
	seenNodes := make(map[uint64]string, len(peers))
	seenIDs := make(map[string]struct{}, len(peers))
	for _, peer := range peers {
		if !validSnapshotPeerDescriptor(peer) {
			return errors.Wrap(errClusterMismatch, "invalid snapshot peer descriptor")
		}
		if err := ensureUniquePeer(peer, seenNodes, seenIDs); err != nil {
			return err
		}
	}
	return validateConfState(*state, peers)
}

func (e *Engine) validateMVCCSnapshotPeer(peer Peer) error {
	if peer.NodeID == 0 || !validMVCCSenderRoute(mvccSenderRoute{ID: peer.ID, Address: peer.Address}) ||
		(peer.NodeID == e.nodeID && e.localID != "" && peer.ID != e.localID) {
		return errors.WithStack(errMVCCPeerParticipation)
	}
	return nil
}

func (e *Engine) requiresMVCCSnapshotRoutes() bool {
	return e.peerMVCCAuth != nil && !e.UsesProtectedMembership()
}

func validateMVCCStartupRouteInventory(peers []Peer) error {
	for _, peer := range peers {
		if !validMVCCSenderRoute(mvccSenderRoute{ID: peer.ID, Address: peer.Address}) {
			return errors.Wrapf(errMVCCPeerParticipation, "invalid authenticated snapshot route for member %d; repair the member route before upgrading", peer.NodeID)
		}
	}
	if err := checkMVCCRouteInventoryBudget(peers, true); err != nil {
		return errors.Wrapf(err, "reduce the committed roster with the previous release before upgrading (startup reserves %d address bytes per member)", maxMVCCRouteAddressBytes)
	}
	return nil
}

// The owner validates local recovery before campaigning or opening ingress.
// Remote capability is checked at membership admission so a lagging replica
// can receive the log entries or snapshot that replace a stale roster.
func (e *Engine) validateMVCCSnapshotRouteStartup() error {
	if !e.requiresMVCCSnapshotRoutes() || e.transport == nil {
		return nil
	}
	peers, err := e.mvccSnapshotStartupRoster()
	if err != nil {
		return errors.Wrap(err, "recover complete authenticated snapshot roster")
	}
	if err := validateMVCCStartupRouteInventory(peers); err != nil {
		return err
	}
	return e.restoreWALVerifiedRoutes()
}

func (e *Engine) mvccSnapshotStartupRoster() ([]Peer, error) {
	peers, err := snapshotPeerInventory(e.peers, e.mvccPeerConf.Load())
	if err != nil || len(peers) != 0 {
		return peers, err
	}
	// A waiting learner's local Raft configuration is empty until it
	// installs a snapshot. Validate its provisioned roster in the meantime.
	return slices.Collect(maps.Values(e.peers)), nil
}

func validateMVCCBootstrapRoutes(cfg OpenConfig, peers []Peer, persisted bool) error {
	if persisted || !cfg.Bootstrap || cfg.peerMVCCAuth == nil || cfg.NativeIdentity != nil {
		return nil
	}
	if len(peers) > int(maxPersistedPeers) {
		return errors.Wrapf(errMVCCPeerParticipation, "authenticated snapshot roster is limited to %d members", maxPersistedPeers)
	}
	for _, peer := range peers {
		if len(peer.ID) > maxMVCCNewRouteIDBytes || !validMVCCSenderRoute(mvccSenderRoute{ID: peer.ID, Address: peer.Address}) {
			return errors.Wrapf(errMVCCPeerParticipation, "invalid authenticated snapshot route for member %d", peer.NodeID)
		}
	}
	return checkMVCCRouteInventoryBudget(peers, true)
}

func (e *Engine) admitMVCCSnapshotPeerChange(kind raftpb.ConfChangeType, peer Peer) error {
	if !e.requiresMVCCSnapshotRoutes() || kind == raftpb.ConfChangeRemoveNode {
		return nil
	}
	if err := e.validateMVCCSnapshotPeer(peer); err != nil {
		return errors.Wrap(err, "invalid authenticated snapshot route")
	}
	if len(peer.ID) > maxMVCCNewRouteIDBytes && e.peers[peer.NodeID].ID != peer.ID {
		return errors.Wrapf(errMVCCPeerParticipation, "new authenticated snapshot peer IDs are limited to %d bytes", maxMVCCNewRouteIDBytes)
	}
	return e.checkMVCCNewPeerInventory(kind, peer)
}

func (e *Engine) checkMVCCNewPeerInventory(kind raftpb.ConfChangeType, peer Peer) error {
	members := namespaceApplyMembers(confStateValue(e.mvccPeerConf.Load()))
	roster := make([]Peer, 0, len(members)+1)
	for _, id := range members {
		if id == peer.NodeID {
			roster = append(roster, peer)
		} else {
			roster = append(roster, e.peers[id])
		}
	}
	if kind != raftpb.ConfChangeUpdateNode && !slices.Contains(members, peer.NodeID) {
		roster = append(roster, peer)
	}
	// Each replica can persist its own alias and learn other replicas' aliases
	// from snapshots. Reserve the full address allowance for every member.
	if err := checkMVCCRouteInventoryBudget(roster, true); err != nil {
		return err
	}
	if kind != raftpb.ConfChangeUpdateNode && !slices.Contains(members, peer.NodeID) &&
		len(e.peerMVCCAuth.peers[peer.NodeID]) != ed25519.PublicKeySize {
		return errors.Wrapf(errMVCCPeerParticipation, "missing authenticated snapshot signer pin for new member %d", peer.NodeID)
	}
	return nil
}

func (e *Engine) checkMVCCSnapshotPeerConflicts(sender Peer, peers []Peer) error {
	e.mu.RLock()
	defer e.mu.RUnlock()
	candidates := make(map[string]uint64, len(peers)+1)
	candidates[sender.ID] = sender.NodeID
	for _, peer := range peers {
		candidates[peer.ID] = peer.NodeID
	}
	for id, peer := range e.peers {
		if expected, ok := candidates[peer.ID]; ok && expected != id {
			return errors.WithStack(errMVCCPeerParticipation)
		}
	}
	for id, nodeID := range candidates {
		if existing := e.peers[nodeID]; existing.ID != "" && existing.ID != id {
			return errors.WithStack(errMVCCPeerParticipation)
		}
	}
	return nil
}

type receivedSnapshotInventory struct {
	participation  *mvccPeerParticipationView
	roster         map[uint64]Peer // Committed descriptors used to project a candidate WAL tail.
	members        []Peer
	addressUpdates snapshotAddressUpdates
	index          uint64
}

func (e *Engine) resolveSnapshotInventory(snapshot *raftpb.Snapshot, candidate *snapshotRouteCandidate) (receivedSnapshotInventory, error) {
	inventory := receivedSnapshotInventory{index: snapshotIndex(snapshot), roster: e.peers}
	if candidate != nil && sameReceivedSnapshot(candidate.metadata, snapshot.GetMetadata()) {
		if err := e.checkMVCCSnapshotPeerConflicts(candidate.sender, candidate.peers); err != nil {
			return receivedSnapshotInventory{}, err
		}
		inventory.roster = e.mergeSignedSnapshotPeers(candidate, inventory.index)
		inventory.addressUpdates = candidate.addressUpdates
	}
	state := snapshot.GetMetadata().GetConfState()
	var err error
	if (e.storagePipeline != nil || hasMVCCWALJournal(e.persist)) && len(state.GetVotersOutgoing()) != 0 {
		inventory.members, err = snapshotPeerInventory(inventory.roster, state)
	} else {
		inventory.members, err = peerListForConfState(inventory.roster, confStateValue(state))
	}
	if err != nil || !e.requiresMVCCSnapshotRoutes() {
		return inventory, err
	}
	return inventory, validateMVCCRouteInventoryBudget(inventory.members)
}

func (e *Engine) mergeSignedSnapshotPeers(candidate *snapshotRouteCandidate, index uint64) map[uint64]Peer {
	routes := clonePeerMap(e.peers)
	// The peers file may already reflect a committed WAL tail ahead
	// of the snapshot. Its populated routes cover that newer prefix.
	newerLocalConfiguration := maxUint64(e.persistedPeersIndex, e.currentConfigIndex()) > index
	selfAddress := e.mvccSenderAddress()
	for _, peer := range candidate.peers {
		existing := routes[peer.NodeID]
		newAddressUpdate := !newerLocalConfiguration && e.advancesSnapshotAddressUpdate(peer.NodeID, candidate.addressUpdates)
		switch {
		case peer.NodeID == e.nodeID && selfAddress != "" && !newAddressUpdate:
			peer.Address = selfAddress
		case newerLocalConfiguration && existing.Address != "":
			peer.Address = existing.Address
		}
		routes[peer.NodeID] = peer
	}
	return routes
}

func (e *Engine) takeSnapshotRoutes() *snapshotRouteCandidate {
	candidate := e.snapshotRoutes
	e.snapshotRoutes = nil
	return candidate
}

func (e *Engine) publishSnapshotRoutes(inventory receivedSnapshotInventory) error {
	if !e.requiresMVCCSnapshotRoutes() {
		return nil
	}
	newerLocalConfiguration := maxUint64(e.persistedPeersIndex, e.currentConfigIndex()) > inventory.index
	for _, peer := range inventory.members {
		if !newerLocalConfiguration && e.publishSnapshotRouteFences(peer, inventory.addressUpdates) {
			continue
		}
		if peer != e.peers[peer.NodeID] {
			e.upsertPeer(peer)
		}
	}
	if newerLocalConfiguration {
		return nil
	}
	e.snapshotAddressUpdates = inventory.addressUpdates
	members := makeSnapshotPeerMap(inventory.members)
	for id := range e.peers {
		if _, keep := members[id]; keep {
			continue
		}
		if e.detachSnapshotSender(id) {
			continue
		}
		e.removePeer(id)
	}
	return e.reconcileSnapshotRouteIdentities(inventory.index, inventory.participation)
}

func (e *Engine) reconcileSnapshotRouteIdentities(index uint64, view *mvccPeerParticipationView) error {
	if e.transport == nil || !e.transport.hasVerifiedPeerRoutes() {
		return nil
	}
	if view == nil {
		var err error
		view, err = e.loadMVCCParticipationView(context.Background(), index, nil, e.fsm)
		if err != nil {
			return err
		}
	}
	e.transport.reconcileSnapshotRouteIdentities(index, view.members)
	return nil
}

// A promoted sender can lead from a configuration newer than its snapshot.
// Retain only its verified endpoint when the installed roster omits it.
func (e *Engine) detachSnapshotSender(id uint64) bool {
	if e.transport == nil || e.rawNode == nil {
		return false
	}
	if !e.transport.detachCommittedSender(id, e.rawNode.BasicStatus()) {
		return false
	}
	e.mu.Lock()
	delete(e.peers, id)
	e.mu.Unlock()
	delete(e.mvccPeerApplied, id)
	return true
}

func (e *Engine) snapshotWALPeers(peers []Peer) []Peer {
	if e.peerMVCCAuth != nil && !e.UsesProtectedMembership() {
		return peers
	}
	return nil
}
