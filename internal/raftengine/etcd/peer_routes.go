package etcd

import (
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	etcdraft "go.etcd.io/raft/v3"
)

// verifiedPeerRoute is transport state. The term fences replacement of the
// endpoint by another advertisement. A continuing member remains reachable
// across leadership changes until a newer verified advertisement or a committed
// address/identity change supersedes it.
type verifiedPeerRoute struct {
	peer          Peer
	term          uint64
	recordable    bool
	participation [32]byte
	observedTerm  uint64
	enrollment    uint64
	promotion     raftengine.AppliedEntryIdentity
	learnerAdd    raftengine.AppliedEntryIdentity
}

func selectPeerRoute(committed Peer, active verifiedPeerRoute) Peer {
	if active.peer.Address == "" {
		return committed
	}
	if committed.NodeID == 0 {
		return active.peer
	}
	if active.peer.ID == committed.ID {
		committed.Address = active.peer.Address
	}
	return committed
}

func (t *GRPCTransport) routeLocked(id uint64) Peer {
	return selectPeerRoute(t.peers[id], t.verifiedRoutes[id])
}

// A proposed peer can supply a fallback address. Only a route verified for
// that same identity can take precedence over it.
func (t *GRPCTransport) routeForDescriptor(peer Peer) Peer {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return selectPeerRoute(peer, t.verifiedRoutes[peer.NodeID])
}

func (t *GRPCTransport) upsertCommittedPeer(peer Peer, addressUpdateTerm uint64) {
	if t == nil || peer.NodeID == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	before := t.routeLocked(peer.NodeID)
	active := t.verifiedRoutes[peer.NodeID]
	switch {
	// A verified route for the same identity can outlive a late address
	// update. Fence advertisements through the committed entry term.
	case addressUpdateTerm != 0 && (active.peer.ID != peer.ID || active.term <= addressUpdateTerm):
		if t.verifiedRoutes == nil {
			t.verifiedRoutes = make(map[uint64]verifiedPeerRoute)
		}
		t.verifiedRoutes[peer.NodeID] = verifiedPeerRoute{peer: Peer{ID: peer.ID}, term: max(addressUpdateTerm, active.term)}
	case active.peer.ID != peer.ID:
		delete(t.verifiedRoutes, peer.NodeID)
	}
	t.peers[peer.NodeID] = peer
	t.finishRouteChangeLocked(before, t.routeLocked(peer.NodeID))
}

func (t *GRPCTransport) finishRouteChangeLocked(before, after Peer) {
	if before.Address != after.Address || before.ID != after.ID {
		t.closePeerConnLocked(before.Address)
		delete(t.streamOpenedBefore, before.Address)
	}
	t.peerGeneration++
}

func (t *GRPCTransport) rememberVerifiedRoute(route verifiedPeerRoute) bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	id := route.peer.NodeID
	committed, previous := t.peers[id], t.verifiedRoutes[id]
	if committed.ID != "" && committed.ID != route.peer.ID {
		return false
	}
	if previous.peer.ID != "" && (previous.peer.ID != route.peer.ID || route.term <= previous.term) {
		return false
	}
	if t.verifiedRoutes == nil {
		t.verifiedRoutes = make(map[uint64]verifiedPeerRoute)
	}
	before := t.routeLocked(id)
	t.verifiedRoutes[id] = route
	t.finishRouteChangeLocked(before, t.routeLocked(id))
	return true
}

func (t *GRPCTransport) verifiedRoute(id uint64) verifiedPeerRoute {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.verifiedRoutes[id]
}

// Publish the endpoint selected for the WAL boundary. A recovered pending
// promotion has no transport entry until the matching Raft entry commits.
func (t *GRPCTransport) publishDurableVerifiedRoute(route verifiedPeerRoute) {
	t.mu.Lock()
	defer t.mu.Unlock()
	id := route.peer.NodeID
	committed, active := t.peers[id], t.verifiedRoutes[id]
	if committed.ID != "" && committed.ID != route.peer.ID || active.term > route.term ||
		active.term == route.term && (active.peer.Address == "" || active.recordable && active.peer.Address != route.peer.Address) {
		return
	}
	if t.verifiedRoutes == nil {
		t.verifiedRoutes = make(map[uint64]verifiedPeerRoute)
	}
	before := t.routeLocked(id)
	route.recordable = true
	t.verifiedRoutes[id] = route
	t.finishRouteChangeLocked(before, t.routeLocked(id))
}

func (t *GRPCTransport) discardProvisionalRoute(route verifiedPeerRoute) {
	t.mu.Lock()
	defer t.mu.Unlock()
	id := route.peer.NodeID
	if t.verifiedRoutes[id] == route {
		before := t.routeLocked(id)
		delete(t.verifiedRoutes, id)
		t.finishRouteChangeLocked(before, t.routeLocked(id))
	}
}

// Withdraw routes that only existed to reply to an as-yet-unapplied sender.
// Applied members are still reachable after a transfer of leadership.
func (t *GRPCTransport) expireUncommittedRoutes(status etcdraft.BasicStatus) []uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	var expired []uint64
	for id, route := range t.verifiedRoutes {
		if route.recordable || t.peers[id].NodeID != 0 || route.observedTerm == status.GetTerm() && (status.Lead == 0 || status.Lead == id) {
			continue
		}
		before := t.routeLocked(id)
		delete(t.verifiedRoutes, id)
		t.finishRouteChangeLocked(before, Peer{})
		expired = append(expired, id)
	}
	return expired
}

func (t *GRPCTransport) peerFor(nodeID uint64) (Peer, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	peer := t.routeLocked(nodeID)
	if peer.NodeID == 0 {
		return Peer{}, errors.Wrapf(errTransportPeerUnknown, "node_id=%d", nodeID)
	}
	return peer, nil
}

func (t *GRPCTransport) hasVerifiedPeerRoutes() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.verifiedRoutes) != 0
}

func (t *GRPCTransport) reconcileSnapshotRouteIdentities(index uint64, members map[uint64]raftengine.LearnerSnapshotRequest) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for id, route := range t.verifiedRoutes {
		if route.peer.Address == "" || t.peers[id].ID != route.peer.ID || index < route.enrollment {
			continue
		}
		if request := members[id]; request.AddedIndex > route.enrollment && request.Participation != route.participation {
			before := t.routeLocked(id)
			delete(t.verifiedRoutes, id)
			t.finishRouteChangeLocked(before, t.routeLocked(id))
		}
	}
}

func (t *GRPCTransport) detachCommittedSender(id uint64, status etcdraft.BasicStatus) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	route := t.verifiedRoutes[id]
	if route.peer.Address == "" || !acceptedMVCCLeader(status, route.term, id) {
		return false
	}
	delete(t.peers, id)
	t.peerGeneration++
	return true
}
