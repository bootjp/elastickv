package etcd

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// SnapshotMetadata is covered by the peer signature and the authenticated
// WAL base digest. The plain WAL marker repeats this field at the same boundary.
const (
	snapshotAddressUpdatesTag  protowire.Number = 1001
	walAddressUpdatesTag       protowire.Number = 1002
	snapshotEnrollmentFenceTag protowire.Number = 1002
	walEnrollmentFenceTag      protowire.Number = 1003
	snapshotAddressUpdateBytes                  = 3 * 8
)

type snapshotAddressUpdate struct {
	index           uint64
	term            uint64
	enrollmentIndex uint64
	enrollmentTerm  uint64
}

func (u snapshotAddressUpdate) boundary(enrollment bool) (uint64, uint64) {
	if enrollment {
		return u.enrollmentIndex, u.enrollmentTerm
	}
	return u.index, u.term
}

func (u *snapshotAddressUpdate) setBoundary(enrollment bool, index, term uint64) {
	if enrollment {
		u.enrollmentIndex, u.enrollmentTerm = index, term
	} else {
		u.index, u.term = index, term
	}
}

type snapshotRouteFenceField struct {
	snapshot, wal protowire.Number
	enrollment    bool
}

var snapshotRouteFenceFields = [...]snapshotRouteFenceField{
	{snapshot: snapshotAddressUpdatesTag, wal: walAddressUpdatesTag},
	{snapshot: snapshotEnrollmentFenceTag, wal: walEnrollmentFenceTag, enrollment: true},
}

type snapshotAddressUpdates map[uint64]snapshotAddressUpdate

func (updates *snapshotAddressUpdates) apply(change raftpb.ConfChangeI, before, after *raftpb.ConfState, index, term uint64) {
	cc := change.AsV2()
	if cc.LeaveJoint() {
		members := namespaceApplyMembers(confStateValue(after))
		for _, id := range before.GetVotersOutgoing() {
			if _, present := slices.BinarySearch(members, id); !present {
				delete(*updates, id)
			}
		}
		return
	}
	members := make(map[uint64]bool)
	for _, id := range namespaceApplyMembers(confStateValue(before)) {
		members[id] = true
	}
	for _, single := range cc.GetChanges() {
		updates.applyMemberChange(single, cc.GetContext(), members, after.GetVotersOutgoing(), index, term)
	}
}

func confChangeUpdatesAddress(kind raftpb.ConfChangeType, context []byte) bool {
	switch kind {
	case raftpb.ConfChangeUpdateNode:
		return true
	case raftpb.ConfChangeAddNode, raftpb.ConfChangeAddLearnerNode:
		return len(context) != 0 && context[0] == confChangeAddressContextVersion
	case raftpb.ConfChangeRemoveNode:
		return false
	}
	return false
}

func (updates *snapshotAddressUpdates) applyMemberChange(change *raftpb.ConfChangeSingle, context []byte,
	members map[uint64]bool, outgoing []uint64, index, term uint64,
) {
	id := change.GetNodeId()
	kind := change.GetType()
	switch kind {
	case raftpb.ConfChangeRemoveNode:
		if !slices.Contains(outgoing, id) {
			delete(members, id)
			delete(*updates, id)
		}
	case raftpb.ConfChangeAddNode, raftpb.ConfChangeAddLearnerNode, raftpb.ConfChangeUpdateNode:
		if confChangeUpdatesAddress(kind, context) {
			if peer, ok := decodeConfChangePeerContext(id, context); ok && peer.Address != "" {
				updates.record(id, index, term, false)
			}
		}
		// Promotions and retries retain the current enrollment. A member
		// removed from Raft can rejoin with the same ID and signing key.
		if kind != raftpb.ConfChangeUpdateNode && !members[id] {
			updates.record(id, index, term, true)
			members[id] = true
		}
	}
}

func (updates *snapshotAddressUpdates) record(id, index, term uint64, enrollment bool) {
	update := (*updates)[id]
	previous, _ := update.boundary(enrollment)
	if id == 0 || term == 0 || index <= previous {
		return
	}
	if *updates == nil {
		*updates = make(snapshotAddressUpdates)
	}
	update.setBoundary(enrollment, index, term)
	(*updates)[id] = update
}

func (updates *snapshotAddressUpdates) replay(base *raftpb.ConfState, entries []*raftpb.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	last := entries[len(entries)-1].GetIndex()
	p := tracker.MakeProgressTracker(defaultMaxInflightMsg, 0)
	config, progress, err := confchange.Restore(confchange.Changer{Tracker: p, LastIndex: last}, base)
	if err != nil {
		return errors.WithStack(err)
	}
	p.Config, p.Progress = config, progress
	for _, entry := range entries {
		change, err := baselineConfChange(entry)
		if err != nil {
			return err
		}
		if change == nil {
			continue
		}
		before := p.ConfState()
		if err := baselineApplyConfChange(&p, change, last); err != nil {
			return err
		}
		updates.apply(change, before, p.ConfState(), entry.GetIndex(), entry.GetTerm())
	}
	return nil
}

func (updates snapshotAddressUpdates) encode(index uint64, state *raftpb.ConfState) []byte {
	if len(updates) == 0 {
		return nil
	}
	var unknown []byte
	ids := namespaceApplyMembers(confStateValue(state))
	for _, field := range snapshotRouteFenceFields {
		var body []byte
		for _, id := range ids {
			at, term := updates[id].boundary(field.enrollment)
			if at != 0 && at <= index {
				body = binary.BigEndian.AppendUint64(body, id)
				body = binary.BigEndian.AppendUint64(body, at)
				body = binary.BigEndian.AppendUint64(body, term)
			}
		}
		if len(body) > 0 {
			unknown = protowire.AppendBytes(protowire.AppendTag(unknown, field.snapshot, protowire.BytesType), body)
		}
	}
	return unknown
}

func snapshotAddressUpdatePayload(unknown []byte, tag protowire.Number) ([]byte, error) {
	var payload []byte
	for len(unknown) != 0 {
		number, kind, n := protowire.ConsumeField(unknown)
		if n < 0 {
			return nil, errors.New("invalid snapshot address update field")
		}
		if number == tag {
			if kind != protowire.BytesType || payload != nil {
				return nil, errors.New("invalid snapshot address update field")
			}
			_, _, tagSize := protowire.ConsumeTag(unknown)
			payload, _ = protowire.ConsumeBytes(unknown[tagSize:n])
			if len(payload) == 0 || len(payload)%snapshotAddressUpdateBytes != 0 || len(payload)/snapshotAddressUpdateBytes > int(maxPersistedPeers) {
				return nil, errors.New("invalid snapshot address update size")
			}
		}
		unknown = unknown[n:]
	}
	return payload, nil
}

func readSnapshotAddressUpdates(metadata *raftpb.SnapshotMetadata) (snapshotAddressUpdates, error) {
	if metadata == nil {
		return nil, nil
	}
	var updates snapshotAddressUpdates
	for _, field := range snapshotRouteFenceFields {
		body, err := snapshotAddressUpdatePayload(metadata.ProtoReflect().GetUnknown(), field.snapshot)
		if err != nil {
			return nil, err
		}
		if len(body) == 0 {
			continue
		}
		if updates == nil {
			updates = make(snapshotAddressUpdates, len(body)/snapshotAddressUpdateBytes)
		}
		if err := updates.decode(metadata, body, field.enrollment); err != nil {
			return nil, err
		}
	}
	return updates, nil
}

func (updates snapshotAddressUpdates) decode(metadata *raftpb.SnapshotMetadata, body []byte, enrollment bool) error {
	ids := namespaceApplyMembers(confStateValue(metadata.GetConfState()))
	var previous uint64
	for len(body) != 0 {
		id := binary.BigEndian.Uint64(body)
		index := binary.BigEndian.Uint64(body[8:])
		term := binary.BigEndian.Uint64(body[16:])
		if _, member := slices.BinarySearch(ids, id); !member || id <= previous || index == 0 || index > metadata.GetIndex() || term == 0 || term > metadata.GetTerm() {
			return errors.New("invalid snapshot route fence boundary")
		}
		update := updates[id]
		update.setBoundary(enrollment, index, term)
		updates[id], previous = update, id
		body = body[snapshotAddressUpdateBytes:]
	}
	return nil
}

func verifySnapshotAddressUpdateAuthority(snapshot *raftpb.Snapshot, signedRoster bool) (snapshotAddressUpdates, error) {
	updates, err := readSnapshotAddressUpdates(snapshot.GetMetadata())
	if err != nil || len(updates) != 0 && !signedRoster {
		return nil, errors.Join(errMVCCPeerParticipation, err)
	}
	return updates, nil
}

func validateWALSnapshotAddressUpdates(marker *walpb.Snapshot, metadata *raftpb.SnapshotMetadata) error {
	for _, field := range snapshotRouteFenceFields {
		snapshot, err := snapshotAddressUpdatePayload(metadata.ProtoReflect().GetUnknown(), field.snapshot)
		if err != nil {
			return err
		}
		wal, err := snapshotAddressUpdatePayload(marker.ProtoReflect().GetUnknown(), field.wal)
		if err != nil {
			return err
		}
		if !bytes.Equal(snapshot, wal) {
			return errors.New("WAL snapshot route fence differs from selected snapshot")
		}
	}
	return nil
}

func (e *Engine) recoverSnapshotAddressUpdates(snapshot *raftpb.Snapshot, applied uint64) error {
	if !e.requiresMVCCSnapshotRoutes() {
		return nil
	}
	updates, err := readSnapshotAddressUpdates(snapshot.GetMetadata())
	if err != nil {
		return err
	}
	if base := snapshotIndex(snapshot); applied > base {
		entries, err := e.storage.Entries(base+1, applied+1, math.MaxUint64)
		if err != nil {
			return errors.WithStack(err)
		}
		if err := updates.replay(snapshot.GetMetadata().GetConfState(), entries); err != nil {
			return err
		}
	}
	e.snapshotAddressUpdates = updates
	return nil
}

func (e *Engine) advancesSnapshotAddressUpdate(id uint64, updates snapshotAddressUpdates) bool {
	return updates[id].index > e.snapshotAddressUpdates[id].index
}

func (e *Engine) advancesSnapshotEnrollmentFence(id uint64, updates snapshotAddressUpdates) bool {
	return updates[id].enrollmentIndex > e.snapshotAddressUpdates[id].enrollmentIndex
}

func (e *Engine) publishSnapshotAddressUpdates(updates snapshotAddressUpdates) {
	for id := range updates {
		if peer, ok := e.peers[id]; ok {
			e.publishSnapshotRouteFences(peer, updates)
		}
	}
	e.snapshotAddressUpdates = updates
}

func (e *Engine) publishSnapshotRouteFences(peer Peer, updates snapshotAddressUpdates) bool {
	id := peer.NodeID
	update := updates[id]
	if e.advancesSnapshotAddressUpdate(id, updates) {
		e.publishCommittedAddressUpdate(peer, update.term)
		if update.enrollmentTerm > update.term {
			e.publishCommittedPeer(peer, update.enrollmentTerm)
		}
		return true
	}
	if e.advancesSnapshotEnrollmentFence(id, updates) {
		e.publishCommittedPeer(peer, update.enrollmentTerm)
		return true
	}
	return false
}

// Retain already-applied boundaries for continuing identities when a sender
// supplies an older roster format. Only the signed candidate or the local
// applied prefix can contribute a boundary.
func (e *Engine) retainSnapshotAddressUpdates(msg *raftpb.Message, candidate *snapshotRouteCandidate) {
	if candidate == nil || len(e.snapshotAddressUpdates) == 0 {
		return
	}
	retained := false
	for _, peer := range candidate.peers {
		if e.peers[peer.NodeID].ID != peer.ID {
			continue
		}
		remote, local := candidate.addressUpdates[peer.NodeID], e.snapshotAddressUpdates[peer.NodeID]
		merged := retainSnapshotRouteFences(remote, local, candidate.metadata)
		if merged == remote {
			continue
		}
		if candidate.addressUpdates == nil {
			candidate.addressUpdates = make(snapshotAddressUpdates)
		}
		candidate.addressUpdates[peer.NodeID] = merged
		retained = true
	}
	if !retained {
		return
	}
	rewriteSnapshotAddressUpdates(candidate.metadata, candidate.addressUpdates)
	snapshot := snapshotMetadataOnly(msg.Snapshot)
	snapshot.Metadata, snapshot.Data = proto.CloneOf(candidate.metadata), msg.Snapshot.Data
	msg.Snapshot = snapshot
}

func retainSnapshotRouteFences(remote, local snapshotAddressUpdate, metadata *raftpb.SnapshotMetadata) snapshotAddressUpdate {
	for _, field := range snapshotRouteFenceFields {
		index, term := local.boundary(field.enrollment)
		previous, _ := remote.boundary(field.enrollment)
		if index > previous && index <= metadata.GetIndex() && term <= metadata.GetTerm() {
			remote.setBoundary(field.enrollment, index, term)
		}
	}
	return remote
}

// The signed descriptor was validated before staging. Keep unrelated
// extensions when adding boundaries from the local applied prefix.
func rewriteSnapshotAddressUpdates(metadata *raftpb.SnapshotMetadata, updates snapshotAddressUpdates) {
	var unknown []byte
	for fields := metadata.ProtoReflect().GetUnknown(); len(fields) != 0; {
		number, _, n := protowire.ConsumeField(fields)
		if number != snapshotAddressUpdatesTag && number != snapshotEnrollmentFenceTag {
			unknown = append(unknown, fields[:n]...)
		}
		fields = fields[n:]
	}
	unknown = append(unknown, updates.encode(metadata.GetIndex(), metadata.GetConfState())...)
	metadata.ProtoReflect().SetUnknown(unknown)
}
