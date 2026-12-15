package etcd

import (
	"bytes"
	"crypto/sha256"
	"io"
	"path/filepath"
	"slices"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	walSnapshotPeerEntryOverhead                  = 8 + 1 + 4 + 4
	walSnapshotPeersPrefixBytes                   = 4 + sha256.Size // version and snapshot digest, before the peer list
	walSnapshotPeersTag          protowire.Number = 1001
	walSnapshotPeersVersion                       = uint32(1)
	maxWALSnapshotPeersBytes                      = 4 << 20
)

// The inventory travels with the local WAL marker. It becomes eligible for
// recovery at the same commit boundary as the snapshot file it describes.
func addWALSnapshotPeers(marker *walpb.Snapshot, snapshot *raftpb.Snapshot, peers []Peer) error {
	if err := validateSnapshotPeerMembership(marker.GetConfState(), peers); err != nil {
		return err
	}
	var body bytes.Buffer
	if err := writeU32(&body, walSnapshotPeersVersion); err != nil {
		return err
	}
	digest := sha256.Sum256(snapshot.GetData())
	body.Write(digest[:])
	count, err := uint32Len(len(peers))
	if err != nil {
		return err
	}
	if err := writeU32(&body, count); err != nil {
		return err
	}
	for _, peer := range peers {
		if len(peer.ID) > int(maxPersistedPeerStr) || len(peer.Address) > int(maxPersistedPeerStr) ||
			body.Len()+len(peer.ID)+len(peer.Address)+walSnapshotPeerEntryOverhead > maxWALSnapshotPeersBytes {
			return errors.New("WAL snapshot peer inventory exceeds size limit")
		}
		if err := writePersistedPeerEntry(&body, peer); err != nil {
			return err
		}
	}
	unknown := protowire.AppendTag(marker.ProtoReflect().GetUnknown(), walSnapshotPeersTag, protowire.BytesType)
	marker.ProtoReflect().SetUnknown(protowire.AppendBytes(unknown, body.Bytes()))
	return nil
}

func readWALSnapshotPeers(marker *walpb.Snapshot, snapshot *raftpb.Snapshot) ([]Peer, error) {
	if marker == nil {
		return nil, nil
	}
	payload, err := walSnapshotPeerPayload(marker)
	if err != nil || payload == nil {
		return nil, err
	}
	metadata := snapshot.GetMetadata()
	if len(payload) > maxWALSnapshotPeersBytes || marker.GetIndex() != metadata.GetIndex() ||
		marker.GetTerm() != metadata.GetTerm() || !proto.Equal(marker.GetConfState(), metadata.GetConfState()) {
		return nil, errors.New("WAL snapshot peer inventory does not match snapshot metadata")
	}
	return decodeWALSnapshotPeers(payload, snapshot)
}

func walSnapshotPeerPayload(marker *walpb.Snapshot) ([]byte, error) {
	var payload []byte
	for unknown := marker.ProtoReflect().GetUnknown(); len(unknown) > 0; {
		number, kind, n := protowire.ConsumeField(unknown)
		if n < 0 {
			return nil, errors.New("invalid WAL snapshot marker extension")
		}
		if number == walSnapshotPeersTag {
			if kind != protowire.BytesType || payload != nil {
				return nil, errors.New("invalid WAL snapshot peer inventory field")
			}
			_, _, tagSize := protowire.ConsumeTag(unknown)
			payload, _ = protowire.ConsumeBytes(unknown[tagSize:n])
		}
		unknown = unknown[n:]
	}
	return payload, nil
}

func decodeWALSnapshotPeers(payload []byte, snapshot *raftpb.Snapshot) ([]Peer, error) {
	body := bytes.NewReader(payload)
	version, err := readU32(body)
	if err != nil || version != walSnapshotPeersVersion {
		return nil, errors.New("invalid WAL snapshot peer inventory version")
	}
	var digest [sha256.Size]byte
	if _, err := io.ReadFull(body, digest[:]); err != nil || digest != sha256.Sum256(snapshot.GetData()) {
		return nil, errors.New("WAL snapshot peer inventory digest does not match selected snapshot")
	}
	peers, err := readPersistedPeerList(body, peersFileVersionV2, "WAL snapshot peer")
	if err != nil {
		return nil, err
	}
	if body.Len() != 0 {
		return nil, errors.New("trailing data in WAL snapshot peer inventory")
	}
	if err := validateSnapshotPeerMembership(snapshot.GetMetadata().GetConfState(), peers); err != nil {
		return nil, err
	}
	return peers, nil
}

func recoverWALSnapshotPeers(cfg *OpenConfig, disk *diskState, peers []Peer, persisted *persistedPeers, found *bool) ([]Peer, error) {
	recovered := disk.snapshotPeers
	index := snapshotIndex(&disk.LocalSnap)
	if len(recovered) == 0 || (*found && persisted.Index > index) {
		return peers, nil
	}
	recovered, err := snapshotPeersWithLocalAddress(cfg, recovered)
	if err != nil {
		return nil, err
	}
	if *found && persisted.Index == index && !sameWALSnapshotPeerInventory(cfg, persisted.Peers, recovered) {
		return nil, errors.New("peer file differs from WAL snapshot peer inventory at the same index")
	}
	persisted.Peers = recovered
	persisted.Index = index
	*found = true
	return recovered, nil
}

func snapshotPeersWithLocalAddress(cfg *OpenConfig, recovered []Peer) ([]Peer, error) {
	local := slices.IndexFunc(recovered, func(peer Peer) bool { return peer.NodeID == cfg.NodeID })
	if local < 0 || recovered[local].ID != cfg.LocalID {
		return nil, errors.New("WAL snapshot peer inventory differs from local identity")
	}
	// The configured endpoint is authoritative for the local node. The peer
	// file can already contain an override from an earlier successful open.
	recovered = slices.Clone(recovered)
	recovered[local].Address = cfg.LocalAddress
	return recovered, nil
}

func sameWALSnapshotPeerInventory(cfg *OpenConfig, stored, recovered []Peer) bool {
	stored = slices.Clone(stored)
	for i := range stored {
		if stored[i].NodeID == cfg.NodeID {
			stored[i].Address = cfg.LocalAddress
		}
	}
	return sameProtectedPeerInventory(stored, recovered)
}

// With neither a peer file nor configured peers, only an existing committed
// inventory can supply the peer list needed by normal startup validation.
func readUnseededWALSnapshotPeers(dir string) ([]Peer, error) {
	walDir := filepath.Join(dir, walDirName)
	if !wal.Exist(walDir) {
		return nil, nil
	}
	logger := zap.NewNop()
	snapshot, marker, err := loadPersistedSnapshotWithRepair(logger, walDir, snap.New(logger, filepath.Join(dir, snapDirName)))
	if err != nil {
		return nil, err
	}
	return readWALSnapshotPeers(marker, &snapshot)
}
