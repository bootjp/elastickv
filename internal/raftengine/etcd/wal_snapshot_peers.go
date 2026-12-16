package etcd

import (
	"bytes"
	"crypto/sha256"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	etcdraft "go.etcd.io/raft/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// The active WAL must always be independently recoverable. Its directory
// entry selects either the predecessor or the complete snapshot, including
// its suffix and the signed route inventory in HardState.
func (s *nativeRaftStorage) publishPlainWALSnapshot(rd etcdraft.Ready, peers []Peer, routes []walVerifiedRoute) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Storage == nil {
		return os.ErrClosed
	}
	dir := filepath.Dir(s.snapDir)
	active := filepath.Join(dir, walDirName)
	if err := s.syncPlainSnapshotPredecessor(dir, active); err != nil {
		return err
	}
	before, err := inspectNamespaceWAL(active)
	if err != nil {
		return err
	}
	_, previous, torn, err := validatedOrdinaryWAL(active, nil)
	if err != nil {
		return err
	}
	if torn {
		return errTornWALTail
	}
	if err := validatePlainSnapshotReady(rd, previous.state); err != nil {
		return err
	}
	marker := routedSnapshotMarker(rd.Snapshot)
	if err := addWALSnapshotPeers(marker, rd.Snapshot, peers); err != nil {
		return err
	}
	cache := s.verifiedRouteState
	if err := preparePlainSnapshotRoutes(cache, previous.state, &rd, routes); err != nil {
		return err
	}
	staged, err := s.preparePlainSnapshotWAL(dir, previous.metadata, marker, rd)
	if err != nil {
		return err
	}
	return s.publishStagedPlainSnapshot(staged, active, before, rd, marker, cache, routes)
}

func (s *nativeRaftStorage) syncPlainSnapshotPredecessor(dir, active string) error {
	if err := verifySelectedPath(dir, s.groupDirectory); err != nil {
		return err
	}
	if err := s.descriptors.verify(); err != nil {
		return err
	}
	if err := verifySelectedPath(active, s.walDirectory); err != nil {
		return err
	}
	if err := requireReceivedPathsAbsent(filepath.Join(dir, receivedPendingName)); err != nil {
		return err
	}
	return errors.Wrap(s.w.Sync(), "sync snapshot predecessor WAL")
}

func preparePlainSnapshotRoutes(cache *walVerifiedRouteState, previous *raftpb.HardState, rd *etcdraft.Ready, routes []walVerifiedRoute) error {
	if cache == nil {
		if routes != nil {
			return errors.New("plain snapshot has no verified route owner")
		}
		return nil
	}
	priorRoutes, err := cache.decode(previous)
	if err != nil {
		return err
	}
	if !slices.Equal(priorRoutes, cache.routes) {
		return errors.New("snapshot predecessor differs from the owned WAL routes")
	}
	rd.HardState, err = cache.encode(rd.HardState, routes)
	return err
}

type stagedPlainSnapshot struct {
	path       string
	parentInfo os.FileInfo
	inventory  namespaceWALInventory
	replay     *validatedWALReplay
}

func (s *nativeRaftStorage) preparePlainSnapshotWAL(dir string, metadata []byte, marker *walpb.Snapshot, rd etcdraft.Ready) (*stagedPlainSnapshot, error) {
	// Create an exclusive parent. etcd's WAL constructor owns the adjacent
	// wal.tmp name as well as wal inside this directory.
	parent, err := os.MkdirTemp(dir, ".plain-snapshot-")
	if err != nil {
		return nil, errors.Wrap(err, "create snapshot staging directory")
	}
	stageParent, err := pinnedWALDirectory(parent)
	if err != nil {
		return nil, err
	}
	stage := filepath.Join(parent, walDirName)
	if err := s.stagePlainSnapshot(stage, metadata, marker, rd); err != nil {
		return nil, err
	}
	after, err := inspectNamespaceWAL(stage)
	if err != nil {
		return nil, err
	}
	next, replay, torn, err := validatedOrdinaryWAL(stage, nil)
	if err != nil {
		return nil, err
	}
	if torn || !proto.Equal(next, marker) {
		return nil, errors.New("staged snapshot WAL marker differs from Ready")
	}
	if err := replay.compare(metadata, rd.HardState, rd.Entries); err != nil {
		return nil, err
	}
	return &stagedPlainSnapshot{path: stage, parentInfo: stageParent, inventory: after, replay: replay}, nil
}

func (s *nativeRaftStorage) publishStagedPlainSnapshot(staged *stagedPlainSnapshot, active string, before namespaceWALInventory,
	rd etcdraft.Ready, marker *walpb.Snapshot, cache *walVerifiedRouteState, routes []walVerifiedRoute,
) error {
	dir := filepath.Dir(active)
	if err := s.persistRaftSnapshotFile(rd.Snapshot); err != nil {
		return err
	}
	name := raftSnapshotFileName(rd.Snapshot)
	descriptor, info, err := openNormalizationDescriptor(s.descriptors.Root, name)
	if err != nil {
		return err
	}
	defer descriptor.Close()
	payload, err := pinReceivedPayload(filepath.Join(dir, fsmSnapDirName), rd.Snapshot)
	if err != nil {
		return err
	}
	defer payload.close()
	if err := syncPlainSnapshotPayload(payload); err != nil {
		return err
	}
	verifySnapshot := func() error {
		return s.verifyPlainSnapshotPaths(dir, staged, name, info, payload)
	}
	if err := s.exchangePlainSnapshot(active, staged.path, before, staged.inventory, marker, staged.replay, verifySnapshot); err != nil {
		return err
	}
	if cache != nil {
		cache.state = rd.HardState
		if routes != nil {
			cache.routes = routes
		}
	}
	return nil
}

func syncPlainSnapshotPayload(payload *receivedPayload) error {
	if payload.file == nil {
		return nil
	}
	if err := payload.file.Sync(); err != nil {
		return errors.Wrap(err, "sync snapshot payload")
	}
	return syncDir(filepath.Dir(payload.path))
}

func (s *nativeRaftStorage) verifyPlainSnapshotPaths(dir string, staged *stagedPlainSnapshot, name string, info os.FileInfo, payload *receivedPayload) error {
	if err := verifySelectedPath(dir, s.groupDirectory); err != nil {
		return err
	}
	if err := verifySelectedPath(filepath.Dir(staged.path), staged.parentInfo); err != nil {
		return err
	}
	if err := s.descriptors.verify(); err != nil {
		return err
	}
	if err := verifyNormalizationDestination(s.descriptors.Root, name, info); err != nil {
		return err
	}
	return payload.verifyPath()
}

func validatePlainSnapshotReady(rd etcdraft.Ready, previous *raftpb.HardState) error {
	index := snapshotIndex(rd.Snapshot)
	if index <= previous.GetCommit() || rd.GetTerm() < previous.GetTerm() ||
		plainSnapshotChangesVote(rd, previous) {
		return errors.New("plain snapshot cannot replace the current WAL boundary")
	}
	term := rd.Snapshot.GetMetadata().GetTerm()
	if term == 0 || term > rd.GetTerm() {
		return errors.New("invalid plain snapshot term")
	}
	for _, entry := range rd.Entries {
		if entry.GetTerm() < term || entry.GetTerm() > rd.GetTerm() {
			return errors.New("invalid plain snapshot suffix term")
		}
		term = entry.GetTerm()
	}
	return validateWALReplayBoundary(index, rd.GetCommit(), rd.Entries)
}

func plainSnapshotChangesVote(rd etcdraft.Ready, previous *raftpb.HardState) bool {
	return rd.GetTerm() == previous.GetTerm() && previous.GetVote() != 0 && rd.GetVote() != previous.GetVote()
}

func (s *nativeRaftStorage) stagePlainSnapshot(stage string, metadata []byte, marker *walpb.Snapshot, rd etcdraft.Ready) (result error) {
	w, err := wal.Create(s.logger, stage, metadata)
	if err != nil {
		return errors.Wrap(err, "create staged WAL")
	}
	defer func() { result = errors.Join(result, closeCheckpointWAL(w)) }()
	if err := w.SaveSnapshot(marker); err != nil {
		return errors.Wrap(err, "save staged WAL snapshot marker")
	}
	if s.snapshotPublicationHook != nil {
		s.snapshotPublicationHook("marker")
	}
	if err := w.Save(rd.HardState, rd.Entries); err != nil {
		return errors.Wrap(err, "save staged WAL state and entries")
	}
	return errors.Wrap(w.Sync(), "sync staged WAL")
}

func (s *nativeRaftStorage) exchangePlainSnapshot(active, stage string, before, after namespaceWALInventory,
	marker *walpb.Snapshot, replay *validatedWALReplay, verifySnapshot func() error,
) error {
	if err := s.verifyPlainSnapshotExchange(active, stage, before, after, verifySnapshot); err != nil {
		return err
	}
	// Retire the old allocator before moving its directory. The engine
	// retains the group directory lock across the writer handoff.
	err := closeCheckpointWAL(s.w)
	s.Storage = nil
	if err != nil {
		return err
	}
	if err := s.swapPlainSnapshotDirectories(active, stage, before, after); err != nil {
		return err
	}
	if err := checkReceivedInventory(active, after); err != nil {
		return err
	}
	w, _, _, err := openValidatedWAL(s.logger, active, *marker, replay)
	if err != nil {
		return err
	}
	s.bindWAL(w)
	s.walDirectory = after.directory
	if err := verifySnapshot(); err != nil {
		return err
	}
	return retirePlainSnapshotPredecessor(stage, before)
}

func (s *nativeRaftStorage) verifyPlainSnapshotExchange(active, stage string, before, after namespaceWALInventory, verifySnapshot func() error) error {
	parent := filepath.Dir(stage)
	group := filepath.Dir(active)
	for _, path := range []string{stage, parent, group} {
		if err := syncDir(path); err != nil {
			return err
		}
	}
	if s.snapshotPublicationHook != nil {
		s.snapshotPublicationHook("staged")
	}
	if err := verifySnapshot(); err != nil {
		return err
	}
	if err := verifySelectedPath(active, s.walDirectory); err != nil {
		return err
	}
	if err := requireReceivedPathsAbsent(filepath.Join(group, receivedPendingName)); err != nil {
		return err
	}
	if err := checkReceivedInventory(active, before); err != nil {
		return err
	}
	return checkReceivedInventory(stage, after)
}

func (s *nativeRaftStorage) swapPlainSnapshotDirectories(active, stage string, before, after namespaceWALInventory) error {
	if err := checkReceivedInventory(active, before); err != nil {
		return err
	}
	if err := checkReceivedInventory(stage, after); err != nil {
		return err
	}
	if err := baselineAtomicExchange(active, stage); err != nil {
		return err
	}
	if s.snapshotPublicationHook != nil {
		s.snapshotPublicationHook("renamed")
	}
	if err := syncDir(filepath.Dir(stage)); err != nil {
		return err
	}
	if err := syncDir(filepath.Dir(active)); err != nil {
		return err
	}
	if s.snapshotPublicationHook != nil {
		s.snapshotPublicationHook("exchanged")
	}
	return nil
}

func retirePlainSnapshotPredecessor(stage string, before namespaceWALInventory) error {
	if err := checkReceivedInventory(stage, before); err != nil {
		return err
	}
	root, err := openOwnedRaftDirectory(stage)
	if err != nil {
		return err
	}
	defer root.Close()
	owned, err := root.Stat(".")
	if err != nil || !os.SameFile(owned, before.directory) {
		return errors.Join(err, errors.New("retired WAL directory changed"))
	}
	if err := removeRetiredWALFiles(root, before.files); err != nil {
		return err
	}
	if err := verifySelectedPath(stage, before.directory); err != nil {
		return err
	}
	if err := removeSyncedDirectory(stage); err != nil {
		return err
	}
	parent := filepath.Dir(stage)
	if err := removeSyncedDirectory(parent); err != nil {
		return err
	}
	return syncDir(filepath.Dir(parent))
}

func removeRetiredWALFiles(root *os.Root, files []namespaceWALFile) error {
	for _, file := range files {
		actual, err := root.Lstat(file.name)
		if os.IsNotExist(err) && isWALAllocatorFile(file.name) {
			continue
		}
		if err != nil || !os.SameFile(actual, file.info) {
			return errors.Join(err, errors.New("retired WAL file changed"))
		}
		if err := root.Remove(file.name); err != nil {
			return errors.Wrapf(err, "remove retired WAL file %q", file.name)
		}
	}
	return nil
}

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
