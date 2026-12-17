package etcd

import (
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"github.com/coreos/go-semver/semver"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	etcdraft "go.etcd.io/raft/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	walDirName          = "wal"
	snapDirName         = "snap"
	snapshotStagePrefix = ".raft-snap-stage-"
)

// nativeRaftStorage makes the name of the snapshot file durable before its
// WAL marker. etcd's storage implementation syncs file contents but does not
// sync the directory between saving the file and writing the WAL marker.
type nativeRaftStorage struct {
	etcdstorage.Storage
	mu                      sync.Mutex
	w                       *wal.WAL
	logger                  *zap.Logger
	snapDir                 string
	descriptors             checkpointDirectory
	saveMarker              func(*walpb.Snapshot) error
	mvccJournal             *mvccWALJournal
	verifiedRouteState      *walVerifiedRouteState
	groupDirectory          os.FileInfo
	walDirectory            os.FileInfo
	snapshotPublicationHook func(string)
}

func newNativeRaftStorage(logger *zap.Logger, w *wal.WAL, snapDir string) (*nativeRaftStorage, error) {
	root, err := openOwnedRaftDirectory(snapDir)
	if err != nil {
		return nil, errors.Join(err, closeCheckpointWAL(w))
	}
	group, err := pinnedWALDirectory(filepath.Dir(snapDir))
	if err != nil {
		return nil, errors.Join(err, root.Close(), closeCheckpointWAL(w))
	}
	dir, err := pinnedWALDirectory(filepath.Join(filepath.Dir(snapDir), walDirName))
	if err != nil {
		return nil, errors.Join(err, root.Close(), closeCheckpointWAL(w))
	}
	s := &nativeRaftStorage{logger: logger, snapDir: snapDir, descriptors: checkpointDirectory{root},
		groupDirectory: group, walDirectory: dir}
	s.bindWAL(w)
	return s, nil
}

func (s *nativeRaftStorage) bindWAL(w *wal.WAL) {
	s.w = w
	s.saveMarker = w.SaveSnapshot
	s.Storage = etcdstorage.NewStorage(s.logger, w, snap.New(s.logger, s.snapDir))
}

func (s *nativeRaftStorage) SaveSnap(snapshot *raftpb.Snapshot) error {
	return s.saveSnapshotWithPeers(snapshot, nil)
}

func (s *nativeRaftStorage) saveSnapshotWithPeers(snapshot *raftpb.Snapshot, peers []Peer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Storage == nil {
		return os.ErrClosed
	}
	if etcdraft.IsEmptySnap(snapshot) {
		return nil
	}
	if s.mvccJournal != nil {
		if len(peers) != 0 {
			return errors.WithStack(errMVCCSnapshotGenerationRequired)
		}
		return s.saveMVCCJournalSnapshot(snapshot)
	}
	marker := routedSnapshotMarker(snapshot)
	if len(peers) != 0 {
		if err := addWALSnapshotPeers(marker, snapshot, peers); err != nil {
			return err
		}
	}
	if err := s.persistRaftSnapshotFile(snapshot); err != nil {
		return err
	}
	return s.saveOwnedMarker(marker)
}

func (s *nativeRaftStorage) persistRaftSnapshotFile(snapshot *raftpb.Snapshot) error {
	return s.descriptors.save(snapshot)
}

func (s *nativeRaftStorage) writeRaftSnapshotMarker(snapshot *raftpb.Snapshot) error {
	return s.saveOwnedMarker(routedSnapshotMarker(snapshot))
}

func (s *nativeRaftStorage) saveOwnedMarker(marker *walpb.Snapshot) error {
	if err := s.descriptors.verify(); err != nil {
		return err
	}
	if err := s.saveMarker(marker); err != nil {
		return errors.WithStack(err)
	}
	return s.descriptors.verify()
}

func raftSnapshotFileName(snapshot *raftpb.Snapshot) string {
	meta := snapshot.GetMetadata()
	return fmt.Sprintf("%016x-%016x.snap", meta.GetTerm(), meta.GetIndex())
}

func routedSnapshotMarker(snapshot *raftpb.Snapshot) *walpb.Snapshot {
	meta := snapshot.GetMetadata()
	marker := raftSnapshotMarker(snapshot)
	unknown := marker.ProtoReflect().GetUnknown()
	for _, field := range snapshotRouteFenceFields {
		if payload, _ := snapshotAddressUpdatePayload(meta.ProtoReflect().GetUnknown(), field.snapshot); len(payload) != 0 {
			unknown = protowire.AppendBytes(protowire.AppendTag(unknown, field.wal, protowire.BytesType), payload)
		}
	}
	marker.ProtoReflect().SetUnknown(unknown)
	return marker
}

func (s *nativeRaftStorage) Save(state *raftpb.HardState, entries []*raftpb.Entry) error {
	return s.saveWithVerifiedRoutes(state, entries, nil)
}

func (s *nativeRaftStorage) saveWithVerifiedRoutes(state *raftpb.HardState, entries []*raftpb.Entry, routes []walVerifiedRoute) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Storage == nil {
		return os.ErrClosed
	}
	cache := s.verifiedRouteState
	if cache == nil || etcdraft.IsEmptyHardState(state) && routes == nil {
		return s.saveLocked(state, entries)
	}
	state, err := cache.encode(state, routes)
	if err != nil {
		return err
	}
	if err := s.saveLocked(state, entries); err != nil {
		return err
	}
	cache.state = state
	if routes != nil {
		cache.routes = routes
	}
	return nil
}

func (s *nativeRaftStorage) saveLocked(state *raftpb.HardState, entries []*raftpb.Entry) error {
	if s.mvccJournal != nil {
		return s.mvccJournal.save(state, entries, s.Storage.Save, s.Storage.Sync)
	}
	if err := s.Storage.Save(state, entries); err != nil {
		return errors.WithStack(err)
	}
	// etcd need not sync a commit-only HardState advance. The FSM can make
	// that advance durable immediately after Save returns, so sync it here.
	if len(entries) == 0 && !etcdraft.IsEmptyHardState(state) {
		return errors.WithStack(s.Storage.Sync())
	}
	return nil
}

func (s *nativeRaftStorage) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Storage == nil {
		return os.ErrClosed
	}
	return errors.WithStack(s.Storage.Sync())
}

// A version query reopens the WAL. Keep the snapshot marker writer and
// the combined etcd storage on that same handle.
func (s *nativeRaftStorage) MinimalEtcdVersion() *semver.Version {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Storage == nil {
		panic(os.ErrClosed)
	}
	cut, err := s.w.LatestSnapshotEntry()
	if err != nil {
		panic(err)
	}
	w, err := s.w.Reopen(s.logger, cut)
	if err != nil {
		panic(err)
	}
	s.bindWAL(w)
	version, err := wal.ReadWALVersion(w)
	if err != nil {
		panic(err)
	}
	return version.MinimalEtcdVersion()
}

func (s *nativeRaftStorage) Release(snapshot *raftpb.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Storage == nil {
		return os.ErrClosed
	}
	return s.descriptors.release(snapshotIndex(snapshot), s.logger, s.w)
}

func (s *nativeRaftStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.descriptors.Close()
	if s.Storage != nil {
		err = errors.Join(err, s.Storage.Close())
	}
	return err
}

type diskState struct {
	VerifiedIdentity *WALIdentity
	Storage          raftMemoryStorage
	Persist          etcdstorage.Storage
	LocalSnap        raftpb.Snapshot
	snapshotPeers    []Peer
	// EffectiveApplied is the FSM's durable applied index when the
	// cold-start skip gate fires (i.e., max(snap.Metadata.Index,
	// have)). Engine.Open uses this to seed e.applied and the atomic
	// mirror so the apply loop does not re-deliver WAL entries
	// already represented in the FSM. Zero when no override applies
	// (legacy path / execute-restore path); the engine then falls
	// back to maxAppliedIndex(LocalSnap). Codex P1 #934.
	EffectiveApplied         uint64
	ExternalRestoreValidated bool
}

func openDiskState(cfg OpenConfig, peers []Peer) (*diskState, error) {
	if err := validateNativeIdentityConfig(cfg); err != nil {
		return nil, err
	}
	if err := validateBaselineStartupSource(cfg); err != nil {
		return nil, err
	}
	walDir := filepath.Join(cfg.DataDir, walDirName)
	marker, err := readExternalRestoreOrigin(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	if marker != nil && !wal.Exist(walDir) {
		return nil, errors.Wrap(ErrExternalSnapshotRestoreOrigin, "external restore requires its prepared WAL")
	}

	if p := cfg.ReceivedSnapshotOpen; p != nil {
		if p.selected != nil {
			if err := validateSnapshotFields(&p.selected.snapshot); err != nil {
				return nil, err
			}
			return p.openDisk(cfg)
		}
		if err := p.verifyPaths(); err != nil {
			return nil, err
		}
	}
	return openUnselectedDiskState(cfg, peers, walDir)
}

func openUnselectedDiskState(cfg OpenConfig, peers []Peer, walDir string) (*diskState, error) {
	logger := zap.NewNop()
	snapDir := filepath.Join(cfg.DataDir, snapDirName)
	fsmSnapDir := filepath.Join(cfg.DataDir, fsmSnapDirName)
	if wal.Exist(walDir) {
		return openExistingDiskState(cfg, walDir, snapDir, fsmSnapDir)
	}
	if err := refuseUnboundSnapshotBackup(cfg.DataDir); err != nil {
		return nil, err
	}
	if err := prepareDataDirs(cfg.DataDir, snapDir, fsmSnapDir); err != nil {
		return nil, err
	}

	legacy, legacyErr := loadLegacyOrSplitState(cfg.DataDir)
	if legacyErr == nil {
		return migrateUnprotectedState(logger, walDir, snapDir, fsmSnapDir, cfg, legacy)
	}
	if !os.IsNotExist(errors.UnwrapAll(legacyErr)) {
		return nil, legacyErr
	}

	return bootstrapNewCluster(logger, walDir, snapDir, fsmSnapDir, cfg, peers)
}

// Public Open selects under the stable root lock. Standalone disk opens
// also need that lock before restoring a normalization name or sweeping files.
func openExistingDiskState(cfg OpenConfig, walDir, snapDir, fsmSnapDir string) (*diskState, error) {
	if cfg.directoryOwnership != nil {
		if err := cfg.directoryOwnership.verify(cfg.DataDir); err != nil {
			return nil, err
		}
	} else {
		root, err := baselineLockDirectory(cfg.DataDir)
		if err != nil {
			return nil, err
		}
		defer root.Close()
	}
	if absent, err := pathAbsent(filepath.Join(cfg.DataDir, receivedPendingName)); err != nil || !absent {
		return nil, errors.Join(err, errors.New("pending received snapshot requires owned startup selection"))
	}
	if err := prepareExistingCheckpointDirectory(walDir, snapDir, cfg.NativeIdentity); err != nil {
		return nil, err
	}
	disk, err := loadWalStateWithNamespace(zap.NewNop(), walDir, snapDir, fsmSnapDir, cfg.StateMachine, cfg)
	if err != nil {
		return nil, err
	}
	if err := prepareDataDirs(cfg.DataDir, snapDir, fsmSnapDir); err != nil {
		return nil, errors.Join(err, disk.Persist.Close())
	}
	return disk, nil
}

func prepareExistingCheckpointDirectory(walDir, snapDir string, identity *WALIdentity) error {
	_, err := os.Lstat(snapDir)
	if err == nil {
		return recoverPipelineSnapshotBackups(snapDir, identity, nil, nil)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return errors.WithStack(err)
	}
	// A provisioned learner can publish its genesis WAL before snap exists.
	// Only a WAL without a selected descriptor can recover from that state.
	record, _, selectionErr := ordinaryWALSelection(walDir, identity)
	if selectionErr != nil {
		return selectionErr
	}
	if record.GetIndex() != 0 {
		return errors.Wrap(err, "missing selected checkpoint directory")
	}
	if err := os.Mkdir(snapDir, defaultDirPerm); err != nil {
		return errors.WithStack(err)
	}
	return syncDir(filepath.Dir(snapDir))
}

func migrateUnprotectedState(logger *zap.Logger, walDir, snapDir, fsmSnapDir string, cfg OpenConfig, state persistedState) (*diskState, error) {
	if cfg.NativeIdentity != nil {
		return nil, errors.Wrap(ErrWALIdentity, "legacy migration requires explicit identity recovery")
	}
	return migrateLegacyState(logger, walDir, snapDir, fsmSnapDir, cfg.StateMachine, state)
}

func prepareDataDirs(dataDir, snapDir, fsmSnapDir string) error {
	if err := os.MkdirAll(dataDir, defaultDirPerm); err != nil {
		return errors.WithStack(err)
	}
	if err := os.MkdirAll(snapDir, defaultDirPerm); err != nil {
		return errors.WithStack(err)
	}
	if err := syncDir(dataDir); err != nil {
		return err
	}
	if err := cleanupSnapshotFileStages(snapDir); err != nil {
		return err
	}
	if err := cleanupStaleSnapshotSpools(dataDir); err != nil {
		return errors.Wrap(err, "cleanup stale snapshot spools")
	}
	// receiveSnapshotStream places its in-flight spool file inside
	// fsmSnapDir (not dataDir) to keep the FinalizeAsFSMFile rename
	// intra-filesystem, so a crash mid-receive can leak an
	// elastickv-etcd-snapshot-* into fsmSnapDir. Sweep that dir on
	// startup the same way we sweep dataDir.
	if err := cleanupStaleSnapshotSpools(fsmSnapDir); err != nil {
		return errors.Wrap(err, "cleanup stale snapshot spools (fsm-snap dir)")
	}
	// Startup CRC verification is disabled by default: for GiB-scale snapshots
	// reading the entire file to compute a checksum can add seconds to recovery
	// time. Orphan removal (index-based) still runs unconditionally. CRC
	// integrity is enforced at restore time by openAndRestoreFSMSnapshot.
	if err := cleanupStaleFSMSnaps(snapDir, fsmSnapDir, true); err != nil {
		return errors.Wrap(err, "cleanup stale fsm snapshots")
	}
	return nil
}

func cleanupSnapshotFileStages(snapDir string) error {
	root, err := openOwnedRaftDirectory(snapDir)
	if err != nil {
		return err
	}
	defer root.Close()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return errors.WithStack(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), snapshotStagePrefix) {
			if err := root.RemoveAll(entry.Name()); err != nil {
				return errors.WithStack(err)
			}
		}
	}
	return nil
}

func bootstrapNewCluster(logger *zap.Logger, walDir, snapDir, fsmSnapDir string, cfg OpenConfig, peers []Peer) (*diskState, error) {
	if cfg.NativeIdentity != nil && cfg.NativeIdentity.PreparationDigest != (raftbootstrap.Digest{}) {
		return nil, errors.Wrap(ErrWALIdentity, "preparation-bound identity cannot create replacement WAL")
	}
	if len(peers) == 1 {
		return bootstrapWalState(logger, walDir, snapDir, fsmSnapDir, cfg.StateMachine, peers, cfg.NativeIdentity)
	}
	if !cfg.Bootstrap {
		if cfg.NativeIdentity != nil {
			return nil, errors.Wrap(ErrWALIdentity, "protected join requires explicit native baseline")
		}
		return joinWalState(logger, walDir, snapDir, fsmSnapDir)
	}
	return bootstrapWalState(logger, walDir, snapDir, fsmSnapDir, cfg.StateMachine, peers, cfg.NativeIdentity)
}

func joinWalState(logger *zap.Logger, walDir, snapDir, fsmSnapDir string) (*diskState, error) {
	return persistBootState(logger, walDir, snapDir, fsmSnapDir, nil, persistedState{})
}

func bootstrapWalState(logger *zap.Logger, walDir, snapDir, fsmSnapDir string, fsm StateMachine, peers []Peer, identity ...*WALIdentity) (*diskState, error) {
	// Bootstrap snapshot always has index 1.
	const bootstrapIndex = uint64(1)
	if validator, ok := fsm.(interface{ ValidateSnapshotMarker(uint64) error }); ok {
		if err := validator.ValidateSnapshotMarker(bootstrapIndex); err != nil {
			return nil, errors.Wrap(err, "validate bootstrap snapshot marker")
		}
	}
	if err := recordNamespaceConfiguration(fsm, bootstrapIndex, confStateForPeers(peers)); err != nil {
		return nil, errors.WithStack(err)
	}
	snapshot, err := captureSnapshotAt(fsm, bootstrapIndex, fsm.Snapshot)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	crc32c, writeErr := writeFSMSnapshotFile(snapshot, fsmSnapDir, bootstrapIndex)
	closeErr := snapshot.Close()
	if writeErr != nil {
		return nil, writeErr
	}
	if closeErr != nil {
		return nil, errors.WithStack(closeErr)
	}
	token := encodeSnapshotToken(bootstrapIndex, crc32c)
	boot := bootstrapStateForPeers(peers, token)
	return persistBootState(logger, walDir, snapDir, fsmSnapDir, fsm, boot, identity...)
}

// walRestoreState carries the selected descriptor into recovery. The ordinary
// startup owner pins its payload before opening the WAL from that exact cut.
type walRestoreState struct {
	walMetadata      []byte
	replay           *validatedWALReplay
	checkpoint       *walpb.Snapshot
	tornTail         bool
	payload          *receivedPayload
	verifiedIdentity *WALIdentity
	snapshot         raftpb.Snapshot
	snapshotPeers    []Peer
	w                *wal.WAL
	hardState        raftpb.HardState
	entries          []raftpb.Entry
}

func readWALRestoreState(logger *zap.Logger, walDir, snapDir string, identity ...*WALIdentity) (*walRestoreState, error) {
	selected, err := selectWALRestoreState(walDir, snapDir, copyWALIdentity(identity))
	if err != nil {
		return nil, err
	}
	if err := verifyCheckpointBody(snapDir, &selected.snapshot, selected.checkpoint); err != nil {
		return nil, err
	}
	if err := selected.openWriter(logger, walDir); err != nil {
		return nil, err
	}
	return selected, nil
}

func selectWALRestoreState(walDir, snapDir string, identity *WALIdentity) (*walRestoreState, error) {
	// Both repair and wal.Open can write existing files. In particular the
	// allocator starts before ReadAll has verified the WAL identity.
	record, replay, torn, err := validatedOrdinaryWAL(walDir, identity)
	if err != nil {
		return nil, err
	}
	snapshot, err := readRestoreDescriptor(snapDir, record)
	if err != nil {
		return nil, err
	}
	if err := validateSnapshotTokenIndex(snapshot); err != nil {
		return nil, err
	}

	if err := validateWALSnapshotAddressUpdates(record, snapshot.GetMetadata()); err != nil {
		return nil, err
	}
	peers, err := readWALSnapshotPeers(record, snapshot)
	if err != nil {
		return nil, err
	}
	return &walRestoreState{snapshot: *snapshot, snapshotPeers: peers, verifiedIdentity: identity, tornTail: torn, replay: replay, checkpoint: record}, nil
}

func (s *walRestoreState) pinPayload(snapDir, fsmSnapDir string) (*receivedPayload, error) {
	payload, err := pinReceivedPayload(fsmSnapDir, &s.snapshot)
	if err != nil {
		return nil, err
	}
	if err := verifyPinnedCheckpointBody(snapDir, &s.snapshot, s.checkpoint, payload); err != nil {
		return nil, errors.Join(err, payload.close())
	}
	return payload, nil
}

func (s *walRestoreState) openWriter(logger *zap.Logger, walDir string) error {
	var err error
	s.w, s.hardState, s.entries, err = openAndReadWALWithRepair(logger, walDir, walSnapshotFor(s.snapshot), s.tornTail, s.replay)
	s.replay = nil
	return err
}

func loadWalState(logger *zap.Logger, walDir, snapDir, fsmSnapDir string, fsm StateMachine, identity ...*WALIdentity) (*diskState, error) {
	return loadWalStateRecovery(logger, walDir, snapDir, fsmSnapDir, fsm, nil, nil, identity...)
}

func openWALWithPayload(logger *zap.Logger, walDir, snapDir, fsmSnapDir string, identity ...*WALIdentity) (*walRestoreState, error) {
	selected, err := selectWALRestoreState(walDir, snapDir, copyWALIdentity(identity))
	if err != nil {
		return nil, err
	}
	selected.walMetadata = selected.replay.metadata
	selected.payload, err = selected.pinPayload(snapDir, fsmSnapDir)
	if err != nil {
		return nil, err
	}
	if err := selected.openWriter(logger, walDir); err != nil {
		return nil, errors.Join(err, selected.payload.close())
	}
	return selected, nil
}

func loadWalStateRecovery(logger *zap.Logger, walDir, snapDir, fsmSnapDir string, fsm StateMachine, obs raftengine.ColdStartObserver, verify NamespaceRecoveryVerifier, identity ...*WALIdentity) (*diskState, error) {
	return loadWalStateWithRecoveryJournal(logger, walDir, snapDir, fsmSnapDir, fsm, obs, verify, nil, nil, identity...)
}

func loadWalStateWithRecoveryJournal(logger *zap.Logger, walDir, snapDir, fsmSnapDir string, fsm StateMachine,
	obs raftengine.ColdStartObserver, verify NamespaceRecoveryVerifier, journal *mvccWALJournal, receipt *mvccWALRecoveryReceipt, identity ...*WALIdentity,
) (*diskState, error) {
	image, err := readNamespaceRecoveryImage(walDir, verify)
	if err != nil {
		return nil, err
	}
	selected, err := openWALWithPayload(logger, walDir, snapDir, fsmSnapDir, identity...)
	if err != nil {
		return nil, err
	}
	defer selected.payload.close()
	committedReplayTarget := coldStartReplayTarget(selected.snapshot, selected.hardState)
	if err := guardReceivedMarker(fsm, selected.hardState.GetCommit()); err != nil {
		return nil, errors.Join(err, selected.w.Close())
	}
	effectiveApplied, externalValidated, err := recoverWALSnapshot(logger, selected, image, walDir, fsmSnapDir, fsm, obs, verify, journal, receipt, committedReplayTarget)
	if err == nil {
		effectiveApplied, err = finalizeWALRecoveryPosition(fsm, selected, effectiveApplied, committedReplayTarget, snapDir, fsmSnapDir)
	}
	if err == nil {
		err = guardReceivedMarker(fsm, selected.hardState.GetCommit())
	}
	if err == nil {
		err = selected.payload.verifyPath()
	}
	if err != nil {
		if closeErr := selected.w.Close(); closeErr != nil {
			logger.Warn("WAL close failed after restoreSnapshotState error",
				zap.String("dir", walDir),
				zap.Error(closeErr),
			)
		}
		return nil, err
	}

	return diskFromReceivedSelection(logger, selected, snapDir, effectiveApplied, externalValidated)
}
func diskFromReceivedSelection(logger *zap.Logger, selected *walRestoreState, snapDir string, effectiveApplied uint64, externalValidated bool) (*diskState, error) {
	storage, err := newMemoryStorage(persistedState{
		HardState: selected.hardState,
		Snapshot:  selected.snapshot,
		Entries:   selected.entries,
	})
	if err != nil {
		if closeErr := selected.w.Close(); closeErr != nil {
			logger.Warn("WAL close failed after storage init error",
				zap.String("dir", snapDir),
				zap.Error(closeErr),
			)
		}
		return nil, err
	}

	persist, err := newNativeRaftStorage(logger, selected.w, snapDir)
	if err != nil {
		return nil, err
	}
	return &diskState{
		Storage:                  storage,
		Persist:                  persist,
		LocalSnap:                selected.snapshot,
		snapshotPeers:            selected.snapshotPeers,
		EffectiveApplied:         effectiveApplied,
		ExternalRestoreValidated: externalValidated,
		VerifiedIdentity:         copyWALIdentity([]*WALIdentity{selected.verifiedIdentity}),
	}, nil
}

func finalizeWALRecoveryPosition(fsm StateMachine, selected *walRestoreState, applied, target uint64, snapDir, fsmSnapDir string) (uint64, error) {
	if etcdraft.IsEmptySnap(&selected.snapshot) && requiresStartupReplay(fsm) {
		if reader, ok := fsm.(raftengine.AppliedIndexReader); ok {
			have, _, err := reader.LastAppliedIndex()
			if err != nil {
				return 0, errors.WithStack(err)
			}
			applied = have
		}
	}
	if applied > target {
		return 0, errors.WithStack(errors.Newf("FSM applied index %d is ahead of WAL commit %d", applied, target))
	}
	return applied, discardUncommittedSnapshotFiles(snapDir, fsmSnapDir, selected.hardState.GetCommit())
}

func recoverWALSnapshot(logger *zap.Logger, selected *walRestoreState, image *baselineWALImage,
	walDir, fsmSnapDir string, fsm StateMachine, obs raftengine.ColdStartObserver,
	verify NamespaceRecoveryVerifier, journal *mvccWALJournal, receipt *mvccWALRecoveryReceipt, committedReplayTarget uint64,
) (uint64, bool, error) {
	if journal != nil && journal.current.Binding != journal.certificate.binding {
		cfg := OpenConfig{DataDir: filepath.Dir(walDir), StateMachine: fsm, namespaceRecovery: verify}
		return selected.recoverPinnedMVCCGeneration(cfg, image, selected.walMetadata, journal.current.Boundary)
	}
	index, handled, err := recoverVerifiedNamespace(selected, image, filepath.Dir(walDir), verify)
	if err != nil || handled {
		return index, false, err
	}
	return restoreSnapshotWithOrigin(fsm, selected, committedReplayTarget, fsmSnapDir, obs, logger, receipt)
}

// Remove files above the recovered commit before an unrelated commit can
// make the abandoned snapshot eligible for replay.
func discardUncommittedSnapshotFiles(snapDir, fsmSnapDir string, commit uint64) error {
	root, err := openOwnedRaftDirectory(snapDir)
	if err != nil {
		return err
	}
	defer root.Close()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return errors.WithStack(err)
	}
	removed := false
	for _, name := range collectSnapNames(entries) {
		if parseSnapFileIndex(name) <= commit {
			continue
		}
		if err := purgeSnapPair(root, fsmSnapDir, name); err != nil {
			return errors.Wrap(err, "discard uncommitted snapshot")
		}
		removed = true
	}
	if !removed {
		return nil
	}
	return errors.Join(syncRaftDirectoryRoot(root), syncDirIfExists(fsmSnapDir))
}

func restoreSnapshotWithOrigin(fsm StateMachine, selected *walRestoreState, target uint64, dir string,
	obs raftengine.ColdStartObserver, logger *zap.Logger, receipt *mvccWALRecoveryReceipt,
) (uint64, bool, error) {
	if selected == nil || selected.w == nil {
		return 0, false, errors.Wrap(ErrExternalSnapshotRestoreOrigin, "restore requires WAL-selected state")
	}
	snapshot := selected.snapshot
	marker, err := readExternalRestoreOrigin(filepath.Dir(dir))
	if err != nil {
		return 0, false, err
	}
	if marker != nil && snapshot.GetMetadata().GetIndex() == marker.Index {
		if selected.payload != nil {
			index, err := restorePinnedExternalOrigin(fsm, snapshot, selected.payload, marker)
			return index, err == nil, err
		}
		index, err := restoreWithExternalOrigin(fsm, snapshot, dir, marker)
		return index, err == nil, err
	}
	if marker != nil {
		if err := validateNativeAfterExternalRestore(selected, marker, dir); err != nil {
			return 0, false, err
		}
		receipt = nil // External restore keeps its original validation path.
	}
	index, err := restoreNativeSnapshot(fsm, selected, target, dir, obs, logger, receipt)
	return index, false, err
}

func restoreNativeSnapshot(fsm StateMachine, selected *walRestoreState, target uint64, dir string,
	obs raftengine.ColdStartObserver, logger *zap.Logger, receipt *mvccWALRecoveryReceipt,
) (uint64, error) {
	snapshot := selected.snapshot
	index, err := recoverMigratedInlineSnapshotHeader(fsm, snapshot, target, receipt)
	if err != nil {
		return 0, err
	}
	if index != 0 {
		reportColdStart(obs, logger, coldStartSkip, snapshotIndex(&snapshot), target, index)
		return index, nil
	}
	if selected.payload != nil {
		return restorePinnedSnapshot(fsm, selected, target, obs, logger)
	}
	return restoreSnapshotState(fsm, snapshot, target, dir, obs, logger)
}

// reportColdStartExecute emits the executed-arm of the cold-start
// outcome (callback + structured log). Split out of reportColdStart
// so the parent stays under the cyclop limit; the absolute-value
// gap calculation pushes the inline arm over the threshold.
func reportColdStartExecute(obs raftengine.ColdStartObserver, logger *zap.Logger, snapIndex, target, have uint64) {
	if obs != nil {
		obs.RestoreExecuted(snapIndex, have)
	}
	if logger == nil {
		return
	}
	// gap_to_snapshot uses absolute value because the gate now
	// permits have > snapIndex (FSM ahead of snapshot but behind
	// committed tail). gap_behind_committed is target-have; can be
	// 0 when have==target.
	var gapToSnapshot uint64
	if have >= snapIndex {
		gapToSnapshot = have - snapIndex
	} else {
		gapToSnapshot = snapIndex - have
	}
	logger.Info("restoreSnapshotState executed (FSM behind WAL committed tail)",
		zap.Uint64("fsm_applied", have),
		zap.Uint64("snapshot_index", snapIndex),
		zap.Uint64("last_committed_index", target),
		zap.Uint64("gap_to_snapshot", gapToSnapshot),
		zap.Uint64("gap_behind_committed", target-have),
	)
}

// coldStartReplayTarget returns the maximum log index cold-start replay
// can deliver via Ready.CommittedEntries on this node:
// max(snapshot.Metadata.Index, hardState.Commit). It is the upper bound
// for accepting an existing FSM without restoring the snapshot.
//
// Followers can carry an UNCOMMITTED WAL suffix
// (entries[n-1].Index > hardState.Commit). Raft does NOT surface
// those entries in CommittedEntries until the leader confirms
// them. The previous target used the WAL tail (entries[n-1].Index)
// which forced a multi-GiB restore on every restart of any
// follower with an uncommitted suffix, defeating the cold-start
// optimization.
//
// The lower bound stays at the snapshot pointer because an empty
// WAL still requires the FSM to be at least at the snapshot
// index. Raft's invariant guarantees hardState.Commit >= 0; we do
// not need to bound from below explicitly beyond snap.Index.
func coldStartReplayTarget(snapshot raftpb.Snapshot, hardState raftpb.HardState) uint64 {
	threshold := snapshot.GetMetadata().GetIndex()
	if hardState.GetCommit() > threshold {
		threshold = hardState.GetCommit()
	}
	return threshold
}

// coldStartApplied returns the engine's initial applied counter on
// Open: max(maxAppliedIndex(LocalSnap), EffectiveApplied). When the
// skip gate fires with the FSM at `have > snapshot.Metadata.Index`,
// EffectiveApplied carries `have`; without this seed the engine
// would deliver entries snapshot.Index+1..have to applyCommitted
// and re-apply them onto a Pebble store already containing them
// (codex P1 #934 root cause).
func coldStartApplied(disk *diskState) uint64 {
	base := maxAppliedIndex(disk.LocalSnap)
	if disk.EffectiveApplied > base {
		return disk.EffectiveApplied
	}
	return base
}

// The selected descriptor, payload and read-only replay have been checked
// before the caller permits a torn final frame to be repaired.
func openAndReadWALWithRepair(logger *zap.Logger, walDir string, walSnap walpb.Snapshot, tornTail bool, replay *validatedWALReplay) (*wal.WAL, raftpb.HardState, []raftpb.Entry, error) {
	if tornTail {
		if !wal.Repair(logger, walDir) {
			return nil, raftpb.HardState{}, nil, errors.Wrap(errTornWALTail, "WAL unrepairable")
		}
	}
	return openValidatedWAL(logger, walDir, walSnap, replay)
}

// openAndReadWAL reads from the exact selected boundary. Only its caller
// may repair a torn WAL tail and retry.
func openAndReadWAL(logger *zap.Logger, walDir string, walSnap walpb.Snapshot, identity ...*WALIdentity) (*wal.WAL, raftpb.HardState, []raftpb.Entry, error) {
	image := newBaselineWALImage()
	if err := scanRuntimeWAL(walDir, image); err != nil {
		return nil, raftpb.HardState{}, nil, err
	}
	if err := verifyWALIdentity(image.metadata, copyWALIdentity(identity)); err != nil {
		return nil, raftpb.HardState{}, nil, err
	}
	replay, err := image.validateReplay(walDir, &walSnap)
	if err != nil {
		return nil, raftpb.HardState{}, nil, err
	}
	return openValidatedWAL(logger, walDir, walSnap, replay)
}

func openValidatedWAL(logger *zap.Logger, walDir string, walSnap walpb.Snapshot, replay *validatedWALReplay) (*wal.WAL, raftpb.HardState, []raftpb.Entry, error) {
	w, err := wal.Open(logger, walDir, &walSnap)
	if err != nil {
		return nil, raftpb.HardState{}, nil, errors.WithStack(err)
	}
	metadata, hardState, entries, err := w.ReadAll()
	if err == nil {
		err = replay.compare(metadata, hardState, entries)
	}
	if err == nil {
		err = validateWALReplayBoundary(walSnap.GetIndex(), hardState.GetCommit(), entries)
	}
	if err != nil {
		if closeErr := w.Close(); closeErr != nil {
			logger.Warn("WAL close failed after ReadAll error",
				zap.String("dir", walDir),
				zap.Error(closeErr),
			)
		}
		return nil, raftpb.HardState{}, nil, errors.WithStack(err)
	}
	return w, hardStateValue(hardState), entryValues(entries), nil
}

// Validate the recovery boundary before handing the WAL to RawNode or making
// changes to the FSM. This also applies after repairing a torn tail.
func validateWALReplayBoundary(base, commit uint64, entries []*raftpb.Entry) error {
	last := base
	for _, entry := range entries {
		if last == math.MaxUint64 || entry.GetIndex() != last+1 {
			return errors.WithStack(errors.Newf("non-contiguous Raft WAL after index %d: got %d", last, entry.GetIndex()))
		}
		last = entry.GetIndex()
	}
	if commit < base || commit > last {
		return errors.WithStack(errors.Newf("Raft WAL commit %d is outside the recovered range [%d,%d]", commit, base, last))
	}
	return nil
}

// Peer discovery runs before startup owns the WAL. Read the selected cut
// without repairing a torn tail. The startup owner performs any repair
// after verifying the descriptor and pinning its payload.
func loadPersistedSnapshotWithRepair(_ *zap.Logger, walDir string, _ *snap.Snapshotter) (raftpb.Snapshot, *walpb.Snapshot, error) {
	snapDir := filepath.Join(filepath.Dir(walDir), snapDirName)
	selected, err := selectWALRestoreState(walDir, snapDir, nil)
	if err != nil {
		return raftpb.Snapshot{}, nil, err
	}
	if err := verifyCheckpointBody(snapDir, &selected.snapshot, selected.checkpoint); err != nil {
		return raftpb.Snapshot{}, nil, err
	}
	return selected.snapshot, selected.checkpoint, nil
}

func loadPersistedSnapshot(logger *zap.Logger, walDir, snapDir string) (raftpb.Snapshot, error) {
	records, err := wal.ValidSnapshotEntries(logger, walDir)
	if err != nil {
		return raftpb.Snapshot{}, errors.WithStack(err)
	}
	record := latestCommittedSnapshot(records, ^uint64(0))
	s, err := descriptorForRecord(snapDir, record)
	if err != nil {
		return raftpb.Snapshot{}, err
	}
	if err := validateWALSnapshotAddressUpdates(record, s.GetMetadata()); err != nil {
		return raftpb.Snapshot{}, err
	}
	return *s, nil
}

// restoreSnapshotState restores or skip-gates the FSM cold start and
// returns the effective applied index that the engine MUST seed its
// apply counter with. Zero means "no override" (legacy path, empty
// snapshot, or nil FSM); the engine falls back to
// maxAppliedIndex(LocalSnap) in those cases.
//
// The non-zero return is the gate's load-bearing escape hatch from
// double-apply (codex P1 #934): on the skip path the FSM is already
// at `have`, so the engine must NOT replay WAL entries with Index
// <= have or the Pebble store would observe them twice (OCC
// conflicts; HLC ceiling inversion). The execute path returns
// snapshot.Metadata.Index to leave engine behaviour unchanged.
func restoreSnapshotState(fsm StateMachine, snapshot raftpb.Snapshot, replayTarget uint64, fsmSnapDir string, obs raftengine.ColdStartObserver, logger *zap.Logger) (uint64, error) {
	if etcdraft.IsEmptySnap(&snapshot) || len(snapshot.Data) == 0 || fsm == nil {
		return 0, nil
	}
	if isSnapshotToken(snapshot.Data) {
		return restoreSnapshotStateFromToken(fsm, snapshot, replayTarget, fsmSnapDir, obs, logger)
	}
	// Legacy format: full FSM payload embedded in snapshot.Data.
	if err := restoreSnapshotAt(fsm, snapshotIndex(&snapshot), bytes.NewReader(snapshot.Data)); err != nil {
		return 0, errors.WithStack(err)
	}
	return snapshot.GetMetadata().GetIndex(), nil
}

// restoreSnapshotStateFromToken handles the EKVT-token Phase-2 branch
// (PR #910). Split out of restoreSnapshotState so the parent stays
// under the nestif limit. Returns the effective applied index:
//   - skip path: `have` (FSM is already past snapshot.Metadata.Index)
//   - execute path: snapshot.Metadata.Index (restored from snapshot)
//
// The skip threshold is tok.Index: if the FSM already contains the
// snapshot state, the engine can seed e.applied with the FSM's durable
// applied index and let normal replay apply any committed tail after
// that point. Entries at or below e.applied are handled by the existing
// duplicate-replay seam in applyCommitted.
//
// Metrics + log fire AFTER the restore-side work succeeds (coderabbit
// Major #934): a header/CRC failure must not register a "successful"
// outcome in the soak metrics.
func restoreSnapshotStateFromToken(fsm StateMachine, snapshot raftpb.Snapshot, replayTarget uint64, fsmSnapDir string, obs raftengine.ColdStartObserver, logger *zap.Logger) (uint64, error) {
	tok, err := snapshotTokenForMetadata(&snapshot)
	if err != nil {
		return 0, err
	}
	if tok.Index != snapshotIndex(&snapshot) {
		return 0, errors.WithStack(ErrFSMSnapshotTokenInvalid)
	}
	decision, have, err := decideSkipOutcome(fsm, tok.Index)
	if err != nil {
		return 0, err
	}
	if have > replayTarget {
		return 0, errors.Errorf("durable applied index %d exceeds recovered commit %d", have, replayTarget)
	}
	snapPath := fsmSnapPath(fsmSnapDir, tok.Index)
	if decision == coldStartSkip {
		if err := applyHeaderStateOnSkip(fsm, snapPath, tok.CRC32C); err != nil {
			return 0, err
		}
		reportColdStart(obs, logger, decision, tok.Index, replayTarget, have)
		return have, nil
	}
	if err := openAndRestoreFSMSnapshot(fsm, snapPath, tok.Index, tok.CRC32C); err != nil {
		return 0, err
	}
	reportColdStart(obs, logger, decision, tok.Index, replayTarget, have)
	return snapshot.GetMetadata().GetIndex(), nil
}

// coldStartDecision enumerates the three outcomes the skip gate
// distinguishes. Used together with ColdStartObserver labels to
// keep the metrics + log emitter centralised.
type coldStartDecision int

const (
	coldStartSkip coldStartDecision = iota
	coldStartExecute
	coldStartFallbackNotReader
	coldStartFallbackMissingMeta
)

func (d coldStartDecision) fallbackReason() string {
	switch d { //nolint:exhaustive // skip / execute return "" via default
	case coldStartFallbackNotReader:
		return "not_reader"
	case coldStartFallbackMissingMeta:
		return "missing_meta"

	default:
		return ""
	}
}

// A missing marker permits full Restore. An unreadable marker cannot establish
// whether the durable FSM already exceeds the recovered commit.
func decideSkipOutcome(fsm StateMachine, want uint64) (coldStartDecision, uint64, error) {
	r, ok := fsm.(raftengine.AppliedIndexReader)
	if !ok {
		return coldStartFallbackNotReader, 0, nil
	}
	have, present, err := r.LastAppliedIndex()
	switch {
	case err != nil:
		return 0, 0, errors.Wrap(err, "read durable applied index")
	case !present:
		return coldStartFallbackMissingMeta, 0, nil
	case have < want:
		return coldStartExecute, have, nil
	default:
		return coldStartSkip, have, nil
	}
}

// reportColdStart dispatches the outcome to the observer + the
// engine logger. nil observer / nil logger no-op individually.
func reportColdStart(obs raftengine.ColdStartObserver, logger *zap.Logger, d coldStartDecision, snapIndex, target, have uint64) {
	switch d { //nolint:exhaustive // default groups the three fallback variants
	case coldStartSkip:
		// Observer contract (cold_start.go + monitoring/cold_start.go
		// Prometheus impl): args are (snapshotIndex, haveAppliedIndex);
		// gauges compute have-snapIndex. Do NOT pass the replay target
		// here or the exported
		// gauge measures the wrong baseline.
		if obs != nil {
			obs.RestoreSkipped(snapIndex, have)
		}
		if logger != nil {
			gapAheadCommitted, gapBehindCommitted := coldStartCommittedGaps(target, have)
			// Separate gap fields let operators correlate the log with
			// the Prometheus gauge without unsigned underflow:
			// - gap_ahead_snapshot mirrors monitoring.ColdStartObserver
			//   (have - snapIndex), the metric baseline.
			// - gap_ahead_committed measures how far past the WAL
			//   committed tail (target) the FSM is.
			// - gap_behind_committed measures the replay tail still pending.
			logger.Info("restoreSnapshotState skipped",
				zap.Uint64("fsm_applied", have),
				zap.Uint64("snapshot_index", snapIndex),
				zap.Uint64("last_committed_index", target),
				zap.Uint64("gap_ahead_snapshot", have-snapIndex),
				zap.Uint64("gap_ahead_committed", gapAheadCommitted),
				zap.Uint64("gap_behind_committed", gapBehindCommitted),
			)
		}
	case coldStartExecute:
		reportColdStartExecute(obs, logger, snapIndex, target, have)
	default:
		// Fallback variants: the strictly-additive policy. We could
		// not even attempt the skip; the full restore runs.
		reason := d.fallbackReason()
		if obs != nil {
			obs.RestoreFallback(snapIndex, reason)
		}
		if logger != nil {
			logger.Info("restoreSnapshotState fallback to full restore",
				zap.Uint64("snapshot_index", snapIndex),
				zap.String("reason", reason),
			)
		}
	}
}

func coldStartCommittedGaps(target, have uint64) (ahead, behind uint64) {
	if have >= target {
		return have - target, 0
	}
	return 0, target - have
}

// applyHeaderStateOnSkip validates the snapshot envelope and full payload CRC,
// then applies only the header side-effects (HLC ceiling + Stage 8a cutover)
// instead of running the body restore. The FSM body is already durable enough
// to skip restoring, but header side-effects still come from this file and
// must not be applied from corrupt bytes.
//
// FSMs that do not implement raftengine.SnapshotHeaderApplier
// silently no-op the apply phase -- the FSM has no header state to
// carry forward. On any envelope or header parse failure the typed error
// propagates and FSM state stays untouched.
func applyHeaderStateOnSkip(fsm StateMachine, snapPath string, tokenCRC uint32) error {
	file, err := os.Open(snapPath)
	if err != nil {
		return statFSMFileError(err)
	}
	defer func() { _ = file.Close() }()

	info, err := file.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	footer, err := verifyFSMSnapshotPrefix(file, info.Size(), snapPath, tokenCRC)
	if err != nil {
		return err
	}
	computed, err := computeFSMSnapshotPayloadCRC(file, info.Size())
	if err != nil {
		return err
	}
	if computed != footer {
		return errors.Wrapf(ErrFSMSnapshotFileCRC,
			"path=%s footer=%08x computed=%08x", snapPath, footer, computed)
	}
	return applyVerifiedSnapshotHeader(fsm, file, info.Size()-fsmFooterSize)
}

func applyVerifiedSnapshotHeader(fsm StateMachine, file *os.File, payloadSize int64) error {
	if setter, ok := fsm.(interface{ RestoreSnapshotHeader(io.Reader) error }); ok {
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			return errors.WithStack(err)
		}
		return errors.Wrap(setter.RestoreSnapshotHeader(io.LimitReader(file, payloadSize)), "restore verified snapshot header")
	}
	setter, hasSetter := fsm.(raftengine.SnapshotHeaderApplier)
	if !hasSetter {
		return nil
	}

	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return errors.WithStack(err)
	}
	ceiling, cutover, err := setter.ParseSnapshotHeader(io.LimitReader(file, payloadSize))
	if err != nil {
		return errors.WithStack(err)
	}
	setter.ApplySnapshotHeader(ceiling, cutover)
	return nil
}

// verifyFSMSnapshotPrefix runs the cheap checks shared with
// openAndRestoreFSMSnapshot: size and footer-vs-tokenCRC. Returns the
// on-disk footer value. Typed errors surface unchanged.
func verifyFSMSnapshotPrefix(file *os.File, fileSize int64, snapPath string, tokenCRC uint32) (uint32, error) {
	if fileSize < fsmMinFileSize {
		return 0, errors.Wrapf(ErrFSMSnapshotTooSmall,
			"file too small: %d bytes (minimum %d)", fileSize, fsmMinFileSize)
	}
	footer, err := readFSMFooter(file, fileSize)
	if err != nil {
		return 0, err
	}
	if footer != tokenCRC {
		return 0, errors.Wrapf(ErrFSMSnapshotTokenCRC,
			"path=%s footer=%08x token=%08x", snapPath, footer, tokenCRC)
	}
	return footer, nil
}

func walSnapshotFor(snapshot raftpb.Snapshot) walpb.Snapshot {
	return walpb.Snapshot{
		Index:     proto.Uint64(snapshot.GetMetadata().GetIndex()),
		Term:      proto.Uint64(snapshot.GetMetadata().GetTerm()),
		ConfState: snapshot.GetMetadata().GetConfState(),
	}
}

func migrateLegacyState(logger *zap.Logger, walDir, snapDir, fsmSnapDir string, fsm StateMachine, state persistedState) (*diskState, error) {
	if err := validateSnapshotFields(&state.Snapshot); err != nil {
		return nil, err
	}
	if err := guardReceivedMarker(fsm, state.HardState.GetCommit()); err != nil {
		return nil, err
	}
	if !etcdraft.IsEmptySnap(&state.Snapshot) && len(state.Snapshot.Data) > 0 {
		token, err := restoreAndOffloadLegacySnapshot(fsm, fsmSnapDir, state.Snapshot)
		if err != nil {
			return nil, err
		}
		state.Snapshot.Data = token
		if err := guardReceivedMarker(fsm, state.HardState.GetCommit()); err != nil {
			return nil, err
		}
	}
	return persistBootState(logger, walDir, snapDir, fsmSnapDir, fsm, state)
}

// restoreAndOffloadLegacySnapshot restores the FSM from a legacy full-payload
// snapshot and, when fsmSnapDir is non-empty, eagerly converts the payload to
// the disk-offloaded EKVT token format so the WAL no longer carries GiB-scale
// blobs after the first startup following a HashiCorp → etcd migration.
// Returns the token bytes (or the original Data slice when fsmSnapDir is empty).
func restoreAndOffloadLegacySnapshot(fsm StateMachine, fsmSnapDir string, snap raftpb.Snapshot) ([]byte, error) {
	index := snapshotIndex(&snap)
	if err := restoreSnapshotAt(fsm, index, bytes.NewReader(snap.Data)); err != nil {
		return nil, errors.WithStack(err)
	}
	if fsmSnapDir == "" {
		return snap.Data, nil
	}
	fsmSnap, err := captureSnapshotAt(fsm, index, fsm.Snapshot)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	crc32c, writeErr := writeFSMSnapshotFile(fsmSnap, fsmSnapDir, index)
	closeErr := fsmSnap.Close()
	if writeErr != nil {
		return nil, writeErr
	}
	if closeErr != nil {
		return nil, errors.WithStack(closeErr)
	}
	return encodeSnapshotToken(index, crc32c), nil
}

func persistBootState(logger *zap.Logger, walDir, snapDir, fsmSnapDir string, fsm StateMachine, state persistedState, identity ...*WALIdentity) (*diskState, error) {
	metadata, err := encodeWALIdentity(copyWALIdentity(identity))
	if err != nil {
		return nil, err
	}
	if err := ensureWalDirs(walDir, snapDir); err != nil {
		return nil, err
	}
	if wal.Exist(walDir) {
		// Recursive load after bootstrap-style setup: no observer
		// needed because the engine has not handed one to us
		// (bootstrap path runs before OpenConfig wiring reaches
		// this point) and a fresh-bootstrap restore will be a no-op
		// anyway (the WAL was just created).
		return loadWalState(logger, walDir, snapDir, fsmSnapDir, fsm, identity...)
	}

	w, err := wal.Create(logger, walDir, metadata)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	persist, err := newNativeRaftStorage(logger, w, snapDir)
	if err != nil {
		return nil, err
	}

	if err := saveBootstrapState(persist, state); err != nil {
		_ = persist.Close()
		return nil, err
	}

	storage, err := newMemoryStorage(state)
	if err != nil {
		_ = persist.Close()
		return nil, err
	}
	return &diskState{
		Storage:          storage,
		Persist:          persist,
		LocalSnap:        state.Snapshot,
		VerifiedIdentity: copyWALIdentity(identity),
	}, nil
}

func ensureWalDirs(walDir string, snapDir string) error {
	parent, err := ensureOwnedRaftDirectory(filepath.Dir(walDir), defaultDirPerm)
	if err != nil {
		return err
	}
	defer parent.Close()

	if filepath.Clean(filepath.Dir(snapDir)) == filepath.Clean(filepath.Dir(walDir)) {
		snap, err := mkdirOwnedRaftChild(parent, filepath.Base(snapDir), defaultDirPerm)
		if err != nil {
			return err
		}
		return errors.WithStack(snap.Close())
	}
	snap, err := ensureOwnedRaftDirectory(snapDir, defaultDirPerm)
	if err != nil {
		return err
	}
	return errors.WithStack(snap.Close())
}

func saveBootstrapState(persist etcdstorage.Storage, state persistedState) error {
	if !etcdraft.IsEmptySnap(&state.Snapshot) {
		if err := persist.SaveSnap(&state.Snapshot); err != nil {
			return errors.WithStack(err)
		}
	}
	if !etcdraft.IsEmptyHardState(&state.HardState) || len(state.Entries) > 0 {
		if err := persist.Save(&state.HardState, entryPointers(state.Entries)); err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}

// snapshotBytesAndClose materializes a Snapshot as []byte via disk spooling.
// Retained for the legacy migration path (migrateLegacyState) where the old
// format is still used. New code should call writeFSMSnapshotFile instead.
func snapshotBytesAndClose(snapshot Snapshot, spoolDir string) (data []byte, err error) {
	defer func() {
		err = errors.CombineErrors(err, errors.WithStack(snapshot.Close()))
	}()
	return snapshotBytes(snapshot, spoolDir)
}

func snapshotBytes(snapshot Snapshot, spoolDir string) (data []byte, err error) {
	spool, err := newSnapshotSpool(spoolDir)
	if err != nil {
		return nil, err
	}
	defer func() {
		err = errors.CombineErrors(err, spool.Close())
	}()

	if _, err := snapshot.WriteTo(spool); err != nil {
		return nil, errors.WithStack(err)
	}
	// The current raftpb snapshot APIs still require a materialized []byte, but
	// keeping the intermediate WriteTo path on disk avoids growing a second
	// in-memory buffer while the FSM snapshot is being serialized.
	data, err = spool.Bytes()
	if err != nil {
		return nil, err
	}
	return data, nil
}

func bootstrapStateForPeers(peers []Peer, snapshotData []byte) persistedState {
	confState := confStateForPeers(peers)
	return persistedState{
		HardState: raftpb.HardState{
			Term:   proto.Uint64(1),
			Commit: proto.Uint64(1),
		},
		Snapshot: raftpb.Snapshot{
			Data: snapshotData,
			Metadata: &raftpb.SnapshotMetadata{
				ConfState: &confState,
				Index:     proto.Uint64(1),
				Term:      proto.Uint64(1),
			},
		},
	}
}

func validateConfState(conf raftpb.ConfState, peers []Peer) error {
	if len(peers) == 0 {
		return nil
	}
	// Joint consensus markers are still rejected: learner add/promote
	// uses the simple V1 single-step ConfChange path which never sets
	// these. See docs/design/2026_04_26_implemented_raft_learner.md §4.2.
	if len(conf.GetVotersOutgoing()) > 0 || len(conf.GetLearnersNext()) > 0 || conf.GetAutoLeave() {
		return errors.Wrap(errClusterMismatch, "joint consensus state is not supported")
	}
	expectedVoters, learnerSet := splitPeersBySuffrage(peers)
	if err := validateConfStateVoters(conf, expectedVoters); err != nil {
		return err
	}
	return validateConfStateLearners(conf, learnerSet)
}

// validateConfStateVoters checks that conf.Voters matches the voter
// peers element-wise. The element-wise comparison relies on the
// well-established voter ordering invariant: peerListForConfState
// lists voters in ConfState.Voters order and normalizePeers
// preserves it.
func validateConfStateVoters(conf raftpb.ConfState, expectedVoters []uint64) error {
	if len(conf.Voters) != len(expectedVoters) {
		return errors.Wrapf(errClusterMismatch, "expected %d voters got %d", len(expectedVoters), len(conf.Voters))
	}
	for i, voter := range conf.Voters {
		if voter != expectedVoters[i] {
			return errors.Wrapf(errClusterMismatch, "voter[%d]=%d expected %d", i, voter, expectedVoters[i])
		}
	}
	return nil
}

// validateConfStateLearners is set-based, not element-wise. There is
// no prior writer-side ordering invariant for learners, so we do not
// pin one in the reader. A set comparison rejects both
// same-count-member-divergence and conf-learner-not-in-peers cases —
// see docs/design/2026_04_26_implemented_raft_learner.md §4.2 edit 3.
func validateConfStateLearners(conf raftpb.ConfState, expected map[uint64]struct{}) error {
	if len(conf.Learners) != len(expected) {
		return errors.Wrapf(errClusterMismatch, "expected %d learners got %d", len(expected), len(conf.Learners))
	}
	for _, nodeID := range conf.Learners {
		if _, ok := expected[nodeID]; !ok {
			return errors.Wrapf(errClusterMismatch, "learner %d not present in peers", nodeID)
		}
	}
	return nil
}

// splitPeersBySuffrage partitions a peers list into the ordered voter
// node-ID slice (preserving input order, which encodes the
// well-established voter ordering invariant) and a learner set
// (unordered).
func splitPeersBySuffrage(peers []Peer) ([]uint64, map[uint64]struct{}) {
	voters := make([]uint64, 0, len(peers))
	var learners map[uint64]struct{}
	for _, peer := range peers {
		if peer.Suffrage == SuffrageLearner {
			if learners == nil {
				learners = make(map[uint64]struct{})
			}
			learners[peer.NodeID] = struct{}{}
			continue
		}
		voters = append(voters, peer.NodeID)
	}
	return voters, learners
}

func loadLegacyOrSplitState(dataDir string) (persistedState, error) {
	if err := cleanupReplaceTempFiles(dataDir); err != nil {
		return persistedState{}, err
	}
	state, err := loadStateFiles(dataDir)
	if err == nil {
		payload, readErr := os.ReadFile(snapshotDataFilePath(dataDir))
		if readErr == nil {
			state.Snapshot.Data = payload
		} else if !os.IsNotExist(errors.UnwrapAll(readErr)) {
			return persistedState{}, errors.WithStack(readErr)
		}
		return state, nil
	}
	if !os.IsNotExist(errors.UnwrapAll(err)) {
		return persistedState{}, err
	}
	return loadStateFile(stateFilePath(dataDir))
}

func persistReadyToWAL(persist etcdstorage.Storage, rd etcdraft.Ready) error {
	return persistReadyWithRoutes(persist, rd, nil, nil)
}

func persistReadyWithSnapshotPeers(persist etcdstorage.Storage, rd etcdraft.Ready, peers []Peer) error {
	return persistReadyWithRoutes(persist, rd, peers, nil)
}

func pinnedWALDirectory(path string) (os.FileInfo, error) {
	info, err := baselineLstat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, errors.New("expected WAL directory")
	}
	return info, nil
}

func persistReadyWithRoutes(persist etcdstorage.Storage, rd etcdraft.Ready, peers []Peer, routes []walVerifiedRoute) error {
	if !etcdraft.IsEmptySnap(rd.Snapshot) {
		if err := validateReceivedMetadata(rd.Snapshot); err != nil {
			return err
		}
		if native, ok := persist.(*nativeRaftStorage); ok && len(peers) != 0 && native.mvccJournal == nil {
			return native.publishPlainWALSnapshot(rd, peers, routes)
		}
		if err := saveReadySnapshot(persist, rd.Snapshot, peers); err != nil {
			return errors.WithStack(err)
		}
	}
	return persistReadySuffix(persist, rd, routes)
}

func persistReadySuffix(persist etcdstorage.Storage, rd etcdraft.Ready, routes []walVerifiedRoute) error {
	if routes != nil {
		native, ok := persist.(*nativeRaftStorage)
		if !ok {
			return errors.New("WAL verified routes require native storage")
		}
		return errors.WithStack(native.saveWithVerifiedRoutes(rd.HardState, rd.Entries, routes))
	}
	if !etcdraft.IsEmptyHardState(rd.HardState) || len(rd.Entries) > 0 {
		if err := persist.Save(rd.HardState, rd.Entries); err != nil {
			return errors.WithStack(err)
		}
		if needsExplicitCommitSync(persist, rd) {
			return errors.Wrap(persist.Sync(), "sync WAL commit before application")
		}
	}
	return nil
}

func saveReadySnapshot(persist etcdstorage.Storage, snapshot *raftpb.Snapshot, peers []Peer) error {
	if len(peers) == 0 {
		return errors.WithStack(persist.SaveSnap(snapshot))
	}
	native, ok := persist.(*nativeRaftStorage)
	if !ok {
		return errors.New("WAL snapshot peer inventory requires native storage")
	}
	return native.saveSnapshotWithPeers(snapshot, peers)
}

// WAL.Save can buffer a commit-only HardState. Entry-bearing saves already
// sync the entries and their accompanying HardState together.
func needsExplicitCommitSync(persist etcdstorage.Storage, rd etcdraft.Ready) bool {
	// Plain native saveLocked already synchronizes a commit-only HardState.
	// Other stores (including wrappers) need their explicit durability fence.
	native, ok := persist.(*nativeRaftStorage)
	return readyNeedsCommitSync(rd) && (!ok || native.mvccJournal != nil)
}

func readyNeedsCommitSync(rd etcdraft.Ready) bool {
	return rd.GetCommit() > 0 && len(rd.Entries) == 0
}

func persistLocalSnapshotPayload(storage raftMemoryStorage, persist etcdstorage.Storage, applied uint64, payload []byte) (raftpb.Snapshot, error) {
	return persistLocalSnapshotPayloadWithConfiguration(storage, persist, applied, payload, nil)
}

func persistLocalSnapshotPayloadWithConfiguration(storage raftMemoryStorage, persist etcdstorage.Storage, applied uint64, payload []byte, confState *raftpb.ConfState) (raftpb.Snapshot, error) {
	snapshot, err := buildLocalSnapshot(storage, applied, payload)
	if err != nil {
		return raftpb.Snapshot{}, err
	}
	if confState != nil {
		snapshot.Metadata.ConfState = proto.CloneOf(confState)
	}
	return persistCapturedLocalSnapshot(persist, snapshot, func(snapshot *raftpb.Snapshot) error {
		return publishLocalSnapshot(storage, snapshot)
	})
}

type localSnapshotPublisher interface {
	CreateSnapshot(uint64, *raftpb.ConfState, []byte) (*raftpb.Snapshot, error)
	CreateSnapshotWithMetadataFields(uint64, *raftpb.ConfState, []byte, []protowire.Number, []byte) (*raftpb.Snapshot, error)
	Compact(uint64) error
}

// persistCapturedLocalSnapshot is synchronous MemoryStorage+disk orchestration,
// not a disk-only operation. Save and Release use the same captured prefix even
// if MemoryStorage changes while SaveSnap is executing.
func persistCapturedLocalSnapshot(persist etcdstorage.Storage, snapshot raftpb.Snapshot, publish func(*raftpb.Snapshot) error) (raftpb.Snapshot, error) {
	disk := snapshotDiskPhase{persist: persist}
	if err := disk.save(&snapshot); err != nil {
		return raftpb.Snapshot{}, err
	}
	if err := publish(&snapshot); err != nil {
		return raftpb.Snapshot{}, err
	}
	if err := disk.release(&snapshot); err != nil {
		return raftpb.Snapshot{}, err
	}
	return snapshot, nil
}

func (s *trackedMemoryStorage) CreateSnapshotWithMetadataFields(index uint64, cs *raftpb.ConfState, data []byte, fields []protowire.Number, replacement []byte) (*raftpb.Snapshot, error) {
	s.publication.Lock()
	defer s.publication.Unlock()
	snapshot, err := s.raftMemoryStorage.CreateSnapshotWithMetadataFields(index, cs, bytes.Clone(data), fields, replacement)
	if err == nil {
		s.recordSnapshot(snapshot)
	}
	return snapshot, errors.WithStack(err)
}

func publishLocalSnapshotDescriptor(storage localSnapshotPublisher, snapshot *raftpb.Snapshot) (*raftpb.Snapshot, error) {
	metadata := snapshot.GetMetadata()
	result, err := storage.CreateSnapshotWithMetadataFields(metadata.GetIndex(), metadata.GetConfState(),
		snapshot.GetData(), []protowire.Number{snapshotAddressUpdatesTag, snapshotEnrollmentFenceTag}, metadata.ProtoReflect().GetUnknown())
	return result, errors.WithStack(err)
}

func publishLocalSnapshot(storage localSnapshotPublisher, snapshot *raftpb.Snapshot) error {
	index := snapshot.GetMetadata().GetIndex()
	if _, err := publishLocalSnapshotDescriptor(storage, snapshot); err != nil {
		return errors.WithStack(err)
	}
	if err := storage.Compact(index); err != nil && !errors.Is(err, etcdraft.ErrCompacted) {
		return errors.WithStack(err)
	}
	return nil
}

// defaultMaxSnapFiles is the number of .snap/.fsm file pairs to retain.
// etcd itself purges old snap files via fileutil.PurgeFile; the elastickv
// etcd engine must do this explicitly, coordinating with .fsm files.
const defaultMaxSnapFiles = 3

func buildLocalSnapshot(storage raftMemoryStorage, applied uint64, payload []byte) (raftpb.Snapshot, error) {
	storage.Lock()
	_, confState, err := storage.InitialState()
	storage.Unlock()
	if err != nil {
		return raftpb.Snapshot{}, errors.WithStack(err)
	}
	term, err := storage.Term(applied)
	if err != nil {
		return raftpb.Snapshot{}, errors.WithStack(err)
	}
	return raftpb.Snapshot{
		Data: payload,
		Metadata: &raftpb.SnapshotMetadata{
			ConfState: confState,
			Index:     proto.Uint64(applied),
			Term:      proto.Uint64(term),
		},
	}, nil
}

func closePersist(persist etcdstorage.Storage) error {
	if persist == nil {
		return nil
	}
	return errors.WithStack(persist.Close())
}
