package etcd

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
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
	mu                 sync.Mutex
	w                  *wal.WAL
	logger             *zap.Logger
	snapDir            string
	mvccJournal        *mvccWALJournal
	scrub              *walV2Scrubber
	verifiedRouteState *walVerifiedRouteState
}

// Check the selected backend at each use. Installation and optional WAL
// features have different requirements for non-native storage.
func nativeStorageFor(persist etcdstorage.Storage) (*nativeRaftStorage, bool) {
	native, ok := persist.(*nativeRaftStorage)
	return native, ok
}

func newNativeRaftStorage(logger *zap.Logger, w *wal.WAL, snapDir string) *nativeRaftStorage {
	return &nativeRaftStorage{Storage: etcdstorage.NewStorage(logger, w, snap.New(logger, snapDir)), w: w, logger: logger, snapDir: snapDir}
}

func (s *nativeRaftStorage) SaveSnap(snapshot *raftpb.Snapshot) error {
	return s.saveSnapshotWithPeers(snapshot, nil)
}

func (s *nativeRaftStorage) saveSnapshotWithPeers(snapshot *raftpb.Snapshot, peers []Peer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if etcdraft.IsEmptySnap(snapshot) {
		return nil
	}
	if s.mvccJournal != nil {
		if len(peers) != 0 {
			return errors.WithStack(errMVCCSnapshotGenerationRequired)
		}
		return s.saveMVCCJournalSnapshot(snapshot)
	}
	marker := raftSnapshotMarker(snapshot)
	if len(peers) != 0 {
		if err := addWALSnapshotPeers(marker, snapshot, peers); err != nil {
			return err
		}
	}
	if err := s.persistRaftSnapshotFile(snapshot); err != nil {
		return err
	}
	return errors.WithStack(s.w.SaveSnapshot(marker))
}

func (s *nativeRaftStorage) persistRaftSnapshotFile(snapshot *raftpb.Snapshot) error {
	stage, err := os.MkdirTemp(s.snapDir, snapshotStagePrefix)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { _ = atomicdir.RemoveAll(stage) }()
	if err := snap.New(s.logger, stage).SaveSnap(snapshot); err != nil {
		return errors.WithStack(err)
	}
	name := raftSnapshotFileName(snapshot)
	root, err := os.OpenRoot(s.snapDir)
	if err != nil {
		return errors.WithStack(err)
	}
	defer root.Close()
	if err := root.Rename(filepath.Join(filepath.Base(stage), name), name); err != nil {
		return errors.WithStack(err)
	}
	if err := syncDir(s.snapDir); err != nil {
		return err
	}
	// The Raft and FSM snapshot directories can both have been created on
	// this boot. Their names must also survive before a marker refers to them.
	return syncDir(filepath.Dir(s.snapDir))
}

func (s *nativeRaftStorage) writeRaftSnapshotMarker(snapshot *raftpb.Snapshot) error {
	return errors.WithStack(s.w.SaveSnapshot(raftSnapshotMarker(snapshot)))
}

func raftSnapshotFileName(snapshot *raftpb.Snapshot) string {
	meta := snapshot.GetMetadata()
	return fmt.Sprintf("%016x-%016x.snap", meta.GetTerm(), meta.GetIndex())
}

func raftSnapshotMarker(snapshot *raftpb.Snapshot) *walpb.Snapshot {
	meta := snapshot.GetMetadata()
	marker := &walpb.Snapshot{Index: meta.Index, Term: meta.Term, ConfState: meta.GetConfState()}
	var unknown []byte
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
		if s.mvccJournal.current.Version == mvccWALV2 {
			writer, ok := any(s.w).(mvccWALV2Writer)
			if !ok || s.w == nil || !s.mvccJournal.experimentalV2 {
				return errors.New("WAL v2 requires an explicitly enabled native observer")
			}
			return s.saveInspectedV2(state, entries, writer)
		}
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
	return errors.WithStack(s.Storage.Sync())
}

func (s *nativeRaftStorage) Release(snapshot *raftpb.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return errors.WithStack(s.Storage.Release(snapshot))
}

func (s *nativeRaftStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.detachJoinedInspectorLocked()
	return closePersist(s.Storage)
}

func (s *nativeRaftStorage) detachJoinedInspectorLocked() {
	// The factory can reuse the journal for offline redo. Detach only this
	// storage's joined worker. Its fault remains latched on the old engine.
	if s.scrub != nil && s.mvccJournal != nil && s.mvccJournal.inspection == s.scrub {
		select {
		case <-s.scrub.done:
			s.mvccJournal.inspection = nil
		default:
		}
	}
}

type diskState struct {
	VerifiedIdentity *WALIdentity
	Storage          *etcdraft.MemoryStorage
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
	logger := zap.NewNop()
	walDir := filepath.Join(cfg.DataDir, walDirName)
	snapDir := filepath.Join(cfg.DataDir, snapDirName)
	fsmSnapDir := filepath.Join(cfg.DataDir, fsmSnapDirName)
	marker, err := readExternalRestoreOrigin(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	if marker != nil && !wal.Exist(walDir) {
		return nil, errors.Wrap(ErrExternalSnapshotRestoreOrigin, "external restore requires its prepared WAL")
	}

	if err := prepareDataDirs(cfg.DataDir, snapDir, fsmSnapDir); err != nil {
		return nil, err
	}

	if wal.Exist(walDir) {
		return loadWalStateWithNamespace(logger, walDir, snapDir, fsmSnapDir, cfg.StateMachine, cfg)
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
	if err := recoverPipelineSnapshotBackups(snapDir); err != nil {
		return errors.Wrap(err, "recover interrupted snapshot normalization")
	}
	if err := cleanupStaleSnapshotSpools(dataDir); err != nil {
		return errors.Wrap(err, "cleanup stale snapshot spools")
	}
	// The receiver stages the spool in fsmSnapDir so FinalizeAsFSMFile
	// can publish it with a hard link. Sweep this directory too in case
	// a crash left an in-flight spool behind.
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
	entries, err := os.ReadDir(snapDir)
	if err != nil {
		return errors.WithStack(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), snapshotStagePrefix) {
			if err := os.RemoveAll(filepath.Join(snapDir, entry.Name())); err != nil {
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
		return bootstrapWalState(logger, walDir, snapDir, fsmSnapDir, cfg, peers)
	}
	if !cfg.Bootstrap {
		if cfg.NativeIdentity != nil {
			return nil, errors.Wrap(ErrWALIdentity, "protected join requires explicit native baseline")
		}
		return joinWalState(logger, walDir, snapDir, fsmSnapDir)
	}
	return bootstrapWalState(logger, walDir, snapDir, fsmSnapDir, cfg, peers)
}

func joinWalState(logger *zap.Logger, walDir, snapDir, fsmSnapDir string) (*diskState, error) {
	return persistBootState(logger, walDir, snapDir, fsmSnapDir, nil, persistedState{})
}

func bootstrapWalState(logger *zap.Logger, walDir, snapDir, fsmSnapDir string, cfg OpenConfig, peers []Peer) (*diskState, error) {
	fsm := cfg.StateMachine
	// Bootstrap snapshot always has index 1.
	const bootstrapIndex = uint64(1)
	if err := recordNamespaceConfiguration(fsm, bootstrapIndex, confStateForPeers(peers)); err != nil {
		return nil, errors.WithStack(err)
	}
	snapshot, err := fsm.Snapshot()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	capture := restartCapture{Snapshot: snapshot}
	crc32c, writeErr := writeFSMSnapshotFile(&capture, fsmSnapDir, bootstrapIndex)
	closeErr := snapshot.Close()
	if writeErr != nil {
		return nil, writeErr
	}
	if closeErr != nil {
		return nil, errors.WithStack(closeErr)
	}
	token := encodeSnapshotToken(bootstrapIndex, crc32c)
	boot := bootstrapStateForPeers(peers, token)
	capture.publish(fsmSnapDir, cfg.GroupID, &boot.Snapshot)
	return persistBootState(logger, walDir, snapDir, fsmSnapDir, fsm, boot, cfg.NativeIdentity)
}

// walRestoreState is constructed only by readWALRestoreState, which selects a
// WAL-valid snapshot and successfully reads the WAL from that exact boundary.
// Its unexported type carries that provenance into the origin-aware restorer.
type walRestoreState struct {
	groupID          uint64
	verifiedIdentity *WALIdentity
	snapshot         raftpb.Snapshot
	snapshotPeers    []Peer
	w                *wal.WAL
	hardState        raftpb.HardState
	entries          []raftpb.Entry
}

func readWALRestoreState(logger *zap.Logger, walDir, snapDir string, identity ...*WALIdentity) (*walRestoreState, error) {
	// Scope the repair retry tightly to WAL-only reads: both
	// loadPersistedSnapshot (scans WAL via wal.ValidSnapshotEntries)
	// and openAndReadWAL's ReadAll can surface io.ErrUnexpectedEOF
	// when the kernel OOM-killer SIGKILLed the process mid-WAL-write.
	// wal.Repair truncates the partial trailing record once and is
	// idempotent. FSM snapshot restore is kept out of this retry —
	// a truncated .fsm payload surfacing ErrUnexpectedEOF is a
	// different failure mode (the FSM snapshotter has its own
	// on-disk CRC footer) and wal.Repair does not address it;
	// running repair in that case would dirty a perfectly-good WAL.
	snapshotter := snap.New(logger, snapDir)
	snapshot, marker, err := loadPersistedSnapshotWithRepair(logger, walDir, snapshotter)
	if err != nil {
		return nil, err
	}

	snapshotPeers, err := readWALSnapshotPeers(marker, &snapshot)
	if err != nil {
		return nil, err
	}

	// Open the WAL before the skip-gate decision so we know the committed
	// replay target for metrics and raw-node initialization. The skip
	// gate requires the FSM index to be covered by the persisted snapshot
	// and committed WAL: Engine.Open seeds e.applied with the
	// FSM's durable applied index, rawNodeAppliedForOpen trims the RawNode
	// applied pointer when volatile/conf-change entries must replay, and
	// applyNormalCommitted drops data-mutating duplicates while applying
	// the remaining committed tail.
	w, hardState, entries, err := openAndReadWALWithRepair(logger, walDir, walSnapshotFor(snapshot), identity...)
	if err != nil {
		return nil, err
	}
	return &walRestoreState{snapshot: snapshot, snapshotPeers: snapshotPeers, w: w, hardState: hardState, entries: entries, verifiedIdentity: copyWALIdentity(identity)}, nil
}

func loadWalState(logger *zap.Logger, walDir, snapDir, fsmSnapDir string, fsm StateMachine, identity ...*WALIdentity) (*diskState, error) {
	return loadWalStateRecovery(logger, walDir, snapDir, fsmSnapDir, fsm, nil, nil, identity...)
}

func loadWalStateRecovery(logger *zap.Logger, walDir, snapDir, fsmSnapDir string, fsm StateMachine, obs raftengine.ColdStartObserver, verify NamespaceRecoveryVerifier, identity ...*WALIdentity) (*diskState, error) {
	return loadWalStateWithRecoveryJournal(logger, walDir, snapDir, fsmSnapDir, fsm, obs, verify, nil, nil, 0, identity...)
}

func loadWalStateWithRecoveryJournal(logger *zap.Logger, walDir, snapDir, fsmSnapDir string, fsm StateMachine,
	obs raftengine.ColdStartObserver, verify NamespaceRecoveryVerifier, journal *mvccWALJournal, receipt *mvccWALRecoveryReceipt, groupID uint64, identity ...*WALIdentity,
) (*diskState, error) {
	image, err := readNamespaceRecoveryImage(walDir, verify)
	if err != nil {
		return nil, err
	}
	selected, err := readWALRestoreState(logger, walDir, snapDir, identity...)
	if err != nil {
		return nil, err
	}
	selected.groupID = groupID
	committedReplayTarget := coldStartReplayTarget(selected.snapshot, selected.hardState)
	effectiveApplied, externalValidated, err := recoverWALSnapshot(logger, selected, image, walDir, fsmSnapDir, fsm, obs, verify, journal, receipt, committedReplayTarget)
	if err == nil {
		effectiveApplied, err = finalizeWALRecoveryPosition(selected, effectiveApplied, committedReplayTarget, snapDir, fsmSnapDir)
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

	storage, err := newMemoryStorage(persistedState{
		HardState: selected.hardState,
		Snapshot:  selected.snapshot,
		Entries:   selected.entries,
	})
	if err != nil {
		if closeErr := selected.w.Close(); closeErr != nil {
			logger.Warn("WAL close failed after storage init error",
				zap.String("dir", walDir),
				zap.Error(closeErr),
			)
		}
		return nil, err
	}

	return &diskState{
		Storage:                  storage,
		Persist:                  newNativeRaftStorage(logger, selected.w, snapDir),
		LocalSnap:                selected.snapshot,
		snapshotPeers:            selected.snapshotPeers,
		EffectiveApplied:         effectiveApplied,
		ExternalRestoreValidated: externalValidated,
		VerifiedIdentity:         copyWALIdentity([]*WALIdentity{selected.verifiedIdentity}),
	}, nil
}

func finalizeWALRecoveryPosition(selected *walRestoreState, applied, target uint64, snapDir, fsmSnapDir string) (uint64, error) {

	if applied > target {
		return 0, errors.WithStack(errors.Newf("FSM applied index %d is ahead of WAL commit %d", applied, target))
	}
	return applied, discardUncommittedSnapshotFiles(snapDir, fsmSnapDir, selected.hardState.GetCommit())
}

// A crash can leave a snapshot and its WAL marker on disk before HardState
// publishes the new commit. Remove its files while the old commit still
// identifies it as uncommitted. A later, unrelated commit must never make the
// abandoned marker eligible for replay.
func recoverWALSnapshot(logger *zap.Logger, selected *walRestoreState, image *baselineWALImage,
	walDir, fsmSnapDir string, fsm StateMachine, obs raftengine.ColdStartObserver,
	verify NamespaceRecoveryVerifier, journal *mvccWALJournal, receipt *mvccWALRecoveryReceipt, committedReplayTarget uint64,
) (uint64, bool, error) {
	effectiveApplied, handled, err := recoverVerifiedNamespace(selected, image, filepath.Dir(walDir), verify)
	externalValidated := false
	if err == nil && !handled {
		if journal != nil && journal.current.Binding != journal.certificate.binding {
			effectiveApplied, err = recoverSelectedMVCCSnapshot(fsm, selected, committedReplayTarget, fsmSnapDir, journal.current.Boundary)
		} else {
			effectiveApplied, externalValidated, err = restoreSnapshotWithOrigin(fsm, selected, committedReplayTarget, fsmSnapDir, obs, logger, receipt)
		}
	}
	return effectiveApplied, externalValidated, err
}

func discardUncommittedSnapshotFiles(snapDir, fsmSnapDir string, commit uint64) error {
	entries, err := os.ReadDir(snapDir)
	if err != nil {
		return errors.WithStack(err)
	}
	removed := false
	for _, name := range collectSnapNames(entries) {
		if parseSnapFileIndex(name) <= commit {
			continue
		}
		if err := purgeSnapPair(snapDir, fsmSnapDir, name); err != nil {
			return errors.Wrap(err, "discard uncommitted snapshot")
		}
		removed = true
	}
	if !removed {
		return nil
	}
	return errors.Join(syncDir(snapDir), syncDirIfExists(fsmSnapDir))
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
		index, err := restoreWithExternalOrigin(fsm, snapshot, dir, marker)
		return index, err == nil, err
	}
	if marker != nil {
		if err := validateNativeAfterExternalRestore(selected, marker, dir); err != nil {
			return 0, false, err
		}
	}
	if marker != nil {
		receipt = nil // External restore keeps its original validation path.
	}
	index, err := restoreAuthenticatedOrLegacySnapshot(fsm, selected, target, dir, obs, logger, receipt)
	return index, false, err
}

func restoreAuthenticatedOrLegacySnapshot(fsm StateMachine, selected *walRestoreState, target uint64, dir string,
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
	return restoreSnapshotState(fsm, snapshot, target, dir, selected.groupID, obs, logger)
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

// loadPersistedSnapshotWithRepair wraps loadPersistedSnapshot with one
// wal.Repair attempt on io.ErrUnexpectedEOF. The caller passes in a
// shared snapshotter so both the initial scan and the repair retry use the
// same instance.
func loadPersistedSnapshotWithRepair(logger *zap.Logger, walDir string, snapshotter *snap.Snapshotter) (raftpb.Snapshot, *walpb.Snapshot, error) {
	snapshot, marker, err := loadPersistedSnapshotMarker(logger, walDir, snapshotter)
	if err == nil || !errors.Is(err, io.ErrUnexpectedEOF) {
		return snapshot, marker, err
	}
	logger.Warn("WAL tail truncated during snapshot scan, repairing",
		zap.String("dir", walDir),
		zap.Error(err),
	)
	if !wal.Repair(logger, walDir) {
		return raftpb.Snapshot{}, nil, errors.Wrap(err, "WAL unrepairable")
	}
	snapshot, marker, err = loadPersistedSnapshotMarker(logger, walDir, snapshotter)
	if err != nil {
		return raftpb.Snapshot{}, nil, errors.Wrap(err, "WAL unrepairable after repair")
	}
	return snapshot, marker, nil
}

// openAndReadWALWithRepair wraps openAndReadWAL with one wal.Repair
// attempt on io.ErrUnexpectedEOF.
func openAndReadWALWithRepair(logger *zap.Logger, walDir string, walSnap walpb.Snapshot, identity ...*WALIdentity) (*wal.WAL, raftpb.HardState, []raftpb.Entry, error) {
	w, hs, ents, err := openAndReadWAL(logger, walDir, walSnap, identity...)
	if err == nil || !errors.Is(err, io.ErrUnexpectedEOF) {
		return w, hs, ents, err
	}
	logger.Warn("WAL tail truncated during ReadAll, repairing",
		zap.String("dir", walDir),
		zap.Error(err),
	)
	if !wal.Repair(logger, walDir) {
		return nil, raftpb.HardState{}, nil, errors.Wrap(err, "WAL unrepairable")
	}
	w, hs, ents, err = openAndReadWAL(logger, walDir, walSnap, identity...)
	if err != nil {
		return nil, raftpb.HardState{}, nil, errors.Wrap(err, "WAL unrepairable after repair")
	}
	return w, hs, ents, nil
}

// openAndReadWAL opens the WAL at walDir and runs ReadAll. io.ErrUnexpectedEOF
// and other errors propagate upward; the retry/repair is handled once at
// loadWalState so ValidSnapshotEntries and ReadAll share a single repair
// pass and the "WAL tail truncated" log is emitted at most once.
func openAndReadWAL(logger *zap.Logger, walDir string, walSnap walpb.Snapshot, identity ...*WALIdentity) (*wal.WAL, raftpb.HardState, []raftpb.Entry, error) {
	w, err := wal.Open(logger, walDir, &walSnap)
	if err != nil {
		return nil, raftpb.HardState{}, nil, errors.WithStack(err)
	}
	metadata, hardState, entries, err := w.ReadAll()
	if err == nil {
		err = verifyWALIdentity(metadata, copyWALIdentity(identity))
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

func loadPersistedSnapshot(logger *zap.Logger, walDir string, snapshotter *snap.Snapshotter) (raftpb.Snapshot, error) {
	snapshot, _, err := loadPersistedSnapshotMarker(logger, walDir, snapshotter)
	return snapshot, err
}

func loadPersistedSnapshotMarker(logger *zap.Logger, walDir string, snapshotter *snap.Snapshotter) (raftpb.Snapshot, *walpb.Snapshot, error) {
	walSnaps, err := wal.ValidSnapshotEntries(logger, walDir)
	if err != nil {
		return raftpb.Snapshot{}, nil, errors.WithStack(err)
	}
	loaded, err := snapshotter.LoadNewestAvailable(walSnaps)
	if errors.Is(err, snap.ErrNoSnapshot) {
		return raftpb.Snapshot{}, nil, nil
	}
	if err != nil {
		return raftpb.Snapshot{}, nil, errors.WithStack(err)
	}
	marker, err := matchingSnapshotMarker(loaded, walSnaps)
	if err != nil {
		return raftpb.Snapshot{}, nil, err
	}
	if marker == nil {
		return raftpb.Snapshot{}, nil, errors.New("selected Raft snapshot has no WAL marker")
	}
	return *loaded, marker, nil
}

func matchingSnapshotMarker(loaded *raftpb.Snapshot, walSnaps []*walpb.Snapshot) (*walpb.Snapshot, error) {
	meta := loaded.GetMetadata()
	for i := len(walSnaps) - 1; i >= 0; i-- {
		marker := walSnaps[i]
		if marker.GetIndex() == meta.GetIndex() && marker.GetTerm() == meta.GetTerm() {
			return marker, validateWALSnapshotAddressUpdates(marker, meta)
		}
	}
	return nil, nil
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
func restoreSnapshotState(fsm StateMachine, snapshot raftpb.Snapshot, replayTarget uint64, fsmSnapDir string, groupID uint64, obs raftengine.ColdStartObserver, logger *zap.Logger) (uint64, error) {
	if etcdraft.IsEmptySnap(&snapshot) || len(snapshot.Data) == 0 || fsm == nil {
		return 0, nil
	}
	if isSnapshotToken(snapshot.Data) {
		return restoreSnapshotStateFromToken(fsm, snapshot, replayTarget, fsmSnapDir, groupID, obs, logger)
	}
	// Legacy format: full FSM payload embedded in snapshot.Data.
	if err := restoreIndexedSnapshot(fsm, bytes.NewReader(snapshot.Data), snapshotIndex(&snapshot)); err != nil {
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
func restoreSnapshotStateFromToken(fsm StateMachine, snapshot raftpb.Snapshot, replayTarget uint64, fsmSnapDir string, groupID uint64, obs raftengine.ColdStartObserver, logger *zap.Logger) (uint64, error) {
	key, err := restartKey(groupID, &snapshot)
	if err != nil {
		return 0, err
	}
	tok := key.token
	decision, have := decideSkipOutcome(fsm, tok.Index, replayTarget)
	snapPath := fsmSnapPath(fsmSnapDir, tok.Index)
	if decision == coldStartSkip {
		if err := key.restoreHeader(fsm, fsmSnapDir, obs); err != nil {
			return 0, err
		}
		reportColdStart(obs, logger, decision, tok.Index, replayTarget, have)
		return have, nil
	}
	if err := openAndRestoreFSMSnapshot(fsm, snapPath, tok.CRC32C, tok.Index); err != nil {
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
	coldStartFallbackReadErr
)

func (d coldStartDecision) fallbackReason() string {
	switch d { //nolint:exhaustive // skip / execute return "" via default
	case coldStartFallbackNotReader:
		return "not_reader"
	case coldStartFallbackMissingMeta:
		return "missing_meta"
	case coldStartFallbackReadErr:
		return "read_err"
	default:
		return ""
	}
}

// decideSkipOutcome reads the FSM's durable applied index and
// classifies into one of the five outcomes. Returns (decision,
// haveIndex). haveIndex is meaningful only for skip / execute
// outcomes; the three fallback outcomes leave it at 0 because the
// store could not authoritatively report a value.
func decideSkipOutcome(fsm StateMachine, want, committed uint64) (coldStartDecision, uint64) {
	r, ok := fsm.(raftengine.AppliedIndexReader)
	if !ok {
		return coldStartFallbackNotReader, 0
	}
	have, present, err := r.LastAppliedIndex()
	switch {
	case err != nil:
		return coldStartFallbackReadErr, 0
	case !present:
		return coldStartFallbackMissingMeta, 0
	case have < want || have > committed:
		return coldStartExecute, have
	default:
		return coldStartSkip, have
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
func verifyFSMSnapshotPrefix(file io.ReaderAt, fileSize int64, snapPath string, tokenCRC uint32) (uint32, error) {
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
	if !etcdraft.IsEmptySnap(&state.Snapshot) && len(state.Snapshot.Data) > 0 {
		token, err := restoreAndOffloadLegacySnapshot(fsm, fsmSnapDir, state.Snapshot)
		if err != nil {
			return nil, err
		}
		state.Snapshot.Data = token
	}
	return persistBootState(logger, walDir, snapDir, fsmSnapDir, fsm, state)
}

// restoreAndOffloadLegacySnapshot restores the FSM from a legacy full-payload
// snapshot and, when fsmSnapDir is non-empty, eagerly converts the payload to
// the disk-offloaded EKVT token format so the WAL no longer carries GiB-scale
// blobs after the first startup following a HashiCorp → etcd migration.
// Returns the token bytes (or the original Data slice when fsmSnapDir is empty).
func restoreAndOffloadLegacySnapshot(fsm StateMachine, fsmSnapDir string, snap raftpb.Snapshot) ([]byte, error) {
	if err := fsm.Restore(bytes.NewReader(snap.Data)); err != nil {
		return nil, errors.WithStack(err)
	}
	if fsmSnapDir == "" {
		return snap.Data, nil
	}
	index := snap.GetMetadata().GetIndex()
	fsmSnap, err := fsm.Snapshot()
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
	persist := newNativeRaftStorage(logger, w, snapDir)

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
	if err := os.MkdirAll(filepath.Dir(walDir), defaultDirPerm); err != nil {
		return errors.WithStack(err)
	}
	if err := os.MkdirAll(snapDir, defaultDirPerm); err != nil {
		return errors.WithStack(err)
	}
	return nil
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

func persistReadyWithRoutes(persist etcdstorage.Storage, rd etcdraft.Ready, peers []Peer, routes []walVerifiedRoute) error {
	if !etcdraft.IsEmptySnap(rd.Snapshot) {
		if err := saveReadySnapshot(persist, rd.Snapshot, peers); err != nil {
			return errors.WithStack(err)
		}
	}
	if routes != nil {
		native, ok := nativeStorageFor(persist)
		if !ok {
			return errors.New("WAL verified routes require native storage")
		}
		return errors.WithStack(native.saveWithVerifiedRoutes(rd.HardState, rd.Entries, routes))
	}
	if !etcdraft.IsEmptyHardState(rd.HardState) || len(rd.Entries) > 0 {
		if err := persist.Save(rd.HardState, rd.Entries); err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}

func saveReadySnapshot(persist etcdstorage.Storage, snapshot *raftpb.Snapshot, peers []Peer) error {
	if len(peers) == 0 {
		return errors.WithStack(persist.SaveSnap(snapshot))
	}
	native, ok := nativeStorageFor(persist)
	if !ok {
		return errors.New("WAL snapshot peer inventory requires native storage")
	}
	return native.saveSnapshotWithPeers(snapshot, peers)
}

func persistLocalSnapshotPayload(storage *etcdraft.MemoryStorage, persist etcdstorage.Storage, applied uint64, payload []byte) (raftpb.Snapshot, error) {
	snapshot, err := buildLocalSnapshot(storage, applied, payload)
	if err != nil {
		return raftpb.Snapshot{}, err
	}
	return persistCapturedLocalSnapshot(persist, snapshot, func(snapshot *raftpb.Snapshot) error {
		return publishLocalSnapshot(storage, snapshot)
	})
}

type localSnapshotPublisher interface {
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
	return compactSnapshotLog(storage, index)
}

func compactSnapshotLog(storage localSnapshotPublisher, index uint64) error {
	if err := storage.Compact(index); err != nil && !errors.Is(err, etcdraft.ErrCompacted) {
		return errors.WithStack(err)
	}
	return nil
}

// defaultMaxSnapFiles is the number of .snap/.fsm file pairs to retain.
// etcd itself purges old snap files via fileutil.PurgeFile; the elastickv
// etcd engine must do this explicitly, coordinating with .fsm files.
const defaultMaxSnapFiles = 3

func buildLocalSnapshot(storage *etcdraft.MemoryStorage, applied uint64, payload []byte) (raftpb.Snapshot, error) {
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
