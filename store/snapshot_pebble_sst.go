package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/objstorage"
	"github.com/cockroachdb/pebble/v2/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/v2/sstable"
	"github.com/cockroachdb/pebble/v2/vfs"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
)

const (
	sstIngestSnapshotEnv           = "ELASTICKV_PEBBLE_SST_INGEST_SNAPSHOT"
	sstIngestSnapshotVersion       = 1
	sstIngestManifestMaxBytes      = 64 << 20
	sstIngestSnapshotDigestBytes   = sha256.Size
	sstIngestSnapshotFileNameWidth = 6
	sstIngestSnapshotMaxFiles      = 1 << 20
	defaultSSTIngestTargetFileSize = 64 << 20
	sstIngestFilePerm              = 0600
	pebbleRestoreLockFilePerm      = 0600
)

var pebbleSSTIngestSnapshotMagic = [8]byte{'E', 'K', 'V', 'S', 'S', 'T', 'I', '1'}

type pebbleSnapshotMetadata struct {
	LastCommitTS         uint64
	MinRetainedTS        uint64
	PendingMinRetainedTS uint64
	AppliedIndex         uint64
	AppliedIndexPresent  bool
}

type pebbleSSTIngestManifest struct {
	Version              int                       `json:"version"`
	LastCommitTS         uint64                    `json:"last_commit_ts"`
	MinRetainedTS        uint64                    `json:"min_retained_ts"`
	PendingMinRetainedTS uint64                    `json:"pending_min_retained_ts"`
	AppliedIndex         *uint64                   `json:"applied_index,omitempty"`
	EntryCount           uint64                    `json:"entry_count"`
	UncompressedBytes    uint64                    `json:"uncompressed_bytes"`
	TotalFileBytes       int64                     `json:"total_file_bytes"`
	Files                []pebbleSSTIngestFileMeta `json:"files"`
}

type pebbleSSTIngestFileMeta struct {
	Name     string `json:"name"`
	Size     int64  `json:"size"`
	SHA256   string `json:"sha256"`
	Smallest []byte `json:"smallest"`
	Largest  []byte `json:"largest"`
}

type pebbleSSTIngestSnapshot struct {
	parent             *pebbleParent
	newWritable        snapshotWritableConstructor
	checkpointDir      string
	checkpointPrefix   string
	fallback           *pebbleSnapshot
	metadata           pebbleSnapshotMetadata
	targetFileBytes    uint64
	disableCompression bool
	log                *slog.Logger
	once               sync.Once
	err                error
}

type pebbleSSTIngestBundle struct {
	dir          string
	prefix       string
	manifest     pebbleSSTIngestManifest
	manifestJSON []byte
}

type snapshotWritableConstructor func(vfs.File) objstorage.Writable

type pebbleSSTExporter struct {
	newWritable     snapshotWritableConstructor
	tableFormat     sstable.TableFormat
	dir             string
	manifest        pebbleSSTIngestManifest
	writer          *sstable.Writer
	currentPath     string
	currentName     string
	currentBytes    uint64
	smallest        []byte
	largest         []byte
	fileIndex       int
	targetFileBytes uint64
	compression     *sstable.CompressionProfile
}

func resolveSSTIngestSnapshots(raw string) bool {
	enabled, err := strconv.ParseBool(strings.TrimSpace(raw))
	return err == nil && enabled
}

func cleanupPebbleSnapshotArtifacts(dir string) error {
	clean := filepath.Clean(dir)
	parent := filepath.Dir(clean)
	base := filepath.Base(clean)
	// The caller holds both the store lifecycle lock and the opened DB.
	// Never sweep the recovery source if the live directory is missing.
	if _, err := statRestoreEntry(clean); err != nil {
		return errors.WithStack(err)
	}
	prefixes := []string{
		base + "-sst-checkpoint-",
		base + "-sst-ingest-",
		base + "-sst-receive-",
		base + "-restore-backup-",
		base + "-pebble-native-",
		base + "-native-v2-",
		base + "-snapshot-v2-",
		base + "-restore-reservation-",
		base + "-" + waitingMVCCFSMStage + "-",
	}
	for _, prefix := range prefixes {
		matches, err := siblingPathsWithPrefix(parent, prefix)
		if err != nil {
			return errors.WithStack(err)
		}
		for _, match := range matches {
			var err error
			if prefix == base+"-restore-backup-" {
				err = removeAcceptedRestoreBackup(clean, match)
			} else {
				err = removeSnapshotArtifact(match, prefix)
			}
			if err != nil {
				return errors.Wrapf(err, "remove stale snapshot artifact %s", match)
			}
		}
	}
	return removePebbleArtifact(restoreWorkDir(dir), restoreWorkName)
}

// lockPebbleRestoreDir serializes startup recovery with an active restore's
// directory exchange. The lock lives beside the DB so renaming the DB cannot
// change the lock inode. It must remain present across process restarts.
func lockPebbleRestoreDir(dir string) (*fileutil.LockedFile, error) {
	clean := filepath.Clean(dir)
	parent := filepath.Dir(clean)
	// #nosec G703 -- the configured Pebble directory is already the filesystem target of this store.
	if err := os.MkdirAll(parent, dirPerms); err != nil {
		return nil, errors.WithStack(err)
	}
	lock, err := fileutil.LockFile(filepath.Join(parent, filepath.Base(clean)+".restore.lock"), os.O_RDWR|os.O_CREATE, pebbleRestoreLockFilePerm)
	return lock, errors.WithStack(err)
}

func siblingPathsWithPrefix(parent, prefix string) ([]string, error) {
	entries, err := os.ReadDir(parent)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, errors.WithStack(err)
	}
	paths := make([]string, 0)
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), prefix) {
			paths = append(paths, filepath.Join(parent, entry.Name()))
		}
	}
	return paths, nil
}

func recoverPebbleRestoreBackup(dir string) error {
	clean := filepath.Clean(dir)
	backups, err := siblingPathsWithPrefix(filepath.Dir(clean), filepath.Base(clean)+"-restore-backup-")
	if err != nil {
		return errors.WithStack(err)
	}
	if len(backups) == 0 {
		return nil
	}
	_, statErr := statRestoreEntry(clean)
	if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
		return errors.WithStack(statErr)
	}
	live := statErr == nil
	backup, err := selectPebbleRecoveryBackup(clean, backups, live)
	if err != nil || backup == "" {
		return err
	}
	if err := recoverSelectedPebbleBackup(clean, backup, live); err != nil {
		return err
	}
	return syncRestoreDirectory(filepath.Dir(clean))
}

func recoverSelectedPebbleBackup(dir, backup string, live bool) error {
	owned, err := hasPebbleOwner(backup, restoreBackupIdentity(dir, backup))
	if err != nil {
		return err
	}
	if !owned {
		if live {
			return errors.New("unverified Pebble restore backup alongside live DB")
		}
		moved, err := hasPebbleOwner(backup, pebbleDBIdentity(dir))
		if err != nil || !moved {
			return errors.Join(err, errors.New("unverified Pebble restore backup"))
		}
	}
	if err := validatePebbleRestoreBackup(backup); err != nil {
		return err
	}
	if live {
		return finishRestoreRollback(dir, backup, os.Rename)
	}
	return errors.Wrapf(moveRestoreBackup(backup, filepath.Base(dir)), "recover Pebble restore backup %s", backup)
}

type pebbleBackupDecision uint8

const (
	ignorePebbleBackup pebbleBackupDecision = iota
	recoverPebbleBackup
	acceptedPebbleBackup
	emptyPebbleBackupReservation
)

func selectPebbleRecoveryBackup(dir string, backups []string, live bool) (string, error) {
	var candidates []string
	var needsLive bool
	for _, backup := range backups {
		decision, err := pebbleRecoveryCandidate(dir, backup, live)
		if err != nil {
			return "", err
		}
		switch decision {
		case ignorePebbleBackup:
		case acceptedPebbleBackup, emptyPebbleBackupReservation:
			needsLive = true
		case recoverPebbleBackup:
			candidates = append(candidates, backup)
		}
	}
	if len(candidates) > 1 {
		return "", errors.Errorf("cannot recover Pebble store with %d restore backups", len(candidates))
	}
	if len(candidates) == 1 {
		return candidates[0], nil
	}
	if needsLive && !live {
		return "", errors.New("Pebble restore backup without a live DB or pending predecessor")
	}
	return "", nil
}

// Existing unmarked backups and an openable live DB can represent a failed
// install by an older binary. Preserve both when neither proves the decision.
func pebbleRecoveryCandidate(dir, backup string, live bool) (pebbleBackupDecision, error) {
	// Store names may themselves contain the backup prefix.
	if restorePrimaryForBackup(backup) != dir {
		return ignorePebbleBackup, nil
	}
	info, err := statRestoreEntry(backup)
	if err != nil {
		return ignorePebbleBackup, errors.WithStack(err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return ignorePebbleBackup, errors.Errorf("symlinked Pebble restore backup %s", backup)
	}
	if !info.IsDir() {
		return ignorePebbleBackup, nil
	}
	owned, err := hasPebbleOwner(backup, restoreBackupIdentity(dir, backup))
	if err != nil {
		return ignorePebbleBackup, err
	}
	if owned {
		return classifyOwnedPebbleBackup(backup)
	}
	moved, err := hasPebbleOwner(backup, pebbleDBIdentity(dir))
	if err != nil {
		return ignorePebbleBackup, err
	}
	if moved {
		return recoverPebbleBackup, checkRestoreBackupClaim(backup)
	}
	return classifyUnownedPebbleBackup(backup, live)
}

func classifyOwnedPebbleBackup(backup string) (pebbleBackupDecision, error) {
	if err := checkRestoreBackupClaim(backup); err != nil {
		return ignorePebbleBackup, err
	}
	pending, err := restoreRollbackPending(backup)
	if err != nil || pending {
		return recoverPebbleBackup, err
	}
	return acceptedPebbleBackup, nil
}

func classifyUnownedPebbleBackup(backup string, live bool) (pebbleBackupDecision, error) {
	independent, err := hasPebbleOwner(backup, pebbleDBIdentity(backup))
	if err != nil || independent {
		return ignorePebbleBackup, err
	}
	if !live {
		// MkdirTemp reserves a backup name before the first rename. Only
		// a proven empty directory can be excluded without ownership evidence.
		f, err := os.OpenInRoot(backup, ".")
		if err != nil {
			return ignorePebbleBackup, errors.WithStack(err)
		}
		_, err = f.Readdirnames(1)
		closeErr := f.Close()
		if errors.Is(err, io.EOF) {
			return emptyPebbleBackupReservation, errors.WithStack(closeErr)
		}
		if err != nil || closeErr != nil {
			return ignorePebbleBackup, errors.Join(err, closeErr)
		}
		return recoverPebbleBackup, nil
	}
	description, err := pebble.Peek(backup, vfs.Default)
	if err != nil {
		return ignorePebbleBackup, errors.WithStack(err)
	}
	if description.Exists {
		return recoverPebbleBackup, nil
	}
	return ignorePebbleBackup, nil
}

func validatePebbleRestoreBackup(backup string) error {
	info, err := statRestoreEntry(backup)
	if err != nil || !info.IsDir() {
		return errors.Join(err, errors.Newf("invalid Pebble restore backup %s", backup))
	}
	description, err := pebble.Peek(backup, vfs.Default)
	if err != nil || !description.Exists {
		return errors.Join(err, errors.Newf("incomplete Pebble restore backup %s", backup))
	}
	return nil
}

func syncPebbleDirectory(path string) error {
	dir, err := atomicdir.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return errors.Wrapf(err, "open Pebble directory %s", path)
	}
	return errors.Wrapf(errors.Join(dir.Sync(), dir.Close()), "sync Pebble directory %s", path)
}

func syncRestoreDirectory(path string) error {
	dir, err := os.OpenInRoot(path, ".")
	if err != nil {
		return errors.WithStack(err)
	}
	return errors.Wrapf(errors.Join(dir.Sync(), dir.Close()), "sync restore directory %s", path)
}

// Move the prepared DB to the reserved sibling before directory exchange.
// Legacy restore stages remain owned by the predecessor until this rename.
func moveRaftSnapshotCandidate(live, candidate, exchange string) error {
	parent := filepath.Dir(live)
	if exchange != filepath.Join(parent, atomicdir.SnapshotGenerationSwapDir) {
		return errors.New("invalid Raft snapshot exchange path")
	}
	if filepath.Dir(candidate) == parent {
		return errors.Wrap(atomicdir.RenameSibling(candidate, exchange), "move Raft snapshot candidate")
	}
	work := restoreWorkDir(live)
	if filepath.Dir(candidate) != work {
		return errors.New("unexpected Raft snapshot candidate directory")
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return errors.WithStack(err)
	}
	defer root.Close()
	workName := filepath.Join(filepath.Base(live), restoreWorkName)
	stageName := filepath.Join(workName, filepath.Base(candidate))
	owned, err := hasPebbleOwnerAt(root, workName, restoreWorkName)
	if err != nil || !owned {
		return errors.Join(err, errors.New("unowned Raft snapshot restore workspace"))
	}
	owned, err = hasPebbleOwnerAt(root, stageName, restoreStageIdentity(candidate))
	if err != nil || !owned {
		return errors.Join(err, errors.New("unowned Raft snapshot candidate"))
	}
	if err := root.Rename(stageName, filepath.Base(exchange)); err != nil {
		return errors.WithStack(err)
	}
	// The caller syncs the destination parent before exchanging generations.
	return syncRestoreDirectory(work)
}

func (s *pebbleStore) newSSTIngestSnapshot() (Snapshot, error) {
	// Checkpoint must represent the exact state visible when the Raft run loop
	// calls Snapshot. Block compaction/restore and all commit paths while the
	// WAL is synced and Pebble copies it alongside stable checkpoint files.
	// applyMu comes before dbMu (see the lock ordering on pebbleStore): an
	// applier that holds applyMu across several dbMu sections, such as
	// ApplyRaftEntry, must never find this checkpoint holding dbMu while it
	// waits for applyMu.
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return nil, err
	}
	if s.keys != pebbleLegacyKeys {
		return s.newPebbleSnapshotLocked()
	}

	fallback := func(reason error) (Snapshot, error) {
		snap, err := s.newLegacyPebbleSnapshotLocked()
		if err != nil {
			return nil, err
		}
		if s.log != nil {
			s.log.Warn("falling back to legacy pebble snapshot stream", "error", reason)
		}
		return snap, nil
	}

	prefix := filepath.Base(s.dir) + "-sst-checkpoint-"
	checkpointDir, err := s.createSSTCheckpointLocked(prefix)
	if err != nil {
		return fallback(err)
	}

	pebbleSnap := s.db.NewSnapshot()
	metadata, err := readPebbleSnapshotMetadata(pebbleSnap)
	if err != nil {
		_ = pebbleSnap.Close()
		_ = removeSnapshotArtifact(filepath.Dir(checkpointDir), prefix)
		return nil, err
	}
	targetFileBytes := s.sstIngestTargetFileBytes
	if targetFileBytes == 0 {
		targetFileBytes = defaultSSTIngestTargetFileSize
	}
	if s.parent != nil {
		s.parent.refs.Add(1)
	}
	return &pebbleSSTIngestSnapshot{
		parent:           s.parent,
		newWritable:      objstorageprovider.NewFileWritable,
		checkpointDir:    checkpointDir,
		checkpointPrefix: prefix,
		fallback: &pebbleSnapshot{
			snapshot:     pebbleSnap,
			lastCommitTS: metadata.LastCommitTS,
		},
		metadata:           metadata,
		targetFileBytes:    targetFileBytes,
		disableCompression: s.cipher != nil,
		log:                s.log,
	}, nil
}

func (s *pebbleStore) createSSTCheckpointLocked(prefix string) (string, error) {
	// A checkpoint replays its copied WAL when opened for SST export. Forcing
	// a memtable flush here would stall the Raft owner on unrelated SST I/O.
	// Explicit LogData also rejects WAL-free stores, which need the legacy
	// in-memory snapshot rather than an incomplete WAL-based checkpoint.
	if err := s.db.LogData(nil, pebble.Sync); err != nil {
		return "", errors.Wrap(err, "sync pebble WAL before SST checkpoint")
	}
	artifact, err := newPebbleArtifact(filepath.Dir(s.dir), prefix)
	if err != nil {
		return "", err
	}
	checkpointDir := filepath.Join(artifact, "checkpoint")
	if err := s.db.Checkpoint(checkpointDir); err != nil {
		_ = removeSnapshotArtifact(artifact, prefix)
		return "", errors.Wrap(err, "create pebble SST checkpoint")
	}
	return checkpointDir, nil
}

func (s *pebbleStore) newLegacyPebbleSnapshotLocked() (*pebbleSnapshot, error) {
	snap := s.db.NewSnapshot()
	lastCommitTS, err := readPebbleSnapshotLastCommitTS(snap)
	if err != nil {
		_ = snap.Close()
		return nil, err
	}
	return &pebbleSnapshot{snapshot: snap, lastCommitTS: lastCommitTS}, nil
}

func readPebbleSnapshotMetadata(snapshot *pebble.Snapshot) (pebbleSnapshotMetadata, error) {
	return readPebbleMetadata(snapshot)
}

func readPebbleMetadata(src pebbleUint64Getter) (pebbleSnapshotMetadata, error) {
	lastCommitTS, err := readPebbleUint64(src, metaLastCommitTSBytes)
	if err != nil {
		return pebbleSnapshotMetadata{}, err
	}
	minRetainedTS, err := readPebbleUint64(src, metaMinRetainedTSBytes)
	if err != nil {
		return pebbleSnapshotMetadata{}, err
	}
	pendingMinRetainedTS, err := readPebbleUint64(src, metaPendingMinRetainedTSBytes)
	if err != nil {
		return pebbleSnapshotMetadata{}, err
	}
	appliedIndex, present, err := readPebbleUint64Present(src, metaAppliedIndexBytes)
	if err != nil {
		return pebbleSnapshotMetadata{}, err
	}
	return pebbleSnapshotMetadata{
		LastCommitTS:         lastCommitTS,
		MinRetainedTS:        minRetainedTS,
		PendingMinRetainedTS: pendingMinRetainedTS,
		AppliedIndex:         appliedIndex,
		AppliedIndexPresent:  present,
	}, nil
}

func readPebbleUint64Present(src pebbleUint64Getter, key []byte) (uint64, bool, error) {
	val, closer, err := src.Get(key)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return 0, false, nil
		}
		return 0, false, errors.WithStack(err)
	}
	defer func() { _ = closer.Close() }()
	if len(val) != timestampSize {
		return 0, false, errors.Errorf("snapshot applied index has %d bytes, expected %d", len(val), timestampSize)
	}
	return binary.LittleEndian.Uint64(val), true, nil
}

func (s *pebbleSSTIngestSnapshot) WriteTo(w io.Writer) (int64, error) {
	if s == nil || s.fallback == nil {
		return 0, errors.New("snapshot is not available")
	}
	bundle, err := buildPebbleSSTIngestBundle(s.checkpointDir, s.metadata, s.targetFileBytes, s.disableCompression, s.newWritable)
	if err != nil {
		if s.log != nil {
			s.log.Warn("failed to build SST ingest snapshot; using legacy stream", "error", err)
		}
		return s.fallback.WriteTo(w)
	}
	defer bundle.Close()
	return bundle.WriteTo(w)
}

func (s *pebbleSSTIngestSnapshot) Close() error {
	if s == nil {
		return nil
	}
	s.once.Do(func() {
		var errs []error
		if s.fallback != nil {
			errs = append(errs, s.fallback.Close())
			s.fallback = nil
		}
		if s.checkpointDir != "" {
			errs = append(errs, removeSnapshotArtifact(filepath.Dir(s.checkpointDir), s.checkpointPrefix))
			s.checkpointDir = ""
		}
		if s.parent != nil {
			errs = append(errs, s.parent.close())
		}
		s.err = errors.Join(errs...)
	})
	return errors.WithStack(s.err)
}

func buildPebbleSSTIngestBundle(checkpointDir string, metadata pebbleSnapshotMetadata, targetFileBytes uint64, disableCompression bool, newWritable snapshotWritableConstructor) (*pebbleSSTIngestBundle, error) {
	opts, cache := defaultPebbleOptionsWithCache(disableCompression)
	opts.ReadOnly = true
	db, err := pebble.Open(checkpointDir, opts)
	if err != nil {
		cache.Unref()
		return nil, errors.WithStack(err)
	}

	// Check after acquiring Pebble's read-only DB lock. An independent
	// writer may have finished between capture and export. In that case
	// WriteTo still has the capture-time snapshot for its stream fallback.
	claimed, err := independentPebbleClaim(checkpointDir)
	if err != nil || claimed {
		closeErr := db.Close()
		cache.Unref()
		return nil, errors.Join(err, closeErr, errors.New("cannot export independently claimed SST checkpoint"))
	}
	bundle, err := buildSnapshotSSTs(db, db.TableFormat(), checkpointDir, "sst-export-", metadata, targetFileBytes, disableCompression, newWritable)
	closeErr := db.Close()
	cache.Unref()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		_ = bundle.Close()
		return nil, errors.WithStack(closeErr)
	}
	return bundle, nil
}

type pebbleSnapshotIterSource interface {
	NewIter(*pebble.IterOptions) (*pebble.Iterator, error)
}

func buildSnapshotSSTs(src pebbleSnapshotIterSource, format sstable.TableFormat, parent, pattern string, metadata pebbleSnapshotMetadata, targetFileBytes uint64, disableCompression bool, newWritable snapshotWritableConstructor) (*pebbleSSTIngestBundle, error) {
	exportDir, err := newPebbleArtifact(parent, pattern)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	bundle := &pebbleSSTIngestBundle{dir: exportDir, prefix: pattern}
	manifest, err := exportPebbleSnapshotSSTs(src, format, exportDir, metadata, targetFileBytes, disableCompression, newWritable)
	if err != nil {
		_ = bundle.Close()
		return nil, errors.WithStack(err)
	}

	manifestJSON, err := json.Marshal(manifest)
	if err != nil {
		_ = bundle.Close()
		return nil, errors.WithStack(err)
	}
	if len(manifestJSON) > sstIngestManifestMaxBytes {
		_ = bundle.Close()
		return nil, errors.WithStack(errors.Newf("SST ingest manifest is too large: %d bytes", len(manifestJSON)))
	}
	bundle.manifest = manifest
	bundle.manifestJSON = manifestJSON
	return bundle, nil
}

func exportPebbleSnapshotSSTs(src pebbleSnapshotIterSource, format sstable.TableFormat, exportDir string, metadata pebbleSnapshotMetadata, targetFileBytes uint64, disableCompression bool, newWritable snapshotWritableConstructor) (pebbleSSTIngestManifest, error) {
	if targetFileBytes == 0 {
		targetFileBytes = defaultSSTIngestTargetFileSize
	}
	exporter := pebbleSSTExporter{
		newWritable:     newWritable,
		tableFormat:     format,
		dir:             exportDir,
		targetFileBytes: targetFileBytes,
		compression:     sstExportCompression(disableCompression),
		manifest: pebbleSSTIngestManifest{
			Version:              sstIngestSnapshotVersion,
			LastCommitTS:         metadata.LastCommitTS,
			MinRetainedTS:        metadata.MinRetainedTS,
			PendingMinRetainedTS: metadata.PendingMinRetainedTS,
		},
	}
	if metadata.AppliedIndexPresent {
		applied := metadata.AppliedIndex
		exporter.manifest.AppliedIndex = &applied
	}

	iter, err := src.NewIter(nil)
	if err != nil {
		return exporter.manifest, errors.WithStack(err)
	}
	defer iter.Close()

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if err := exporter.Add(key, snapshotRetentionValue(key, iter.Value())); err != nil {
			exporter.Abort()
			return exporter.manifest, err
		}
	}
	if err := iter.Error(); err != nil {
		exporter.Abort()
		return exporter.manifest, errors.WithStack(err)
	}
	if err := exporter.Finish(); err != nil {
		exporter.Abort()
		return exporter.manifest, err
	}
	return exporter.manifest, nil
}

func sstExportCompression(disable bool) *sstable.CompressionProfile {
	if disable {
		return sstable.NoCompression
	}
	return nil
}

func (e *pebbleSSTExporter) Add(key, value []byte) error {
	if e.writer == nil {
		if err := e.startFile(key); err != nil {
			return err
		}
	}
	if err := e.writer.Set(key, value); err != nil {
		return errors.WithStack(err)
	}
	e.largest = bytes.Clone(key)
	entryBytes := uint64(len(key)) + uint64(len(value))
	if e.manifest.EntryCount == math.MaxUint64 || math.MaxUint64-e.manifest.UncompressedBytes < entryBytes {
		return errors.New("SST ingest entry counters overflow uint64")
	}
	e.manifest.EntryCount++
	e.manifest.UncompressedBytes += entryBytes
	e.currentBytes += entryBytes
	// All rows remain in the SST; non-advertised versions only skip the
	// progress aggregate, matching native recovery's max-data scan.
	if !isPebbleOperationalKey(key) {
		userKey, commitTS := decodeKeyView(key)
		if !isNonAdvertisedMVCCKey(userKey) {
			e.manifest.LastCommitTS = max(e.manifest.LastCommitTS, commitTS)
		}
	}
	if e.currentBytes >= e.targetFileBytes {
		return e.finishFile()
	}
	return nil
}

func (e *pebbleSSTExporter) startFile(firstKey []byte) error {
	if e.fileIndex >= sstIngestSnapshotMaxFiles {
		return errors.New("SST ingest snapshot exceeds file-count limit")
	}
	e.currentName = fmt.Sprintf("%0*d.sst", sstIngestSnapshotFileNameWidth, e.fileIndex)
	e.currentPath = filepath.Join(e.dir, e.currentName)
	file, err := vfs.Default.Create(e.currentPath, vfs.WriteCategoryUnspecified)
	if err != nil {
		return errors.WithStack(err)
	}
	e.writer = sstable.NewWriter(e.newWritable(file), sstable.WriterOptions{
		Comparer:    pebble.DefaultComparer,
		TableFormat: e.tableFormat,
		Compression: e.compression,
	})
	e.currentBytes = 0
	e.smallest = bytes.Clone(firstKey)
	e.fileIndex++
	return nil
}

func (e *pebbleSSTExporter) finishFile() error {
	if e.writer == nil {
		return nil
	}
	writer := e.writer
	e.writer = nil // Close consumes the writer even when Finish fails.
	if err := writer.Close(); err != nil {
		return errors.WithStack(err)
	}
	fileMeta, err := inspectSSTIngestFile(e.currentPath, e.currentName, e.smallest, e.largest)
	if err != nil {
		return err
	}
	if math.MaxInt64-e.manifest.TotalFileBytes < fileMeta.Size {
		return errors.New("SST ingest total file size overflows int64")
	}
	e.manifest.Files = append(e.manifest.Files, fileMeta)
	e.manifest.TotalFileBytes += fileMeta.Size
	return nil
}

func (e *pebbleSSTExporter) Finish() error {
	return e.finishFile()
}

func (e *pebbleSSTExporter) Abort() {
	if e.writer != nil {
		_ = e.writer.Close()
		e.writer = nil
	}
}

func inspectSSTIngestFile(path, name string, smallest, largest []byte) (_ pebbleSSTIngestFileMeta, retErr error) {
	f, err := os.Open(path)
	if err != nil {
		return pebbleSSTIngestFileMeta{}, errors.WithStack(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			retErr = errors.Join(retErr, errors.WithStack(err))
		}
	}()
	h := sha256.New()
	size, err := io.Copy(h, f)
	if err != nil {
		return pebbleSSTIngestFileMeta{}, errors.WithStack(err)
	}
	return pebbleSSTIngestFileMeta{
		Name:     name,
		Size:     size,
		SHA256:   hex.EncodeToString(h.Sum(nil)),
		Smallest: bytes.Clone(smallest),
		Largest:  bytes.Clone(largest),
	}, nil
}

func (b *pebbleSSTIngestBundle) WriteTo(w io.Writer) (int64, error) {
	cw := &countingWriter{w: w}
	if _, err := cw.Write(pebbleSSTIngestSnapshotMagic[:]); err != nil {
		return cw.n, err
	}
	if err := binary.Write(cw, binary.BigEndian, int64(len(b.manifestJSON))); err != nil {
		return cw.n, errors.WithStack(err)
	}
	digest := sha256.Sum256(b.manifestJSON)
	if _, err := cw.Write(digest[:]); err != nil {
		return cw.n, err
	}
	if _, err := cw.Write(b.manifestJSON); err != nil {
		return cw.n, err
	}
	for _, file := range b.manifest.Files {
		if err := b.writeFileTo(cw, file); err != nil {
			return cw.n, err
		}
	}
	return cw.n, nil
}

func (b *pebbleSSTIngestBundle) writeFileTo(w io.Writer, fileMeta pebbleSSTIngestFileMeta) (retErr error) {
	f, err := os.Open(filepath.Join(b.dir, fileMeta.Name))
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			retErr = errors.Join(retErr, errors.WithStack(err))
		}
	}()
	written, err := io.Copy(w, f)
	if err != nil {
		return errors.WithStack(err)
	}
	if written != fileMeta.Size {
		return errors.WithStack(errors.Newf("SST ingest file %s changed while streaming", fileMeta.Name))
	}
	return nil
}

func (b *pebbleSSTIngestBundle) Close() error {
	if b == nil || b.dir == "" {
		return nil
	}
	err := removeSnapshotArtifact(b.dir, b.prefix)
	b.dir = ""
	return errors.WithStack(err)
}

func (s *pebbleStore) restorePebbleSSTIngestAtomic(r io.Reader, validate func(string) error, commit *snapshotRestoreCommit) error {
	manifest, err := readPebbleSSTIngestManifest(r)
	if err != nil {
		return err
	}
	stageDir, err := newRestoreStage(s.dir, "sst-receive-")
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() {
		if err := removeRestoreStage(stageDir); err != nil {
			s.log.Warn("failed to remove SST receive stage", "path", stageDir, "error", err)
		}
	}()

	paths, err := receiveSSTIngestFiles(r, stageDir, manifest)
	if err != nil {
		return err
	}
	metadata := metadataFromSSTIngestManifest(manifest)
	tmpDir, err := s.prepareSSTIngestRestoreDB(paths, metadata)
	if err != nil {
		return err
	}
	if err := validateRestoreTempDB(tmpDir, validate); err != nil {
		return err
	}
	external := commit != nil && commit.external
	if external {
		// External validation removes the source lineage's Raft watermark.
		// Ingest verified the original manifest before this rebasing step;
		// publication must verify its absence, not restore the source index.
		metadata.AppliedIndex = 0
		metadata.AppliedIndexPresent = false
	}
	return s.publishLegacySnapshotDB(tmpDir, &metadata, commit, external)
}

func (s *pebbleStore) prepareSSTIngestRestoreDB(paths []string, metadata pebbleSnapshotMetadata) (string, error) {
	tmpDir, err := newRestoreStage(s.dir, "sst-ingest-")
	if err != nil {
		return "", err
	}
	if err := ingestSSTSnapshotIntoTempDB(tmpDir, paths, metadata, s.cipher != nil); err != nil {
		_ = removeRestoreStage(tmpDir)
		return "", err
	}
	return tmpDir, nil
}

func readPebbleSSTIngestManifest(r io.Reader) (pebbleSSTIngestManifest, error) {
	manifestJSON, err := readPebbleSSTIngestManifestBytes(r)
	if err != nil {
		return pebbleSSTIngestManifest{}, err
	}
	manifest, err := decodePebbleSSTIngestManifest(manifestJSON)
	if err != nil {
		return pebbleSSTIngestManifest{}, err
	}
	if err := validateSSTIngestManifest(manifest); err != nil {
		return pebbleSSTIngestManifest{}, err
	}
	return manifest, nil
}

func readPebbleSSTIngestManifestBytes(r io.Reader) ([]byte, error) {
	var magic [8]byte
	if _, err := io.ReadFull(r, magic[:]); err != nil {
		return nil, errors.WithStack(err)
	}
	if !bytes.Equal(magic[:], pebbleSSTIngestSnapshotMagic[:]) {
		return nil, errors.New("invalid SST ingest snapshot magic header")
	}
	var manifestLen int64
	if err := binary.Read(r, binary.BigEndian, &manifestLen); err != nil {
		return nil, errors.WithStack(err)
	}
	if manifestLen <= 0 || manifestLen > sstIngestManifestMaxBytes {
		return nil, errors.WithStack(errors.Newf("invalid SST ingest manifest length: %d", manifestLen))
	}
	var expectedDigest [sstIngestSnapshotDigestBytes]byte
	if _, err := io.ReadFull(r, expectedDigest[:]); err != nil {
		return nil, errors.WithStack(err)
	}
	manifestJSON := make([]byte, manifestLen)
	if _, err := io.ReadFull(r, manifestJSON); err != nil {
		return nil, errors.WithStack(err)
	}
	actualDigest := sha256.Sum256(manifestJSON)
	if actualDigest != expectedDigest {
		return nil, errors.New("SST ingest manifest SHA-256 mismatch")
	}
	return manifestJSON, nil
}

func decodePebbleSSTIngestManifest(manifestJSON []byte) (pebbleSSTIngestManifest, error) {
	var manifest pebbleSSTIngestManifest
	decoder := json.NewDecoder(bytes.NewReader(manifestJSON))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&manifest); err != nil {
		return pebbleSSTIngestManifest{}, errors.WithStack(err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return pebbleSSTIngestManifest{}, errors.New("SST ingest manifest contains trailing JSON")
	}
	return manifest, nil
}

func validateSSTIngestManifest(manifest pebbleSSTIngestManifest) error {
	if manifest.Version != sstIngestSnapshotVersion {
		return errors.WithStack(errors.Newf("unsupported SST ingest snapshot version: %d", manifest.Version))
	}
	if len(manifest.Files) > sstIngestSnapshotMaxFiles {
		return errors.WithStack(errors.Newf("SST ingest snapshot has too many files: %d", len(manifest.Files)))
	}
	var total int64
	var previousLargest []byte
	for i, file := range manifest.Files {
		if err := validateSSTIngestFileMeta(file, i, previousLargest); err != nil {
			return err
		}
		if math.MaxInt64-total < file.Size {
			return errors.New("SST ingest total size overflows int64")
		}
		total += file.Size
		previousLargest = file.Largest
	}
	if total != manifest.TotalFileBytes {
		return errors.WithStack(errors.Newf("SST ingest total size mismatch: manifest=%d files=%d", manifest.TotalFileBytes, total))
	}
	return nil
}

func validateSSTIngestFileMeta(file pebbleSSTIngestFileMeta, index int, previousLargest []byte) error {
	expectedName := fmt.Sprintf("%0*d.sst", sstIngestSnapshotFileNameWidth, index)
	if file.Name != expectedName {
		return errors.WithStack(errors.Newf("invalid SST ingest file name %q", file.Name))
	}
	if file.Size <= 0 {
		return errors.WithStack(errors.Newf("invalid SST ingest file size for %s: %d", file.Name, file.Size))
	}
	if len(file.Smallest) == 0 || len(file.Largest) == 0 || bytes.Compare(file.Smallest, file.Largest) > 0 {
		return errors.WithStack(errors.Newf("invalid SST ingest key bounds for %s", file.Name))
	}
	if index > 0 && bytes.Compare(previousLargest, file.Smallest) >= 0 {
		return errors.WithStack(errors.Newf("overlapping SST ingest key bounds at %s", file.Name))
	}
	digest, err := hex.DecodeString(file.SHA256)
	if err != nil || len(digest) != sha256.Size {
		return errors.WithStack(errors.Newf("invalid SST ingest SHA-256 for %s", file.Name))
	}
	return nil
}

func receiveSSTIngestFiles(r io.Reader, stageDir string, manifest pebbleSSTIngestManifest) ([]string, error) {
	paths := make([]string, 0, len(manifest.Files))
	for _, fileMeta := range manifest.Files {
		path, err := receiveSSTIngestFile(r, stageDir, fileMeta)
		if err != nil {
			return nil, err
		}
		paths = append(paths, path)
	}
	var trailing [1]byte
	if _, err := io.ReadFull(r, trailing[:]); err == nil {
		return nil, errors.New("SST ingest snapshot contains trailing bytes")
	} else if !errors.Is(err, io.EOF) {
		return nil, errors.WithStack(err)
	}
	return paths, nil
}

func receiveSSTIngestFile(r io.Reader, stageDir string, fileMeta pebbleSSTIngestFileMeta) (_ string, retErr error) {
	path := filepath.Join(stageDir, fileMeta.Name)
	root, err := os.OpenRoot(stageDir)
	if err != nil {
		return "", errors.WithStack(err)
	}
	defer root.Close()
	file, err := root.OpenFile(fileMeta.Name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, sstIngestFilePerm)
	if err != nil {
		return "", errors.WithStack(err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			retErr = errors.Join(retErr, errors.WithStack(err))
		}
	}()
	h := sha256.New()
	written, err := io.CopyN(io.MultiWriter(file, h), r, fileMeta.Size)
	if err != nil {
		return "", errors.Wrapf(err, "receive SST ingest file %s", fileMeta.Name)
	}
	if err := file.Sync(); err != nil {
		return "", errors.WithStack(err)
	}
	if written != fileMeta.Size || hex.EncodeToString(h.Sum(nil)) != fileMeta.SHA256 {
		return "", errors.WithStack(errors.Newf("SST ingest file integrity mismatch: %s", fileMeta.Name))
	}
	return path, nil
}

func metadataFromSSTIngestManifest(manifest pebbleSSTIngestManifest) pebbleSnapshotMetadata {
	metadata := pebbleSnapshotMetadata{
		LastCommitTS:         manifest.LastCommitTS,
		MinRetainedTS:        manifest.MinRetainedTS,
		PendingMinRetainedTS: manifest.PendingMinRetainedTS,
	}
	if manifest.AppliedIndex != nil {
		metadata.AppliedIndex = *manifest.AppliedIndex
		metadata.AppliedIndexPresent = true
	}
	return metadata
}

func ingestSSTSnapshotIntoTempDB(tmpDir string, paths []string, metadata pebbleSnapshotMetadata, disableCompression bool) error {
	opts, cache := defaultPebbleOptionsWithCache(disableCompression)
	db, err := pebble.Open(tmpDir, opts)
	if err != nil {
		cache.Unref()
		return errors.WithStack(err)
	}
	defer cache.Unref()
	cleanup := func(err error) error {
		_ = db.Close()
		return err
	}
	if len(paths) > 0 {
		if err := db.Ingest(context.Background(), paths); err != nil {
			return cleanup(errors.Wrap(err, "ingest snapshot SST files"))
		}
	}
	if err := writePebbleSnapshotMetadata(db, metadata); err != nil {
		return cleanup(err)
	}
	if err := verifyPebbleSnapshotMetadata(db, metadata); err != nil {
		return cleanup(err)
	}
	return errors.WithStack(db.Close())
}

func writePebbleSnapshotMetadata(db *pebble.DB, metadata pebbleSnapshotMetadata) error {
	batch := db.NewBatch()
	defer batch.Close()
	if err := setPebbleUint64InBatch(batch, metaLastCommitTSBytes, metadata.LastCommitTS); err != nil {
		return err
	}
	if err := setPebbleUint64InBatch(batch, metaMinRetainedTSBytes, metadata.MinRetainedTS); err != nil {
		return err
	}
	if err := setPebbleUint64InBatch(batch, metaPendingMinRetainedTSBytes, metadata.PendingMinRetainedTS); err != nil {
		return err
	}
	// The ingested rows carry the applied marker. Leave it intact so
	// verifyPebbleSnapshotMetadata compares independent values.
	return errors.WithStack(batch.Commit(pebble.Sync))
}

func verifyPebbleSnapshotMetadata(db pebbleUint64Getter, expected pebbleSnapshotMetadata) error {
	actual, err := readPebbleMetadata(db)
	if err != nil {
		return err
	}
	if actual != expected {
		return errors.New("SST ingest snapshot metadata verification failed")
	}
	return nil
}
