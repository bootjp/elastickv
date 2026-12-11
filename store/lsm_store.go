package store

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"hash"
	"hash/crc32"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
)

const (
	timestampSize   = 8
	valueHeaderSize = 9 // 1 byte flags + 8 bytes expireAt
	// First-byte (flags) layout per design §4.1:
	//   bit 0      tombstone
	//   bits 1-2   encryption_state (0b00 cleartext, 0b01 encrypted, 0b10/0b11 reserved)
	//   bit 3      local version adoption epoch follows expireAt
	//   bits 4-7   reserved (must be zero)
	encStateMask                    byte = 0b0000_0110
	encStateShift                        = 1
	tombstoneMask                   byte = 0b0000_0001
	encStateCleartext               byte = 0b00
	encStateEncrypted               byte = 0b01
	encStateReservedMask            byte = 0b1111_0000 // bits 4-7 must stay zero
	snapshotBatchCountLimit              = 1000
	snapshotBatchByteLimit               = 8 << 20 // 8 MiB; balances restore write amplification vs peak memory usage
	compactionDeleteBatchCountLimit      = 128
	compactionDeleteBatchByteLimit       = 1 << 20
	dirPerms                             = 0755
	storeLifecycleLockPerms              = 0o600
	storeLifecycleLockDir                = ".elastickv-store-locks"
	metaLastCommitTS                     = "_meta_last_commit_ts"
	metaMinRetainedTS                    = "_meta_min_retained_ts"
	metaPendingMinRetainedTS             = "_meta_pending_min_retained_ts"
	// metaAppliedIndex is the durable raft-applied index meta key.
	// Bundled atomically with each raft-Apply pebble.Batch (see
	// applyMutationsRaftAt / deletePrefixAtRaftAt) and pinned to
	// snap.Metadata.Index by SetDurableAppliedIndex at every snapshot
	// persist site. See
	// docs/design/2026_06_02_implemented_idempotent_snapshot_restore.md §3.
	metaAppliedIndex = "_meta_applied_index"
	spoolBufSize     = 32 * 1024 // buffer size for streaming I/O during restore

	// maxPebbleEncodedKeySize is the limit for encoded Pebble on-disk keys,
	// which are the user key concatenated with the 8-byte inverted timestamp.
	// Using maxSnapshotStoredKeySize+timestampSize avoids rejecting logical keys
	// that fit maxSnapshotKeySize but gain a bounded internal envelope before the
	// timestamp suffix is appended.
	maxPebbleEncodedKeySize = maxSnapshotStoredKeySize + timestampSize

	// defaultPebbleCacheBytes is the fallback process-wide Pebble block-cache
	// capacity when the node's effective memory budget cannot be discovered.
	// Pebble's built-in EnsureDefaults() supplies only 8 MiB, which is far too
	// small for our workloads: production observed a block-cache hit rate of
	// 0.003% (1.8B misses vs 58k hits) because the working set evicted faster
	// than it filled. Operators can set ELASTICKV_PEBBLE_CACHE_MB to override
	// the percentage-based default with an absolute capacity.
	defaultPebbleCacheBytes int64 = 256 << 20

	// pebbleCacheMBEnv is the env var operators use to override the
	// process-wide Pebble block-cache capacity. Units are MiB, integer only.
	// Malformed or out-of-range values fall through to percentage sizing.
	pebbleCacheMBEnv = "ELASTICKV_PEBBLE_CACHE_MB"

	// pebbleCachePercentEnv controls the percentage (1..90) of the node's
	// hard memory capacity reserved for the shared cache when no absolute MiB
	// override is set. Linux uses the smallest positive cgroup ancestor limit
	// or physical-memory size; GOMEMLIMIT remains a Go heap soft limit.
	pebbleCachePercentEnv = "ELASTICKV_PEBBLE_CACHE_PERCENT"

	defaultPebbleCachePercent = 25
	pebbleCachePercentMin     = 1
	pebbleCachePercentMax     = 90
	percentScale              = 100

	// pebbleCacheMBMin / pebbleCacheMBMax define the accepted range for the
	// env override. Values below the 8 MiB floor or above the 64 GiB ceiling
	// are rejected and fall back to the default; the ceiling guards against
	// typos ("65536" instead of "6553").
	pebbleCacheMBMin = 8
	pebbleCacheMBMax = 65536

	// mebibyteShift converts MiB to bytes via x << mebibyteShift. Named to
	// avoid a magic-number lint violation on the shift amount.
	mebibyteShift = 20

	// fsmSyncModeEnv selects the Pebble WriteOptions used on the
	// raft-apply FSM commit path (ApplyMutationsRaft / DeletePrefixAtRaft).
	// Direct (non-raft) callers of ApplyMutations / DeletePrefixAt are
	// unaffected by this knob and always use pebble.Sync. Values:
	//
	//   "sync"    (default) — b.Commit(pebble.Sync); every committed raft
	//                         entry triggers an fsync on the Pebble WAL.
	//                         Strongest local durability; slowest.
	//   "nosync"            — b.Commit(pebble.NoSync); the Pebble WAL
	//                         still records the write, but is not fsynced.
	//                         Durability still holds because the raft WAL
	//                         (etcd/raft) fsyncs the committed entry
	//                         upstream, and on restart the raft log is
	//                         replayed from the last FSM-snapshot index;
	//                         any apply that did not reach Pebble's
	//                         fsync'd region is re-applied.
	//
	// The default is "sync" so production behaviour is unchanged without
	// an explicit opt-in. See docs/fsm_sync_mode.md (or the PR body) for
	// the full durability argument.
	fsmSyncModeEnv = "ELASTICKV_FSM_SYNC_MODE"

	// fsmSyncModeSync / fsmSyncModeNoSync are the accepted values for
	// fsmSyncModeEnv. Any other value falls back to the default.
	fsmSyncModeSync   = "sync"
	fsmSyncModeNoSync = "nosync"

	// conflictCheckSmallLinearAdvanceLimit bounds the number of physical Pebble
	// keys we scan with Next before falling back to SeekGE during small batched
	// OCC checks.
	conflictCheckSmallLinearAdvanceLimit = 64

	// conflictCheckLargeLinearAdvanceLimit stays intentionally small: large
	// replay batches often touch sparse key ranges, where broad Next scans burn
	// CPU before the server starts listening. Fallback seeks are bounded to the
	// target key range with SeekGEWithLimit.
	conflictCheckLargeLinearAdvanceLimit = 16
	conflictCheckLargeBatchThreshold     = 1024
)

// pebbleCacheBytes is the effective process-wide Pebble block-cache capacity,
// resolved once at process start. Exposed as a package variable so tests can
// swap it via setSmallPebbleCacheForTest; production code treats it as
// read-only after init().
var pebbleCacheBytes = defaultPebbleCacheBytes

var (
	processPebbleCacheMu    sync.Mutex
	processPebbleCache      *pebble.Cache
	processPebbleCacheBytes int64
)

func init() {
	pebbleCacheBytes = resolvePebbleCacheBytes(
		os.Getenv(pebbleCacheMBEnv),
		os.Getenv(pebbleCachePercentEnv),
		effectiveMemoryBudgetBytes(),
	)
}

// resolveFSMApplyWriteOpts parses an ELASTICKV_FSM_SYNC_MODE value and
// returns both the *pebble.WriteOptions used on the FSM commit path and
// the canonical label name. Case is normalised. Empty, malformed, or
// unrecognised values fall back to the default ("sync").
//
// Exported via package-internal calls only; tests use it directly.
func resolveFSMApplyWriteOpts(envVal string) (*pebble.WriteOptions, string) {
	switch strings.ToLower(strings.TrimSpace(envVal)) {
	case fsmSyncModeNoSync:
		return pebble.NoSync, fsmSyncModeNoSync
	case "", fsmSyncModeSync:
		return pebble.Sync, fsmSyncModeSync
	default:
		return pebble.Sync, fsmSyncModeSync
	}
}

// resolvePebbleCacheBytes resolves the process-wide cache capacity. A valid
// absolute MiB override wins. Otherwise the configured percentage (25% by
// default) is applied to the node's effective memory budget. Malformed or
// out-of-range settings fall back to the percentage default, and an unknown
// memory budget falls back to defaultPebbleCacheBytes.
func resolvePebbleCacheBytes(mbEnvVal, percentEnvVal string, memoryBudgetBytes int64) int64 {
	if absoluteBytes := resolvePebbleCacheAbsoluteBytes(mbEnvVal); absoluteBytes > 0 {
		return absoluteBytes
	}

	if memoryBudgetBytes <= 0 {
		return defaultPebbleCacheBytes
	}

	cacheBytes := memoryBudgetBytes / percentScale * int64(resolvePebbleCachePercent(percentEnvVal))
	minimumBytes := int64(pebbleCacheMBMin) << mebibyteShift
	if cacheBytes < minimumBytes {
		return minimumBytes
	}
	return cacheBytes
}

func resolvePebbleCacheAbsoluteBytes(envVal string) int64 {
	mb, err := strconv.Atoi(envVal)
	if envVal == "" || err != nil || mb < pebbleCacheMBMin || mb > pebbleCacheMBMax {
		return 0
	}
	return int64(mb) << mebibyteShift
}

func resolvePebbleCachePercent(envVal string) int {
	configured, err := strconv.Atoi(envVal)
	if envVal == "" || err != nil || configured < pebbleCachePercentMin || configured > pebbleCachePercentMax {
		return defaultPebbleCachePercent
	}
	return configured
}

var metaLastCommitTSBytes = []byte(metaLastCommitTS)

var localAuxiliaryMVCCPrefixes = [][]byte{
	[]byte("!s3|chunkblob|"),
}
var metaMinRetainedTSBytes = []byte(metaMinRetainedTS)
var metaPendingMinRetainedTSBytes = []byte(metaPendingMinRetainedTS)
var metaAppliedIndexBytes = []byte(metaAppliedIndex)

// pebbleStore implements MVCCStore using CockroachDB's Pebble LSM tree.
//
// Lock ordering (must always be acquired in this order to avoid deadlocks):
//
//  1. maintenanceMu – serialises Compact/Restore/Close.
//  2. applyMu       – serialises every applier from its conflict check to
//     its batch commit so two appliers cannot both pass checkConflicts and
//     then both commit: applyMutationsWithOpts, deletePrefixesAtWithOpts,
//     importVersionsWithOpts, PromoteVersions, SetDurableAppliedIndex's
//     read-modify-write monotonic guard (PR #915 round-3, so the
//     snapshot-persist checkpoint cannot rewind metaAppliedIndex below a
//     concurrent per-Apply value), the SST checkpoint, and ApplyRaftEntry,
//     which holds it across a whole batched Raft entry. It is taken BEFORE
//     dbMu so an applier that holds it across several dbMu sections never
//     waits for dbMu behind a writer that is itself waiting for applyMu
//     (the inverted order deadlocked ApplyRaftEntry against
//     newSSTIngestSnapshot; found in review).
//  3. dbMu          – guards the s.db pointer; held as a write-lock while the
//     DB is being swapped (Restore/Close) or checkpointed, and as a
//     read-lock by every operation that accesses s.db.
//  4. mtx           – guards the in-memory metadata fields
//     (lastCommitTS, minRetainedTS, pendingMinRetainedTS, migrationReadinessCache).
type pebbleStore struct {
	versionRetirement       versionRetirementState
	db                      *pebble.DB
	cache                   *pebble.Cache // owns one ref; Unref on Close / reopen.
	dbMu                    sync.RWMutex  // guards s.db pointer – see lock ordering above
	ownedSnapshotPins       atomic.Int64  // capture holds dbMu.RLock; replacement checks under dbMu.Lock
	log                     *slog.Logger
	lastCommitTS            uint64
	minRetainedTS           uint64
	pendingMinRetainedTS    uint64
	migrationReadinessCache []TargetStagedReadinessState
	migrationAdmission      migrationServingAdmissionIndex
	mtx                     sync.RWMutex
	applyMu                 sync.Mutex // serializes ApplyMutations: conflict check → commit
	maintenanceMu           sync.Mutex
	dir                     string // addressed through parent throughout the open
	parent                  *pebbleParent
	renameRestoreDir        func(string, string) error
	syncRestoreDir          func(string) error
	markRollback            func(string) error
	restoreFence            error                // Writers hold dbMu and mtx. Readers hold either.
	lifecycleLock           *fileutil.LockedFile // protects restore recovery and sibling artifacts across DB swaps
	// sstIngestSnapshots enables the cluster-wide opt-in snapshot format
	// implemented in snapshot_pebble_sst.go. Receivers always understand the
	// format; senders keep the legacy stream by default for rolling-upgrade
	// compatibility with older binaries.
	sstIngestSnapshots       bool
	sstIngestTargetFileBytes uint64
	// writeConflicts tracks per-(kind, key_prefix) OCC conflict counts
	// detected inside ApplyMutations. Polled by the monitoring
	// WriteConflictCollector; not part of the authoritative OCC path.
	writeConflicts *writeConflictCounter
	// fsmApplyWriteOpts is the Pebble WriteOptions value applied on the
	// raft-apply FSM commit path (ApplyMutationsRaft / DeletePrefixAtRaft).
	// Resolved once from ELASTICKV_FSM_SYNC_MODE in NewPebbleStore and
	// then treated as read-only for the store's lifetime. The default is
	// pebble.Sync; operators may opt into pebble.NoSync when the raft
	// WAL's durability is considered sufficient. Direct (non-raft)
	// callers of ApplyMutations / DeletePrefixAt use pebble.Sync
	// unconditionally and are never affected by this field.
	fsmApplyWriteOpts *pebble.WriteOptions
	// fsmApplySyncModeLabel is the human-readable label corresponding
	// to fsmApplyWriteOpts ("sync" or "nosync"). Kept alongside the
	// write-options pointer so monitoring (elastickv_fsm_apply_sync_mode)
	// and log lines stay in sync with the resolved mode.
	fsmApplySyncModeLabel string
	// cipher / nonceFactory / activeStorageKeyID drive the §4.1
	// storage envelope. nil cipher = cleartext-only legacy behaviour;
	// see WithEncryption. Once wired, cipher and nonceFactory MUST
	// outlive the store (the keystore behind cipher is itself
	// copy-on-write so rotation does not break this invariant).
	cipher             *encryption.Cipher
	nonceFactory       NonceFactory
	activeStorageKeyID ActiveStorageKeyID
	// storageEnvelopeActive is the Stage 6D-5 cutover gate (design
	// doc §6.2). When wired, every write path that would otherwise
	// emit a §4.1 envelope first consults this closure and falls
	// back to cleartext when it returns false. A nil closure
	// preserves the pre-6D-5 behaviour where activeStorageKeyID
	// alone decides the encrypt/cleartext split — the legacy test
	// fixtures depend on that posture and the 6D-6 production wiring
	// in main.go is what flips the gate on.
	storageEnvelopeActive StorageEnvelopeActive
	// storageEnvelopeV2Active is the rolling-upgrade reader-capability
	// gate for compressed V2 envelopes. Production keeps it false until
	// every voter and learner advertises V2 support. A nil closure keeps
	// the pre-gate embedded/test behavior.
	storageEnvelopeV2Active StorageEnvelopeV2Active
	// storageRegistered is the Stage 7a-2 §4.1 registration gate. When
	// wired, the DIRECT write path (PutAt / ExpireAt / ApplyMutations)
	// refuses to emit an encrypted envelope — returning
	// ErrWriterNotRegistered — until this process load's writer
	// registration has committed for the active storage DEK. The
	// FSM-apply path (ApplyMutationsRaft) never consults it: replicated
	// apply must stay deterministic and may legitimately run before this
	// node's own registration entry commits (design §1). A nil closure
	// preserves the pre-7a-2 posture (no direct-path gating); the
	// production main.go wiring threads cache.Registered in.
	storageRegistered StorageRegistered
	// encryptionObserver receives the §9.2 envelope telemetry: one
	// call per emitted envelope and one per decrypt-path failure. A
	// nil observer (the default, and what an embedded/test store
	// carries) costs a nil check on the write path and nothing else.
	// It is metrics-only — no decision anywhere reads it back — so a
	// dropped observation can never change stored bytes or apply
	// determinism.
	encryptionObserver EncryptionObserver
}

// Ensure pebbleStore implements MVCCStore and RetentionController.
var _ MVCCStore = (*pebbleStore)(nil)
var _ RetentionController = (*pebbleStore)(nil)

// PebbleStoreOption configures the PebbleStore.
type PebbleStoreOption func(*pebbleStore)

// WithPebbleLogger sets a custom logger.
func WithPebbleLogger(l *slog.Logger) PebbleStoreOption {
	return func(s *pebbleStore) {
		s.log = l
	}
}

// WithSSTIngestSnapshots controls whether Snapshot emits the SST-ingest
// format. It is primarily useful for tests and embedded callers; production
// resolves ELASTICKV_PEBBLE_SST_INGEST_SNAPSHOT at store construction time.
func WithSSTIngestSnapshots(enabled bool) PebbleStoreOption {
	return func(s *pebbleStore) {
		s.sstIngestSnapshots = enabled
	}
}

// defaultPebbleOptionsWithCache returns the standard Pebble options used
// throughout the store (including restores) to ensure consistent behaviour
// between a freshly opened and a restored/swapped-in database, along with
// the store-owned *pebble.Cache reference.
//
// FormatMajorVersion is pinned to ratchet v1-era DBs above pebble v2's
// FormatMinSupported (FormatFlushableIngest) before the v2 upgrade lands.
//
// The returned options carry a process-wide shared block cache sized from
// pebbleCacheBytes. The process holds one base reference; each call adds one
// store/open reference and returns it to the caller. The caller MUST Unref the
// returned cache after the DB is closed (or after pebble.Open fails), matching
// the lifetime rules used by NewPebbleStore, Restore, and temp restore DBs.
func defaultPebbleOptionsWithCache(disableCompression bool) (*pebble.Options, *pebble.Cache) {
	cache := processPebbleCacheRef()
	opts := &pebble.Options{
		FS:                 vfs.Default,
		FormatMajorVersion: pebble.FormatVirtualSSTables,
		Cache:              cache,
	}
	// Enable automatic compactions and apply all other Pebble defaults.
	// EnsureDefaults leaves Cache alone because we already set it.
	opts.EnsureDefaults()
	if disableCompression {
		// Storage-envelope payloads are compressed before encryption. The
		// resulting ciphertext is high entropy, so Pebble block compression
		// only burns CPU and cannot recover additional space.
		opts.ApplyCompressionSettings(func() pebble.DBCompressionSettings {
			return pebble.DBCompressionNone
		})
	}
	return opts, cache
}

func processPebbleCacheRef() *pebble.Cache {
	processPebbleCacheMu.Lock()
	defer processPebbleCacheMu.Unlock()

	if processPebbleCache == nil || processPebbleCacheBytes != pebbleCacheBytes {
		old := processPebbleCache
		processPebbleCache = pebble.NewCache(pebbleCacheBytes)
		processPebbleCacheBytes = pebbleCacheBytes
		if old != nil {
			old.Unref()
		}
	}
	processPebbleCache.Ref()
	return processPebbleCache
}

// NewPebbleStore creates a new Pebble-backed MVCC store.
func NewPebbleStore(dir string, opts ...PebbleStoreOption) (MVCCStore, error) {
	owner, err := AcquirePebbleLifecycle(dir)
	if err != nil {
		return nil, err
	}
	return owner.Open(opts...)
}

// PebbleLifecycle owns the canonical sibling lock during single-threaded
// startup. Open consumes it, including on error.
type PebbleLifecycle struct {
	dir               string // accessed through parent
	parent            *pebbleParent
	lock              *fileutil.LockedFile
	missingLinkTarget bool
}

func AcquirePebbleLifecycle(dir string) (*PebbleLifecycle, error) {
	// Restore renames the live directory itself. Resolve a directory symlink
	// before choosing either the restore destination or its sibling lock.
	dir, missingLinkTarget, err := resolvePebbleLifecycleDir(dir)
	if err != nil {
		return nil, err
	}
	parent, err := pinPebbleParent(filepath.Dir(dir))
	if err != nil {
		return nil, err
	}
	pinnedDir := filepath.Join(parent.path, filepath.Base(dir))
	lock, err := lockPebbleStoreLifecycle(pinnedDir, filepath.Dir(dir))
	if err != nil {
		return nil, errors.Join(err, parent.close())
	}
	return &PebbleLifecycle{dir: pinnedDir, parent: parent, lock: lock, missingLinkTarget: missingLinkTarget}, nil
}

func resolvePebbleLifecycleDir(dir string) (string, bool, error) {
	dir, err := physicalPebblePath(dir, true)
	if err != nil {
		return "", false, err
	}
	seen := make(map[string]bool)
	for {
		info, err := os.Lstat(dir)
		if os.IsNotExist(err) {
			return dir, len(seen) != 0, nil
		}
		if err == nil && info.Mode()&os.ModeSymlink == 0 {
			return dir, false, nil
		}
		if err != nil {
			return "", false, errors.WithStack(err)
		}
		if seen[dir] {
			return "", false, errors.Errorf("Pebble store symlink cycle at %q", dir)
		}
		seen[dir] = true
		dir, err = pebbleLifecycleLinkTarget(dir)
		if err != nil {
			return "", false, err
		}
	}
}

func pebbleLifecycleLinkTarget(dir string) (string, error) {
	target, err := os.Readlink(dir)
	if err != nil {
		return "", errors.WithStack(err)
	}
	if !filepath.IsAbs(target) {
		target = filepath.Dir(dir) + string(os.PathSeparator) + target
	}
	return physicalPebblePath(target, false)
}

// Pin all parent symlinks before choosing the sibling lock and restore names.
// Resolve the parent independently because the final name can be in a rename gap.
func physicalPebblePath(path string, createParent bool) (string, error) {
	if path == "" {
		path = "."
	}
	path = strings.TrimRight(path, string(os.PathSeparator))
	if path == "" {
		return string(os.PathSeparator), nil
	}
	parent, name := filepath.Split(path)
	if parent == "" {
		parent = "."
	}
	if createParent {
		if err := os.MkdirAll(parent, dirPerms); err != nil {
			return "", errors.WithStack(err)
		}
	}
	parent, err := filepath.EvalSymlinks(parent)
	if err != nil {
		return "", errors.WithStack(err)
	}
	parent, err = filepath.Abs(parent)
	if err != nil {
		return "", errors.WithStack(err)
	}
	return filepath.Join(parent, name), nil
}

func (p *PebbleLifecycle) Close() error {
	if p.lock == nil {
		return nil
	}
	lock := p.lock
	p.lock = nil
	return errors.Join(lock.Close(), p.parent.close())
}

// RecoverExisting recovers the rename gap before a caller inspects existing
// state. A pending install must have an existing DB or a unique recovery DB.
func (p *PebbleLifecycle) RecoverExisting(required bool) (bool, error) {
	required = required || p.missingLinkTarget
	if p.lock == nil {
		return false, errors.New("Pebble lifecycle already consumed")
	}
	if err := recoverPebbleRestoreBackup(p.dir); err != nil {
		return false, err
	}
	description, err := pebble.Peek(p.dir, vfs.Default)
	if !required && os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	if required && !description.Exists {
		return false, errors.New("restore requires an existing Pebble database or backup")
	}
	if required {
		// Stabilize an earlier ambiguous recovery rename before another swap.
		return true, syncRestoreDirectory(filepath.Dir(p.dir))
	}
	return description.Exists, nil
}

func (p *PebbleLifecycle) Open(opts ...PebbleStoreOption) (_ MVCCStore, retErr error) {
	lock, dir := p.lock, p.dir
	if lock == nil {
		return nil, errors.New("Pebble lifecycle already consumed")
	}
	p.lock = nil
	fsmOpts, fsmLabel := resolveFSMApplyWriteOpts(os.Getenv(fsmSyncModeEnv))
	s := &pebbleStore{
		dir:              dir,
		parent:           p.parent,
		lifecycleLock:    lock,
		markRollback:     markRestoreRollback,
		renameRestoreDir: os.Rename,
		syncRestoreDir:   syncRestoreDirectory,
		log: slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			Level: slog.LevelWarn,
		})),
		writeConflicts:           newWriteConflictCounter(),
		fsmApplyWriteOpts:        fsmOpts,
		fsmApplySyncModeLabel:    fsmLabel,
		sstIngestSnapshots:       resolveSSTIngestSnapshots(os.Getenv(sstIngestSnapshotEnv)),
		sstIngestTargetFileBytes: defaultSSTIngestTargetFileSize,
	}
	for _, opt := range opts {
		opt(s)
	}
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, s.closeStoreDB(), lock.Close(), s.parent.close())
		}
	}()
	if err := recoverPebbleRestoreBackup(dir); err != nil {
		return nil, err
	}
	// A previous owner may have closed after a rollback rename whose parent
	// sync failed. Stabilize the canonical name before enabling writes.
	if err := syncRestoreDirectory(filepath.Dir(dir)); err != nil {
		return nil, err
	}
	if p.missingLinkTarget {
		// Pebble.Open can create the directory even with ErrorIfNotExists.
		if _, err := os.Lstat(dir); err != nil {
			return nil, errors.WithStack(err)
		}
	}

	pebbleOpts, cache := defaultPebbleOptionsWithCache(s.cipher != nil)
	pebbleOpts.ErrorIfNotExists = p.missingLinkTarget
	pebbleOpts.FS = pebbleLockFS{pebbleOpts.FS}
	db, err := pebble.Open(dir, pebbleOpts)
	if err != nil {
		cache.Unref()
		return nil, errors.WithStack(err)
	}
	s.db = db
	s.cache = cache
	if err := s.loadOpenedStoreState(dir); err != nil {
		return nil, err
	}
	return s, nil
}

// InspectRecovery reads existing durable rows before write wiring is enabled.
// The callback borrows a read-only DB, while the sibling lock remains held
// across its close and the subsequent transfer into Open.
func (p *PebbleLifecycle) InspectRecovery(inspect func(MVCCStore) error) (retErr error) {
	if p.lock == nil {
		return errors.New("Pebble lifecycle already consumed")
	}
	opts, cache := defaultPebbleOptionsWithCache(false)
	defer cache.Unref()
	opts.ReadOnly = true
	opts.FS = pebbleLockFS{opts.FS}
	db, err := pebble.Open(p.dir, opts)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { retErr = errors.Join(retErr, db.Close()) }()
	return inspect(&pebbleStore{dir: p.dir, db: db})
}

func (s *pebbleStore) loadOpenedStoreState(dir string) error {
	// Initialize lastCommitTS from the persisted meta key, then validate it
	// against data versions. Older stores and crash windows can have missing or
	// stale metadata while MVCC versions remain present; using the lower meta
	// watermark for OCC would skip conflict scans incorrectly.
	maxTS, err := s.findMaxCommitTS()
	if err != nil {
		return err
	}
	minRetainedTS, err := s.findMinRetainedTS()
	if err != nil {
		return err
	}
	pendingMinRetainedTS, err := s.findPendingMinRetainedTS()
	if err != nil {
		return err
	}
	readinessStates, err := s.loadMigrationServingMetadata()
	if err != nil {
		return err
	}
	if err := s.loadVersionRetirements(); err != nil {
		return err
	}
	s.lastCommitTS = maxTS
	s.minRetainedTS = minRetainedTS
	s.pendingMinRetainedTS = pendingMinRetainedTS
	s.migrationReadinessCache = readinessStates
	// A backup is only stale after the live directory has opened and its
	// metadata has been read successfully. Before this point it is the recovery
	// source for a process crash between the two restore renames.
	// Keep the logical store identity across a rename gap, including recovery
	// performed by the native owner before a replacement store is opened.
	if err := ensurePebbleDBIdentity(dir, dir); err != nil {
		return err
	}
	if err := cleanupPebbleSnapshotArtifacts(dir); err != nil {
		return err
	}

	return nil
}

func pebbleLifecycleLockPath(dir string) string {
	return filepath.Join(filepath.Dir(dir), storeLifecycleLockDir, filepath.Base(dir))
}

func lockPebbleStoreLifecycle(dir, resolvedParent string) (*fileutil.LockedFile, error) {
	if filepath.Base(dir) == "checkpoint" && strings.Contains(filepath.Base(resolvedParent), "-sst-checkpoint-") {
		return claimCheckpointChild(dir)
	}
	primary := restorePrimaryForBackup(dir)
	if primary != "" || snapshotArtifactName(dir) {
		guard, err := lockSnapshotNamespace(dir)
		if err != nil {
			return nil, err
		}
		defer guard.Close()
	}
	if primary != "" {
		owned, err := isRestorePredecessor(primary, dir)
		if err != nil || owned {
			return nil, errors.Join(err, errors.New("refusing independent open of Pebble restore predecessor"))
		}
	}
	return tryPebbleLifecycleLock(dir)
}

func claimCheckpointChild(dir string) (*fileutil.LockedFile, error) {
	guard, err := lockCheckpointCollector(filepath.Dir(dir))
	if err != nil {
		return nil, err
	}
	defer guard.Close()
	lock, err := tryPebbleLifecycleLock(dir)
	if err != nil {
		return nil, err
	}
	// The child itself may disappear in its own restore rename gap.
	// Persist the independent claim outside that swappable directory.
	if err := syncRestoreDirectory(filepath.Dir(pebbleLifecycleLockPath(dir))); err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	if err := syncRestoreDirectory(filepath.Dir(dir)); err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	return lock, nil
}

func tryPebbleLifecycleLock(dir string) (*fileutil.LockedFile, error) {
	// Never unlink this file. A concurrent opener must lock the same inode.
	path := pebbleLifecycleLockPath(dir)
	if err := os.MkdirAll(filepath.Dir(path), dirPerms); err != nil {
		return nil, errors.WithStack(err)
	}
	lock, err := fileutil.TryLockFile(path, os.O_RDWR|os.O_CREATE, storeLifecycleLockPerms)
	return lock, errors.Wrap(err, "lock Pebble store lifecycle")
}

// Key encoding: UserKey + Separator(0x00) + Timestamp(BigEndian, BitInverted)
// We use 0x00 as separator. UserKey must not contain 0x00 ideally, or we need escaping.
// For this implementation, we assume keys can contain anything, so we might need a safer encoding scheme.
// A common approach is: LengthPrefixedKey + Timestamp.
// Let's use: UserKey + 0x00 + ^Timestamp (8 bytes).
// Note: If UserKey contains 0x00, it might confuse logic if we scan blindly.
// Better: Encode key length or ensure a terminator.
// Since the instruction is "implement LSM Store", we'll stick to a simple encoding:
// Key ++ TS. But we need to separate Key from TS during iteration.
// We will use a fixed-length suffix for TS (8 bytes).
// Key = [UserKeyBytes] [8-byte Inverted Timestamp]

func encodeKey(key []byte, ts uint64) []byte {
	k := make([]byte, encodedKeyLen(key))
	fillEncodedKey(k, key, ts)
	return k
}

func appendEncodedKey(dst []byte, key []byte, ts uint64) []byte {
	needed := encodedKeyLen(key)
	if cap(dst) < needed {
		dst = make([]byte, needed)
	} else {
		dst = dst[:needed]
	}
	fillEncodedKey(dst, key, ts)
	return dst
}

func encodedKeyLen(key []byte) int {
	return len(key) + timestampSize
}

func fillEncodedKey(dst []byte, key []byte, ts uint64) {
	copy(dst, key)
	// Invert TS for descending order (newer first)
	binary.BigEndian.PutUint64(dst[len(key):], ^ts)
}

// keyUpperBound returns the smallest key that is strictly greater than all
// encoded keys with the given userKey prefix (i.e. the next lexicographic
// prefix after key). Returns nil when the key consists entirely of 0xFF bytes
// (no finite upper bound exists). This is used as the UpperBound in Pebble
// IterOptions to tightly confine iteration to a single user key.
func keyUpperBound(key []byte) []byte {
	upper := make([]byte, len(key))
	copy(upper, key)
	for i := len(upper) - 1; i >= 0; i-- {
		upper[i]++
		if upper[i] != 0 {
			return upper[:i+1]
		}
	}
	return nil // key is all 0xFF; no finite upper bound
}

func appendKeyUpperBound(dst []byte, key []byte) []byte {
	if cap(dst) < len(key) {
		dst = make([]byte, len(key))
	} else {
		dst = dst[:len(key)]
	}
	copy(dst, key)
	for i := len(dst) - 1; i >= 0; i-- {
		dst[i]++
		if dst[i] != 0 {
			return dst[:i+1]
		}
	}
	return nil
}

func decodeKey(k []byte) ([]byte, uint64) {
	if len(k) < timestampSize {
		return nil, 0
	}
	keyLen := len(k) - timestampSize
	key := make([]byte, keyLen)
	copy(key, k[:keyLen])
	invTs := binary.BigEndian.Uint64(k[keyLen:])
	return key, ^invTs
}

// decodeKeyView returns the user-key portion of k as a slice into k (no
// allocation) together with the decoded timestamp. Returns nil, 0 if k is too
// short to hold a timestamp suffix.
func decodeKeyView(k []byte) ([]byte, uint64) {
	if len(k) < timestampSize {
		return nil, 0
	}
	keyLen := len(k) - timestampSize
	invTs := binary.BigEndian.Uint64(k[keyLen:])
	return k[:keyLen], ^invTs
}

// Value encoding: fixed binary header
//
//	byte 0: bit 0 tombstone | bits 1-2 encryption_state | bits 3-7 reserved
//	bytes 1-8: ExpireAt (LittleEndian uint64)
//	bytes 9..: body — either raw plaintext (encState=0b00) or the §4.1
//	           authenticated envelope bytes (encState=0b01). Reserved
//	           encryption_state values (0b10, 0b11) are rejected at decode
//	           per design §7.1.
//
// The Pebble key (`encodeKey(user_key, commit_ts)`) is signed into the
// envelope's AAD so a cut-and-paste / version-substitution attack
// rejects on Decrypt; see §4.1 case 2/3.
type storedValue struct {
	Value         []byte
	Tombstone     bool
	EncState      byte // 0b00 cleartext, 0b01 encrypted; reserved values rejected at decode
	ExpireAt      uint64
	AdoptionEpoch uint64
}

// ErrEncryptedValueReservedState indicates decodeValue saw an
// encryption_state value (0b10 or 0b11) that the current build does
// not know how to interpret. Per design §7.1, this is a fail-closed
// trip-wire so an old binary cannot silently treat a future-version
// encrypted entry as cleartext bytes.
var ErrEncryptedValueReservedState = errors.New("store: value header carries reserved encryption_state; binary too old to read this entry")

func encodeValue(val []byte, tombstone bool, expireAt uint64, encState byte) []byte {
	// Format: [flags(1)] [ExpireAt(8)] [Body(...)]
	buf := make([]byte, encodedValueLen(len(val)))
	fillEncodedValue(buf, val, tombstone, expireAt, encState)
	return buf
}

func encodedValueLen(valueLen int) int {
	return valueHeaderSize + valueLen
}

func fillEncodedValue(dst []byte, val []byte, tombstone bool, expireAt uint64, encState byte) {
	writeValueHeaderBytes(dst, tombstone, expireAt, encState)
	copy(dst[valueHeaderSize:], val)
}

// writeValueHeaderBytes writes only the 9-byte value-header (flags +
// expireAt) into dst[0:valueHeaderSize]. Extracted from fillEncodedValue
// so the encryption path (encryption_glue.go) can reproduce the
// header bytes for AAD without having a body slice in hand: the AAD
// must bind tombstone, encryption_state, and expireAt so a disk
// attacker cannot flip those fields to force a silent
// ErrKeyNotFound / expired read on an encrypted record.
func writeValueHeaderBytes(dst []byte, tombstone bool, expireAt uint64, encState byte) {
	var flags byte
	if tombstone {
		flags |= tombstoneMask
	}
	flags |= (encState << encStateShift) & encStateMask
	dst[0] = flags
	binary.LittleEndian.PutUint64(dst[1:], expireAt)
}

func decodeValue(data []byte) (storedValue, error) {
	value, err := decodeValueView(data)
	if err != nil {
		return storedValue{}, err
	}
	value.Value = bytes.Clone(value.Value)
	return value, nil
}

func decodeValueView(data []byte) (storedValue, error) {
	tombstone, expireAt, encState, err := decodeValueHeader(data)
	if err != nil {
		return storedValue{}, err
	}
	adoptionEpoch, err := decodeValueAdoptionEpoch(data)
	if err != nil {
		return storedValue{}, err
	}
	return storedValue{
		Value:         data[versionValueHeaderSize(adoptionEpoch):],
		Tombstone:     tombstone,
		EncState:      encState,
		ExpireAt:      expireAt,
		AdoptionEpoch: adoptionEpoch,
	}, nil
}

func decodeValueHeader(data []byte) (bool, uint64, byte, error) {
	if len(data) < valueHeaderSize {
		return false, 0, 0, errors.New("invalid value length")
	}
	flags := data[0]
	if flags&encStateReservedMask != 0 {
		return false, 0, 0, errors.Wrapf(ErrEncryptedValueReservedState,
			"value header byte = %#08b", flags)
	}
	encState := (flags & encStateMask) >> encStateShift
	if encState != encStateCleartext && encState != encStateEncrypted {
		return false, 0, 0, errors.Wrapf(ErrEncryptedValueReservedState,
			"encryption_state=%#x is reserved", encState)
	}
	if _, err := decodeValueAdoptionEpoch(data); err != nil {
		return false, 0, 0, err
	}
	return flags&tombstoneMask != 0, binary.LittleEndian.Uint64(data[1:]), encState, nil
}

type pebbleUint64Getter interface {
	Get(key []byte) ([]byte, io.Closer, error)
}

func readPebbleUint64(src pebbleUint64Getter, key []byte) (uint64, error) {
	val, closer, err := src.Get(key)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return 0, nil
		}
		return 0, errors.WithStack(err)
	}
	defer func() { _ = closer.Close() }()
	if len(val) < timestampSize {
		return 0, nil
	}
	return binary.LittleEndian.Uint64(val), nil
}

func writePebbleUint64(db *pebble.DB, key []byte, value uint64, opts *pebble.WriteOptions) error {
	var buf [timestampSize]byte
	binary.LittleEndian.PutUint64(buf[:], value)
	return errors.WithStack(db.Set(key, buf[:], opts))
}

// writeTempDBMetadata writes restore metadata atomically in a single synced
// batch so every field is either fully durable or fully absent after a crash.
// This is critical for restore paths that swap a temporary Pebble directory
// into place: losing lastCommitTS could allow future commits to reuse
// timestamps, violating monotonic ordering.
func writeTempDBMetadata(db *pebble.DB, meta streamingMVCCRestoreMetadata) error {
	batch := db.NewBatch()
	defer func() { _ = batch.Close() }()

	var buf [timestampSize]byte
	binary.LittleEndian.PutUint64(buf[:], meta.lastCommitTS)
	if err := batch.Set(metaLastCommitTSBytes, buf[:], nil); err != nil {
		return errors.WithStack(err)
	}
	binary.LittleEndian.PutUint64(buf[:], meta.minRetainedTS)
	if err := batch.Set(metaMinRetainedTSBytes, buf[:], nil); err != nil {
		return errors.WithStack(err)
	}
	if err := batch.Set(migrationAckMetaKeyBytes, encodeMigrationImportAcks(meta.migrationAcks), nil); err != nil {
		return errors.WithStack(err)
	}
	if err := batch.Set(migrationHLCFloorMetaKeyBytes, encodeMigrationHLCFloors(meta.migrationHLCFloors), nil); err != nil {
		return errors.WithStack(err)
	}
	if err := batch.Set(migrationPromoteMetaKeyBytes, encodeMigrationPromotionStates(meta.migrationPromotions), nil); err != nil {
		return errors.WithStack(err)
	}
	if err := batch.Set(migrationRetiredMetaKeyBytes, encodeMigrationRetiredJobs(meta.migrationRetired), nil); err != nil {
		return errors.WithStack(err)
	}
	if err := stageSnapshotServingMetadata(batch, meta); err != nil {
		return err
	}
	if err := stageSnapshotRaftControl(batch, meta.raftControl, meta.controlAppliedIndex); err != nil {
		return err
	}
	return errors.WithStack(batch.Commit(pebble.Sync))
}

func isPebbleMetaKey(rawKey []byte) bool {
	return IsRaftControlMetadataKey(rawKey) || bytes.Equal(rawKey, metaLastCommitTSBytes) ||
		bytes.Equal(rawKey, metaMinRetainedTSBytes) ||
		bytes.Equal(rawKey, metaPendingMinRetainedTSBytes) ||
		bytes.Equal(rawKey, metaAppliedIndexBytes) ||
		bytes.Equal(rawKey, encryptionCheckpointKey) ||
		isMigrationMetadataKey(rawKey) ||
		isPebbleWriterRegistryKey(rawKey)
}

func isPebbleWriterRegistryKey(rawKey []byte) bool {
	if !couldBePebbleWriterRegistryKey(rawKey) {
		return false
	}
	_, _, err := encryption.DecodeRegistryKey(rawKey)
	return err == nil
}

func couldBePebbleWriterRegistryKey(rawKey []byte) bool {
	const writerRegistrySuffixSize = 4 + 1 + 2
	prefix := encryption.WriterRegistryPrefix
	return len(rawKey) == len(prefix)+writerRegistrySuffixSize &&
		bytes.HasPrefix(rawKey, prefix) &&
		rawKey[len(prefix)+4] == '|'
}

var errMVCCMetadataKeyCollision = errors.New("store: mvcc encoded key collides with reserved pebble metadata key")

func encodePebbleUserVersionKey(key []byte, commitTS uint64) ([]byte, error) {
	if err := validateOrdinaryControlKey(key); err != nil {
		return nil, err
	}
	encoded := encodeKey(key, commitTS)
	if isPebbleMetaKey(encoded) {
		return nil, errors.WithStack(errMVCCMetadataKeyCollision)
	}
	return encoded, nil
}

func isPebbleOperationalKey(rawKey []byte) bool {
	return isPebbleMetaKey(rawKey)
}

func skipPebbleMetadataForward(iter *pebble.Iterator) bool {
	for iter.Valid() && isPebbleMetaKey(iter.Key()) {
		if IsRaftControlMetadataKey(iter.Key()) {
			iter.SeekGE(keyUpperBound([]byte(RaftControlMetadataPrefix)))
		} else {
			iter.Next()
		}
	}
	return iter.Valid()
}

func skipPebbleMetadataReverse(iter *pebble.Iterator) bool {
	for iter.Valid() && isPebbleMetaKey(iter.Key()) {
		if IsRaftControlMetadataKey(iter.Key()) {
			iter.SeekLT([]byte(RaftControlMetadataPrefix))
		} else {
			iter.Prev()
		}
	}
	return iter.Valid()
}

// IsPebbleOperationalKey reports whether rawKey, as it appears in a native
// Pebble snapshot stream, is one of the store's reserved metadata keys
// (`_meta_last_commit_ts`, the retention and applied-index markers, the
// migration records, the encryption writer registry) rather than an MVCC
// version. It is the live side of the classifier that
// internal/backup/snapshot_reader.go mirrors for the offline decoder,
// which must not link this package; the mirror's tests call it to pin the
// two sides against each other.
func IsPebbleOperationalKey(rawKey []byte) bool {
	return isPebbleOperationalKey(rawKey)
}

func (s *pebbleStore) findMaxCommitTS() (uint64, error) {
	metaTS, err := readPebbleUint64(s.db, metaLastCommitTSBytes)
	if err != nil {
		return 0, err
	}
	dataTS, err := s.findMaxDataCommitTS()
	if err != nil {
		return 0, err
	}
	if dataTS <= metaTS {
		return metaTS, nil
	}
	if err := writePebbleUint64(s.db, metaLastCommitTSBytes, dataTS, pebble.Sync); err != nil {
		return 0, err
	}
	return dataTS, nil
}

func (s *pebbleStore) findMaxDataCommitTS() (uint64, error) {
	iter, err := s.db.NewIter(&pebble.IterOptions{})
	if err != nil {
		return 0, errors.WithStack(err)
	}
	defer iter.Close()

	var maxTS uint64
	for iter.First(); iter.Valid(); iter.Next() {
		rawKey := iter.Key()
		if isPebbleOperationalKey(rawKey) {
			continue
		}
		userKey, ts := decodeKeyView(rawKey)
		if userKey == nil {
			continue
		}
		if isNonAdvertisedMVCCKey(userKey) {
			continue
		}
		if ts > maxTS {
			maxTS = ts
		}
	}
	if err := iter.Error(); err != nil {
		return 0, errors.WithStack(err)
	}
	return maxTS, nil
}

func isLocalAuxiliaryMVCCKey(userKey []byte) bool {
	for _, prefix := range localAuxiliaryMVCCPrefixes {
		if bytes.HasPrefix(userKey, prefix) {
			return true
		}
	}
	return false
}

func (s *pebbleStore) findMinRetainedTS() (uint64, error) {
	return readPebbleUint64(s.db, metaMinRetainedTSBytes)
}

func (s *pebbleStore) findPendingMinRetainedTS() (uint64, error) {
	return readPebbleUint64(s.db, metaPendingMinRetainedTSBytes)
}

func (s *pebbleStore) saveLastCommitTS(ts uint64) error {
	return writePebbleUint64(s.db, metaLastCommitTSBytes, ts, pebble.NoSync)
}

// LastAppliedIndex implements raftengine.AppliedIndexReader. Returns
// the largest Raft entry index whose Apply produced a durable
// mutation on this store (via applyMutationsRaftAt /
// deletePrefixAtRaftAt — same WriteBatch as the data — or via
// SetDurableAppliedIndex at a snapshot persist).
//
// (0, false, nil) means the meta key is absent — either a pre-upgrade
// fsm.db that has not yet bumped through a raft-Apply, or a freshly
// restored store. Callers MUST treat this as "missing" and fall back
// to the full restore path; see
// docs/design/2026_06_02_implemented_idempotent_snapshot_restore.md §4 fallback
// policy. Any other error propagates.
//
// dbMu.RLock matches the rest of the read path
// (lsm_store.go:153 / :675); without it a concurrent swapInTempDB
// could replace s.db between db.Get and the closer.Close()/value
// access, racing the snapshot install path.
func (s *pebbleStore) LastAppliedIndex() (uint64, bool, error) {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	return s.readAppliedIndexLocked()
}

// SetDurableAppliedIndex implements raftengine.AppliedIndexWriter.
// Used at snapshot persist time to pin metaAppliedIndex to
// snap.Metadata.Index BEFORE persist.SaveSnap, so a successful
// snapshot persist always implies LastAppliedIndex >=
// snap.Metadata.Index — closing the HLC-lease-only / encryption-only
// fallback (see design doc §6).
//
// The write is single-key and goes through a fresh pebble.Batch with
// pebble.Sync UNCONDITIONALLY — independent of
// ELASTICKV_FSM_SYNC_MODE. The reason is durability boundary: WAL
// compaction following SaveSnap discards every log entry at or
// before snap.Metadata.Index, so there is no source to replay the
// meta key bump from. If we honoured nosync mode here, a crash
// between Pebble's deferred flush and SaveSnap's internal fsync
// would leave snapshot pointer at X but metaAppliedIndex at Y < X
// forever.
//
// Monotonicity (round-2 P2 fix for PR #915): when persistLocalSnapshot
// runs in a background worker, raft apply can continue and the per-
// entry ApplyMutationsRaftAt path can advance metaAppliedIndex past
// `idx` before this method runs. An unconditional write would rewind
// the meta key — defeating the soak/verification invariant and
// causing the future skip gate to fall back unnecessarily. The
// applyMu lock serialises with applyMutationsWithOpts /
// deletePrefixAtWithOpts (both hold it across their batch commit),
// and the read-modify-write keeps the meta key nondecreasing.
//
// Lock order: applyMu.Lock before dbMu.RLock matches the discipline in
// applyMutationsWithOpts (see the lock ordering on pebbleStore). No
// deadlock.
func (s *pebbleStore) SetDurableAppliedIndex(idx uint64) error {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()

	existing, _, err := s.readAppliedIndexLocked()
	if err != nil {
		return err
	}
	// Even an equal or higher value may come from a NoSync data batch.
	// Sync the maximum so the preceding data and index survive together.
	return s.syncAppliedIndexLocked(max(existing, idx))
}

func (s *pebbleStore) syncAppliedIndexLocked(index uint64) error {
	batch := s.db.NewBatch()
	defer func() { _ = batch.Close() }()
	if err := setPebbleUint64InBatch(batch, metaAppliedIndexBytes, index); err != nil {
		return err
	}
	return errors.WithStack(batch.Commit(pebble.Sync))
}

// readAppliedIndexLocked decodes the metaAppliedIndex key. Caller
// holds dbMu. Read-modify-write callers also hold applyMu.
func (s *pebbleStore) readAppliedIndexLocked() (uint64, bool, error) {
	return s.readAppliedIndexWithWidthLocked(false)
}

func (s *pebbleStore) readAppliedIndexWithWidthLocked(strict bool) (uint64, bool, error) {
	if s.db == nil {
		return 0, false, s.unavailableDBError()
	}
	val, closer, err := s.db.Get(metaAppliedIndexBytes)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return 0, false, nil
		}
		return 0, false, errors.WithStack(err)
	}
	defer func() { _ = closer.Close() }()
	if strict && len(val) != timestampSize {
		return 0, false, errors.WithStack(errors.Newf("applied index has %d bytes, expected %d", len(val), timestampSize))
	}
	if len(val) < timestampSize {
		return 0, false, nil
	}
	return binary.LittleEndian.Uint64(val), true, nil
}

func (s *pebbleStore) saveMinRetainedTS(ts uint64) error {
	return writePebbleUint64(s.db, metaMinRetainedTSBytes, ts, pebble.NoSync)
}

func (s *pebbleStore) savePendingMinRetainedTS(ts uint64, opts *pebble.WriteOptions) error {
	return writePebbleUint64(s.db, metaPendingMinRetainedTSBytes, ts, opts)
}

func (s *pebbleStore) LastCommitTS() uint64 {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if s.restoreFence != nil && s.db == nil {
		return 0
	}
	return s.lastCommitTS
}

// FSMApplySyncModeLabel returns the resolved FSM sync-mode label
// ("sync" or "nosync") for this store. Consumed by monitoring to
// surface the current durability posture as a gauge with a mode label.
// The value is fixed for the store's lifetime (resolved once from
// ELASTICKV_FSM_SYNC_MODE in NewPebbleStore) so no locking is needed.
func (s *pebbleStore) FSMApplySyncModeLabel() string {
	return s.fsmApplySyncModeLabel
}

func (s *pebbleStore) MinRetainedTS() uint64 {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if s.restoreFence != nil && s.db == nil {
		return 0
	}
	return s.minRetainedTS
}

func (s *pebbleStore) effectiveMinRetainedTSLocked() uint64 {
	if s.pendingMinRetainedTS > s.minRetainedTS {
		return s.pendingMinRetainedTS
	}
	return s.minRetainedTS
}

func (s *pebbleStore) effectiveMinRetainedTS() uint64 {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	return s.effectiveMinRetainedTSLocked()
}

func (s *pebbleStore) updateLastCommitTS(ts uint64) {
	if ts > s.lastCommitTS {
		s.lastCommitTS = ts
	}
}

func (s *pebbleStore) updateAndPersistLastCommitTS(ts uint64) {
	if ts > s.lastCommitTS {
		s.lastCommitTS = ts
		// Best effort persist
		if err := s.saveLastCommitTS(ts); err != nil {
			s.log.Error("failed to persist last commit timestamp", slog.Any("error", err))
		}
	}
}

func (s *pebbleStore) setMinRetainedTSLocked(ts uint64) error {
	if ts <= s.minRetainedTS {
		if s.pendingMinRetainedTS != 0 && s.pendingMinRetainedTS <= ts {
			return s.clearPendingMinRetainedTSLocked(pebble.NoSync)
		}
		return nil
	}
	if err := s.saveMinRetainedTS(ts); err != nil {
		return err
	}
	s.minRetainedTS = ts
	if s.pendingMinRetainedTS != 0 && s.pendingMinRetainedTS <= ts {
		return s.clearPendingMinRetainedTSLocked(pebble.NoSync)
	}
	return nil
}

func (s *pebbleStore) SetMinRetainedTS(ts uint64) {
	// Acquire dbMu.RLock() before mtx.Lock() to respect the lock ordering
	// (dbMu before mtx); the underlying setMinRetainedTSLocked writes to s.db.
	if err := s.lockOpenDB(); err != nil {
		return
	}
	defer s.dbMu.RUnlock()
	s.mtx.Lock()
	defer s.mtx.Unlock()

	if err := s.setMinRetainedTSLocked(ts); err != nil {
		s.log.Error("failed to persist min retained timestamp", slog.Any("error", err))
	}
}

func (s *pebbleStore) setPendingMinRetainedTSLocked(ts uint64, opts *pebble.WriteOptions) error {
	if ts <= s.pendingMinRetainedTS {
		return nil
	}
	if err := s.savePendingMinRetainedTS(ts, opts); err != nil {
		return err
	}
	s.pendingMinRetainedTS = ts
	return nil
}

func (s *pebbleStore) clearPendingMinRetainedTSLocked(opts *pebble.WriteOptions) error {
	if s.pendingMinRetainedTS == 0 {
		return nil
	}
	if err := errors.WithStack(s.db.Delete(metaPendingMinRetainedTSBytes, opts)); err != nil {
		return err
	}
	s.pendingMinRetainedTS = 0
	return nil
}

func setPebbleUint64InBatch(batch *pebble.Batch, key []byte, value uint64) error {
	var buf [timestampSize]byte
	binary.LittleEndian.PutUint64(buf[:], value)
	return errors.WithStack(batch.Set(key, buf[:], pebble.NoSync))
}

func (s *pebbleStore) commitMinRetainedTSLocked(ts uint64, opts *pebble.WriteOptions) error {
	if ts <= s.minRetainedTS && s.pendingMinRetainedTS == 0 {
		return nil
	}

	batch := s.db.NewBatch()
	defer func() { _ = batch.Close() }()

	if ts > s.minRetainedTS {
		if err := setPebbleUint64InBatch(batch, metaMinRetainedTSBytes, ts); err != nil {
			return err
		}
	}
	if s.pendingMinRetainedTS != 0 {
		if err := batch.Delete(metaPendingMinRetainedTSBytes, pebble.NoSync); err != nil {
			return errors.WithStack(err)
		}
	}
	if err := errors.WithStack(batch.Commit(opts)); err != nil {
		return err
	}
	if ts > s.minRetainedTS {
		s.minRetainedTS = ts
	}
	s.pendingMinRetainedTS = 0
	return nil
}

func (s *pebbleStore) alignCommitTS(commitTS uint64) uint64 {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	s.updateAndPersistLastCommitTS(commitTS)
	return commitTS
}

// MVCC Implementation

// getAt must be called while holding at least s.dbMu.RLock(). A non-nil
// version requests metadata from the same visible record as the returned value.
func (s *pebbleStore) getAt(ctx context.Context, key []byte, ts uint64, version *VersionedValue) ([]byte, error) {
	if readTSCompacted(ts, s.effectiveMinRetainedTS()) {
		return nil, ErrReadTSCompacted
	}

	seekKey := encodeKey(key, ts)
	iter, err := s.raftEntryReader(ctx).NewIter(&pebble.IterOptions{
		LowerBound: seekKey,
		UpperBound: keyUpperBound(key),
	})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer iter.Close()

	if !iter.SeekGE(seekKey) {
		return missingIteratorValue(iter)
	}
	return s.readVisibleVersion(ctx, iter, key, ts, version)
}

// readVisibleVersion examines the iterator's current entry and
// returns the live plaintext value at ts, or ErrKeyNotFound if the
// entry is a different user key, a tombstone, or expired.
//
// For encrypted entries the decrypt step runs BEFORE the
// tombstone/expireAt visibility checks. The AAD passed to Decrypt
// includes the on-disk value-header (tombstone bit + encryption_state
// + expireAt), so a disk attacker cannot flip those fields to force
// a silent ErrKeyNotFound/expired branch — any tamper either fails
// GCM (returns ErrEncryptedReadIntegrity) or matches the original
// values, in which case the visibility checks below are operating
// on authenticated bytes.
func (s *pebbleStore) readVisibleVersion(ctx context.Context, iter *pebble.Iterator, key []byte, ts uint64, version *VersionedValue) ([]byte, error) {
	if !skipPebbleMetadataForward(iter) {
		return missingIteratorValue(iter)
	}
	k := iter.Key()
	userKey, commitTS := decodeKeyView(k)
	if !bytes.Equal(userKey, key) {
		return nil, ErrKeyNotFound
	}
	sv, err := decodeValue(iter.Value())
	if err != nil {
		return nil, errors.WithStack(err)
	}
	plain, flag, err := s.decryptAuthenticatedForKey(k, sv, sv.Value)
	if err != nil {
		return nil, err
	}
	if err := s.requireRetainedIteratorEntry(ctx, iter); err != nil {
		return nil, err
	}
	if sv.Tombstone {
		return nil, ErrKeyNotFound
	}
	if sv.ExpireAt != 0 && sv.ExpireAt <= ts {
		return nil, ErrKeyNotFound
	}
	if version != nil {
		version.TS = commitTS
		version.ExpireAt = sv.ExpireAt
	}
	return finishAuthenticatedValue(plain, flag)
}

func missingIteratorValue(iter *pebble.Iterator) ([]byte, error) {
	if err := iter.Error(); err != nil {
		return nil, errors.WithStack(err)
	}
	return nil, ErrKeyNotFound
}

func (s *pebbleStore) GetAt(ctx context.Context, key []byte, ts uint64) ([]byte, error) {
	if err := s.lockOpenDB(); err != nil {
		return nil, err
	}
	value, err := s.getAt(ctx, key, ts, nil)
	s.dbMu.RUnlock()
	if retired := s.txnDecisionReadError(ctx, key, ts, err); retired != nil {
		return nil, retired
	}
	return value, nil
}

func (s *pebbleStore) GetVersionAt(ctx context.Context, key []byte, ts uint64) (VersionedValue, error) {
	if err := s.lockOpenDB(); err != nil {
		return VersionedValue{}, err
	}
	var version VersionedValue
	value, err := s.getAt(ctx, key, ts, &version)
	s.dbMu.RUnlock()
	if retired := s.txnDecisionReadError(ctx, key, ts, err); retired != nil {
		return VersionedValue{}, retired
	}
	version.Value = value
	return version, nil
}

func (s *pebbleStore) VersionExistsAtOrBefore(ctx context.Context, key []byte, ts uint64) (bool, error) {
	if err := s.lockOpenDB(); err != nil {
		return false, err
	}
	defer s.dbMu.RUnlock()
	if err := ctx.Err(); err != nil {
		return false, errors.WithStack(err)
	}
	if readTSCompacted(ts, s.effectiveMinRetainedTS()) {
		return false, ErrReadTSCompacted
	}

	seekKey := encodeKey(key, ts)
	iter, err := s.raftEntryReader(ctx).NewIter(&pebble.IterOptions{
		LowerBound: seekKey,
		UpperBound: keyUpperBound(key),
	})
	if err != nil {
		return false, errors.WithStack(err)
	}
	defer iter.Close()

	if !iter.SeekGE(seekKey) || !skipPebbleMetadataForward(iter) {
		if err := iter.Error(); err != nil {
			return false, errors.WithStack(err)
		}
		return false, nil
	}
	userKey, _ := decodeKeyView(iter.Key())
	if !bytes.Equal(userKey, key) {
		return false, nil
	}
	retired, err := s.retiredIteratorEntry(ctx, iter)
	return !retired, err
}

func (s *pebbleStore) GetAtBatch(ctx context.Context, keys [][]byte, ts uint64) (map[string][]byte, error) {
	if err := s.lockOpenDB(); err != nil {
		return nil, err
	}
	defer s.dbMu.RUnlock()
	if len(keys) == 0 {
		return map[string][]byte{}, nil
	}

	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	if readTSCompacted(ts, s.effectiveMinRetainedTS()) {
		return nil, ErrReadTSCompacted
	}

	sortedKeys := uniqueSortedKeys(keys)
	iter, err := s.raftEntryReader(ctx).NewIter(&pebble.IterOptions{})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer iter.Close()

	return s.getAtBatchWithIter(ctx, iter, sortedKeys, ts)
}

func (s *pebbleStore) getAtBatchWithIter(ctx context.Context, iter *pebble.Iterator, sortedKeys [][]byte, ts uint64) (map[string][]byte, error) {
	values := make(map[string][]byte, len(sortedKeys))
	var seekKey []byte
	var upperBound []byte
	for _, key := range sortedKeys {
		if err := ctx.Err(); err != nil {
			return nil, errors.WithStack(err)
		}
		seekKey = appendEncodedKey(seekKey, key, ts)
		upperBound = appendKeyUpperBound(upperBound, key)
		if !iter.SeekGE(seekKey) {
			if err := iter.Error(); err != nil {
				return nil, errors.WithStack(err)
			}
			continue
		}
		value, err := s.readVisibleVersion(ctx, iter, key, ts, nil)
		if err != nil {
			if errors.Is(err, ErrKeyNotFound) {
				continue
			}
			return nil, err
		}
		values[string(key)] = bytes.Clone(value)
	}
	if err := iter.Error(); err != nil {
		return nil, errors.WithStack(err)
	}
	return values, nil
}

func uniqueSortedKeys(keys [][]byte) [][]byte {
	sortedKeys := make([][]byte, 0, len(keys))
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		keyString := string(key)
		if _, ok := seen[keyString]; ok {
			continue
		}
		seen[keyString] = struct{}{}
		sortedKeys = append(sortedKeys, key)
	}
	sort.Slice(sortedKeys, func(i, j int) bool {
		return bytes.Compare(sortedKeys[i], sortedKeys[j]) < 0
	})
	return sortedKeys
}

func (s *pebbleStore) ExistsAt(ctx context.Context, key []byte, ts uint64) (bool, error) {
	if err := s.lockOpenDB(); err != nil {
		return false, err
	}
	defer s.dbMu.RUnlock()

	// Use internal getAt to avoid a recursive dbMu.RLock() acquisition.
	val, err := s.getAt(ctx, key, ts, nil)
	if errors.Is(err, ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return val != nil, nil
}

// CommittedVersionAt reports whether a version stamped EXACTLY commitTS
// exists for key. It is a single point lookup on the MVCC-encoded key
// (userKey + inverted commitTS), not a <=ts scan: only the exact version
// matters for the one-phase idempotency probe. A tombstone version counts
// as present — the previous attempt landed even if it committed a delete —
// so the raw key existence is the answer and the value is not decoded.
//
// Unlike GetAt/ExistsAt, this probe does NOT enforce the retention watermark
// (codex P1 round-11): branching FSM apply on the per-replica minRetainedTS
// is non-deterministic across raft replicas (compaction is driven by local
// wall clock, not by the replicated log), and a fail-closed retention check
// here would produce split-brain — some replicas surface ErrReadTSCompacted
// and skip the apply while others see the version and no-op. Returning the
// raw pebble.Get answer makes the probe deterministic for the option-2
// dedup use case, where each per-element key has at most one MVCC version
// so physical pebble compaction does not remove it. The invariant the
// caller depends on is: retention window > max adapter retry latency, so a
// live retry's PrevCommitTS never falls below pebble's compacted floor on
// any replica. The earlier round-10 retention guard was reverted with this
// rationale; see design doc §race-freedom.
func (s *pebbleStore) CommittedVersionAt(ctx context.Context, key []byte, commitTS uint64) (bool, error) {
	if err := s.lockOpenDB(); err != nil {
		return false, err
	}
	defer s.dbMu.RUnlock()
	state := s.versionRetirementFor(ctx)
	if len(state.records) != 0 || state.adoptionEpoch != 0 {
		return s.retainedCommittedVersionAt(ctx, key, commitTS)
	}
	return committedVersionAtWith(s.raftEntryReader(ctx), key, commitTS)
}

func committedVersionAtWith(r pebble.Reader, key []byte, commitTS uint64) (bool, error) {
	encoded := encodeKey(key, commitTS)
	if isPebbleOperationalKey(encoded) {
		return false, nil
	}
	_, closer, err := r.Get(encoded)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return false, nil
		}
		return false, errors.WithStack(err)
	}
	if err := closer.Close(); err != nil {
		return false, errors.WithStack(err)
	}
	return true, nil
}

func (s *pebbleStore) processFoundValue(ctx context.Context, iter *pebble.Iterator, userKey []byte, ts uint64) (*KVPair, error) {
	valBytes := iter.Value()
	sv, err := decodeValue(valBytes)
	if err != nil {
		return nil, err
	}

	// Decrypt before the tombstone/expireAt visibility checks so the
	// per-value AAD authenticates the header bits we are about to
	// branch on. See readVisibleVersion for the matching rationale:
	// a flipped tombstone or lowered expireAt would otherwise force
	// a silent skip on an encrypted entry. Decompression is deferred
	// past the checks so a skipped version never pays the expansion.
	plain, flag, err := s.decryptAuthenticatedForKey(iter.Key(), sv, sv.Value)
	if err != nil {
		return nil, err
	}
	retired, err := s.retiredIteratorEntry(ctx, iter)
	if err != nil {
		return nil, err
	}
	if !retired && !sv.Tombstone && (sv.ExpireAt == 0 || sv.ExpireAt > ts) {
		value, finishErr := finishAuthenticatedValue(plain, flag)
		if finishErr != nil {
			return nil, finishErr
		}
		return &KVPair{
			Key:   userKey,
			Value: value,
		}, nil
	}
	return nil, nil
}

func (s *pebbleStore) foundValueVisible(ctx context.Context, iter *pebble.Iterator, ts uint64) (bool, error) {
	valBytes := iter.Value()
	sv, err := decodeValueView(valBytes)
	if err != nil {
		return false, err
	}

	// Keep key-only scans on the same authenticated visibility path as ScanAt.
	// This intentionally also runs for cleartext-labelled rows so the
	// cleartext rebadge guard rejects encrypted envelopes whose encState bit
	// was flipped before we branch on tombstone or expireAt.
	if err := s.authenticateForKey(iter.Key(), sv, sv.Value); err != nil {
		return false, err
	}
	retired, err := s.retiredIteratorEntry(ctx, iter)
	return !retired && !sv.Tombstone && (sv.ExpireAt == 0 || sv.ExpireAt > ts), err
}

func (s *pebbleStore) seekToVisibleVersion(iter *pebble.Iterator, userKey []byte, currentVersion, ts uint64) bool {
	if currentVersion <= ts {
		return true
	}
	seekKey := encodeKey(userKey, ts)
	if !iter.SeekGE(seekKey) {
		return false
	}
	k := iter.Key()
	currentUserKey, _ := decodeKeyView(k)
	return bytes.Equal(currentUserKey, userKey)
}

func (s *pebbleStore) skipToNextUserKey(iter *pebble.Iterator, userKey []byte) bool {
	for iter.Next() {
		if !skipPebbleMetadataForward(iter) {
			return false
		}
		rawKey := iter.Key()
		nextUserKey, _ := decodeKeyView(rawKey)
		if nextUserKey == nil {
			continue
		}
		if !bytes.Equal(nextUserKey, userKey) {
			return true
		}
	}
	return false
}

func pastScanEnd(userKey, end []byte) bool {
	return end != nil && bytes.Compare(userKey, end) >= 0
}

func beforeScanStart(userKey, start []byte) bool {
	return start != nil && bytes.Compare(userKey, start) < 0
}

func nextScannableUserKey(iter *pebble.Iterator) ([]byte, uint64, bool) {
	for skipPebbleMetadataForward(iter) {
		rawKey := iter.Key()
		userKey, version := decodeKey(rawKey)
		if userKey == nil {
			if !iter.Next() {
				return nil, 0, false
			}
			continue
		}
		return userKey, version, true
	}
	return nil, 0, false
}

func (s *pebbleStore) nextForwardScanUserKeyContext(ctx context.Context, iter *pebble.Iterator, start []byte) ([]byte, uint64, bool, error) {
	for {
		userKey, version, ok, err := nextScannableUserKeyContext(ctx, iter)
		if err != nil || !ok {
			return nil, 0, false, err
		}
		if !beforeScanStart(userKey, start) {
			return userKey, version, true, nil
		}
		if !s.skipToNextUserKey(iter, userKey) {
			return nil, 0, false, nil
		}
	}
}

func nextScannableUserKeyContext(ctx context.Context, iter *pebble.Iterator) ([]byte, uint64, bool, error) {
	for skipPebbleMetadataForward(iter) {
		if err := ctx.Err(); err != nil {
			return nil, 0, false, errors.WithStack(err)
		}
		rawKey := iter.Key()
		userKey, version := decodeKey(rawKey)
		if userKey == nil {
			if !iter.Next() {
				return nil, 0, false, nil
			}
			continue
		}
		return userKey, version, true, nil
	}
	return nil, 0, false, nil
}

func prevScannableUserKey(iter *pebble.Iterator) ([]byte, bool) {
	for skipPebbleMetadataReverse(iter) {
		rawKey := iter.Key()
		userKey, _ := decodeKey(rawKey)
		if userKey == nil {
			if !iter.Prev() {
				return nil, false
			}
			continue
		}
		return userKey, true
	}
	return nil, false
}

func (s *pebbleStore) collectScanResults(ctx context.Context, iter *pebble.Iterator, start, end []byte, limit int, ts uint64) ([]*KVPair, error) {
	result, _, err := s.collectScanResultsWithPhysicalLimit(ctx, iter, start, end, limit, 0, ts)
	return result, err
}

func (s *pebbleStore) collectScanResultsWithPhysicalLimit(ctx context.Context, iter *pebble.Iterator, start, end []byte, limit, physicalLimit int, ts uint64) ([]*KVPair, bool, error) {
	result := make([]*KVPair, 0, boundedScanResultCapacity(limit))
	seen := make(map[string]struct{}, boundedScanResultCapacity(limit))
	visited := 0

	for iter.SeekGE(encodeKey(start, math.MaxUint64)); iter.Valid() && len(result) < limit; {
		userKey, version, ok, err := s.nextForwardScanUserKeyContext(ctx, iter, start)
		if err != nil {
			return nil, false, err
		}
		if forwardScanDone(userKey, end, ok) {
			break
		}
		if physicalLimit > 0 && visited >= physicalLimit {
			return result, true, nil
		}
		visited++

		kv, advance, err := s.collectForwardScanKV(ctx, iter, seen, userKey, version, ts)
		if err != nil {
			return nil, false, err
		}
		if kv != nil {
			result = append(result, kv)
		}
		if !advance {
			break
		}
	}

	return result, false, nil
}

func forwardScanDone(userKey, end []byte, ok bool) bool {
	return !ok || pastScanEnd(userKey, end)
}

func (s *pebbleStore) collectForwardScanKV(ctx context.Context, iter *pebble.Iterator, seen map[string]struct{}, userKey []byte, version uint64, ts uint64) (*KVPair, bool, error) {
	if _, ok := seen[string(userKey)]; ok {
		return nil, s.skipToNextUserKey(iter, userKey), nil
	}
	seen[string(userKey)] = struct{}{}
	if !s.seekToVisibleVersion(iter, userKey, version, ts) {
		return nil, true, nil
	}
	kv, err := s.processFoundValue(ctx, iter, userKey, ts)
	if err != nil {
		return nil, false, err
	}
	return kv, s.skipToNextUserKey(iter, userKey), nil
}

type pebbleIteratorProvider interface {
	NewIter(*pebble.IterOptions) (*pebble.Iterator, error)
}

func (s *pebbleStore) collectScanKeys(ctx context.Context, reader pebbleIteratorProvider, iter *pebble.Iterator, start, end []byte, limit int, ts uint64) ([][]byte, error) {
	result := make([][]byte, 0, boundedScanResultCapacity(limit))
	seen := make(map[string]struct{}, boundedScanResultCapacity(limit))
	probedPrefixes := make(map[string]struct{}, boundedScanResultCapacity(limit))

	for iter.SeekGE(encodeKey(start, math.MaxUint64)); iter.Valid() && len(result) < limit; {
		userKey, version, ok, err := s.nextForwardScanUserKeyContext(ctx, iter, start)
		if err != nil {
			return nil, err
		}
		var done bool
		result, done, err = s.appendEndPrefixScanKeys(ctx, reader, result, seen, probedPrefixes, userKey, start, end, limit, ts, ok)
		if err != nil {
			return nil, err
		}
		if done {
			break
		}

		var advance bool
		result, advance, err = s.collectVisibleScanKey(ctx, reader, iter, result, seen, probedPrefixes, userKey, version, start, end, limit, ts)
		if err != nil {
			return nil, err
		}
		if !advance {
			break
		}
	}

	return result, nil
}

func (s *pebbleStore) appendEndPrefixScanKeys(
	ctx context.Context,
	reader pebbleIteratorProvider,
	result [][]byte,
	seen map[string]struct{},
	probedPrefixes map[string]struct{},
	userKey []byte,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
	ok bool,
) ([][]byte, bool, error) {
	if !ok {
		return result, true, nil
	}
	if !pastScanEnd(userKey, end) {
		return result, false, nil
	}
	result, err := s.appendVisibleProperPrefixScanKeys(ctx, reader, result, seen, probedPrefixes, userKey, start, end, limit, ts)
	if err != nil {
		return nil, true, err
	}
	return result, true, nil
}

func (s *pebbleStore) collectVisibleScanKey(
	ctx context.Context,
	reader pebbleIteratorProvider,
	iter *pebble.Iterator,
	result [][]byte,
	seen map[string]struct{},
	probedPrefixes map[string]struct{},
	userKey []byte,
	version uint64,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
) ([][]byte, bool, error) {
	if _, ok := seen[string(userKey)]; ok {
		return result, s.skipToNextUserKey(iter, userKey), nil
	}
	var visible bool
	var err error
	if version <= ts {
		visible, err = s.foundValueVisible(ctx, iter, ts)
	} else {
		visible, err = s.visibleExactKeyAt(ctx, reader, userKey, ts)
	}
	if err != nil {
		return nil, false, err
	}
	if visible {
		result = appendScanKeyResult(result, seen, userKey, limit)
		result, err = s.appendVisibleProperPrefixScanKeys(ctx, reader, result, seen, probedPrefixes, userKey, start, end, limit, ts)
		if err != nil {
			return nil, false, err
		}
	}

	return result, s.skipToNextUserKey(iter, userKey), nil
}

func appendScanKeyResult(result [][]byte, seen map[string]struct{}, key []byte, limit int) [][]byte {
	if _, ok := seen[string(key)]; ok {
		return result
	}
	keyCopy := make([]byte, len(key))
	copy(keyCopy, key)
	seen[string(keyCopy)] = struct{}{}
	n := len(result)
	result = append(result, keyCopy)
	// The retained keys are sorted. A late prefix can precede the previous tail.
	if n > 0 && bytes.Compare(result[n-1], keyCopy) > 0 {
		sort.Slice(result, func(i, j int) bool {
			return bytes.Compare(result[i], result[j]) < 0
		})
	}
	for len(result) > limit {
		delete(seen, string(result[len(result)-1]))
		result = result[:len(result)-1]
	}
	return result
}

func (s *pebbleStore) appendVisibleProperPrefixScanKeys(
	ctx context.Context,
	reader pebbleIteratorProvider,
	result [][]byte,
	seen map[string]struct{},
	probedPrefixes map[string]struct{},
	userKey []byte,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
) ([][]byte, error) {
	for i := 0; i < len(userKey); i++ {
		prefix := userKey[:i]
		if _, ok := seen[string(prefix)]; ok {
			continue
		}
		probeKey := string(prefix)
		if _, ok := probedPrefixes[probeKey]; ok {
			continue
		}
		probedPrefixes[probeKey] = struct{}{}
		if beforeScanStart(prefix, start) || pastScanEnd(prefix, end) {
			continue
		}
		visible, err := s.visibleExactKeyAt(ctx, reader, prefix, ts)
		if err != nil {
			return nil, err
		}
		if visible {
			result = appendScanKeyResult(result, seen, prefix, limit)
		}
	}
	return result, nil
}

func (s *pebbleStore) visibleExactKeyAt(ctx context.Context, reader pebbleIteratorProvider, key []byte, ts uint64) (bool, error) {
	upperBound := keyUpperBound(key)
	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: encodeKey(key, math.MaxUint64),
		UpperBound: upperBound,
	})
	if err != nil {
		return false, errors.WithStack(err)
	}
	defer iter.Close()

	for iter.SeekGE(encodeKey(key, math.MaxUint64)); skipPebbleMetadataForward(iter); iter.Next() {
		if err := ctx.Err(); err != nil {
			return false, errors.WithStack(err)
		}
		visible, stop, err := s.visibleExactIteratorEntry(ctx, iter, key, ts, upperBound != nil)
		if err != nil {
			return false, err
		}
		if stop {
			return visible, nil
		}
	}
	return false, nil
}

func (s *pebbleStore) visibleExactIteratorEntry(ctx context.Context, iter *pebble.Iterator, key []byte, ts uint64, stopOnPrefixExit bool) (bool, bool, error) {
	if isPebbleMetaKey(iter.Key()) {
		return false, false, nil
	}
	userKey, version := decodeKeyView(iter.Key())
	if userKey == nil {
		return false, false, nil
	}
	if !bytes.Equal(userKey, key) {
		if stopOnPrefixExit && len(key) > 0 && bytes.Compare(userKey, key) > 0 && !bytes.HasPrefix(userKey, key) {
			return false, true, nil
		}
		return false, false, nil
	}
	if version > ts {
		return false, false, nil
	}
	visible, err := s.foundValueVisible(ctx, iter, ts)
	if err != nil {
		return false, true, err
	}
	return visible, true, nil
}

func (s *pebbleStore) ScanAt(ctx context.Context, start []byte, end []byte, limit int, ts uint64) ([]*KVPair, error) {
	if err := s.lockOpenDB(); err != nil {
		return nil, err
	}
	defer s.dbMu.RUnlock()
	if limit <= 0 {
		return []*KVPair{}, nil
	}

	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}

	if readTSCompacted(ts, s.effectiveMinRetainedTS()) {
		return nil, ErrReadTSCompacted
	}

	iter, err := s.raftEntryReader(ctx).NewIter(&pebble.IterOptions{
		LowerBound: encodeKey(start, math.MaxUint64),
	})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer iter.Close()

	return s.collectScanResults(ctx, iter, start, end, limit, ts)
}

func (s *pebbleStore) ScanAtPhysicalLimit(ctx context.Context, start []byte, end []byte, visibleLimit, physicalLimit int, ts uint64) ([]*KVPair, bool, error) {
	if err := s.lockOpenDB(); err != nil {
		return nil, false, err
	}
	defer s.dbMu.RUnlock()
	if visibleLimit <= 0 || physicalLimit <= 0 {
		return []*KVPair{}, false, nil
	}

	if err := ctx.Err(); err != nil {
		return nil, false, errors.WithStack(err)
	}
	if readTSCompacted(ts, s.effectiveMinRetainedTS()) {
		return nil, false, ErrReadTSCompacted
	}

	iter, err := s.raftEntryReader(ctx).NewIter(&pebble.IterOptions{
		LowerBound: encodeKey(start, math.MaxUint64),
	})
	if err != nil {
		return nil, false, errors.WithStack(err)
	}
	defer iter.Close()

	return s.collectScanResultsWithPhysicalLimit(ctx, iter, start, end, visibleLimit, physicalLimit, ts)
}

func (s *pebbleStore) ScanKeysAt(ctx context.Context, start []byte, end []byte, limit int, ts uint64) ([][]byte, error) {
	if err := s.lockOpenDB(); err != nil {
		return nil, err
	}
	defer s.dbMu.RUnlock()
	if limit <= 0 {
		return [][]byte{}, nil
	}

	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}

	if readTSCompacted(ts, s.effectiveMinRetainedTS()) {
		return nil, ErrReadTSCompacted
	}

	var reader pebble.Reader
	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		reader = scope.batch
	} else {
		snap := s.db.NewSnapshot()
		defer snap.Close()
		reader = snap
	}

	iter, err := reader.NewIter(&pebble.IterOptions{
		LowerBound: encodeKey(start, math.MaxUint64),
	})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer iter.Close()

	return s.collectScanKeys(ctx, reader, iter, start, end, limit, ts)
}

func (s *pebbleStore) collectReverseScanResults(
	ctx context.Context,
	iter *pebble.Iterator,
	start []byte,
	end []byte,
	limit int,
	ts uint64,
) ([]*KVPair, error) {
	result, _, err := s.collectReverseScanResultsWithPhysicalLimit(ctx, iter, start, end, limit, 0, ts)
	return result, err
}

func (s *pebbleStore) collectReverseScanResultsWithPhysicalLimit(
	ctx context.Context,
	iter *pebble.Iterator,
	start []byte,
	end []byte,
	limit int,
	physicalLimit int,
	ts uint64,
) ([]*KVPair, bool, error) {
	result := make([]*KVPair, 0, boundedScanResultCapacity(limit))

	valid := seekReverseScanStart(iter, end)
	visited := 0
	for valid && len(result) < limit {
		if physicalLimit > 0 && visited >= physicalLimit {
			return result, true, nil
		}
		kv, nextValid, done, err := s.nextReverseScanKV(ctx, iter, start, ts)
		if err != nil {
			return nil, false, err
		}
		valid = nextValid
		if done {
			break
		}
		visited++
		if kv != nil {
			result = append(result, kv)
		}
	}

	return result, false, nil
}

func seekReverseScanStart(iter *pebble.Iterator, end []byte) bool {
	if end != nil {
		return iter.SeekLT(encodeKey(end, math.MaxUint64))
	}
	return iter.Last()
}

func (s *pebbleStore) nextReverseScanKV(
	ctx context.Context,
	iter *pebble.Iterator,
	start []byte,
	ts uint64,
) (*KVPair, bool, bool, error) {
	userKey, ok := prevScannableUserKey(iter)
	if !ok {
		return nil, false, true, nil
	}
	if start != nil && bytes.Compare(userKey, start) < 0 {
		return nil, false, true, nil
	}
	if !iter.SeekGE(encodeKey(userKey, ts)) || !skipPebbleMetadataForward(iter) {
		return nil, false, true, errors.WithStack(iter.Error())
	}
	currentUserKey, _ := decodeKeyView(iter.Key())
	if !bytes.Equal(currentUserKey, userKey) {
		nextValid := iter.SeekLT(encodeKey(userKey, math.MaxUint64))
		return nil, nextValid, false, nil
	}
	kv, err := s.processFoundValue(ctx, iter, userKey, ts)
	if err != nil {
		return nil, false, false, err
	}
	nextValid := iter.SeekLT(encodeKey(userKey, math.MaxUint64))
	return kv, nextValid, false, nil
}

func (s *pebbleStore) ReverseScanAt(ctx context.Context, start []byte, end []byte, limit int, ts uint64) ([]*KVPair, error) {
	if err := s.lockOpenDB(); err != nil {
		return nil, err
	}
	defer s.dbMu.RUnlock()
	if limit <= 0 {
		return []*KVPair{}, nil
	}

	if readTSCompacted(ts, s.effectiveMinRetainedTS()) {
		return nil, ErrReadTSCompacted
	}

	opts := &pebble.IterOptions{
		LowerBound: encodeKey(start, math.MaxUint64),
	}
	if end != nil {
		opts.UpperBound = encodeKey(end, math.MaxUint64)
	}
	iter, err := s.raftEntryReader(ctx).NewIter(opts)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer iter.Close()

	return s.collectReverseScanResults(ctx, iter, start, end, limit, ts)
}

func (s *pebbleStore) ReverseScanAtPhysicalLimit(ctx context.Context, start []byte, end []byte, visibleLimit, physicalLimit int, ts uint64) ([]*KVPair, bool, error) {
	if err := s.lockOpenDB(); err != nil {
		return nil, false, err
	}
	defer s.dbMu.RUnlock()
	if visibleLimit <= 0 || physicalLimit <= 0 {
		return []*KVPair{}, false, nil
	}

	if err := ctx.Err(); err != nil {
		return nil, false, errors.WithStack(err)
	}
	if readTSCompacted(ts, s.effectiveMinRetainedTS()) {
		return nil, false, ErrReadTSCompacted
	}

	opts := &pebble.IterOptions{
		LowerBound: encodeKey(start, math.MaxUint64),
	}
	if end != nil {
		opts.UpperBound = encodeKey(end, math.MaxUint64)
	}
	iter, err := s.raftEntryReader(ctx).NewIter(opts)
	if err != nil {
		return nil, false, errors.WithStack(err)
	}
	defer iter.Close()

	return s.collectReverseScanResultsWithPhysicalLimit(ctx, iter, start, end, visibleLimit, physicalLimit, ts)
}

func (s *pebbleStore) PutAt(ctx context.Context, key []byte, value []byte, commitTS uint64, expireAt uint64) error {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if err := validateValueSize(value); err != nil {
		return err
	}
	k, err := encodePebbleUserVersionKey(key, commitTS)
	if err != nil {
		return err
	}
	if err := s.lockOpenDB(); err != nil {
		return err
	}
	defer s.dbMu.RUnlock()
	if err := s.versionRetirement.validateWrite(key, value, commitTS); err != nil {
		return err
	}
	commitTS = s.alignCommitTS(commitTS)

	// gateRegistration=true: PutAt is a direct (non-raft) write path.
	body, encState, err := s.encryptForKey(k, value, expireAt, true)
	if err != nil {
		return err
	}
	v := encodeValue(body, false, expireAt, encState)

	if err := s.db.Set(k, v, pebble.NoSync); err != nil { //nolint:wrapcheck
		return errors.WithStack(err)
	}
	if s.log.Enabled(ctx, slog.LevelInfo) {
		s.log.InfoContext(ctx, "put_at", slog.String("key", string(key)), slog.Uint64("ts", commitTS))
	}
	return nil
}

func (s *pebbleStore) DeleteAt(ctx context.Context, key []byte, commitTS uint64) error {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	k, err := encodePebbleUserVersionKey(key, commitTS)
	if err != nil {
		return err
	}
	if err := s.lockOpenDB(); err != nil {
		return err
	}
	defer s.dbMu.RUnlock()
	if err := s.versionRetirement.validateWrite(key, nil, commitTS); err != nil {
		return err
	}
	commitTS = s.alignCommitTS(commitTS)

	v := encodeValue(nil, true, 0, encStateCleartext)

	if err := s.db.Set(k, v, pebble.NoSync); err != nil {
		return errors.WithStack(err)
	}
	if s.log.Enabled(ctx, slog.LevelInfo) {
		s.log.InfoContext(ctx, "delete_at", slog.String("key", string(key)), slog.Uint64("ts", commitTS))
	}
	return nil
}

func (s *pebbleStore) PutWithTTLAt(ctx context.Context, key []byte, value []byte, commitTS uint64, expireAt uint64) error {
	return s.PutAt(ctx, key, value, commitTS, expireAt)
}

func (s *pebbleStore) ExpireAt(ctx context.Context, key []byte, expireAt uint64, commitTS uint64) error {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	k, err := encodePebbleUserVersionKey(key, commitTS)
	if err != nil {
		return err
	}
	if err := s.lockOpenDB(); err != nil {
		return err
	}
	defer s.dbMu.RUnlock()

	// Must read latest value first to preserve it; use internal getAt to
	// avoid a recursive dbMu.RLock() while we already hold it.
	val, err := s.getAt(ctx, key, commitTS, nil)
	if err != nil {
		return err
	}
	if err := s.versionRetirement.validateWrite(key, val, commitTS); err != nil {
		return err
	}

	s.alignCommitTS(commitTS)
	// gateRegistration=true: ExpireAt is a direct (non-raft) write path
	// that calls encryptForKey directly (it does not delegate to PutAt).
	body, encState, err := s.encryptForKey(k, val, expireAt, true)
	if err != nil {
		return err
	}
	v := encodeValue(body, false, expireAt, encState)
	if err := s.db.Set(k, v, pebble.NoSync); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

// latestCommitTS is the internal implementation of LatestCommitTS.  It must be
// called while the caller holds at least s.dbMu.RLock().
func (s *pebbleStore) latestCommitTS(ctx context.Context, key []byte) (uint64, bool, error) {
	// Peek latest version (SeekGE key + ^MaxUint64)
	iter, err := s.raftEntryReader(ctx).NewIter(&pebble.IterOptions{
		LowerBound: encodeKey(key, math.MaxUint64),
		UpperBound: keyUpperBound(key),
	})
	if err != nil {
		return 0, false, errors.WithStack(err)
	}
	defer iter.Close()

	for ok := iter.First(); ok; ok = iter.Next() {
		k := iter.Key()
		if isPebbleMetaKey(k) {
			continue
		}
		userKey, version := decodeKeyView(k)
		if bytes.Equal(userKey, key) {
			retired, err := s.retiredIteratorEntry(ctx, iter)
			if err != nil || retired {
				return 0, false, err
			}
			return version, true, nil
		}
		return 0, false, nil
	}
	return 0, false, nil
}

func (s *pebbleStore) LatestCommitTS(ctx context.Context, key []byte) (uint64, bool, error) {
	if err := s.lockOpenDB(); err != nil {
		return 0, false, err
	}
	defer s.dbMu.RUnlock()
	ts, exists, err := s.latestCommitTS(ctx, key)
	if err != nil || !IsRedisFenceKey(key) {
		return ts, exists, err
	}
	progress, err := s.redisFenceGCProgressWith(s.raftEntryReader(ctx))
	return max(ts, progress.ReadFloor), exists || progress.ReadFloor != 0, err
}

type conflictCheckKey struct {
	key   []byte
	index int
}

func sortConflictCheckKeys(keys []conflictCheckKey) {
	sort.Slice(keys, func(i, j int) bool {
		if c := bytes.Compare(keys[i].key, keys[j].key); c != 0 {
			return c < 0
		}
		return keys[i].index < keys[j].index
	})
}

func sortedMutationConflictKeys(mutations []*KVPairMutation) []conflictCheckKey {
	keys := make([]conflictCheckKey, len(mutations))
	for i, mut := range mutations {
		keys[i] = conflictCheckKey{key: mut.Key, index: i}
	}
	sortConflictCheckKeys(keys)
	return keys
}

func sortedReadConflictKeys(readKeys [][]byte) []conflictCheckKey {
	keys := make([]conflictCheckKey, len(readKeys))
	for i, key := range readKeys {
		keys[i] = conflictCheckKey{key: key, index: i}
	}
	sortConflictCheckKeys(keys)
	return keys
}

func conflictTSFromCurrentIter(iter *pebble.Iterator, key []byte, limit int) (uint64, bool, bool, error) {
	for steps := 0; steps < limit && iter.Valid(); steps++ {
		if isPebbleMetaKey(iter.Key()) {
			skipPebbleMetadataForward(iter)
			continue
		}
		userKey, version := decodeKeyView(iter.Key())
		switch c := bytes.Compare(userKey, key); {
		case c < 0:
			iter.Next()
			continue
		case c == 0:
			return version, true, true, nil
		default:
			return 0, false, false, nil
		}
	}
	if err := iter.Error(); err != nil {
		return 0, false, true, errors.WithStack(err)
	}
	if !iter.Valid() {
		return 0, false, true, nil
	}
	return 0, false, false, nil
}

func conflictCheckLinearAdvanceLimitFor(keyCount int) int {
	if keyCount >= conflictCheckLargeBatchThreshold {
		return conflictCheckLargeLinearAdvanceLimit
	}
	return conflictCheckSmallLinearAdvanceLimit
}

func (s *pebbleStore) latestCommitTSWithIter(ctx context.Context, iter *pebble.Iterator, key []byte, seekKey, upperBound *[]byte, preferNext bool, linearAdvanceLimit int) (uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, errors.WithStack(err)
	}
	if preferNext {
		ts, exists, decided, err := conflictTSFromCurrentIter(iter, key, linearAdvanceLimit)
		if err != nil || decided {
			return s.retainedConflictResult(ctx, iter, ts, exists, err)
		}
	}
	*seekKey = appendEncodedKey(*seekKey, key, math.MaxUint64)
	*upperBound = appendKeyUpperBound(*upperBound, key)
	if iter.SeekGEWithLimit(*seekKey, *upperBound) == pebble.IterValid && skipPebbleMetadataForward(iter) {
		userKey, version := decodeKeyView(iter.Key())
		if bytes.Equal(userKey, key) {
			return s.retainedConflictResult(ctx, iter, version, true, nil)
		}
	}
	if err := iter.Error(); err != nil {
		return 0, false, errors.WithStack(err)
	}
	return 0, false, nil
}

func nextConflictCheckKeyGroup(keys []conflictCheckKey, start int) ([]byte, int, int) {
	current := keys[start].key
	minOriginalIndex := keys[start].index
	next := start + 1
	for next < len(keys) && bytes.Equal(keys[next].key, current) {
		if keys[next].index < minOriginalIndex {
			minOriginalIndex = keys[next].index
		}
		next++
	}
	return current, minOriginalIndex, next
}

// firstConflictKeyWith scans for the first key in keys with a version above
// startTS, reading through r: the DB on the per-request path, the entry's
// indexed batch inside a Raft entry scope, so a request sees the versions
// earlier requests of the same entry staged.
func (s *pebbleStore) firstConflictKeyWith(ctx context.Context, r pebble.Reader, keys []conflictCheckKey, startTS uint64) ([]byte, bool, error) {
	if len(keys) == 0 {
		return nil, false, nil
	}
	iter, err := r.NewIter(&pebble.IterOptions{})
	if err != nil {
		return nil, false, errors.WithStack(err)
	}
	defer iter.Close()

	firstConflictIndex := len(keys)
	var firstConflictKey []byte
	var seekKey []byte
	var upperBound []byte
	preferNext := false
	linearAdvanceLimit := conflictCheckLinearAdvanceLimitFor(len(keys))
	fenceFloor := s.redisFenceConflictFloorReader(r)
	for i := 0; i < len(keys); {
		current, minOriginalIndex, next := nextConflictCheckKeyGroup(keys, i)
		ts, exists, err := s.latestCommitTSWithIter(ctx, iter, current, &seekKey, &upperBound, preferNext, linearAdvanceLimit)
		if err != nil {
			return nil, false, err
		}
		preferNext = iter.Valid()
		ts, exists, err = fenceFloor(current, ts, exists)
		if err != nil {
			return nil, false, err
		}
		if exists && ts > startTS && minOriginalIndex < firstConflictIndex {
			firstConflictIndex = minOriginalIndex
			firstConflictKey = current
		}
		i = next
	}
	if firstConflictKey == nil {
		return nil, false, nil
	}
	return firstConflictKey, true, nil
}

// checkConflictsWith rejects the mutations whose key has a version above
// startTS, reading through r (the DB, or the entry's indexed batch inside a
// Raft entry scope).
func (s *pebbleStore) checkConflictsWith(ctx context.Context, r pebble.Reader, mutations []*KVPairMutation, startTS uint64) error {
	conflictKey, found, err := s.firstConflictKeyWith(ctx, r, sortedMutationConflictKeys(mutations), startTS)
	if err != nil {
		return err
	}
	if found {
		// Record the first conflicting key's bucket only — a single
		// failing ApplyMutations corresponds to one OCC conflict
		// regardless of how many subsequent mutations would also
		// collide, which matches the Prometheus rate semantics.
		s.writeConflicts.record(WriteConflictKindWrite, classifyWriteConflictKey(conflictKey))
		return NewWriteConflictError(conflictKey)
	}
	return nil
}

// checkReadConflictsWith rejects the read keys that have a version above
// startTS, reading through r (the DB, or the entry's indexed batch inside a
// Raft entry scope).
func (s *pebbleStore) checkReadConflictsWith(ctx context.Context, r pebble.Reader, readKeys [][]byte, startTS uint64) error {
	conflictKey, found, err := s.firstConflictKeyWith(ctx, r, sortedReadConflictKeys(readKeys), startTS)
	if err != nil {
		return err
	}
	if found {
		s.writeConflicts.record(WriteConflictKindRead, classifyWriteConflictKey(conflictKey))
		return NewWriteConflictError(conflictKey)
	}
	return nil
}

// WriteConflictCountsByPrefix returns a snapshot of the OCC conflict
// counts keyed by "<kind>|<key_prefix>" (see EncodeWriteConflictLabel).
// Counts are monotonic for the lifetime of this *pebbleStore; a store
// reopen starts them back at zero, which the monitoring collector
// absorbs by rebasing its delta baseline.
func (s *pebbleStore) WriteConflictCountsByPrefix() map[string]uint64 {
	return s.writeConflicts.snapshot()
}

// WriteConflictCount is the aggregate across every (kind, key_prefix)
// bucket. Primarily useful for tests and for quick single-number
// sanity checks; Prometheus exports the per-bucket view via
// WriteConflictCountsByPrefix.
func (s *pebbleStore) WriteConflictCount() uint64 {
	return s.writeConflicts.total()
}

func (s *pebbleStore) applyMutationsBatch(b *pebble.Batch, mutations []*KVPairMutation, commitTS uint64, gateRegistration bool) error {
	encoded, err := s.encodeMutationsForBatch(mutations, commitTS, gateRegistration)
	if err != nil {
		return err
	}
	return stageEncodedMutations(b, encoded)
}

// encodedMutation is one Pebble key / value pair ready to be staged.
type encodedMutation struct {
	key   []byte
	value []byte
}

// encodeMutationsForBatch validates and encodes every mutation before any
// of them is staged, so a validation failure (an unknown op, an oversized
// value, a key colliding with a reserved meta key, an encryption error)
// leaves the batch untouched. A Raft entry scope relies on that: its batch
// is shared by every request of the entry.
func (s *pebbleStore) encodeMutationsForBatch(mutations []*KVPairMutation, commitTS uint64, gateRegistration bool) ([]encodedMutation, error) {
	if err := s.versionRetirement.validateMutations(mutations, commitTS); err != nil {
		return nil, err
	}
	encoded := make([]encodedMutation, 0, len(mutations))
	for _, mut := range mutations {
		k, err := encodePebbleUserVersionKey(mut.Key, commitTS)
		if err != nil {
			return nil, err
		}
		var v []byte

		switch mut.Op {
		case OpTypePut:
			if err := validateValueSize(mut.Value); err != nil {
				return nil, err
			}
			body, encState, encErr := s.encryptForKey(k, mut.Value, mut.ExpireAt, gateRegistration)
			if encErr != nil {
				return nil, encErr
			}
			v = encodeValue(body, false, mut.ExpireAt, encState)
		case OpTypeDelete:
			v = encodeValue(nil, true, 0, encStateCleartext)
		default:
			return nil, ErrUnknownOp
		}
		encoded = append(encoded, encodedMutation{key: k, value: v})
	}
	return encoded, nil
}

func stageEncodedMutations(b *pebble.Batch, encoded []encodedMutation) error {
	for _, m := range encoded {
		if err := b.Set(m.key, m.value, nil); err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}

// directApplyWriteOpts returns the Pebble WriteOptions used by the
// direct (non-raft) commit path. Always pebble.Sync: direct callers do
// not have raft-log replay as a durability backstop, so they must not
// be affected by ELASTICKV_FSM_SYNC_MODE=nosync.
//
// Exposed so tests can assert the non-raft path is always Sync even
// when the FSM-apply path has been reconfigured to NoSync.
func (s *pebbleStore) directApplyWriteOpts() *pebble.WriteOptions {
	return pebble.Sync
}

// raftApplyWriteOpts returns the Pebble WriteOptions used by the
// raft-apply commit path, as configured by ELASTICKV_FSM_SYNC_MODE.
func (s *pebbleStore) raftApplyWriteOpts() *pebble.WriteOptions {
	return s.fsmApplyWriteOpts
}

// ApplyMutations is the direct (non-raft) commit path. It unconditionally
// uses pebble.Sync so that callers without raft-log replay as a durability
// backstop (catalog bootstrap, admin snapshots, migrations, tests) are never
// affected by ELASTICKV_FSM_SYNC_MODE=nosync.
func (s *pebbleStore) ApplyMutations(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error {
	// gateRegistration=true: the direct path is self-originated (catalog
	// bootstrap Save, admin snapshot, migration). Stage 7a-2 refuses to
	// emit an encrypted envelope here before this load's writer
	// registration commits.
	// appliedIndex=0: direct path has no raft index; the leaf treats 0 as
	// "do not write metaAppliedIndex" so the meta key stays unchanged.
	return s.applyMutationsWithOpts(ctx, mutations, readKeys, startTS, commitTS, s.directApplyWriteOpts(), true, 0, true, false)
}

// ApplyMutationsPreservingLastCommitTS is a direct, durable write path for
// local auxiliary MVCC keys that must not advance the store-wide safe snapshot
// watermark. It still uses pebble.Sync and the direct writer-registration gate.
func (s *pebbleStore) ApplyMutationsPreservingLastCommitTS(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error {
	return s.applyMutationsWithOpts(ctx, mutations, readKeys, startTS, commitTS, s.directApplyWriteOpts(), true, 0, false, false)
}

// ApplyMutationsRaft is the raft-apply commit path. Durability is governed
// by ELASTICKV_FSM_SYNC_MODE (s.fsmApplyWriteOpts, default pebble.Sync):
// operators may opt into pebble.NoSync when the raft WAL's fsync is
// considered the authoritative durability boundary. On crash, raft-log
// replay from the last FSM snapshot re-applies any entries lost from
// Pebble's un-fsynced WAL tail.
//
// Must only be called from inside the FSM apply loop. All other call sites
// must use ApplyMutations so a nosync opt-in cannot silently drop
// acknowledged writes that have no raft backstop.
//
// Callers that have a raft entry index in hand (the kvFSM data-Apply
// path via the raftengine.ApplyIndexAware seam) SHOULD prefer
// ApplyMutationsRaftAt so the metaAppliedIndex meta key is bundled
// atomically with the data mutation — see PR #910 / B2.
func (s *pebbleStore) ApplyMutationsRaft(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error {
	// gateRegistration=false: the FSM-apply path replays committed Raft
	// entries and must stay deterministic. It may legitimately encrypt
	// before this node's own registration entry commits (design §1);
	// fail-closing here would halt the apply loop and could deadlock a
	// node whose storage entry is ordered before its registration entry.
	// appliedIndex=0: callers that have not yet been wired to the
	// raftengine.ApplyIndexAware seam (test fakes, legacy FSM impls)
	// land here; their LastAppliedIndex() will stay behind the snapshot
	// pointer and the skip optimisation will fall back to full restore
	// for them. Preferred path is ApplyMutationsRaftAt.
	return s.applyMutationsWithOpts(ctx, mutations, readKeys, startTS, commitTS, s.raftApplyWriteOpts(), false, 0, true, false)
}

// ApplyMutationsRaftAt is ApplyMutationsRaft with the raft entry
// index threaded through so the leaf can bundle metaAppliedIndex in
// the same pebble.Batch as the data mutation. See PR #910 design §2.
//
// appliedIndex==0 is treated as "no index" — the leaf will not write
// metaAppliedIndex, preserving the ApplyMutationsRaft semantics.
// Production callers (kvFSM.applyXxx with f.pendingApplyIdx) SHOULD
// pass the entry.Index value the engine delivered via SetApplyIndex.
func (s *pebbleStore) ApplyMutationsRaftAt(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS, appliedIndex uint64) error {
	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		return s.stageMutationsInRaftEntry(ctx, scope, mutations, readKeys, startTS, commitTS, appliedIndex)
	}
	return s.applyMutationsWithOpts(ctx, mutations, readKeys, startTS, commitTS, s.raftApplyWriteOpts(), false, appliedIndex, true, false)
}

func (s *pebbleStore) ApplyMutationsRaftAtFenced(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS, appliedIndex uint64) error {
	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		return s.stageMutationsInRaftEntryWithFence(ctx, scope, mutations, readKeys, startTS, commitTS, appliedIndex, true)
	}
	return s.applyMutationsWithOpts(ctx, mutations, readKeys, startTS, commitTS, s.raftApplyWriteOpts(), false, appliedIndex, true, true)
}

func (s *pebbleStore) raftApplyAlreadyLandedLocked(mutations []*KVPairMutation, commitTS uint64) (bool, error) {
	return s.raftApplyAlreadyLandedWith(s.db, mutations, commitTS)
}

// raftApplyAlreadyLandedWith is raftApplyAlreadyLandedLocked reading through
// r, which is the DB on the per-request path and the entry's indexed batch
// inside a Raft entry scope.
func (s *pebbleStore) raftApplyAlreadyLandedWith(r pebble.Reader, mutations []*KVPairMutation, commitTS uint64) (bool, error) {
	if len(mutations) == 0 {
		return false, nil
	}
	probed := false
	for _, mut := range mutations {
		if mut == nil || len(mut.Key) == 0 {
			continue
		}
		landed, err := committedVersionAtWith(r, mut.Key, commitTS)
		if err != nil || !landed {
			return false, err
		}
		probed = true
	}
	return probed, nil
}

func (s *pebbleStore) shouldWriteAppliedIndexLocked(appliedIndex uint64) (bool, error) {
	if appliedIndex == 0 {
		return false, nil
	}
	existing, present, err := s.readAppliedIndexLocked()
	if err != nil {
		return false, err
	}
	return !present || existing < appliedIndex, nil
}

func (s *pebbleStore) writeRaftApplyMetaLocked(newLastTS uint64, writeAppliedIndex bool, appliedIndex uint64, writeOpts *pebble.WriteOptions) error {
	b := s.db.NewBatch()
	defer func() { _ = b.Close() }()
	if err := setPebbleUint64InBatch(b, metaLastCommitTSBytes, newLastTS); err != nil {
		return err
	}
	if writeAppliedIndex {
		if err := setPebbleUint64InBatch(b, metaAppliedIndexBytes, appliedIndex); err != nil {
			return err
		}
	}
	return errors.WithStack(b.Commit(raftApplyMetaWriteOpts(writeAppliedIndex, writeOpts)))
}

func raftApplyMetaWriteOpts(writeAppliedIndex bool, writeOpts *pebble.WriteOptions) *pebble.WriteOptions {
	if writeAppliedIndex {
		return pebble.Sync
	}
	return writeOpts
}

func (s *pebbleStore) markRaftApplyAlreadyLandedLocked(commitTS, appliedIndex uint64, writeOpts *pebble.WriteOptions) error {
	writeAppliedIndex, err := s.shouldWriteAppliedIndexLocked(appliedIndex)
	if err != nil {
		return err
	}

	s.mtx.Lock()
	defer s.mtx.Unlock()

	newLastTS := s.lastCommitTS
	if commitTS > newLastTS {
		newLastTS = commitTS
	}
	if !writeAppliedIndex && newLastTS == s.lastCommitTS {
		return nil
	}
	if err := s.writeRaftApplyMetaLocked(newLastTS, writeAppliedIndex, appliedIndex, writeOpts); err != nil {
		return err
	}
	s.updateLastCommitTS(newLastTS)
	return nil
}

func (s *pebbleStore) staleRaftApplyFastPathLocked(mutations []*KVPairMutation, commitTS, appliedIndex uint64, writeOpts *pebble.WriteOptions) (bool, error) {
	if appliedIndex == 0 {
		return false, nil
	}
	persisted, present, err := s.readAppliedIndexLocked()
	if err != nil || !present {
		return false, err
	}
	if appliedIndex < persisted {
		return true, nil
	}
	if appliedIndex > persisted {
		return false, nil
	}
	landed, err := s.raftApplyAlreadyLandedLocked(mutations, commitTS)
	if err != nil || !landed {
		return false, err
	}
	return true, s.markRaftApplyAlreadyLandedLocked(commitTS, appliedIndex, writeOpts)
}

// checkCommitTSFence runs while the apply lock is held. Readers can use the
// applied watermark as a snapshot only if a later Raft entry cannot add a
// version at or below it.
func checkCommitTSFence(mutations []*KVPairMutation, commitTS, watermark uint64, fenced bool) error {
	if !fenced || commitTS > watermark {
		return nil
	}
	for _, mut := range mutations {
		if mut != nil && len(mut.Key) > 0 {
			return NewWriteConflictError(mut.Key)
		}
	}
	return nil
}

func (s *pebbleStore) hasCommitsAfter(startTS uint64) bool {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	return s.lastCommitTS > startTS
}

func (s *pebbleStore) checkApplyConflicts(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS uint64, force bool) error {
	return s.checkApplyConflictsWith(ctx, s.db, s.hasCommitsAfter, mutations, readKeys, startTS, force)
}

// checkApplyConflictsWith is checkApplyConflicts with the reader and the
// "any commit after startTS" predicate supplied by the caller: the DB and
// the in-memory lastCommitTS on the per-request path, the entry's indexed
// batch and a predicate that also counts the entry's staged commits inside
// a Raft entry scope.
func (s *pebbleStore) checkApplyConflictsWith(ctx context.Context, r pebble.Reader, hasCommitsAfter func(uint64) bool, mutations []*KVPairMutation, readKeys [][]byte, startTS uint64, force bool) error {
	if err := s.checkAbsenceGuardsWith(ctx, r, mutations); err != nil {
		return err
	}
	if !force && !hasCommitsAfter(startTS) && !hasNonAdvertisedMVCCDependencies(mutations, readKeys) {
		return nil
	}
	if err := s.checkConflictsWith(ctx, r, mutations, startTS); err != nil {
		return err
	}
	return s.checkReadConflictsWith(ctx, r, readKeys, startTS)
}

func (s *pebbleStore) applyMutationsWithOpts(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS uint64, writeOpts *pebble.WriteOptions, gateRegistration bool, appliedIndex uint64, advanceLastCommitTS, fenceCommitTS bool) error {
	// Serialize conflict check → batch commit so concurrent ApplyMutations
	// cannot both pass checkConflicts and then both commit. applyMu comes
	// before dbMu (see the lock ordering on pebbleStore).
	s.applyMu.Lock()
	defer s.applyMu.Unlock()

	if err := s.lockOpenDB(); err != nil {
		return err
	}
	defer s.dbMu.RUnlock()

	fastPathDone, err := s.staleRaftApplyFastPathLocked(mutations, commitTS, appliedIndex, writeOpts)
	if err != nil {
		return err
	}
	if fastPathDone {
		return nil
	}
	if err := s.versionRetirement.validateMutations(mutations, commitTS); err != nil {
		return err
	}
	watermark := s.LastCommitTS()
	if err := checkCommitTSFence(mutations, commitTS, watermark, fenceCommitTS); err != nil {
		return err
	}

	b := s.db.NewBatch()
	defer b.Close()

	// Keep OCC at the store boundary: callers pass the read snapshot via
	// startTS/readKeys, and leader-issued commit timestamps alone do not prove
	// the read set is still current.
	if err := s.checkApplyConflicts(ctx, mutations, readKeys, startTS, !advanceLastCommitTS); err != nil {
		return err
	}

	if err := s.applyMutationsBatch(b, mutations, commitTS, gateRegistration); err != nil {
		return err
	}

	return s.commitMutationBatch(b, writeOpts, commitTS, appliedIndex, watermark, advanceLastCommitTS)
}

func (s *pebbleStore) commitMutationBatch(b *pebble.Batch, writeOpts *pebble.WriteOptions, commitTS, appliedIndex, watermark uint64, advanceLastCommitTS bool) error {
	if appliedIndex != 0 && advanceLastCommitTS && commitTS > watermark {
		return s.commitIndexedRaftDataBatch(b, writeOpts, commitTS, appliedIndex)
	}

	newLastTS, unlockLastCommitTS, err := s.stageLastCommitTSInBatch(b, commitTS, advanceLastCommitTS)
	if err != nil {
		return err
	}
	defer unlockLastCommitTS()
	// Bundle metaAppliedIndex in the same batch as the data + commitTS
	// meta key so a crash either commits all three atomically or none.
	// appliedIndex==0 is the legacy / non-raft callers (ApplyMutations
	// or ApplyMutationsRaft); they leave the key unchanged.
	if err := stageAppliedIndexInBatch(b, appliedIndex); err != nil {
		return err
	}
	if err := b.Commit(writeOpts); err != nil {
		return errors.WithStack(err)
	}
	if advanceLastCommitTS {
		s.updateLastCommitTS(newLastTS)
	}

	return nil
}

// commitIndexedRaftDataBatch persists an already committed Raft entry
// while readers can take the metadata lock during WAL sync. The caller verifies that
// every staged timestamp is above the published watermark while holding
// applyMu and dbMu. The advertised watermark advances after the batch commits.
func (s *pebbleStore) commitIndexedRaftDataBatch(b *pebble.Batch, opts *pebble.WriteOptions, lastTS, appliedIndex uint64) error {
	if err := setPebbleUint64InBatch(b, metaLastCommitTSBytes, lastTS); err != nil {
		return err
	}
	if err := stageAppliedIndexInBatch(b, appliedIndex); err != nil {
		return err
	}
	if err := b.Commit(opts); err != nil {
		return errors.WithStack(err)
	}
	s.mtx.Lock()
	s.updateLastCommitTS(lastTS)
	s.mtx.Unlock()
	return nil
}

func stageAppliedIndexInBatch(b *pebble.Batch, appliedIndex uint64) error {
	if appliedIndex == 0 {
		return nil
	}
	return setPebbleUint64InBatch(b, metaAppliedIndexBytes, appliedIndex)
}

func (s *pebbleStore) stageLastCommitTSInBatch(b *pebble.Batch, commitTS uint64, advance bool) (uint64, func(), error) {
	if !advance {
		return 0, func() {}, nil
	}

	// Hold mtx across read → batch-set → commit → in-memory update so that a
	// concurrent alignCommitTS (PutAt/DeleteAt/ExpireAt) cannot advance+persist
	// metaLastCommitTS between our read and batch commit, which would let this
	// batch overwrite the meta key with a smaller value.
	s.mtx.Lock()
	newLastTS := s.lastCommitTS
	if commitTS > newLastTS {
		newLastTS = commitTS
	}
	if err := setPebbleUint64InBatch(b, metaLastCommitTSBytes, newLastTS); err != nil {
		s.mtx.Unlock()
		return 0, nil, err
	}
	return newLastTS, s.mtx.Unlock, nil
}

// DeletePrefixAt atomically deletes all visible keys matching prefix by writing
// tombstone versions at commitTS. An empty prefix deletes all keys. Keys
// matching excludePrefix are preserved. Uses an iterator-based approach that
// avoids loading values into caller memory.
//
// Like ApplyMutations, this direct-commit entry point unconditionally uses
// pebble.Sync so non-raft callers are never affected by
// ELASTICKV_FSM_SYNC_MODE=nosync. Raft-apply callers must use
// DeletePrefixAtRaft instead.
func (s *pebbleStore) DeletePrefixAt(ctx context.Context, prefix []byte, excludePrefix []byte, commitTS uint64) error {
	return s.deletePrefixesAtWithOpts(ctx, []PrefixDelete{{Prefix: prefix, ExcludePrefix: excludePrefix}}, commitTS, s.directApplyWriteOpts(), 0)
}

// DeletePrefixAtRaft is the raft-apply variant of DeletePrefixAt. Durability
// is governed by s.fsmApplyWriteOpts (ELASTICKV_FSM_SYNC_MODE). See
// ApplyMutationsRaft for the full durability argument.
//
// Callers that have a raft entry index in hand SHOULD prefer
// DeletePrefixAtRaftAt to bundle metaAppliedIndex atomically — see
// PR #910 design §2 "why both leaves".
func (s *pebbleStore) DeletePrefixAtRaft(ctx context.Context, prefix []byte, excludePrefix []byte, commitTS uint64) error {
	return s.deletePrefixesAtWithOpts(ctx, []PrefixDelete{{Prefix: prefix, ExcludePrefix: excludePrefix}}, commitTS, s.raftApplyWriteOpts(), 0)
}

// DeletePrefixAtRaftAt is DeletePrefixAtRaft with the raft entry
// index threaded through. handleDelPrefix builds an independent
// pebble.Batch separate from applyMutationsWithOpts, so the meta
// key bundle must happen here too — otherwise DEL_PREFIX entries
// would land without bumping metaAppliedIndex and silently leave
// LastAppliedIndex behind the true applied count for any workload
// that uses DEL_PREFIX. PR #910 design §2.
func (s *pebbleStore) DeletePrefixAtRaftAt(ctx context.Context, prefix []byte, excludePrefix []byte, commitTS, appliedIndex uint64) error {
	return s.DeletePrefixesAtRaftAt(ctx, []PrefixDelete{{Prefix: prefix, ExcludePrefix: excludePrefix}}, commitTS, appliedIndex)
}

func (s *pebbleStore) DeletePrefixesAtRaftAt(ctx context.Context, deletes []PrefixDelete, commitTS, appliedIndex uint64) error {
	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		return s.stagePrefixDeletesInRaftEntry(scope, deletes, commitTS, appliedIndex)
	}
	return s.deletePrefixesAtWithOpts(ctx, deletes, commitTS, s.raftApplyWriteOpts(), appliedIndex)
}

func (s *pebbleStore) deletePrefixesAtWithOpts(_ context.Context, deletes []PrefixDelete, commitTS uint64, writeOpts *pebble.WriteOptions, appliedIndex uint64) error {

	s.applyMu.Lock()
	defer s.applyMu.Unlock()

	if err := s.lockOpenDB(); err != nil {
		return err
	}
	defer s.dbMu.RUnlock()
	if len(deletes) == 0 {
		return nil
	}

	iter, err := s.newDeletePrefixesIterator(deletes)
	if err != nil {
		return errors.WithStack(err)
	}
	defer iter.Close()

	batch := s.db.NewBatch()
	defer batch.Close()

	if err := s.stageDeletePrefixes(iter, batch, deletes, commitTS); err != nil {
		return err
	}
	return s.commitDeletePrefixesBatch(batch, commitTS, writeOpts, appliedIndex)
}

func (s *pebbleStore) newDeletePrefixesIterator(deletes []PrefixDelete) (*pebble.Iterator, error) {
	return newDeletePrefixesIteratorWith(s.db, deletes)
}

func newDeletePrefixesIteratorWith(r pebble.Reader, deletes []PrefixDelete) (*pebble.Iterator, error) {
	var lowerBound []byte
	if len(deletes) == 1 && len(deletes[0].Prefix) > 0 {
		lowerBound = encodeKey(deletes[0].Prefix, math.MaxUint64)
	}
	iter, err := r.NewIter(&pebble.IterOptions{LowerBound: lowerBound})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return iter, nil
}

func (s *pebbleStore) stageDeletePrefixes(iter *pebble.Iterator, batch *pebble.Batch, deletes []PrefixDelete, commitTS uint64) error {
	for _, del := range deletes {
		if err := s.scanDeletePrefix(iter, batch, del.Prefix, del.ExcludePrefix, commitTS); err != nil {
			return err
		}
	}
	return nil
}

func (s *pebbleStore) commitDeletePrefixesBatch(batch *pebble.Batch, commitTS uint64, writeOpts *pebble.WriteOptions, appliedIndex uint64) error {
	// Persist lastCommitTS update atomically with the tombstones.
	s.mtx.Lock()
	defer s.mtx.Unlock()

	newLastTS := s.lastCommitTS
	if commitTS > newLastTS {
		newLastTS = commitTS
	}
	if err := setPebbleUint64InBatch(batch, metaLastCommitTSBytes, newLastTS); err != nil {
		return err
	}
	// Bundle metaAppliedIndex atomically with the tombstones + commitTS
	// — same rationale as applyMutationsWithOpts. appliedIndex==0 means
	// the legacy / non-raft caller path (DeletePrefixAt or
	// DeletePrefixAtRaft); leave the meta key unchanged.
	if appliedIndex > 0 {
		if err := setPebbleUint64InBatch(batch, metaAppliedIndexBytes, appliedIndex); err != nil {
			return err
		}
	}
	if err := batch.Commit(writeOpts); err != nil {
		return errors.WithStack(err)
	}
	s.updateLastCommitTS(newLastTS)
	return nil
}

func (s *pebbleStore) scanDeletePrefix(iter *pebble.Iterator, batch *pebble.Batch, prefix, excludePrefix []byte, commitTS uint64) error {
	tombstoneVal := encodeValue(nil, true, 0, encStateCleartext)

	for iter.SeekGE(encodeKey(prefix, math.MaxUint64)); iter.Valid(); {
		userKey, version, ok := nextScannableUserKey(iter)
		if !ok {
			break
		}

		action := s.classifyDeletePrefixKey(userKey, prefix, excludePrefix)
		if action == deletePrefixStop {
			break
		}
		if action == deletePrefixSkip {
			if !s.skipToNextUserKey(iter, userKey) {
				break
			}
			continue
		}

		needsTombstone, err := s.isVisibleLiveKey(iter, userKey, version, commitTS)
		if err != nil {
			return err
		}
		if needsTombstone {
			if err := s.stageRetainedPrefixTombstone(batch, userKey, commitTS, tombstoneVal); err != nil {
				return err
			}
		}
		if !s.skipToNextUserKey(iter, userKey) {
			break
		}
	}
	return nil
}

func (s *pebbleStore) stageRetainedPrefixTombstone(batch *pebble.Batch, key []byte, ts uint64, encoded []byte) error {
	if err := s.versionRetirement.validateWrite(key, nil, ts); err != nil {
		return err
	}
	return setDeletePrefixTombstone(batch, key, ts, encoded)
}

func setDeletePrefixTombstone(batch *pebble.Batch, userKey []byte, commitTS uint64, tombstoneVal []byte) error {
	k, err := encodePebbleUserVersionKey(userKey, commitTS)
	if err != nil {
		return err
	}
	return errors.WithStack(batch.Set(k, tombstoneVal, nil))
}

type deletePrefixAction int

const (
	deletePrefixProcess deletePrefixAction = iota
	deletePrefixSkip
	deletePrefixStop
)

func (s *pebbleStore) classifyDeletePrefixKey(userKey, prefix, excludePrefix []byte) deletePrefixAction {
	if len(prefix) > 0 && !bytes.HasPrefix(userKey, prefix) {
		return deletePrefixStop
	}
	if len(excludePrefix) > 0 && bytes.HasPrefix(userKey, excludePrefix) {
		return deletePrefixSkip
	}
	return deletePrefixProcess
}

// isVisibleLiveKey checks whether the key has a visible, non-tombstone,
// non-expired version at commitTS. It advances the iterator as a side effect.
//
// Sole caller is scanDeletePrefix, which uses the bool to decide
// whether DeletePrefixAt needs to write a fresh tombstone for the
// observed live key. The read path's value-header tamper guard
// (rounds 3–5 of PR #742) is therefore reproduced here: for encrypted
// entries we run cipher.Decrypt over (header bytes ‖ pebble key) AAD
// before branching on the unauthenticated tombstone / expireAt fields.
// Without this, a disk attacker who flips the tombstone bit on an
// encrypted entry would cause DeletePrefixAt to skip writing the
// deletion tombstone — the key survives the prefix delete silently
// (a write-side integrity bypass, not just a transient wrong return).
func (s *pebbleStore) isVisibleLiveKey(iter *pebble.Iterator, userKey []byte, version, commitTS uint64) (bool, error) {
	if !s.seekToVisibleVersion(iter, userKey, version, commitTS) {
		return false, nil
	}
	sv, err := decodeValue(iter.Value())
	if err != nil {
		return false, errors.WithStack(err)
	}
	// authenticateForKey authenticates the value-header bytes when the
	// entry is encrypted (cleartext entries no-op except for the
	// rebadge guard). We discard the plaintext — we only need the
	// authentication side-effect; tombstone / expireAt visibility
	// is then decided on now-trusted bytes.
	if err := s.authenticateForKey(iter.Key(), sv, sv.Value); err != nil {
		return false, err
	}
	if sv.Tombstone || (sv.ExpireAt != 0 && sv.ExpireAt <= commitTS) {
		return false, nil
	}
	retired, err := s.retiredIteratorEntry(context.Background(), iter)
	return !retired, err
}

type pebbleCompactionStats struct {
	updatedKeys      int
	deletedVersions  int
	committedDeletes bool
}

func ensureContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func (s *pebbleStore) beginCompaction(minTS uint64) (bool, error) {
	s.mtx.Lock()
	defer s.mtx.Unlock()

	if minTS <= s.effectiveMinRetainedTSLocked() {
		return false, nil
	}
	if err := s.setPendingMinRetainedTSLocked(minTS, pebble.Sync); err != nil {
		return false, err
	}
	return true, nil
}

func (s *pebbleStore) cleanupPendingCompaction(retainPending *bool) {
	if retainPending != nil && *retainPending {
		return
	}

	s.mtx.Lock()
	defer s.mtx.Unlock()
	if err := s.clearPendingMinRetainedTSLocked(pebble.Sync); err != nil {
		s.log.Error("failed to clear pending min retained timestamp", slog.Any("error", err))
	}
}

func (s *pebbleStore) commitCompactionMinRetainedTS(minTS uint64) error {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	return s.commitMinRetainedTSLocked(minTS, pebble.Sync)
}

func (s *pebbleStore) compactionWatermarks() (pending, committed uint64) {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	return s.pendingMinRetainedTS, s.minRetainedTS
}

func shouldDeleteCompactionVersion(rawKey []byte, minTS uint64, currentUserKey *[]byte, keptVisibleAtMinTS *bool, changedCurrentKey *bool) bool {
	// decodeKeyView returns a slice into rawKey – no allocation per key.
	// The slice is only valid until rawKey is overwritten by the iterator, so
	// we copy into currentUserKey using append (reusing the existing backing
	// array) only when the user key actually changes, reducing allocations to
	// O(unique-keys) instead of O(total-versions).
	userKey, version := decodeKeyView(rawKey)
	if userKey == nil {
		return false
	}
	if !bytes.Equal(*currentUserKey, userKey) {
		*currentUserKey = append((*currentUserKey)[:0], userKey...)
		*keptVisibleAtMinTS = false
		*changedCurrentKey = false
	}
	if version > minTS {
		return false
	}
	if !*keptVisibleAtMinTS {
		*keptVisibleAtMinTS = true
		return false
	}
	return true
}

func addCompactionDelete(batch *pebble.Batch, rawKey []byte, stats *pebbleCompactionStats, changedCurrentKey *bool) error {
	if err := batch.Delete(append([]byte(nil), rawKey...), pebble.NoSync); err != nil {
		return errors.WithStack(err)
	}
	if !*changedCurrentKey {
		stats.updatedKeys++
		*changedCurrentKey = true
	}
	stats.deletedVersions++
	return nil
}

func (s *pebbleStore) flushCompactionBatch(batch **pebble.Batch, stats *pebbleCompactionStats, opts *pebble.WriteOptions) error {
	batchHasDeletes := batch != nil && *batch != nil && !(*batch).Empty()
	if err := flushSnapshotBatch(s.db, batch, opts); err != nil {
		return err
	}
	if batchHasDeletes {
		stats.committedDeletes = true
	}
	return nil
}

func (s *pebbleStore) scanCompactionDeletes(ctx context.Context, minTS uint64, iter *pebble.Iterator, batch **pebble.Batch, stats *pebbleCompactionStats) error {
	var currentUserKey []byte
	keptVisibleAtMinTS := false
	changedCurrentKey := false

	for iter.First(); iter.Valid(); iter.Next() {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}

		rawKey := iter.Key()
		if isPebbleOperationalKey(rawKey) {
			continue
		}
		if !shouldDeleteCompactionVersion(rawKey, minTS, &currentUserKey, &keptVisibleAtMinTS, &changedCurrentKey) {
			continue
		}
		if err := addCompactionDelete(*batch, rawKey, stats, &changedCurrentKey); err != nil {
			return err
		}
		if compactionDeleteBatchShouldFlush(*batch) {
			if err := s.flushCompactionBatch(batch, stats, pebble.NoSync); err != nil {
				return err
			}
		}
	}
	return errors.WithStack(iter.Error())
}

func commitCompactionDeletes(batch **pebble.Batch, stats *pebbleCompactionStats) error {
	if batch == nil || *batch == nil {
		return nil
	}
	if (*batch).Empty() {
		if err := (*batch).Close(); err != nil {
			return errors.WithStack(err)
		}
		*batch = nil
		return nil
	}
	if err := commitSnapshotBatch(*batch, pebble.Sync); err != nil {
		return err
	}
	stats.committedDeletes = true
	*batch = nil
	return nil
}

func (s *pebbleStore) runCompactionGC(ctx context.Context, minTS uint64) (pebbleCompactionStats, error) {
	snap := s.db.NewSnapshot()
	defer func() { _ = snap.Close() }()

	iter, err := snap.NewIter(nil)
	if err != nil {
		return pebbleCompactionStats{}, errors.WithStack(err)
	}
	defer func() { _ = iter.Close() }()

	batch := s.db.NewBatch()
	defer func() {
		if batch != nil {
			_ = batch.Close()
		}
	}()

	stats := pebbleCompactionStats{}
	if err := s.scanCompactionDeletes(ctx, minTS, iter, &batch, &stats); err != nil {
		return stats, errors.WithStack(err)
	}
	if err := commitCompactionDeletes(&batch, &stats); err != nil {
		return stats, err
	}
	return stats, nil
}

func (s *pebbleStore) runCompactionPhase(ctx context.Context, targetMinTS uint64, resumingPending bool) (pebbleCompactionStats, error) {
	retainPending := resumingPending
	stats, err := s.runCompactionGC(ctx, targetMinTS)
	retainPending = retainPending || stats.committedDeletes
	if err != nil {
		s.cleanupPendingCompaction(&retainPending)
		return stats, err
	}

	if err := s.commitCompactionMinRetainedTS(targetMinTS); err != nil {
		s.cleanupPendingCompaction(&retainPending)
		return stats, err
	}
	return stats, nil
}

func (s *pebbleStore) Compact(ctx context.Context, minTS uint64) error {
	ctx = ensureContext(ctx)

	// Acquire locks in canonical order (maintenanceMu → dbMu → mtx) before
	// reading the effective watermark.  Taking maintenanceMu and dbMu.RLock
	// first prevents a deadlock with Restore, which takes maintenanceMu →
	// dbMu.Lock → mtx.Lock: if Compact read effectiveMinRetainedTS (mtx.RLock)
	// before acquiring maintenanceMu, Go's sync.RWMutex could block the
	// RLock when Restore has queued a pending Lock(), causing both goroutines
	// to wait on each other indefinitely.
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()

	// Hold dbMu.RLock() for the entire compaction so that concurrent Restore
	// cannot swap out s.db while the GC scan and metadata commits are in
	// progress.  Lock ordering: dbMu before mtx.
	if err := s.lockOpenDB(); err != nil {
		return err
	}
	defer s.dbMu.RUnlock()

	for {
		pending, committed := s.compactionWatermarks()
		resumingPending := pending > committed
		targetMinTS := minTS
		if resumingPending {
			// A pending watermark means an earlier compaction may have already
			// committed delete batches. Keep reads fail-closed, but do not finalize
			// the watermark until an idempotent GC pass reaches EOF.
			targetMinTS = pending
		} else if minTS <= committed {
			return nil
		}

		if !resumingPending {
			shouldRun, err := s.beginCompaction(targetMinTS)
			if err != nil {
				return err
			}
			if !shouldRun {
				return nil
			}
		}

		stats, err := s.runCompactionPhase(ctx, targetMinTS, resumingPending)
		if err != nil {
			return err
		}

		s.log.InfoContext(ctx, "compact",
			slog.Uint64("min_ts", targetMinTS),
			slog.Int("updated_keys", stats.updatedKeys),
			slog.Int("deleted_versions", stats.deletedVersions),
		)
		if targetMinTS >= minTS {
			return nil
		}
	}
}

func (s *pebbleStore) Snapshot() (Snapshot, error) {
	if s.sstIngestSnapshots {
		return s.newSSTIngestSnapshot()
	}
	if err := s.lockOpenDB(); err != nil {
		return nil, err
	}
	defer s.dbMu.RUnlock()
	snap := s.db.NewSnapshot()
	lastCommitTS, err := readPebbleSnapshotLastCommitTS(snap)
	if err != nil {
		snap.Close()
		return nil, err
	}
	return newPebbleSnapshot(snap, lastCommitTS), nil
}

// readRestoreEntry reads one entry's key-length, key bytes, and value-length
// from r. The key bytes are stored in *keyBuf (grown as needed to avoid per-entry
// allocations). Returns (kLen, vLen, eof=true, nil) on clean EOF at the key-length field.
func readRestoreEntry(r io.Reader, keyBuf *[]byte) (kLen, vLen int, eof bool, err error) {
	kLen, err = readRestoreFieldLen(r, "snapshot key", maxPebbleEncodedKeySize)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return 0, 0, true, nil
		}
		return 0, 0, false, err
	}
	if cap(*keyBuf) < kLen {
		*keyBuf = make([]byte, kLen)
	}
	if _, err = io.ReadFull(r, (*keyBuf)[:kLen]); err != nil {
		return 0, 0, false, errors.WithStack(err)
	}
	// Native Pebble snapshots ship raw on-disk bytes, which for an
	// encrypted row is value-header(9B) + envelope-overhead(34B) +
	// ciphertext. The cap must accommodate envelope overhead so a
	// plaintext written at maxSnapshotValueSize round-trips through
	// snapshot restore — without it, validateValueSize accepts the
	// plaintext but restore rejects the encrypted body with
	// ErrValueTooLarge.
	vLen, err = readRestoreFieldLen(r, "snapshot value",
		maxSnapshotValueSize+maxValueHeaderSize+encryption.EnvelopeOverhead)
	if err != nil {
		return 0, 0, false, err
	}
	return kLen, vLen, false, nil
}

func readRestoreFieldLen(r io.Reader, field string, maxSize int) (int, error) {
	var raw uint64
	if err := binary.Read(r, binary.LittleEndian, &raw); err != nil {
		return 0, errors.WithStack(err)
	}
	return restoreFieldLenInt(raw, field, maxSize)
}

func restoreFieldLenInt(raw uint64, field string, maxSize int) (int, error) {
	if raw > uint64(math.MaxInt) || int(raw) > maxSize {
		switch field {
		case "snapshot key":
			return 0, errors.WithStack(errors.Wrapf(ErrSnapshotKeyTooLarge, "length %d > %d", raw, maxSize))
		case "snapshot value":
			return 0, errors.WithStack(errors.Wrapf(ErrValueTooLarge, "length %d > %d", raw, maxSize))
		default:
			return 0, errors.WithStack(errors.Newf("%s length %d > %d", field, raw, maxSize))
		}
	}
	return int(raw), nil
}

func snapshotBatchShouldFlush(batch *pebble.Batch) bool {
	return batch.Count() >= snapshotBatchCountLimit || batch.Len() >= snapshotBatchByteLimit
}

func compactionDeleteBatchShouldFlush(batch *pebble.Batch) bool {
	return batch.Count() >= compactionDeleteBatchCountLimit || batch.Len() >= compactionDeleteBatchByteLimit
}

func commitSnapshotBatch(batch *pebble.Batch, opts *pebble.WriteOptions) error {
	if batch == nil {
		return nil
	}
	defer func() {
		_ = batch.Close()
	}()
	if batch.Empty() && (opts == nil || !opts.Sync) {
		return nil
	}
	return errors.WithStack(batch.Commit(opts))
}

func flushSnapshotBatch(db *pebble.DB, batch **pebble.Batch, opts *pebble.WriteOptions) error {
	if err := commitSnapshotBatch(*batch, opts); err != nil {
		return err
	}
	*batch = db.NewBatch()
	return nil
}

func setEncodedVersionInBatch(batch *pebble.Batch, key []byte, version VersionedValue) error {
	encodedKey, err := encodePebbleUserVersionKey(key, version.TS)
	if err != nil {
		return err
	}
	headerSize := versionValueHeaderSize(version.adoptionEpoch)
	deferred := batch.SetDeferred(len(encodedKey), headerSize+len(version.Value))
	copy(deferred.Key, encodedKey)
	// MVCC snapshot format v2 does not carry encryption_state — Stage 8 of
	// the encryption rollout (per docs/design/2026_04_29_proposed...) bumps
	// the format to v3 to round-trip encrypted entries through this path.
	// Until then, restored versions are written as cleartext and any node
	// snapshotting/restoring an encrypted dataset must use the native
	// Pebble snapshot path (snapshot_pebble.go), which ships raw bytes
	// and thus preserves the on-disk envelope verbatim.
	writeVersionHeaderBytes(deferred.Value, version.Tombstone, version.ExpireAt, encStateCleartext, version.adoptionEpoch)
	copy(deferred.Value[headerSize:], version.Value)
	return errors.WithStack(deferred.Finish())
}

// writeRestoreEntry writes one key-value entry from the stream into batch,
// reading the value bytes directly into the deferred write buffer. keyBuf must
// already contain kLen key bytes.
func writeRestoreEntry(r io.Reader, batch *pebble.Batch, keyBuf []byte, kLen, vLen int) error {
	deferred := batch.SetDeferred(kLen, vLen)
	copy(deferred.Key, keyBuf[:kLen])
	if _, err := io.ReadFull(r, deferred.Value); err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(deferred.Finish())
}

func restoreBatchLoopStep(r io.Reader, db *pebble.DB, batch **pebble.Batch, keyBuf *[]byte) (bool, error) {
	kLen, vLen, eof, err := readRestoreEntry(r, keyBuf)
	if err != nil {
		return false, err
	}
	if eof {
		return true, nil
	}
	if err := flushSnapshotBatchIfNeeded(db, batch, kLen, vLen); err != nil {
		return false, err
	}
	if err := writeRestoreEntry(r, *batch, *keyBuf, kLen, vLen); err != nil {
		return false, err
	}
	if snapshotBatchShouldFlush(*batch) {
		return false, flushSnapshotBatch(db, batch, pebble.NoSync)
	}
	return false, nil
}

func flushSnapshotBatchIfNeeded(db *pebble.DB, batch **pebble.Batch, kLen, vLen int) error {
	if !(*batch).Empty() && (*batch).Len()+kLen+vLen >= snapshotBatchByteLimit {
		return flushSnapshotBatch(db, batch, pebble.NoSync)
	}
	return nil
}

// restoreBatchLoopInto reads raw Pebble key-value entries from r and writes
// them into db using batched commits for the temp-dir atomic native restore.
func restoreBatchLoopInto(r io.Reader, db *pebble.DB) error {
	batch := db.NewBatch()
	var keyBuf []byte // reused across entries to reduce per-entry allocations

	for {
		done, err := restoreBatchLoopStep(r, db, &batch, &keyBuf)
		if done {
			break
		}
		if err != nil {
			_ = batch.Close()
			return err
		}
	}
	return commitSnapshotBatch(batch, pebble.Sync)
}

func (s *pebbleStore) Restore(r io.Reader) error {
	return s.restoreSnapshot(r, pebbleRestoreNative, nil)
}

type pebbleRestoreOrigin uint8

const (
	pebbleRestoreNative pebbleRestoreOrigin = iota
	pebbleRestoreExternalRebase
)

func (s *pebbleStore) restoreSnapshot(r io.Reader, origin pebbleRestoreOrigin, validate func(string) error) error {
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()

	// Acquire dbMu exclusively before mtx to respect the global lock ordering
	// (dbMu before mtx).  This prevents any concurrent DB read/write from
	// observing a partially swapped or closed database handle.
	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	if s.restoreFence != nil {
		return s.restoreFence
	}
	if s.db == nil {
		return s.unavailableDBError()
	}
	if err := s.checkOwnedSnapshotPinsLocked(); err != nil {
		return err
	}

	s.mtx.Lock()
	defer s.mtx.Unlock()

	return s.restoreSnapshotLocked(r, origin, validate)
}

func (s *pebbleStore) restoreSnapshotLocked(r io.Reader, origin pebbleRestoreOrigin, validate func(string) error) error {
	br := bufio.NewReader(r)
	header, err := br.Peek(len(pebbleSnapshotMagic))
	if err != nil {
		if !errors.Is(err, io.EOF) {
			return errors.WithStack(err)
		}
		if len(header) != 0 {
			return errors.New("truncated snapshot: partial magic header")
		}
		return s.restoreNativeEntriesAtomic(bytes.NewReader(nil), 0, validate)
	}

	switch {
	case bytes.Equal(header, pebbleSnapshotMagic[:]):
		// Native Pebble format: restorePebbleNativeAtomic performs a temp-dir
		// swap so the existing DB is preserved if the restore fails midway.
		return s.restorePebbleNativeAtomic(br, validate)
	case bytes.Equal(header, pebbleSSTIngestSnapshotMagic[:]):
		return s.restorePebbleSSTIngestAtomic(br, origin, validate)
	case bytes.Equal(header, mvccSnapshotMagic[:]):
		// Streaming MVCC format: restoreFromStreamingMVCC performs an atomic
		// temp-dir swap, so the existing DB is preserved until checksum
		// verification succeeds.
		return s.restoreFromStreamingMVCC(br, validate)
	default:
		return errors.WithStack(errors.Newf("unrecognized snapshot format: unknown magic header"))
	}
}

// restorePebbleNativeAtomic atomically restores a native Pebble snapshot.
// It writes all entries into a temporary sibling directory and only swaps the
// temp directory into s.dir after a full successful read, preserving the
// existing DB on any failure.
func (s *pebbleStore) restorePebbleNativeAtomic(r io.Reader, validate func(string) error) error {
	magic, ts, err := readPebbleNativeHeader(r)
	if err != nil {
		return err
	}
	if !bytes.Equal(magic[:], pebbleSnapshotMagic[:]) {
		return errors.New("invalid pebble snapshot magic header")
	}

	return s.restoreNativeEntriesAtomic(r, ts, validate)
}

func (s *pebbleStore) restoreNativeEntriesAtomic(r io.Reader, ts uint64, validate func(string) error) error {
	tmpDir, err := newRestoreStage(s.dir, "pebble-native-")
	if err != nil {
		return err
	}

	if err := writeNativeSnapshotToTempDir(r, tmpDir, ts, s.cipher != nil); err != nil {
		_ = removeRestoreStage(tmpDir)
		return err
	}

	if err := validateRestoreTempDB(tmpDir, validate); err != nil {
		return err
	}
	if err := s.swapInTempDB(tmpDir); err != nil {
		return err
	}
	return nil
}

// readPebbleNativeHeader reads the 8-byte magic and 8-byte lastCommitTS from r.
func readPebbleNativeHeader(r io.Reader) ([8]byte, uint64, error) {
	var magic [8]byte
	if _, err := io.ReadFull(r, magic[:]); err != nil {
		return magic, 0, errors.WithStack(err)
	}
	var ts uint64
	if err := binary.Read(r, binary.LittleEndian, &ts); err != nil {
		return magic, 0, errors.WithStack(err)
	}
	return magic, ts, nil
}

// makeSiblingTempDir creates a temp directory next to dir (same parent) with
// the given tag in its name. MkdirTemp leaves an empty directory; we remove
// it so that pebble.Open can create its own directory structure at that path.
func makeSiblingTempDir(dir, tag string) (string, error) {
	clean := filepath.Clean(dir)
	tmpDir, err := os.MkdirTemp(filepath.Dir(clean), filepath.Base(clean)+"-"+tag+"-*")
	if err != nil {
		return "", errors.WithStack(err)
	}
	if err := os.Remove(tmpDir); err != nil {
		return "", errors.WithStack(err)
	}
	return tmpDir, nil
}

// writeNativeSnapshotToTempDir writes batch-loop entries from r into a fresh
// Pebble database at tmpDir, persists ts as the lastCommitTS meta-key, then
// closes the database.
func writeNativeSnapshotToTempDir(r io.Reader, tmpDir string, ts uint64, disableCompression bool) error {
	opts, cache := defaultPebbleOptionsWithCache(disableCompression)
	tmpDB, err := pebble.Open(tmpDir, opts)
	if err != nil {
		cache.Unref()
		return errors.WithStack(err)
	}
	// The tmpDB is discarded once swapInTempDB renames its directory over
	// s.dir, so release this temporary open's borrowed cache reference when
	// the helper returns. The destination reopen borrows its own reference.
	defer cache.Unref()

	if err := restoreBatchLoopInto(r, tmpDB); err != nil {
		_ = tmpDB.Close()
		return err
	}

	if err := writePebbleUint64(tmpDB, metaLastCommitTSBytes, ts, pebble.Sync); err != nil {
		_ = tmpDB.Close()
		return errors.WithStack(err)
	}

	return errors.WithStack(tmpDB.Close())
}

// restoreFromStreamingMVCC restores from the in-memory MVCCStore streaming
// snapshot format (magic "EKVMVCC2") by converting each MVCC entry into
// Pebble's key encoding (userKey + inverted TS) and value encoding.
//
// Entries are written to a temporary Pebble directory and only swapped into
// place after the CRC32 checksum is verified, preserving the existing store
// on failure.
type streamingMVCCRestoreMetadata struct {
	snapshotVersion     uint32
	adoptionEpoch       uint64
	raftControl         map[string][]byte
	controlAppliedIndex uint64
	lastCommitTS        uint64
	minRetainedTS       uint64
	migrationAcks       map[migrationAckID]migrationImportAck
	migrationHLCFloors  map[uint64]uint64
	migrationPromotions map[uint64]PromotionState
	migrationReadiness  []TargetStagedReadinessState
	migrationRetired    map[uint64]struct{}
	migrationOwnership  []MigrationOwnershipState
	migrationPartitions MigrationOwnershipPartitionState
}

func readStreamingMVCCRestoreHeader(r io.Reader) (io.Reader, hash.Hash32, uint32, streamingMVCCRestoreMetadata, error) {
	version, expectedChecksum, err := readMVCCSnapshotHeader(r)
	if err != nil {
		return nil, nil, 0, streamingMVCCRestoreMetadata{}, err
	}

	hash := crc32.NewIEEE()
	body := io.TeeReader(r, hash)
	lastCommitTS, minRetainedTS, snapshotMeta, err := readMVCCSnapshotMetadata(body, version)
	if err != nil {
		return nil, nil, 0, streamingMVCCRestoreMetadata{}, err
	}
	meta := streamingMVCCRestoreMetadata{
		snapshotVersion:     version,
		raftControl:         snapshotMeta.raftControl,
		controlAppliedIndex: snapshotMeta.controlAppliedIndex,
		lastCommitTS:        lastCommitTS,
		minRetainedTS:       minRetainedTS,
		migrationAcks:       snapshotMeta.acks,
		migrationHLCFloors:  snapshotMeta.floors,
		migrationPromotions: snapshotMeta.promotions,
		migrationReadiness:  snapshotMeta.readiness,
		migrationRetired:    snapshotMeta.retired,
		migrationOwnership:  snapshotMeta.ownership,
		migrationPartitions: snapshotMeta.partitions,
	}
	meta.adoptionEpoch, err = snapshotVersionAdoptionEpoch(version, meta.raftControl)
	if err != nil {
		return nil, nil, 0, streamingMVCCRestoreMetadata{}, err
	}
	return body, hash, expectedChecksum, meta, nil
}

func writeStreamingMVCCRestoreTempDB(dir string, body io.Reader, hash hash.Hash32, expectedChecksum uint32, meta streamingMVCCRestoreMetadata, disableCompression bool) (string, error) {
	tmpDir, err := newRestoreStage(dir, "mvcc-")
	if err != nil {
		return "", errors.WithStack(err)
	}
	opts, cache := defaultPebbleOptionsWithCache(disableCompression)
	tmpDB, err := pebble.Open(tmpDir, opts)
	if err != nil {
		cache.Unref()
		return "", errors.WithStack(err)
	}
	// As in writeNativeSnapshotToTempDir, the tmpDB is discarded once the
	// directory is renamed, so drop this temporary open's borrowed cache
	// reference when the helper returns. swapInTempDB borrows its own ref.
	defer cache.Unref()
	cleanupTmp := func() {
		_ = tmpDB.Close()
		_ = removeRestoreStage(tmpDir)
	}

	if err := writeMVCCEntriesToDB(body, tmpDB, meta.snapshotVersion, meta.adoptionEpoch); err != nil {
		cleanupTmp()
		return "", err
	}
	if hash.Sum32() != expectedChecksum {
		cleanupTmp()
		return "", errors.WithStack(ErrInvalidChecksum)
	}
	if err := writeTempDBMetadata(tmpDB, meta); err != nil {
		cleanupTmp()
		return "", err
	}
	if err := tmpDB.Close(); err != nil {
		_ = removeRestoreStage(tmpDir)
		return "", errors.WithStack(err)
	}
	return tmpDir, nil
}

func (s *pebbleStore) restoreFromStreamingMVCC(r io.Reader, validate func(string) error) error {
	body, hash, expectedChecksum, meta, err := readStreamingMVCCRestoreHeader(r)
	if err != nil {
		return err
	}

	tmpDir, err := writeStreamingMVCCRestoreTempDB(s.dir, body, hash, expectedChecksum, meta, s.cipher != nil)
	if err != nil {
		return err
	}
	if err := validateRestoreTempDB(tmpDir, validate); err != nil {
		return err
	}
	return s.swapInTempDB(tmpDir)
}

// writeMVCCEntriesToDB reads MVCC snapshot entries from body and writes them
// into the given Pebble database using batched commits.
func writeMVCCEntriesToDB(body io.Reader, db *pebble.DB, formatVersion uint32, adoptionCeiling uint64) error {
	batch := db.NewBatch()
	for {
		key, versions, eof, err := readMVCCSnapshotEntry(body, formatVersion, adoptionCeiling)
		if err != nil {
			_ = batch.Close()
			return err
		}
		if eof {
			break
		}
		for _, v := range versions {
			if err := setEncodedVersionInBatch(batch, key, v); err != nil {
				_ = batch.Close()
				return err
			}
			if snapshotBatchShouldFlush(batch) {
				if err := flushSnapshotBatch(db, &batch, pebble.NoSync); err != nil {
					return err
				}
			}
		}
	}
	return commitSnapshotBatch(batch, pebble.Sync)
}

// swapInTempDB closes the current DB and atomically exchanges its directory
// with tmpDir. The old directory remains as a same-filesystem rollback point
// until the replacement has opened and its metadata has been verified.
func (s *pebbleStore) swapInTempDB(tmpDir string) error {
	return s.swapInTempDBWithMetadata(tmpDir, nil)
}

func (s *pebbleStore) swapInTempDBWithMetadata(tmpDir string, expected *pebbleSnapshotMetadata) error {
	return s.installRestoredDB(tmpDir, expected, s.syncRestoreDir)
}

func (s *pebbleStore) installRestoredDB(tmpDir string, expected *pebbleSnapshotMetadata, syncDirectory func(string) error) (retErr error) {
	// Once Close has consumed the handle, only a successfully reopened DB
	// can serve reads. Keep the original cause for marker reads and retries.
	defer func() {
		if retErr != nil && s.db == nil {
			s.restoreFence = errors.Wrap(retErr, "Pebble restore requires reopen")
		}
	}()
	backupDir, err := s.prepareRestoreBackup(tmpDir)
	if err != nil {
		_ = removeRestoreStage(tmpDir)
		return err
	}
	tmpDir, err = s.moveRestorePredecessor(tmpDir, backupDir)
	if err != nil {
		return err
	}
	if err := s.installRestoreCandidate(tmpDir, backupDir, expected, syncDirectory); err != nil {
		if errors.Is(err, errRestoreConfirmation) {
			return errors.Join(err, s.closeStoreDB())
		}
		return errors.Join(err, s.restoreSwapBackup(backupDir, syncDirectory))
	}
	if err := removeAcceptedRestoreBackup(s.dir, backupDir); err != nil {
		s.log.Warn("failed to remove restore backup", "path", backupDir, "error", err)
	}
	return nil
}

func (s *pebbleStore) prepareRestoreBackup(tmpDir string) (string, error) {
	backupDir, err := makeSiblingTempDir(s.dir, "restore-backup")
	if err != nil {
		return "", err
	}
	// Bind cleanup to this exact backup name. On restart a renamed
	// independent sibling cannot qualify merely by containing a Pebble DB.
	backupIdentity := filepath.Base(backupDir)
	if err := markPebbleOwner(tmpDir, "candidate/"+backupIdentity); err != nil {
		return "", err
	}
	if err := ensurePebbleDBIdentity(tmpDir, s.dir); err != nil {
		return "", err
	}
	if err := syncRestoreDirectory(tmpDir); err != nil {
		return "", err
	}
	if err := markPebbleOwner(s.dir, restoreBackupIdentity(s.dir, backupDir)); err != nil {
		return "", err
	}
	if err := syncRestoreDirectory(s.dir); err != nil {
		return "", err
	}
	return backupDir, nil
}

func (s *pebbleStore) moveRestorePredecessor(tmpDir, backupDir string) (string, error) {
	if err := s.closeStoreDB(); err != nil {
		_ = removeRestoreStage(tmpDir)
		return "", errors.WithStack(err)
	}
	if err := s.renameToRestoreBackup(backupDir); err != nil {
		_ = removeRestoreStage(tmpDir)
		return "", errors.Join(errors.WithStack(err), s.reopenStoreDB(s.dir))
	}
	if filepath.Dir(tmpDir) == restoreWorkDir(s.dir) {
		tmpDir = filepath.Join(restoreWorkDir(backupDir), filepath.Base(tmpDir))
	}
	// If marker allocation fails (including ENOSPC), the live name is
	// still absent. Recovery can only reopen the marked predecessor.
	if err := s.markRollback(backupDir); err != nil {
		return "", err
	}
	if err := syncRestoreDirectory(filepath.Dir(s.dir)); err != nil {
		return "", err
	}
	return tmpDir, nil
}

// A second opener can claim the generated name after MkdirTemp releases
// it. Check the permanent claim and perform the rename under the same lock
// that protects creation of a backup-shaped store's lifecycle lock.
func (s *pebbleStore) renameToRestoreBackup(backup string) error {
	guard, err := lockSnapshotNamespace(backup)
	if err != nil {
		return err
	}
	defer guard.Close()
	claimed, err := independentPebbleClaim(backup)
	if err != nil || claimed {
		return errors.Join(err, errors.New("Pebble restore backup name already claimed"))
	}
	return s.renameRestoreDir(s.dir, backup)
}

func (s *pebbleStore) installRestoreCandidate(tmpDir, backupDir string, expected *pebbleSnapshotMetadata, syncDirectory func(string) error) error {
	if err := s.renameRestoreDir(tmpDir, s.dir); err != nil {
		_ = removeRestoreStage(tmpDir)
		return errors.WithStack(err)
	}
	if err := s.reopenStoreDB(s.dir); err != nil {
		return err
	}
	lastCommitTS, minRetainedTS, pendingMinRetainedTS, err := s.metadataAfterSwap(expected)
	if err != nil {
		return err
	}
	// These loaders replace in-memory admission and retirement indexes under
	// the restore locks. Keep the predecessor indexes until the swap is durable.
	admission, retirement := s.migrationAdmission, s.versionRetirement
	readinessStates, err := s.loadMigrationAndRetirementMetadata()
	if err == nil {
		err = s.syncInstalledDB(syncDirectory)
	}
	if err != nil {
		s.migrationAdmission, s.versionRetirement = admission, retirement
		return err
	}
	// Recovery prefers the predecessor until acceptance is durable.
	if err := acceptRestore(backupDir, syncDirectory); err != nil {
		s.migrationAdmission, s.versionRetirement = admission, retirement
		return err
	}
	s.lastCommitTS = lastCommitTS
	s.minRetainedTS = minRetainedTS
	s.pendingMinRetainedTS = pendingMinRetainedTS
	s.migrationReadinessCache = readinessStates
	return nil
}

func (s *pebbleStore) syncInstalledDB(syncDirectory func(string) error) error {
	if err := s.db.LogData(nil, pebble.Sync); err != nil {
		return errors.Wrap(err, "sync installed Pebble database")
	}
	if err := syncDirectory(s.dir); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(s.dir))
}

func (s *pebbleStore) reopenStoreDB(dir string) error {
	opts, cache := defaultPebbleOptionsWithCache(s.cipher != nil)
	opts.ErrorIfNotExists = true
	opts.ReadOnly = s.restoreFence != nil
	opts.FS = pebbleLockFS{opts.FS}
	db, err := pebble.Open(dir, opts)
	if err != nil {
		cache.Unref()
		return errors.WithStack(err)
	}
	s.db = db
	s.cache = cache
	return nil
}

func (s *pebbleStore) restoreSwapBackup(backupDir string, syncDirectory func(string) error) error {
	closeErr := s.closeStoreDB()
	if err := finishRestoreRollback(s.dir, backupDir, s.renameRestoreDir); err != nil {
		return errors.Join(closeErr, err)
	}
	s.restoreFence = errors.Wrap(syncDirectory(filepath.Dir(s.dir)), "sync Pebble restore rollback; reopen required")
	openErr := s.reopenStoreDB(s.dir)
	if openErr == nil && s.restoreFence == nil {
		return errors.Join(closeErr, errors.WithStack(removePebbleArtifact(restoreWorkDir(s.dir), restoreWorkName)))
	}
	return errors.Join(closeErr, s.restoreFence, openErr)
}

func (s *pebbleStore) metadataAfterSwap(expected *pebbleSnapshotMetadata) (uint64, uint64, uint64, error) {
	if expected == nil {
		lastCommitTS, err := s.findMaxCommitTS()
		if err != nil {
			return 0, 0, 0, err
		}
		minRetainedTS, err := s.findMinRetainedTS()
		if err != nil {
			return 0, 0, 0, err
		}
		pendingMinRetainedTS, err := s.findPendingMinRetainedTS()
		return lastCommitTS, minRetainedTS, pendingMinRetainedTS, err
	}
	if err := verifyPebbleSnapshotMetadata(s.db, *expected); err != nil {
		return 0, 0, 0, err
	}
	return expected.LastCommitTS, expected.MinRetainedTS, expected.PendingMinRetainedTS, nil
}

func (s *pebbleStore) Close() error {
	s.maintenanceMu.Lock()
	defer s.maintenanceMu.Unlock()
	// Acquire dbMu exclusively so that all in-flight DB operations finish
	// before we close the database.  Lock ordering: dbMu before mtx.
	s.dbMu.Lock()
	defer s.dbMu.Unlock()
	if err := s.checkOwnedSnapshotPinsLocked(); err != nil {
		return err
	}
	s.mtx.Lock()
	err := s.closeStoreDB()
	s.restoreFence = pebble.ErrClosed
	s.mtx.Unlock()
	if s.lifecycleLock != nil {
		err = errors.Join(err, s.lifecycleLock.Close(), s.parent.close())
		s.lifecycleLock = nil
	}
	return err
}

// Cached checks and out-of-scope staging errors can run without a DB lock.
func (s *pebbleStore) restoreErrorOr(other error) error {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if s.restoreFence != nil {
		return s.restoreFence
	}
	return other
}

// lockOpenDB holds dbMu for reading on success. A failed restore can retain
// the lifecycle lock after consuming the last usable Pebble handle.
func (s *pebbleStore) lockOpenDB() error {
	s.dbMu.RLock()
	if s.db == nil {
		err := s.unavailableDBError()
		s.dbMu.RUnlock()
		return err
	}
	return nil
}

// Called with dbMu held and no open DB.
func (s *pebbleStore) unavailableDBError() error {
	if s.restoreFence != nil {
		return s.restoreFence
	}
	return pebble.ErrClosed
}

// Called before publication or with dbMu held exclusively. Restore may replace
// the DB several times while the store retains its lifecycle lock.
func (s *pebbleStore) closeStoreDB() error {
	var err error
	if s.db != nil {
		err = s.db.Close()
		s.db = nil
	}
	// Release this store's borrowed block-cache reference after Pebble has
	// dropped its internal handle. The process base reference keeps the shared
	// cache alive for other stores; nil prevents a second Close from unrefing
	// this store's reference twice.
	if s.cache != nil {
		s.cache.Unref()
		s.cache = nil
	}
	return errors.WithStack(err)
}

// BlockCacheCapacityBytes returns the configured maximum size of the
// underlying Pebble block cache in bytes, or 0 if the store is closed /
// mid-restore. Exported for the monitoring collector so operators can graph
// configured capacity alongside current usage.
func (s *pebbleStore) BlockCacheCapacityBytes() int64 {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if s.cache == nil {
		return 0
	}
	return s.cache.MaxSize()
}

// Metrics returns a snapshot of the underlying Pebble DB's operational
// metrics (LSM shape, compaction debt, memtable, block cache). The
// return value is a freshly allocated *pebble.Metrics owned by the
// caller.
//
// Returns nil before the first Open, after Close, or after a failed Open left
// s.db unset. Callers during an in-flight Restore block on dbMu (which Restore
// holds exclusively) rather than observing a partially replaced DB.
//
// Safe for concurrent use: takes the dbMu read lock to protect against
// Restore swapping the DB pointer.
func (s *pebbleStore) Metrics() *pebble.Metrics {
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if s.db == nil {
		return nil
	}
	return s.db.Metrics()
}
