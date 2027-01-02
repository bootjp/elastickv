package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"io"

	"github.com/bootjp/elastickv/internal/memcomparable"
	"github.com/cockroachdb/errors"
)

// txnInternalKeyPrefix is the common prefix for all transaction internal keys
// (locks, intents, commit records, rollback records, metadata).
// NOTE: this must match kv.TxnKeyPrefix ("!txn|"). The two cannot share a
// single definition due to the store→kv import cycle.
var txnInternalKeyPrefix = []byte("!txn|")

// Attempt receipts are committed metadata. V5 retains the physical item
// primary so protected exports can verify receipt ownership.
const (
	TxnAttemptReceiptPrefix      = "!txn|meta|attempt|"
	DynamoItemReceiptPrefix      = "!txn|meta|ddb-item|"
	dynamoItemReceiptKeyEnvelope = 51 // receipt namespace prefix plus a SHA-256 digest
)

// DynamoItemReceiptKey binds a V5 receipt to its physical item primary.
func DynamoItemReceiptKey(primary []byte) []byte {
	digest := sha256.Sum256(primary)
	key := append([]byte(DynamoItemReceiptPrefix), primary...)
	return append(key, digest[:]...)
}

// DynamoItemReceiptPrimary returns a digest-verified primary for receipt routing.
func DynamoItemReceiptPrimary(key []byte) []byte {
	body, ok := bytes.CutPrefix(key, []byte(DynamoItemReceiptPrefix))
	if !ok || len(body) <= sha256.Size {
		return nil
	}
	primary := body[:len(body)-sha256.Size]
	if !bytes.HasPrefix(primary, []byte("!ddb|item|")) {
		return nil
	}
	digest := sha256.Sum256(primary)
	if !bytes.Equal(digest[:], body[len(primary):]) {
		return nil
	}
	return primary
}

// ValidDynamoItemKeySuffix checks the physical hash and range key encoding.
// An ordered item has a complete hash segment and an optional range segment.
// Legacy items have two canonical URL-base64 segments and retain the separator
// even if there is no range key.
func ValidDynamoItemKeySuffix(tail []byte) bool {
	if bytes.IndexByte(tail, 0) >= 0 {
		var scratch [128]byte
		_, rest, ok := memcomparable.ConsumeSegment(scratch[:0], tail)
		if !ok || len(rest) == 0 {
			return ok
		}
		_, rest, ok = memcomparable.ConsumeSegment(scratch[:0], rest)
		return ok && len(rest) == 0
	}
	hash, rangeKey, ok := bytes.Cut(tail, []byte("|"))
	return ok && validDynamoLegacyKeySegment(hash) && validDynamoLegacyKeySegment(rangeKey)
}

func validDynamoLegacyKeySegment(segment []byte) bool {
	if bytes.ContainsAny(segment, "\r\n") {
		return false
	}
	_, err := base64.RawURLEncoding.Strict().DecodeString(string(segment))
	return err == nil
}

func isTxnAttemptReceipt(key []byte) bool {
	return bytes.HasPrefix(key, []byte(TxnAttemptReceiptPrefix)) || bytes.HasPrefix(key, []byte(DynamoItemReceiptPrefix))
}

// txnLockKeyPrefix must match kv's txn lock namespace. Migration exports skip
// these in-flight lock records so a target range never imports a stale lock.
var txnLockKeyPrefix = []byte("!txn|lock|")

var ErrKeyNotFound = errors.New("not found")
var ErrUnknownOp = errors.New("unknown op")
var ErrNotSupported = errors.New("not supported")
var ErrInvalidChecksum = errors.New("invalid checksum")
var ErrWriteConflict = errors.New("write conflict")
var ErrExpired = errors.New("expired")
var ErrReadTSCompacted = errors.New("read timestamp has been compacted")
var ErrSnapshotKeyTooLarge = errors.New("mvcc snapshot key too large")
var ErrSnapshotVersionCountTooLarge = errors.New("mvcc snapshot version count too large")
var ErrValueTooLarge = errors.New("value too large")
var ErrInvalidExportCursor = errors.New("invalid export cursor")

// ErrInvalidReadinessState marks a target-staged-readiness state that fails
// validation. Validation is a pure function of the request, so every replica
// reaches the same verdict for the same entry: apply must return it as an
// ordinary rejection rather than halting the group over one malformed RPC.
var ErrInvalidReadinessState = errors.New("invalid target staged readiness state")

// ErrInvalidExportBudget rejects an export asked for with no version budget.
// Answering Done for a zero budget lets a migration driver record a non-empty
// bracket as fully copied and move on to cutover, so the completion signal must
// never be the answer to "you gave me nothing to fill".
var ErrInvalidExportBudget = errors.New("migration export requires a positive version budget")
var ErrImportBatchGap = errors.New("migration import batch gap")

// ErrInvalidImportVersion marks a migration import version that is malformed
// on its face (zero commit_ts, a tombstone carrying a value or expire_at).
// It is a property of the request bytes, so every replica applying the same
// Raft entry reaches the same verdict -- which is what lets kv/fsm classify
// it as an ordinary apply error instead of halting the apply loop.
var ErrInvalidImportVersion = errors.New("invalid migration import version")

// validateValueSize returns ErrValueTooLarge when the value exceeds maxSnapshotValueSize.
func validateValueSize(value []byte) error {
	if len(value) > maxSnapshotValueSize {
		return errors.Wrapf(ErrValueTooLarge, "value length %d > %d", len(value), maxSnapshotValueSize)
	}
	return nil
}

type WriteConflictError struct {
	key []byte
}

func NewWriteConflictError(key []byte) error {
	return &WriteConflictError{key: bytes.Clone(key)}
}

func WriteConflictKey(err error) ([]byte, bool) {
	var conflictErr *WriteConflictError
	if !errors.As(err, &conflictErr) {
		return nil, false
	}
	return bytes.Clone(conflictErr.key), true
}

func (e *WriteConflictError) Error() string {
	return ErrWriteConflict.Error()
}

func (e *WriteConflictError) Unwrap() error {
	return ErrWriteConflict
}

type KVPair struct {
	Key          []byte
	Value        []byte
	RouteGroupID uint64
}

// PrefixDelete describes one prefix tombstone operation in a batched apply.
type PrefixDelete struct {
	Prefix        []byte
	ExcludePrefix []byte
}

// MVCCVersion is a raw committed MVCC version for range migration.
// Unlike scan results, it preserves tombstones and TTL expiry metadata.
type MVCCVersion struct {
	Key       []byte
	CommitTS  uint64
	Tombstone bool
	Value     []byte
	KeyFamily uint32
	ExpireAt  uint64
}

// ExportVersionsOptions selects a raw MVCC-version export window.
type ExportVersionsOptions struct {
	StartKey             []byte
	EndKey               []byte
	MinCommitTSExclusive uint64
	MaxCommitTSInclusive uint64
	// ReadTS asks export to enforce the same retention watermark as GetAt/ScanAt.
	ReadTS          uint64
	Cursor          []byte
	MaxVersions     int
	MaxBytes        uint64
	MaxScannedBytes uint64
	KeyFamily       uint32
	AcceptKey       func([]byte) bool
	AcceptVersion   func(key []byte, value []byte) bool
}

// ExportVersionsResult is one resumable chunk of raw MVCC versions.
type ExportVersionsResult struct {
	Versions      []MVCCVersion
	NextCursor    []byte
	Done          bool
	ScannedBytes  uint64
	ExportedBytes uint64
	AcceptedRows  uint64
}

// ImportVersionsOptions applies one idempotent migration-import batch.
type ImportVersionsOptions struct {
	JobID                uint64
	OnlineSequence       uint64
	OnlineDigest         [32]byte
	OnlineSourceIdentity MigrationCaptureIdentity
	OnlineSourceIndex    uint64
	// AppliedIndex is the optional Raft entry index to bundle with Pebble
	// import batches as metaAppliedIndex. Zero leaves the meta key unchanged.
	AppliedIndex uint64
	BracketID    uint64
	BatchSeq     uint64
	Versions     []MVCCVersion
	Cursor       []byte
}

// ImportVersionsResult reports the cursor durably acknowledged by the target.
type ImportVersionsResult struct {
	AckedCursor   []byte
	MaxImportedTS uint64
	Duplicate     bool
}

// PromoteVersionsOptions atomically copies staged MVCC versions to their
// target keys and physically removes the staged versions.
type PromoteVersionsOptions struct {
	OnlineGuard *OnlineMaintenanceGuard
	JobID       uint64
	// AppliedIndex is the optional Raft entry index to bundle with Pebble
	// promotion batches as metaAppliedIndex. Zero leaves the meta key unchanged.
	AppliedIndex    uint64
	StartKey        []byte
	EndKey          []byte
	Cursor          []byte
	MaxVersions     int
	MaxBytes        uint64
	MaxScannedBytes uint64
	TargetKey       func(stagedKey []byte) ([]byte, bool)
}

// PromoteVersionsResult reports one resumable staged-version promotion chunk.
type PromoteVersionsResult struct {
	NextCursor        []byte
	Done              bool
	PromotedRows      uint64
	TotalPromotedRows uint64
	PromotedBytes     uint64
	MaxPromotedTS     uint64
	ScannedBytes      uint64
}

// PromotionState is the target-local durable cursor for staged data promotion.
type PromotionState struct {
	Cursor        []byte
	Done          bool
	PromotedRows  uint64
	MaxPromotedTS uint64
	LastError     string
}

// CleanupVersionsOptions physically removes exact committed versions selected
// by the migration bracket filter. It is cursor-resumable and is used only
// after ownership has moved or while abandoning an unpublished migration.
type CleanupVersionsOptions struct {
	OnlineGuard     *OnlineMaintenanceGuard
	JobID           uint64
	AppliedIndex    uint64
	StartKey        []byte
	EndKey          []byte
	Cursor          []byte
	MaxCommitTS     uint64
	MaxVersions     int
	MaxBytes        uint64
	MaxScannedBytes uint64
	KeyFamily       uint32
	AcceptVersion   func(key, value []byte) bool
}

// CleanupVersionsResult reports one bounded physical-delete chunk.
type CleanupVersionsResult struct {
	NextCursor   []byte
	Done         bool
	DeletedRows  uint64
	DeletedBytes uint64
	ScannedBytes uint64
}

// TargetStagedReadinessState is a target-local guard that makes a target voter
// fail closed for a moving route until it has either the staged descriptor or
// the cleared descriptor with the retained write timestamp floor.
type TargetStagedReadinessState struct {
	JobID                  uint64
	RouteStart             []byte
	RouteEnd               []byte
	ExpectedCutoverVersion uint64
	MigrationJobID         uint64
	MinWriteTSExclusive    uint64
	Armed                  bool
	SourceWriteFence       bool
	SourceReadFence        bool
	RetentionPinTS         uint64
	TrackWrites            bool
	MinAdmittedTS          uint64
	// TransferSizeGuardVersion explicitly opts this source interval into
	// deterministic transfer-size admission; legacy trackers leave it zero.
	TransferSizeGuardVersion uint32
}

// MigrationPromoter is implemented by stores that can promote staged range
// migration data into the live keyspace.
type MigrationPromoter interface {
	PromoteVersions(ctx context.Context, opts PromoteVersionsOptions) (PromoteVersionsResult, error)
}

// MigrationCleaner removes source or abandoned target versions and the
// per-job migration proof records through the Raft apply path.
type MigrationCleaner interface {
	CleanupVersions(ctx context.Context, opts CleanupVersionsOptions) (CleanupVersionsResult, error)
	ClearMigrationState(ctx context.Context, jobID, appliedIndex uint64) error
}

// MigrationRetirementReader proves that cleanup permanently fenced the job.
// Retirement witnesses are independent of live guards, pins and progress.
type MigrationRetirementReader interface {
	MigrationRetired(context.Context, uint64) (bool, error)
}

// MigrationPromotionStateReader reads target-local staged promotion state.
type MigrationPromotionStateReader interface {
	MigrationPromotionState(ctx context.Context, jobID uint64) (PromotionState, bool, error)
}

// MigrationTargetReadinessWriter persists a target-local staged-readiness
// guard through the target Raft group.
type MigrationTargetReadinessWriter interface {
	ApplyTargetStagedReadiness(ctx context.Context, state TargetStagedReadinessState) error
}

// MigrationTargetReadinessRaftWriter persists a target-local readiness guard
// from the Raft apply loop while bundling the applied index with that update.
type MigrationTargetReadinessRaftWriter interface {
	ApplyTargetStagedReadinessAt(ctx context.Context, state TargetStagedReadinessState, appliedIndex uint64) error
}

// MigrationTargetReadinessReader reads retained target-local readiness guards.
type MigrationTargetReadinessReader interface {
	MigrationTargetReadinessStates(ctx context.Context) ([]TargetStagedReadinessState, error)
}

// MigrationImportMetadataReader reports whether target-local import proof
// metadata remains for a migration job.
type MigrationImportMetadataReader interface {
	MigrationImportMetadataPresent(ctx context.Context, jobID uint64) (bool, error)
}

// OpType describes a mutation kind.
type OpType int

const (
	OpTypePut OpType = iota
	OpTypeDelete
)

var Tombstone = []byte{0x00}

const scanResultCapacityLimit = 1024

func boundedScanResultCapacity(limit int) int {
	if limit <= 0 {
		return 0
	}
	if limit > scanResultCapacityLimit {
		return scanResultCapacityLimit
	}
	return limit
}

// HybridClock provides monotonically increasing timestamps (HLC).
type HybridClock interface {
	Now() uint64
}

// RetentionController exposes the minimum timestamp still retained by a store
// after MVCC compaction. Reads older than this watermark may fail with
// ErrReadTSCompacted.
type RetentionController interface {
	MinRetainedTS() uint64
	SetMinRetainedTS(ts uint64)
}

// Snapshot streams a consistent point-in-time store image to a writer.
// Implementations may back this with a temp file or an engine-native snapshot.
type Snapshot interface {
	io.WriterTo
	io.Closer
}

// VersionPresenceReader reports whether a key has any committed version at or
// before a read timestamp, including tombstones and expired values.
type VersionPresenceReader interface {
	VersionExistsAtOrBefore(ctx context.Context, key []byte, ts uint64) (bool, error)
}

// ReverseKeyRowScanner scans visible keys in descending order. Returned rows
// contain keys only so callers can reuse range merging without loading values.
type ReverseKeyRowScanner interface {
	ReverseScanKeyRowsAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*KVPair, error)
}

// PhysicalLimitScanner supports scans in both directions with separate
// budgets for visible rows and physical work. The boolean is true if
// the physical limit was reached or a remote scan cannot enforce it.
type PhysicalLimitScanner interface {
	ScanAtPhysicalLimit(ctx context.Context, start []byte, end []byte, visibleLimit, physicalLimit int, ts uint64) ([]*KVPair, bool, error)
	ReverseScanAtPhysicalLimit(ctx context.Context, start []byte, end []byte, visibleLimit, physicalLimit int, ts uint64) ([]*KVPair, bool, error)
}

// AsPhysicalLimitScanner checks both directions on the supplied store.
// The caller decides how to handle stores without that capability.
func AsPhysicalLimitScanner(st MVCCStore) (PhysicalLimitScanner, bool) {
	scanner, ok := st.(PhysicalLimitScanner)
	return scanner, ok
}

// VersionedValueReader reads a live record and its commit timestamp together.
type VersionedValueReader interface {
	GetVersionAt(ctx context.Context, key []byte, ts uint64) (VersionedValue, error)
}

// GetVersionAt returns the live record visible at ts. A local engine also
// returns its absolute expiry. Missing, expired and deleted records return
// ErrKeyNotFound.
func GetVersionAt(ctx context.Context, st MVCCStore, key []byte, ts uint64) (VersionedValue, error) {
	reader, ok := st.(VersionedValueReader)
	if !ok {
		return VersionedValue{}, ErrNotSupported
	}
	record, err := reader.GetVersionAt(ctx, key, ts)
	return record, errors.WithStack(err)
}

// MVCCStore extends Store with multi-version concurrency control helpers.
// The interface is timestamp-explicit; callers must supply the snapshot or
// commit timestamp for every operation.
type MVCCStore interface {
	// GetAt returns the newest version whose commit timestamp is <= ts.
	GetAt(ctx context.Context, key []byte, ts uint64) ([]byte, error)
	// ExistsAt reports whether a visible, non-tombstone version exists at ts.
	ExistsAt(ctx context.Context, key []byte, ts uint64) (bool, error)
	// ScanAt returns versions visible at the given timestamp.
	ScanAt(ctx context.Context, start []byte, end []byte, limit int, ts uint64) ([]*KVPair, error)
	// ScanKeysAt returns keys with visible versions at the given timestamp.
	ScanKeysAt(ctx context.Context, start []byte, end []byte, limit int, ts uint64) ([][]byte, error)
	// ReverseScanAt returns visible versions in descending key order for keys in [start, end).
	ReverseScanAt(ctx context.Context, start []byte, end []byte, limit int, ts uint64) ([]*KVPair, error)
	// PutAt commits a value at the provided commit timestamp and optional expireAt.
	PutAt(ctx context.Context, key []byte, value []byte, commitTS uint64, expireAt uint64) error
	// DeleteAt commits a tombstone at the provided commit timestamp.
	DeleteAt(ctx context.Context, key []byte, commitTS uint64) error
	// PutWithTTLAt stores a value with a precomputed expireAt (HLC) at the given commit timestamp.
	PutWithTTLAt(ctx context.Context, key []byte, value []byte, commitTS uint64, expireAt uint64) error
	// ExpireAt sets/renews TTL using a precomputed expireAt (HLC) at the given commit timestamp.
	ExpireAt(ctx context.Context, key []byte, expireAt uint64, commitTS uint64) error
	// LatestCommitTS returns the commit timestamp of the newest version.
	// The boolean reports whether the key has any version.
	LatestCommitTS(ctx context.Context, key []byte) (uint64, bool, error)
	// CommittedVersionAt reports whether a committed version stamped
	// EXACTLY commitTS exists for key. Unlike GetAt (newest version
	// <= ts) this is an exact-timestamp existence check, used by the
	// one-phase transaction idempotency probe to ask whether the previous
	// attempt may have landed. A leader handoff can assign the same timestamp
	// to distinct attempts, so an exact hit alone does not identify the retry.
	// A tombstone
	// counts as a landed version (the attempt committed a delete). See
	// docs/design/2026_05_21_proposed_txn_secondary_idempotency.md.
	CommittedVersionAt(ctx context.Context, key []byte, commitTS uint64) (bool, error)
	// ApplyMutations atomically validates and appends the provided mutations.
	// It must return ErrWriteConflict if any mutation key or any read key has
	// a newer commit timestamp than startTS. readKeys carries the transaction's
	// read set for read-write conflict detection; pass nil when no read set
	// validation is needed.
	//
	// Isolation guarantees vary by transaction topology:
	//
	//   Single-shard transactions: readKeys are included in the Raft log entry
	//   and validated atomically under the FSM's applyMu lock alongside
	//   write-write conflict detection. The adapter's pre-Raft validateReadSet
	//   call is kept as a fast-fail optimization but the FSM check is
	//   authoritative. No TOCTOU window; full SSI.
	//
	//   Multi-shard (2PC) write shards: readKeys are included in the
	//   PREPARE Raft entry and validated atomically under the FSM's applyMu
	//   lock. No TOCTOU window; full SSI.
	//
	//   Multi-shard (2PC) read-only shards: validated via a linearizable
	//   read barrier followed by LatestCommitTS outside the FSM lock. A
	//   small TOCTOU window exists between the barrier and the check.
	ApplyMutations(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error
	// ApplyMutationsRaft is the raft-apply variant of ApplyMutations. It
	// carries identical MVCC semantics but is governed by the FSM-commit
	// sync-mode knob (ELASTICKV_FSM_SYNC_MODE). Callers MUST only use this
	// when the write is part of a raft-log apply — the raft WAL is the
	// durability backstop that makes an un-fsynced Pebble write safe.
	//
	// Direct (non-raft) callers (catalog bootstrap, admin snapshots,
	// migrations, tests) must use ApplyMutations, which is always
	// pebble.Sync and therefore safe without raft-log replay.
	ApplyMutationsRaft(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error
	// ApplyMutationsRaftAt is ApplyMutationsRaft with the raft entry
	// index threaded through. The leaf bundles metaAppliedIndex in the
	// same pebble.Batch as the data mutation so a successful Apply
	// implies LastAppliedIndex >= appliedIndex; the cold-start
	// snapshot-restore skip gate uses this invariant (PR #910 / B2).
	// appliedIndex==0 is treated as "no index, do not bump the meta
	// key", matching ApplyMutationsRaft semantics for callers that have
	// not yet been wired to the raftengine.ApplyIndexAware seam.
	ApplyMutationsRaftAt(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS, appliedIndex uint64) error
	// ApplyMutationsRaftAtFenced rejects a live one-phase write whose
	// commit timestamp is at or below the already-applied watermark. A write
	// below that watermark could appear after a reader took that snapshot.
	// PREPARE and 2PC COMMIT use the unfenced method above.
	ApplyMutationsRaftAtFenced(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS, appliedIndex uint64) error
	// DeletePrefixAt atomically deletes all visible (non-tombstone, non-expired)
	// keys matching prefix at commitTS by writing tombstone versions. An empty
	// prefix means "all keys". Keys matching excludePrefix are preserved.
	// No conflict checking is performed; this is intended for bulk operations
	// such as FLUSHALL where the caller knows no conflict check is needed.
	DeletePrefixAt(ctx context.Context, prefix []byte, excludePrefix []byte, commitTS uint64) error
	// DeletePrefixAtRaft is the raft-apply variant of DeletePrefixAt with
	// the same durability contract as ApplyMutationsRaft.
	DeletePrefixAtRaft(ctx context.Context, prefix []byte, excludePrefix []byte, commitTS uint64) error
	// DeletePrefixAtRaftAt is DeletePrefixAtRaft with the raft entry
	// index threaded through. The prefix delete and metaAppliedIndex
	// must land in the same batch, including when DEL_PREFIX bypasses
	// applyMutationsWithOpts. PR #910 design §2 "why both leaves".
	DeletePrefixAtRaftAt(ctx context.Context, prefix []byte, excludePrefix []byte, commitTS, appliedIndex uint64) error
	// DeletePrefixesAtRaftAt applies several prefix deletes in one
	// raft-apply batch. It is used when one logical raft command must
	// tombstone multiple physical namespaces without exposing a partial
	// apply or advancing metaAppliedIndex separately from any tombstone.
	DeletePrefixesAtRaftAt(ctx context.Context, deletes []PrefixDelete, commitTS, appliedIndex uint64) error
	// LastCommitTS returns the highest commit timestamp applied on this node.
	LastCommitTS() uint64
	// WriteConflictCountsByPrefix returns a snapshot of the MVCC
	// write-conflict counters keyed by "<kind>|<key_prefix>" where
	// kind is "read" or "write" and key_prefix is a bounded
	// classification of the conflicting key. The map is a copy; the
	// caller may mutate it freely. Implementations that do not track
	// conflicts may return an empty (non-nil) map.
	WriteConflictCountsByPrefix() map[string]uint64
	// Compact removes versions older than minTS that are no longer needed.
	Compact(ctx context.Context, minTS uint64) error
	// ExportVersions exports raw committed MVCC versions for range migration.
	ExportVersions(ctx context.Context, opts ExportVersionsOptions) (ExportVersionsResult, error)
	// ImportVersions applies a migration import batch idempotently by
	// (jobID, bracketID, batchSeq), preserving tombstones and expireAt.
	ImportVersions(ctx context.Context, opts ImportVersionsOptions) (ImportVersionsResult, error)
	// ImportVersionsRaft is the raft-apply variant of ImportVersions. It
	// preserves the same idempotency contract while using the FSM write path.
	// When opts.AppliedIndex is non-zero, the implementation must durably
	// bundle metaAppliedIndex with the import batch.
	ImportVersionsRaft(ctx context.Context, opts ImportVersionsOptions) (ImportVersionsResult, error)
	// MigrationHLCFloor returns the full-HLC target-local migration floor
	// persisted by ImportVersions for jobID.
	MigrationHLCFloor(ctx context.Context, jobID uint64) (uint64, error)
	// RetireMigration removes target-local import progress metadata for a
	// completed migration job. Data imported by the job is left intact.
	RetireMigration(ctx context.Context, jobID uint64) error
	// RetireMigrationRaft is the raft-apply variant of RetireMigration. When
	// appliedIndex is non-zero, the implementation must durably bundle
	// metaAppliedIndex with the metadata retirement batch.
	RetireMigrationRaft(ctx context.Context, jobID, appliedIndex uint64) error
	Snapshot() (Snapshot, error)
	Restore(buf io.Reader) error
	Close() error
}

// ExactValueReader reads only the version at commitTS without consulting a
// replica-local retention floor. Callers must not infer transaction identity
// from an ordinary user value; this is used for replicated attempt receipts.
type ExactValueReader interface {
	CommittedValueAt(ctx context.Context, key []byte, commitTS uint64) ([]byte, bool, error)
}

// KVPairMutation is a small helper struct for MVCC mutation application.
type KVPairMutation struct {
	Op    OpType
	Key   []byte
	Value []byte
	// RequireAbsent rejects the entire batch if Key has any committed version,
	// including a tombstone or a version at/below StartTS. Checked atomically
	// with application; ordinary mutations leave this false.
	RequireAbsent bool
	// ExpireAt is an HLC timestamp; 0 means no TTL.
	ExpireAt uint64
}

// Legacy transactional helper interfaces removed; callers should stage their own
// mutation batches and use ApplyMutations/PutAt/DeleteAt directly.
