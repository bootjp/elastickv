package raftengine

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"
)

type SnapshotRestoreOrigin uint8

const (
	SnapshotRestoreRaft SnapshotRestoreOrigin = iota
	SnapshotRestoreExternalRebase
)

type SnapshotRestoreOptions struct {
	Origin SnapshotRestoreOrigin
	// PinnedPayloadDigest is true only when the external FSM payload matched
	// an independently approved SHA-256, or a legacy origin marker requires
	// the catalog compatibility rule already accepted by the older release.
	PinnedPayloadDigest bool
}

// ContextSnapshotRestorer is required for externally rebased snapshots. Success
// must mean the decoded state was validated for this origin and durably restored.
// Wrappers must forward the origin to their underlying implementation, never
// downgrade an external restore to StateMachine.Restore.
type ContextSnapshotRestorer interface {
	RestoreWithContext(context.Context, io.Reader, SnapshotRestoreOptions) error
}

// Snapshot is an owned export handle from the state machine. Callers are
// responsible for closing it after WriteTo completes.
type Snapshot interface {
	WriteTo(w io.Writer) (int64, error)
	Close() error
}

// OwnerSnapshotCapturer optionally captures a stable view at the owner's applied
// cut. The caller owns the handle and must finish or retire it and successfully
// close it before restoring or closing the source state machine or store.
type OwnerSnapshotCapturer interface {
	CaptureOwnerSnapshot() (Snapshot, error)
}

// StateMachine is the interface that engine-agnostic state machines must
// implement. Both the hashicorp and etcd backends use this contract.
type StateMachine interface {
	Apply(data []byte) any
	// Snapshot should capture a stable export handle quickly. Expensive snapshot
	// serialization belongs in Snapshot.WriteTo, which the engine can run off
	// the main raft loop.
	Snapshot() (Snapshot, error)
	Restore(r io.Reader) error
}

// StartupSyncer makes local recovery and replay durable before an engine
// accepts Raft traffic. It runs after replay has restored the FSM's clocks and
// applied index, with no concurrent calls to Apply or Restore.
type StartupSyncer interface {
	SyncRaftStartup() error
}

// StartupRecoveryCompleter may replace the recovered local FSM after the
// engine has drained the committed prefix and synchronized the WAL. Its
// caller keeps peer ingress closed and synchronizes the installed FSM again.
type StartupRecoveryCompleter interface {
	CompleteRaftStartupRecovery(ctx context.Context, appliedIndex uint64) (changed bool, err error)
}

// SnapshotCommitRestorer prepares a replacement before running commit and
// publishes the replacement only if commit succeeds. Commit must leave a
// durable Raft snapshot recovery source before it returns successfully.
type SnapshotCommitRestorer interface {
	RestoreWithRaftSnapshotCommit(r io.Reader, commit func() error) error
}

// IndexedSnapshotCommitRestorer also binds the candidate to the index of the
// Raft snapshot. A nil commit means the caller already made that recovery
// source durable.
type IndexedSnapshotCommitRestorer interface {
	RestoreWithRaftSnapshotCommitAt(r io.Reader, index uint64, commit func() error) error
}

// NamespaceCheckedSnapshotCommitRestorer validates the candidate's durable
// namespace against the incoming ConfState before the Raft WAL is selected.
type NamespaceCheckedSnapshotCommitRestorer interface {
	RestoreWithRaftSnapshotCommitAtAndNamespace(r io.Reader, index uint64, members []uint64, commit func() error) error
}

// SnapshotCandidateCommitRestorer exposes the prepared FSM to the Raft owner
// before commit publishes the WAL recovery source.
type SnapshotCandidateCommitRestorer interface {
	RestoreWithRaftSnapshotCandidateCommit(r io.Reader, index uint64, members []uint64,
		validate func(StateMachine) error, commit func() error) error
}

// NamespaceFloorCheckedSnapshotCommitRestorer also binds a protected
// receiver's current configuration index to the isolated candidate.
type NamespaceFloorCheckedSnapshotCommitRestorer interface {
	RestoreWithRaftSnapshotCommitAtAndNamespaceFloor(r io.Reader, index uint64, members []uint64,
		minimum uint64, commit func() error) error
}

// SnapshotGenerationRestorer durably installs the authenticated generation
// stamp and indexed snapshot in one directory exchange. It holds the FSM
// reader fence through completion of the selected WAL.
type SnapshotGenerationRestorer interface {
	RestoreRaftSnapshotGeneration(r io.Reader, index uint64, stamp []byte, complete func() error) error
}

// SnapshotGenerationTailRestorer applies the verified committed tail to an
// isolated snapshot candidate before exchanging the live generation.
type SnapshotGenerationTailRestorer interface {
	RestoreRaftSnapshotGenerationTail(r io.Reader, index, commit uint64, stamp []byte, apply func(StateMachine) error, complete func() error) error
}

// ReceivedSnapshotReader borrows the installed generation until its owner
// publishes or aborts it. Admission can only inspect the selected evidence.
type ReceivedSnapshotReader interface {
	GetAt(context.Context, []byte, uint64) ([]byte, error)
	ReadRaftControlMetadata(context.Context, []byte) ([]byte, error)
	LastAppliedIndex() (uint64, bool, error)
}

type ReceivedSnapshotOwner interface {
	StartupSyncer
	Reader() ReceivedSnapshotReader
	RecoverNamespaceConfiguration(uint64, []uint64) error
	ReplayVolatile([]byte) any
	Publish()
	Abort() error
}

// PendingSnapshotTailRestorer returns the selected generation still fenced.
type PendingSnapshotTailRestorer interface {
	RestorePendingRaftSnapshotGenerationTail(io.Reader, uint64, uint64, []byte, func(StateMachine) error, func() error) (ReceivedSnapshotOwner, error)
}

// ApplyIndexAware is an OPTIONAL extension of StateMachine that lets
// the engine communicate the Raft entry index of the entry being
// applied. The engine calls SetApplyIndex IMMEDIATELY before each
// successful Apply (i.e. on the same goroutine that will then call
// Apply for the same entry), giving the state machine a chance to
// thread the index into any downstream sinks that need to record
// it durably alongside the apply's other side-effects.
//
// Motivation: the §9.1 ErrSidecarBehindRaftLog guard compares the
// encryption sidecar's recorded raft_applied_index against the
// engine's AppliedIndex on startup. For that comparison to be
// useful, the sidecar must record an index inside the SAME
// crash-durable fsync that mutates the keys[] map — which means
// the encryption applier needs to know the entry index it is
// applying. The StateMachine.Apply(data) signature does not carry
// it, so this opt-in interface is the seam that delivers it
// without forcing every existing implementation to change.
//
// Implementations MUST treat SetApplyIndex as a strictly local
// hint (not a replicated input). The engine guarantees no
// concurrent Apply / SetApplyIndex calls — Raft apply is serial
// at the engine boundary — so plain field assignment is sufficient
// for the field this hint backs.
type ApplyIndexAware interface {
	SetApplyIndex(idx uint64)
}

// AppliedEntryIdentity identifies the committed plaintext entry currently
// being applied. Digest is domain-separated and covers Type plus the exact
// plaintext payload handed to StateMachine.Apply.
type AppliedEntryIdentity struct {
	Index  uint64
	Term   uint64
	Type   int32
	Digest [sha256.Size]byte
}

// MVCCActivationIdentity is the durable FSM projection compared with the
// Raft owner's independently authenticated activation receipt.
type MVCCActivationIdentity struct {
	Group   uint64
	Lineage [16]byte
	Index   uint64
	Term    uint64
	Digest  [sha256.Size]byte
}

// NewAppliedEntryIdentity constructs the canonical identity used by protected
// control receipts. The payload length is framed so concatenations cannot
// alias, and hashing happens after any transport envelope is decrypted.
func NewAppliedEntryIdentity(index, term uint64, entryType int32, payload []byte) AppliedEntryIdentity {
	h := sha256.New()
	_, _ = h.Write([]byte("elastickv/raft-entry/v1\x00"))
	var framed [12]byte
	binary.BigEndian.PutUint32(framed[:4], uint32(entryType)) //nolint:gosec // preserves the signed protobuf enum's canonical 32-bit representation.
	binary.BigEndian.PutUint64(framed[4:], uint64(len(payload)))
	_, _ = h.Write(framed[:])
	_, _ = h.Write(payload)
	var digest [sha256.Size]byte
	copy(digest[:], h.Sum(nil))
	return AppliedEntryIdentity{Index: index, Term: term, Type: entryType, Digest: digest}
}

// ApplyEntryIdentityAware is the stronger optional apply seam used by FSMs
// that persist exact replay receipts. Engines call it instead of
// ApplyIndexAware immediately before the matching Apply call.
type ApplyEntryIdentityAware interface {
	SetApplyEntryIdentity(AppliedEntryIdentity)
	ClearApplyEntryIdentity()
}

// AppliedConfigurationAware records the actual ConfChange index on the serial
// apply loop before its FSM snapshot is captured. Unlike Status.ConfigurationIndex,
// this value must survive snapshots without becoming the snapshot's data index.
type AppliedConfigurationAware interface {
	RecordAppliedConfiguration(index uint64) error
	AppliedConfigurationIndex() uint64
}

// AppliedConfigurationReader identifies runtimes that supply the ordered hook.
// A copied metadata row alone does not prove that the running engine supports it.
type AppliedConfigurationReader interface {
	AppliedConfigurationIndex() (uint64, bool)
}

// AppliedIndexReader is an OPTIONAL extension that lets the engine
// query the FSM's durable applied-index for the cold-start skip gate.
// See docs/design/2026_06_02_implemented_idempotent_snapshot_restore.md §3.
//
// The returned value MUST be the largest Raft entry index whose Apply
// produced a durable mutation on the FSM's primary store (i.e. the
// metaAppliedIndex Pebble meta key, bundled in the same WriteBatch
// as the data mutation). FSMs that cannot self-report return
// (0, false, nil) — the caller treats that as "missing" and falls
// back to the full restore path, preserving the strictly-additive
// invariant.
//
// A read error stops native recovery. Missing metadata permits a full restore.
type AppliedIndexReader interface {
	LastAppliedIndex() (uint64, bool, error)
}

// SnapshotMarkerReader exposes a durable bound for snapshot installation on
// backings that cannot authorize replay skipping (such as a control namespace).
// Native recovery compares this marker with the selected HardState commit.
type SnapshotMarkerReader interface {
	DurableSnapshotMarker() (index uint64, present bool, err error)
}

// AppliedIndexWriter is an OPTIONAL extension that lets the engine
// pin the FSM's durable applied-index to a known value at raft
// durability boundaries. See docs/design/2026_06_02_implemented_idempotent_snapshot_restore.md
// §6 "HLC lease entries — checkpoint at snapshot persist".
//
// The engine calls SetDurableAppliedIndex at local snapshot persist,
// after received-snapshot WAL persistence, and at startup
// committed-tail drain boundaries, so the invariant
// `LastAppliedIndex >= the locally durable raft state` holds once the
// engine is store-ready. This closes the HLC-lease-only /
// encryption-only fallback that would otherwise leave LastAppliedIndex
// stuck at the last data-Apply index.
//
// Implementations MUST persist the value with pebble.Sync (or the
// equivalent strong-durability flag for the backing store)
// regardless of ELASTICKV_FSM_SYNC_MODE. The checkpoint is the only
// durable carrier of metaAppliedIndex at local snapshot persist time
// — once persist.SaveSnap returns, WAL compaction discards every log
// entry at or before snap.Metadata.Index, so there is no source to
// replay the meta key bump from.
type AppliedIndexWriter interface {
	SetDurableAppliedIndex(idx uint64) error
}

// SnapshotHeaderApplier is an OPTIONAL extension that lets the
// cold-start skip gate preserve the header state (HLC ceiling,
// Stage 8a cutover) the FSM's Restore would normally apply, without
// running the (multi-GiB) body restore. See
// docs/design/2026_06_02_implemented_idempotent_snapshot_restore.md §5.
//
// The interface is two-phase by design:
//
//   - ParseSnapshotHeader reads only the v1/v2 header from a caller-
//     supplied io.Reader. It returns the parsed (ceiling, cutover) pair
//     WITHOUT mutating FSM state. Errors propagate from the underlying
//     header parser (ErrSnapshotHeaderUnknownMagic / InvalidLength);
//     FSM state stays untouched on error.
//
//   - ApplySnapshotHeader is pure assignment of the verified header
//     state. The engine calls this only after ParseSnapshotHeader
//     returned successfully and the snapshot file's footer matches the
//     raft token.
//
// Splitting parse from apply keeps the v1/v2 header parser inside the
// kv package where it already lives, while the engine remains responsible
// for deciding whether the snapshot body is actually needed. Full-body CRC
// verification still happens on the restore path; the skip path only reads
// the header because the FSM body state is already present locally.
// Neither package imports the other in production.
type SnapshotHeaderApplier interface {
	ParseSnapshotHeader(r io.Reader) (ceiling, cutover uint64, err error)
	ApplySnapshotHeader(ceiling, cutover uint64)
}

// VolatileEntryClassifier is an OPTIONAL extension that lets the
// cold-start skip path distinguish data-mutating entries (whose
// effects are durably carried by `metaAppliedIndex` and must NOT be
// re-applied) from volatile-only entries (whose effects exist purely
// in process memory and MUST be re-applied on every cold start to
// reconstruct the in-memory state).
//
// Concrete case: HLC lease entries (kv.raftEncodeHLCLease, tag 0x02)
// only call `HLC.SetPhysicalCeiling`, which is monotonic and lives in
// memory. After the skip gate fires the WAL committed tail still
// carries those leases; if the engine's idempotency guard drops them
// alongside KV/MVCC duplicates, the restarted node loses every
// post-snapshot ceiling raise and `ApplySnapshotHeader` only restores
// the older snapshot-time ceiling. The next leader-issued fenced
// timestamp can then collide with persisted commit_ts values that
// were stamped under the larger lease ceiling. Codex P1 #934 round 7.
//
// Implementations classify the cleartext FSM payload (after raft
// envelope decode + decryption, i.e. the same `data` Apply receives)
// — NOT the raw raft entry bytes. Returning true means "re-apply
// this duplicate entry purely for its in-memory effect"; the engine
// will NOT call setApplied or resolveProposal in that case. Returning
// false means "skip this duplicate" (current behavior). FSMs that do
// not implement this interface default to skip-all-duplicates.
//
// IsVolatileOnlyPayload MUST be a pure classification: the same bytes
// must always return the same answer, and no FSM state may change.
type VolatileEntryClassifier interface {
	IsVolatileOnlyPayload(payload []byte) bool
}
