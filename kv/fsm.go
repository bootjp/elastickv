package kv

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/fskeys"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/s3keys"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

// hlcCeilingFromHLC returns the physical ceiling stored in hlc, or 0 if nil.
func hlcCeilingFromHLC(hlc *HLC) int64 {
	if hlc == nil {
		return 0
	}
	return hlc.PhysicalCeiling()
}

func observeStoreLastCommitTS(hlc *HLC, st interface{ LastCommitTS() uint64 }) {
	if hlc == nil || st == nil {
		return
	}
	hlc.Observe(st.LastCommitTS())
}

type kvFSM struct {
	mvccStartupVerifier       MVCCStartupVerifier
	mvccStartupReplay         *mvccStartupReplay
	mvccActivationAuthorizer  MVCCActivationAuthorizer
	routeActivationAuthorizer RouteActivationAuthorizer
	routeTrustDigest          [32]byte
	mvccLearnerAuthorizer     MVCCLearnerCompletionAuthorizer
	store                     store.MVCCStore
	log                       *slog.Logger
	// Set only by the replicated protocol activation, never by a process flag.
	ttlInlineCapability         atomic.Bool
	ttlInlineCapabilityRecorded atomic.Bool
	ttlInlineCapabilityLoadErr  error
	ttlInlineCapabilityDisabled bool
	// Recovery needs independent local directory-fence and native ConfState proof.
	ttlInlineRecoveryProof func() (fenced bool, native raftengine.NativeConfiguration)
	ttlInlineFenceReady    atomic.Bool
	// Disabled until every data-group member and ingress has adopted the
	// timestamp-binding protocol. Tests may enable it directly.
	timestampBindingEnabled atomic.Bool
	// Default-off until a replicated all-member activation gate exists.
	twoGroupPrepareEnabled atomic.Bool
	// hlc is the shared HLC instance updated when a HLC lease entry is applied.
	// May be nil for nodes that do not participate in physical ceiling tracking.
	hlc *HLC
	// encryption is the §6.3 / §11.3 encryption-opcode applier. nil in
	// Stage 4 default and in tests that do not exercise opcodes 0x03/
	// 0x04/0x05; Stage 5/6/7 wire a concrete implementation that
	// mutates the keystore + sidecar + writer registry. With nil
	// installed, the encryption-opcode dispatch fails closed via
	// HaltApply rather than silently advancing setApplied past a
	// proposal the local node cannot process.
	encryption EncryptionApplier
	// pendingApplyIdx is the Raft entry index the engine is about
	// to (or currently is) applying. raftengine sets it via the
	// raftengine.ApplyIndexAware seam immediately before each
	// Apply, and applyEncryption reads it to thread the index into
	// EncryptionApplier.ApplyBootstrap / ApplyRotation so the
	// sidecar's RaftAppliedIndex is recorded in the same
	// crash-durable WriteSidecar fsync. Stays 0 for engines that
	// do not implement the seam (the legacy fallback returns 0 to
	// the applier; the applier treats 0 as "skip RaftAppliedIndex
	// write", preserving Stage 6A behavior for backends that did
	// not opt in).
	pendingApplyIdx uint64
	// pendingApplyIdentity is the stronger replay identity supplied by engines
	// that support protected control receipts. Direct SetApplyIndex callers
	// clear it so a test or legacy engine cannot accidentally reuse stale term
	// or digest evidence.
	pendingApplyIdentity raftengine.AppliedEntryIdentity
	// raftBootstrapIdentity is trusted local runtime configuration used to
	// derive receipt slots. Protected payloads may only prove equality with it;
	// they never select their own cluster or group namespace.
	raftBootstrapIdentity          raftbootstrap.Identity
	bootstrapActivationNativeProof func(context.Context) (BootstrapActivationNativeProof, error)
	pendingNativeConfiguration     *raftengine.NativeConfiguration
	// readTracker is shared with the local FSM compactor. BackupPin
	// FSM entries mutate this tracker so compaction retains versions
	// at the live-backup read timestamp until the pin is released or
	// its deadline expires.
	readTracker *ActiveTimestampTracker
	// cutoverSource provides the writer-side view of the Phase-2
	// envelope cutover index for snapshot v1/v2 selection (Stage
	// 8a §3.3). nil = always v1 output.
	cutoverSource        CutoverSource
	encryptionCheckpoint encryption.SnapshotCheckpoint
	// snapLatch enforces the §3.3 no-downgrade invariant: once a
	// non-zero cutover is observed, all subsequent snapshots from
	// this FSM emit v2 even if the sidecar later reads 0.
	snapLatch noDowngradeLatch
	// restoredCutover is the Stage 8a §3.4 snapshot-to-applier
	// handoff: Restore stores the v2 cutover here for Stage 6E's
	// apply-hook to consume. Stays 0 for v1 restores and headerless
	// legacy paths (matches the pre-Phase-2 posture exactly).
	restoredCutover uint64
	// routes is the M2 Composed-1 versioned-snapshot provider — the
	// route catalog history this FSM consults at apply time to
	// resolve OwnerOf(key) for the txn's observed catalog version.
	// nil at M2 for nodes that have not been wired (legacy
	// constructors), in which case the M3 verifyComposed1 gate will
	// short-circuit as "unpinned" (no Composed-1 enforcement) —
	// matching the pre-feature behaviour byte-for-byte.  Concrete
	// production type is *distribution.Engine.  See
	// docs/design/2026_05_29_implemented_composed1_cross_group_commit_guard.md
	// §4.2 prerequisite block + §M2.
	routes RouteHistory
	// shardGroupID is the Raft group ID this FSM serves.  Used by
	// the M3 verifyComposed1 gate to compare against the historical
	// owner-of-key resolution: a txn's commit MUST land on the
	// group that owned the key at the txn's observed catalog
	// version.  Zero at M2 means "unset" — the M3 gate will
	// short-circuit (matches the pre-feature behaviour).  Wired by
	// WithRouteHistory from main.go's shard-group construction.
	shardGroupID uint64
	// applyObservers are called after successful logical mutations.
	// They are never mutated after NewKvFSMWithHLC returns.
	applyObservers []ApplyObserver
	// deferApplyNotices holds observer notifications back while a batched
	// Raft entry is staged (applyBatchedRequests); they are delivered once
	// the entry commits and dropped if it does not.
	deferApplyNotices      bool
	deferredApplyNotices   []func()
	migrationCaptureShadow *MigrationCaptureShadowConfig
	// backupTimestampFloor is the highest replicated BackupPin read timestamp.
	// New raw, one-phase, and PREPARE entries at or below this floor were
	// timestamped before the backup cut and reached apply too late.
	backupTimestampFloor          atomic.Uint64
	backupFloorLoadErr            error
	versionRetirementLoadErr      error
	versionRetirementConfigured   bool
	replicatedPins                *replicatedPinJournal
	replicatedPinLoadErr          error
	prepareEvidenceEnabled        atomic.Bool
	commitTSFenceEnabled          atomic.Bool
	prepareCreationSealed         atomic.Bool
	prepareEvidenceReleaseFloor   atomic.Uint64
	prepareEvidenceTimestampFloor atomic.Uint64
	migrationConfigurationIndex   atomic.Uint64
	migrationNamespaceVersion     atomic.Uint32
	migrationNamespaceMembers     []uint64 // serial Raft configuration/apply loop only
}

// RouteHistory is the kv-side interface to the route catalog's
// versioned-snapshot ring.  *distribution.Engine satisfies it via
// WrapDistributionEngine.  Defined in the kv package so kvFSM does
// not have to import a concrete type for the field; the M3
// verifyComposed1 gate uses only SnapshotAt + Current + the returned
// snapshot's OwnerOf, so the interface stays minimal.
type RouteHistory interface {
	// SnapshotAt returns the route catalog at the given catalog
	// version.  Returns (zero, false) when the version is outside
	// the ring (either evicted by depth, or in the future).  The
	// M3 gate maps the not-found case to ErrComposed1VersionGCd.
	SnapshotAt(version uint64) (RouteSnapshot, bool)
	// Current returns the route catalog snapshot at the engine's
	// current catalog version.  Returns (zero, false) when the
	// engine has no history (bare-struct case used by some test
	// seams).  The M3 cross-version fence uses this to compare
	// the txn's observed-version owner against the current
	// owner — a mismatch is the §3 codex P1 trace.
	Current() (RouteSnapshot, bool)
}

// RouteSnapshot is the historical view of the route catalog at a
// specific version.  Returned by RouteHistory.SnapshotAt; the M3
// gate uses Version + OwnerOf to compare against the FSM's
// shardGroupID.
type RouteSnapshot interface {
	// Version returns the catalog version this snapshot was
	// recorded at.
	Version() uint64
	// OwnerOf returns the Raft group ID that owned key at this
	// snapshot's version.  (0, false) when no route covered key.
	OwnerOf(key []byte) (uint64, bool)
	// RouteOf returns the complete route descriptor covering key at this
	// snapshot's version. Used by apply-time target-readiness checks to
	// prove staged/cleared descriptor state before mutating the store.
	RouteOf(key []byte) (distribution.Route, bool)
	// IntersectingRoutes returns the route descriptors that intersect
	// [start, end) at this snapshot's version. A nil end denotes +infinity.
	IntersectingRoutes(start, end []byte) []distribution.Route
	// WriteFencedForKey reports whether key is currently inside a
	// WriteFenced route in this snapshot.
	WriteFencedForKey(key []byte) bool
	// WriteFencedIntersects reports whether [start, end) intersects
	// any WriteFenced route in this snapshot.
	WriteFencedIntersects(start, end []byte) bool
	// WriteFloorForKey returns the post-migration write timestamp floor
	// for key, when the current route retains one.
	WriteFloorForKey(key []byte) (uint64, bool)
	// WriteFloorIntersects returns the maximum post-migration write
	// timestamp floor across routes intersecting [start, end).
	WriteFloorIntersects(start, end []byte) (uint64, bool)
}

// SetApplyIndex implements raftengine.ApplyIndexAware. The engine
// invokes this on the same goroutine as Apply (Raft applies are
// serial), so plain field assignment is race-free under that
// contract. Tests that drive Apply directly should call this with
// the index they want propagated to the encryption applier (or
// leave it at 0 to opt out, matching the pre-Stage-6C-2d default).
func (f *kvFSM) SetApplyIndex(idx uint64) {
	f.pendingApplyIdx = idx
	f.pendingApplyIdentity = raftengine.AppliedEntryIdentity{}
	f.ClearApplyNativeConfiguration()
}

// SetApplyEntryIdentity implements raftengine.ApplyEntryIdentityAware.
func (f *kvFSM) SetApplyEntryIdentity(identity raftengine.AppliedEntryIdentity) {
	f.pendingApplyIdx = identity.Index
	f.pendingApplyIdentity = identity
}

// ClearApplyEntryIdentity invalidates term/hash provenance after the matching
// normal or configuration entry finishes its serial apply attempt.
func (f *kvFSM) ClearApplyEntryIdentity() {
	f.pendingApplyIdentity = raftengine.AppliedEntryIdentity{}
	f.ClearApplyNativeConfiguration()
}

// LastAppliedIndex implements raftengine.AppliedIndexReader by
// forwarding to the underlying store when it supports the reader
// seam (pebbleStore does; the in-memory mvccStore does not).
//
// Round-1 of this PR shipped this as a factory method
// (AppliedIndexReader() AppliedIndexReader) intended to be called
// through a separate AppliedIndexReporter interface. Codex P2 on
// round-4 (kv/fsm.go:145) correctly pointed out that the planned
// cold-start skip gate (Branch 3) will type-assert
// fsm.(raftengine.AppliedIndexReader) directly — a factory method
// with a different signature does NOT satisfy the interface, so
// the skip would always fall back even after the meta key is
// populated. Renaming the method to LastAppliedIndex and inlining
// the type-assert forward makes kvFSM directly satisfy
// raftengine.AppliedIndexReader.
//
// (0, false, nil) propagates the strictly-additive fallback when
// the store does not expose the seam — the future skip gate treats
// "missing" as "fall back to full restore." See
// docs/design/2026_06_02_implemented_idempotent_snapshot_restore.md §3 / §4.
func (f *kvFSM) LastAppliedIndex() (uint64, bool, error) {
	return readFSMAppliedIndex(f.store)
}

func readFSMAppliedIndex(source store.MVCCPointReader) (uint64, bool, error) {
	r, ok := source.(raftengine.AppliedIndexReader)
	if !ok {
		return 0, false, nil
	}
	idx, present, err := r.LastAppliedIndex()
	if err != nil {
		return 0, false, errors.WithStack(err)
	}
	return idx, present, nil
}

// SetDurableAppliedIndex implements raftengine.AppliedIndexWriter by
// forwarding to the underlying store when it supports the writer
// seam. Called by the engine at every snapshot persist site BEFORE
// persist.SaveSnap so a successful snapshot persist implies
// LastAppliedIndex >= snap.Metadata.Index, closing the HLC-lease-
// only / encryption-only fallback (PR #910 design §6).
//
// Returns nil silently when the backing store does not implement
// the writer seam (in-memory mvccStore, test fakes) — the skip
// optimisation simply degrades to "fall back to full restore" for
// those FSMs.
func (f *kvFSM) SetDurableAppliedIndex(idx uint64) error {
	if r := f.mvccStartupReplay; r != nil && r.shadow != nil {
		if err := r.shadow.SetDurableAppliedIndex(idx); err != nil {
			return err
		}
	}
	w, ok := f.store.(raftengine.AppliedIndexWriter)
	if !ok {
		return nil
	}
	return errors.WithStack(w.SetDurableAppliedIndex(idx))
}

func (f *kvFSM) SyncRaftStartup() error {
	if syncer, ok := f.store.(raftengine.StartupSyncer); ok {
		return errors.WithStack(syncer.SyncRaftStartup())
	}
	return nil
}

type FSM interface {
	raftengine.StateMachine
}

// FSMOption configures a *kvFSM at construction. Stage 4 introduces
// WithEncryption; future stages may add more.
type FSMOption func(*kvFSM)

// WithEncryption installs the EncryptionApplier the kvFSM dispatches
// opcodes 0x03 / 0x04 / 0x05 to. Pass nil (or omit the option
// entirely) to leave the FSM in the Stage-4-default fail-closed
// state where any encryption opcode halts the apply loop via
// ErrEncryptionApply.
func WithEncryption(applier EncryptionApplier) FSMOption {
	return func(f *kvFSM) {
		f.encryption = applier
	}
}

// WithCutoverSource installs the Stage 8a §3.3 writer-side view of the
// Phase-2 envelope cutover index. The FSM consults it once per Snapshot
// call to decide v1 vs v2 layout. Pass nil (or omit the option) to keep
// the pre-8a posture where every snapshot is v1.
func WithCutoverSource(src CutoverSource) FSMOption {
	return func(f *kvFSM) {
		f.cutoverSource = src
	}
}

// WithRouteHistory installs the M2 Composed-1 versioned-snapshot
// provider and the FSM's owning shard group ID.  Both fields are
// consumed by the M3 verifyComposed1 gate.  At M2 the values are
// stored but not consulted (M3 wires the check); a caller that
// constructs a kvFSM without this option remains "unpinned" — the
// M3 gate will short-circuit and behave exactly like the
// pre-feature FSM.
//
// shardGroupID MUST match the Raft group ID this FSM serves — the
// gate uses it as the "this group" value when comparing against the
// historical owner-of-key resolution.  Zero is reserved for the
// not-wired case.
//
// See docs/design/2026_05_29_implemented_composed1_cross_group_commit_guard.md
// §M2 + §4.2 prerequisite block.
func WithRouteHistory(routes RouteHistory, shardGroupID uint64) FSMOption {
	return func(f *kvFSM) {
		f.routes = routes
		f.shardGroupID = shardGroupID
	}
}

func WithRaftBootstrapIdentity(cluster raftbootstrap.UUID, groupID uint64) FSMOption {
	return func(f *kvFSM) {
		f.raftBootstrapIdentity = raftbootstrap.Identity{Cluster: cluster, Group: groupID}
	}
}

func WithActiveTimestampTracker(tracker *ActiveTimestampTracker) FSMOption {
	return func(f *kvFSM) {
		f.readTracker = tracker
	}
}

// NewKvFSMWithHLC creates a KV FSM that updates hlc.physicalCeiling whenever
// a HLC lease entry is applied. The caller must pass the same *HLC instance to
// the coordinator so both sides share the agreed physical ceiling.
//
// Optional FSMOption arguments configure additional handlers (see
// WithEncryption). Existing callers without options keep the
// pre-Stage-4 behaviour byte-for-byte.
func NewKvFSMWithHLC(store store.MVCCStore, hlc *HLC, opts ...FSMOption) FSM {
	return newKVFSMWithHLC(store, hlc, opts...)
}

func newKVFSMWithHLC(store store.MVCCStore, hlc *HLC, opts ...FSMOption) *kvFSM {
	f := &kvFSM{
		store: store,
		log: slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			Level: slog.LevelWarn,
		})),
		hlc: hlc,
	}
	for _, opt := range opts {
		opt(f)
	}
	f.backupFloorLoadErr = f.reloadBackupTimestampFloor(context.Background())
	f.replicatedPinLoadErr = f.reloadReplicatedBackupPins(context.Background())
	f.ttlInlineCapabilityLoadErr = f.reloadTTLInlineCapability(context.Background())
	f.versionRetirementLoadErr = f.configureVersionRetirement()
	f.snapLatch.log = f.log
	observeStoreLastCommitTS(hlc, store)
	return f
}

func NewKvFSMWithHLCAndTracker(store store.MVCCStore, hlc *HLC, tracker *ActiveTimestampTracker, opts ...FSMOption) FSM {
	all := make([]FSMOption, 0, len(opts)+1)
	all = append(all, WithActiveTimestampTracker(tracker))
	all = append(all, opts...)
	return NewKvFSMWithHLC(store, hlc, all...)
}

var _ FSM = (*kvFSM)(nil)
var _ raftengine.StateMachine = (*kvFSM)(nil)

var ErrUnknownRequestType = errors.New("unknown request type")

// ErrRouteWriteFenced is returned when a mutation targets a route that is in
// WriteFenced state during split migration. Callers should retry after routing
// catches up to the promoted owner.
var ErrRouteWriteFenced = errors.New("route is write-fenced; retry after route migration")

var ErrRouteWriteTimestampTooLow = errors.New("route write timestamp is below migration floor")

// ErrComposed1Violation is returned by verifyComposed1 when the
// transaction's commit cannot proceed on this Raft group because the
// txn's read-set or write-set keys are not owned by this group at
// either the txn's observed catalog version (the spec-level §4.2(a)
// check) or the current catalog version observed by the FSM at apply
// time (the §4.4 cross-version-read fence).  Surfaces to the
// coordinator as a retryable error: the M4 coordinator path re-reads
// the route cache, re-routes the txn, and re-issues it once on the
// new owning group.
//
// Wrapped with errors.Wrapf at the call site to carry the
// per-key diagnostic (which key, which observed-version owner, which
// current-version owner) — the caller's retry path uses
// errors.Is(err, ErrComposed1Violation) to match.
var ErrComposed1Violation = errors.New("composed-1: route ownership shifted; retry on new owning group")

// ErrComposed1VersionGCd is returned by verifyComposed1 when the
// txn's observed catalog version is no longer in the engine's
// retention ring — either because the FIFO ring evicted it (the
// txn lived longer than `routeHistoryDepth` versions worth of
// catalog churn) or because the version was never seen on this
// node.  Surfaces to the coordinator as a retryable error: the
// caller's M4 retry path reads the current route cache and
// re-issues the txn with a fresh observedVer.
//
// The not-found ⇒ hard-error semantics (rather than soft-pass)
// matters because a soft-pass would let the gate be bypassed
// exactly in the long-running-txn / high-churn cases where the
// cross-version-read hazard is most likely (design doc §4.3 +
// gemini medium + codex P2 on PR #870).
var ErrComposed1VersionGCd = errors.New("composed-1: observed catalog version evicted from history ring; retry")

type fsmApplyResponse struct {
	results []error
}

func (f *kvFSM) Apply(data []byte) any {
	if f.mvccStartupReplay != nil {
		defer f.ClearApplyEntryIdentity()
		return f.applyMVCCStartupReplay(data)
	}
	return f.apply(data)
}

func (f *kvFSM) apply(data []byte) any {
	// Full provenance is valid for exactly one engine-delivered Apply call.
	// Keep pendingApplyIdx for legacy direct callers, but never let term/hash
	// evidence leak into a later call that did not receive its own identity.
	defer f.ClearApplyEntryIdentity()
	if f.replicatedPinLoadErr != nil {
		return replicatedBackupHalt(f.replicatedPinLoadErr, "load journal")
	}
	if err := errors.Join(f.ttlInlineCapabilityLoadErr, f.versionRetirementLoadErr); err != nil {
		return haltErr(errors.Wrap(err, "kv/fsm: load read/write capabilities"))
	}
	if f.backupFloorLoadErr != nil {
		return haltErr(errors.Wrap(errors.Mark(f.backupFloorLoadErr, ErrBackupApply), "kv/fsm: load backup timestamp floor"))
	}
	ctx := store.WithReplicatedApply(context.TODO())
	if err := f.invalidateOnlineMigrationControl(ctx, data); err != nil {
		if errors.Is(err, store.ErrOnlineMigrationSealed) {
			return err
		}
		return haltErr(errors.Mark(err, ErrRaftEntryApply))
	}
	if resp, handled := f.applyGuardedBootstrap(ctx, data); handled {
		return resp
	}
	if raftengine.IsVersionCASRaftPayload(data) {
		return f.applyVersionCASFrame(ctx, data)
	}
	if IsMigrationVersionIdentityActivation(data) {
		return f.applyMigrationVersionIdentityActivation(ctx, data)
	}
	if resp, handled := f.applyReservedOpcode(ctx, data); handled {
		return resp
	}

	return f.applyRaftDataRequests(ctx, data)
}

func (f *kvFSM) applyRaftDataRequests(ctx context.Context, data []byte) (response any) {
	reqs, err := decodeRaftRequests(data)
	if err != nil {
		return errors.WithStack(err)
	}
	if HasCASMutation(reqs) {
		return haltErr(errors.Mark(errors.New("version CAS mutation outside its Raft frame"), ErrRaftEntryApply))
	}
	if response, handled := f.applyOnlineMigrationRequests(ctx, data, reqs); handled {
		return response
	}
	if f.migrationCaptureShadow != nil && migrationCaptureShadowEligible(reqs) {
		return f.applyMigrationCaptureShadow(ctx, data, reqs)
	}
	defer func() { f.traceRawApply(reqs, response) }()
	return f.applyDecodedRequests(ctx, reqs)
}

func (f *kvFSM) applyDecodedRequests(ctx context.Context, reqs []*pb.Request) any {
	if len(reqs) == 1 {
		if f.timestampBindingEnabled.Load() && len(reqs[0].GetTimestampBindingOperationId()) != 0 {
			return f.applyTimestampBoundCreation(ctx, reqs[0])
		}
		return f.applyRequest(ctx, reqs[0])
	}
	if f.timestampBindingEnabled.Load() && requestsUseTimestampBinding(reqs) {
		return errors.WithStack(ErrTimestampBindingInvalid)
	}

	resp := &fsmApplyResponse{results: make([]error, len(reqs))}
	halt, hasError := f.applyBatchedRequests(ctx, reqs, resp.results)
	if halt != nil {
		return halt
	}
	if hasError {
		return resp
	}
	return nil
}

func requestsUseTimestampBinding(reqs []*pb.Request) bool {
	for _, request := range reqs {
		if len(request.GetTimestampBindingOperationId()) != 0 {
			return true
		}
	}
	return false
}

// ErrRaftEntryApply marks the halt the FSM returns when a batched Raft
// entry could not be applied as a unit: the store failed to stage or
// commit the entry's batch, so none of its writes landed on this replica.
// The engine must not advance past such an entry, because a later entry
// would persist a newer applied index and the cold-start duplicate skip
// would then drop this one for good (found in review).
var ErrRaftEntryApply = errors.New("kv/fsm: raft entry apply failed")

// applyBatchedRequests applies the requests of one batched Raft entry. On
// a store that implements store.RaftEntryApplier, and when every request
// is a raw write (the only shape the raw batcher produces), the entry is
// staged into one store batch and committed once with one applied-index
// write, so a crash between two requests cannot leave a replica whose
// durable applied index names an entry it only half applied; on restart
// the engine's cold-start duplicate skip would drop such an entry without
// calling the FSM, and the tail would never apply on that replica
// (serializable isolation audit, G17). Per-request validation errors stay
// per request, as before, and are reported through results; hasError says
// whether any request failed that way. A failure of the entry itself (the
// store could not stage or commit the batch) is operational, not a
// per-request verdict: nothing landed, so it returns a HaltApply response
// that stops the engine before it advances its applied index, rather than
// a per-request response the engine would treat as applied. Apply
// observers are notified only after the entry commits.
func (f *kvFSM) applyBatchedRequests(ctx context.Context, reqs []*pb.Request, results []error) (halt any, hasError bool) {
	applier, ok := f.store.(store.RaftEntryApplier)
	if !ok || !allRawRequests(reqs) {
		return nil, f.applyRequestsOneByOne(ctx, reqs, results)
	}
	f.beginDeferredApplyNotices()
	err := applier.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(ctx context.Context) error {
		hasError = f.applyRequestsOneByOne(ctx, reqs, results)
		return firstOperationalRequestFailure(results)
	})
	if err != nil {
		f.discardDeferredApplyNotices()
		if classified := haltResponseFor(err); classified != nil {
			return haltErr(errors.Wrap(
				errors.Mark(classified.HaltApply(), ErrRaftEntryApply),
				"kv/fsm: apply batched raft entry",
			)), true
		}
		return haltErr(errors.Wrap(errors.Mark(err, ErrRaftEntryApply), "kv/fsm: apply batched raft entry")), true
	}
	f.flushDeferredApplyNotices()
	return nil, hasError
}

// firstOperationalRequestFailure returns the first per-request error that is
// not a verdict. A verdict (an invalid request, a fenced route, a lock or
// write conflict, an unknown op) is a function of the entry and the
// replicated state, so every replica reaches it identically and it stays a
// per-request result. Anything else (a Pebble read failure under a lock
// check, an encryption failure, a corrupt lock row) is replica-local:
// returned from the entry callback it discards the whole entry and halts
// the engine, because committing the other requests and the applied
// index would let this replica diverge from those where the request
// succeeded (found in review).
func firstOperationalRequestFailure(results []error) error {
	for i, err := range results {
		if err != nil && !isRawApplyVerdict(err) {
			return errors.Wrapf(err, "request %d failed operationally", i)
		}
	}
	return nil
}

// isRawApplyVerdict reports whether err is a deterministic verdict of the
// raw apply path, on the FSM side or the store side.
func isRawApplyVerdict(err error) bool {
	if errors.Is(err, errTargetReadinessUnproven) || errors.Is(err, errAppliedRouteCatalog) {
		return false
	}
	return isRawProtocolVerdict(err) ||
		isRawRouteVerdict(err) ||
		errors.Is(err, ErrTxnLocked) ||
		store.IsApplyVerdict(err)
}

func isRawProtocolVerdict(err error) bool {
	return errors.Is(err, ErrInvalidRequest) ||
		errors.Is(err, ErrMigrationTransferTooLarge) ||
		errors.Is(err, ErrRouteCutoverPending) ||
		errors.Is(err, ErrUnknownRequestType) ||
		errors.Is(err, ErrTTLInlineCapabilityRequired) ||
		errors.Is(err, ErrBackupTimestampFenced) ||
		errors.Is(err, ErrPrepareCreationSealed)
}

func isRawRouteVerdict(err error) bool {
	return errors.Is(err, ErrRouteWriteFenced) ||
		errors.Is(err, ErrRouteWriteTimestampTooLow) ||
		errors.Is(err, ErrComposed1VersionGCd)
}

func (f *kvFSM) applyRequestsOneByOne(ctx context.Context, reqs []*pb.Request, results []error) bool {
	hasError := false
	for i, req := range reqs {
		if err := f.applyRequestErr(ctx, req); err != nil {
			results[i] = err
			hasError = true
		}
	}
	return hasError
}

// allRawRequests reports whether every request of a batched entry is a raw
// (non-transactional) write. Transactional requests read lock and intent
// rows through the store's public read API, which does not observe a Raft
// entry scope's staged writes, so an entry carrying one keeps the
// per-request path; the raw batcher never produces such an entry.
func allRawRequests(reqs []*pb.Request) bool {
	for _, r := range reqs {
		if r == nil || r.GetIsTxn() {
			return false
		}
	}
	return true
}

// applyReservedOpcode handles the FSM-internal opcode bands that are
// dispatched ahead of the legacy proto3 fallback: HLC-lease entries
// (0x02) and the encryption opcode range (§6.3 / §11.3 — 0x03..0x07,
// the band reserved per the proto3 wire-tag analysis in
// fsmwire.OpEncryptionMin/Max). Returning handled=false lets Apply
// fall through to the legacy raft-request decode path. Extracted from
// Apply to keep the dispatcher under the cyclomatic-complexity budget.
//
// Encryption-opcode dispatch is the codex P1 fix for PR748: a stray
// future reserved opcode (e.g. 0x07) — including one emitted by a
// NEWER leader during a rolling upgrade against a STALE follower —
// must not fall through to proto3 unmarshal and silently advance
// setApplied. applyEncryption's default case wraps any unimplemented
// opcode with ErrEncryptionApply, which the engine's HaltApply seam
// recognises as a halt — same fail-closed shape as the Stage 3
// raft-envelope unwrap path.
func (f *kvFSM) applyReservedOpcode(ctx context.Context, data []byte) (any, bool) {
	if len(data) == 0 {
		return nil, false
	}
	switch {
	case isInternalRecordGCOpcode(data[0]):
		return f.applyInternalRecordGC(ctx, data), true
	case isSimpleControlOpcode(data[0]):
		return f.applySimpleControlOpcode(ctx, data), true
	case isTwoGroupOpcode(data[0]):
		return f.applyTwoGroupOpcode(ctx, data), true
	case data[0] == raftEncodeTxnAttemptActivation:
		return f.applyAttemptActivation(ctx, data), true
	case data[0] == raftEncodeTTLInlineCapability:
		return f.applyTTLInlineCapability(ctx, data[1:]), true
	case data[0] >= fsmwire.OpEncryptionMin && data[0] <= fsmwire.OpEncryptionMax:
		return f.applyEncryption(f.pendingApplyIdx, data[0], data[1:]), true
	default:
		return f.applyMigrationOrBackupOpcode(ctx, data)
	}
}

func (f *kvFSM) applyMigrationOrBackupOpcode(ctx context.Context, data []byte) (any, bool) {
	if resp, handled := f.applyMVCCOpcode(ctx, data); handled {
		return resp, true
	}
	if resp, handled := f.applyMigrationOpcode(ctx, data); handled {
		return resp, true
	}
	return f.applyBackupOpcode(ctx, data[0], data[1:])
}

func (f *kvFSM) applyMVCCOpcode(ctx context.Context, data []byte) (any, bool) {
	switch data[0] {
	case raftEncodeMVCCPromotion:
		return f.applyMVCCPromotionPlan(ctx, data[1:]), true
	case raftEncodeMVCCActivation:
		return f.applyMVCCActivation(ctx, data), true
	case raftEncodeMVCCHistory:
		return f.applyMVCCHistory(ctx, data[1:]), true
	case raftEncodeMVCCLearnerCompletion:
		return f.applyMVCCLearnerCompletion(ctx, data), true
	default:
		return nil, false
	}
}

func isSimpleControlOpcode(op byte) bool {
	return op == raftEncodeHLCLease || op == raftEncodeCommitTSFenceActivation || op == raftEncodeWatermarkAdvance
}

func isTwoGroupOpcode(op byte) bool {
	return op == raftEncodeTwoGroupPrepare || op == raftEncodeTwoGroupTerminal
}

func (f *kvFSM) applySimpleControlOpcode(ctx context.Context, data []byte) any {
	switch data[0] {
	case raftEncodeHLCLease:
		return f.applyHLCLease(data[1:])
	case raftEncodeCommitTSFenceActivation:
		return f.applyCommitTSFenceActivation(ctx, data[1:])
	default:
		return f.applyWatermarkAdvance(ctx, data[1:])
	}
}

func (f *kvFSM) applyTwoGroupOpcode(ctx context.Context, data []byte) any {
	if data[0] == raftEncodeTwoGroupPrepare {
		return f.applyTwoGroupPrepareEntry(ctx, data[1:])
	}
	return f.applyTwoGroupTerminalEntry(ctx, data[1:])
}

// applyMigrationOpcode handles the range-migration half of the reserved opcode
// space. Split out of applyReservedOpcode purely to keep that switch inside the
// cyclop budget; the two together are still one flat dispatch.
func (f *kvFSM) applyMigrationOpcode(ctx context.Context, data []byte) (any, bool) {
	switch data[0] {
	case raftEncodeMigrationImport:
		return f.applyMigrationImport(ctx, data[1:]), true
	case raftEncodeMigrationRetire:
		return f.applyMigrationRetire(ctx, data[1:]), true
	case raftEncodeMigrationPromote:
		return f.applyMigrationPromote(ctx, data[1:]), true
	case raftEncodeTargetReadiness:
		return f.applyTargetStagedReadiness(ctx, data[1:]), true
	case raftEncodeMigrationCleanup:
		return f.applyMigrationCleanup(ctx, data[1:]), true
	case raftengine.RetireV4SourceBracketOpcode:
		return f.applyV4SourceRetirement(ctx, data[1:]), true
	default:
		return nil, false
	}
}

// hlcLeasePayloadLen is the payload length (tag byte excluded) of an HLC lease entry.
const hlcLeasePayloadLen = 8 //nolint:mnd

// applyHLCLease decodes a physical ceiling from data and advances the shared HLC.
// data must be exactly 8 bytes: a big-endian int64 Unix millisecond value.
func (f *kvFSM) applyHLCLease(data []byte) any {
	if len(data) != hlcLeasePayloadLen {
		return errors.Newf("hlc lease: expected %d bytes, got %d", hlcLeasePayloadLen, len(data)) //nolint:wrapcheck // creating new error, nothing to wrap
	}
	ceilingMs := int64(binary.BigEndian.Uint64(data)) //nolint:gosec // value is a Unix ms timestamp encoded as uint64; fits in int64 for any sane date
	if f.hlc != nil && ceilingMs > 0 {
		f.hlc.SetPhysicalCeiling(ceilingMs)
	}
	return nil
}

const (
	raftEncodeSingle byte = 0x00
	raftEncodeBatch  byte = 0x01
	// raftEncodeHLCLease marks an entry that carries only a physical ceiling for
	// the HLC. The payload is 8 bytes: a big-endian int64 Unix millisecond value.
	// These entries do not touch the MVCC store; they only advance the shared HLC
	// physicalCeiling so the logical counter can continue to increment in memory.
	raftEncodeHLCLease byte = 0x02
	// raftEncodeMigrationImport carries a target-group range-migration import
	// batch. Every target voter applies the raw MVCC versions, import ack, and
	// migration HLC floor before the RPC handler returns success.
	raftEncodeMigrationImport byte = 0x09
	// raftEncodeMigrationRetire carries target-group metadata retirement for a
	// completed migration job. Every target voter drops import/progress state.
	raftEncodeMigrationRetire byte = 0x0c
	// raftEncodeMigrationPromote carries a target-group range-migration staged
	// data promotion chunk. Every target voter atomically copies staged MVCC
	// versions into the live keyspace and removes the promoted staged rows.
	raftEncodeMigrationPromote byte = raftengine.MigrationPromoteFrameOpcode
	// raftEncodeTargetReadiness carries the target-local staged-readiness
	// guard. It must be replicated through the target Raft group before the
	// migration controller can treat a target as fail-closed for cutover.
	//
	// 0x0c was this opcode's value while this branch was open, but the base
	// branch independently assigned 0x0c to raftEncodeMigrationRetire. The
	// base merges first, so the readiness guard takes the next free value
	// rather than aliasing an opcode the apply switch already matches -- a
	// collision here misroutes committed entries, which is unrecoverable.
	//
	// 0x0a is deliberately skipped: a bare proto-marshalled RaftCommand starts
	// with 0x0a (field 1, wire type 2), which applyReservedOpcode would then
	// swallow. TestFSMApplyBatchKeepsPerRequestResults pins that.
	raftEncodeTargetReadiness byte = 0x0f
	// raftEncodeMigrationCleanup carries one bounded source/target physical
	// cleanup chunk or a per-job proof-record cleanup.
	raftEncodeMigrationCleanup byte = raftengine.MigrationCleanupFrameOpcode
)

func decodeRaftRequests(data []byte) ([]*pb.Request, error) {
	if len(data) == 0 {
		return nil, errors.WithStack(ErrInvalidRequest)
	}

	switch data[0] {
	case raftEncodeSingle:
		req := &pb.Request{}
		if err := proto.Unmarshal(data[1:], req); err != nil {
			return nil, errors.WithStack(err)
		}
		return []*pb.Request{req}, nil
	case raftEncodeBatch:
		cmd := &pb.RaftCommand{}
		if err := proto.Unmarshal(data[1:], cmd); err != nil {
			return nil, errors.WithStack(err)
		}
		if len(cmd.Requests) == 0 {
			return nil, errors.WithStack(ErrInvalidRequest)
		}
		return cmd.Requests, nil
	default:
		return decodeLegacyRaftRequest(data)
	}
}

func decodeLegacyRaftRequest(data []byte) ([]*pb.Request, error) {
	cmd := &pb.RaftCommand{}
	if err := proto.Unmarshal(data, cmd); err == nil && len(cmd.Requests) > 0 {
		return cmd.Requests, nil
	}
	req := &pb.Request{}
	if err := proto.Unmarshal(data, req); err != nil {
		return nil, errors.WithStack(err)
	}
	return []*pb.Request{req}, nil
}

func requestCommitTS(r *pb.Request) (uint64, error) {
	if r == nil {
		return 0, errors.WithStack(ErrInvalidRequest)
	}

	commitTS := r.Ts
	if r.IsTxn && (r.Phase == pb.Phase_COMMIT || r.Phase == pb.Phase_ABORT || r.Phase == pb.Phase_NONE) {
		meta, _, err := extractTxnMeta(r.Mutations)
		if err != nil {
			return 0, errors.WithStack(err)
		}
		if meta.CommitTS == 0 {
			return 0, errors.WithStack(ErrTxnCommitTSRequired)
		}
		commitTS = meta.CommitTS
	}
	return commitTS, nil
}

// ErrTargetReadinessApply marks an apply that could not prove target-staged
// readiness. It is deliberately a halt rather than an ordinary response: the
// entry is already committed, so a voter that returns an ordinary error here
// advances its applied index and permanently skips a write the rest of the
// cluster performed.
//
// The underlying readiness check still reads the catalog watcher's current view
// (f.routes.Current()), which is process-local: it arrives over the cross-group
// catalog stream with no ordering relationship to this Raft log, so two voters
// at the same index can legitimately disagree. Halting converts that silent
// divergence into a loud stop. It does not make apply deterministic -- see
// docs/design/2026_09_05_proposed_apply_time_readiness_evidence.md for that.
var ErrTargetReadinessApply = errors.New("target staged readiness: FSM apply could not prove readiness; halting apply")

// errTargetReadinessUnproven marks the ONE ErrRouteCutoverPending verdict that
// depends on process-local state: the target-readiness proof, which reads the
// catalog watcher's current view.
//
// The source-read fence returns the same sentinel but is a replicated,
// deterministic verdict -- every replica reads the same readiness states from
// its own store and reaches the same answer -- so it is an ordinary transaction
// rejection. Halting on it would stop every source replica during a normal
// cutover, which is why the halt keys off this mark rather than off
// ErrRouteCutoverPending itself.
var errTargetReadinessUnproven = errors.New("target staged readiness unproven from the local catalog view")

// errMigrationTrackerPersistence marks process-local failures while recording
// the minimum admitted write timestamp for an armed migration. A voter that
// advances past the entry without this record can later report a higher safe
// frontier than peers that persisted it.
var errMigrationTrackerPersistence = errors.New("migration write tracker persistence failed")

func (f *kvFSM) applyRequest(ctx context.Context, r *pb.Request) any {
	if err := f.applyRequestErr(ctx, r); err != nil {
		return applyErrorResponse(err)
	}
	return nil
}

// applyErrorResponse decides whether an apply error is an ordinary rejection or
// has to halt this replica.
//
// Only a verdict that depended on process-local state halts: the replica cannot
// know whether its peers reached the same answer, so advancing past the entry
// risks silent divergence. Every deterministic rejection -- route fences,
// timestamp floors, malformed requests -- stays ordinary, because every replica
// reaches it for the same entry and halting would stop the group during normal
// operation.
func applyErrorResponse(err error) any {
	if halt := haltResponseFor(err); halt != nil {
		return halt
	}
	return err
}

// haltResponseFor returns the halt response for an apply error that must stop
// this replica, or nil when the error is an ordinary rejection.
//
// Both Apply paths -- the single-request one and the batch loop -- consult this
// so the classification cannot drift between them. It did: the batch loop used
// to record every error as a per-request result, so a coalesced write carrying
// an unproven readiness verdict advanced the applied index instead of halting.
func haltResponseFor(err error) *haltApplyResponse {
	if errors.IsAny(err, errRedisFenceGCState, errTxnDecisionGCRead, errTxnAttemptReceiptRead, store.ErrRedisKeyIndexApply, encryption.ErrEncryptionApply) {
		return haltErr(err)
	}
	if errors.Is(err, errAppliedRouteCatalog) {
		return haltErr(err)
	}
	if errors.Is(err, errTargetReadinessUnproven) {
		return haltErr(errors.Wrap(errors.Mark(err, ErrTargetReadinessApply), "kv/fsm: apply target readiness"))
	}
	if errors.Is(err, errMigrationTrackerPersistence) {
		return haltErr(errors.Wrap(errors.Mark(err, ErrTargetReadinessApply), "kv/fsm: persist migration write tracker"))
	}
	return nil
}

func (f *kvFSM) applyRequestErr(ctx context.Context, r *pb.Request) error {
	commitTS, err := f.applyRequestData(ctx, r)
	if err != nil {
		return err
	}
	f.observeAppliedCommitTS(commitTS)
	return nil
}

func (f *kvFSM) applyRequestData(ctx context.Context, r *pb.Request) (uint64, error) {
	ctx, commitTS, err := f.prepareRequestForApply(ctx, r)
	if err != nil {
		return 0, err
	}
	if err := f.handleRequest(ctx, r, commitTS); err != nil {
		return 0, errors.WithStack(err)
	}
	return commitTS, nil
}

func (f *kvFSM) prepareRequestForApply(ctx context.Context, r *pb.Request) (context.Context, uint64, error) {
	if err := f.verifyApplyRequestIngress(ctx, r); err != nil {
		return ctx, 0, err
	}
	ctx = context.WithValue(ctx, applyReadinessContextKey{}, struct{}{})
	var err error
	ctx, err = f.withMigrationOwnershipEvidence(ctx, r)
	if err != nil {
		return ctx, 0, markMigrationApplyRejection(r, err)
	}
	if err := f.verifyPrepareCreationGate(r); err != nil {
		return ctx, 0, err
	}
	commitTS, err := requestCommitTS(r)
	if err != nil {
		return ctx, 0, err
	}
	if err := f.verifyBackupTimestampFloor(r, commitTS); err != nil {
		return ctx, 0, err
	}
	return ctx, commitTS, nil
}

func (f *kvFSM) verifyApplyRequestIngress(ctx context.Context, r *pb.Request) error {
	if err := f.verifyTxnDecisionAdmission(ctx, r); err != nil {
		return err
	}
	if f.twoGroupPrepareEnabled.Load() {
		if err := verifyTwoGroupApplyRequestIngress(ctx, r); err != nil {
			return err
		}
	}
	if f.migrationNamespaceVersion.Load() != 0 {
		if err := verifyRequestMigrationControlKeys(r); err != nil {
			return err
		}
	}
	return nil
}

func verifyTwoGroupApplyRequestIngress(ctx context.Context, r *pb.Request) error {
	if r == nil || !r.IsTxn {
		return nil
	}
	switch r.Phase {
	case pb.Phase_NONE:
		return nil
	case pb.Phase_PREPARE:
		if ctx.Value(twoGroupPrepareApplyContextKey{}) == true {
			return nil
		}
	case pb.Phase_COMMIT, pb.Phase_ABORT:
		if ctx.Value(twoGroupTerminalApplyContextKey{}) == true {
			return nil
		}
	default:
	}
	return errors.WithStack(ErrTwoGroupAdmission)
}

func (f *kvFSM) handleRequest(ctx context.Context, r *pb.Request, commitTS uint64) error {
	if err := f.validateAbsenceRequest(r); err != nil {
		return err
	}
	switch {
	case r.IsTxn:
		return f.handleTxnRequest(ctx, r, commitTS)
	default:
		return f.handleRawRequest(ctx, r, commitTS)
	}
}

func (f *kvFSM) handleRawRequest(ctx context.Context, r *pb.Request, commitTS uint64) error {
	if err := f.verifyWriteFence(ctx, r); err != nil {
		return markMigrationApplyRejection(r, err)
	}
	floorSnap, err := f.routeFloorSnapshotForRequest(ctx, r)
	if err != nil {
		return err
	}
	// DEL_PREFIX mutations are handled by the store's DeletePrefixAt which
	// scans and writes tombstones locally. A DEL_PREFIX request must be the
	// sole mutation in a request (enforced by the coordinator's toRawRequest).
	if hasDelPrefix, prefix := extractDelPrefix(r.Mutations); hasDelPrefix {
		return f.handleDelPrefixWithFloorSnapshot(ctx, prefix, commitTS, floorSnap)
	}

	if err := f.validateRawMutationsForApply(ctx, r, commitTS, floorSnap); err != nil {
		return err
	}
	muts, err := toStoreMutations(r.Mutations)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := f.verifyMigrationTransferSize(ctx, muts); err != nil {
		return err
	}
	if err := f.recordMigrationWrite(ctx, r.Mutations, commitTS); err != nil {
		return err
	}
	if err := f.applyRawMutations(ctx, muts, commitTS); err != nil {
		return err
	}
	f.notifyApplyObservers(commitTS, r.Mutations)
	return nil
}

func (f *kvFSM) validateRawMutationsForApply(ctx context.Context, r *pb.Request, commitTS uint64, floorSnap RouteSnapshot) error {
	bypassKeys := writeFenceBypassKeySet(r.GetWriteFenceBypassKeys())
	for _, mut := range r.GetMutations() {
		if err := f.validateRawMutationForApply(ctx, mut, bypassKeys, commitTS, floorSnap); err != nil {
			return err
		}
	}
	return nil
}

func (f *kvFSM) validateRawMutationForApply(ctx context.Context, mut *pb.Mutation, writeFenceBypassKeys map[string]struct{}, commitTS uint64, floorSnap RouteSnapshot) error {
	if mut == nil || len(mut.Key) == 0 {
		return errors.WithStack(ErrInvalidRequest)
	}
	// Raw requests should not mutate txn-internal keys.
	if isTxnInternalKey(mut.Key) {
		return errors.WithStack(ErrInvalidRequest)
	}
	// Nor the migration and catalog control namespaces. Those are written only
	// by the typed internal commands (catalog applies, migration import and
	// promote), never by a RawKV mutation. The check is a pure function of the
	// key, so every replica reaches the same verdict for the same entry.
	if distribution.IsReservedControlKey(mut.Key) {
		return errors.WithStack(ErrInvalidRequest)
	}
	if err := f.verifyRawMutationFencesAndFloors(ctx, mut.Key, writeFenceBypassKeys, commitTS, floorSnap); err != nil {
		return err
	}
	if err := f.assertNoConflictingTxnLock(ctx, mut.Key, nil, 0); err != nil {
		return err
	}
	return nil
}

// verifyRawMutationFencesAndFloors runs the fence, floor and migration-readiness
// gates for one raw mutation key. Split out of validateRawMutationForApply to
// keep that function inside the cyclop budget.
func (f *kvFSM) verifyRawMutationFencesAndFloors(
	ctx context.Context,
	key []byte,
	writeFenceBypassKeys map[string]struct{},
	commitTS uint64,
	floorSnap RouteSnapshot,
) error {
	if err := f.verifySourceWriteFenceForRange(ctx, key, nextScanCursor(key)); err != nil {
		return err
	}
	if _, bypass := writeFenceBypassKeys[string(key)]; !bypass {
		if err := f.verifyRouteNotFencedForKey(ctx, key); err != nil {
			return err
		}
	}
	if err := verifyRouteWriteTimestampFloorForKeyFromSnapshot(floorSnap, key, commitTS); err != nil {
		return err
	}
	// A pinned request is governed by its observed snapshot alone -- that is the
	// whole point of pinning, and re-checking the current snapshot would reject
	// writes the pinned view admits. An unpinned apply has no observed view, so
	// the current snapshot's floor is the only one that can bound it.
	if floorSnap == nil {
		if err := f.verifyRouteWriteFloorForKey(ctx, key, commitTS); err != nil {
			return err
		}
	}
	return f.verifyTargetReadinessForRange(ctx, key, nextScanCursor(key))
}

// extractDelPrefix checks if the mutations contain a DEL_PREFIX operation.
// If found, it validates that no other operation types are mixed in.
func extractDelPrefix(muts []*pb.Mutation) (bool, []byte) {
	for _, mut := range muts {
		if mut != nil && mut.Op == pb.Op_DEL_PREFIX {
			return true, mut.Key
		}
	}
	return false, nil
}

// handleDelPrefix delegates prefix deletion to the store. Transaction-internal
// keys are always excluded to preserve transactional integrity.
func (f *kvFSM) handleDelPrefix(ctx context.Context, prefix []byte, commitTS uint64) error {
	return f.handleDelPrefixWithFloorSnapshot(ctx, prefix, commitTS, nil)
}

func (f *kvFSM) handleDelPrefixWithFloorSnapshot(ctx context.Context, prefix []byte, commitTS uint64, floorSnap RouteSnapshot) error {
	// DEL_PREFIX never reaches validateRawMutationsForApply, so the control
	// namespaces are gated here as well. A prefix is refused both when it sits
	// inside one and when it is broad enough to sweep one up.
	if distribution.ReservedControlPrefixIntersects(prefix) {
		return errors.WithStack(ErrInvalidRequest)
	}
	if err := f.verifyRouteNotFencedForPrefix(ctx, prefix); err != nil {
		return err
	}
	if err := f.verifyTargetReadinessForPrefix(ctx, prefix); err != nil {
		return err
	}
	if err := verifyRouteWriteTimestampFloorForPrefixFromSnapshot(floorSnap, prefix, commitTS); err != nil {
		return err
	}
	if floorSnap == nil {
		if err := f.verifyRouteWriteFloorForPrefix(ctx, prefix, commitTS); err != nil {
			return err
		}
	}
	if err := f.recordMigrationWrite(ctx, []*pb.Mutation{{Op: pb.Op_DEL_PREFIX, Key: prefix}}, commitTS); err != nil {
		return err
	}
	deletes := []store.PrefixDelete{{
		Prefix:        prefix,
		ExcludePrefix: txnCommonPrefix,
	}}
	for _, del := range f.stagedVisibilityPrefixDeletesForApply(ctx, prefix, txnCommonPrefix) {
		deletes = append(deletes, store.PrefixDelete{
			Prefix:        del.prefix,
			ExcludePrefix: del.excludePrefix,
		})
	}
	if err := f.store.DeletePrefixesAtRaftAt(ctx, deletes, commitTS, f.pendingApplyIdx); err != nil {
		return errors.WithStack(err)
	}
	f.notifyApplyObserver(commitTS, pb.Op_DEL_PREFIX, prefix)
	return nil
}

func (f *kvFSM) routeFloorSnapshotForRequest(ctx context.Context, r *pb.Request) (RouteSnapshot, error) {
	routes := f.routeHistoryForContext(ctx)
	if routes == nil || f.shardGroupID == 0 {
		return nil, nil
	}
	observedVer, pinned := DecodeObservedRouteVersion(r.GetObservedRouteVersion())
	if !pinned {
		return nil, nil
	}
	snap, ok := routes.SnapshotAt(observedVer)
	if !ok {
		return nil, errors.WithStack(ErrComposed1VersionGCd)
	}
	return snap, nil
}

type fsmStagedVisibilityPrefixDelete struct {
	prefix        []byte
	excludePrefix []byte
}

func (f *kvFSM) stagedVisibilityPrefixDeletesForApply(ctx context.Context, prefix []byte, excludePrefix []byte) []fsmStagedVisibilityPrefixDelete {
	if f == nil || f.shardGroupID == 0 {
		return nil
	}
	history := f.routeHistoryForContext(ctx)
	if history == nil {
		return nil
	}
	snap, ok := history.Current()
	if !ok {
		return nil
	}
	start, end := routePrefixRange(prefix)
	routes := snap.IntersectingRoutes(start, end)
	out := make([]fsmStagedVisibilityPrefixDelete, 0, len(routes))
	seen := make(map[string]struct{}, len(routes))
	for _, route := range routes {
		if route.GroupID != f.shardGroupID || !routeHasStagedVisibility(route) {
			continue
		}
		stagedPrefix := distribution.MigrationStagedDataKey(route.MigrationJobID, prefix)
		var stagedExclude []byte
		if excludePrefix != nil {
			stagedExclude = distribution.MigrationStagedDataKey(route.MigrationJobID, excludePrefix)
		}
		dedupeKey := string(stagedPrefix) + "\x00" + string(stagedExclude)
		if _, ok := seen[dedupeKey]; ok {
			continue
		}
		seen[dedupeKey] = struct{}{}
		out = append(out, fsmStagedVisibilityPrefixDelete{prefix: stagedPrefix, excludePrefix: stagedExclude})
	}
	return out
}

func (f *kvFSM) verifyRouteNotFencedForMutations(ctx context.Context, muts []*pb.Mutation, bypassKeys map[string]struct{}) error {
	for _, mut := range muts {
		if mut == nil || len(mut.Key) == 0 || isTxnInternalKey(mut.Key) {
			continue
		}
		if err := f.verifySourceWriteFenceForRange(ctx, mut.Key, nextScanCursor(mut.Key)); err != nil {
			return err
		}
		if _, bypass := bypassKeys[string(mut.Key)]; bypass {
			continue
		}
		if err := f.verifyRouteNotFencedForKey(ctx, mut.Key); err != nil {
			return err
		}
	}
	return nil
}

func (f *kvFSM) verifyRouteNotFencedForKey(ctx context.Context, key []byte) error {
	routes := f.routeHistoryForContext(ctx)
	if routes == nil {
		return nil
	}
	snap, ok := routes.Current()
	if !ok {
		return nil
	}
	if start, end, ok := s3BucketAuxiliaryRouteRange(key); ok {
		route, found := s3BucketAuxiliaryOwnerRouteFromRange(start, end, snap.IntersectingRoutes(start, end))
		if found && route.State == distribution.RouteStateWriteFenced {
			return errors.Wrapf(ErrRouteWriteFenced, "key %q route range [%q,%q)", key, start, end)
		}
		return nil
	}
	rkey := routeKey(key)
	if snap.WriteFencedForKey(rkey) {
		return errors.Wrapf(ErrRouteWriteFenced, "key %q routeKey %q", key, rkey)
	}
	return nil
}

func (f *kvFSM) verifyRouteNotFencedForPrefix(ctx context.Context, prefix []byte) error {
	start, end := routePrefixRange(prefix)
	if err := f.verifySourceWriteFenceForRouteRange(ctx, start, end); err != nil {
		return err
	}
	routes := f.routeHistoryForContext(ctx)
	if routes == nil {
		return nil
	}
	snap, ok := routes.Current()
	if !ok {
		return nil
	}
	if !snap.WriteFencedIntersects(start, end) {
		return nil
	}
	return errors.Wrapf(ErrRouteWriteFenced, "prefix %q route range [%q,%q)", prefix, start, end)
}

func verifyRouteWriteTimestampFloorForRoute(route distribution.Route, key []byte, commitTS uint64) error {
	if route.MinWriteTSExclusive == 0 || commitTS > route.MinWriteTSExclusive {
		return nil
	}
	return errors.Wrapf(ErrRouteWriteTimestampTooLow, "key %q routeKey %q commit_ts=%d floor=%d", key, routeKey(key), commitTS, route.MinWriteTSExclusive)
}

func verifyRouteWriteTimestampFloorForRange(route distribution.Route, key, start, end []byte, commitTS uint64) error {
	if route.MinWriteTSExclusive == 0 || commitTS > route.MinWriteTSExclusive {
		return nil
	}
	return errors.Wrapf(ErrRouteWriteTimestampTooLow, "key %q route range [%q,%q) commit_ts=%d floor=%d", key, start, end, commitTS, route.MinWriteTSExclusive)
}

func uniqueTxnMutations(muts []*pb.Mutation) ([]*pb.Mutation, error) {
	uniq, err := uniqueMutations(muts)
	if err != nil {
		return nil, err
	}
	return uniq, nil
}

func verifyRouteWriteTimestampFloorForKeyFromSnapshot(snap RouteSnapshot, key []byte, commitTS uint64) error {
	if snap == nil || commitTS == 0 {
		return nil
	}
	if start, end, ok := s3BucketAuxiliaryRouteRange(key); ok {
		route, found := s3BucketAuxiliaryOwnerRouteFromRange(start, end, snap.IntersectingRoutes(start, end))
		if found {
			return verifyRouteWriteTimestampFloorForRange(route, key, start, end, commitTS)
		}
		return nil
	}
	rkey := routeKey(key)
	if route, ok := snap.RouteOf(rkey); ok {
		if err := verifyRouteWriteTimestampFloorForRoute(route, key, commitTS); err != nil {
			return err
		}
	}
	return nil
}

func verifyRouteWriteTimestampFloorsForMutationsFromSnapshot(snap RouteSnapshot, muts []*pb.Mutation, commitTS uint64) error {
	for _, mut := range muts {
		if mut == nil || len(mut.Key) == 0 || isTxnInternalKey(mut.Key) {
			continue
		}
		if err := verifyRouteWriteTimestampFloorForKeyFromSnapshot(snap, mut.Key, commitTS); err != nil {
			return err
		}
	}
	return nil
}

func verifyRouteWriteTimestampFloorForPrefixFromSnapshot(snap RouteSnapshot, prefix []byte, commitTS uint64) error {
	if snap == nil || commitTS == 0 {
		return nil
	}
	start, end := routePrefixRange(prefix)
	for _, route := range snap.IntersectingRoutes(start, end) {
		if err := verifyRouteWriteTimestampFloorForRange(route, prefix, start, end, commitTS); err != nil {
			return err
		}
	}
	return nil
}

func (f *kvFSM) verifyRouteWriteFloorForMutations(ctx context.Context, muts []*pb.Mutation, commitTS uint64) error {
	for _, mut := range muts {
		if mut == nil || len(mut.Key) == 0 || isTxnInternalKey(mut.Key) {
			continue
		}
		if err := f.verifyRouteWriteFloorForKey(ctx, mut.Key, commitTS); err != nil {
			return err
		}
	}
	return nil
}

func (f *kvFSM) verifySourceWriteFenceForRange(ctx context.Context, start []byte, end []byte) error {
	routeStart, routeEnd := readinessRouteRangeForScan(start, end)
	return f.verifySourceWriteFenceForRouteRange(ctx, routeStart, routeEnd)
}

func (f *kvFSM) verifySourceWriteFenceForRouteRange(ctx context.Context, routeStart []byte, routeEnd []byte) error {
	reader, ok := f.store.(store.MigrationTargetReadinessReader)
	if !ok {
		return nil
	}
	states, err := reader.MigrationTargetReadinessStates(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	for _, state := range states {
		if state.Armed && state.SourceWriteFence && routeRangeIntersects(routeStart, routeEnd, state.RouteStart, state.RouteEnd) {
			return errors.Wrapf(ErrRouteWriteFenced, "source migration fence job %d route range [%q,%q)", state.JobID, routeStart, routeEnd)
		}
	}
	return nil
}

func (f *kvFSM) verifyTargetReadinessForMutations(ctx context.Context, muts []*pb.Mutation) error {
	for _, mut := range muts {
		if mut == nil || len(mut.Key) == 0 || isTxnInternalKey(mut.Key) {
			continue
		}
		if err := f.verifyTargetReadinessForRange(ctx, mut.Key, nextScanCursor(mut.Key)); err != nil {
			return err
		}
	}
	return nil
}

func (f *kvFSM) verifyTargetReadinessForReadKeys(ctx context.Context, keys [][]byte) error {
	for _, key := range keys {
		if isTxnInternalKey(key) {
			continue
		}
		if err := f.verifySourceReadFenceForRange(ctx, key, nextScanCursor(key)); err != nil {
			return err
		}
		if err := f.verifyTargetReadinessForRange(ctx, key, nextScanCursor(key)); err != nil {
			return err
		}
	}
	return nil
}

func (f *kvFSM) verifySourceReadFenceForRange(ctx context.Context, start []byte, end []byte) error {
	reader, ok := f.store.(store.MigrationTargetReadinessReader)
	if !ok {
		return nil
	}
	states, err := reader.MigrationTargetReadinessStates(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	routeStart, routeEnd := readinessRouteRangeForScan(start, end)
	if sourceReadFenceApplies(states, routeStart, routeEnd) {
		return errors.WithStack(ErrRouteCutoverPending)
	}
	return nil
}

func (f *kvFSM) verifyTargetReadinessForTxnFootprint(ctx context.Context, muts []*pb.Mutation, readKeys [][]byte, primaryKey []byte) error {
	if len(primaryKey) != 0 && !isTxnInternalKey(primaryKey) {
		if err := f.verifyTargetReadinessForRange(ctx, primaryKey, nextScanCursor(primaryKey)); err != nil {
			return err
		}
	}
	if err := f.verifyTargetReadinessForReadKeys(ctx, readKeys); err != nil {
		return err
	}
	return f.verifyTargetReadinessForMutations(ctx, muts)
}

func (f *kvFSM) verifyTargetReadinessForPrefix(ctx context.Context, prefix []byte) error {
	start, end := routePrefixRange(prefix)
	return f.verifyTargetReadinessForRouteRange(ctx, start, end)
}

func (f *kvFSM) verifyTargetReadinessForRange(ctx context.Context, start []byte, end []byte) error {
	routeStart, routeEnd := readinessRouteRange(start, end)
	return f.verifyTargetReadinessForRouteRange(ctx, routeStart, routeEnd)
}

func (f *kvFSM) verifyTargetReadinessForRouteRange(ctx context.Context, routeStart []byte, routeEnd []byte) error {
	_, err := f.targetReadyRoutesForRouteRange(ctx, routeStart, routeEnd)
	return err
}

func (f *kvFSM) targetReadyRoutesForRange(ctx context.Context, start []byte, end []byte) ([]distribution.Route, error) {
	routeStart, routeEnd := readinessRouteRange(start, end)
	return f.targetReadyRoutesForRouteRange(ctx, routeStart, routeEnd)
}

func (f *kvFSM) targetReadyRoutesForRouteRange(ctx context.Context, routeStart []byte, routeEnd []byte) ([]distribution.Route, error) {
	if _, applying := ctx.Value(applyReadinessContextKey{}).(struct{}); applying {
		return f.appliedTargetReadyRoutesForRouteRange(ctx, routeStart, routeEnd)
	}
	routes, catalogVersion, proof := f.currentShardRoutesForRouteRange(ctx, routeStart, routeEnd)

	reader, ok := f.store.(store.MigrationTargetReadinessReader)
	if !ok {
		return routes, nil
	}
	states, err := reader.MigrationTargetReadinessStates(ctx)
	if err != nil {
		// A local store read that failed on this replica only. Returning it as
		// an ordinary error lets this voter advance past an entry its healthy
		// peers applied, so it is marked for the same halt as the unprovable
		// verdict below.
		return nil, errors.WithStack(errors.Mark(err, errTargetReadinessUnproven))
	}
	if len(states) == 0 {
		return routes, nil
	}
	if targetReadinessStatesSatisfied(states, routes, routeStart, routeEnd, f.shardGroupID, catalogVersion, proof) {
		return routes, nil
	}
	// This verdict rests on routes/catalogVersion, which came from the catalog
	// watcher's current view -- process-local. Mark it so apply can halt on this
	// one and only this one; see errTargetReadinessUnproven.
	return nil, errors.WithStack(errors.Mark(ErrRouteCutoverPending, errTargetReadinessUnproven))
}

type applyReadinessContextKey struct{}

func (f *kvFSM) appliedTargetReadyRoutesForRouteRange(ctx context.Context, routeStart []byte, routeEnd []byte) ([]distribution.Route, error) {
	reader, ok := f.store.(store.MigrationTargetReadinessReader)
	if !ok {
		routes, _, _ := f.currentShardRoutesForRouteRange(ctx, routeStart, routeEnd)
		return routes, nil
	}
	states, err := reader.MigrationTargetReadinessStates(ctx)
	if err != nil {
		return nil, errors.WithStack(errors.Mark(err, errTargetReadinessUnproven))
	}
	if !targetReadinessGuardIntersects(states, routeStart, routeEnd) {
		routes, _, _ := f.currentShardRoutesForRouteRange(ctx, routeStart, routeEnd)
		return routes, nil
	}
	if evidence, _ := ctx.Value(applyRouteHistoryKey{}).(applyRouteHistory); !evidence.migrationEvidence {
		return nil, errors.WithStack(ErrRouteCutoverPending)
	}
	routes, catalogVersion, proof := f.currentShardRoutesForRouteRange(ctx, routeStart, routeEnd)
	if proof && targetReadinessStatesSatisfied(states, routes, routeStart, routeEnd, f.shardGroupID, catalogVersion, proof) {
		return routes, nil
	}
	return nil, errors.WithStack(ErrRouteCutoverPending)
}

func targetReadinessGuardIntersects(states []store.TargetStagedReadinessState, routeStart []byte, routeEnd []byte) bool {
	for _, ready := range states {
		if ready.Armed && !ready.SourceWriteFence && !ready.SourceReadFence && !ready.TrackWrites &&
			routeRangeIntersects(routeStart, routeEnd, ready.RouteStart, ready.RouteEnd) {
			return true
		}
	}
	return false
}

func (f *kvFSM) currentShardRoutesForRouteRange(ctx context.Context, routeStart []byte, routeEnd []byte) ([]distribution.Route, uint64, bool) {
	history := f.routeHistoryForContext(ctx)
	if history == nil {
		return nil, 0, false
	}
	snap, ok := history.Current()
	if !ok {
		return nil, 0, false
	}
	routes := make([]distribution.Route, 0)
	for _, route := range snap.IntersectingRoutes(routeStart, routeEnd) {
		if route.GroupID == f.shardGroupID {
			routes = append(routes, route)
		}
	}
	return routes, snap.Version(), true
}

func targetReadinessStatesSatisfied(
	states []store.TargetStagedReadinessState,
	routes []distribution.Route,
	routeStart []byte,
	routeEnd []byte,
	groupID uint64,
	catalogVersion uint64,
	proof bool,
) bool {
	for _, ready := range states {
		if !ready.Armed || ready.SourceWriteFence || ready.SourceReadFence || ready.TrackWrites ||
			!routeRangeIntersects(routeStart, routeEnd, ready.RouteStart, ready.RouteEnd) {
			continue
		}
		if !proof || !routesSatisfyTargetReadiness(routes, ready, groupID, catalogVersion) {
			return false
		}
	}
	return true
}

func routesSatisfyTargetReadiness(routes []distribution.Route, ready store.TargetStagedReadinessState, groupID uint64, catalogVersion uint64) bool {
	matched := false
	for _, route := range routes {
		if route.GroupID != groupID {
			continue
		}
		if !routeRangeIntersects(route.Start, route.End, ready.RouteStart, ready.RouteEnd) {
			continue
		}
		matched = true
		if !routeSatisfiesTargetReadiness(route, ready, catalogVersion) {
			return false
		}
	}
	return matched
}

func (f *kvFSM) verifyRouteWriteFloorForKey(ctx context.Context, key []byte, commitTS uint64) error {
	routes := f.routeHistoryForContext(ctx)
	if routes == nil {
		return nil
	}
	snap, ok := routes.Current()
	if !ok {
		return nil
	}
	if err := f.verifyS3BucketAuxiliaryRouteWriteFloor(snap, key, commitTS); err != nil {
		return err
	}
	if _, _, ok := s3BucketAuxiliaryRouteRange(key); ok {
		return nil
	}
	rkey := routeKey(key)
	floor, ok := snap.WriteFloorForKey(rkey)
	if ok && commitTS != 0 && commitTS <= floor {
		return errors.Wrapf(ErrRouteWriteBelowFloor, "commit_ts %d <= floor %d for key %q routeKey %q", commitTS, floor, key, rkey)
	}
	return nil
}

// verifyS3BucketAuxiliaryRouteWriteFloor consults only the route that OWNS the
// auxiliary range, not every route the range happens to intersect. A floor on a
// non-owner sibling must not block the owner's writes -- the same correction
// verifyRouteNotFencedForKey makes for fences.
func (f *kvFSM) verifyS3BucketAuxiliaryRouteWriteFloor(snap RouteSnapshot, key []byte, commitTS uint64) error {
	if commitTS == 0 {
		return nil
	}
	start, end, ok := s3BucketAuxiliaryRouteRange(key)
	if !ok {
		return nil
	}
	route, found := s3BucketAuxiliaryOwnerRouteFromRange(start, end, snap.IntersectingRoutes(start, end))
	if !found || route.MinWriteTSExclusive == 0 || commitTS > route.MinWriteTSExclusive {
		return nil
	}
	return errors.Wrapf(ErrRouteWriteBelowFloor,
		"commit_ts %d <= floor %d for key %q route range [%q,%q)",
		commitTS, route.MinWriteTSExclusive, key, start, end)
}

func (f *kvFSM) verifyRouteWriteFloorForPrefix(ctx context.Context, prefix []byte, commitTS uint64) error {
	routes := f.routeHistoryForContext(ctx)
	if routes == nil || commitTS == 0 {
		return nil
	}
	snap, ok := routes.Current()
	if !ok {
		return nil
	}
	start, end := routePrefixRange(prefix)
	floor, ok := snap.WriteFloorIntersects(start, end)
	if !ok || commitTS > floor {
		return nil
	}
	return errors.Wrapf(ErrRouteWriteBelowFloor, "commit_ts %d <= floor %d for prefix %q route range [%q,%q)", commitTS, floor, prefix, start, end)
}

func routePrefixRange(prefix []byte) ([]byte, []byte) {
	if len(prefix) == 0 {
		return []byte(""), nil
	}
	if start, ok := s3keys.BucketGenerationRoutePrefixForCleanupPrefix(prefix); ok {
		return start, prefixScanEnd(start)
	}
	if start, ok := dynamoExactCleanupRouteKey(prefix); ok {
		return start, routePointRangeEnd(start)
	}
	if start, end, ok := fskeys.ChunkScanRouteBounds(prefix, prefixScanEnd(prefix)); ok {
		return start, end
	}
	if routeKeyspaceWideRawPrefix(prefix) {
		return []byte(""), nil
	}
	start := routeKey(prefix)
	return start, prefixScanEnd(start)
}

// RoutePrefixRange maps a raw key prefix to the routed key range it may touch.
func RoutePrefixRange(prefix []byte) ([]byte, []byte) {
	return routePrefixRange(prefix)
}

func dynamoExactCleanupRouteKey(prefix []byte) ([]byte, bool) {
	switch {
	case bytes.HasPrefix(prefix, dynamoTableMetaPrefixBytes),
		bytes.HasPrefix(prefix, dynamoTableGenerationPrefixBytes),
		bytes.HasPrefix(prefix, dynamoItemPrefixBytes),
		bytes.HasPrefix(prefix, dynamoSealPrefixBytes),
		bytes.HasPrefix(prefix, dynamoGSIPrefixBytes):
	default:
		return nil, false
	}
	start := routeKey(prefix)
	if len(start) == 0 || bytes.Equal(start, prefix) || !bytes.HasPrefix(start, dynamoRoutePrefixBytes) {
		return nil, false
	}
	return start, true
}

func routePointRangeEnd(start []byte) []byte {
	end := make([]byte, 0, len(start)+1)
	end = append(end, start...)
	end = append(end, 0)
	return end
}

func routeKeyspaceWideRawPrefix(prefix []byte) bool {
	if !rawPrefixMayContainRouteMappedKeys(prefix) {
		return false
	}
	return bytes.Equal(routeKey(prefix), prefix)
}

func rawPrefixMayContainRouteMappedKeys(prefix []byte) bool {
	for _, mappedPrefix := range routeMappedRawPrefixes {
		if bytes.HasPrefix(prefix, mappedPrefix) || bytes.HasPrefix(mappedPrefix, prefix) {
			return true
		}
	}
	return false
}

var routeMappedRawPrefixes = append([][]byte{
	[]byte(redisInternalRoutePrefix),
	[]byte(DynamoTableMetaPrefix),
	[]byte(DynamoTableGenerationPrefix),
	[]byte(DynamoItemPrefix),
	[]byte(DynamoSealPrefix),
	[]byte(DynamoGSIPrefix),
	[]byte(store.ListMetaPrefix),
	[]byte(store.ListItemPrefix),
	[]byte(store.ListMetaDeltaPrefix),
	[]byte(store.ListClaimPrefix),
	[]byte(store.HashMetaPrefix),
	[]byte(store.HashFieldPrefix),
	[]byte(store.HashMetaDeltaPrefix),
	[]byte(store.SetMetaPrefix),
	[]byte(store.SetMemberPrefix),
	[]byte(store.SetMetaDeltaPrefix),
	[]byte(store.ZSetMetaPrefix),
	[]byte(store.ZSetMemberPrefix),
	[]byte(store.ZSetScorePrefix),
	[]byte(store.ZSetMetaDeltaPrefix),
	[]byte(store.StreamMetaPrefix),
	[]byte(store.StreamEntryPrefix),
	[]byte(s3keys.BucketMetaPrefix),
	[]byte(s3keys.BucketGenerationPrefix),
	[]byte(s3keys.ObjectManifestPrefix),
	[]byte(s3keys.MigrationIntentPrefix),
	[]byte(s3keys.UploadMetaPrefix),
	[]byte(s3keys.UploadPartPrefix),
	[]byte(s3keys.BlobPrefix),
	[]byte(s3keys.GCUploadPrefix),
	[]byte(s3keys.RoutePrefix),
	fskeys.UsageRouteAllPrefix(),
}, sqsConcreteInternalPrefixBytes...)

var ErrNotImplemented = errors.New("not implemented")

func (f *kvFSM) Snapshot() (raftengine.Snapshot, error) {
	return f.captureSnapshot(f.store.Snapshot, false)
}

var _ raftengine.OwnerSnapshotCapturer = (*kvFSM)(nil)

func (f *kvFSM) CaptureOwnerSnapshot() (raftengine.Snapshot, error) {
	capture := f.store.Snapshot
	if owner, ok := f.store.(store.OwnerSnapshotCapturer); ok {
		capture = owner.CaptureOwnerSnapshot
	}
	return f.captureSnapshot(capture, true)
}

func (f *kvFSM) CaptureOwnerSnapshotAt(index uint64) (raftengine.Snapshot, error) {
	return f.captureSnapshot(func() (store.Snapshot, error) {
		return captureStoreSnapshotAt(f.store, index)
	}, true)
}

// Ordinary native callers can use their legacy capture when the local store
// has no indexed owner. Direct indexed requests remain strict.
func (f *kvFSM) AllowUnindexedSnapshotFallback() bool {
	return !supportsIndexedStoreSnapshot(f.store)
}

func supportsIndexedStoreSnapshot(st store.MVCCStore) bool {
	if routed, ok := st.(interface{ SupportsIndexedOwnerSnapshot() bool }); ok {
		return routed.SupportsIndexedOwnerSnapshot()
	}
	_, ok := st.(store.IndexedOwnerSnapshotCapturer)
	return ok
}

func (s *LeaderRoutedStore) SupportsIndexedOwnerSnapshot() bool {
	return s != nil && supportsIndexedStoreSnapshot(s.local)
}

func (s *LeaderRoutedStore) CaptureOwnerSnapshotAt(index uint64) (store.Snapshot, error) {
	if s == nil {
		return nil, errors.WithStack(store.ErrNotSupported)
	}
	return captureStoreSnapshotAt(s.local, index)
}

func captureStoreSnapshotAt(st store.MVCCStore, index uint64) (store.Snapshot, error) {
	owner, ok := st.(store.IndexedOwnerSnapshotCapturer)
	if !ok {
		return nil, errors.Wrapf(store.ErrNotSupported, "indexed snapshot capture on %T", st)
	}
	snap, err := owner.CaptureOwnerSnapshotAt(index)
	return snap, errors.WithStack(err)
}

// Guard the entire envelope, including the header and stores reached by fallback.
type ownedKVSnapshot struct {
	mu       sync.Mutex
	snapshot raftengine.Snapshot
	closeErr error
}

func (s *ownedKVSnapshot) WriteTo(w io.Writer) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snapshot == nil {
		return 0, errors.New("owned snapshot is closed")
	}
	n, err := s.snapshot.WriteTo(w)
	return n, errors.WithStack(err)
}

func (s *ownedKVSnapshot) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snapshot != nil {
		s.closeErr = s.snapshot.Close()
		s.snapshot = nil
	}
	return s.closeErr
}

func (f *kvFSM) captureSnapshot(capture func() (store.Snapshot, error), owned bool) (raftengine.Snapshot, error) {
	if err := f.rejectSnapshotWithActiveBackupPin(); err != nil {
		return nil, err
	}
	if err := f.checkSnapshotCheckpointConsistency(); err != nil {
		return nil, err
	}
	snapshot, err := capture()
	if err != nil {
		return nil, errors.WithStack(err)
	}

	cutover := uint64(0)
	if f.cutoverSource != nil {
		cutover = f.cutoverSource.RaftEnvelopeCutoverIndex()
	}
	emitted := f.snapLatch.observe(cutover)
	useV2 := emitted != 0 || f.snapLatch.latched() || f.encryptionCheckpoint.Index != 0

	envelope := &kvFSMSnapshot{
		snapshot:   snapshot,
		ceilingMs:  hlcCeilingFromHLC(f.hlc),
		cutover:    emitted,
		useV2:      useV2,
		checkpoint: f.encryptionCheckpoint,
	}
	if owned {
		return &ownedKVSnapshot{snapshot: envelope}, nil
	}
	return envelope, nil
}

func (f *kvFSM) Restore(r io.Reader) error {
	return f.restoreSnapshot(r, func(payload io.Reader, checkpoint encryption.SnapshotCheckpoint) error {
		if checked, ok := f.store.(interface {
			RestoreChecked(io.Reader, encryption.SnapshotCheckpoint) error
		}); ok {
			return checked.RestoreChecked(payload, checkpoint)
		}
		return f.store.Restore(payload)
	})
}

func (f *kvFSM) RestoreWithRaftSnapshotCommit(r io.Reader, commit func() error) error {
	return f.RestoreWithRaftSnapshotCommitAt(r, 0, commit)
}

func (f *kvFSM) RestoreRaftSnapshotGeneration(r io.Reader, index uint64, stamp []byte, complete func() error) error {
	restorer, ok := f.store.(raftengine.SnapshotGenerationRestorer)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	return f.restoreSnapshot(r, func(payload io.Reader, checkpoint encryption.SnapshotCheckpoint) error {
		if checked, ok := f.store.(interface {
			RestoreRaftSnapshotGenerationChecked(io.Reader, uint64, []byte, func() error, encryption.SnapshotCheckpoint) error
		}); ok {
			return checked.RestoreRaftSnapshotGenerationChecked(payload, index, stamp, complete, checkpoint)
		}
		return restorer.RestoreRaftSnapshotGeneration(payload, index, stamp, complete)
	})
}

func (f *kvFSM) RestoreWithRaftSnapshotCommitAt(r io.Reader, index uint64, commit func() error) error {
	return f.restoreWithRaftSnapshotCommitAtValidated(r, index, commit, f.validateSnapshotCandidate)
}

func (f *kvFSM) RestoreWithRaftSnapshotCommitAtAndNamespace(r io.Reader, index uint64, members []uint64, commit func() error) error {
	return f.restoreWithRaftSnapshotNamespace(r, index, members, nil, commit)
}

func (f *kvFSM) RestoreWithRaftSnapshotCandidateCommit(r io.Reader, index uint64, members []uint64,
	validate func(raftengine.StateMachine) error, commit func() error,
) error {
	return f.restoreWithRaftSnapshotNamespace(r, index, members, validate, commit)
}

func (f *kvFSM) restoreWithRaftSnapshotNamespace(r io.Reader, index uint64, members []uint64,
	inspect func(raftengine.StateMachine) error, commit func() error,
) error {
	return f.restoreWithRaftSnapshotCommitAtValidated(r, index, commit, func(candidate store.MVCCStore) error {
		if err := f.validateSnapshotCandidate(candidate); err != nil {
			return err
		}
		probe := &kvFSM{store: candidate}
		if err := probe.RecoverNamespaceConfiguration(index, members); err != nil || inspect == nil {
			return err
		}
		return inspect(probe)
	})
}

func (f *kvFSM) RestoreWithRaftSnapshotCommitAtAndNamespaceFloor(r io.Reader, index uint64, members []uint64,
	minimum uint64, commit func() error,
) error {
	if minimum == 0 || minimum > index {
		return errors.WithStack(ErrMigrationNamespaceProtocol)
	}
	if _, ok := f.store.(interface {
		RestoreWithRaftSnapshotCommitAtCheckedWithCandidateValidation(io.Reader, uint64, func() error,
			encryption.SnapshotCheckpoint, func(store.MVCCStore) error) error
	}); !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	validate := func(candidate store.MVCCStore) error {
		if err := f.validateSnapshotCandidate(candidate); err != nil {
			return err
		}
		state, err := readNamespaceConfiguration(context.Background(), candidate)
		if err != nil {
			return err
		}
		if state.Index < minimum || state.Index > index {
			return errors.WithStack(ErrMigrationNamespaceProtocol)
		}
		return (&kvFSM{store: candidate}).RecoverNamespaceConfiguration(index, members)
	}
	return f.restoreWithRaftSnapshotCommitAtValidated(r, index, commit, validate)
}

func (f *kvFSM) restoreWithRaftSnapshotCommitAtValidated(r io.Reader, index uint64, commit func() error,
	validate func(store.MVCCStore) error,
) error {
	return f.restoreSnapshot(r, func(payload io.Reader, checkpoint encryption.SnapshotCheckpoint) error {
		if checked, ok := f.store.(interface {
			RestoreWithRaftSnapshotCommitAtCheckedWithCandidateValidation(io.Reader, uint64, func() error,
				encryption.SnapshotCheckpoint, func(store.MVCCStore) error) error
		}); ok {
			return checked.RestoreWithRaftSnapshotCommitAtCheckedWithCandidateValidation(payload, index, commit, checkpoint,
				validate)
		}
		if checked, ok := f.store.(interface {
			RestoreWithRaftSnapshotCommitAtChecked(io.Reader, uint64, func() error, encryption.SnapshotCheckpoint) error
		}); ok {
			return checked.RestoreWithRaftSnapshotCommitAtChecked(payload, index, commit, checkpoint)
		}
		if restorer, ok := f.store.(raftengine.IndexedSnapshotCommitRestorer); ok {
			return restorer.RestoreWithRaftSnapshotCommitAt(payload, index, commit)
		}
		if commit != nil {
			if restorer, ok := f.store.(raftengine.SnapshotCommitRestorer); ok {
				return restorer.RestoreWithRaftSnapshotCommit(payload, commit)
			}
			if err := commit(); err != nil {
				return err
			}
		}
		return f.store.Restore(payload)
	})
}

func (f *kvFSM) restoreSnapshot(r io.Reader,
	restoreStore func(io.Reader, encryption.SnapshotCheckpoint) error,
) error {
	f.InvalidateTTLInlineRecoveryProof()
	// Stage 8a §3.2: the bufio.Reader is owned by the caller (us) and
	// MUST be passed unchanged to the inner-store path on every branch
	// — buffered bytes can sit between the header consumption and the
	// inner-store read; switching readers silently loses them. If the
	// engine already handed us a *bufio.Reader, reuse it to avoid the
	// double-buffering overhead (gemini MEDIUM on PR #886); otherwise
	// wrap once at this boundary.
	br, ok := r.(*bufio.Reader)
	if !ok {
		br = bufio.NewReader(r)
	}
	ceilingU, cutover, checkpoint, err := ReadSnapshotHeaderWithCheckpoint(br)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := restoreStore(io.NopCloser(br), checkpoint); err != nil {
		return errors.WithStack(err)
	}
	return f.restoreSnapshotRuntime(ceilingU, cutover, checkpoint)
}

type snapshotRuntimeReader interface {
	store.MVCCPointReader
	LastCommitTS() uint64
}

func (f *kvFSM) restoreSnapshotRuntime(ceilingU, cutover uint64, checkpoint encryption.SnapshotCheckpoint) error {
	return f.restoreSnapshotRuntimeFrom(f.store, ceilingU, cutover, checkpoint)
}

func (f *kvFSM) restoreSnapshotRuntimeFrom(source snapshotRuntimeReader, ceilingU, cutover uint64, checkpoint encryption.SnapshotCheckpoint) error {
	if f.hlc != nil && ceilingU > 0 {
		f.hlc.SetPhysicalCeiling(int64(ceilingU)) //nolint:gosec // ceiling is a Unix ms timestamp encoded as uint64
	}
	// §3.4 snapshot-to-applier handoff: store the cutover for Stage
	// 6E's apply-hook to read on the next apply. Stays 0 for v1 and
	// headerless-legacy restores.
	f.restoredCutover = cutover
	checkpoint, err := checkpointForDurableFSM(source, checkpoint, false)
	if err != nil {
		return err
	}
	f.encryptionCheckpoint = checkpoint
	// Volatile pins do not travel in a snapshot, and the entries that would
	// have released them are compacted away by the time this replica installs
	// one. A pin this node applied before falling behind would otherwise keep
	// blocking compaction and snapshots here, and keep consuming backup
	// capacity, until its deadline lapsed. The durable floor below is the part
	// that does survive, and it is reloaded right after.
	if f.readTracker != nil {
		f.readTracker.ClearBackupPinsForGroup(f.shardGroupID)
	}
	if err := f.reloadSnapshotControlState(source); err != nil {
		return err
	}
	observeStoreLastCommitTS(f.hlc, source)
	return nil
}

func (f *kvFSM) reloadSnapshotControlState(source snapshotRuntimeReader) error {
	ctx := context.Background()
	f.backupFloorLoadErr = f.reloadBackupTimestampFloorFrom(ctx, source)
	if f.backupFloorLoadErr != nil {
		return errors.Wrap(f.backupFloorLoadErr, "restore backup timestamp floor")
	}
	if _, selected := source.(store.SnapshotGenerationReader); selected {
		// The store has already loaded the selected metadata with our compiler.
		f.versionRetirementLoadErr = nil
		f.versionRetirementConfigured = true
	} else {
		f.versionRetirementLoadErr = f.configureVersionRetirement()
		if f.versionRetirementLoadErr != nil {
			return errors.Wrap(f.versionRetirementLoadErr, "restore version retirement")
		}
	}
	f.replicatedPinLoadErr = f.reloadReplicatedBackupPinsFrom(ctx, source)
	if f.replicatedPinLoadErr != nil {
		return errors.Wrap(f.replicatedPinLoadErr, "restore replicated backup pins")
	}
	f.ttlInlineCapabilityLoadErr = f.reloadTTLInlineCapabilityFrom(ctx, source)
	if f.ttlInlineCapabilityLoadErr != nil {
		return errors.Wrap(f.ttlInlineCapabilityLoadErr, "restore TTL-inline capability")
	}
	return nil
}

// RestoredCutover returns the most recently restored v2
// raft_envelope_cutover_index, or 0 if the last Restore was v1 / headerless
// / has not yet been called. Stage 6E will consume this from the apply
// hook; visible here for test inspection (design §3.4 + §5).
func (f *kvFSM) RestoredCutover() uint64 {
	return f.restoredCutover
}

// ParseSnapshotHeader implements raftengine.SnapshotHeaderApplier
// phase 1 — the cold-start skip path's parse-without-side-effect
// step. The skip path only needs the header state because the FSM body
// is already present locally, so this reads the v1/v2 header and leaves
// the remainder untouched. Full-body CRC verification still happens on
// the restore path where the body bytes are consumed.
//
// IMPORTANT: this method MUST NOT touch f.hlc or f.restoredCutover.
// The engine calls ApplySnapshotHeader separately, only after the
// snapshot envelope checks pass. Mutating FSM state here would defeat
// the "no side-effect on parse failure" contract that the PR #910
// design §5 round-7 split is designed to preserve.
func (f *kvFSM) ParseSnapshotHeader(r io.Reader) (uint64, uint64, error) {
	const headerReadBufferSize = 4 << 10

	ceiling, cutover, err := ReadSnapshotHeader(bufio.NewReaderSize(r, headerReadBufferSize))
	if err != nil {
		return 0, 0, errors.WithStack(err)
	}
	return ceiling, cutover, nil
}

// ApplySnapshotHeader implements raftengine.SnapshotHeaderApplier
// phase 2 — pure assignment of the verified header state. Called
// only after ParseSnapshotHeader returned successfully and the
// snapshot file's footer matched the raft token. Mirrors
// the two side-effects Restore would have applied for the header
// portion (HLC physical ceiling + restoredCutover). See PR #910
// design §5 round-7.
func (f *kvFSM) ApplySnapshotHeader(ceiling, cutover uint64) {
	if f.hlc != nil && ceiling > 0 {
		f.hlc.SetPhysicalCeiling(int64(ceiling)) //nolint:gosec // ceiling is a Unix ms timestamp encoded as uint64
	}
	f.restoredCutover = cutover
}

// IsVolatileOnlyPayload satisfies raftengine.VolatileEntryClassifier.
// Returns true for HLC lease, backup-pin and read-watermark-advance payloads.
// A watermark advance writes only when it raises the persisted watermark, so
// a replay is a no-op on the store and restores the HLC ceiling it raised.
// HLC leases only call
// HLC.SetPhysicalCeiling, which is monotonic and lives purely in memory.
// Backup pins restore volatile retention state and also persist a monotonic
// timestamp floor; replaying the same floor is idempotent. After the cold-start
// skip gate fires, the engine still delivers WAL committed-tail entries past
// snapshot.Metadata.Index; without this classifier those entries get dropped
// along with KV/MVCC duplicates. HLC would lose the post-snapshot ceiling
// raise; backup pins would lose a post-snapshot retention fence.
//
// Re-applying KV/MVCC entries would re-execute OCC validation against
// store state that has already moved past commit_ts, surfacing
// spurious conflicts. Returning false for persistent internal tags
// preserves that idempotency. Encryption opcodes (0x03..0x07) MUST
// also return false — they persist DEK state in the encryption
// sidecar and re-applying would diverge the sidecar's
// RaftAppliedIndex from the engine's appliedIndex.
func (f *kvFSM) IsVolatileOnlyPayload(payload []byte) bool {
	return len(payload) > 0 && (payload[0] == raftEncodeHLCLease || payload[0] == raftEncodeBackup ||
		payload[0] == raftEncodeWatermarkAdvance)
}

func (f *kvFSM) handleTxnRequest(ctx context.Context, r *pb.Request, commitTS uint64) error {
	if err := f.verifyTxnRouteAdmission(ctx, r); err != nil {
		return err
	}
	switch r.Phase {
	case pb.Phase_PREPARE:
		return f.handlePrepareRequest(ctx, r)
	case pb.Phase_COMMIT:
		return f.handleCommitRequest(ctx, r)
	case pb.Phase_ABORT:
		return f.handleAbortRequest(ctx, r, commitTS)
	case pb.Phase_NONE:
		return f.handleOnePhaseTxnRequest(ctx, r, commitTS)
	default:
		return errors.WithStack(ErrUnknownRequestType)
	}
}

func (f *kvFSM) verifyTxnRouteAdmission(ctx context.Context, r *pb.Request) error {
	if migrationResolutionAuthorized(ctx, r) {
		return nil
	}
	if err := f.verifyWriteFence(ctx, r); err != nil {
		return err
	}
	return f.verifyComposed1(ctx, r)
}

// verifyComposed1 is the M3 apply-time Composed-1 gate per
// docs/design/2026_05_29_implemented_composed1_cross_group_commit_guard.md
// §4.2(a) + §4.4.  Runs two checks before the txn's writes land:
//
//	(a) Observed-version owner — the txn's read-set was captured
//	    at routes[observedVer], so every write key must be owned
//	    by THIS Raft group at that historical version.  Matches
//	    the spec-level Commit precondition in tla/composed/Composed.tla.
//
//	(b) Current-version owner — even when (a) passes, a route
//	    shift between BeginTxn and Commit can leave the write
//	    landing on the OLD owner while readers at the new
//	    version route to the NEW owner and miss the write (the
//	    §3 codex P1 G1c trace).  The current-version fence
//	    refuses the commit when this group no longer owns the
//	    key, forcing a coordinator retry on the new owner.
//
// Short-circuits cleanly in three legacy / not-applicable cases:
//   - FSM was constructed without WithRouteHistory (legacy / test
//     seam): routes == nil, return nil.
//   - Request carries ObservedRouteVersion == 0 (unpinned —
//     pre-M1 caller, or ABORT request that doesn't carry the
//     version): return nil.
//   - Engine.Current returns (zero, false) — the engine has no
//     history (bare-struct test seam): return nil at the (b) check.
//
// Returns ErrComposed1VersionGCd when the observed version is
// outside the ring (M4 retry), and ErrComposed1Violation wrapped
// with per-key context otherwise.
func (f *kvFSM) verifyComposed1(ctx context.Context, r *pb.Request) error {
	// ABORT requests MUST always reach the abort handler so the
	// txn's intent locks get released.  If a route shifted between
	// PREPARE and ABORT (or the observed version was evicted), a
	// rejected ABORT would leave the locks pinned until LockResolver
	// noticed at TTL expiry — minutes of write-blocked keys for
	// what should be a one-RPC cleanup.  Production callers carry
	// ObservedRouteVersion=0 on ABORT (the existing observedVer==0
	// check below handles that case), so this guard is defensive
	// belt-and-suspenders: any future ABORT construction site that
	// inadvertently sets the version still bypasses the gate
	// (gemini HIGH on PR #895 — fail-open on ABORT).
	if r.GetPhase() == pb.Phase_ABORT {
		return nil
	}
	// Bypass the gate when EITHER the route history is unwired OR
	// the FSM's shardGroupID is the unset sentinel (0).  Both
	// fields are documented as "unset ⇒ short-circuit" but the
	// original check only honoured `routes == nil`, leaving a
	// partially-wired caller (routes installed before group ID)
	// to silently reject every pinned txn — no real Raft group
	// has ID 0, so OwnerOf would never match (coderabbit MAJOR on
	// PR #895).
	routes := f.routeHistoryForContext(ctx)
	if routes == nil || f.shardGroupID == 0 {
		return nil
	}
	observedVer, pinned := DecodeObservedRouteVersion(r.GetObservedRouteVersion())
	if !pinned {
		return nil
	}
	bypassKeys := writeFenceBypassKeySet(r.GetWriteFenceBypassKeys())

	// (a) Observed-version check.
	observedSnap, ok := routes.SnapshotAt(observedVer)
	if !ok {
		return errors.WithStack(ErrComposed1VersionGCd)
	}
	if err := f.verifyOwnerFromSnapshot(r.GetMutations(), bypassKeys, observedSnap, observedVer, "observed"); err != nil {
		return err
	}

	// (b) Current-version cross-version-read fence.
	currentSnap, ok := routes.Current()
	if !ok {
		// No current snapshot — engine has no history, nothing
		// to compare against.  Fall through (matches the
		// short-circuit posture of an unwired FSM).
		return nil
	}
	// A catalog version names an immutable ownership map. Once every mutation
	// passed the observed check, the same version has no new owner to check.
	if currentSnap.Version() == observedVer {
		return nil
	}
	return f.verifyOwnerFromSnapshot(r.GetMutations(), bypassKeys, currentSnap, currentSnap.Version(), "current")
}

func (f *kvFSM) verifyWriteFence(ctx context.Context, r *pb.Request) error {
	if requestBypassesWriteFence(r) {
		return nil
	}
	observedVer, pinned := DecodeObservedRouteVersion(r.GetObservedRouteVersion())
	if !f.writeFenceHistoryReady(ctx) {
		return nil
	}
	routes := f.routeHistoryForContext(ctx)
	currentSnap, ok := routes.Current()
	if !ok {
		return nil
	}

	if pinned {
		observedSnap, ok := routes.SnapshotAt(observedVer)
		if !ok {
			return errors.WithStack(ErrComposed1VersionGCd)
		}
		if err := verifyWriteFenceFromSnapshot(r.GetMutations(), r.GetWriteFenceBypassKeys(), observedSnap, observedVer, "observed"); err != nil {
			return err
		}
		if currentSnap.Version() == observedSnap.Version() {
			return nil
		}
	}

	return verifyWriteFenceFromSnapshot(r.GetMutations(), r.GetWriteFenceBypassKeys(), currentSnap, currentSnap.Version(), "current")
}

func requestBypassesWriteFence(r *pb.Request) bool {
	if !r.GetIsTxn() {
		return false
	}
	switch r.GetPhase() {
	case pb.Phase_COMMIT, pb.Phase_ABORT:
		return true
	case pb.Phase_NONE, pb.Phase_PREPARE:
		return false
	}
	return false
}

func (f *kvFSM) writeFenceHistoryReady(ctx context.Context) bool {
	return f.routeHistoryForContext(ctx) != nil && f.shardGroupID != 0
}

func verifyWriteFenceFromSnapshot(mutations []*pb.Mutation, writeFenceBypassKeys [][]byte, snap RouteSnapshot, snapVer uint64, phase string) error {
	bypassKeys := writeFenceBypassKeySet(writeFenceBypassKeys)
	for _, mut := range mutations {
		if mut == nil {
			continue
		}
		if isTxnInternalKey(mut.Key) {
			continue
		}
		if mut.GetOp() == pb.Op_DEL_PREFIX {
			start, end := routePrefixRange(mut.Key)
			if snap.WriteFencedIntersects(start, end) {
				return errors.Wrapf(ErrRouteWriteFenced,
					"%s-version v=%d: prefix %q route range [%q,%q)",
					phase, snapVer, mut.Key, start, end)
			}
			continue
		}
		if _, ok := bypassKeys[string(mut.Key)]; ok {
			continue
		}
		if checked, err := verifyS3BucketAuxiliaryWriteFenceFromSnapshot(mut.Key, snap, snapVer, phase); checked {
			if err != nil {
				return err
			}
			continue
		}
		rKey := routeKey(mut.Key)
		if snap.WriteFencedForKey(rKey) {
			return errors.Wrapf(ErrRouteWriteFenced,
				"%s-version v=%d: key %q routeKey %q",
				phase, snapVer, mut.Key, rKey)
		}
	}
	return nil
}

func verifyS3BucketAuxiliaryWriteFenceFromSnapshot(key []byte, snap RouteSnapshot, snapVer uint64, phase string) (bool, error) {
	start, end, ok := s3BucketAuxiliaryRouteRange(key)
	if !ok {
		return false, nil
	}
	route, found := s3BucketAuxiliaryOwnerRouteFromRange(start, end, snap.IntersectingRoutes(start, end))
	if found && route.State == distribution.RouteStateWriteFenced {
		return true, errors.Wrapf(ErrRouteWriteFenced,
			"%s-version v=%d: key %q route range [%q,%q)",
			phase, snapVer, key, start, end)
	}
	return true, nil
}

func writeFenceBypassKeySet(keys [][]byte) map[string]struct{} {
	if len(keys) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if len(key) == 0 {
			continue
		}
		out[string(key)] = struct{}{}
	}
	return out
}

// verifyOwnerFromSnapshot is the shared per-mutation owner-check
// loop used by verifyComposed1's observed-version and current-
// version passes.  `phase` is the diagnostic label ("observed" /
// "current") that ends up in the wrapped error.  isTxnInternalKey
// mutations (the TxnMeta marker prefix) are skipped — they are
// always on every shard and have no Composed-1 ownership.
func (f *kvFSM) verifyOwnerFromSnapshot(mutations []*pb.Mutation, bypassKeys map[string]struct{}, snap RouteSnapshot, snapVer uint64, phase string) error {
	for _, mut := range mutations {
		if mut == nil || len(mut.Key) == 0 {
			continue
		}
		if isTxnInternalKey(mut.Key) {
			continue
		}
		if _, ok := bypassKeys[string(mut.Key)]; ok {
			continue
		}
		ownerKey := composed1OwnerKey(mut.Key)
		owner, found := snap.OwnerOf(ownerKey)
		if !found || owner != f.shardGroupID {
			return errors.Wrapf(ErrComposed1Violation,
				"%s-version v=%d: key %q (routeKey %q) owned by group %d (found=%v); this FSM serves group %d",
				phase, snapVer, mut.Key, ownerKey, owner, found, f.shardGroupID)
		}
	}
	return nil
}

func composed1OwnerKey(key []byte) []byte {
	if start, _, ok := s3BucketAuxiliaryRouteRange(key); ok {
		return start
	}
	return routeKey(key)
}

func (f *kvFSM) validateConflicts(ctx context.Context, muts []*pb.Mutation, startTS uint64) error {
	seen := make(map[string]struct{}, len(muts))
	for _, mut := range muts {
		keyStr := string(mut.Key)
		if _, ok := seen[keyStr]; ok {
			continue
		}
		seen[keyStr] = struct{}{}

		latest, exists, err := f.latestCommitTSForTargetReadyKey(ctx, mut.Key)
		if err != nil {
			return errors.WithStack(err)
		}
		if exists && latest > startTS {
			return errors.WithStack(store.NewWriteConflictError(mut.Key))
		}
	}
	return nil
}

func (f *kvFSM) validateReadConflicts(ctx context.Context, keys [][]byte, startTS uint64) error {
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if len(key) == 0 || isTxnInternalKey(key) {
			continue
		}
		keyStr := string(key)
		if _, ok := seen[keyStr]; ok {
			continue
		}
		seen[keyStr] = struct{}{}

		latest, exists, err := f.latestCommitTSForTargetReadyKey(ctx, key)
		if err != nil {
			return errors.WithStack(err)
		}
		if exists && latest > startTS {
			return errors.WithStack(store.NewWriteConflictError(key))
		}
	}
	return nil
}

func (f *kvFSM) latestCommitTSForTargetReadyKey(ctx context.Context, key []byte) (uint64, bool, error) {
	routes, err := f.targetReadyRoutesForRange(ctx, key, nextScanCursor(key))
	if err != nil {
		return 0, false, err
	}
	liveTS, liveExists, err := f.store.LatestCommitTS(ctx, key)
	if err != nil {
		return 0, false, errors.WithStack(err)
	}
	latest, exists := liveTS, liveExists
	for _, route := range routes {
		if !routeHasStagedVisibility(route) {
			continue
		}
		stagedTS, stagedExists, err := f.store.LatestCommitTS(ctx, distribution.MigrationStagedDataKey(route.MigrationJobID, key))
		if err != nil {
			return 0, false, errors.WithStack(err)
		}
		if stagedExists && (!exists || stagedTS > latest) {
			latest, exists = stagedTS, true
		}
	}
	return latest, exists, nil
}

func (f *kvFSM) validateTxnConflicts(ctx context.Context, muts []*pb.Mutation, readKeys [][]byte, startTS uint64) error {
	if err := f.validateConflicts(ctx, muts, startTS); err != nil {
		return errors.WithStack(err)
	}
	if err := f.validateReadConflicts(ctx, readKeys, startTS); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func uniqueMutations(muts []*pb.Mutation) ([]*pb.Mutation, error) {
	if len(muts) == 0 {
		return []*pb.Mutation{}, nil
	}
	seen := make(map[string]int, len(muts))
	reversed := make([]*pb.Mutation, 0, len(muts))
	// Keep the last mutation per key to avoid dropping final operations like
	// PUT followed by DEL in the same transactional batch.
	for i := len(muts) - 1; i >= 0; i-- {
		mut := muts[i]
		if mut == nil || len(mut.Key) == 0 {
			return nil, errors.WithStack(ErrInvalidRequest)
		}
		keyStr := string(mut.Key)
		if index, ok := seen[keyStr]; ok {
			if mut.RequireAbsent {
				kept := proto.CloneOf(reversed[index])
				kept.RequireAbsent = true
				reversed[index] = kept
			}
			continue
		}
		seen[keyStr] = len(reversed)
		reversed = append(reversed, mut)
	}

	out := make([]*pb.Mutation, 0, len(reversed))
	for i := len(reversed) - 1; i >= 0; i-- {
		out = append(out, reversed[i])
	}
	return out, nil
}

func (f *kvFSM) handlePrepareRequest(ctx context.Context, r *pb.Request) error {
	meta, muts, err := extractTxnMeta(r.Mutations)
	if err != nil {
		return err
	}
	if len(meta.PrimaryKey) == 0 {
		return errors.WithStack(ErrTxnPrimaryKeyRequired)
	}
	if len(muts) == 0 {
		return errors.WithStack(ErrInvalidRequest)
	}

	startTS := r.Ts
	if err := f.validatePrepareEvidenceMeta(meta, startTS); err != nil {
		return err
	}
	floorTS := prepareRouteFloorTimestamp(meta, startTS)
	if err := f.verifyTargetReadinessForTxnFootprint(ctx, muts, r.ReadKeys, nil); err != nil {
		return err
	}
	uniq, err := f.uniqueMutationsAboveFloorForRequest(ctx, r, muts, floorTS)
	if err != nil {
		return err
	}
	if err := f.validateTxnConflicts(ctx, uniq, r.ReadKeys, startTS); err != nil {
		return err
	}

	expireAt := txnLockExpireAt(meta.LockTTLms)

	storeMuts, err := f.buildPrepareStoreMutations(ctx, uniq, meta.PrimaryKey, startTS, expireAt, meta.PrepareCommitTS)
	if err != nil {
		return err
	}
	if err := f.checkPrepareCommitTSFence(meta, storeMuts); err != nil {
		return err
	}
	return f.recordAndApplyPrepare(ctx, uniq, storeMuts, r.ReadKeys, floorTS, startTS)
}

func prepareRouteFloorTimestamp(meta TxnMeta, startTS uint64) uint64 {
	if meta.PrepareCommitTS != 0 {
		return meta.PrepareCommitTS
	}
	if meta.CommitTS != 0 {
		return meta.CommitTS
	}
	return startTS
}

func (f *kvFSM) recordAndApplyPrepare(ctx context.Context, muts []*pb.Mutation, storeMuts []*store.KVPairMutation, readKeys [][]byte, floorTS, startTS uint64) error {
	if err := f.verifyMigrationTransferSize(ctx, storeMuts); err != nil {
		return err
	}
	if err := f.recordMigrationWrite(ctx, muts, floorTS); err != nil {
		return err
	}
	if err := f.store.ApplyMutationsRaftAt(ctx, storeMuts, readKeys, startTS, startTS, f.pendingApplyIdx); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

// handleOnePhaseTxnRequest applies a single-shard transaction atomically.
// Both write-write and read-write conflicts are checked under the store's
// applyMu lock via ApplyMutations. r.ReadKeys carries the transaction's read
// set (populated by the coordinator from OperationGroup.ReadKeys), so the
// FSM validates read-write conflicts atomically with the commit, eliminating
// the TOCTOU window that existed when validation was only done pre-Raft.
func (f *kvFSM) handleOnePhaseTxnRequest(ctx context.Context, r *pb.Request, commitTS uint64) error {
	meta, muts, err := extractTxnMeta(r.Mutations)
	if err != nil {
		return err
	}
	if len(meta.PrimaryKey) == 0 {
		return errors.WithStack(ErrTxnPrimaryKeyRequired)
	}
	if len(muts) == 0 {
		return errors.WithStack(ErrInvalidRequest)
	}
	startTS := r.Ts
	if commitTS <= startTS {
		return errors.WithStack(ErrTxnCommitTSRequired)
	}

	// A retry can no-op only when its unique attempt receipt was committed
	// with the original write set. Matching user values or tombstones at
	// PrevCommitTS cannot prove which transaction passed OCC. The exact
	// receipt read ignores the replica-local retention floor; corruption or
	// an unavailable exact reader halts apply instead of yielding a local
	// rejection that could diverge from peer replicas.
	dedup, err := f.dedupProbeOnePhase(ctx, meta, startTS, r.ReadKeys, muts)
	if err != nil {
		return err
	}
	if dedup {
		return nil
	}

	uniq, storeMuts, err := f.onePhaseStoreMutations(ctx, r, muts, commitTS)
	if err != nil {
		return err
	}
	return f.recordAndApplyOnePhase(ctx, meta, uniq, storeMuts, r.ReadKeys, startTS, commitTS)
}

func (f *kvFSM) recordAndApplyOnePhase(ctx context.Context, meta TxnMeta, uniq []*pb.Mutation, storeMuts []*store.KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error {
	if len(meta.AttemptID) != 0 {
		if meta.PrepareCommitTS != 0 {
			return errors.WithStack(ErrTxnInvalidMeta)
		}
		receipt, err := TxnAttemptReceiptMutation(meta.AttemptID, meta.PrimaryKey)
		if err != nil {
			return err
		}
		storeMuts = append(storeMuts, receipt)
	}
	if err := f.verifyMigrationTransferSize(ctx, storeMuts); err != nil {
		return err
	}
	readKeys, err := f.onePhaseConflictReadKeys(ctx, uniq, readKeys)
	if err != nil {
		return err
	}
	if err := f.recordMigrationWrite(ctx, uniq, commitTS); err != nil {
		return err
	}
	if err := f.store.ApplyMutationsRaftAtFenced(ctx, storeMuts, readKeys, startTS, commitTS, f.pendingApplyIdx); err != nil {
		return errors.WithStack(err)
	}
	f.notifyApplyObservers(commitTS, uniq)
	return nil
}

func (f *kvFSM) onePhaseStoreMutations(
	ctx context.Context,
	r *pb.Request,
	muts []*pb.Mutation,
	commitTS uint64,
) ([]*pb.Mutation, []*store.KVPairMutation, error) {
	uniq, err := f.uniqueMutationsAboveFloorForRequest(ctx, r, muts, commitTS)
	if err != nil {
		return nil, nil, err
	}
	storeMuts, err := f.buildOnePhaseStoreMutations(ctx, uniq)
	if err != nil {
		return nil, nil, err
	}
	return uniq, storeMuts, nil
}

// Check staged versions under the store's atomic conflict/replay boundary.
// Pre-checking live versions here would reject replay of the same Raft entry.
func (f *kvFSM) onePhaseConflictReadKeys(ctx context.Context, muts []*pb.Mutation, readKeys [][]byte) ([][]byte, error) {
	keys := append([][]byte(nil), readKeys...)
	for _, mut := range muts {
		keys = append(keys, mut.Key)
	}
	out := append([][]byte(nil), readKeys...)
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if len(key) == 0 || isTxnInternalKey(key) {
			continue
		}
		if _, found := seen[string(key)]; found {
			continue
		}
		seen[string(key)] = struct{}{}
		routes, err := f.targetReadyRoutesForRange(ctx, key, nextScanCursor(key))
		if err != nil {
			return nil, err
		}
		for _, route := range routes {
			if routeHasStagedVisibility(route) {
				out = append(out, distribution.MigrationStagedDataKey(route.MigrationJobID, key))
			}
		}
	}
	return out, nil
}

func (f *kvFSM) uniqueMutationsAboveFloor(ctx context.Context, muts []*pb.Mutation, commitTS uint64) ([]*pb.Mutation, error) {
	return f.uniqueMutationsAboveFloorWithSnapshot(ctx, muts, nil, commitTS, nil)
}

func (f *kvFSM) uniqueMutationsAboveFloorForRequest(
	ctx context.Context,
	r *pb.Request,
	muts []*pb.Mutation,
	commitTS uint64,
) ([]*pb.Mutation, error) {
	floorSnap, err := f.routeFloorSnapshotForRequest(ctx, r)
	if err != nil {
		return nil, err
	}
	return f.uniqueMutationsAboveFloorWithSnapshot(ctx, muts, r.GetWriteFenceBypassKeys(), commitTS, floorSnap)
}

func (f *kvFSM) uniqueMutationsAboveFloorWithSnapshot(
	ctx context.Context,
	muts []*pb.Mutation,
	writeFenceBypassKeys [][]byte,
	commitTS uint64,
	floorSnap RouteSnapshot,
) ([]*pb.Mutation, error) {
	uniq, err := uniqueMutations(muts)
	if err != nil {
		return nil, err
	}
	if err := f.rejectReservedControlMutations(uniq); err != nil {
		return nil, err
	}
	if err := f.verifyRouteNotFencedForMutations(ctx, uniq, writeFenceBypassKeySet(writeFenceBypassKeys)); err != nil {
		return nil, err
	}
	if err := f.verifyTargetReadinessForMutations(ctx, uniq); err != nil {
		return nil, err
	}
	if err := verifyRouteWriteTimestampFloorsForMutationsFromSnapshot(floorSnap, uniq, commitTS); err != nil {
		return nil, err
	}
	// Only for requests that pinned no route version; see
	// validateRawMutationForApply for why a pinned view must not be re-checked.
	if floorSnap == nil {
		if err := f.verifyRouteWriteFloorForMutations(ctx, uniq, commitTS); err != nil {
			return nil, err
		}
	}
	return uniq, nil
}

// rejectReservedControlMutations keeps the migration-only control namespaces
// out of transactional writes. validateRawMutationForApply refuses every
// control namespace on the raw path, but the transactional paths cannot: the
// control plane commits catalog route and job records through the coordinator,
// so SplitRange itself is a transaction writing !dist|route| and !dist|meta|.
// The narrower test still closes the case that matters -- a client write
// landing under !dist|migstage|<job>| is promoted as user data when the same
// group is a migration target.
//
// The verdict is a pure function of the key, so every replica reaches it for
// the same entry. The typed migration commands (import, promote, fence) do not
// pass through here and keep writing these namespaces.
func (f *kvFSM) rejectReservedControlMutations(muts []*pb.Mutation) error {
	for _, mut := range muts {
		if mut == nil {
			continue
		}
		if f.isMigrationOnlyControlKeyForApply(mut.Key) || store.IsReplicatedControlKey(mut.Key) {
			return errors.WithStack(ErrInvalidRequest)
		}
	}
	return nil
}

func (f *kvFSM) uniqueTxnMutationsAboveFloor(ctx context.Context, muts []*pb.Mutation, commitTS uint64) ([]*pb.Mutation, error) {
	return f.uniqueTxnMutationsAboveFloorWithSnapshot(ctx, muts, commitTS, nil)
}

func (f *kvFSM) uniqueTxnMutationsAboveFloorForRequest(
	ctx context.Context,
	r *pb.Request,
	muts []*pb.Mutation,
	commitTS uint64,
) ([]*pb.Mutation, error) {
	if migrationResolutionAuthorized(ctx, r) {
		return f.migrationResolutionMutations(muts)
	}
	floorSnap, err := f.routeFloorSnapshotForRequest(ctx, r)
	if err != nil {
		return nil, err
	}
	return f.uniqueTxnMutationsAboveFloorWithSnapshot(ctx, muts, commitTS, floorSnap)
}

func (f *kvFSM) migrationResolutionMutations(muts []*pb.Mutation) ([]*pb.Mutation, error) {
	uniq, err := uniqueTxnMutations(muts)
	if err != nil {
		return nil, err
	}
	if err := f.rejectReservedControlMutations(uniq); err != nil {
		return nil, err
	}
	return uniq, nil
}

func (f *kvFSM) uniqueTxnMutationsAboveFloorWithSnapshot(
	ctx context.Context,
	muts []*pb.Mutation,
	commitTS uint64,
	floorSnap RouteSnapshot,
) ([]*pb.Mutation, error) {
	// COMMIT must drain pre-fence locks. Unlike PREPARE/one-phase admission,
	// this path skips both write fences; buildCommitStoreMutations validates
	// each live lock's start timestamp and primary before applying its intent.
	uniq, err := uniqueTxnMutations(muts)
	if err != nil {
		return nil, err
	}
	if err := f.rejectReservedControlMutations(uniq); err != nil {
		return nil, err
	}
	if err := f.verifyTargetReadinessForMutations(ctx, uniq); err != nil {
		return nil, err
	}
	if err := verifyRouteWriteTimestampFloorsForMutationsFromSnapshot(floorSnap, uniq, commitTS); err != nil {
		return nil, err
	}
	// Only for requests that pinned no route version; see
	// validateRawMutationForApply for why a pinned view must not be re-checked.
	if floorSnap == nil {
		if err := f.verifyRouteWriteFloorForMutations(ctx, uniq, commitTS); err != nil {
			return nil, err
		}
	}
	return uniq, nil
}

// dedupProbeOnePhase first checks target readiness, then verifies the exact
// receipt of the prior attempt. The receipt was committed with the data.
//
// Returns (true, nil) → the entry must no-op (prior attempt landed).
// Returns (false, nil) → fall through to normal apply.
// Returns (false, err) → propagate err; apply must not proceed.
func (f *kvFSM) dedupProbeOnePhase(ctx context.Context, meta TxnMeta, startTS uint64, readKeys [][]byte, muts []*pb.Mutation) (bool, error) {
	if err := f.verifyTargetReadinessForTxnFootprint(ctx, muts, readKeys, meta.PrimaryKey); err != nil {
		return false, err
	}
	if meta.PrevCommitTS == 0 {
		return false, nil
	}
	if len(meta.AttemptID) == 0 {
		// V1-V3 entries must retain their recorded apply rule. A rolling
		// upgrade or WAL replay can deliver an old retry after this binary
		// starts, while old replicas still apply the same Raft entry.
		return f.dedupProbeOnePhaseLegacy(ctx, meta, readKeys, muts)
	}
	// The attempt receipt is a separate, non-GC namespace. Redis fence GC
	// floors advance independently on replicas, so consulting a local floor
	// here could make the same Raft entry no-op on one replica and reject on
	// another. The exact receipt alone establishes the prior apply.
	return txnAttemptReceiptLatestForRetry(ctx, f.store, meta.AttemptID, startTS, meta.PrimaryKey)
}

func (f *kvFSM) dedupProbeOnePhaseLegacy(ctx context.Context, meta TxnMeta, readKeys [][]byte, muts []*pb.Mutation) (bool, error) {
	if err := f.verifyRedisFenceGCRetry(ctx, meta.PrevCommitTS, muts); err != nil {
		return false, err
	}
	landed, err := f.store.CommittedVersionAt(ctx, meta.PrimaryKey, meta.PrevCommitTS)
	if err != nil {
		return false, errors.WithStack(err)
	}
	if landed {
		return f.priorMutationValuesMatch(ctx, muts, readKeys, meta.PrevCommitTS)
	}
	for _, stagedKey := range stagedVisibilityKeysForReadAlias(readKeys, meta.PrimaryKey, meta.PrimaryKey) {
		landed, err = f.store.CommittedVersionAt(ctx, stagedKey, meta.PrevCommitTS)
		if err != nil {
			return false, errors.WithStack(err)
		}
		if landed {
			return f.priorMutationValuesMatch(ctx, muts, readKeys, meta.PrevCommitTS)
		}
	}
	return false, nil
}

func (f *kvFSM) priorMutationValuesMatch(ctx context.Context, muts []*pb.Mutation, readKeys [][]byte, prevTS uint64) (bool, error) {
	uniq, err := uniqueMutations(muts)
	if err != nil {
		return false, err
	}
	for _, mut := range uniq {
		if mut.Op != pb.Op_PUT {
			continue
		}
		keys := append([][]byte{mut.Key}, stagedVisibilityKeysForReadAlias(readKeys, mut.Key, mut.Key)...)
		matched := false
		for _, key := range keys {
			landed, err := f.store.CommittedVersionAt(ctx, key, prevTS)
			if err != nil {
				return false, errors.WithStack(err)
			}
			if !landed {
				continue
			}
			value, err := f.store.GetAt(ctx, key, prevTS)
			if err != nil {
				return false, errors.WithStack(err)
			}
			matched = bytes.Equal(value, mut.Value)
			break
		}
		if !matched {
			return false, nil
		}
	}
	return true, nil
}

func stagedVisibilityJobIDsForReadAlias(readKeys [][]byte, aliasRawKey []byte) []uint64 {
	if len(readKeys) == 0 {
		return nil
	}
	var out []uint64
	seen := make(map[uint64]struct{})
	for _, readKey := range readKeys {
		jobID, rawKey, ok := distribution.MigrationStagedDataKeyParts(readKey)
		if !ok || jobID == 0 || !bytes.Equal(rawKey, aliasRawKey) {
			continue
		}
		if _, ok := seen[jobID]; ok {
			continue
		}
		seen[jobID] = struct{}{}
		out = append(out, jobID)
	}
	return out
}

func stagedVisibilityKeysForReadAlias(readKeys [][]byte, aliasRawKey, stagedRawKey []byte) [][]byte {
	jobIDs := stagedVisibilityJobIDsForReadAlias(readKeys, aliasRawKey)
	if len(jobIDs) == 0 {
		return nil
	}
	out := make([][]byte, 0, len(jobIDs))
	for _, jobID := range jobIDs {
		out = append(out, distribution.MigrationStagedDataKey(jobID, stagedRawKey))
	}
	return out
}

func (f *kvFSM) handleCommitRequest(ctx context.Context, r *pb.Request) error {
	meta, muts, err := extractTxnMeta(r.Mutations)
	if err != nil {
		return err
	}
	if len(muts) == 0 {
		return errors.WithStack(ErrInvalidRequest)
	}
	commitTS := meta.CommitTS
	startTS := r.Ts
	if commitTS <= startTS {
		return errors.WithStack(ErrTxnCommitTSRequired)
	}
	if len(meta.PrimaryKey) == 0 {
		return errors.WithStack(ErrTxnPrimaryKeyRequired)
	}
	applyStartTS, err := f.commitApplyStartTS(ctx, meta.PrimaryKey, startTS, commitTS, r.ReadKeys)
	if err != nil {
		return err
	}
	uniq, err := f.uniqueTxnMutationsAboveFloorForRequest(ctx, r, muts, commitTS)
	if err != nil {
		return err
	}
	storeMuts, err := f.buildCommitStoreMutations(ctx, uniq, meta, startTS, commitTS, applyStartTS == commitTS, r.ReadKeys)
	if err != nil {
		return err
	}
	return f.recordAndApplyCommit(ctx, storeMuts, uniq, applyStartTS, commitTS)
}

func (f *kvFSM) recordAndApplyCommit(ctx context.Context, storeMuts []*store.KVPairMutation, uniq []*pb.Mutation, applyStartTS, commitTS uint64) error {
	if len(storeMuts) == 0 {
		return nil
	}
	if err := f.recordMigrationWrite(ctx, uniq, commitTS); err != nil {
		return err
	}
	if err := f.applyCommitWithIdempotencyFallback(ctx, storeMuts, uniq, applyStartTS, commitTS); err != nil {
		return err
	}
	f.notifyApplyObserversForStoreMutations(commitTS, storeMuts)
	return nil
}

// commitApplyStartTS resolves the startTS to use for MVCC conflict detection
// during a COMMIT. If a commit record already exists for the primary key it
// returns commitTS (making the apply idempotent); otherwise it returns startTS.
//
// It is also the symmetric guard to appendRollbackRecord: if a rollback marker
// already exists for (primaryKey, startTS) the commit is rejected with
// ErrTxnAlreadyAborted. Together with the commit-record check in
// appendRollbackRecord, this enforces the invariant that at most one of
// {rollback marker, commit record} is present for any (primaryKey, startTS).
func (f *kvFSM) commitApplyStartTS(ctx context.Context, primaryKey []byte, startTS, commitTS uint64, readKeys [][]byte) (uint64, error) {
	recordedCommitTS, committed, err := f.txnCommitTS(ctx, primaryKey, startTS)
	if err != nil {
		return 0, err
	}
	if !committed {
		recordedCommitTS, committed, err = f.stagedTxnCommitTS(ctx, primaryKey, startTS, readKeys)
		if err != nil {
			return 0, err
		}
	}
	if !committed {
		// No commit record yet: reject if a rollback marker is present.
		// This catches out-of-order apply (COMMIT after ABORT), buggy
		// clients, and replay races.
		exists, rerr := f.store.ExistsAt(ctx, txnRollbackKey(primaryKey, startTS), ^uint64(0))
		if rerr != nil {
			return 0, errors.WithStack(rerr)
		}
		if exists {
			return 0, errors.WithStack(ErrTxnAlreadyAborted)
		}
		exists, rerr = f.stagedTxnRecordExists(ctx, primaryKey, txnRollbackKey(primaryKey, startTS), readKeys)
		if rerr != nil {
			return 0, rerr
		}
		if exists {
			return 0, errors.WithStack(ErrTxnAlreadyAborted)
		}
		return startTS, nil
	}
	if recordedCommitTS != commitTS {
		return 0, errors.Wrapf(
			ErrTxnInvalidMeta,
			"commit_ts mismatch for primary key %s: recordedCommitTS=%d requestedCommitTS=%d startTS=%d",
			string(primaryKey), recordedCommitTS, commitTS, startTS,
		)
	}
	// Commit record exists — use commitTS so stale artifacts can be cleaned up
	// without triggering a write-conflict.
	return commitTS, nil
}

// applyCommitWithIdempotencyFallback applies storeMuts at (applyStartTS,
// commitTS). If the apply fails with a write-conflict and any of the target
// keys already has a committed version at or beyond commitTS, the conflict is
// treated as an idempotent secondary-shard retry and the apply is retried with
// commitTS as the conflict-check baseline.
//
// The secondary-shard LatestCommitTS scan is intentionally deferred to the
// write-conflict path so the hot (first-time) commit path pays no extra cost.
func (f *kvFSM) applyCommitWithIdempotencyFallback(ctx context.Context, storeMuts []*store.KVPairMutation, uniq []*pb.Mutation, applyStartTS, commitTS uint64) error {
	err := f.store.ApplyMutationsRaftAt(ctx, storeMuts, nil, applyStartTS, commitTS, f.pendingApplyIdx)
	if err == nil {
		return nil
	}
	if !errors.Is(err, store.ErrWriteConflict) {
		return errors.WithStack(err)
	}
	// Write-conflict: scan mutations one by one and return as soon as we find
	// a key that is already committed at or beyond commitTS — this indicates an
	// idempotent secondary-shard retry (txnCommitKey lives on the primary
	// shard, not here).  Retry with commitTS as the conflict-check baseline.
	for _, mut := range uniq {
		latestTS, exists, lErr := f.store.LatestCommitTS(ctx, mut.Key)
		if lErr != nil {
			return errors.WithStack(lErr)
		}
		if exists && latestTS >= commitTS {
			return errors.WithStack(f.store.ApplyMutationsRaftAt(ctx, storeMuts, nil, commitTS, commitTS, f.pendingApplyIdx))
		}
	}
	return errors.WithStack(err)
}

func (f *kvFSM) handleAbortRequest(ctx context.Context, r *pb.Request, abortTS uint64) error {
	meta, muts, err := extractTxnMeta(r.Mutations)
	if err != nil {
		return err
	}
	if len(meta.PrimaryKey) == 0 {
		return errors.WithStack(ErrTxnPrimaryKeyRequired)
	}
	if len(muts) == 0 {
		return errors.WithStack(ErrInvalidRequest)
	}
	startTS := r.Ts
	if abortTS <= startTS {
		return errors.WithStack(ErrTxnCommitTSRequired)
	}

	// NOTE: do NOT short-circuit the whole request on rollback-marker
	// presence. The marker only proves that SOME prior abort for this
	// (primaryKey, startTS) ran; it does not prove cleanup ran for the
	// specific keys in *this* request. In particular
	// ShardStore.tryAbortExpiredPrimary issues an ABORT whose mutation
	// list contains only the primary key, so a later lock-resolver
	// abort for a secondary key (same primaryKey, same startTS) would
	// see the marker already present and must still clean up that
	// secondary's lock/intent. Idempotency is enforced per-key in
	// abortCleanupMutationsForKey (lock-missing ⇒ nothing to do) and for the
	// rollback-marker Put in appendRollbackRecord.

	uniq, err := f.uniqueAbortCleanupMutations(ctx, muts)
	if err != nil {
		return err
	}
	storeMuts, abortingPrimary, err := f.buildAbortCleanupStoreMutations(ctx, uniq, meta.PrimaryKey, startTS, r.ReadKeys)
	if err != nil {
		return err
	}
	if abortingPrimary {
		if err := f.appendRollbackRecord(ctx, meta.PrimaryKey, startTS, &storeMuts, r.ReadKeys); err != nil {
			return err
		}
	}

	if len(storeMuts) == 0 {
		return nil
	}
	return errors.WithStack(f.store.ApplyMutationsRaftAt(ctx, storeMuts, nil, startTS, abortTS, f.pendingApplyIdx))
}

func (f *kvFSM) uniqueAbortCleanupMutations(_ context.Context, muts []*pb.Mutation) ([]*pb.Mutation, error) {
	return uniqueMutations(muts)
}

func (f *kvFSM) buildPrepareStoreMutations(ctx context.Context, muts []*pb.Mutation, primaryKey []byte, startTS, expireAt, commitTS uint64) ([]*store.KVPairMutation, error) {
	storeMuts := make([]*store.KVPairMutation, 0, len(muts)*txnPrepareStoreMutationFactor)
	for _, mut := range muts {
		preparedMuts, err := f.prepareTxnMutation(ctx, mut, primaryKey, startTS, expireAt, commitTS)
		if err != nil {
			return nil, err
		}
		storeMuts = append(storeMuts, preparedMuts...)
	}
	return storeMuts, nil
}

func (f *kvFSM) buildOnePhaseStoreMutations(ctx context.Context, muts []*pb.Mutation) ([]*store.KVPairMutation, error) {
	for _, mut := range muts {
		if isTxnInternalKey(mut.Key) {
			return nil, errors.WithStack(ErrInvalidRequest)
		}
	}
	if err := f.assertNoConflictingTxnLocks(ctx, muts, nil, 0); err != nil {
		return nil, err
	}
	storeMuts, err := toStoreMutations(muts)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return storeMuts, nil
}

func (f *kvFSM) buildCommitStoreMutations(ctx context.Context, muts []*pb.Mutation, meta TxnMeta, startTS, commitTS uint64, primaryAlreadyCommitted bool, readKeys [][]byte) ([]*store.KVPairMutation, error) {
	storeMuts := make([]*store.KVPairMutation, 0, len(muts)*txnCommitStoreMutationFactor+txnCommitStoreMutationSlack)

	committingPrimary := false
	for _, mut := range muts {
		key := mut.Key
		if bytes.Equal(key, meta.PrimaryKey) {
			committingPrimary = true
		}

		keyMuts, prepared, err := f.commitTxnKeyMutations(ctx, key, meta.PrimaryKey, startTS, commitTS, readKeys)
		if err != nil {
			return nil, err
		}
		if bytes.Equal(key, meta.PrimaryKey) && !prepared && !primaryAlreadyCommitted {
			return nil, errors.Wrapf(ErrTxnInvalidMeta, "primary lock missing for key %s", string(key))
		}
		storeMuts = append(storeMuts, keyMuts...)
	}

	if committingPrimary {
		storeMuts = append(storeMuts, &store.KVPairMutation{
			Op:    store.OpTypePut,
			Key:   txnCommitKey(meta.PrimaryKey, startTS),
			Value: encodeTxnCommitRecord(commitTS),
		})
	}

	return storeMuts, nil
}

func (f *kvFSM) buildAbortCleanupStoreMutations(ctx context.Context, muts []*pb.Mutation, primaryKey []byte, startTS uint64, readKeys [][]byte) ([]*store.KVPairMutation, bool, error) {
	storeMuts := make([]*store.KVPairMutation, 0, len(muts)*txnAbortStoreMutationFactor)
	abortingPrimary := false
	for _, mut := range muts {
		key := mut.Key
		if bytes.Equal(key, primaryKey) {
			abortingPrimary = true
		}

		cleanupMuts, err := f.abortCleanupMutationsForKey(ctx, key, primaryKey, startTS, readKeys)
		if err != nil {
			return nil, false, err
		}
		storeMuts = append(storeMuts, cleanupMuts...)
	}
	return storeMuts, abortingPrimary, nil
}

func (f *kvFSM) appendRollbackRecord(ctx context.Context, primaryKey []byte, startTS uint64, storeMuts *[]*store.KVPairMutation, readKeys [][]byte) error {
	// Desired invariant: for any (primaryKey, startTS) pair, at most
	// one of {rollback marker, commit record} is present. The invariant
	// holds when aborts/commits flow through the symmetric guards in
	// this function and handleCommitRequest, but we cannot *assume* it
	// on entry (a buggy client, replay, or race may violate it), so we
	// verify it in-line below on both the first-time and idempotent
	// paths.
	//
	// Idempotent rollback: if the marker already exists for this
	// (primaryKey, startTS), skip the Put. Rollback markers are
	// deterministic ({txnRollbackVersion}) and are written as normal
	// values via Put; a second Put with applyStartTS=startTS would be
	// rejected by the MVCC store as a write conflict because the key's
	// latestCommitTS is already greater than startTS.
	markerPresent, err := f.store.ExistsAt(ctx, txnRollbackKey(primaryKey, startTS), ^uint64(0))
	if err != nil {
		return errors.WithStack(err)
	}
	if !markerPresent {
		markerPresent, err = f.stagedTxnRecordExists(ctx, primaryKey, txnRollbackKey(primaryKey, startTS), readKeys)
		if err != nil {
			return err
		}
	}

	// Verify the invariant regardless of marker presence: if a commit
	// record is present for this (primaryKey, startTS), refuse to
	// write (or confirm) a rollback marker. This catches out-of-order
	// apply where a COMMIT somehow landed after a prior ABORT, as
	// well as the normal "commit wins over rollback" race.
	commitExists, err := f.store.ExistsAt(ctx, txnCommitKey(primaryKey, startTS), ^uint64(0))
	if err != nil {
		return errors.WithStack(err)
	}
	if !commitExists {
		commitExists, err = f.stagedTxnRecordExists(ctx, primaryKey, txnCommitKey(primaryKey, startTS), readKeys)
		if err != nil {
			return err
		}
	}
	if commitExists {
		return errors.WithStack(ErrTxnAlreadyCommitted)
	}

	if markerPresent {
		return nil
	}

	*storeMuts = append(*storeMuts, &store.KVPairMutation{
		Op:    store.OpTypePut,
		Key:   txnRollbackKey(primaryKey, startTS),
		Value: encodeTxnRollbackRecord(),
	})
	return nil
}

func (f *kvFSM) txnCommitTS(ctx context.Context, primaryKey []byte, startTS uint64) (uint64, bool, error) {
	return f.txnCommitTSAtKey(ctx, txnCommitKey(primaryKey, startTS))
}

func (f *kvFSM) stagedTxnCommitTS(ctx context.Context, primaryKey []byte, startTS uint64, readKeys [][]byte) (uint64, bool, error) {
	for _, key := range stagedVisibilityKeysForReadAlias(readKeys, primaryKey, txnCommitKey(primaryKey, startTS)) {
		commitTS, committed, err := f.txnCommitTSAtKey(ctx, key)
		if err != nil {
			return 0, false, err
		}
		if committed {
			return commitTS, true, nil
		}
	}
	return 0, false, nil
}

func (f *kvFSM) stagedTxnRecordExists(ctx context.Context, primaryKey, recordKey []byte, readKeys [][]byte) (bool, error) {
	for _, key := range stagedVisibilityKeysForReadAlias(readKeys, primaryKey, recordKey) {
		exists, err := f.store.ExistsAt(ctx, key, ^uint64(0))
		if err != nil {
			return false, errors.WithStack(err)
		}
		if exists {
			return true, nil
		}
	}
	return false, nil
}

func (f *kvFSM) txnCommitTSAtKey(ctx context.Context, key []byte) (uint64, bool, error) {
	b, err := f.store.GetAt(ctx, key, ^uint64(0))
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return 0, false, nil
		}
		return 0, false, errors.WithStack(err)
	}
	commitTS, derr := decodeTxnCommitRecord(b)
	if derr != nil {
		return 0, false, errors.WithStack(derr)
	}
	return commitTS, true, nil
}

func (f *kvFSM) prepareTxnMutation(ctx context.Context, mut *pb.Mutation, primaryKey []byte, startTS, expireAt, commitTS uint64) ([]*store.KVPairMutation, error) {
	if isTxnInternalKey(mut.Key) || f.isMigrationOnlyControlKeyForApply(mut.Key) {
		return nil, errors.WithStack(ErrInvalidRequest)
	}
	if err := f.validatePrepareLock(ctx, mut.Key, primaryKey, startTS, commitTS); err != nil {
		return nil, err
	}

	lockVal := encodeTxnLock(txnLock{
		StartTS:      startTS,
		CommitTS:     commitTS,
		TTLExpireAt:  expireAt,
		PrimaryKey:   primaryKey,
		IsPrimaryKey: bytes.Equal(mut.Key, primaryKey),
	})
	intent, err := txnIntentFromPBMutation(mut, startTS)
	if err != nil {
		return nil, err
	}

	storeMuts := make([]*store.KVPairMutation, 0, txnPrepareStoreMutationFactor)
	storeMuts = append(storeMuts,
		&store.KVPairMutation{Op: store.OpTypePut, Key: txnLockKey(mut.Key), Value: lockVal},
		&store.KVPairMutation{Op: store.OpTypePut, Key: txnIntentKey(mut.Key), Value: encodeTxnIntent(intent)},
	)
	return storeMuts, nil
}

func txnIntentFromPBMutation(mut *pb.Mutation, startTS uint64) (txnIntent, error) {
	switch mut.Op {
	case pb.Op_PUT:
		return txnIntent{StartTS: startTS, Op: txnIntentOpPut, Value: mut.Value}, nil
	case pb.Op_DEL:
		return txnIntent{StartTS: startTS, Op: txnIntentOpDel, Value: nil}, nil
	case pb.Op_DEL_PREFIX, pb.Op_COMPARE_AND_SWAP:
		return txnIntent{}, errors.WithStack(ErrUnknownRequestType)
	default:
		return txnIntent{}, errors.WithStack(ErrUnknownRequestType)
	}
}

func txnCleanupMutationsForKeys(lockKey, intentKey []byte) []*store.KVPairMutation {
	return []*store.KVPairMutation{
		{Op: store.OpTypeDelete, Key: lockKey},
		{Op: store.OpTypeDelete, Key: intentKey},
	}
}

func (f *kvFSM) txnLockForMutationKey(ctx context.Context, key []byte, readKeys [][]byte) (txnLock, []byte, []byte, bool, error) {
	lockKey := txnLockKey(key)
	intentKey := txnIntentKey(key)
	lock, ok, err := f.txnLockAtKey(ctx, lockKey)
	if err != nil || ok {
		return lock, lockKey, intentKey, ok, err
	}
	for _, stagedLockKey := range stagedVisibilityKeysForReadAlias(readKeys, key, lockKey) {
		jobID, _, ok := distribution.MigrationStagedDataKeyParts(stagedLockKey)
		if !ok {
			continue
		}
		lock, ok, err := f.txnLockAtKey(ctx, stagedLockKey)
		if err != nil {
			return txnLock{}, nil, nil, false, err
		}
		if ok {
			return lock, stagedLockKey, distribution.MigrationStagedDataKey(jobID, intentKey), true, nil
		}
	}
	return txnLock{}, nil, nil, false, nil
}

func (f *kvFSM) txnLockAtKey(ctx context.Context, key []byte) (txnLock, bool, error) {
	lockBytes, err := f.store.GetAt(ctx, key, ^uint64(0))
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return txnLock{}, false, nil
		}
		return txnLock{}, false, errors.WithStack(err)
	}
	lock, derr := decodeTxnLock(lockBytes)
	if derr != nil {
		return txnLock{}, false, errors.WithStack(derr)
	}
	return lock, true, nil
}

func (f *kvFSM) txnIntentForCommit(ctx context.Context, intentKey []byte) (txnIntent, bool, error) {
	intentBytes, err := f.store.GetAt(ctx, intentKey, ^uint64(0))
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return txnIntent{}, false, nil
		}
		return txnIntent{}, false, errors.WithStack(err)
	}
	intent, derr := decodeTxnIntent(intentBytes)
	if derr != nil {
		return txnIntent{}, false, errors.WithStack(derr)
	}
	return intent, true, nil
}

func storeMutationForIntent(key []byte, intent txnIntent) (*store.KVPairMutation, error) {
	switch intent.Op {
	case txnIntentOpPut:
		return &store.KVPairMutation{Op: store.OpTypePut, Key: key, Value: intent.Value}, nil
	case txnIntentOpDel:
		return &store.KVPairMutation{Op: store.OpTypeDelete, Key: key}, nil
	default:
		return nil, errors.WithStack(ErrUnknownRequestType)
	}
}

func (f *kvFSM) commitTxnKeyMutations(ctx context.Context, key, primaryKey []byte, startTS, commitTS uint64, readKeys [][]byte) ([]*store.KVPairMutation, bool, error) {
	lock, lockKey, intentKey, ok, err := f.txnLockForMutationKey(ctx, key, readKeys)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		// Already resolved (committed/rolled back).
		return nil, false, nil
	}
	if err := f.validatePreparedCommitLock(lock, key, primaryKey, startTS, commitTS); err != nil {
		return nil, false, err
	}

	intent, ok, err := f.txnIntentForCommit(ctx, intentKey)
	if err != nil {
		return nil, false, err
	}

	out := make([]*store.KVPairMutation, 0, txnCommitStoreMutationFactor)
	if ok {
		if intent.StartTS != startTS {
			return nil, false, errors.Wrapf(ErrTxnInvalidMeta, "intent start_ts mismatch for key %s", string(key))
		}
		mut, err := storeMutationForIntent(key, intent)
		if err != nil {
			return nil, false, err
		}
		out = append(out, mut)
	}
	out = append(out, txnCleanupMutationsForKeys(lockKey, intentKey)...)
	return out, true, nil
}

func (f *kvFSM) validatePreparedCommitLock(lock txnLock, key, primaryKey []byte, startTS, commitTS uint64) error {
	if isTxnInternalKey(key) || f.isMigrationOnlyControlKeyForApply(key) {
		return errors.WithStack(ErrInvalidRequest)
	}
	if lock.StartTS != startTS {
		return NewTxnLockedError(key)
	}
	if !bytes.Equal(lock.PrimaryKey, primaryKey) {
		return errors.Wrapf(ErrTxnInvalidMeta, "lock primary_key mismatch for key %s", string(key))
	}
	if lock.CommitTS != 0 && lock.CommitTS != commitTS {
		return errors.Wrap(ErrTxnInvalidMeta, "commit timestamp does not match durable prepare evidence")
	}
	return nil
}

// abortCleanupMutationsForKey reports whether this abort request must emit
// cleanup (lock+intent Delete) mutations for key. It returns nil
// when the lock is already missing: lock/intent are always written
// and deleted together in a single ApplyMutations batch
// (lock missing ⇔ intent missing), so missing lock means either
// cleanup already ran for this (startTS, primaryKey) or the key was
// never prepared. Emitting Deletes on already-tombstoned keys would
// trigger MVCC write conflicts and has no observable effect.
func (f *kvFSM) abortCleanupMutationsForKey(ctx context.Context, key, primaryKey []byte, startTS uint64, readKeys [][]byte) ([]*store.KVPairMutation, error) {
	lock, lockKey, intentKey, ok, err := f.txnLockForMutationKey(ctx, key, readKeys)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	if lock.StartTS != startTS {
		return nil, nil
	}
	if !bytes.Equal(lock.PrimaryKey, primaryKey) {
		return nil, errors.Wrapf(ErrTxnInvalidMeta, "abort primary_key mismatch for key %s", string(key))
	}
	return txnCleanupMutationsForKeys(lockKey, intentKey), nil
}

func (f *kvFSM) assertNoConflictingTxnLock(ctx context.Context, key, primaryKey []byte, startTS uint64) error {
	lockBytes, err := f.store.GetAt(ctx, txnLockKey(key), ^uint64(0))
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return nil
		}
		return errors.WithStack(err)
	}
	lock, err := decodeTxnLock(lockBytes)
	if err != nil {
		return errors.WithStack(err)
	}
	if startTS != 0 && lock.StartTS == startTS && bytes.Equal(lock.PrimaryKey, primaryKey) {
		return nil
	}
	return NewTxnLockedError(key)
}

type txnLockCheckTarget struct {
	key     []byte
	lockKey []byte
	index   int
}

type txnLockCheckResult struct {
	err   error
	index int
}

const txnLockBatchScanPageSize = 1024

type mvccBatchGetter interface {
	GetAtBatch(ctx context.Context, keys [][]byte, ts uint64) (map[string][]byte, error)
}

func (f *kvFSM) assertNoConflictingTxnLocks(ctx context.Context, muts []*pb.Mutation, primaryKey []byte, startTS uint64) error {
	if len(muts) == 0 {
		return nil
	}
	targets, scanStart, scanEnd := txnLockCheckTargets(muts)
	if len(targets) == 0 {
		return nil
	}
	if getter, ok := f.store.(mvccBatchGetter); ok {
		return errors.WithStack(assertNoConflictingTxnLocksWithBatchGet(ctx, getter, targets, primaryKey, startTS, len(muts)))
	}
	return f.assertNoConflictingTxnLocksWithScan(ctx, targets, scanStart, scanEnd, primaryKey, startTS, len(muts))
}

func (f *kvFSM) assertNoConflictingTxnLocksWithScan(ctx context.Context, targets map[string]txnLockCheckTarget, scanStart, scanEnd, primaryKey []byte, startTS uint64, targetCount int) error {
	best := txnLockCheckResult{index: targetCount}
	for start := scanStart; len(start) > 0; {
		kvs, err := f.store.ScanAt(ctx, start, scanEnd, txnLockBatchScanPageSize, ^uint64(0))
		if err != nil {
			return errors.WithStack(err)
		}
		if len(kvs) == 0 {
			break
		}
		updateTxnLockCheckResult(kvs, targets, primaryKey, startTS, &best)
		next := nextScanCursor(kvs[len(kvs)-1].Key)
		if scanEnd != nil && bytes.Compare(next, scanEnd) >= 0 {
			break
		}
		start = next
	}
	return best.err
}

func assertNoConflictingTxnLocksWithBatchGet(ctx context.Context, getter mvccBatchGetter, targets map[string]txnLockCheckTarget, primaryKey []byte, startTS uint64, targetCount int) error {
	values, err := getter.GetAtBatch(ctx, txnLockTargetKeys(targets), ^uint64(0))
	if err != nil {
		return errors.WithStack(err)
	}
	best := txnLockCheckResult{index: targetCount}
	for lockKey, value := range values {
		target, ok := targets[lockKey]
		if !ok || target.index >= best.index {
			continue
		}
		if err := txnLockConflictError(value, target.key, primaryKey, startTS); err != nil {
			best.err = err
			best.index = target.index
		}
	}
	return best.err
}

func txnLockTargetKeys(targets map[string]txnLockCheckTarget) [][]byte {
	keys := make([][]byte, 0, len(targets))
	for _, target := range targets {
		keys = append(keys, target.lockKey)
	}
	return keys
}

func updateTxnLockCheckResult(kvs []*store.KVPair, targets map[string]txnLockCheckTarget, primaryKey []byte, startTS uint64, best *txnLockCheckResult) {
	for _, kvp := range kvs {
		target, ok := targets[string(kvp.Key)]
		if !ok || target.index >= best.index {
			continue
		}
		if err := txnLockConflictError(kvp.Value, target.key, primaryKey, startTS); err != nil {
			best.err = err
			best.index = target.index
		}
	}
}

func txnLockCheckTargets(muts []*pb.Mutation) (map[string]txnLockCheckTarget, []byte, []byte) {
	targets := make(map[string]txnLockCheckTarget, len(muts))
	var minLockKey []byte
	var maxLockKey []byte
	for i, mut := range muts {
		lockKey := txnLockKey(mut.Key)
		if _, ok := targets[string(lockKey)]; ok {
			continue
		}
		targets[string(lockKey)] = txnLockCheckTarget{key: mut.Key, lockKey: lockKey, index: i}
		if minLockKey == nil || bytes.Compare(lockKey, minLockKey) < 0 {
			minLockKey = lockKey
		}
		if maxLockKey == nil || bytes.Compare(lockKey, maxLockKey) > 0 {
			maxLockKey = lockKey
		}
	}
	if minLockKey == nil {
		return nil, nil, nil
	}
	return targets, minLockKey, nextScanCursor(maxLockKey)
}

func txnLockConflictError(lockBytes []byte, key, primaryKey []byte, startTS uint64) error {
	lock, err := decodeTxnLock(lockBytes)
	if err != nil {
		return errors.WithStack(err)
	}
	if startTS != 0 && lock.StartTS == startTS && bytes.Equal(lock.PrimaryKey, primaryKey) {
		return nil
	}
	return NewTxnLockedError(key)
}

func toStoreMutations(muts []*pb.Mutation) ([]*store.KVPairMutation, error) {
	if err := validateAbsenceMutationKinds(muts); err != nil {
		return nil, err
	}
	out := make([]*store.KVPairMutation, 0, len(muts))
	for _, mut := range muts {
		switch mut.Op {
		case pb.Op_PUT:
			out = append(out, &store.KVPairMutation{
				Op:            store.OpTypePut,
				Key:           mut.Key,
				Value:         mut.Value,
				RequireAbsent: mut.RequireAbsent,
			})
		case pb.Op_DEL:
			out = append(out, &store.KVPairMutation{
				Op:            store.OpTypeDelete,
				Key:           mut.Key,
				RequireAbsent: mut.RequireAbsent,
			})
		case pb.Op_DEL_PREFIX, pb.Op_COMPARE_AND_SWAP:
			return nil, ErrUnknownRequestType
		default:
			return nil, ErrUnknownRequestType
		}
	}
	return out, nil
}
