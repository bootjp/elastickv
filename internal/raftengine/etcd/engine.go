package etcd

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"log/slog"
	"maps"
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/monoclock"
	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/rawtrace"
	"github.com/cockroachdb/errors"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	etcdraft "go.etcd.io/raft/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	defaultTickInterval  = 10 * time.Millisecond
	defaultHeartbeatTick = 10  // 100ms at 10ms interval
	defaultElectionTick  = 100 // 1s at 10ms interval (10x heartbeat, etcd/raft recommended ratio)
	// defaultMaxInflightMsg controls how many in-flight MsgApp messages Raft
	// allows per peer before waiting for an ACK. It also sizes the inbound
	// stepCh, dispatchReportCh, and the per-peer outbound "normal" dispatch
	// queue. Total buffered memory is bounded by
	// O(numPeers × MaxInflightMsg × avgMsgSize).
	//
	// Raised from 256 → 1024 to absorb short CPU bursts without forcing
	// peers to reject with "etcd raft inbound step queue is full".
	// Under production congestion we observed the 256-slot inbound
	// stepCh on followers filling up while their event loop was held
	// up by adapter-side pebble seek storms (PRs #560, #562, #563,
	// #565 removed most of that CPU); 1024 is a 4× safety margin.
	// Note that with the current defaultMaxSizePerMsg of 1 MiB, the
	// true worst-case bound can be much larger (up to roughly 1 GiB
	// per peer if every slot held a max-sized message). In practice,
	// typical MsgApp payloads are far smaller, so expected steady-state
	// memory remains much lower than that worst-case bound.
	defaultMaxInflightMsg = 1024
	defaultMaxSizePerMsg  = 1 << 20
	syncInflightBytes     = 8 << 20
	// minInboundQueueCapacity keeps very small test/operator inflight limits
	// from shrinking the shared inbound queue enough to drop heartbeats.
	minInboundQueueCapacity = 128
	// priorityStepQueueCapacity is the inbound control-plane queue size.
	// Heartbeats, votes, read-index responses, timeout-now messages, and
	// received snapshot tokens are tiny but time-sensitive; keeping them off the
	// bulk stepCh prevents a MsgApp burst from forcing followers into avoidable
	// elections or rejecting a catch-up snapshot after its payload was streamed.
	priorityStepQueueCapacity = 1024
	// priorityStepBurstLimit bounds consecutive non-blocking priority drains
	// so a sustained control-message stream cannot starve Tick, proposals, or
	// admin work. The next event goes through the blocking select, where Tick
	// competes fairly with priority and bulk steps.
	priorityStepBurstLimit = 64
	// defaultHeartbeatBufPerPeer is the capacity of the heartbeat dispatch
	// channel. It carries heartbeats and read-index traffic. Election messages
	// have their own lane, and MsgHeartbeatResp uses its coalescing response lane.
	// MsgAppResp is intentionally kept in the normal channel: followers — the
	// only senders of MsgAppResp — do not send MsgApp, so there is no
	// head-of-line blocking risk there.
	//
	// Raised from 64 → 512 after the leader logged heartbeat drops
	// totalling 1.6M+ (dispatchDropCount) while the transport drained
	// slower than heartbeat tick issuance. Heartbeats are tiny
	// (< ~100 B), so 512 × numPeers is ≪ 1 MB total memory; the
	// upside is that a ~5 s transient pause (election-timeout scale)
	// no longer drops heartbeats and forces the peers' lease to expire.
	defaultHeartbeatBufPerPeer = 512
	// Keep election traffic off the heartbeat lane. Under a partition a
	// sustained stream of heartbeats can fill that lane and discard votes,
	// delaying recovery even after the network has healed.
	defaultElectionBufPerPeer = 64
	// defaultReadIndexRespBufPerPeer sizes the dedicated follower-to-leader
	// ReadIndex heartbeat response lane. etcd/raft encodes ReadIndex
	// completions as MsgHeartbeatResp messages with Context set; unlike plain
	// heartbeat acks, each context is tied to a caller waiting in handleRead
	// and must not be coalesced or dropped behind superseded empty acks.
	defaultReadIndexRespBufPerPeer = 512
	// defaultHeartbeatRespBufPerPeer sizes the dedicated follower-to-leader
	// heartbeat response lane. When a follower is receiving a large snapshot,
	// the leader may continue to send heartbeats while the follower's outbound
	// transport is slow. Heartbeat responses are superseded by newer heartbeat
	// responses for the same peer, so enqueueDispatchMessage coalesces this lane
	// instead of reporting a dropped raft message and starving the leader lease.
	defaultHeartbeatRespBufPerPeer = 128
	// defaultSnapshotLaneBufPerPeer sizes the per-peer MsgSnap lane when the
	// opt-in multi-lane dispatcher is enabled (see ELASTICKV_RAFT_DISPATCHER_LANES).
	// MsgSnap is rare and bulky; 4 is enough to absorb a retry or two without
	// holding up MsgApp replication behind a multi-MiB payload.
	defaultSnapshotLaneBufPerPeer = 4
	// defaultOtherLaneBufPerPeer sizes the per-peer fallback lane for message
	// types not classified as heartbeat/replication/snapshot (e.g. surprise
	// locally-addressed control types). Small buffer: traffic volume is tiny.
	defaultOtherLaneBufPerPeer = 16
	// dispatcherLanesEnvVar toggles the multi-lane dispatcher (heartbeat /
	// election / heartbeatResp / readIndexResp / replication / snapshot /
	// other). When unset or "0", replication and snapshots share normal.
	// Opt-in by design: the raft hot path is high blast radius and a regression
	// here can cause cluster-wide elections.
	dispatcherLanesEnvVar = "ELASTICKV_RAFT_DISPATCHER_LANES"
	// preVoteEnvVar permits an operator to temporarily disable raft
	// pre-vote during manual quorum recovery. It defaults to enabled.
	preVoteEnvVar = "ELASTICKV_RAFT_PRE_VOTE"
	// defaultSnapshotEvery is the fallback trigger threshold: take an FSM
	// snapshot once the applied index has advanced this many entries past
	// the last snapshot's index. etcd/raft itself uses 10_000 as a default,
	// but multi-GiB FSM snapshots can take tens of seconds to persist and
	// contend with the Raft hot path. Operators can lower or raise via
	// ELASTICKV_RAFT_SNAPSHOT_COUNT without a rebuild.
	defaultSnapshotEvery     = 100_000
	snapshotEveryEnvVar      = "ELASTICKV_RAFT_SNAPSHOT_COUNT"
	defaultSnapshotQueueSize = 1
	defaultAdminPollInterval = 10 * time.Millisecond
	defaultMaxPendingConfigs = 64
	unknownLastContact       = time.Duration(-1)

	proposalEnvelopeVersion         = byte(0x01)
	readContextVersion              = byte(0x02)
	confChangeContextVersion        = byte(0x03)
	confChangeAddressContextVersion = byte(0x04)
	envelopeHeaderSize              = 9
	confChangeFixedSize             = 21
)

var (
	errNilEngine                           = errors.New("raft engine is not configured")
	errClosed                              = errors.New("etcd raft engine is closed")
	errNotLeader                           = errors.Mark(errors.New("etcd raft engine is not leader"), raftengine.ErrNotLeader)
	errNodeIDRequired                      = errors.New("etcd raft node id is required")
	errDataDirRequired                     = errors.New("etcd raft data dir is required")
	errStateMachineUnset                   = errors.New("etcd raft state machine is not configured")
	errSnapshotRequired                    = errors.New("etcd raft snapshot payload is required")
	errStepQueueFull                       = errors.New("etcd raft inbound step queue is full")
	errClusterMismatch                     = errors.New("etcd raft persisted cluster does not match configured peers")
	errConfigIndexMismatch                 = errors.New("etcd raft configuration index does not match")
	errConfChangeContextTooLarge           = errors.New("etcd raft conf change context is too large")
	errLeadershipTransferTarget            = errors.New("etcd raft leadership transfer target is required")
	errLeadershipTransferNotReady          = errors.New("etcd raft leadership transfer target is not available")
	errLeadershipTransferAborted           = errors.New("etcd raft leadership transfer aborted")
	errLeadershipTransferRejected          = errors.New("etcd raft leadership transfer was rejected by raft (target is not a voter)")
	errLeadershipTransferNotLeader         = errors.Mark(errors.New("etcd raft leadership transfer requires the local node to be leader"), raftengine.ErrNotLeader)
	errLeadershipTransferInProgress        = errors.Mark(errors.New("etcd raft leadership transfer is in progress"), raftengine.ErrLeadershipTransferInProgress)
	errLeadershipTransferNoHealthyTarget   = errors.Mark(errors.New("etcd raft leadership transfer has no healthy target"), raftengine.ErrLeadershipTransferNoHealthyTarget)
	errLeadershipTransferTargetNotCaughtUp = errors.Mark(errors.New("etcd raft leadership transfer target is not caught up"), raftengine.ErrLeadershipTransferTargetNotCaughtUp)
	errLeadershipTransferConfChangePending = errors.Mark(errors.New("etcd raft leadership transfer blocked by pending config change"), raftengine.ErrLeadershipTransferConfChangePending)
	errMembershipConfChangePending         = errors.Mark(errors.New("etcd raft membership change blocked by pending config change"), raftengine.ErrMembershipChangePending)
	errTTLInlineMembershipProofRequired    = errors.New("etcd raft membership change requires TTL-inline member capability proof")
	errTooManyPendingConfigs               = errors.New("etcd raft engine has too many pending config changes")
	errPromoteLearnerNotLearner            = errors.New("etcd raft promote-learner target is not a learner")
	errPromoteLearnerNotCaughtUp           = errors.New("etcd raft promote-learner target has not caught up to min_applied_index")
	errPromoteLearnerMinAppliedZero        = errors.New("etcd raft promote-learner requires min_applied_index>0 unless skip_min_applied_check is set")
)

// joinRoleViolationCount counts the number of times the join-as-learner
// alarm has fired across all engine instances in this process. Surfaced
// via JoinRoleViolationCount() so callers (monitoring) can read it
// without holding any engine lock; the latch on Engine.joinAlarmFired
// keeps each individual engine from contributing more than once per
// process lifetime.
var joinRoleViolationCount atomic.Uint64

func confStateValue(confState *raftpb.ConfState) raftpb.ConfState {
	if confState == nil {
		return raftpb.ConfState{}
	}
	return *confState
}

func entryValues(entries []*raftpb.Entry) []raftpb.Entry {
	if len(entries) == 0 {
		return nil
	}
	out := make([]raftpb.Entry, 0, len(entries))
	for _, entry := range entries {
		if entry != nil {
			out = append(out, *entry)
		}
	}
	return out
}

func messageValues(messages []*raftpb.Message) []raftpb.Message {
	if len(messages) == 0 {
		return nil
	}
	out := make([]raftpb.Message, 0, len(messages))
	for _, message := range messages {
		if message != nil {
			out = append(out, *message)
		}
	}
	return out
}

func hardStateValue(hardState *raftpb.HardState) raftpb.HardState {
	if hardState == nil {
		return raftpb.HardState{}
	}
	return *hardState
}

func snapshotIndex(snapshot *raftpb.Snapshot) uint64 {
	return snapshot.GetMetadata().GetIndex()
}

func confChangeTypePtr(changeType raftpb.ConfChangeType) *raftpb.ConfChangeType {
	return &changeType
}

func entryTypePtr(entryType raftpb.EntryType) *raftpb.EntryType {
	return &entryType
}

func messageTypePtr(messageType raftpb.MessageType) *raftpb.MessageType {
	return &messageType
}

func uint64Ptr(value uint64) *uint64 {
	return &value
}

// JoinRoleViolationCount returns the cumulative count of
// --raftJoinAsLearner alarms that have fired since process start. See
// docs/design/2026_04_26_implemented_raft_learner.md §4.5.
func JoinRoleViolationCount() uint64 {
	return joinRoleViolationCount.Load()
}

// Snapshot is an alias for the shared raftengine.Snapshot interface.
type Snapshot = raftengine.Snapshot

// StateMachine is an alias for the shared raftengine.StateMachine interface.
type StateMachine = raftengine.StateMachine

type OpenConfig struct {
	ReceivedSnapshotOpen     *ReceivedSnapshotOpen
	ValidateRecovered        func(RecoveredState) error
	ValidateReceivedSnapshot func([]Peer, SnapshotCut, io.Reader) error
	// SharedGRPCListener means Raft peers also serve KV forwarding on their Raft endpoint.
	SharedGRPCListener bool

	ProtectedLearnerCandidate ProtectedLearnerCandidate

	asyncMVCCStorage       bool
	asyncSnapshotView      *pipelineSnapshotStorageView
	receivedConfiguration  *receivedSnapshotConfiguration
	receivedCommit         uint64
	namespaceOwnership     io.Closer
	namespaceRecovery      NamespaceRecoveryVerifier
	directoryOwnership     *RaftDirectoryOwnership
	mvccStartupCertificate *mvccStartupCertificate
	mvccWALJournal         *mvccWALJournal
	peerMVCCAuth           *MVCCPeerAuthentication
	factoryTransport       bool
	GroupID                uint64
	NativeAdmission        raftengine.NativeAdmission
	// RecoveredAdmission runs synchronously after native startup replay and
	// durable applied-index publication, before inbound delivery is enabled.
	// It requires independently bound native WAL identity; nil keeps legacy startup.
	RecoveredAdmission func(RecoveredState) error
	// AdmissionChanged synchronously revokes admission before native authority
	// changes are published. It must not reopen admission or reenter the loop.
	AdmissionChanged func()
	// BeforeAdmissionChange runs outside A after revocation and before any FSM
	// effects. Payload is decoded plaintext, borrowed read-only. Errors halt
	// apply. Reopening requires independently verified RecoveredAdmission.
	BeforeAdmissionChange func(raftengine.AppliedEntryIdentity, []byte) error
	NativeIdentity        *WALIdentity
	NodeID                uint64
	LocalID               string
	LocalAddress          string
	DataDir               string
	Peers                 []Peer
	BootstrapSeed         []Peer
	Bootstrap             bool
	// JoinAsLearner mirrors raftengine.FactoryConfig.JoinAsLearner. The
	// engine watches every post-apply ConfState and emits an
	// ERROR-level alarm whenever the local node is in Voters while
	// JoinAsLearner is true. The check is post-apply only; the node
	// continues running.
	JoinAsLearner bool
	Transport     *GRPCTransport
	TickInterval  time.Duration
	ElectionTick  int
	HeartbeatTick int
	StateMachine  StateMachine
	MaxSizePerMsg uint64
	// MaxInflightMsg controls how many MsgApp messages Raft may have in-flight
	// per peer before waiting for an acknowledgement (Raft-level flow control).
	// It also sets the per-peer dispatch channel capacity, so total buffered
	// memory is bounded by O(numPeers * MaxInflightMsg * avgMsgSize).
	// Default: 1024. Increase for deeper pipelining on high-bandwidth links;
	// lower in memory-constrained clusters.
	MaxInflightMsg int
	// RaftCipher carries the AES-GCM Cipher used by the §4.2 raft
	// envelope pre-apply hook. nil disables the hook (Stage 3
	// default — production wiring lands once Stage 6's cluster
	// flag flow is in place).
	RaftCipher *encryption.Cipher
	// RaftCutoverIndex returns the §7.1 Phase 2 raft envelope
	// cutover index. Only entries whose Raft log index is strictly
	// greater than this value go through Unwrap. nil ⇒ no cutover
	// has been observed yet, equivalent to "raft envelope hook
	// off".
	RaftCutoverIndex RaftCutoverIndex
	// ColdStartObserver receives the cold-start snapshot-restore
	// skip-gate lifecycle events (skipped / executed / fallback).
	// nil disables metrics; the skip itself still runs. See
	// docs/design/2026_06_02_implemented_idempotent_snapshot_restore.md §9 and
	// internal/raftengine/cold_start.go for the contract.
	ColdStartObserver raftengine.ColdStartObserver
}

type Engine struct {
	startupReplayCleanup      func() error
	startupReplayPeers        *configApplyPlan
	protectedLearnerCandidate ProtectedLearnerCandidate

	baselineStartupGuard     io.Closer
	validateRecovered        func(RecoveredState) error
	validateReceivedSnapshot func([]Peer, SnapshotCut, io.Reader) error
	recoveredAdmission       func(RecoveredState) error
	admissionChanged         func()
	beforeAdmissionChange    func(raftengine.AppliedEntryIdentity, []byte) error
	nativeAdmission          raftengine.NativeAdmission
	groupID                  uint64
	nativeConfigurationIndex uint64 // actual native configuration, owned by the loop
	nativeConfigurationCache *nativeConfigurationCache
	// Published with status under mu; never read RawNode from an RPC goroutine.
	nativeConfigurationView         *raftengine.NativeConfiguration
	admissionDirty                  bool // owned by the native loop, like RawNode
	admissionPublished              bool
	startupAdmissionReplay          bool
	recoveredIdentity               *WALIdentity
	pipelineSnapshotRecoveryPending bool
	nodeID                          uint64
	localID                         string
	localAddress                    string
	mvccSelfAddress                 string // owner only, set by an explicit update after startup
	redisFenceGCJointConfig         bool   // guarded by mu
	dataDir                         string
	fsmSnapDir                      string
	tickInterval                    time.Duration
	snapshotRawConfig               OpenConfig
	electionTick                    int
	// joinAsLearner is captured from OpenConfig; consulted by
	// alarmIfJoinedAsVoter on every post-apply ConfState. See §4.5 of
	// the learner design doc.
	joinAsLearner bool
	// joinAlarmFired latches the join-as-learner alarm so the
	// structured ERROR log fires once per process lifetime. Without
	// the latch, every conf change after the misbehaving join would
	// re-emit the log even though the operator has already been
	// alerted by the metric counter. Stored as int32 for atomic CAS.
	joinAlarmFired atomic.Bool

	storageMu sync.Mutex // protects publication to off-owner readers
	storage   raftMemoryStorage
	rawNode   *etcdraft.RawNode
	persist   etcdstorage.Storage
	fsm       StateMachine
	peers     map[uint64]Peer
	transport *GRPCTransport

	sharedGRPCListener bool
	// storagePipeline is installed before run starts. Open keeps the synchronous
	// path until configuration, snapshots and complete ownership gates are met.
	storagePipeline *engineStoragePipeline

	// raftCipher and raftCutoverIndex implement the §4.2 / §6.3
	// pre-apply unwrap hook. raftCipher is nil unless the
	// OpenConfig wiring is provided; raftCutoverIndex is set to a
	// permanent-no-op default by Open so applyNormalEntry never
	// branches on a nil callback. Both are read-only after Open
	// (single-writer discipline matches the rest of the apply-loop
	// state).
	raftCipher       *encryption.Cipher
	raftCutoverIndex RaftCutoverIndex

	nextRequestID atomic.Uint64

	proposeCh                    chan proposalRequest
	readCh                       chan readRequest
	adminCh                      chan adminRequest
	stepCh                       chan raftpb.Message
	protectedStepCh              chan protectedStep
	pendingProtectedStep         *protectedStep
	pendingProtectedBatchEvent   *protectedBatchEvent
	protectedPriorityStepCh      chan protectedStep
	priorityStepCh               chan raftpb.Message
	priorityStepBurst            int
	dispatchReportCh             chan dispatchReport
	deferredReadyDispatchReports []dispatchReport
	peerDispatchers              map[uint64]*peerQueues
	perPeerQueueSize             int
	// dispatcherLanesEnabled toggles the opt-in multi-lane dispatcher layout. Captured
	// once at Open from ELASTICKV_RAFT_DISPATCHER_LANES so the run-time code
	// path is branch-free per message and does not need to re-read env vars.
	dispatcherLanesEnabled bool
	// snapshotEvery is the FSM-snapshot trigger threshold captured once at
	// Open from ELASTICKV_RAFT_SNAPSHOT_COUNT. maybePersistLocalSnapshot
	// runs on every Ready-drain pass, so re-parsing the env var (and
	// potentially emitting a warning on malformed input) on every call
	// would flood logs and burn CPU on the raft hot path. Cache it once.
	snapshotEvery uint64
	// maxWALFiles is the WAL retention cap captured once at Open from
	// ELASTICKV_RAFT_MAX_WAL_FILES. Purges are relatively rare (only after
	// snapshot release) but caching avoids a second warning-per-invalid
	// call site and keeps the knob consistent across the engine lifetime.
	maxWALFiles                int
	dispatchStopCh             chan struct{}
	dispatchCtx                context.Context
	dispatchCancel             context.CancelFunc
	snapshotReqCh              chan snapshotRequest
	snapshotResCh              chan snapshotResult
	snapshotStopCh             chan struct{}
	snapshotCancel             context.CancelFunc
	closeCh                    chan struct{}
	doneCh                     chan struct{}
	startedCh                  chan struct{}
	peerMVCCAuth               *MVCCPeerAuthentication
	unprotectedLearnerIdentity bool
	mvccSenderCutover          atomic.Pointer[mvccSenderCutover]
	mvccPeerView               atomic.Pointer[mvccPeerParticipationView]
	mvccPeerConf               atomic.Pointer[raftpb.ConfState]
	mvccPromotionProofs        sync.Map                         // uint64 -> mvccStoredPromotionProof; transport ingress and Raft owner
	mvccPromotionProofMu       sync.Mutex                       // serializes received grant selection and persistence
	mvccPeerApplied            map[uint64]mvccPeerAppliedReport // Raft owner only
	snapshotAddressUpdates     snapshotAddressUpdates
	pendingWALVerifiedRoutes   []walVerifiedRoute
	pendingWALPromotions       map[uint64]pendingWALPromotion // Raft owner only
	snapshotRoutes             *snapshotRouteCandidate        // Raft owner, through the immediate Ready drain
	awaitingMVCCLearner        atomic.Pointer[mvccWaitingLearner]
	snapshotRestoring          atomic.Bool
	statusObservedMonoNs       atomic.Int64
	readinessFailed            atomic.Bool
	// The Raft owner can publish a leadership change while applying a Ready.
	// Only the normal refresh boundary may fail the remaining requests.
	leadershipLossPending bool

	leaderReady  chan struct{}
	leaderOnce   sync.Once
	startOnce    sync.Once
	closeOnce    sync.Once
	dispatchOnce sync.Once
	snapshotOnce sync.Once
	dispatchWG   sync.WaitGroup
	snapshotWG   sync.WaitGroup

	mu      sync.RWMutex
	pending sync.Mutex
	status  raftengine.Status
	config  raftengine.Configuration
	runErr  error
	closed  bool
	applied uint64

	snapshotConfigurations           snapshotConfigurationHistory
	snapshotConfigurationReplayIndex uint64
	configurationTransition          atomic.Bool
	snapshotTransition               atomic.Bool
	// readFenceGeneration changes before a received snapshot may replace the
	// FSM. Lease readers compare it across their complete local read.
	readFenceGeneration atomic.Uint64
	// voterCount is the count of nodes in the latest applied
	// ConfState.Voters (including self if voter). isLearnerNode is the
	// matching set membership lookup keyed by node ID. Both are written
	// only from the apply loop after rawNode.ApplyConfChange returns
	// the new ConfState; both are read under e.mu on the lease-read /
	// quorum-ack hot path. The cache exists to keep
	// followerQuorumForClusterSize and the singleNodeLeaderAckMonoNs
	// fast path from inflating the denominator with learners. See
	// docs/design/2026_04_26_implemented_raft_learner.md §4.6. Rebuilt
	// from scratch on each conf change — never patched — so promotion
	// of a learner cannot leak a stale isLearnerNode[id]==true entry.
	voterCount    int
	isLearnerNode map[uint64]bool
	// appliedIndex mirrors the current applied-entry index for
	// lock-free readers on the lease-read fast path. Writers inside
	// the Raft run loop update both `applied` (protected by the run
	// loop's single-writer invariant) and `appliedIndex.Store(...)`.
	// AppliedIndex() reads via atomic.Load so it does not contend
	// with refreshStatus's write lock.
	appliedIndex atomic.Uint64
	// configIndex tracks the highest configuration index durably published to
	// the local committed WAL and peer metadata.
	configIndex         atomic.Uint64
	persistedPeersIndex uint64 // Raft owner only; the peers file can lead FSM replay.
	// pendingConfChangeIndex tracks the highest ConfChange entry seen in Ready
	// but not yet applied. It is maintained by the raft event loop and read
	// lock-free by status publication.
	pendingConfChangeIndex atomic.Uint64

	lastLeaderContactAt   time.Time
	lastLeaderContactFrom uint64

	// Serialize source restore with file-backed capture, export, pin close and
	// publication. The pending identity and close error are guarded by this lock.
	snapshotMu                     sync.Mutex
	receivedStepDone               chan struct{} // protected by snapshotMu
	pendingLocalSnapshot           *localSnapshotCapture
	snapshotCloseErr               error
	snapshotWorkerErr              error // worker-owned; observed only after joining it
	protectedReceivedFSMSnaps      map[uint64]int
	receivedLeases                 map[uint64]*receivedSnapshotLease // snapshotMu
	receivedInspection             *receivedStepInspection           // synchronous owner, from pre-Step through its Ready
	steppedLease                   *receivedSnapshotLease            // synchronous Raft owner
	pendingReceivedFSMSnapshotStep map[uint64]int
	pendingReceivedFSMReleaseIndex atomic.Uint64
	pendingReceivedFSMReleaseRun   atomic.Bool

	dispatchDropCount  atomic.Uint64
	dispatchErrorCount atomic.Uint64
	// dispatchErrorByCode subdivides dispatchErrorCount by the grpc
	// status code returned from the transport (e.g. "Unavailable",
	// "DeadlineExceeded"). Used to tell whether dispatch failures are
	// network / backpressure / follower apply stalls. Surfaced to
	// Prometheus via DispatchErrorCountsByCode() and the
	// DispatchCollector poll loop.
	dispatchErrorByCodeMu sync.Mutex
	dispatchErrorByCode   map[string]uint64
	// stepQueueFullCount tracks the number of inbound raft messages
	// (from remote peers and local handlers) that were dropped because
	// the selected inbound step queue was full. Surfaced to Prometheus as
	// elastickv_raft_step_queue_full_total so operators can correlate
	// seek-storm goroutine spikes with raft backpressure.
	stepQueueFullCount atomic.Uint64

	// Follower receipts are diagnostic only.
	ackTracker                quorumAckTracker
	singleNodeLeaderAckMonoNs atomic.Int64
	// Owner-only commit sampled immediately after a remote Step. A size-limited
	// append may advertise more than the follower actually committed.
	followerCommit uint64
	syncReplies    []syncCommitReply
	isLeader       atomic.Bool

	// leaderLossCbsMu guards the slice of callbacks invoked when the node
	// transitions out of the leader role (graceful transfer, partition
	// step-down, shutdown). Callbacks fire synchronously from the
	// leader-loss handling path and MUST be non-blocking; a slow
	// callback would hold up refreshStatus / shutdown / fail. See
	// RegisterLeaderLossCallback for the full contract. Each entry
	// carries a sentinel pointer so that the deregister closure
	// returned by RegisterLeaderLossCallback can identify THIS
	// specific registration even if the same fn is registered
	// multiple times.
	leaderLossCbsMu sync.Mutex
	leaderLossCbs   []leaderLossSlot

	// leaderAcquiredCbsMu guards the slice of callbacks invoked when
	// the node transitions INTO the leader role. Callbacks fire
	// synchronously from refreshStatus on the previous!=Leader →
	// status==Leader edge. The MUST-be-non-blocking contract is the
	// same as leaderLossCbs — a slow callback would stall every
	// other holder of the same engine. See
	// RegisterLeaderAcquiredCallback for the full contract.
	//
	// The acquired-side mirror exists so per-shard policy hooks
	// (SQS HT-FIFO leadership-refusal in §8 of the split-queue FIFO
	// design) can audit "we just became leader, are we still
	// allowed to be?" without polling. Pairing the slot with a
	// sentinel pointer mirrors the leader-loss design and lets
	// deregister identify THIS registration when the same fn is
	// registered multiple times.
	leaderAcquiredCbsMu sync.Mutex
	leaderAcquiredCbs   []leaderAcquiredSlot

	pendingProposals      map[uint64]proposalRequest
	pendingReads          map[uint64]readRequest
	pendingReadBatches    map[uint64]*readIndexBatch
	pendingConfigs        map[uint64]adminRequest
	snapshotInFlight      bool
	snapshotRosterMu      sync.Mutex // Pairs synchronous MemoryStorage publication with its roster.
	snapshotRoster        retainedSnapshotRoster
	snapshotMemberSince   map[uint64]uint64 // Retained for current members added after the snapshot base.
	snapshotDemandByPeer  map[uint64]uint64 // Minimum snapshot index required by each pending recipient.
	snapshotAttempts      map[uint64]snapshotDispatchAttempt
	nextSnapshotAttempt   uint64
	learnerRequestTerm    uint64
	learnerRequests       []raftengine.LearnerSnapshotRequest
	learnerRequestRefresh time.Time
	learnerSnapshotSends  map[uint64]learnerSnapshotSend // Retry timing is scoped to the leader term and learner participation.
	snapshotRetryAt       time.Time
	snapshotTerm          uint64
	snapshotSendContext   context.Context
	snapshotSendCancel    context.CancelFunc
	dispatchFn            func(context.Context, dispatchRequest) error
	syncObserver          *syncRaftObserver
}

type adminAction byte

const (
	adminActionAddVoter adminAction = iota + 1
	adminActionRemoveServer
	adminActionTransferLeadership
	adminActionAddLearner
	adminActionPromoteLearner
)

type adminRequest struct {
	protectedLearner *protectedLearnerAdmin
	snapshotRoutes   *snapshotRouteAdmission

	ctx                context.Context
	id                 uint64
	minAppliedIndex    uint64
	promotionTerm      uint64
	action             adminAction
	peer               Peer
	addressSet         bool
	transferCandidates []Peer
	transferGated      bool
	transferMaxLag     uint64
	prevIndex          uint64
	done               chan adminResult
}

type adminResult struct {
	index uint64
	peer  Peer
	err   error
}

type proposalRequest struct {
	ctx           context.Context
	id            uint64
	expectedTerm  uint64
	payload       []byte
	envelope      []byte
	payloadDigest [32]byte
	ttlInlineCut  *ttlInlineProposalCut
	done          chan proposalResult
}

type proposalResult struct {
	result *raftengine.ProposalResult
	err    error
}

type readRequest struct {
	recovery    bool
	ctx         context.Context
	id          uint64
	done        chan readResult
	target      uint64
	waitApplied bool
	batch       *readIndexBatch // protected by Engine.pending
}

type readResult struct {
	index uint64
	err   error
}

type snapshotRequest struct {
	index          uint64
	snapshot       Snapshot
	confState      *raftpb.ConfState
	addressUpdates []byte
	peers          []Peer
	forNewMember   bool
	leadership     context.Context
}

type snapshotResult struct {
	index uint64
	err   error
}

type dispatchRequest struct {
	commitReply       bool
	msg               raftpb.Message
	permit            *storageWorkPermit
	snapshotUnpin     func()
	snapshotCloseOnce *sync.Once
	snapshotContext   context.Context
	snapshotAttempt   snapshotDispatchAttempt
	participation     mvccPeerParticipation
	promotionProof    []byte
	promotionGrants   [][]byte
	senderRoute       mvccSenderRoute
}

// peerQueues holds separate dispatch channels per peer so that heartbeats
// are never blocked behind large log-entry RPCs.
//
// Default layout: heartbeat + election + heartbeatResp + readIndexResp + normal + snapshot.
//
// Opt-in layout (ELASTICKV_RAFT_DISPATCHER_LANES=1): heartbeat + election +
// heartbeatResp + readIndexResp + replication (MsgApp/MsgAppResp) + snapshot
// (MsgSnap) + other. Each lane gets its own goroutine so a bulky MsgSnap
// transfer cannot stall MsgApp replication and vice versa. Per-peer ordering
// within a given message type is preserved because a single peer's MsgApp
// stream all share one lane and one worker.
type peerQueues struct {
	// Owner-only. The response whose commit interval contains this removal
	// may consume the pre-removal route exactly once.
	removedAt       uint64
	normal          chan dispatchRequest
	heartbeat       chan dispatchRequest
	election        chan dispatchRequest
	heartbeatResp   chan dispatchRequest
	readIndexResp   chan dispatchRequest
	replication     chan dispatchRequest // opt-in mode only; nil otherwise
	snapshot        chan dispatchRequest
	snapshotRetryAt time.Time            // owner only
	other           chan dispatchRequest // opt-in mode only; nil otherwise
	ctx             context.Context
	cancel          context.CancelFunc
}

type preparedOpenState struct {
	startupReplayCleanup func() error
	cfg                  OpenConfig
	peers                []Peer
	disk                 *diskState
	peersIndex           uint64
	recoveredPeers       bool
}

// Open starts the etcd/raft backend.
//
// Single-node bootstrap waits for local leadership so callers can use the
// engine immediately. Authenticated multi-member startup returns when the
// local roster is ready to answer capability probes. The caller can then
// register the listener and use WaitStarted to wait for Raft ingress.
func Open(ctx context.Context, cfg OpenConfig) (*Engine, error) {
	if cfg.Transport != nil {
		cfg.Transport.setStartupIngressBlocked(true)
	}
	prepared, guard, err := prepareBaselineOwnedOpen(cfg)
	if err != nil {
		return nil, err
	}
	defer guard.abandon()
	defer abandonStartupReplay(prepared.startupReplayCleanup, guard)
	rawNode, initialApplied, rawNodeApplied, err := recoveredRawNodeForOpen(prepared)
	if err != nil {
		_ = closePersist(prepared.disk.Persist)
		return nil, err
	}

	peerMap := makeSnapshotPeerMap(prepared.peers)
	inboundQueueCap := inboundQueueCapacity(len(prepared.peers), prepared.cfg.MaxInflightMsg)

	// Reserve one protected normal queue slot for the owner's deferred boundary.
	engine := &Engine{
		validateRecovered:         prepared.cfg.ValidateRecovered,
		validateReceivedSnapshot:  prepared.cfg.ValidateReceivedSnapshot,
		protectedLearnerCandidate: prepared.cfg.ProtectedLearnerCandidate,

		baselineStartupGuard:       guard,
		startupReplayCleanup:       prepared.startupReplayCleanup,
		recoveredAdmission:         prepared.cfg.RecoveredAdmission,
		admissionChanged:           prepared.cfg.AdmissionChanged,
		beforeAdmissionChange:      prepared.cfg.BeforeAdmissionChange,
		nativeAdmission:            prepared.cfg.NativeAdmission,
		groupID:                    prepared.cfg.GroupID,
		peerMVCCAuth:               prepared.cfg.peerMVCCAuth,
		unprotectedLearnerIdentity: hasUnprotectedLearnerWALIdentity(prepared.cfg.mvccWALJournal),
		recoveredIdentity:          copyWALIdentity([]*WALIdentity{prepared.disk.VerifiedIdentity}),
		nodeID:                     prepared.cfg.NodeID,
		localID:                    prepared.cfg.LocalID,
		localAddress:               prepared.cfg.LocalAddress,
		sharedGRPCListener:         prepared.cfg.SharedGRPCListener,
		redisFenceGCJointConfig:    redisFenceGCJoint(confStateValue(prepared.disk.LocalSnap.GetMetadata().GetConfState())),
		dataDir:                    prepared.cfg.DataDir,
		fsmSnapDir:                 filepath.Join(prepared.cfg.DataDir, fsmSnapDirName),
		tickInterval:               prepared.cfg.TickInterval,
		snapshotRawConfig: OpenConfig{
			NodeID: prepared.cfg.NodeID, ElectionTick: prepared.cfg.ElectionTick, HeartbeatTick: prepared.cfg.HeartbeatTick,
			MaxSizePerMsg: prepared.cfg.MaxSizePerMsg, MaxInflightMsg: prepared.cfg.MaxInflightMsg,
		},
		electionTick:            prepared.cfg.ElectionTick,
		joinAsLearner:           prepared.cfg.JoinAsLearner,
		storage:                 prepared.disk.Storage,
		rawNode:                 rawNode,
		persist:                 prepared.disk.Persist,
		fsm:                     prepared.cfg.StateMachine,
		peers:                   peerMap,
		transport:               prepared.cfg.Transport,
		raftCipher:              prepared.cfg.RaftCipher,
		raftCutoverIndex:        orInertCutover(prepared.cfg.RaftCutoverIndex),
		proposeCh:               make(chan proposalRequest),
		readCh:                  make(chan readRequest),
		adminCh:                 make(chan adminRequest),
		stepCh:                  make(chan raftpb.Message, inboundQueueCap),
		protectedStepCh:         make(chan protectedStep, inboundQueueCap-1),
		protectedPriorityStepCh: make(chan protectedStep, priorityStepQueueCapacity),
		priorityStepCh:          make(chan raftpb.Message, priorityStepQueueCapacity),
		dispatchReportCh:        make(chan dispatchReport, inboundQueueCap),
		closeCh:                 make(chan struct{}),
		doneCh:                  make(chan struct{}),
		startedCh:               make(chan struct{}),
		leaderReady:             make(chan struct{}),
		config:                  configurationFromConfState(peerMap, confStateValue(prepared.disk.LocalSnap.GetMetadata().GetConfState())),
		voterCount:              len(prepared.disk.LocalSnap.Metadata.GetConfState().GetVoters()),
		isLearnerNode:           learnerSetFromConfState(confStateValue(prepared.disk.LocalSnap.GetMetadata().GetConfState())),
		applied:                 initialApplied,
		pendingProposals:        map[uint64]proposalRequest{},
		pendingReads:            map[uint64]readRequest{},
		pendingConfigs:          map[uint64]adminRequest{},
		// Parse env-tunable retention/snapshot knobs once at Open. Both
		// are consulted on hot paths (maybePersistLocalSnapshot runs per
		// Ready-drain; purge runs after each snapshot persist) and the
		// underlying env parsers emit warnings on malformed input, so
		// re-reading them would flood logs under a misconfiguration.
		snapshotEvery: snapshotEveryFromEnv(),
		maxWALFiles:   maxWALFilesFromEnv(),
	}
	if err := engine.configureOpenRecovery(prepared, initialApplied, rawNodeApplied); err != nil {
		return nil, errors.Join(err, closePersist(prepared.disk.Persist))
	}
	if err := engine.prepareStartupTransport(prepared); err != nil {
		engine.stopUnstartedStoragePipeline()
		return nil, errors.Join(err, closePersist(prepared.disk.Persist))
	}
	if err := engine.initTransport(prepared.cfg); err != nil {
		engine.stopUnstartedStoragePipeline()
		if prepared.cfg.Transport == nil && engine.transport != nil {
			err = errors.Join(err, engine.transport.Close())
		}
		return nil, errors.Join(err, closePersist(prepared.disk.Persist))
	}
	engine.initSnapshotWorker()
	engine.refreshStatus()
	// Fire the join-as-learner alarm against the persisted snapshot's
	// ConfState. Without this, a node that mis-joined as voter and is
	// then restarted with --raftJoinAsLearner=true would never emit
	// the alarm: applyConfigChange / applyConfigChangeV2 /
	// applyReadySnapshot are the only other call sites and a clean
	// open path bypasses all three (the snapshot is loaded from disk,
	// not replayed). The alarm latch
	// (joinAlarmFired.CompareAndSwap) guarantees it fires at most
	// once per process even if a later snapshot or conf change
	// reapplies the same role assignment. See learner design doc §4.5.
	engine.alarmIfJoinedAsVoter(confStateValue(prepared.disk.LocalSnap.GetMetadata().GetConfState()))

	guard.transferred = true
	go engine.run()

	return waitForOpen(ctx, engine, len(prepared.peers) == 1)
}

func (e *Engine) configureWaitingLearner(prepared preparedOpenState) error {
	j := prepared.cfg.mvccWALJournal
	if j == nil || !j.current.waitingLearner() {
		return nil
	}
	provision := j.introduction.provision
	senders := make(map[uint64][32]byte, len(prepared.peers))
	for _, peer := range prepared.peers {
		if peer.NodeID != prepared.cfg.NodeID {
			senders[peer.NodeID] = provision.SenderGenerations[peer.NodeID]
		}
	}
	if j.current.Protected == (WALIdentity{}) && !hasWaitingLearnerVoter(provision.Voters, senders, prepared.cfg.peerMVCCAuth) {
		return errors.WithStack(errMVCCLearnerVoterRoster)
	}
	e.awaitingMVCCLearner.Store(&mvccWaitingLearner{
		request: j.current.Enrollment, activation: j.current.Activation, peers: senders, voters: slices.Clone(provision.Voters),
		protected: raftengine.ProtectedLearnerSnapshotScope{
			Baseline: j.current.Protected.BaselineDigest, Preparation: j.current.Protected.PreparationDigest,
			PolicyActivationIndex: j.current.LearnerFloor.ActivationIndex, MinimumPolicyGeneration: j.current.LearnerFloor.Generation,
			MemberAddress: j.current.LearnerMember.Address, MemberKey: j.current.LearnerMember.PublicKeyDigest},
	})
	return nil
}

func (e *Engine) configureOpenRecovery(prepared preparedOpenState, initialApplied, rawNodeApplied uint64) error {
	if err := e.configureWaitingLearner(prepared); err != nil {
		return err
	}
	e.configIndex.Store(maxAppliedIndex(prepared.disk.LocalSnap))
	e.persistedPeersIndex = prepared.peersIndex
	e.appliedIndex.Store(initialApplied)
	hardState, _, err := prepared.disk.Storage.InitialState()
	if err != nil {
		return errors.WithStack(err)
	}
	if err := e.configureMVCCSenderRecovery(prepared, initialApplied, hardState); err != nil {
		return err
	}
	e.startupAdmissionReplay = protectedStartupReplayRequired(prepared.cfg, rawNodeApplied, initialApplied, hardState.GetCommit())
	if err := e.recoverOpenConfiguration(prepared, rawNodeApplied); err != nil {
		return err
	}
	if err := e.recoverSnapshotAddressUpdates(&prepared.disk.LocalSnap, rawNodeApplied); err != nil {
		return err
	}
	e.nativeConfigurationIndex = e.currentConfigIndex()
	// The FSM may already contain a protected learner add that RawNode must
	// replay from the authenticated received configuration. Keep the native
	// predecessor at C until replay advances it to D.
	if final := prepared.cfg.receivedConfiguration; final != nil && rawNodeApplied < e.currentConfigIndex() {
		e.nativeConfigurationIndex = final.Index
	}
	if err := e.completePendingReceivedInstall(prepared); err != nil {
		return err
	}
	if prepared.cfg.asyncMVCCStorage {
		return e.attachAuthenticatedStoragePipeline(prepared.cfg, &prepared.disk.LocalSnap)
	}
	return nil
}

func (e *Engine) completePendingReceivedInstall(prepared preparedOpenState) error {
	if p := prepared.cfg.ReceivedSnapshotOpen; p != nil && p.Pending() {
		return e.completeReceivedInstall(p.record, &prepared.disk.LocalSnap)
	}
	return nil
}

func (e *Engine) configureMVCCSenderRecovery(prepared preparedOpenState, initialApplied uint64, state *raftpb.HardState) error {
	if err := e.configureWALVerifiedRoutes(state); err != nil {
		return errors.Wrap(err, "recover WAL verified routes")
	}
	if e.peerMVCCAuth != nil && !e.UsesProtectedMembership() {
		snapshot := &prepared.disk.LocalSnap
		e.mvccPeerConf.Store(proto.CloneOf(snapshot.GetMetadata().GetConfState()))
		peers := prepared.disk.snapshotPeers
		if j := prepared.cfg.mvccWALJournal; j != nil && j.received != nil && j.received.Next.Boundary.SnapshotIndex == snapshotIndex(snapshot) {
			peers = j.received.SnapshotPeers
		}
		e.rememberSnapshotRoster(snapshot, peers)
	}
	return e.openMVCCSenderCutover(context.Background(), prepared.cfg.mvccWALJournal, initialApplied)
}

func (e *Engine) recoverOpenConfiguration(prepared preparedOpenState, rawNodeApplied uint64) error {
	snapshot := &prepared.disk.LocalSnap
	if config := prepared.cfg.receivedConfiguration; config != nil {
		snapshot = &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(config.Index), ConfState: config.State}}
		e.refreshVoterCache(*config.State)
		e.setConfigurationFromConfState(*config.State, config.Index)
		if err := e.ensureSnapshotConfigurationHistory(); err != nil {
			return err
		}
		if err := e.recordSnapshotConfiguration(configApplyPlan{index: config.Index, confState: *config.State}); err != nil {
			return err
		}
	}
	// A protected learner add committed after the selected snapshot advances
	// the FSM configuration beyond the received base. Its authenticated receipt
	// chain, checked below, binds both configurations; comparing the final FSM
	// directly with the older snapshot would reject a valid replay.
	if err := e.recoverOpenNamespaceConfiguration(prepared, snapshot); err != nil {
		return err
	}
	if err := e.recoverProtectedConfigurationIndex(prepared); err != nil {
		return err
	}
	if err := e.restorePendingConfChangeFenceFromStorage(rawNodeApplied); err != nil {
		return err
	}
	if prepared.disk.ExternalRestoreValidated {
		// External preparation seeded this destination ConfState at this index.
		// Bind only after store validation and RawNode restoration succeed; never
		// reuse an imported epoch or a later native snapshot's data index.
		if err := e.recordFSMConfiguration(prepared.disk.LocalSnap.GetMetadata().GetIndex(), confStateValue(prepared.disk.LocalSnap.GetMetadata().GetConfState())); err != nil {
			return errors.Wrap(err, "bind external restore destination configuration")
		}
	}
	return completeExternalRestoreOrigin(prepared.cfg.DataDir, prepared.disk.ExternalRestoreValidated)
}

func (e *Engine) recoverOpenNamespaceConfiguration(prepared preparedOpenState, snapshot *raftpb.Snapshot) error {
	if e.hasPostSnapshotProtectedAdd(prepared) {
		return nil
	}
	verified, err := recoverableNamespaceSnapshot(prepared, e.fsm, snapshot)
	if err != nil {
		return errors.Wrap(err, "verify recovered namespace configuration")
	}
	return errors.Wrap(recoverNamespaceConfiguration(e.fsm, verified), "recover namespace configuration")
}

func (e *Engine) hasPostSnapshotProtectedAdd(prepared preparedOpenState) bool {
	aware, ok := e.fsm.(raftengine.AppliedConfigurationAware)
	if prepared.cfg.RecoveredAdmission == nil || !ok {
		return false
	}
	base := prepared.disk.LocalSnap.GetMetadata().GetIndex()
	if config := prepared.cfg.receivedConfiguration; config != nil {
		base = config.Index
	}
	return aware.AppliedConfigurationIndex() > base
}

func validateOpenRoster(cfg *OpenConfig) error {
	if p := cfg.ReceivedSnapshotOpen; p != nil && p.Pending() {
		peers, err := p.record.reconcileRoster(*cfg, &p.selected.snapshot)
		if err != nil {
			return err
		}
		cfg.Peers = peers
	}
	return validateConfig(*cfg)
}

func prepareOpenState(cfg OpenConfig) (_ preparedOpenState, retErr error) {
	cfg, persistedPeers, persistedPeersOK, err := normalizeOpenConfig(cfg)
	if err != nil {
		return preparedOpenState{}, err
	}
	if err := validateOpenRoster(&cfg); err != nil {
		return preparedOpenState{}, err
	}

	peers, err := normalizeOpenPeerIdentity(&cfg, persistedPeersOK)
	if err != nil {
		return preparedOpenState{}, err
	}
	if err := configureOpenLearner(&cfg, len(peers)); err != nil {
		return preparedOpenState{}, err
	}
	cleanup, err := prepareAuthenticatedMVCCStartup(cfg)
	if err != nil {
		return preparedOpenState{}, err
	}
	defer func() { retErr = cleanFailedStartupReplay(cleanup, retErr) }()

	disk, err := openDiskState(cfg, peers)
	if err != nil {
		return preparedOpenState{}, err
	}
	if err := verifyPromotedLearnerRestart(cfg, &disk.LocalSnap); err != nil {
		_ = closePersist(disk.Persist)
		return preparedOpenState{}, err
	}
	peers, peersIndex, err := restoreOpenPeerInventory(&cfg, disk, peers, persistedPeers, &persistedPeersOK)
	if err != nil {
		_ = closePersist(disk.Persist)
		return preparedOpenState{}, err
	}
	return preparedOpenState{cfg: cfg, peers: peers, disk: disk, peersIndex: peersIndex,
		recoveredPeers: persistedPeersOK, startupReplayCleanup: cleanup}, nil
}

func normalizeOpenPeerIdentity(cfg *OpenConfig, persistedPeersOK bool) ([]Peer, error) {
	if len(cfg.Peers) == 0 && !persistedPeersOK && !cfg.Bootstrap {
		peers, err := readUnseededWALSnapshotPeers(cfg.DataDir)
		if err != nil {
			return nil, err
		}
		cfg.Peers = peers
	}
	local, peers, err := normalizePeers(cfg.NodeID, cfg.LocalID, cfg.LocalAddress, cfg.Peers, persistedPeersOK, cfg.Bootstrap)
	if err != nil {
		return nil, err
	}
	cfg.NodeID, cfg.LocalID, cfg.LocalAddress = local.NodeID, local.ID, local.Address
	return peers, validateMVCCBootstrapRoutes(*cfg, peers, persistedPeersOK)
}

func restoreOpenPeerInventory(cfg *OpenConfig, disk *diskState, peers []Peer, persisted persistedPeers, found *bool) ([]Peer, uint64, error) {
	peers, err := recoverOpenSnapshotPeers(cfg, disk, peers, &persisted, found)
	if err != nil {
		return nil, 0, err
	}
	index, err := finishOpenPeerState(*cfg, disk, peers, persisted, *found)
	return peers, index, err
}

func recoverOpenSnapshotPeers(cfg *OpenConfig, disk *diskState, peers []Peer,
	persistedPeers *persistedPeers, persistedPeersOK *bool,
) ([]Peer, error) {
	config, snapshotPeers, commit, err := authenticatedReceivedConfiguration(cfg.mvccWALJournal, &disk.LocalSnap)
	if err != nil {
		return nil, err
	}
	if commit != 0 {
		cfg.receivedConfiguration, cfg.receivedCommit = config, commit
		selected, err := selectAuthenticatedSnapshotPeers(cfg, disk, snapshotPeers, persistedPeers)
		if err != nil {
			return nil, err
		}
		if len(selected) != 0 {
			peers = selected
			*persistedPeersOK = true
		}
	}
	if cfg.RecoveredAdmission != nil && cfg.receivedConfiguration != nil {
		return recoverProtectedOpenSnapshotPeers(cfg, disk, peers, persistedPeers, persistedPeersOK)
	}
	if commit == 0 {
		return recoverWALSnapshotPeers(cfg, disk, peers, persistedPeers, persistedPeersOK)
	}
	return peers, nil
}

func selectAuthenticatedSnapshotPeers(cfg *OpenConfig, disk *diskState, peers []Peer, persisted *persistedPeers) ([]Peer, error) {
	if coldStartApplied(disk) < cfg.receivedCommit {
		return nil, errors.New("recovered FSM is behind the selected snapshot generation's applied position")
	}
	index := snapshotIndex(&disk.LocalSnap)
	if config := cfg.receivedConfiguration; config != nil {
		index, peers = config.Index, config.Peers
	}
	if len(peers) == 0 || persisted.Index > index {
		return nil, nil
	}
	if cfg.peerMVCCAuth != nil && cfg.RecoveredAdmission == nil {
		withLocal, err := snapshotPeersWithLocalAddress(cfg, peers)
		if err != nil {
			return nil, err
		}
		peers = withLocal
	}
	persisted.Index, persisted.Peers = index, slices.Clone(peers)
	return peers, nil
}

func recoverProtectedOpenSnapshotPeers(cfg *OpenConfig, disk *diskState, peers []Peer,
	persistedPeers *persistedPeers, persistedPeersOK *bool,
) ([]Peer, error) {
	aware, ok := cfg.StateMachine.(raftengine.AppliedConfigurationAware)
	if !ok {
		return nil, errors.New("protected received configuration lacks an FSM index")
	}
	if final := aware.AppliedConfigurationIndex(); final > cfg.receivedConfiguration.Index {
		recovered, recoveryErr := recoverPostReceiveProtectedLearnerPeers(cfg.StateMachine, disk, cfg.receivedConfiguration, final, *cfg)
		if recoveryErr != nil {
			return nil, errors.Wrap(recoveryErr, "recover protected learner peers after received snapshot")
		}
		if persistedPeers.Index > final || (persistedPeers.Index == final && !sameProtectedPeerInventory(persistedPeers.Peers, recovered)) {
			return nil, errors.New("protected learner peers differ from committed configuration")
		}
		peers = recovered
		persistedPeers.Index, persistedPeers.Peers = final, slices.Clone(peers)
		*persistedPeersOK = true
	}
	return peers, nil
}

func matchesLocalMVCCPeer(auth *MVCCPeerAuthentication, group, node uint64) bool {
	return auth == nil || (auth.group == group && auth.member == node)
}

func finishOpenPeerState(cfg OpenConfig, disk *diskState, peers []Peer, persistedPeers persistedPeers, persistedPeersOK bool) (uint64, error) {
	if err := bindMVCCWALJournal(disk, cfg.mvccWALJournal); err != nil {
		return 0, err
	}
	if cfg.RecoveredAdmission != nil && persistedPeersOK && persistedPeers.Index > disk.LocalSnap.GetMetadata().GetIndex() {
		if err := verifyProtectedLearnerPeerInventory(cfg, disk, persistedPeers); err != nil {
			return 0, err
		}
	}
	if err := validateOpenPeers(disk.LocalSnap, peers, persistedPeers, persistedPeersOK); err != nil {
		return 0, err
	}
	return saveOpenPeerInventory(cfg, disk.LocalSnap, peers, persistedPeers.Index)
}

func saveOpenPeerInventory(cfg OpenConfig, snapshot raftpb.Snapshot, peers []Peer, persistedIndex uint64) (uint64, error) {
	// An inventory ahead of the snapshot already reflects suffrage at its
	// committed WAL index. Stamp suffrage from a snapshot that covers it.
	snapshotIndex := maxAppliedIndex(snapshot)
	if persistedIndex <= snapshotIndex {
		annotatePeerSuffrageInSlice(peers, confStateValue(snapshot.GetMetadata().GetConfState()))
	}
	index := maxUint64(snapshotIndex, persistedIndex)
	return index, savePersistedPeersWithBootstrapSeed(cfg.DataDir, index, peers, cfg.BootstrapSeed)
}

func (e *Engine) prepareStartupTransport(prepared preparedOpenState) error {
	if e.transport != nil {
		// A fresh direct Open can have routes for peers that have yet to
		// join. A recovered roster supersedes that preconfigured inventory.
		if prepared.cfg.factoryTransport || prepared.recoveredPeers {
			if err := e.transport.bindRoster(e.peers); err != nil {
				return err
			}
			e.transport.replaceStartupPeers(prepared.peers)
		}
	} else if prepared.cfg.factoryTransport && (len(prepared.peers) > 1 || e.hasPendingConfChange()) {
		// Open restored the configuration replay fence from the WAL. A
		// pending entry can add a peer before startup publishes the roster.
		e.transport = NewGRPCTransport(prepared.peers)
		e.transport.setStartupIngressBlocked(true)
	}
	return nil
}

func (e *Engine) initTransport(cfg OpenConfig) error {
	if e.storagePipeline != nil {
		e.initPipelineSnapshotFiles()
	}
	if e.transport == nil {
		return nil
	}
	// Transport listeners may already be accepting RPCs when Open is called.
	// Gate inbound delivery on startedCh so messages are not enqueued until the
	// local run loop has completed startup.
	e.transport.setSnapshotRoutesRequired(e.requiresMVCCSnapshotRoutes())
	for id, update := range e.snapshotAddressUpdates {
		if peer, ok := e.peers[id]; ok {
			e.transport.upsertCommittedPeer(peer, max(update.term, update.enrollmentTerm))
		}
	}
	// The ingress gate blocks RPCs before they read payloads or create spools.
	// The handler also waits for the run loop's startup publication.
	e.peerDispatchers = make(map[uint64]*peerQueues, len(e.peers))
	// Size the per-peer dispatch buffer to match the Raft inflight limit so that
	// the channel never drops messages that Raft's flow-control would permit.
	e.perPeerQueueSize = cfg.MaxInflightMsg
	e.dispatcherLanesEnabled = dispatcherLanesEnabledFromEnv()
	e.dispatchStopCh = make(chan struct{})
	if err := e.transport.bindEngine(e, cfg.DataDir); err != nil {
		return err
	}
	e.dispatchCtx, e.dispatchCancel = context.WithCancel(context.Background())
	e.transport.setRedisFenceGCObserver(e.observeRedisFenceGC)
	e.startDispatchWorkers()
	return nil
}

func (t *GRPCTransport) bindEngine(e *Engine, spoolDir string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.prepareEngineBindingLocked(); err != nil {
		return err
	}
	t.plaintextSnapshotOwner = e
	t.ownerDone = e.doneCh
	t.spoolDir = spoolDir
	t.fsmSnapDir = e.fsmSnapDir
	t.prepareFSMWrite = e.prepareFSMSnapshotWriteLocked
	t.syncSnapshotReceiver = e
	if e.storagePipeline != nil {
		files := e.storagePipeline.snapshotFiles
		env := pipelineConfigurationEnvironment{dataDir: e.dataDir, fsmSnapDir: e.fsmSnapDir}
		t.prepareFSMWrite = func(index uint64) error { return files.prepare(env, index) }
		t.syncSnapshotReceiver = nil
	}
	t.protectFSMWrite, t.unprotectFSMWrite = e.protectReceivedFSMSnapshot, e.unprotectReceivedFSMSnapshot
	t.readFSMPayload, t.openFSMPayload = e.readFSMPayloadLocked, e.openFSMPayloadLocked
	t.handler = e.handleTransportMessage
	t.snapshotPreflight = nil
	t.snapshotAppliedIndex, t.handleObsoleteSnapshot = nil, nil
	if e.peerMVCCAuth != nil {
		t.snapshotPreflight = e.preflightTransportSnapshot
		if e.requiresMVCCSnapshotRoutes() {
			t.snapshotAppliedIndex, t.handleObsoleteSnapshot = e.AppliedIndex, e.admitObsoleteMVCCSnapshot
		}
	}
	return nil
}

func (e *Engine) initSnapshotWorker() {
	if e.persist == nil {
		return
	}
	// Local snapshot persistence is only wired for disk-backed engines. When
	// persist is nil the prototype intentionally leaves snapshot workers nil
	// and maybePersistLocalSnapshot becomes a no-op.
	e.snapshotReqCh = make(chan snapshotRequest, defaultSnapshotQueueSize)
	e.snapshotResCh = make(chan snapshotResult, 1)
	e.snapshotStopCh = make(chan struct{})
	e.startSnapshotWorker()
}

func rawNodeAppliedForOpen(storage raftMemoryStorage, applied uint64, cfg OpenConfig) (uint64, error) {
	if applied == 0 {
		return 0, nil
	}
	baseApplied, applied, err := rawNodeAppliedBounds(storage, applied)
	if err != nil {
		return 0, err
	}
	if applied <= baseApplied {
		return applied, nil
	}
	rawApplied := trimRawNodeAppliedForReplay(storage, max(baseApplied, cfg.receivedCommit), applied, cfg)
	if rawApplied > baseApplied {
		if err := replayColdStartVolatileEntries(storage, baseApplied+1, rawApplied+1, cfg); err != nil {
			return 0, err
		}
	}
	return rawApplied, nil
}

func rawNodeAppliedBounds(storage raftMemoryStorage, applied uint64) (uint64, uint64, error) {
	firstIndex, err := storage.FirstIndex()
	if err != nil {
		return 0, 0, errors.WithStack(err)
	}
	baseApplied := uint64(0)
	if firstIndex > 0 {
		baseApplied = firstIndex - 1
	}
	committed := baseApplied
	hardState, _, err := storage.InitialState()
	if err != nil {
		return 0, 0, errors.WithStack(err)
	}
	if !etcdraft.IsEmptyHardState(hardState) && hardState.GetCommit() > committed {
		committed = hardState.GetCommit()
	}
	if applied > committed {
		applied = committed
	}
	return baseApplied, applied, nil
}

func trimRawNodeAppliedForReplay(storage raftMemoryStorage, baseApplied, applied uint64, cfg OpenConfig) uint64 {
	entries, entriesErr := storage.Entries(baseApplied+1, applied+1, math.MaxUint64)
	if entriesErr != nil {
		return applied
	}
	for _, entry := range entries {
		if entry == nil {
			continue
		}
		if coldStartEntryRequiresReplay(entry, cfg) {
			return entry.GetIndex() - 1
		}
	}
	return applied
}

func coldStartEntryRequiresReplay(entry *raftpb.Entry, cfg OpenConfig) bool {
	switch entry.GetType() {
	case raftpb.EntryConfChange, raftpb.EntryConfChangeV2:
		return true
	case raftpb.EntryNormal:
	default:
		return false
	}
	_, _, err := coldStartNormalPayload(entry, cfg)
	return err != nil
}

func replayColdStartVolatileEntries(storage raftMemoryStorage, lo, hi uint64, cfg OpenConfig) error {
	entries, err := storage.Entries(lo, hi, math.MaxUint64)
	if err != nil {
		return errors.WithStack(err)
	}
	for _, entry := range entries {
		if entry == nil || !entryTypeIsNormal(entry) {
			continue
		}
		payload, ok, err := coldStartNormalPayload(entry, cfg)
		if err != nil {
			return err
		}
		if !ok || !coldStartPayloadIsVolatile(payload, cfg) {
			continue
		}
		if response, ok := cfg.StateMachine.Apply(payload).(interface{ HaltApply() error }); ok {
			if err := response.HaltApply(); err != nil {
				return errors.Wrap(err, "recover volatile FSM state from the committed WAL")
			}
		}
	}
	return nil
}

func entryTypeIsNormal(entry *raftpb.Entry) bool {
	return entry.GetType() == raftpb.EntryNormal
}

func coldStartNormalPayload(entry *raftpb.Entry, cfg OpenConfig) ([]byte, bool, error) {
	if len(entry.GetData()) == 0 {
		return nil, false, nil
	}
	_, payload, ok := decodeProposalEnvelope(entry.GetData())
	if !ok {
		return nil, false, nil
	}
	if entry.GetIndex() <= orInertCutover(cfg.RaftCutoverIndex)() {
		return payload, true, nil
	}
	if cfg.RaftCipher == nil {
		return nil, false, errors.Wrap(ErrRaftUnwrapFailed,
			"raftengine/etcd: cold-start entry past raft envelope cutover but no raft cipher wired")
	}
	plain, err := unwrapRaftPayload(cfg.RaftCipher, payload)
	if err != nil {
		return nil, false, err
	}
	return plain, true, nil
}

func coldStartPayloadIsVolatile(payload []byte, cfg OpenConfig) bool {
	classifier, ok := cfg.StateMachine.(raftengine.VolatileEntryClassifier)
	if !ok {
		return false
	}
	return classifier.IsVolatileOnlyPayload(payload)
}

func newRawNode(cfg OpenConfig, storage raftMemoryStorage, applied uint64) (*etcdraft.RawNode, error) {
	return newRawNodeWithStorageMode(cfg, storage, applied, false)
}

func newStorageRawNode(cfg OpenConfig, storage raftMemoryStorage, applied uint64) (*etcdraft.RawNode, error) {
	if err := validatePipelineRecoveredStorage(storage); err != nil {
		return nil, err
	}
	return newRawNodeWithStorageMode(cfg, storage, applied, true)
}

func newRawNodeWithStorageMode(cfg OpenConfig, storage raftMemoryStorage, applied uint64, asynchronous bool) (*etcdraft.RawNode, error) {
	config := &etcdraft.Config{
		ID:                        cfg.NodeID,
		ElectionTick:              cfg.ElectionTick,
		HeartbeatTick:             cfg.HeartbeatTick,
		Storage:                   storage,
		Applied:                   applied,
		MaxSizePerMsg:             cfg.MaxSizePerMsg,
		MaxCommittedSizePerReady:  cfg.MaxSizePerMsg,
		MaxInflightMsgs:           cfg.MaxInflightMsg,
		CheckQuorum:               true,
		PreVote:                   preVoteEnabledFromEnv(),
		ReadOnlyOption:            etcdraft.ReadOnlySafe,
		DisableProposalForwarding: true,
		AsyncStorageWrites:        asynchronous,
	}
	if asynchronous {
		if cfg.asyncSnapshotView != nil {
			config.Storage = cfg.asyncSnapshotView
		}
		// A committed batch has its own bound. Upstream still returns the first
		// entry when it exceeds this target, preserving maximum-size commands.
		// This does NOT bound append Ready work; admission bounds that input.
		config.MaxCommittedSizePerReady = pipelineCommittedBatchBytes
		config.MaxUncommittedEntriesSize = pipelineUncommittedBytes
		config.MaxInflightBytes = pipelineEntryRoom
	} else {
		// Bound a peer's refill while allowing one message to cross the window.
		// Raft requires the window to accommodate the configured message target.
		config.MaxInflightBytes = max(uint64(syncInflightBytes), cfg.MaxSizePerMsg)
	}
	if cfg.receivedConfiguration != nil {
		config.Storage = snapshotConfigurationStorage{Storage: config.Storage, configuration: cfg.receivedConfiguration.State}
	}
	rawNode, err := etcdraft.NewRawNode(config)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return rawNode, nil
}

func waitForOpen(ctx context.Context, engine *Engine, waitForLeader bool) (*Engine, error) {
	if err := waitForOpenSignal(ctx, engine, engine.startedCh); err != nil {
		return nil, err
	}
	if !waitForLeader || !engine.shouldCampaignSingleNode() {
		return engine, nil
	}
	if err := waitForOpenSignal(ctx, engine, engine.leaderReady); err != nil {
		return nil, err
	}
	return engine, nil
}

// ReadinessObservedAt advances only after the Raft loop publishes current status.
// A blocked WAL write or FSM Apply cannot refresh this independent monotonic signal.
func (e *Engine) ReadinessObservedAt() monoclock.Instant {
	if e == nil {
		return monoclock.Instant{}
	}
	return monoclock.FromNanos(e.statusObservedMonoNs.Load())
}

// ReadinessState is safe to query while the synchronous FSM restore is blocked.
func (e *Engine) ReadinessState() raftengine.ReadinessState {
	if e == nil {
		return raftengine.ReadinessState{Stopped: true}
	}
	state := raftengine.ReadinessState{
		Restoring: e.snapshotRestoring.Load() || e.snapshotTransition.Load() || e.awaitingMVCCLearner.Load() != nil,
		Failed:    e.readinessFailed.Load(), Stopped: e.isClosing(),
	}
	select {
	case <-e.startedCh:
		state.Started = true
	default:
	}
	select {
	case <-e.doneCh:
		state.Stopped = true
	default:
	}
	return state
}

// ReadFenceGeneration changes whenever a received snapshot can replace the
// current FSM view. A lease reader must validate it after reading local state.
func (e *Engine) ReadFenceGeneration() uint64 {
	if e == nil {
		return 0
	}
	return e.readFenceGeneration.Load()
}

func (e *Engine) WaitStarted(ctx context.Context) error {
	if e == nil {
		return errors.WithStack(errNilEngine)
	}
	return waitForEngineSignal(ctx, e, e.startedCh, false)
}

func waitForOpenSignal(ctx context.Context, engine *Engine, ready <-chan struct{}) error {
	return waitForEngineSignal(ctx, engine, ready, true)
}

func waitForEngineSignal(ctx context.Context, engine *Engine, ready <-chan struct{}, closeOnCancel bool) error {
	select {
	case <-ctx.Done():
		if closeOnCancel {
			if closeErr := engine.Close(); engine.snapshotShutdownError() != nil {
				return errors.Join(errors.WithStack(ctx.Err()), closeErr)
			}
		}
		return errors.WithStack(ctx.Err())
	case <-ready:
		return nil
	case <-engine.doneCh:
		if err := engine.currentError(); err != nil {
			return err
		}
		return errors.WithStack(errClosed)
	}
}

func (e *Engine) Close() error {
	if e == nil {
		return nil
	}
	e.requestShutdown()
	<-e.doneCh
	if err := e.currentError(); err != nil && (e.snapshotShutdownError() != nil || !errors.Is(err, errClosed)) {
		return err
	}
	return nil
}

func (e *Engine) Done() <-chan struct{} {
	if e == nil {
		done := make(chan struct{})
		close(done)
		return done
	}
	return e.doneCh
}

func (e *Engine) Err() error {
	if e == nil {
		return nil
	}
	return e.currentError()
}

func (e *Engine) Propose(ctx context.Context, data []byte) (*raftengine.ProposalResult, error) {
	return e.propose(ctx, 0, data)
}

func (e *Engine) ProposeIfTerm(ctx context.Context, term uint64, data []byte) (*raftengine.ProposalResult, error) {
	if term == 0 {
		return nil, raftengine.ErrStaleAdmissionTerm
	}
	return e.propose(ctx, term, data)
}

// ProposeAdmin drives a control-plane proposal that must remain
// admissible across the §7.1 quiescence barrier — currently the
// EnableRaftEnvelope cutover entry and ConfChange-time
// RegisterEncryptionWriter proposals (see raftengine.Proposer's
// contract for the full exempt set).
//
// The barrier exemption is the SOLE divergence from Propose: a
// higher-layer wrap (kv.dynamicWrappedProposer) applies its wrap closure
// to both methods identically, so admin entries landing above the
// raft-envelope cutover still carry the AEAD envelope the §6.3
// strict-`>` apply hook expects. Only the cutover marker itself is
// cleartext, and it bypasses the wrap layer at the call site
// (raw engine reference), not at the method level.
//
// In the current build ProposeAdmin is operationally identical to
// Propose; Stage 6E-2d adds the barrier check on Propose only.
// The two methods are kept distinct from the outset so the
// migration of call sites (this PR) lands ahead of the behaviour
// change (6E-2d) — calling Propose from an exempt site today is
// silently wrong tomorrow.
func (e *Engine) ProposeAdmin(ctx context.Context, data []byte) (*raftengine.ProposalResult, error) {
	return e.propose(ctx, 0, data)
}

func (e *Engine) propose(ctx context.Context, term uint64, data []byte) (*raftengine.ProposalResult, error) {
	return e.proposeWithTermAndTTLInlineCut(ctx, term, data, nil)
}

func (e *Engine) proposeWithTTLInlineCut(ctx context.Context, data []byte, cut *ttlInlineProposalCut) (*raftengine.ProposalResult, error) {
	return e.proposeWithTermAndTTLInlineCut(ctx, 0, data, cut)
}

func (e *Engine) proposeWithTermAndTTLInlineCut(ctx context.Context, term uint64, data []byte, cut *ttlInlineProposalCut) (*raftengine.ProposalResult, error) {
	if err := contextErr(ctx); err != nil {
		return nil, err
	}
	if e == nil {
		return nil, errors.WithStack(errNilEngine)
	}
	permit, err := e.reserveProposalPayload(uint64(len(data)))
	if err != nil {
		return nil, err
	}
	defer permit.Release()

	req, err := e.ownedNativeProposal(ctx, data)
	if err != nil {
		return nil, err
	}
	req.expectedTerm = term
	req.ttlInlineCut = cut

	select {
	case <-ctx.Done():
		return nil, errors.WithStack(ctx.Err())
	case <-e.doneCh:
		return nil, e.currentErrorOrClosed()
	case e.proposeCh <- req:
	}
	req.releaseInput()

	select {
	case <-ctx.Done():
		e.cancelPendingProposal(req.id)
		return nil, errors.WithStack(ctx.Err())
	case res := <-req.done:
		return e.nativeProposalResult(req.ctx, res)
	}
}

func (e *Engine) State() raftengine.State {
	if e == nil {
		return raftengine.StateUnknown
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.status.State
}

func (e *Engine) Leader() raftengine.LeaderInfo {
	if e == nil {
		return raftengine.LeaderInfo{}
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.status.Leader
}

func (e *Engine) VerifyLeader(ctx context.Context) error {
	_, err := e.submitRead(ctx, false)
	return err
}

func (e *Engine) CheckServing(ctx context.Context) error {
	if err := contextErr(ctx); err != nil {
		return err
	}
	if e == nil {
		return errors.WithStack(errNilEngine)
	}
	if e.State() != raftengine.StateLeader {
		return errors.WithStack(errNotLeader)
	}
	return nil
}

func (e *Engine) LinearizableRead(ctx context.Context) (uint64, error) {
	return e.submitRead(ctx, true)
}

// RecoveryLinearizableRead is an additive Recovery-only applied barrier. The
// native guard must validate the caller's original private Recovery H, even
// when the actual node is a follower. It never admits follower business reads.
func (e *Engine) RecoveryLinearizableRead(ctx context.Context) (uint64, error) {
	if e == nil || e.nativeAdmission == nil {
		return 0, errors.WithStack(raftengine.ErrNativeAdmissionDenied)
	}
	return e.submitReadRequest(ctx, true, true)
}

// LeaseDuration disables cached read fences for every native engine consumer.
func (*Engine) LeaseDuration() time.Duration { return 0 }

// AppliedIndex returns the local FSM's applied index. A linearizable reader
// must first confirm its read index with the quorum and wait for local apply.
func (e *Engine) AppliedIndex() uint64 {
	if e == nil {
		return 0
	}
	return e.appliedIndex.Load()
}

func (e *Engine) MVCCHistoryReplica() uint64 { return e.nodeID }

// LastQuorumAck cannot certify a read. Even a current-term voter response
// can arrive after a successor has committed a write.
func (*Engine) LastQuorumAck() monoclock.Instant { return monoclock.Zero }

// DispatchDropCount returns the total number of outbound raft messages
// dropped before hitting the transport because the per-peer normal or
// heartbeat channel was full. Monotonic across the life of the engine.
// Surfaced to Prometheus via the monitoring package so the hot-path
// dashboard can graph stepCh saturation alongside LinearizableRead
// rate (see the "Hot Path" row in monitoring/grafana/dashboards/elastickv-redis-summary.json).
func (e *Engine) DispatchDropCount() uint64 {
	if e == nil {
		return 0
	}
	return e.dispatchDropCount.Load()
}

// DispatchErrorCount returns the total number of outbound raft
// dispatches that reached the transport but failed (network errors,
// remote shutdown, etc.). Monotonic across the life of the engine.
func (e *Engine) DispatchErrorCount() uint64 {
	if e == nil {
		return 0
	}
	return e.dispatchErrorCount.Load()
}

// SendStreamOpenCount returns successful outbound SendStream opens, including
// reconnects. The transport counters are monotonic for the engine lifetime.
func (e *Engine) SendStreamOpenCount() uint64 {
	if e == nil || e.transport == nil {
		return 0
	}
	return e.transport.Stats().SendStreamOpens
}

// SendStreamReconnectCount returns successful SendStream opens for peer
// addresses that had previously held a stream.
func (e *Engine) SendStreamReconnectCount() uint64 {
	if e == nil || e.transport == nil {
		return 0
	}
	return e.transport.Stats().SendStreamReconnects
}

// SendStreamMessageCount returns regular Raft messages accepted by gRPC's
// SendStream send path.
func (e *Engine) SendStreamMessageCount() uint64 {
	if e == nil || e.transport == nil {
		return 0
	}
	return e.transport.Stats().SendStreamMessages
}

// SnapshotStreamSendCount returns snapshot streams acknowledged by peers.
func (e *Engine) SnapshotStreamSendCount() uint64 {
	if e == nil || e.transport == nil {
		return 0
	}
	return e.transport.Stats().SnapshotStreamSends
}

// SnapshotPayloadByteCount returns payload bytes in acknowledged snapshot
// streams.
func (e *Engine) SnapshotPayloadByteCount() uint64 {
	if e == nil || e.transport == nil {
		return 0
	}
	return e.transport.Stats().SnapshotPayloadBytes
}

// DispatchErrorCountsByCode returns a snapshot of dispatch-error
// counts keyed by grpc status code ("Unavailable",
// "DeadlineExceeded", "ResourceExhausted", ...). Sum of values
// equals DispatchErrorCount(). A separate breakdown is needed to
// tell whether failures are peer-down (Unavailable), leader under
// load (DeadlineExceeded), or flow-control (ResourceExhausted).
// Returns an empty map when e is nil. Safe for concurrent callers;
// the returned map is a copy.
func (e *Engine) DispatchErrorCountsByCode() map[string]uint64 {
	if e == nil {
		return map[string]uint64{}
	}
	e.dispatchErrorByCodeMu.Lock()
	defer e.dispatchErrorByCodeMu.Unlock()
	if len(e.dispatchErrorByCode) == 0 {
		return map[string]uint64{}
	}
	out := make(map[string]uint64, len(e.dispatchErrorByCode))
	for k, v := range e.dispatchErrorByCode {
		out[k] = v
	}
	return out
}

// recordDispatchErrorCode atomically increments both the aggregate
// dispatchErrorCount and the per-code bucket. code should be the
// grpc status code string from the error; callers that cannot
// extract one pass "Unknown".
func (e *Engine) recordDispatchErrorCode(code string) uint64 {
	count := e.dispatchErrorCount.Add(1)
	e.dispatchErrorByCodeMu.Lock()
	if e.dispatchErrorByCode == nil {
		e.dispatchErrorByCode = map[string]uint64{}
	}
	e.dispatchErrorByCode[code]++
	e.dispatchErrorByCodeMu.Unlock()
	return count
}

// StepQueueFullCount returns the total number of inbound raft messages
// that found the selected inbound step queue at capacity. Blocking inbound
// message classes wait for space after incrementing this counter; best-effort
// classes still return errStepQueueFull. A spike indicates the local raft loop
// is starved, usually by something blocking the apply path such as the
// pre-#560 rawKeyTypeAt seek storm.
func (e *Engine) StepQueueFullCount() uint64 {
	if e == nil {
		return 0
	}
	return e.stepQueueFullCount.Load()
}

// RegisterLeaderLossCallback registers fn to fire every time the local
// node's Raft state transitions out of leader (CheckQuorum step-down,
// graceful transfer completion, partition-induced demotion) and also
// on shutdown() while the node was still leader. Callbacks are NOT
// fired at the moment a transfer starts (LeadTransferee != 0); they
// only fire once the transfer completes and state flips to follower.
// Coordinators use this to discard a leader-owned timestamp window.
//
// Callbacks run synchronously from refreshStatus / shutdown / fail
// and MUST be non-blocking (each should be a fast, lock-free
// invalidation). A panic inside a callback is contained and logged
// so a bug in one holder cannot crash the engine or break other
// callbacks.
//
// The returned deregister function removes this specific registration
// and is safe to call multiple times. Long-lived callers (coordinators
// whose lifetime matches the engine's) may ignore it; shorter-lived
// callers MUST invoke it to avoid accumulating dead callbacks in the
// engine's slice.
func (e *Engine) RegisterLeaderLossCallback(fn func()) (deregister func()) {
	if e == nil || fn == nil {
		return func() {}
	}
	return registerLeaderCallback(&e.leaderLossCbsMu, &e.leaderLossCbs, fn)
}

// leaderLossSlot pairs a registered callback with an id-only sentinel
// pointer so deregister can distinguish identical fn values. Aliased
// to leaderCallbackSlot so the leader-loss and leader-acquired slices
// share the same in-memory shape — the register / fire helpers are
// generic over this single slot type.
type leaderLossSlot = leaderCallbackSlot

// fireLeaderLossCallbacks invokes all registered callbacks
// synchronously. The registered-callback contract requires each fn
// to be non-blocking (a lock-free lease-invalidate flag flip), so
// inline execution is safe and avoids spawning an unbounded number
// of goroutines per leader-loss event when many shards / coordinators
// are registered.
//
// A panicking callback is still contained (see
// invokeLeaderLossCallback) so a bug in one holder cannot break
// subsequent callbacks or crash the process.
func (e *Engine) fireLeaderLossCallbacks() {
	for _, fn := range gatherLeaderCallbacks(&e.leaderLossCbsMu, &e.leaderLossCbs) {
		e.invokeLeaderLossCallback(fn)
	}
}

// leaderCallbackSlot is the shared on-disk shape for leader-loss
// and leader-acquired callback registrations. The id pointer is a
// per-registration sentinel so deregister can target THIS specific
// entry even when the same fn is registered multiple times.
type leaderCallbackSlot struct {
	id *struct{ fn func() }
	fn func()
}

// registerLeaderCallback installs fn into the (mu, cbs) callback
// slice and returns a deregister closure. Shared by leader-loss
// and leader-acquired registration so the slot-management /
// dangling-reference / sync.Once-deregister logic lives in one
// place. The two callback families differ only in which (mu, slice)
// pair they target — the firing semantics, the sentinel-pointer
// disambiguation, and the GC-safe slice truncation are identical.
func registerLeaderCallback(mu *sync.Mutex, cbs *[]leaderCallbackSlot, fn func()) (deregister func()) {
	// Allocate a unique sentinel pointer so the deregister closure
	// can identify THIS specific registration even if the same fn
	// is registered multiple times.
	slot := &struct{ fn func() }{fn: fn}
	mu.Lock()
	*cbs = append(*cbs, leaderCallbackSlot{id: slot, fn: fn})
	mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			mu.Lock()
			defer mu.Unlock()
			for i, c := range *cbs {
				if c.id != slot {
					continue
				}
				// Remove without leaving a dangling reference at
				// the tail of the underlying array. The removed
				// slot's fn typically captures a *Coordinate; a
				// plain `append(cbs[:i], cbs[i+1:]...)` would keep
				// the old backing cell alive and prevent GC of the
				// associated Coordinate until the engine itself is
				// dropped.
				last := len(*cbs) - 1
				copy((*cbs)[i:], (*cbs)[i+1:])
				(*cbs)[last] = leaderCallbackSlot{}
				*cbs = (*cbs)[:last]
				return
			}
		})
	}
}

// gatherLeaderCallbacks copies the live fn list out from under the
// mutex so callers can fire them without holding the lock.
// Mirrors the snapshot-then-fire pattern used by the per-callback
// invoke helpers.
//
// Takes a *pointer* to the slice (not the slice itself) so the
// header (pointer, length, capacity) is read INSIDE the locked
// section. Passing the slice by value would dereference the
// header at the call site — i.e. before mu.Lock() — racing with
// any concurrent registerLeaderCallback. The pointer parameter
// closes that race (codex P1 / gemini high on PR #723).
func gatherLeaderCallbacks(mu *sync.Mutex, cbs *[]leaderCallbackSlot) []func() {
	mu.Lock()
	defer mu.Unlock()
	out := make([]func(), len(*cbs))
	for i, c := range *cbs {
		out[i] = c.fn
	}
	return out
}

// RegisterLeaderAcquiredCallback registers fn to fire every time
// the local node's Raft state transitions INTO leader (initial
// election win, re-election after partition heal, leadership
// transfer target completion). Callbacks fire on the
// previous!=Leader → status==Leader edge in refreshStatus, after
// e.isLeader has been published, so a callback that reads
// engine.State() observes StateLeader.
//
// Use case: per-shard policy that needs to audit a freshly-acquired
// leadership ("am I still allowed to be leader of this group?").
// SQS HT-FIFO leadership-refusal (§8 of the split-queue FIFO
// design) hangs off this hook to TransferLeadership when the
// binary lacks the htfifo capability but a partitioned queue is
// mapped to this Raft group.
//
// Callbacks run synchronously from refreshStatus and MUST be
// non-blocking — same contract as RegisterLeaderLossCallback. A
// callback wanting to do real work (e.g. enumerate the catalog,
// call TransferLeadership) MUST offload to a goroutine.
//
// A panic inside a callback is contained and logged so a bug in
// one holder cannot crash the engine or break other callbacks.
//
// The returned deregister function removes this specific
// registration and is safe to call multiple times.
func (e *Engine) RegisterLeaderAcquiredCallback(fn func()) (deregister func()) {
	if e == nil || fn == nil {
		return func() {}
	}
	return registerLeaderCallback(&e.leaderAcquiredCbsMu, &e.leaderAcquiredCbs, fn)
}

// leaderAcquiredSlot is the leader-acquired companion to
// leaderLossSlot — both alias the shared leaderCallbackSlot so a
// single set of register / fire helpers serves both transitions.
type leaderAcquiredSlot = leaderCallbackSlot

// fireLeaderAcquiredCallbacks invokes all registered callbacks
// synchronously. Same panic-containment + non-blocking contract
// as fireLeaderLossCallbacks.
func (e *Engine) fireLeaderAcquiredCallbacks() {
	for _, fn := range gatherLeaderCallbacks(&e.leaderAcquiredCbsMu, &e.leaderAcquiredCbs) {
		e.invokeLeaderAcquiredCallback(fn)
	}
}

func (e *Engine) invokeLeaderAcquiredCallback(fn func()) {
	defer func() {
		if r := recover(); r != nil {
			// Mirror the leader-loss panic log shape so operator
			// triage of either family produces the same fields.
			// Without node identity and the stack, an SQS
			// leadership-refusal hook panicking in production
			// would leave only the recovered value to grep on
			// (gemini medium / claude finding 1 on PR #723).
			if logger := slog.Default(); logger.Enabled(context.Background(), slog.LevelError) {
				logger.Error("etcd raft engine: leader-acquired callback panicked",
					slog.String("node_id", e.localID),
					slog.Uint64("raft_node_id", e.nodeID),
					slog.Any("panic", r),
					slog.String("stack", string(debug.Stack())),
				)
			}
		}
	}()
	fn()
}

func (e *Engine) invokeLeaderLossCallback(fn func()) {
	defer func() {
		if r := recover(); r != nil {
			// Keep notifying the remaining listeners after a callback panics.
			if logger := slog.Default(); logger.Enabled(context.Background(), slog.LevelError) {
				logger.Error("etcd raft engine: leader-loss callback panicked",
					slog.String("node_id", e.localID),
					slog.Uint64("raft_node_id", e.nodeID),
					slog.Any("panic", r),
					slog.String("stack", string(debug.Stack())),
				)
			}
		}
	}()
	fn()
}

func (e *Engine) submitRead(ctx context.Context, waitApplied bool) (uint64, error) {
	return e.submitReadRequest(ctx, waitApplied, false)
}

func (e *Engine) submitReadRequest(ctx context.Context, waitApplied, recovery bool) (uint64, error) {
	if err := contextErr(ctx); err != nil {
		return 0, err
	}
	if e == nil {
		return 0, errors.WithStack(errNilEngine)
	}
	req := readRequest{
		recovery:    recovery,
		ctx:         ctx,
		id:          e.nextID(),
		done:        make(chan readResult, 1),
		waitApplied: waitApplied,
	}

	select {
	case <-ctx.Done():
		return 0, errors.WithStack(ctx.Err())
	case <-e.doneCh:
		return 0, e.currentErrorOrClosed()
	case e.readCh <- req:
	}

	select {
	case <-ctx.Done():
		e.cancelPendingRead(req.id)
		return 0, errors.WithStack(ctx.Err())
	case res := <-req.done:
		if res.err != nil {
			return 0, res.err
		}
		if err := e.validateNativeResult(ctx); err != nil {
			return 0, err
		}
		return res.index, nil
	}
}

func (e *Engine) Status() raftengine.Status {
	if e == nil {
		return raftengine.Status{State: raftengine.StateUnknown}
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	status := e.status
	status.PerPeer = maps.Clone(status.PerPeer)
	return status
}

func (e *Engine) Configuration(ctx context.Context) (raftengine.Configuration, error) {
	if err := contextErr(ctx); err != nil {
		return raftengine.Configuration{}, err
	}
	if e == nil {
		return raftengine.Configuration{}, errors.WithStack(errNilEngine)
	}
	return e.currentConfiguration(), nil
}

func (e *Engine) AddVoter(ctx context.Context, id string, address string, prevIndex uint64) (uint64, error) {
	if e.UsesProtectedMembership() {
		return 0, errors.WithStack(raftengine.ErrNativeAdmissionDenied)
	}
	peer, err := e.resolveMembershipPeer(id, address)
	if err != nil {
		return 0, err
	}
	result, err := e.submitAdminEx(ctx, adminRequest{
		action: adminActionAddVoter, peer: peer, prevIndex: prevIndex, addressSet: address != "",
	})
	if err != nil {
		return 0, err
	}
	return result.index, nil
}

// AddLearner attaches a non-voting replica. The learner is added via
// V1 ConfChangeAddLearnerNode and starts receiving log entries
// immediately, but does not contribute to the voter quorum until
// promoted with PromoteLearner.
func (e *Engine) AddLearner(ctx context.Context, id string, address string, prevIndex uint64) (uint64, error) {
	if e.UsesProtectedMembership() {
		return e.addProtectedLearner(ctx, id, address, prevIndex)
	}
	peer, err := e.resolveMembershipPeer(id, address)
	if err != nil {
		return 0, err
	}
	result, err := e.submitAdminEx(ctx, adminRequest{
		action: adminActionAddLearner, peer: peer, prevIndex: prevIndex, addressSet: address != "",
	})
	if err != nil {
		return 0, err
	}
	return result.index, nil
}

// PromoteLearner requires a fresh observation of the learner's applied index
// and rechecks the same term/configuration and native match before proposing.
func (e *Engine) PromoteLearner(ctx context.Context, id string, prevIndex uint64, minAppliedIndex uint64, skipMinAppliedCheck bool) (uint64, error) {
	if e.UsesProtectedMembership() {
		return 0, errors.WithStack(raftengine.ErrNativeAdmissionDenied)
	}
	if id == "" {
		return 0, errors.WithStack(errPeerIDRequired)
	}
	if minAppliedIndex == 0 && !skipMinAppliedCheck {
		return 0, errors.WithStack(errPromoteLearnerMinAppliedZero)
	}
	observation, err := e.observeLearnerForPromotion(ctx, id, prevIndex, minAppliedIndex)
	if err != nil {
		return 0, err
	}
	result, err := e.submitAdminEx(ctx, adminRequest{
		action:          adminActionPromoteLearner,
		peer:            observation.peer,
		prevIndex:       observation.configuration,
		minAppliedIndex: observation.requiredIndex,
		promotionTerm:   observation.term,
	})
	if err != nil {
		return 0, err
	}
	return result.index, nil
}

func (e *Engine) RemoveServer(ctx context.Context, id string, prevIndex uint64) (uint64, error) {
	if e.UsesProtectedMembership() {
		return 0, errors.WithStack(raftengine.ErrNativeAdmissionDenied)
	}
	result, err := e.submitAdmin(ctx, adminActionRemoveServer, Peer{ID: id}, prevIndex)
	if err != nil {
		return 0, err
	}
	return result.index, nil
}

func (e *Engine) TransferLeadership(ctx context.Context) error {
	result, err := e.submitAdmin(ctx, adminActionTransferLeadership, Peer{}, 0)
	if err != nil {
		return err
	}
	return e.waitForLeadershipTransfer(ctx, result.peer)
}

func (e *Engine) TransferLeadershipToServer(ctx context.Context, id string, address string) error {
	result, err := e.submitAdmin(ctx, adminActionTransferLeadership, Peer{ID: id, Address: address}, 0)
	if err != nil {
		return err
	}
	return e.waitForLeadershipTransfer(ctx, result.peer)
}

func (e *Engine) TransferLeadershipToServerIfEligible(ctx context.Context, candidates []raftengine.TransferTarget, maxLag uint64) error {
	peers := make([]Peer, 0, len(candidates))
	for _, candidate := range candidates {
		peers = append(peers, Peer{ID: candidate.ID, Address: candidate.Address})
	}
	result, err := e.submitAdminEx(ctx, adminRequest{
		action:             adminActionTransferLeadership,
		transferCandidates: peers,
		transferGated:      true,
		transferMaxLag:     maxLag,
	})
	if err != nil {
		return err
	}
	return e.waitForLeadershipTransfer(ctx, result.peer)
}

func (e *Engine) submitAdmin(ctx context.Context, action adminAction, peer Peer, prevIndex uint64) (adminResult, error) {
	return e.submitAdminEx(ctx, adminRequest{
		action:    action,
		peer:      peer,
		prevIndex: prevIndex,
	})
}

// submitAdminEx is the underlying admin submit path. The caller
// populates action, peer, prevIndex, and (for PromoteLearner)
// minAppliedIndex; ctx, id, and done are filled in here so the
// request integrates with the engine event loop the same way the
// existing AddVoter / RemoveServer paths do.
func (e *Engine) submitAdminEx(ctx context.Context, req adminRequest) (adminResult, error) {
	if err := contextErr(ctx); err != nil {
		return adminResult{}, err
	}
	if e == nil {
		return adminResult{}, errors.WithStack(errNilEngine)
	}
	req.ctx = ctx
	req.id = e.nextID()
	req.done = make(chan adminResult, 1)
	confirmation, err := e.prepareSnapshotRouteAdmission(ctx, req)
	if err != nil {
		return adminResult{}, err
	}
	req.snapshotRoutes = confirmation

	select {
	case <-ctx.Done():
		return adminResult{}, errors.WithStack(ctx.Err())
	case <-e.doneCh:
		return adminResult{}, e.currentErrorOrClosed()
	case e.adminCh <- req:
	}

	select {
	case <-ctx.Done():
		e.cancelPendingConfig(req.id)
		return adminResult{}, errors.WithStack(ctx.Err())
	case res := <-req.done:
		return e.finishAdminRequest(ctx, req, res)
	}
}

func (e *Engine) finishAdminRequest(ctx context.Context, req adminRequest, res adminResult) (adminResult, error) {
	if res.err != nil {
		return adminResult{}, res.err
	}
	if req.protectedLearner == nil {
		if err := e.validateNativeResult(ctx); err != nil {
			return adminResult{}, err
		}
	}
	return res, nil
}

func (e *Engine) waitForLeadershipTransfer(ctx context.Context, target Peer) error {
	if target.NodeID == 0 {
		return errors.WithStack(errLeadershipTransferTarget)
	}
	ticker := time.NewTicker(defaultAdminPollInterval)
	defer ticker.Stop()

	// etcd/raft sets leadTransferee synchronously inside TransferLeader, so by
	// the time we observe the first Status snapshot after submitting the admin
	// request it should be non-zero. If we then observe it drop back to zero
	// while we are still leader, raft aborted the transfer (electionTimeout
	// elapsed) — surface that as an error instead of polling indefinitely.
	sawTransferPending := false
	for {
		done, err := e.checkLeadershipTransfer(ctx, target, &sawTransferPending)
		if err != nil {
			return err
		}
		if done {
			return e.validateNativeResult(ctx)
		}
		select {
		case <-ctx.Done():
			return errors.WithStack(ctx.Err())
		case <-e.doneCh:
			return e.currentErrorOrClosed()
		case <-ticker.C:
		}
	}
}

// checkLeadershipTransfer returns (done, err). done==true means the transfer
// succeeded; a non-nil error indicates either context cancellation or that
// raft aborted the transfer.
func (e *Engine) checkLeadershipTransfer(ctx context.Context, target Peer, sawPending *bool) (bool, error) {
	if err := contextErr(ctx); err != nil {
		return false, err
	}
	status := e.Status()
	if status.State != raftengine.StateLeader {
		if status.Leader.ID == target.ID {
			return true, nil
		}
		// We stepped down but a different node is leader — transfer landed on
		// the wrong peer (e.g., target lost election and another peer won).
		// Treat as aborted so the caller doesn't spin until its deadline.
		if status.Leader.ID != "" {
			return false, errors.WithStack(errLeadershipTransferAborted)
		}
		// No known leader yet; keep polling until one is elected.
		return false, nil
	}
	// Match the transferee against the specific target to avoid tracking a
	// stale or unrelated transfer that was initiated by a different caller.
	if status.LeadTransferee == target.NodeID {
		*sawPending = true
		return false, nil
	}
	if *sawPending {
		return false, errors.WithStack(errLeadershipTransferAborted)
	}
	return false, nil
}

func (e *Engine) run() {
	defer close(e.doneCh)
	defer func() {
		if e.baselineStartupGuard != nil {
			_ = e.baselineStartupGuard.Close()
		}
	}()
	defer closeStartupReplay(e.startupReplayCleanup)
	if e.storagePipeline != nil {
		e.runStoragePipeline()
		return
	}

	ticker := time.NewTicker(e.tickInterval)
	defer ticker.Stop()

	if err := e.startSynchronousOwner(); err != nil {
		if errors.Is(err, errClosed) {
			e.shutdown()
			return
		}
		e.fail(err)
		return
	}
	e.runSyncEvents(ticker.C)
}

func (e *Engine) runSyncEvents(tick <-chan time.Time) {
	for {
		if err := e.drainReady(); err != nil {
			e.fail(err)
			return
		}
		// MsgSnap can advance the commit without producing a Ready snapshot.
		// Hold the fence until all Ready work it produced has been processed.
		if e.snapshotTransition.Swap(false) {
			e.resolveReadyReads()
		}

		ok, err := e.handleEvent(tick)
		if err != nil {
			e.fail(err)
			return
		}
		if e.isClosing() && e.currentError() != nil {
			// A fatal Step has already joined workers and closed persistence.
			return
		}
		if !ok {
			e.shutdown()
			return
		}
	}
}

func (e *Engine) startSynchronousOwner() error {
	if err := e.replaySynchronousStartup(); err != nil {
		return err
	}
	if err := e.validateMVCCSnapshotRouteStartup(); err != nil {
		return err
	}
	if err := e.campaignSingleNodeOnStartup(); err != nil {
		return err
	}
	if err := e.persistStartupAppliedIndex(); err != nil {
		return err
	}
	if err := e.finishStartupRecovery(); err != nil {
		return err
	}
	if e.startupAdmissionReplay {
		if e.rawNode.BasicStatus().Applied < e.applied || e.nativeConfigurationIndex != e.currentConfigIndex() {
			return errors.New("protected startup replay did not reach the committed configuration")
		}
		e.startupAdmissionReplay = false
	}
	if err := e.reconcileIdentityAdmission(); err != nil {
		return err
	}
	e.markStarted()
	// The campaign may have made a checkpoint due while local recovery
	// suppressed captures. An idle single-member group may see no new Ready.
	return e.maybePersistLocalSnapshot()
}

func (e *Engine) replaySynchronousStartup() error {
	if err := e.drainReady(); err != nil {
		return err
	}
	if needsPreCampaignRecovery(e.fsm) {
		if err := e.persistStartupAppliedIndex(); err != nil {
			return err
		}
		if err := completeStartupRecovery(e.persist, e.fsm, e.dataDir, e.applied); err != nil {
			return err
		}
		if err := finishStartupReplayPublication(e.fsm, e.dataDir, e.startupReplayPeers); err != nil {
			return err
		}
		e.finishStartupReplayPeers()
	}
	return nil
}

func (e *Engine) campaignSingleNodeOnStartup() error {
	if e.State() == raftengine.StateLeader || !e.shouldCampaignSingleNode() {
		return nil
	}
	if err := e.withNative(context.Background(), nil, e.rawNode.Campaign); err != nil {
		return errors.WithStack(err)
	}
	return e.drainReady()
}

func (e *Engine) handleEvent(tick <-chan time.Time) (bool, error) {
	if e.isClosing() {
		return false, nil
	}

	if e.tryHandlePriorityStep() {
		return true, nil
	}
	if e.pendingProtectedBatchEvent != nil {
		return e.handlePendingProtectedBatchEvent(tick)
	}
	if e.pendingProtectedStep != nil {
		request := *e.pendingProtectedStep
		e.pendingProtectedStep = nil
		e.handleProtectedAppendQueue(request, tick)
		return true, nil
	}

	return e.handleBlockingEvent(tick)
}

func (e *Engine) isClosing() bool {
	select {
	case <-e.closeCh:
		return true
	default:
		return false
	}
}

// Each case is an independent event-loop input; keeping the select together
// preserves cancellation and readiness ordering across legacy/protected lanes.
func (e *Engine) handleBlockingEvent(tick <-chan time.Time) (bool, error) { //nolint:cyclop
	select {
	case <-e.closeCh:
		return false, nil
	case <-tick:
		if err := e.withNative(context.Background(), nil, func() error { e.rawNode.Tick(); return nil }); err != nil {
			return false, err
		}
	case req := <-e.proposeCh:
		e.handleProposalTurn(req, tick)
	case req := <-e.readCh:
		e.handleReadQueueWithTick(req, tick)
	case req := <-e.adminCh:
		e.handleAdmin(req)
	case msg := <-e.priorityStepCh:
		e.handleStep(msg)
	case request := <-e.protectedPriorityStepCh:
		e.handleProtectedStep(request)
	case request := <-e.protectedStepCh:
		e.handleProtectedAppendQueue(request, tick)
	case msg := <-e.stepCh:
		e.handleStep(msg)
	case report := <-e.dispatchReportCh:
		e.handleDispatchReport(report)
	case result := <-e.snapshotResCh:
		return e.handleSnapshotResultEvent(result)
	}
	return true, nil
}

func (e *Engine) handleSnapshotResultEvent(result snapshotResult) (bool, error) {
	if err := e.handleSnapshotResult(result); err != nil {
		return false, err
	}
	return true, nil
}

func (e *Engine) tryHandlePriorityStep() bool {
	if e.priorityStepBurst >= priorityStepBurstLimit {
		e.priorityStepBurst = 0
		return false
	}
	select {
	case request := <-e.protectedPriorityStepCh:
		e.priorityStepBurst++
		e.handleProtectedStep(request)
		return true
	default:
	}
	msg, ok := e.tryReceivePriorityStep()
	if !ok {
		e.priorityStepBurst = 0
		return false
	}
	e.priorityStepBurst++
	e.handleStep(msg)
	return true
}

func (e *Engine) tryReceivePriorityStep() (raftpb.Message, bool) {
	select {
	case msg := <-e.priorityStepCh:
		return msg, true
	default:
		return raftpb.Message{}, false
	}
}

// dispatchReport is posted by the dispatch workers after a transport send
// completes or fails; the engine goroutine drains these and informs etcd/raft
// via rawNode so follower Progress leaves StateReplicate / StateSnapshot and
// does not silently stall.
type dispatchReport struct {
	to             uint64
	appendTerm     uint64
	appendLast     uint64
	msgType        raftpb.MessageType
	snapshotTerm   uint64
	snapshotFinish bool
	snapshotRetry  bool
	attempt        snapshotDispatchAttempt
}

func (e *Engine) failedDispatchReport(msg raftpb.Message) dispatchReport {
	report := dispatchReport{to: msg.GetTo(), msgType: msg.GetType()}
	if report.msgType != raftpb.MsgApp || msg.GetFrom() == 0 || msg.GetFrom() != e.nodeID ||
		report.to == 0 || report.to == e.nodeID || msg.Snapshot != nil || msg.Index == nil || msg.LogTerm == nil {
		return report
	}
	if last := contiguousDispatchAppendLast(&msg); last != 0 {
		report.appendTerm, report.appendLast = msg.GetTerm(), last
	}
	return report
}

func contiguousDispatchAppendLast(msg *raftpb.Message) uint64 {
	last, term := msg.GetIndex(), msg.GetLogTerm()
	if len(msg.Entries) == 0 || (last == 0) != (term == 0) {
		return 0
	}
	// A leader can retransmit entries from earlier terms. Log terms may
	// increase across the range, including at the predecessor boundary.
	for _, entry := range msg.Entries {
		index, entryTerm := entry.GetIndex(), entry.GetTerm()
		if index == 0 || index != last+1 || entryTerm == 0 || entryTerm < term || entryTerm > msg.GetTerm() {
			return 0
		}
		last, term = index, entryTerm
	}
	return last
}

func (e *Engine) acknowledgedDispatchAppend(report dispatchReport) bool {
	if report.msgType != raftpb.MsgApp || report.appendTerm == 0 || report.appendLast == 0 {
		return false
	}
	status := e.rawNode.BasicStatus()
	if status.RaftState != etcdraft.StateLeader || status.GetTerm() != report.appendTerm {
		return false
	}
	// Read the current membership's acknowledged prefix on the RawNode owner.
	// Next and inflights can already include entries that never reached the peer.
	acked := false
	e.rawNode.WithProgress(func(id uint64, _ etcdraft.ProgressType, pr tracker.Progress) {
		if id == report.to {
			acked = pr.Match >= report.appendLast
		}
	})
	return acked
}

func (e *Engine) handleDispatchReport(report dispatchReport) {
	if e.rawNode == nil {
		return
	}
	// MsgSnap requires the distinct SnapshotFailure path: raft tracks
	// PendingSnapshot in Progress, and only ReportSnapshot clears it.
	// Other outstanding failures use ReportUnreachable, which transitions the
	// peer from StateReplicate to StateProbe so the next heartbeat response
	// drives a fresh sendAppend attempt.
	if report.msgType == raftpb.MsgSnap {
		e.handleSnapshotDispatchReport(report)
		return
	}
	if err := e.withNative(context.Background(), nil, func() error {
		// This local feedback reads Match. Protected peer responses pass
		// receipt admission at Step. Shutdown can win after the owner
		// selects the report and before it enters this native scope.
		if e.isClosing() {
			return nil
		}
		if !e.acknowledgedDispatchAppend(report) {
			e.rawNode.ReportUnreachable(report.to)
		}
		return nil
	}); err != nil {
		e.fail(err)
	}
}

func (e *Engine) handleSnapshotDispatchReport(report dispatchReport) {
	if !e.consumeSnapshotDispatchAttempt(report) {
		return
	}
	if report.snapshotTerm != 0 && report.snapshotTerm != e.rawNode.BasicStatus().GetTerm() {
		return
	}
	if pd := e.peerDispatchers[report.to]; report.snapshotRetry && pd != nil {
		pd.snapshotRetryAt = time.Now().Add(snapshotTransferRetryDelay)
	}
	status := etcdraft.SnapshotFailure
	if report.snapshotFinish {
		status = etcdraft.SnapshotFinish
	}
	if err := e.withNative(context.Background(), nil, func() error { e.rawNode.ReportSnapshot(report.to, status); return nil }); err != nil {
		e.fail(err)
	}
}

// postDispatchReport delivers a dispatch outcome to the event loop without
// blocking the caller. Dispatch workers use it for transport completion or
// failures, and the event loop uses it for local queue drops before transport.
// If the channel is full (unlikely — the buffer is sized to MaxInflightMsg),
// the report is dropped and logged; this is acceptable because raft will retry
// on the next tick and we only need eventual consistency between transport
// state and Progress state. MsgSnap reports are the exception; see
// postReliableDispatchReport.
func (e *Engine) postDispatchReport(report dispatchReport) {
	select {
	case e.dispatchReportCh <- report:
	case <-e.closeCh:
	default:
		if logger := slog.Default(); logger.Enabled(context.Background(), slog.LevelWarn) {
			logger.Warn("etcd raft dispatch report dropped (channel full)",
				"to", report.to,
				"type", report.msgType.String(),
			)
		}
	}
}

// postReliableDispatchReport delivers a dispatch outcome that must not be
// dropped. SnapshotFinish and SnapshotFailure are not eventually consistent
// with ordinary unreachable reports: if either is lost, raft can keep the
// follower's Progress in StateSnapshot after the follower accepted or missed
// the snapshot.
func (e *Engine) postReliableDispatchReport(report dispatchReport) {
	if e.dispatchReportCh == nil {
		return
	}
	select {
	case e.dispatchReportCh <- report:
	case <-e.closeCh:
	}
}

func (e *Engine) handleProposal(req proposalRequest) {
	if err := contextErr(req.ctx); err != nil {
		req.done <- proposalResult{err: err}
		return
	}
	if err := e.authorizeGroupProposal(req); err != nil {
		req.done <- proposalResult{err: err}
		return
	}
	if e.State() != raftengine.StateLeader {
		req.done <- proposalResult{err: errors.WithStack(errNotLeader)}
		return
	}
	if err := e.checkProposalFences(req); err != nil {
		req.done <- proposalResult{err: err}
		return
	}
	// etcd/raft drops proposals while a leadership transfer is in flight
	// (LeadTransferee != 0) and returns ErrProposalDropped. Map that to
	// the shared ErrLeadershipTransferInProgress sentinel so callers
	// (lease-read invalidation, proxy retry, etc.) can recognise it via
	// errors.Is instead of getting a generic dropped-proposal error.
	if e.rawNode.BasicStatus().LeadTransferee != 0 {
		req.done <- proposalResult{err: errors.WithStack(errLeadershipTransferInProgress)}
		return
	}
	preflight, err := e.preflightRouteProposal(req)
	if err != nil {
		req.done <- proposalResult{err: err}
		return
	}
	if !e.storePendingProposal(req) {
		return
	}
	request := &raftengine.NativeRequest{Operation: raftengine.NativeProposal, Payload: req.payload, PayloadDigest: req.payloadDigest}
	envelope := req.raftEnvelope()
	if err := e.withNative(req.ctx, request, func() error {
		return raftengine.AppendWithProposalPayloadFence(req.ctx, func() error {
			if err := e.checkVersionCASProposal(req, preflight); err != nil {
				return err
			}
			return e.rawNode.Propose(envelope)
		})
	}); err != nil {
		e.cancelPendingProposal(req.id)
		req.done <- proposalResult{err: errors.WithStack(err)}
	}
}

func (e *Engine) checkProposalFences(req proposalRequest) error {
	if req.expectedTerm != 0 && e.rawNode.BasicStatus().GetTerm() != req.expectedTerm {
		return raftengine.ErrStaleAdmissionTerm
	}
	if index := raftengine.ProposalConfigurationFence(req.ctx); index != 0 && !e.proposalConfigurationMatches(index) {
		return raftengine.ErrProposalConfigurationChanged
	}
	return nil
}

func (e *Engine) proposalConfigurationMatches(index uint64) bool {
	if p := e.storagePipeline; p != nil && p.configurationDiskFence > p.diskRetired {
		return false
	}
	e.mu.RLock()
	joint := e.redisFenceGCJointConfig
	e.mu.RUnlock()
	return !joint && e.currentConfigIndex() == index && !e.hasPendingConfChange()
}

func (e *Engine) handleRead(req readRequest) {
	if err := contextErr(req.ctx); err != nil {
		req.done <- readResult{err: err}
		return
	}
	if err := e.checkReadAdmission(req.recovery); err != nil {
		req.done <- readResult{err: err}
		return
	}
	if !e.storePendingRead(req) {
		return
	}
	request := &raftengine.NativeRequest{Operation: raftengine.NativeReadIndex}
	if req.recovery {
		request.Operation = raftengine.NativeRecoveryReadIndex
	}
	if err := e.withNative(req.ctx, request, func() error {
		e.rawNode.ReadIndex(encodeReadContext(req.id))
		return nil
	}); err != nil {
		e.cancelPendingRead(req.id)
		req.done <- readResult{err: err}
	}
}

func (e *Engine) checkReadAdmission(recovery bool) error {
	if !e.readRoleAllowed(recovery) {
		return errors.WithStack(errNotLeader)
	}
	// etcd/raft silently drops MsgReadIndex during leadership transfer.
	// Return a verdict so callers can resolve the new leader immediately.
	if e.rawNode.BasicStatus().LeadTransferee != 0 {
		return errors.WithStack(errLeadershipTransferInProgress)
	}
	return nil
}

func (e *Engine) handleAdmin(req adminRequest) {
	if err := contextErr(req.ctx); err != nil {
		req.done <- adminResult{err: err}
		return
	}
	if e.State() != raftengine.StateLeader {
		req.done <- adminResult{err: errors.WithStack(errNotLeader)}
		return
	}
	if req.protectedLearner != nil {
		if err := e.handleProtectedLearner(req); err != nil {
			req.done <- adminResult{err: err}
		}
		return
	}
	currentIndex := e.currentConfigIndex()
	if req.prevIndex != 0 && req.prevIndex != currentIndex {
		req.done <- adminResult{err: errors.Wrapf(errConfigIndexMismatch, "got %d want %d", req.prevIndex, currentIndex)}
		return
	}

	e.dispatchAdminAction(req)
}

func (e *Engine) dispatchAdminAction(req adminRequest) {
	switch req.action {
	case adminActionAddVoter:
		e.handleAddVoter(req)
	case adminActionAddLearner:
		e.handleAddLearner(req)
	case adminActionPromoteLearner:
		e.handlePromoteLearner(req)
	case adminActionRemoveServer:
		e.handleRemoveServer(req)
	case adminActionTransferLeadership:
		e.handleTransferLeadership(req)
	default:
		req.done <- adminResult{err: errors.New("unknown admin action")}
	}
}

func (e *Engine) handleAddVoter(req adminRequest) {
	if err := e.checkMVCCPromotionEnrollment(req.peer.NodeID); err != nil {
		req.done <- adminResult{err: err}
		return
	}
	changeType := raftpb.ConfChangeAddNode
	if e.requiresMVCCSnapshotRoutes() && req.addressSet &&
		slices.Contains(e.mvccPeerConf.Load().GetVoters(), req.peer.NodeID) {
		changeType = raftpb.ConfChangeUpdateNode
	}
	e.proposeMembershipChange(req, changeType, req.peer)
}

// handleAddLearner submits a ConfChangeAddLearnerNode for a fresh
// non-voting peer. It runs on the single-threaded admin loop.
func (e *Engine) handleAddLearner(req adminRequest) {
	if err := e.checkMVCCLearnerAddActivation(); err != nil {
		req.done <- adminResult{err: err}
		return
	}
	e.proposeMembershipChange(req, raftpb.ConfChangeAddLearnerNode, req.peer)
}

func (e *Engine) handlePromoteLearner(req adminRequest) {
	basic := e.rawNode.BasicStatus()
	if basic.RaftState != etcdraft.StateLeader || basic.GetTerm() != req.promotionTerm {
		req.done <- adminResult{err: errors.WithStack(errNotLeader)}
		return
	}
	progress, ok := e.rawNode.Status().Progress[req.peer.NodeID]
	if !ok || !progress.IsLearner {
		req.done <- adminResult{err: errors.Wrapf(errPromoteLearnerNotLearner, "id=%q", req.peer.ID)}
		return
	}
	if !progress.RecentActive || progress.Match < req.minAppliedIndex {
		req.done <- adminResult{err: errors.Wrapf(errPromoteLearnerNotCaughtUp, "id=%q match=%d want>=%d", req.peer.ID, progress.Match, req.minAppliedIndex)}
		return
	}
	if err := e.checkLearnerSnapshotComplete(req.peer.NodeID); err != nil {
		req.done <- adminResult{err: err}
		return
	}
	if err := e.checkMVCCPromotionEnrollment(req.peer.NodeID); err != nil {
		req.done <- adminResult{err: err}
		return
	}
	e.proposeMembershipChange(req, raftpb.ConfChangeAddNode, req.peer)
}

func (e *Engine) checkLearnerSnapshotComplete(peer uint64) error {
	aware, ok := e.fsm.(raftengine.LearnerSnapshotConfigurationAware)
	if e.peerMVCCAuth == nil || !ok {
		return nil
	}
	pending, err := aware.PendingLearnerSnapshots(context.Background())
	if err != nil {
		return errors.WithStack(err)
	}
	if slices.ContainsFunc(pending, func(request raftengine.LearnerSnapshotRequest) bool { return request.Peer == peer }) {
		return errors.Wrap(errPromoteLearnerNotCaughtUp, "learner snapshot completion is pending")
	}
	return nil
}

// proposeMembershipChange wraps the encode + storePendingConfig +
// ProposeConfChange dance shared by AddVoter / AddLearner /
// PromoteLearner / RemoveServer. The caller has already validated the leader and
// prevIndex preconditions in handleAdmin.
func (e *Engine) proposeMembershipChange(req adminRequest, changeType raftpb.ConfChangeType, peer Peer) {
	if err := e.reconcilePendingConfChangeFence(); err != nil {
		req.done <- adminResult{err: err}
		return
	}
	if e.hasPendingConfChange() {
		req.done <- adminResult{err: errors.WithStack(errMembershipConfChangePending)}
		return
	}
	peer, addressUpdate, err := e.resolveMembershipProposalPeer(req, peer)
	if err != nil {
		req.done <- adminResult{err: err}
		return
	}
	if err := e.admitMVCCSnapshotPeerChange(changeType, peer); err != nil {
		req.done <- adminResult{err: err}
		return
	}
	req.peer = peer
	if err := e.checkSnapshotRouteAdmission(req); err != nil {
		req.done <- adminResult{err: err}
		return
	}
	if err := e.ttlInlineMembershipAdmission(req, changeType, peer.NodeID); err != nil {
		req.done <- adminResult{err: err}
		return
	}
	req.addressSet = addressUpdate
	contextBytes, err := e.encodeMembershipChangeContext(req, changeType, peer)
	if err != nil {
		req.done <- adminResult{err: err}
		return
	}
	cc := raftpb.ConfChange{
		Type:    confChangeTypePtr(changeType),
		NodeId:  uint64Ptr(peer.NodeID),
		Context: contextBytes,
	}
	if err := e.storePendingConfig(req); err != nil {
		req.done <- adminResult{err: err}
		return
	}
	lastIndex, _ := e.storage.LastIndex()
	request := &raftengine.NativeRequest{Operation: raftengine.NativeMembership, Payload: contextBytes}
	if err := e.withNative(req.ctx, request, func() error { return e.rawNode.ProposeConfChange(&cc) }); err != nil {
		e.cancelPendingConfig(req.id)
		req.done <- adminResult{err: errors.WithStack(err)}
		return
	}
	e.markPendingConfChange(lastIndex + 1)
}

func (e *Engine) resolveMembershipProposalPeer(req adminRequest, peer Peer) (Peer, bool, error) {
	if req.addressSet || (req.action != adminActionAddVoter && req.action != adminActionAddLearner) {
		return peer, req.addressSet, nil
	}
	// The caller's descriptor can predate a committed address change. Resolve
	// it again on the owner before validating or encoding the change.
	peer, err := e.resolveMembershipPeer(peer.ID, "")
	if err != nil || req.action != adminActionAddLearner || req.snapshotRoutes == nil {
		return peer, false, err
	}
	// Learner demotion also persists the endpoint probed for that configuration.
	for _, probed := range req.snapshotRoutes.peers {
		if probed.NodeID == peer.NodeID && probed.ID == peer.ID {
			addressUpdate := probed.Address != peer.Address
			peer.Address = probed.Address
			return peer, addressUpdate, nil
		}
	}
	return peer, false, nil
}

func (e *Engine) encodeMembershipChangeContext(req adminRequest, changeType raftpb.ConfChangeType, peer Peer) ([]byte, error) {
	contextBytes, err := encodeConfChangeContext(req.id, peer)
	if err != nil {
		return nil, err
	}
	// A role change can also replace the listener of a continuing member.
	// Legacy AddNode/AddLearnerNode contexts include a descriptor even for
	// address-less retries, so persist the address-update intent separately.
	if e.requiresMVCCSnapshotRoutes() && req.addressSet && changeType != raftpb.ConfChangeUpdateNode &&
		slices.Contains(namespaceApplyMembers(confStateValue(e.mvccPeerConf.Load())), peer.NodeID) {
		contextBytes[0] = confChangeAddressContextVersion
	}
	return contextBytes, nil
}

func (e *Engine) handleRemoveServer(req adminRequest) {
	peer, ok := e.peerForID(req.peer.ID)
	if !ok {
		req.done <- adminResult{err: errors.Wrapf(errTransportPeerUnknown, "id=%q", req.peer.ID)}
		return
	}
	e.proposeMembershipChange(req, raftpb.ConfChangeRemoveNode, peer)
}

func (e *Engine) handleTransferLeadership(req adminRequest) {
	targets, err := e.resolveTransferTargets(req)
	if err != nil {
		req.done <- adminResult{err: err}
		return
	}
	if len(targets) == 0 {
		req.done <- adminResult{err: errors.WithStack(errLeadershipTransferTarget)}
		return
	}
	// Reject transfer requests when the local node is not leader — etcd/raft
	// would silently drop the MsgTransferLeader in any non-leader state,
	// leaving the caller to block until the deadline. handleTransferLeadership
	// runs on the single-threaded event loop, so rawNode state reads here are
	// not racy with other rawNode mutations.
	basic, err := e.transferLeadershipPreflightStatus()
	if err != nil {
		req.done <- adminResult{err: err}
		return
	}
	peer, err := e.transferLeadershipToTargets(req, targets, basic)
	req.done <- adminResult{peer: peer, err: err}
}

func (e *Engine) transferLeadershipPreflightStatus() (etcdraft.BasicStatus, error) {
	basic := e.rawNode.BasicStatus()
	if basic.RaftState != etcdraft.StateLeader {
		return basic, errors.WithStack(errLeadershipTransferNotLeader)
	}
	if e.hasPendingConfChange() {
		return basic, errors.WithStack(errLeadershipTransferConfChangePending)
	}
	return basic, nil
}

func (e *Engine) transferLeadershipToTargets(req adminRequest, targets []Peer, basic etcdraft.BasicStatus) (Peer, error) {
	var lastErr error
	for _, target := range targets {
		peer, handled, err := transferLeadershipInFlightResult(basic, target)
		if handled {
			return peer, err
		}
		if err := e.checkGatedTransferTarget(req, target); err != nil {
			lastErr = err
			continue
		}
		request := &raftengine.NativeRequest{Operation: raftengine.NativeTransfer}
		if err := e.withNative(req.ctx, request, func() error {
			e.rawNode.TransferLeader(target.NodeID)
			return nil
		}); err != nil {
			return Peer{}, err
		}
		basic = e.rawNode.BasicStatus()
		// TransferLeader is processed synchronously inside rawNode.TransferLeader.
		// If raft accepted the request, r.leadTransferee now equals target.NodeID.
		// If it was silently dropped (e.g. target has no progress entry, is a
		// learner, or equals the local node), leadTransferee is still zero or
		// unchanged. Try the next ordered candidate for gated calls; otherwise
		// surface an immediate rejection instead of polling until deadline.
		if basic.LeadTransferee == target.NodeID {
			return target, nil
		}
		lastErr = errors.Wrapf(errLeadershipTransferRejected,
			"target id=%d addr=%s", target.NodeID, target.Address)
	}
	if lastErr != nil {
		return Peer{}, lastErr
	}
	return Peer{}, errors.WithStack(errLeadershipTransferNoHealthyTarget)
}

func transferLeadershipInFlightResult(basic etcdraft.BasicStatus, target Peer) (Peer, bool, error) {
	if basic.LeadTransferee == 0 {
		return Peer{}, false, nil
	}
	if basic.LeadTransferee == target.NodeID {
		return target, true, nil
	}
	return Peer{}, true, errors.Wrapf(errLeadershipTransferInProgress,
		"active target=%d requested target=%d", basic.LeadTransferee, target.NodeID)
}

func (e *Engine) checkGatedTransferTarget(req adminRequest, target Peer) error {
	if !req.transferGated {
		return nil
	}
	return e.transferTargetEligible(target, req.transferMaxLag)
}

func (e *Engine) drainReady() error {
	defer func() { e.snapshotRoutes = nil }()
	if !e.rawNode.HasReady() {
		// Contacts and transfer state can change without emitting a Ready.
		e.refreshStatus()
		return nil
	}
	for {
		rd := e.rawNode.Ready()
		if e.syncObserver != nil {
			e.syncObserver.observeReady(rd.Messages)
		}
		e.invalidateNativeAuthority()
		if hasMVCCWALJournal(e.persist) && !etcdraft.IsEmptySnap(rd.Snapshot) {
			if err := e.installReceivedMVCCReady(rd); err != nil {
				return err
			}
			e.snapshotMu.Lock()
			e.finishSnapshotReadyLocked(rd.Snapshot)
			e.snapshotMu.Unlock()
			e.releaseIgnoredReceivedFSMSnapshotSteps(rd)
			if !e.rawNode.HasReady() {
				return nil
			}
			continue
		}
		if err := e.persistAndAdvanceReady(rd); err != nil {
			return err
		}
		if !e.rawNode.HasReady() {
			return nil
		}
	}
}

func (e *Engine) persistAndAdvanceReady(rd etcdraft.Ready) error {
	dispatchReady := rd
	if e.startupReplayCleanup == nil {
		var err error
		dispatchReady, err = e.dispatchParallelAppend(rd)
		if err != nil {
			return err
		}
		dispatchReady = e.holdSyncCommitReplies(dispatchReady)
	}
	if err := e.persistReady(rd); err != nil {
		return err
	}
	e.releaseIgnoredReceivedFSMSnapshotSteps(rd)
	if err := e.applyAndDispatchReady(dispatchReady); err != nil {
		return err
	}
	e.releaseProtectedReceivedFSMSnapshotsUpTo(e.appliedIndex.Load())
	e.handleReadStates(rd.ReadStates)
	if err := e.withNative(context.Background(), nil, func() error { e.rawNode.Advance(rd); return nil }); err != nil {
		return err
	}
	e.flushDeferredDispatchReports()
	if err := e.maybePersistLocalSnapshot(); err != nil {
		return err
	}
	e.refreshStatus()
	e.resolveReadyReads()
	return nil
}

func (e *Engine) persistReady(rd etcdraft.Ready) error {
	if !etcdraft.IsEmptySnap(rd.Snapshot) {
		return e.persistReadyWithSnapshotLocked(rd)
	}
	e.capturePromotionWALRoutes()
	if !readyNeedsPersistence(rd) && e.pendingWALVerifiedRoutes == nil {
		return nil
	}
	if err := e.applyReady(rd); err != nil {
		return err
	}
	if e.persist == nil {
		return nil
	}
	if routes := e.takeWALVerifiedRoutes(); routes != nil {
		return persistReadyWithRoutes(e.persist, rd, nil, routes)
	}
	return persistReadyToWAL(e.persist, rd)
}

func (e *Engine) persistReadyWithSnapshotLocked(rd etcdraft.Ready) error {
	if hasMVCCWALJournal(e.persist) {
		return errors.WithStack(errMVCCSnapshotGenerationRequired)
	}
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()

	if e.requiresMVCCSnapshotRoutes() {
		if err := e.persistRoutedSnapshotLocked(rd); err != nil {
			return err
		}
	} else if err := e.persistIsolatedSnapshotLocked(rd); err != nil {
		return err
	}
	e.appliedIndex.Store(e.applied)
	e.finishSnapshotReadyLocked(rd.Snapshot)
	e.snapshotRestoring.Store(false)
	return nil
}

func (e *Engine) persistRoutedSnapshotLocked(rd etcdraft.Ready) error {
	s := rd.Snapshot
	if err := e.installPlainWALReadySnapshot(rd); err != nil {
		return err
	}
	if err := e.applyReadyEntries(rd.Entries); err != nil {
		return err
	}
	if err := e.applyReadyHardState(rd.HardState); err != nil {
		return err
	}
	if e.persist != nil {
		if err := e.persistReceivedSnapshotAppliedIndex(s); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) persistIsolatedSnapshotLocked(rd etcdraft.Ready) error {
	s := rd.Snapshot
	if !isolatesReceivedCommit(rd, e.applied) {
		return errors.New("received snapshot Ready does not isolate its native commit")
	}
	peers, p, err := e.prepareReceivedInstall(s)
	if err != nil {
		return err
	}
	defer p.close()
	r, err := e.restoreReceivedCandidate(rd, p, peers)
	if err != nil {
		return err
	}
	if err = e.finishReceivedRestore(s, peers); err != nil {
		return err
	}
	if err = e.applyReadyHardState(rd.HardState); err != nil {
		return err
	}
	if r != nil {
		if err = e.completeReceivedInstall(r, s); err != nil {
			return err
		}
	} else if err = e.validateReceivedState(); err != nil {
		return err
	}
	return nil
}

func isolatesReceivedCommit(rd etcdraft.Ready, applied uint64) bool {
	index := snapshotIndex(rd.Snapshot)
	term := rd.Snapshot.GetMetadata().GetTerm()
	return index > applied && rd.GetCommit() == index && term != 0 && rd.GetTerm() >= term &&
		len(rd.Entries) == 0 && len(rd.CommittedEntries) == 0
}

func (e *Engine) restoreReceivedCandidate(rd etcdraft.Ready, p *receivedPayload, peers []Peer) (*receivedRecord, error) {
	if e.persist == nil {
		return nil, e.restorePinnedSnapshot(rd.Snapshot, p, nil)
	}
	r, image, err := e.prepareReceivedRecord(rd.Snapshot, rd.HardState, p, peers)
	if err != nil {
		return nil, err
	}
	defer image.spool.close()
	commit := func() error {
		if err := e.persistReceivedCut(r, image, rd.Snapshot, rd.HardState); err != nil {
			return err
		}
		return r.checkCandidate(e.dataDir, p)
	}
	return r, e.restorePinnedSnapshot(rd.Snapshot, p, commit)
}

func (e *Engine) installPlainWALReadySnapshot(rd etcdraft.Ready) error {
	candidate := e.takeSnapshotRoutes()
	inventory, err := e.resolveSnapshotInventory(rd.Snapshot, candidate)
	if err != nil {
		return errors.Wrapf(err, "validate snapshot peers index=%d", snapshotIndex(rd.Snapshot))
	}
	sender := e.receivedSnapshotRoute(candidate, rd.Snapshot.GetMetadata())
	// The snapshot can have compacted the promotion entry out of the
	// native log. Keep the authenticated sender for candidate validation
	// before retiring pending log-based promotions.
	e.capturePromotionWALRoutes()
	var durable map[uint64]verifiedPeerRoute
	if err := e.installReadySnapshotLockedWithProof(rd.Snapshot, func() error {
		return e.restorePlainWALSnapshot(rd, inventory, sender, &durable)
	}, nil, false, inventory); err != nil {
		return err
	}
	for _, route := range durable {
		e.transport.publishDurableVerifiedRoute(route)
	}
	if _, kept := durable[sender.peer.NodeID]; !kept && e.persist != nil && sender.term != 0 &&
		mvccPeerCanVote(rd.Snapshot.GetMetadata().GetConfState(), sender.peer.NodeID) {
		e.transport.discardProvisionalRoute(sender)
	}
	return nil
}

func (e *Engine) applyReady(rd etcdraft.Ready) error {
	if err := e.applyReadySnapshot(rd.Snapshot); err != nil {
		return err
	}
	if err := e.applyReadyEntries(rd.Entries); err != nil {
		return err
	}
	return e.applyReadyHardState(rd.HardState)
}

func (e *Engine) handleStep(msg raftpb.Message) {
	e.handleStepWithAdmission(msg, &raftengine.NativeRequest{Operation: raftengine.NativePeerStep}, func(action func() error) error { return action() })
}

// The result reports error-free Step admission, not persistence or an ACK.
func (e *Engine) handleStepWithAdmission(msg raftpb.Message, request *raftengine.NativeRequest, admit func(func() error) error) bool {
	return e.stepWithReceivedLease(msg, nil, request, admit)
}

func (e *Engine) stepWithReceivedLease(msg raftpb.Message, lease *receivedSnapshotLease, request *raftengine.NativeRequest, admit func(func() error) error) bool {
	return e.stepReceivedObserved(msg, lease, request, admit, nil)
}

func (e *Engine) stepReceivedObserved(msg raftpb.Message, lease *receivedSnapshotLease, request *raftengine.NativeRequest, admit func(func() error) error, observed func()) bool {
	ok := e.admitReceivedStep(msg, lease, request, admit)
	if e.receivedInspection != nil {
		defer e.finishReceivedInspection()
	}
	if observed != nil {
		observed()
	}
	if ok && msg.GetType() == raftpb.MsgSnap && e.rawNode.HasReady() {
		if err := e.drainReady(); err != nil {
			e.fail(err)
			return false
		}
	}
	return ok
}

func (e *Engine) admitReceivedStep(msg raftpb.Message, lease *receivedSnapshotLease, request *raftengine.NativeRequest, admit func(func() error) error) bool {
	if msg.GetType() != raftpb.MsgSnap {
		return e.stepSelectedMessage(msg, request, admit, false)
	}
	hadReady := e.rawNode != nil && e.rawNode.HasReady()
	if !e.selectReceivedSnapshot(lease) {
		return false
	}
	if e.validateInboundSnapshot(msg.Snapshot) != nil ||
		(!e.requiresMVCCSnapshotRoutes() && validateReceivedInstallConfiguration(msg.Snapshot.GetMetadata().GetConfState()) != nil) {
		e.discardSnapshotStep(msg)
		return false
	}
	if !e.inspectReceivedStep(msg) {
		return false
	}
	return e.stepSelectedMessage(msg, request, admit, hadReady)
}

func (e *Engine) inspectReceivedStep(msg raftpb.Message) bool {
	if e.persist == nil || hasMVCCWALJournal(e.persist) || e.requiresMVCCSnapshotRoutes() || snapshotIndex(msg.Snapshot) <= e.rawNode.BasicStatus().GetCommit() {
		return true
	}
	image, err := e.preflightReceivedStep(msg.Snapshot)
	if err != nil {
		if errors.Is(err, errReceivedPreflightCapacity) {
			e.discardSnapshotStep(msg)
		} else {
			e.fail(err)
		}
		return false
	}
	e.receivedInspection = image
	return true
}

func (e *Engine) stepSelectedMessage(msg raftpb.Message, request *raftengine.NativeRequest, admit func(func() error) error, hadReady bool) bool {
	if e.rawNode == nil {
		return false
	}
	commitBeforeStep := e.rawNode.BasicStatus().GetCommit()
	invalidate := msg.GetType() == raftpb.MsgSnap && (hadReady || !e.coveredSyncSnapshot(&msg))
	err := e.mutateNative(context.Background(), request, invalidate, func() error {
		return admit(func() error {
			return e.stepAdmittedMessage(&msg)
		})
	})
	if err != nil {
		e.handleStepFailure(msg, err)
		return false
	}
	if receivedFSMSnapshotCommitted(msg, commitBeforeStep) || !e.rawNode.HasReady() {
		e.discardSnapshotStep(msg)
	} else if e.steppedLease == nil {
		e.trackReceivedFSMSnapshotStep(msg)
		e.unprotectReceivedFSMSnapshotTokenIfApplied(msg)
	}
	return true
}

func (e *Engine) stepAdmittedMessage(msg *raftpb.Message) error {
	verified, routes, err := e.unwrapMVCCPeerMessage(context.Background(), *msg)
	if err != nil {
		return err
	}
	*msg = verified
	if msg.GetType() == raftpb.MsgSnap && (e.storagePipeline == nil || hasMVCCWALJournal(e.persist)) {
		e.beginSnapshotTransition()
	}
	e.recordLeaderContact(*msg)
	e.recordQuorumAck(*msg)
	if err := e.stepPipelinePeer(msg, routes); err != nil {
		return err
	}
	e.snapshotRoutes = routes.snapshot
	return nil
}

func (e *Engine) beginSnapshotTransition() {
	e.snapshotTransition.Store(true)
	e.readFenceGeneration.Add(1)
	e.ackTracker.reset()
	e.singleNodeLeaderAckMonoNs.Store(0)
	e.fireLeaderLossCallbacks()
}

func (e *Engine) stepPeerAndCaptureCommit(msg *raftpb.Message) error {
	return e.stepPipelinePeer(msg, mvccInboundRoutes{})
}

func (e *Engine) handleStepFailure(msg raftpb.Message, err error) {
	if errors.Is(err, errMVCCPeerParticipation) || errors.Is(err, peersession.ErrDenied) || errors.Is(err, raftengine.ErrNativeAdmissionDenied) ||
		errors.Is(err, context.Canceled) || errors.Is(err, etcdraft.ErrStepPeerNotFound) {
		e.discardSnapshotStep(msg)
		return
	}
	e.fail(errors.WithStack(err))
}

// Record current-voter responses for owner diagnostics. Receipt time cannot fence a read.
func (e *Engine) recordQuorumAck(msg raftpb.Message) {
	if !isFollowerResponse(msg.GetType()) || msg.GetFrom() == e.nodeID || e.voterCount <= 1 {
		return
	}
	if !e.currentLeaseTerm(msg.GetTerm()) {
		return
	}
	voters := e.applyNativeTrackerConfig().Voters
	if _, ok := voters[0][msg.GetFrom()]; !ok || len(voters[1]) != 0 {
		return
	}
	if e.requiresMVCCSnapshotRoutes() && !mvccPeerCanVote(e.mvccPeerConf.Load(), msg.GetFrom()) {
		return
	}
	e.ackTracker.recordAck(msg.GetFrom(), followerQuorumForClusterSize(e.voterCount))
}

func (e *Engine) currentLeaseTerm(term uint64) bool {
	if e.rawNode == nil {
		return false
	}
	basic := e.rawNode.BasicStatus()
	return e.isLeader.Load() && basic.RaftState == etcdraft.StateLeader && basic.GetTerm() == term && !e.snapshotTransition.Load() && !e.configurationTransition.Load()
}

// followerQuorumForClusterSize returns the number of non-self peer
// acks required to form a Raft majority for a cluster of the given
// size. Centralising the formula keeps ackTracker callers (handleStep
// and removePeer) consistent and avoids scattered //nolint:mnd
// suppressions. clusterSize is the total voter count INCLUDING self;
// the result is floor((clusterSize - 1) / 2) + 1 − 1 = clusterSize / 2
// for odd sizes (3 → 1, 5 → 2, 7 → 3) and clusterSize / 2 for even
// sizes (4 → 2, 6 → 3) where a strict majority still requires
// (N/2)+1 voters total, i.e. (N/2) followers beyond self.
func followerQuorumForClusterSize(clusterSize int) int {
	if clusterSize <= 1 {
		return 0
	}
	// The Raft majority for a cluster of size N is floor(N/2)+1 voters
	// INCLUDING self, which means the leader needs N/2 OTHER acks.
	return clusterSize / 2 //nolint:mnd
}

// These native follower replies can acknowledge a newly committed prefix.
func isFollowerResponse(t raftpb.MessageType) bool {
	return t == raftpb.MsgAppResp || t == raftpb.MsgHeartbeatResp
}

func (e *Engine) sendMessages(messages []raftpb.Message) error {
	for _, msg := range messages {
		if e.skipDispatchMessage(msg) {
			continue
		}
		if err := e.enqueueDispatchMessage(msg); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) skipDispatchMessage(msg raftpb.Message) bool {
	if msg.GetTo() == 0 || msg.GetTo() == e.nodeID || etcdraft.IsLocalMsg(msg.GetType()) {
		return true
	}
	return e.transport == nil || e.peerDispatchers == nil
}

// enqueueDispatchMessage routes msg to the per-peer channel. It is called
// exclusively from the engine event-loop goroutine, which is the same goroutine
// that calls removePeer. The delete-then-close ordering in removePeer therefore
// guarantees that no send can race with a channel close.
func (e *Engine) enqueueDispatchMessage(msg raftpb.Message) error {
	if e.deferSnapshotForNewMember(msg) {
		return nil
	}
	attempt := e.beginSnapshotDispatch(msg)
	if msg.GetType() == raftpb.MsgSnap && e.rawNode != nil && attempt.sequence == 0 {
		return nil
	}
	pd, ok := e.peerDispatchers[msg.GetTo()]
	if !ok {
		e.recordDroppedDispatch(msg, attempt, false)
		return nil
	}
	if msg.GetType() == raftpb.MsgSnap && time.Now().Before(pd.snapshotRetryAt) {
		e.deferReadyDispatchReport(snapshotOutcome(msg, attempt))
		return nil
	}
	ch := e.selectDispatchLaneForMessage(pd, msg)
	// Avoid the expensive deep-clone in prepareDispatchRequest when the channel
	// is already full. The len/cap check is safe here because this function is
	// only ever called from the single engine event-loop goroutine.
	if len(ch) >= cap(ch) {
		if e.tryCoalesceDispatch(pd, ch, msg) {
			return nil
		}
		e.recordDroppedDispatch(msg, attempt, ch != nil)
		return nil
	}
	return e.queueOwnedDispatchRequest(ch, msg, attempt)
}

func (e *Engine) queueOwnedDispatchRequest(ch chan dispatchRequest, msg raftpb.Message, attempt snapshotDispatchAttempt) error {
	dispatchReq := dispatchRequest{msg: msg, snapshotAttempt: attempt}
	if e.peerMVCCAuth != nil {
		if err := e.captureMVCCDispatch(&dispatchReq); err != nil {
			e.recordDroppedDispatch(msg, attempt, false)
			if errors.Is(err, errMVCCPeerParticipation) {
				return nil
			}
			return err
		}
	}
	dispatchReq, admitted := e.tryOwnDispatchRequest(dispatchReq)
	if !admitted {
		e.recordDroppedDispatch(msg, attempt, false)
		return nil
	}
	if msg.GetType() == raftpb.MsgSnap && e.dispatchCtx != nil && e.rawNode != nil {
		dispatchReq.snapshotContext = e.snapshotContextForTerm(msg.GetTerm())
	}
	select {
	case ch <- dispatchReq:
		return nil
	default:
		_ = dispatchReq.Close()
		e.recordDroppedDispatch(msg, attempt, ch != nil)
		return nil
	}
}

func (e *Engine) tryCoalesceDispatch(pd *peerQueues, ch chan dispatchRequest, msg raftpb.Message) bool {
	return e.peerMVCCAuth == nil && msg.GetType() == raftpb.MsgHeartbeatResp && ch != pd.readIndexResp && e.coalesceHeartbeatResp(ch, msg)
}

func (e *Engine) coalesceHeartbeatResp(ch chan dispatchRequest, msg raftpb.Message) bool {
	if ch == nil || cap(ch) == 0 {
		return false
	}
	n := len(ch)
	if n == 0 {
		return false
	}

	drained := make([]dispatchRequest, 0, n)
	replaced := false
	for i := 0; i < n; i++ {
		req, ok := tryReceiveDispatchRequest(ch)
		if !ok {
			break
		}
		if !replaced && !req.commitReply {
			req, replaced = e.replacePlainHeartbeatResponse(req, msg)
		}
		drained = append(drained, req)
	}
	for _, req := range drained {
		restoreDispatchRequest(ch, req)
	}
	return replaced
}

func tryReceiveDispatchRequest(ch chan dispatchRequest) (dispatchRequest, bool) {
	select {
	case req, ok := <-ch:
		return req, ok
	default:
		return dispatchRequest{}, false
	}
}

func restoreDispatchRequest(ch chan dispatchRequest, req dispatchRequest) {
	select {
	case ch <- req:
	default:
		closeDispatchRequest(req)
	}
}

func closeDispatchRequest(req dispatchRequest) {
	if err := req.Close(); err != nil {
		slog.Error("etcd raft dispatch: failed to close request", "err", err)
	}
}

// isPriorityMsg returns true for small, low-frequency control messages that
// must not be queued behind large MsgApp payloads in the normal channel.
// MsgAppResp is intentionally excluded: it is sent by followers, which never
// send MsgApp, so it faces no head-of-line blocking in the normal channel.
// Keeping MsgHeartbeatResp on its own coalescing lane preserves the
// low-frequency invariant that justifies defaultHeartbeatBufPerPeer.
func isPriorityMsg(t raftpb.MessageType) bool {
	return t == raftpb.MsgHeartbeat || t == raftpb.MsgHeartbeatResp ||
		t == raftpb.MsgReadIndex || t == raftpb.MsgReadIndexResp ||
		t == raftpb.MsgVote || t == raftpb.MsgVoteResp ||
		t == raftpb.MsgPreVote || t == raftpb.MsgPreVoteResp ||
		t == raftpb.MsgTimeoutNow
}

func isInboundPriorityMsg(t raftpb.MessageType) bool {
	return isPriorityMsg(t) || t == raftpb.MsgSnap
}

func isBlockingInboundStepMsg(t raftpb.MessageType) bool {
	return t == raftpb.MsgSnap || t == raftpb.MsgApp || t == raftpb.MsgAppResp
}

// selectDispatchLane picks the per-peer channel for msgType. In the legacy
// layout it returns pd.heartbeatResp for MsgHeartbeatResp, pd.election for
// votes and leader transfer, pd.heartbeat for other priority traffic, and
// pd.snapshot for snapshot transfers and pd.normal for other traffic.
// The opt-in multi-lane layout also isolates log replication.
func (e *Engine) selectDispatchLaneForMessage(pd *peerQueues, msg raftpb.Message) chan dispatchRequest {
	msgType := msg.GetType()
	if msgType == raftpb.MsgHeartbeatResp && len(msg.GetContext()) > 0 && pd.readIndexResp != nil {
		return pd.readIndexResp
	}
	return e.selectDispatchLane(pd, msgType)
}

func (e *Engine) selectDispatchLane(pd *peerQueues, msgType raftpb.MessageType) chan dispatchRequest {
	if isPriorityMsg(msgType) {
		return priorityDispatchLane(pd, msgType)
	}
	if msgType == raftpb.MsgSnap && pd.snapshot != nil {
		return pd.snapshot
	}
	if !e.dispatcherLanesEnabled {
		return pd.normal
	}
	// Only types that can actually reach this point are listed. Everything
	// filtered by skipDispatchMessage (etcdraft.IsLocalMsg: MsgHup, MsgBeat,
	// MsgUnreachable, MsgSnapStatus, MsgCheckQuorum, MsgStorageAppend/Resp,
	// MsgStorageApply/Resp) is dropped before this switch is reached.
	// Priority control traffic (MsgHeartbeat/Resp, votes, read-index,
	// MsgTimeoutNow) is short-circuited by the isPriorityMsg branch above.
	// MsgProp is not listed: DisableProposalForwarding=true ensures no
	// outbound MsgProp from this engine; if that assumption ever breaks the
	// message falls through to the pd.other return below.
	switch msgType { //nolint:exhaustive // see skipDispatchMessage / DisableProposalForwarding
	case raftpb.MsgApp, raftpb.MsgAppResp:
		return pd.replication
	case raftpb.MsgTransferLeader, raftpb.MsgForgetLeader:
		return pd.other
	}
	// Fallback for any raftpb.MessageType added upstream that slips past
	// skipDispatchMessage and isPriorityMsg. Routing unknown non-priority
	// traffic onto pd.other keeps runtime behaviour compatible with the
	// pre-lanes default branch.
	return pd.other
}

func priorityDispatchLane(pd *peerQueues, msgType raftpb.MessageType) chan dispatchRequest {
	if msgType == raftpb.MsgHeartbeatResp && pd.heartbeatResp != nil {
		return pd.heartbeatResp
	}
	if isElectionMsg(msgType) && pd.election != nil {
		return pd.election
	}
	return pd.heartbeat
}

func isElectionMsg(t raftpb.MessageType) bool {
	return t == raftpb.MsgVote || t == raftpb.MsgVoteResp ||
		t == raftpb.MsgPreVote || t == raftpb.MsgPreVoteResp ||
		t == raftpb.MsgTimeoutNow
}

func (e *Engine) applyReadySnapshot(snapshot *raftpb.Snapshot) error {
	if etcdraft.IsEmptySnap(snapshot) {
		return nil
	}
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	return e.applyReadySnapshotLocked(snapshot)
}

func (e *Engine) applyReadySnapshotLocked(snapshot *raftpb.Snapshot) error {
	if etcdraft.IsEmptySnap(snapshot) {
		return nil
	}
	peers, p, err := e.prepareReceivedInstall(snapshot)
	if err != nil {
		return err
	}
	defer p.close()
	if err = e.restorePinnedSnapshot(snapshot, p, nil); err != nil {
		return err
	}
	if err = e.finishReceivedRestore(snapshot, peers); err != nil {
		return err
	}
	e.appliedIndex.Store(e.applied)
	e.snapshotRestoring.Store(false)
	return nil
}

func (e *Engine) prepareReceivedInstall(snapshot *raftpb.Snapshot) ([]Peer, *receivedPayload, error) {
	if err := validateReceivedMetadata(snapshot); err != nil {
		return nil, nil, err
	}
	e.snapshotRestoring.Store(true)
	e.readFenceGeneration.Add(1)
	e.invalidateAdmission()
	if err := e.retireLocalSnapshotLocked(); err != nil {
		return nil, nil, err
	}
	if len(snapshot.GetData()) == 0 {
		return nil, nil, errors.WithStack(errSnapshotRequired)
	}
	if e.fsm == nil {
		return nil, nil, errors.New("received snapshot restore requires an FSM")
	}
	peers, err := e.receivedInstallPeers(snapshot.GetMetadata().GetConfState())
	if err != nil {
		return nil, nil, err
	}
	p, err := pinReceivedPayload(e.fsmSnapDir, snapshot)
	if err != nil {
		return nil, nil, err
	}
	if err := e.validateReceivedPayload(peers, snapshotCut(snapshot), p); err != nil {
		return nil, nil, errors.Join(err, p.close())
	}
	return peers, p, nil
}

func (e *Engine) receivedInstallPeers(state *raftpb.ConfState) ([]Peer, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	local := Peer{NodeID: e.nodeID, ID: e.localID, Address: e.localAddress}
	if e.persist == nil && local.ID == "" && local.Address == "" {
		local = e.peers[e.nodeID]
	}
	return receivedRoster(e.peers, state, local)
}

func (e *Engine) hasProtectedSnapshotRecovery() bool {
	return e.recoveredIdentity != nil || e.recoveredAdmission != nil || e.admissionChanged != nil
}

func (e *Engine) validateReceivedPayload(peers []Peer, cut SnapshotCut, p *receivedPayload) error {
	if e.persist != nil && e.hasProtectedSnapshotRecovery() {
		if e.validateReceivedSnapshot == nil || e.validateRecovered == nil || e.recoveredAdmission == nil {
			return errors.New("protected received snapshot requires preflight and recovery validators")
		}
		if err := requireReceivedMarker(e.fsm); err != nil {
			return err
		}
	}
	if e.validateReceivedSnapshot != nil {
		return e.validateReceivedSnapshot(slices.Clone(peers), cut, p.reader())
	}
	return nil
}
func (e *Engine) restorePinnedSnapshot(snapshot *raftpb.Snapshot, p *receivedPayload, commit func() error) error {
	if err := p.verifyPath(); err != nil {
		return err
	}
	if commit != nil {
		index := snapshotIndex(snapshot)
		state := confStateValue(snapshot.GetMetadata().GetConfState())
		if checked, ok := e.fsm.(raftengine.NamespaceFloorCheckedSnapshotCommitRestorer); ok &&
			(e.recoveredAdmission != nil || e.admissionChanged != nil) {
			return errors.Wrap(checked.RestoreWithRaftSnapshotCommitAtAndNamespaceFloor(
				p.reader(), index, namespaceApplyMembers(state), e.currentConfigIndex(), commit), "restore received snapshot")
		}
		if checked, ok := e.fsm.(raftengine.NamespaceCheckedSnapshotCommitRestorer); ok {
			return errors.Wrap(checked.RestoreWithRaftSnapshotCommitAtAndNamespace(
				p.reader(), index, namespaceApplyMembers(state), commit), "restore received snapshot")
		}
	}
	return errors.Wrap(restoreReceivedPayload(e.fsm, snapshotIndex(snapshot), p.reader(), commit), "restore received snapshot")
}

func restoreReceivedPayload(fsm StateMachine, index uint64, payload io.Reader, commit func() error) error {
	if indexed, ok := fsm.(raftengine.IndexedSnapshotCommitRestorer); ok {
		return errors.WithStack(indexed.RestoreWithRaftSnapshotCommitAt(payload, index, commit))
	}
	if commit != nil {
		if staged, ok := fsm.(raftengine.SnapshotCommitRestorer); ok {
			return errors.WithStack(staged.RestoreWithRaftSnapshotCommit(payload, commit))
		}
		if err := commit(); err != nil {
			return err
		}
	}
	return restoreSnapshotAt(fsm, index, payload)
}

func (e *Engine) finishReceivedRestore(snapshot *raftpb.Snapshot, peers []Peer) error {
	if err := guardReceivedMarker(e.fsm, snapshotIndex(snapshot)); err != nil {
		return err
	}
	if err := recoverNamespaceConfiguration(e.fsm, *snapshot); err != nil {
		return err
	}
	return e.publishInstalledSnapshot(snapshot, peers, nil)
}

func (e *Engine) publishInstalledSnapshot(snapshot *raftpb.Snapshot, peers []Peer, baseConfigurationIndex *uint64) error {
	return e.publishInstalledSnapshotInventory(snapshot, receivedSnapshotInventory{
		index: snapshotIndex(snapshot), members: peers, roster: makeSnapshotPeerMap(peers),
	}, baseConfigurationIndex)
}

func (e *Engine) installReadySnapshotLockedWithProof(snapshot *raftpb.Snapshot, restore func() error,
	baseConfigurationIndex *uint64, publishApplied bool, inventory receivedSnapshotInventory,
) error {
	if etcdraft.IsEmptySnap(snapshot) {
		return nil
	}
	if err := e.validateInboundSnapshot(snapshot); err != nil {
		return err
	}
	e.snapshotRestoring.Store(true)
	e.readFenceGeneration.Add(1)
	e.invalidateAdmission()
	if err := e.retireLocalSnapshotLocked(); err != nil {
		return err
	}
	if len(snapshot.GetData()) == 0 {
		return errors.WithStack(errSnapshotRequired)
	}
	if err := restore(); err != nil {
		return err
	}
	if err := e.publishInstalledSnapshotInventory(snapshot, inventory, baseConfigurationIndex); err != nil {
		return err
	}
	if publishApplied {
		e.appliedIndex.Store(e.applied)
	}
	return nil
}

func (e *Engine) restoreReadySnapshotFSM(snapshot *raftpb.Snapshot, commit func() error) (err error) {
	if e.fsm == nil {
		return errors.New("received snapshot restore requires an FSM")
	}
	payload, err := pinReceivedPayload(e.fsmSnapDir, snapshot)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, payload.close()) }()
	// A staged FSM invokes commit against its restored candidate. The plain
	// WAL fallback validates routes against the live FSM after restore.
	restoreCommit := commit
	if _, staged := e.fsm.(raftengine.SnapshotCommitRestorer); !staged {
		restoreCommit = nil
	}
	if err := e.restorePinnedSnapshot(snapshot, payload, restoreCommit); err != nil {
		return err
	}
	if commit != nil && restoreCommit == nil {
		if err := commit(); err != nil {
			return err
		}
	}
	return recoverNamespaceConfiguration(e.fsm, *snapshot)
}

func (e *Engine) withReadySnapshotReader(snapshot *raftpb.Snapshot, restore func(io.Reader) error) (err error) {
	payload, err := pinReceivedPayload(e.fsmSnapDir, snapshot)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, payload.close()) }()
	if err := payload.verifyPath(); err != nil {
		return err
	}
	return restore(payload.reader())
}

func (e *Engine) publishInstalledSnapshotInventory(snapshot *raftpb.Snapshot, inventory receivedSnapshotInventory, baseConfigurationIndex *uint64) error {
	confState := confStateValue(snapshot.GetMetadata().GetConfState())
	configurationIndex, err := e.resolveReceivedSnapshotConfigurationIndex(snapshot.GetMetadata().GetIndex(), baseConfigurationIndex)
	if err != nil {
		return err
	}
	if err := e.withNative(context.Background(), nil, func() error {
		// MemoryStorage normalizes optional metadata fields in its argument.
		// Advance and receive-lease matching must see the original Ready.
		e.snapshotRosterMu.Lock()
		defer e.snapshotRosterMu.Unlock()
		if err := e.storage.ApplySnapshot(proto.CloneOf(snapshot)); err != nil {
			return errors.WithStack(err)
		}
		e.snapshotRoster = newRetainedSnapshotRoster(snapshot, e.snapshotWALPeers(inventory.members))
		e.nativeConfigurationIndex = configurationIndex
		return nil
	}); err != nil {
		return errors.Wrapf(err, "apply snapshot to raft storage index=%d term=%d",
			snapshot.GetMetadata().GetIndex(), snapshot.GetMetadata().GetTerm())
	}
	e.snapshotConfigurations.reset(snapshot.GetMetadata().GetIndex(), snapshot.GetMetadata().GetConfState())
	e.snapshotConfigurationReplayIndex = 0
	e.snapshotDemandByPeer = nil
	e.snapshotMemberSince = nil
	e.snapshotAttempts = nil
	e.applied = snapshot.GetMetadata().GetIndex()
	e.resetSnapshotConfChangeFence()
	if err := e.savePeersFileForSnapshot(snapshot, inventory.members); err != nil {
		return err
	}
	if err := e.publishSnapshotRoutes(inventory); err != nil {
		return err
	}
	e.refreshVoterCache(confState)
	e.setConfigurationFromConfState(confState, configurationIndex)
	e.alarmIfJoinedAsVoter(confState)
	return nil
}

// savePeersFileForSnapshot writes the v2 peers file with suffrage
// drawn from the snapshot's ConfState. Idempotent: savePersistedPeers
// short-circuits when the on-disk index already covers `index`.
func (e *Engine) savePeersFileForSnapshot(snapshot *raftpb.Snapshot, peers []Peer) error {
	if len(peers) == 0 {
		return nil
	}
	if err := savePersistedPeers(e.dataDir, snapshot.GetMetadata().GetIndex(), peers); err != nil {
		return errors.Wrapf(err, "save peers file from snapshot index=%d", snapshot.GetMetadata().GetIndex())
	}
	e.persistedPeersIndex = maxUint64(e.persistedPeersIndex, snapshot.GetMetadata().GetIndex())
	return nil
}

func (e *Engine) applyReadyEntries(entries []*raftpb.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	pending := e.pendingConfChangeIndex.Load()
	replaced, err := e.overwritesPublishedConfiguration(entries[0].GetIndex(), pending)
	if err != nil {
		return err
	}
	if err := e.storage.Append(entries); err != nil {
		return errors.WithStack(err)
	}
	if replaced {
		// Append truncates the entire suffix, even beyond the new last
		// entry. Rebuild from the surviving prefix as well as the new tail.
		entries, err = e.pendingConfChangeRestoreEntries(e.appliedIndex.Load())
		if err != nil {
			return err
		}
		// Never expose a transient zero to concurrent capability readers.
		e.pendingConfChangeIndex.CompareAndSwap(pending, highestPendingConfiguration(entries))
	} else {
		e.markPendingConfChange(highestPendingConfiguration(entries))
	}
	return e.reconcilePendingConfChangeFence()
}

func highestPendingConfiguration(entries []*raftpb.Entry) uint64 {
	for i := len(entries) - 1; i >= 0; i-- {
		switch entries[i].GetType() {
		case raftpb.EntryNormal:
			continue
		case raftpb.EntryConfChange, raftpb.EntryConfChangeV2:
			return entries[i].GetIndex()
		}
	}
	return 0
}

// A missing unstable proposal is not evidence of truncation. Require the
// old configuration entry to exist before the replacing append.
func (e *Engine) overwritesPublishedConfiguration(first, pending uint64) (bool, error) {
	if pending == 0 || first > pending {
		return false, nil
	}
	covered, change, err := e.persistedPendingConfChange(pending)
	return covered && change, err
}

func (e *Engine) restorePendingConfChangeFenceFromStorage(applied uint64) error {
	if e.storage == nil {
		return nil
	}
	entries, err := e.pendingConfChangeRestoreEntries(applied)
	if err != nil {
		return err
	}
	hardState, _, err := e.storage.InitialState()
	if err != nil {
		return errors.Wrap(err, "restore configuration replay prefix")
	}
	e.snapshotConfigurationReplayIndex = 0
	for _, entry := range entries {
		e.restorePendingConfChangeFenceFromEntry(entry)
		if entry.GetIndex() <= e.applied && entry.GetIndex() <= hardState.GetCommit() &&
			(entry.GetType() == raftpb.EntryConfChange || entry.GetType() == raftpb.EntryConfChangeV2) {
			e.snapshotConfigurationReplayIndex = entry.GetIndex()
		}
	}
	return nil
}

func (e *Engine) pendingConfChangeRestoreEntries(applied uint64) ([]*raftpb.Entry, error) {
	if applied == math.MaxUint64 {
		return nil, nil
	}
	firstIndex, err := e.storage.FirstIndex()
	if err != nil {
		return nil, errors.Wrap(err, "restore pending conf-change fence: first index")
	}
	lastIndex, err := e.storage.LastIndex()
	if err != nil {
		return nil, errors.Wrap(err, "restore pending conf-change fence: last index")
	}
	if lastIndex <= applied || lastIndex < firstIndex {
		return nil, nil
	}
	if lastIndex == math.MaxUint64 {
		return nil, errors.New("restore pending conf-change fence: last index overflows half-open range")
	}
	lo := applied + 1
	if lo < firstIndex {
		lo = firstIndex
	}
	entries, err := e.storage.Entries(lo, lastIndex+1, math.MaxUint64)
	if err != nil {
		return nil, errors.Wrapf(err, "restore pending conf-change fence: entries %d..%d", lo, lastIndex)
	}
	return entries, nil
}

func (e *Engine) restorePendingConfChangeFenceFromEntry(entry *raftpb.Entry) {
	if entry.GetType() == raftpb.EntryConfChange || entry.GetType() == raftpb.EntryConfChangeV2 {
		e.markPendingConfChange(entry.GetIndex())
	}
}

func (e *Engine) applyReadyHardState(hardState *raftpb.HardState) error {
	if etcdraft.IsEmptyHardState(hardState) {
		return nil
	}
	return errors.WithStack(e.storage.SetHardState(hardState))
}

func (e *Engine) maybePersistLocalSnapshot() error {
	if !e.canPersistLocalSnapshot() {
		return nil
	}
	if err := e.reloadLearnerSnapshotDemand(); err != nil {
		return err
	}

	current, err := installedSnapshotReference(e.storage)
	if err != nil {
		return errors.WithStack(err)
	}
	currentIndex := current.metadata.GetIndex()
	if err := e.sendPendingLearnerSnapshots(currentIndex); err != nil {
		return err
	}
	required, due := e.localSnapshotDue(currentIndex)
	if !due {
		return nil
	}
	return e.captureAndQueueLocalSnapshot(required)
}

func (e *Engine) canPersistLocalSnapshot() bool {
	// Do not pin a Pebble view until local replay and replacement complete.
	if _, ok := e.fsm.(raftengine.StartupRecoveryCompleter); ok && e.startedCh != nil {
		select {
		case <-e.startedCh:
		default:
			return false
		}
	}
	return e.applied != 0 && !e.snapshotInFlight && e.persist != nil && e.snapshotReqCh != nil
}

func (e *Engine) localSnapshotDue(currentIndex uint64) (catchUp, due bool) {
	if e.applied <= currentIndex {
		return false, false
	}
	catchUp = e.hasSnapshotDemand(currentIndex) && e.rawNode != nil &&
		e.rawNode.BasicStatus().RaftState == etcdraft.StateLeader
	if catchUp {
		return true, !time.Now().Before(e.snapshotRetryAt)
	}
	return false, e.applied-currentIndex >= e.snapshotThreshold()
}

func (e *Engine) captureAndQueueLocalSnapshot(required bool) error {
	req, err := e.captureLocalSnapshotRequest(e.applied)
	if err != nil {
		if snapshotDeferred(err, "local snapshot", e.applied) {
			if required {
				e.snapshotRetryAt = time.Now().Add(catchUpSnapshotRetryDelay)
			}
			return nil
		}
		return errors.WithStack(err)
	}

	req.forNewMember = required
	if required && e.dispatchCtx != nil {
		req.leadership = e.snapshotContextForTerm(e.rawNode.BasicStatus().GetTerm())
	}
	return e.enqueueSnapshotRequest(req)
}

// snapshotDeferred reports whether a StateMachine.Snapshot error is the state
// machine asking to be snapshotted later rather than a failure to capture it.
// Every other Snapshot error stays fatal: the run loop calls fail() and the
// replica exits, which is right when the state machine genuinely cannot be
// captured and wrong when it is merely holding the snapshot back.
func snapshotDeferred(err error, site string, index uint64) bool {
	if !errors.Is(err, raftengine.ErrSnapshotDeferred) {
		return false
	}
	slog.Warn("etcd raft engine: fsm deferred a snapshot",
		"site", site,
		"index", index,
		"error", err,
	)
	return true
}

func (e *Engine) enqueueSnapshotRequest(req snapshotRequest) error {
	select {
	case <-e.doneCh:
	case <-e.snapshotStopCh:
	case e.snapshotReqCh <- req:
		e.snapshotInFlight = true
		return nil
	}
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	return errors.Join(e.currentErrorOrClosed(), e.closeLocalSnapshotLocked(req.snapshot))
}

func (e *Engine) applyCommitted(entries []raftpb.Entry) error {
	for _, entry := range entries {
		var err error
		switch entry.GetType() {
		case raftpb.EntryNormal:
			err = e.applyNormalCommitted(entry)
		case raftpb.EntryConfChange:
			err = e.applyConfChangeCommitted(entry)
		case raftpb.EntryConfChangeV2:
			err = e.applyConfChangeV2Committed(entry)
		default:
			e.setApplied(entry.GetIndex())
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// setApplied advances both the run-loop-owned `applied` field and the
// lock-free atomic mirror in a single place. Called exclusively from
// the Raft run loop, so no synchronization between the two writes is
// required beyond the single-writer invariant.
//
// Advance-only: cold-start with EffectiveApplied > snapshot.Index
// seeds e.applied with `have`, after which raft still delivers conf-
// change entries from snapshot.Index+1..have whose applyConfChange*
// path calls setApplied(entry.Index) with index < have. Allowing the
// counter to walk backwards would break the e.appliedIndex.Load()
// contract every other watcher depends on. Codex P1 #934.
func (e *Engine) setApplied(index uint64) {
	if index <= e.applied {
		return
	}
	e.applied = index
	e.appliedIndex.Store(index)
}

// applyNormalCommitted keeps normal apply synchronous on the owner: capture
// this entry's inputs, execute without Engine access, then publish its receipt.
// Execution reads the apply-ordered encryption cutover. A failed receipt never
// advances applied or resolves a proposal; the caller retains the existing
// fatal-error handling.
func (e *Engine) applyNormalCommitted(entry raftpb.Entry) error {
	input := e.prepareNormalApply(entry, entry.GetIndex() <= e.applied)
	return e.publishNormalApply(executeNormalApply(input))
}

// applyConfChangeCommitted is the EntryConfChange arm of
// applyCommitted (extracted for cyclomatic-budget hygiene; see
// applyNormalCommitted).
func (e *Engine) applyConfChangeCommitted(entry raftpb.Entry) error {
	clearIdentity := e.deliverApplyIdentity(&entry, entry.GetData())
	defer clearIdentity()
	var cc raftpb.ConfChange
	if err := proto.Unmarshal(entry.GetData(), &cc); err != nil {
		return errors.WithStack(err)
	}
	if e.UsesProtectedMembership() && (e.recoveredAdmission != nil || e.admissionChanged != nil) {
		if cc.GetType() != raftpb.ConfChangeAddLearnerNode {
			return errors.WithStack(raftengine.ErrNativeAdmissionDenied)
		}
		return e.applyProtectedLearner(entry, &cc, cc.GetNodeId(), cc.GetContext())
	}
	plan, err := e.transitionConfChange(entry.GetIndex(), cc)
	if err != nil {
		return err
	}
	if err := e.persistConfigApplyPlan(plan); err != nil {
		return err
	}
	if err := e.recordSnapshotConfiguration(plan); err != nil {
		return err
	}
	if e.requiresMVCCSnapshotRoutes() {
		e.snapshotAddressUpdates.apply(&cc, plan.previousConf, &plan.confState, plan.index, entry.GetTerm())
	}
	e.applyConfigChange(cc.GetType(), cc.GetNodeId(), cc.GetContext(), plan.index, entry.GetTerm(), plan.confState)
	return nil
}

// applyConfChangeV2Committed is the EntryConfChangeV2 arm of
// applyCommitted.
func (e *Engine) applyConfChangeV2Committed(entry raftpb.Entry) error {
	clearIdentity := e.deliverApplyIdentity(&entry, entry.GetData())
	defer clearIdentity()
	var cc raftpb.ConfChangeV2
	if err := proto.Unmarshal(entry.GetData(), &cc); err != nil {
		return errors.WithStack(err)
	}
	if e.UsesProtectedMembership() && (e.recoveredAdmission != nil || e.admissionChanged != nil) {
		return e.applyProtectedConfChangeV2(entry, &cc)
	}
	plan, err := e.transitionConfChangeV2(entry.GetIndex(), cc)
	if err != nil {
		return err
	}
	if err := e.persistConfigApplyPlan(plan); err != nil {
		return err
	}
	if err := e.recordSnapshotConfiguration(plan); err != nil {
		return err
	}
	if e.requiresMVCCSnapshotRoutes() {
		e.snapshotAddressUpdates.apply(&cc, plan.previousConf, &plan.confState, plan.index, entry.GetTerm())
	}
	e.applyConfigChangeV2(cc, plan.index, entry.GetTerm(), plan.confState)
	return nil
}

func (e *Engine) applyProtectedConfChangeV2(entry raftpb.Entry, cc *raftpb.ConfChangeV2) error {
	changes := cc.GetChanges()
	if len(changes) != 1 || cc.GetTransition() != raftpb.ConfChangeTransitionAuto || changes[0].GetType() != raftpb.ConfChangeAddLearnerNode {
		return errors.WithStack(raftengine.ErrNativeAdmissionDenied)
	}
	return e.applyProtectedLearner(entry, cc, changes[0].GetNodeId(), cc.GetContext())
}

// configApplyPlan owns its ConfState and peer inventory. Treat both as immutable
// after the owner transition; persistence and publication remain synchronous.
type configApplyPlan struct {
	index        uint64
	previousConf *raftpb.ConfState
	confState    raftpb.ConfState
	peers        []Peer
	learners     raftengine.MVCCLearnerConfiguration
}

func addedMVCCLearners(before raftengine.NativeConfiguration, after []uint64) []uint64 {
	var added []uint64
	for _, peer := range after {
		if !nativeConfigurationContains(before, peer) {
			added = append(added, peer)
		}
	}
	return added
}

func (e *Engine) transitionNativeConfiguration(index uint64, cc raftpb.ConfChangeI) (configApplyPlan, error) {
	previousConf := e.mvccPeerConf.Load()
	before := e.captureMVCCConfigurationPredecessor()
	changed, err := e.applyNativeConfChange(cc, index)
	if err != nil {
		return configApplyPlan{}, err
	}
	plan := configApplyPlan{previousConf: previousConf, index: index, confState: confStateValue(proto.CloneOf(changed))}
	plan.learners.Added = addedMVCCLearners(*before, changed.GetLearners())
	if e.peerMVCCAuth != nil && !e.UsesProtectedMembership() && isSimpleMVCCPromotion(cc.AsV2()) {
		plan.learners.Promotion = mvccPromotionTransition(before, mvccPromotionConfig(changed, index))
	}
	return plan, nil
}

func (e *Engine) transitionConfChange(index uint64, cc raftpb.ConfChange) (configApplyPlan, error) {
	if err := e.beforeConfigurationChange(); err != nil {
		return configApplyPlan{}, err
	}
	if err := e.ensureSnapshotConfigurationHistory(); err != nil {
		return configApplyPlan{}, err
	}
	plan, err := e.transitionNativeConfiguration(index, &cc)
	if err != nil {
		return configApplyPlan{}, err
	}
	// Replaying a prefix already covered by the peers file may temporarily
	// refer to members that the durable inventory has since removed.
	if index <= e.persistedPeersIndex && e.storagePipeline == nil {
		return plan, nil
	}
	plan.peers, err = e.nextPeersAfterConfigChange(cc.GetType(), cc.GetNodeId(), cc.GetContext(), plan.confState)
	if err != nil {
		return configApplyPlan{}, errors.Wrapf(err, "build peer inventory for config change index=%d", index)
	}
	return plan, nil
}

func (e *Engine) transitionConfChangeV2(index uint64, cc raftpb.ConfChangeV2) (configApplyPlan, error) {
	if err := e.beforeConfigurationChange(); err != nil {
		return configApplyPlan{}, err
	}
	if err := e.ensureSnapshotConfigurationHistory(); err != nil {
		return configApplyPlan{}, err
	}
	plan, err := e.transitionNativeConfiguration(index, &cc)
	if err != nil {
		return configApplyPlan{}, err
	}
	// Replaying a prefix already covered by the peers file may temporarily
	// refer to members that the durable inventory has since removed.
	if index <= e.persistedPeersIndex && e.storagePipeline == nil {
		return plan, nil
	}
	plan.peers, err = e.nextPeersAfterConfigChangeV2(cc, plan.confState)
	if err != nil {
		return configApplyPlan{}, errors.Wrapf(err, "build peer inventory for config change v2 index=%d", index)
	}
	return plan, nil
}

func (e *Engine) persistConfigApplyPlan(plan configApplyPlan) error {
	// Ready saves the committed entries before apply, but a commit-only
	// HardState update need not fsync. Make it durable before the FSM journal
	// or peers file can advertise the new configuration.
	if plan.index > e.persistedPeersIndex && e.persist != nil {
		if err := e.persist.Sync(); err != nil {
			return errors.Wrap(err, "sync committed configuration")
		}
	}
	if err := recordNamespaceConfigurationChange(e.fsm, plan.index, plan.confState, plan.learners); err != nil {
		return err
	}
	if plan.index <= e.persistedPeersIndex || e.stageStartupReplayPeers(plan) {
		return nil
	}
	if err := writeCurrentPersistedPeers(e.dataDir, plan.index, plan.peers); err != nil {
		return err
	}
	e.persistedPeersIndex = plan.index
	return nil
}

func (e *Engine) recordFSMConfiguration(index uint64, state raftpb.ConfState) error {
	return recordNamespaceConfiguration(e.fsm, index, state)
}

func (e *Engine) AppliedConfigurationIndex() (uint64, bool) {
	aware, ok := e.fsm.(raftengine.AppliedConfigurationAware)
	if !ok {
		return 0, false
	}
	index := aware.AppliedConfigurationIndex()
	return index, index != 0
}

// applyNormalEntry retains the decode/unwrap/Apply-only entry point. Committed
// apply uses the same execution helper plus HaltApply validation and owner
// publication, rather than publishing from this method.
func (e *Engine) applyNormalEntry(entry raftpb.Entry, dropIfNonVolatile bool) (any, error) {
	return e.prepareNormalApply(entry, dropIfNonVolatile).applyNormalEntry()
}

func (e *Engine) deliverApplyIdentity(entry *raftpb.Entry, payload []byte) func() {
	if aware, ok := e.fsm.(raftengine.ApplyEntryIdentityAware); ok {
		aware.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(
			entry.GetIndex(), entry.GetTerm(), int32(entry.GetType()), payload,
		))
		return aware.ClearApplyEntryIdentity
	}
	if aware, ok := e.fsm.(raftengine.ApplyIndexAware); ok {
		aware.SetApplyIndex(entry.GetIndex())
	}
	return func() {}
}

// isVolatilePayload classifies only cleartext, after any unwrap. FSMs without
// the opt-in classifier drop all duplicates.
func isVolatilePayload(fsm StateMachine, payload []byte) bool {
	classifier, ok := fsm.(raftengine.VolatileEntryClassifier)
	if !ok {
		return false
	}
	return classifier.IsVolatileOnlyPayload(payload)
}

func (e *Engine) resolveProposal(commitIndex uint64, data []byte, response any) {
	id, payload, ok := decodeProposalEnvelope(data)
	if !ok {
		return
	}
	req, ok, mismatched := e.popPendingProposalMatching(id, sha256.Sum256(payload))
	if mismatched {
		slog.Warn("raft proposal receipt payload mismatch",
			slog.Uint64("group_id", e.groupID),
			slog.Uint64("proposal_id", id), slog.Uint64("entry_index", commitIndex))
	}
	if !ok {
		return
	}
	if rawtrace.Enabled() {
		slog.Warn("raft proposal receipt trace",
			slog.Uint64("group_id", e.groupID),
			slog.Uint64("proposal_id", id),
			slog.Uint64("entry_index", commitIndex),
			slog.Bool("apply_response_nil", response == nil),
		)
	}
	req.done <- proposalResult{
		result: &raftengine.ProposalResult{
			CommitIndex: commitIndex,
			Response:    response,
		},
	}
}

// A proposal ID is local to an engine process. An entry from another leader
// can carry the same ID, so the applied payload must also match before the
// waiting caller receives a success receipt.
func (e *Engine) popPendingProposalMatching(id uint64, digest [32]byte) (proposalRequest, bool, bool) {
	e.pending.Lock()
	defer e.pending.Unlock()
	req, ok := e.pendingProposals[id]
	if !ok {
		return proposalRequest{}, false, false
	}
	// Zero is reserved for legacy in-package fixtures. Production proposals
	// always receive a digest in ownedNativeProposal.
	if req.payloadDigest != ([32]byte{}) && req.payloadDigest != digest {
		return proposalRequest{}, false, true
	}
	delete(e.pendingProposals, id)
	return req, true, false
}

// applyConfigChange runs the four-step apply-loop sequence from
// docs/design/2026_04_26_implemented_raft_learner.md §4.2 edit 4:
//  1. recompute e.voterCount, e.isLearnerNode from confState
//  2. upsertPeer / removePeer (mutates e.peers; may read e.voterCount)
//  3. rebuild e.config.Servers via configurationFromConfState(e.peers, confState)
//  4. configIndex / pending-config bookkeeping
//
// All four steps run on the single-threaded apply loop, so no extra
// synchronization is needed.
func (e *Engine) applyConfigChange(changeType raftpb.ConfChangeType, nodeID uint64, context []byte, index, term uint64, confState raftpb.ConfState) {
	e.publishConfigChange(changeType, nodeID, context, index, term, confState)
	e.clearPendingConfChange(index)
	e.setApplied(index)
	e.resolveConfigChange(index, context)
	e.alarmIfJoinedAsVoter(confState)
}

func (e *Engine) publishConfigChange(changeType raftpb.ConfChangeType, nodeID uint64, context []byte, index, term uint64, confState raftpb.ConfState) {
	e.refreshVoterCache(confState)
	e.applyConfigPeerChange(changeType, nodeID, context, term)
	e.refreshConfigServers(confState)
	e.setConfigIndex(index)
	e.invalidateTTLInlineRecoveryProof()
}

func (e *Engine) applyConfigChangeV2(cc raftpb.ConfChangeV2, index, term uint64, confState raftpb.ConfState) {
	e.publishConfigChangeV2(cc, index, term, confState)
	e.clearPendingConfChange(index)
	e.setApplied(index)
	e.resolveConfigChange(index, cc.GetContext())
	e.alarmIfJoinedAsVoter(confState)
}

func (e *Engine) publishConfigChangeV2(cc raftpb.ConfChangeV2, index, term uint64, confState raftpb.ConfState) {
	e.refreshVoterCache(confState)
	for _, change := range cc.GetChanges() {
		e.applyConfigPeerChange(change.GetType(), change.GetNodeId(), cc.GetContext(), term)
	}
	e.refreshConfigServers(confState)
	e.setConfigIndex(index)
	e.invalidateTTLInlineRecoveryProof()
}

func (e *Engine) invalidateTTLInlineRecoveryProof() {
	if aware, ok := e.fsm.(interface{ InvalidateTTLInlineRecoveryProof() }); ok {
		aware.InvalidateTTLInlineRecoveryProof()
	}
}

// alarmIfJoinedAsVoter implements the operator-alarm semantics from
// docs/design/2026_04_26_implemented_raft_learner.md §4.5: when the
// operator passed --raftJoinAsLearner but a post-apply ConfState
// lists this node as a voter, surface a one-shot ERROR-level
// structured log and bump a metric. The node continues running --
// shutting down would shrink the cluster's effective fault tolerance
// since by the time the conf change has applied, the local node
// already counts toward the voter quorum.
func (e *Engine) alarmIfJoinedAsVoter(confState raftpb.ConfState) {
	if !e.joinAsLearner {
		return
	}
	if !nodeInVoters(confState, e.nodeID) {
		return
	}
	if !e.joinAlarmFired.CompareAndSwap(false, true) {
		return
	}
	joinRoleViolationCount.Add(1)
	slog.Error("etcd raft join-as-learner alarm: local node was added as voter, expected learner",
		slog.String("local_id", e.localID),
		slog.Uint64("node_id", e.nodeID),
		slog.Any("voters", confState.Voters),
		slog.Any("learners", confState.Learners),
	)
}

func nodeInVoters(confState raftpb.ConfState, nodeID uint64) bool {
	for _, id := range confState.Voters {
		if id == nodeID {
			return true
		}
	}
	return false
}

// refreshVoterCache rebuilds the voterCount / isLearnerNode cache
// from the post-change ConfState. Called from the apply loop only.
// The map is rebuilt from scratch — never patched — so promotion of a
// learner cannot leak a stale isLearnerNode[id]==true entry. See
// docs/design/2026_04_26_implemented_raft_learner.md §4.6.
func (e *Engine) refreshVoterCache(confState raftpb.ConfState) {
	e.mu.Lock()
	e.ackTracker.reset()
	e.singleNodeLeaderAckMonoNs.Store(0)
	e.voterCount = len(confState.Voters)
	e.isLearnerNode = learnerSetFromConfState(confState)
	e.redisFenceGCJointConfig = redisFenceGCJoint(confState)
	e.mu.Unlock()
	if e.peerMVCCAuth != nil && !e.UsesProtectedMembership() {
		e.mvccPeerConf.Store(proto.CloneOf(&confState))
		e.mvccPeerView.Store(nil)
	}
}

// refreshConfigServers rebuilds e.config.Servers from the post-change
// ConfState and the current address-cache map. Called after the
// per-peer cleanup helpers (upsertPeer / removePeer) so that
// configurationFromConfState observes the post-cleanup e.peers map.
func (e *Engine) refreshConfigServers(confState raftpb.ConfState) {
	e.mu.Lock()
	e.config = configurationFromConfState(e.peers, confState)
	e.mu.Unlock()
}

func (e *Engine) applyConfigPeerChange(changeType raftpb.ConfChangeType, nodeID uint64, context []byte, term uint64) {
	peer, ok := decodeConfChangePeerContext(nodeID, context)
	switch changeType {
	case raftpb.ConfChangeAddNode, raftpb.ConfChangeAddLearnerNode, raftpb.ConfChangeUpdateNode:
		if confChangeUpdatesAddress(changeType, context) {
			e.applyUpdatedPeer(peer, ok, term)
		} else {
			e.applyAddedPeer(nodeID, peer, ok)
		}
	case raftpb.ConfChangeRemoveNode:
		e.applyRemovedPeer(nodeID, peer, ok)
	}
}

func (e *Engine) applyAddedPeer(nodeID uint64, peer Peer, ok bool) {
	if ok {
		e.upsertPeer(peer)
		return
	}
	if nodeID == 0 || e.hasPeer(nodeID) {
		return
	}
	e.upsertPeer(Peer{
		NodeID: nodeID,
		ID:     strconv.FormatUint(nodeID, 10),
	})
}

func (e *Engine) applyRemovedPeer(nodeID uint64, peer Peer, ok bool) {
	if ok && peer.NodeID != 0 {
		e.removePeer(peer.NodeID)
		if peer.NodeID == e.nodeID {
			e.requestShutdown()
		}
		return
	}
	if nodeID != 0 {
		e.removePeer(nodeID)
		if nodeID == e.nodeID {
			e.requestShutdown()
		}
	}
}

func (e *Engine) applyUpdatedPeer(peer Peer, ok bool, term uint64) {
	if !ok {
		return
	}
	if !e.requiresMVCCSnapshotRoutes() {
		term = 0
	}
	e.publishCommittedAddressUpdate(peer, term)
}

func (e *Engine) publishCommittedAddressUpdate(peer Peer, term uint64) {
	if term != 0 && peer.NodeID == e.nodeID && peer.Address != "" {
		// Startup replay uses the configured listener. A live
		// address update replaces its outbound advertisement.
		select {
		case <-e.startedCh:
			e.mvccSelfAddress = peer.Address
		default:
		}
	}
	e.publishCommittedPeer(peer, term)
}

func applyConfigPeerChangeToMap(peers map[uint64]Peer, changeType raftpb.ConfChangeType, nodeID uint64, context []byte) {
	peer, ok := decodeConfChangePeerContext(nodeID, context)
	switch changeType {
	case raftpb.ConfChangeAddNode:
		applyAddedPeerToMap(peers, nodeID, peer, ok)
	case raftpb.ConfChangeRemoveNode:
		applyRemovedPeerToMap(peers, nodeID, peer, ok)
	case raftpb.ConfChangeUpdateNode:
		applyUpdatedPeerToMap(peers, peer, ok)
	case raftpb.ConfChangeAddLearnerNode:
		// Persist learner metadata if it appears in a replayed log so a future
		// learner-aware restart path still has the full peer inventory on disk.
		// The current runtime still rejects learner conf states during startup.
		applyAddedPeerToMap(peers, nodeID, peer, ok)
	}
}

func decodeConfChangePeerContext(nodeID uint64, context []byte) (Peer, bool) {
	_, peer, ok := decodeConfChangeContext(context)
	if !ok {
		return Peer{}, false
	}
	if nodeID != 0 && peer.NodeID != 0 && peer.NodeID != nodeID {
		return Peer{}, false
	}
	return peer, true
}

func applyAddedPeerToMap(peers map[uint64]Peer, nodeID uint64, peer Peer, ok bool) {
	if ok {
		upsertPeerInMap(peers, peer)
		return
	}
	if nodeID != 0 && !hasPeerInMap(peers, nodeID) {
		upsertPeerInMap(peers, Peer{
			NodeID: nodeID,
			ID:     strconv.FormatUint(nodeID, 10),
		})
	}
}

func applyRemovedPeerToMap(peers map[uint64]Peer, nodeID uint64, peer Peer, ok bool) {
	if ok && peer.NodeID != 0 {
		removePeerFromMap(peers, peer.NodeID)
		return
	}
	if nodeID != 0 {
		removePeerFromMap(peers, nodeID)
	}
}

func applyUpdatedPeerToMap(peers map[uint64]Peer, peer Peer, ok bool) {
	if ok {
		upsertPeerInMap(peers, peer)
	}
}

// readFSMPayloadLocked reads the FSM snapshot payload for the given index while
// holding snapshotMu, preventing concurrent purge from removing the file.
func (e *Engine) readFSMPayloadLocked(index uint64) ([]byte, error) {
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	return readFSMSnapshotPayload(fsmSnapPath(e.fsmSnapDir, index))
}

// openFSMPayloadLocked opens the .fsm payload file for the given index, holding
// snapshotMu only for the duration of os.Open. Once the file descriptor is
// obtained, Unix semantics guarantee it remains readable even after
// purgeOldSnapshotFiles unlinks the file, so the lock can be released before
// the fstat call. The caller must close the returned ReadCloser.
func (e *Engine) openFSMPayloadLocked(index uint64) (io.ReadCloser, error) {
	path := fsmSnapPath(e.fsmSnapDir, index)
	e.snapshotMu.Lock()
	f, err := openFSMSnapshotFile(path)
	e.snapshotMu.Unlock()
	if err != nil {
		return nil, err
	}
	return openFSMPayloadFromFD(f)
}

func (e *Engine) prepareFSMSnapshotWriteLocked(index uint64) error {
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	return e.prepareFSMSnapshotWrite(index)
}

func (e *Engine) prepareFSMSnapshotWrite(index uint64) error {
	snapDir := filepath.Join(e.dataDir, snapDirName)
	if err := e.removeUnreferencedFSMSnapshot(index, snapDir); err != nil {
		return err
	}
	return prepareFSMSnapshotWriteProtected(snapDir, e.fsmSnapDir, index, e.protectedReceivedFSMSnapshotIndexesLocked())
}

func (e *Engine) removeUnreferencedFSMSnapshot(index uint64, snapDir string) error {
	storage := e.publishedStorage()
	if e.fsmSnapDir == "" || e.protectedReceivedFSMSnaps[index] > 0 || storage == nil {
		return nil
	}
	current, err := installedSnapshotReference(storage)
	if err != nil {
		return err
	}
	if index <= current.metadata.GetIndex() {
		return nil
	}
	live, err := collectLiveSnapIndexes(snapDir)
	if err != nil {
		return err
	}
	if live[index] {
		return nil
	}
	err = os.Remove(fsmSnapPath(e.fsmSnapDir, index))
	if err != nil && !os.IsNotExist(err) {
		return errors.WithStack(err)
	}
	return nil
}

func (e *Engine) protectReceivedFSMSnapshot(index uint64) bool {
	if index == 0 {
		return false
	}
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	return e.protectReceivedFSMSnapshotLocked(index)
}

func (e *Engine) protectReceivedFSMSnapshotLocked(index uint64) bool {
	if !e.canProtectReceivedFSMSnapshotLocked(index) {
		return false
	}
	if e.protectedReceivedFSMSnaps == nil {
		e.protectedReceivedFSMSnaps = make(map[uint64]int, 1)
	}
	e.protectedReceivedFSMSnaps[index]++
	return true
}

func (e *Engine) canProtectReceivedFSMSnapshotLocked(index uint64) bool {
	if index <= e.appliedIndex.Load() || e.protectedReceivedFSMSnaps[index] > 0 {
		return false
	}
	storage := e.publishedStorage()
	if storage == nil {
		return true
	}
	current, err := installedSnapshotReference(storage)
	return err == nil && index > current.metadata.GetIndex()
}

func (e *Engine) unprotectReceivedFSMSnapshot(index uint64) {
	if index == 0 {
		return
	}
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	e.unprotectReceivedFSMSnapshotLocked(index)
}

func (e *Engine) unprotectReceivedFSMSnapshotLocked(index uint64) {
	if e.receivedLeases[index] != nil || e.protectedReceivedFSMSnaps == nil {
		return
	}
	count := e.protectedReceivedFSMSnaps[index]
	if count <= 1 {
		e.releaseReceivedPinLocked(index)
		return
	}
	e.protectedReceivedFSMSnaps[index] = count - 1
}

func (e *Engine) releaseReceivedPinLocked(index uint64) {
	delete(e.protectedReceivedFSMSnaps, index)
	if capture := e.pendingLocalSnapshot; capture != nil && capture.index == index {
		capture.wakePublisher()
	}
}

func (e *Engine) releaseProtectedReceivedFSMSnapshotsUpToLocked(index uint64) {
	if e.protectedReceivedFSMSnaps == nil {
		return
	}
	for protectedIndex := range e.protectedReceivedFSMSnaps {
		if protectedIndex <= index && e.receivedLeases[protectedIndex] == nil {
			e.releaseReceivedPinLocked(protectedIndex)
		}
	}
}

func (e *Engine) releaseProtectedReceivedFSMSnapshotsUpTo(index uint64) {
	if index == 0 {
		return
	}
	if !e.snapshotMu.TryLock() {
		e.scheduleProtectedReceivedFSMSnapshotRelease(index)
		return
	}
	defer e.snapshotMu.Unlock()
	e.releaseProtectedReceivedFSMSnapshotsUpToLocked(index)
}

func (e *Engine) scheduleProtectedReceivedFSMSnapshotRelease(index uint64) {
	for {
		prev := e.pendingReceivedFSMReleaseIndex.Load()
		if index <= prev {
			break
		}
		if e.pendingReceivedFSMReleaseIndex.CompareAndSwap(prev, index) {
			break
		}
	}
	if e.pendingReceivedFSMReleaseRun.CompareAndSwap(false, true) {
		go e.drainPendingProtectedReceivedFSMSnapshotRelease()
	}
}

func (e *Engine) drainPendingProtectedReceivedFSMSnapshotRelease() {
	for {
		index := e.pendingReceivedFSMReleaseIndex.Swap(0)
		if index != 0 {
			e.snapshotMu.Lock()
			e.releaseProtectedReceivedFSMSnapshotsUpToLocked(index)
			e.snapshotMu.Unlock()
		}

		e.pendingReceivedFSMReleaseRun.Store(false)
		if e.pendingReceivedFSMReleaseIndex.Load() == 0 {
			return
		}
		if !e.pendingReceivedFSMReleaseRun.CompareAndSwap(false, true) {
			return
		}
	}
}

func (e *Engine) unprotectReceivedFSMSnapshotTokenIfApplied(msg raftpb.Message) {
	index, ok := receivedFSMSnapshotTokenIndex(msg)
	if !ok || index > e.appliedIndex.Load() {
		return
	}
	e.unprotectReceivedFSMSnapshot(index)
}

func receivedFSMSnapshotCommitted(msg raftpb.Message, committedIndex uint64) bool {
	index, ok := receivedFSMSnapshotTokenIndex(msg)
	return ok && index <= committedIndex
}

func (e *Engine) discardSnapshotStep(msg raftpb.Message) {
	if e.steppedLease != nil {
		e.finishReceivedLease(e.steppedLease, false)
		e.steppedLease = nil
		return
	}
	e.removeReceivedFSMSnapshotToken(msg)
	e.unprotectReceivedFSMSnapshotToken(msg)
}

func (e *Engine) trackReceivedFSMSnapshotStep(msg raftpb.Message) {
	index, ok := receivedFSMSnapshotTokenIndex(msg)
	if !ok || index <= e.appliedIndex.Load() {
		return
	}
	if e.pendingReceivedFSMSnapshotStep == nil {
		e.pendingReceivedFSMSnapshotStep = make(map[uint64]int, 1)
	}
	e.pendingReceivedFSMSnapshotStep[index]++
}

func (e *Engine) releaseIgnoredReceivedFSMSnapshotSteps(rd etcdraft.Ready) {
	if e.steppedLease != nil {
		// Snapshot Ready resolved its lease under snapshotMu. A successful
		// Ready still carrying a stepped lease omitted that snapshot.
		e.finishReceivedLease(e.steppedLease, false)
		e.steppedLease = nil
	}
	if len(e.pendingReceivedFSMSnapshotStep) == 0 {
		return
	}
	readySnapshotIndex := uint64(0)
	if !etcdraft.IsEmptySnap(rd.Snapshot) {
		readySnapshotIndex = snapshotIndex(rd.Snapshot)
	}
	for index, count := range e.pendingReceivedFSMSnapshotStep {
		delete(e.pendingReceivedFSMSnapshotStep, index)
		if index == readySnapshotIndex {
			continue
		}
		e.removeReceivedFSMSnapshotIndex(index)
		for i := 0; i < count; i++ {
			e.unprotectReceivedFSMSnapshot(index)
		}
	}
}

func (e *Engine) unprotectReceivedFSMSnapshotToken(msg raftpb.Message) {
	index, ok := receivedFSMSnapshotTokenIndex(msg)
	if !ok {
		return
	}
	e.unprotectReceivedFSMSnapshot(index)
}

func (e *Engine) removeReceivedFSMSnapshotToken(msg raftpb.Message) {
	if msg.GetSnapshot().GetMetadata() == nil {
		return
	}
	index, ok := receivedFSMSnapshotTokenIndex(msg)
	if !ok {
		return
	}
	e.removeReceivedFSMSnapshotIndex(index)
}

func (e *Engine) removeReceivedFSMSnapshotIndex(index uint64) {
	if e == nil || e.fsmSnapDir == "" || index == 0 {
		return
	}
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	if e.receivedLeases[index] != nil {
		return
	}
	e.removeUnreferencedReceivedPathLocked(index)
}

func receivedFSMSnapshotTokenIndex(msg raftpb.Message) (uint64, bool) {
	if msg.GetType() != raftpb.MsgSnap || msg.GetSnapshot() == nil || !isSnapshotToken(msg.GetSnapshot().GetData()) {
		return 0, false
	}
	tok, err := decodeSnapshotToken(msg.GetSnapshot().GetData())
	if err != nil || tok.Index == 0 {
		return 0, false
	}
	if meta := msg.GetSnapshot().GetMetadata(); meta != nil && tok.Index != meta.GetIndex() {
		return 0, false
	}
	return tok.Index, true
}

func (e *Engine) protectedReceivedFSMSnapshotIndexesLocked() map[uint64]bool {
	if len(e.protectedReceivedFSMSnaps) == 0 {
		return nil
	}
	indexes := make(map[uint64]bool, len(e.protectedReceivedFSMSnaps))
	for index := range e.protectedReceivedFSMSnaps {
		indexes[index] = true
	}
	return indexes
}

// setDurableAppliedIndex pins the FSM's durable applied index to a
// known raft log index. FSMs that do not expose
// raftengine.AppliedIndexWriter silently no-op; the skip optimisation
// falls back to full restore for them (legacy test fakes, in-memory
// backends).
func (e *Engine) setDurableAppliedIndex(index uint64) error {
	w, ok := e.fsm.(raftengine.AppliedIndexWriter)
	if !ok {
		return nil
	}
	return errors.WithStack(w.SetDurableAppliedIndex(index))
}

// bumpDurableAppliedIndexBeforeSave pins the FSM's durable applied
// index to `index` BEFORE the engine calls persist.SaveSnap, so a
// successful snapshot persist always implies LastAppliedIndex >=
// snap.Metadata.Index — closes the HLC-lease-only / encryption-only
// fallback (PR #910 design §6).
//
// pebble.Sync is forced on the writer side regardless of
// ELASTICKV_FSM_SYNC_MODE — once persist.SaveSnap returns, WAL
// compaction discards every log entry at or before snap.Metadata.Index,
// so there is no source to replay the meta key bump from.
func (e *Engine) bumpDurableAppliedIndexBeforeSave(index uint64) error {
	return e.setDurableAppliedIndex(index)
}

func (e *Engine) persistStartupAppliedIndex() error {
	if e.applied == 0 {
		return nil
	}
	return e.setDurableAppliedIndex(e.applied)
}

func needsPreCampaignRecovery(fsm StateMachine) bool {
	required, ok := fsm.(interface{ RequiresPreCampaignRecovery() bool })
	return ok && required.RequiresPreCampaignRecovery()
}

func (e *Engine) finishStartupRecovery() error {
	if needsPreCampaignRecovery(e.fsm) {
		return syncStartupRecovery(e.persist, e.fsm, e.dataDir)
	}
	return completeStartupRecovery(e.persist, e.fsm, e.dataDir, e.applied)
}

func completeStartupRecovery(persist etcdstorage.Storage, fsm StateMachine, dir string, index uint64) error {
	if err := syncStartupRecovery(persist, fsm, dir); err != nil {
		return err
	}
	if native, ok := persist.(*nativeRaftStorage); ok && native.mvccJournal != nil && native.mvccJournal.current.waitingLearner() {
		if index != 0 {
			return errors.New("waiting learner has no verified empty FSM")
		}
		return nil
	}
	completer, ok := fsm.(raftengine.StartupRecoveryCompleter)
	if !ok {
		return nil
	}
	changed, err := completer.CompleteRaftStartupRecovery(context.Background(), index)
	if err != nil {
		return errors.Wrap(err, "complete recovered FSM before Raft ingress")
	}
	if !changed {
		return nil
	}
	return syncStartupRecovery(nil, fsm, dir)
}

func syncStartupRecovery(persist etcdstorage.Storage, fsm StateMachine, dataDir string) error {
	syncer, _ := fsm.(raftengine.StartupSyncer)
	return syncStartupRecoveryWith(persist, syncer, dataDir)
}

func syncStartupRecoveryWith(persist etcdstorage.Storage, syncer raftengine.StartupSyncer, dataDir string) error {
	if persist != nil {
		if err := persist.Sync(); err != nil {
			return errors.Wrap(err, "sync startup Raft WAL")
		}
	}
	if syncer != nil {
		if err := syncer.SyncRaftStartup(); err != nil {
			return errors.Wrap(err, "sync startup FSM")
		}
	}
	if dataDir == "" {
		return nil
	}
	for _, dir := range []string{walDirName, snapDirName, fsmSnapDirName} {
		if err := syncDirIfExists(filepath.Join(dataDir, dir)); err != nil {
			return errors.Wrapf(err, "sync startup Raft directory %s", dir)
		}
	}
	return errors.Wrap(syncDir(dataDir), "sync startup Raft data directory")
}

// persistReceivedSnapshotAppliedIndex runs only after persistReadyToWAL has
// saved the incoming raft snapshot. A crash before this point must fall back to
// a full FSM restore instead of letting the FSM meta index get ahead of the
// local durable raft snapshot.
func (e *Engine) persistReceivedSnapshotAppliedIndex(snapshot *raftpb.Snapshot) error {
	if etcdraft.IsEmptySnap(snapshot) {
		return nil
	}
	index := snapshot.GetMetadata().GetIndex()
	if index == 0 {
		return nil
	}
	if err := e.setDurableAppliedIndex(index); err != nil {
		return errors.Wrapf(err, "persist durable applied index from snapshot index=%d", index)
	}
	return nil
}

func (e *Engine) handleReadStates(states []etcdraft.ReadState) {
	for _, state := range states {
		id, ok := decodeReadContext(state.RequestCtx)
		if !ok {
			continue
		}
		e.recordReadIndex(id, state.Index)
	}
}

func (e *Engine) resolveReadyReads() {
	if e.configurationTransition.Load() || e.snapshotTransition.Load() {
		return
	}
	for _, req := range e.readyReads(e.applied) {
		req.done <- readResult{index: req.target}
	}
}

// peerProgress snapshots the leader's replication tracker.
//
// Only the leader tracks progress, so a follower returns nil rather
// than an empty map: the two would otherwise be indistinguishable, and
// an operator reading an empty map on a follower could conclude the
// cluster has no peers.
//
// rawNode.WithProgress is used instead of rawNode.Status() because
// this runs on every Ready: Status() deep-copies the whole progress
// map plus the config, while WithProgress visits in place and lets us
// allocate exactly one small map sized to the peer count.
func (e *Engine) peerProgress(state raftengine.State) map[uint64]raftengine.PeerProgress {
	if state != raftengine.StateLeader {
		return nil
	}
	// Allocated up front, not lazily inside the visitor: a
	// single-node leader visits only itself, which is skipped, and a
	// lazily-built map would leave a healthy peerless leader
	// reporting nil — indistinguishable from a follower to any
	// consumer testing PerPeer == nil.
	out := make(map[uint64]raftengine.PeerProgress)
	e.rawNode.WithProgress(func(id uint64, _ etcdraft.ProgressType, pr tracker.Progress) {
		if id == e.nodeID {
			// The leader's own entry tracks itself; operators care
			// about remote replicas.
			return
		}
		e.mu.RLock()
		peerID := e.peers[id].ID
		e.mu.RUnlock()
		out[id] = raftengine.PeerProgress{
			ID:           peerID,
			Match:        pr.Match,
			Next:         pr.Next,
			IsLearner:    pr.IsLearner,
			RecentActive: pr.RecentActive,
		}
	})
	return out
}

func (e *Engine) refreshStatus() {
	if e.storagePipeline != nil && !e.storagePipeline.started {
		return
	}
	before, status := e.observeNativeStatus()
	e.publishStatus(before, status)
	if e.leadershipLossPending {
		e.leadershipLossPending = false
		// These proposals passed the pre-append leader check and may have
		// entered the replicated log. Their outcome is unknown to this node.
		e.failPending(errors.WithStack(raftengine.ErrLeadershipLost))
	}
}

func (e *Engine) observeNativeStatus() (raftengine.State, raftengine.Status) {
	e.mu.RLock()
	oldStatus := e.status
	numPeers := numRemoteServers(e.config.Servers, e.localID)
	e.mu.RUnlock()
	basic := e.rawNode.BasicStatus()
	e.expireUncommittedMVCCRoutes(basic)
	lastLogIndex, _ := e.storage.LastIndex()
	lastSnapshotIndex, _ := e.storedSnapshotIndex()
	state := translateState(basic.RaftState)
	leader := e.leaderInfo(basic.Lead)
	publishedApplied := e.appliedIndex.Load()

	status := raftengine.Status{
		State:              state,
		Leader:             leader,
		Term:               basic.GetTerm(),
		CommitIndex:        basic.GetCommit(),
		AppliedIndex:       publishedApplied,
		LastLogIndex:       lastLogIndex,
		LastSnapshotIndex:  lastSnapshotIndex,
		FSMPending:         pendingEntries(basic.GetCommit(), publishedApplied),
		NumPeers:           numPeers,
		LastContact:        lastContactFor(state, basic.Lead, e.lastLeaderContactFrom, e.lastLeaderContactAt),
		ConfigurationIndex: e.currentConfigIndex(),
		LeadTransferee:     basic.LeadTransferee,
		PendingConfChange:  e.hasPendingConfChange(),
		PerPeer:            e.peerProgress(state),
	}

	e.cancelStaleSnapshotWork(state, status.Term)
	e.invalidateChangedStatus(oldStatus, status)
	return oldStatus.State, status
}

func (e *Engine) publishStatus(previous raftengine.State, status raftengine.Status) {
	nativeConfiguration := e.captureApplyNativeConfiguration()
	e.mu.Lock()
	if e.closed {
		status.State = raftengine.StateShutdown
		status.PerPeer = nil
	}
	e.status = status
	e.nativeConfigurationView = nativeConfiguration
	e.statusObservedMonoNs.Store(monoclock.Now().Nanos())
	// Use the voter count, NOT len(e.peers), so a 1-voter + N-learner
	// cluster correctly hits the leader-of-1 fast path: a learner does
	// not vote and is not part of the lease-read denominator. See
	// docs/design/2026_04_26_implemented_raft_learner.md §4.6.
	voterCount := e.voterCount
	e.mu.Unlock()

	e.publishLeaderLease(status, voterCount)

	if status.State == raftengine.StateLeader {
		e.leaderOnce.Do(func() { close(e.leaderReady) })
	}
	if previous != raftengine.StateLeader && status.State == raftengine.StateLeader {
		// Edge: the node has just acquired leadership. Fire the
		// leader-acquired callbacks so per-shard policy hooks
		// (SQS HT-FIFO leadership-refusal §8) can audit the
		// transition before any client request lands. Same
		// non-blocking contract as fireLeaderLossCallbacks.
		e.fireLeaderAcquiredCallbacks()
	}
	if previous == raftengine.StateLeader && status.State != raftengine.StateLeader {
		e.leadershipLossPending = true
		// Drop the per-peer ack map so a future re-election cannot
		// surface a stale majority-ack instant before the new term's
		// heartbeats have actually confirmed liveness.
		e.ackTracker.reset()
		// Notify lease holders so they invalidate any cached lease;
		// without this hook, a former leader keeps serving fast-path
		// reads from local state for up to LeaseDuration after a
		// successor leader is already accepting writes.
		e.fireLeaderLossCallbacks()
	}
}

func (e *Engine) publishLeaderLease(status raftengine.Status, voterCount int) {
	// Keep the lock-free single-node fast path in sync with the current
	// role: populate while leader of a 1-node cluster, clear otherwise
	// (including on leader loss, so LastQuorumAck transitions to the
	// multi-node tracker or zero time atomically).
	// Publish leader state atomically so recordQuorumAck / LastQuorumAck
	// can gate on it without acquiring e.mu. MUST run before the
	// single-node ack store below, otherwise a brand-new leader tick
	// could publish a ack instant while isLeader is still false.
	e.isLeader.Store(status.State == raftengine.StateLeader)

	if status.State == raftengine.StateLeader && voterCount == 1 && !e.redisFenceGCJointConfig {
		e.singleNodeLeaderAckMonoNs.Store(monoclock.Now().Nanos())
	} else {
		e.singleNodeLeaderAckMonoNs.Store(0)
	}
}

// NativeConfigurationSnapshot returns a copied, same-publication native image
// and term. A pending or unpublished configuration change has no usable proof.
func (e *Engine) NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool) {
	if e == nil {
		return raftengine.NativeConfiguration{}, 0, false
	}
	e.mu.RLock()
	view := e.nativeConfigurationView
	status := e.status
	closed := e.closed
	if view == nil || closed || status.State == raftengine.StateShutdown || view.Index != status.ConfigurationIndex {
		e.mu.RUnlock()
		return raftengine.NativeConfiguration{}, 0, false
	}
	copy := *view
	copy.Voters = slices.Clone(view.Voters)
	copy.VotersOutgoing = slices.Clone(view.VotersOutgoing)
	copy.Learners = slices.Clone(view.Learners)
	copy.LearnersNext = slices.Clone(view.LearnersNext)
	copy.Members = slices.Clone(view.Members)
	e.mu.RUnlock()
	if e.currentConfigIndex() != copy.Index {
		return raftengine.NativeConfiguration{}, 0, false
	}
	return copy, status.Term, true
}

func (e *Engine) markStarted() {
	e.startOnce.Do(func() {
		if e.transport != nil {
			if e.requiresMVCCSnapshotRoutes() {
				e.transport.markSnapshotRouteCapabilityReady(e.peerMVCCAuth, e.closeCh)
			}
			e.transport.setStartupIngressBlocked(false)
		}
		close(e.startedCh)
	})
}

func (e *Engine) requestShutdown() {
	e.closeOnce.Do(func() {
		if e.closeCh != nil {
			close(e.closeCh)
		}
	})
}

// publishShutdown revokes leader authority before resource teardown can block.
// It performs no worker join or storage I/O; callbacks must be nonblocking.
func (e *Engine) publishShutdown(err error) bool {
	e.invalidateAdmission()
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return false
	}
	if e.transport != nil && e.requiresMVCCSnapshotRoutes() {
		e.transport.setStartupIngressBlocked(true)
	}
	wasLeader := e.status.State == raftengine.StateLeader
	if err != nil {
		e.runErr = err
		e.readinessFailed.Store(true)
	}
	e.closed = true
	e.status.State = raftengine.StateShutdown
	e.status.PerPeer = nil
	e.isLeader.Store(false)
	e.singleNodeLeaderAckMonoNs.Store(0)
	e.mu.Unlock()
	e.requestShutdown()
	e.ackTracker.reset()
	if wasLeader {
		e.fireLeaderLossCallbacks()
	}
	return true
}

func (e *Engine) shutdown() {
	e.publishShutdown(nil)
	e.finishShutdown(errors.WithStack(errClosed))
}

// finishShutdown joins existing transport/snapshot workers and closes storage.
// A storage pipeline must drain its own actors before entering this phase.
func (e *Engine) finishShutdown(err error) {
	joinedReceivers, plaintext := e.transport.closeSnapshotIngress(e)
	// A registered receiver may need snapshotMu while an export holds it.
	// Cancel the export and dispatch contexts before waiting for either side.
	e.signalDispatchStop()
	e.signalSnapshotStop()
	if joinedReceivers {
		e.closeTransport()
	}
	for _, handler := range plaintext {
		handler.abort()
	}
	for _, handler := range plaintext {
		<-handler.done
	}
	e.dispatchWG.Wait()
	if closeErr := e.joinSnapshotWorker(); closeErr != nil {
		e.mu.Lock()
		if !errors.Is(e.runErr, closeErr) {
			e.runErr = errors.Join(e.runErr, closeErr)
		}
		err = e.runErr
		e.mu.Unlock()
		e.readinessFailed.Store(true)
	}
	if joinedReceivers {
		e.abandonReceivedSnapshots()
	}
	// closeCh fences writers under this mutex. Join the last admitted
	// writer before another engine can acquire the WAL directory.
	e.mvccPromotionProofMu.Lock()
	_ = closePersist(e.persist)
	e.mvccPromotionProofMu.Unlock()
	if !joinedReceivers {
		e.closeTransport()
	}
	e.failPending(err)
	e.pendingProtectedStep = nil
	e.pendingProtectedBatchEvent = nil
	e.syncReplies = nil
}

func (e *Engine) closeTransport() {
	if err := e.transport.Close(); err != nil {
		slog.Warn("etcd raft engine: transport close", "node_id", e.localID, "err", err)
	}
}

func (e *Engine) fail(err error) {
	// Idempotency guard: fail can be invoked from handleStep, which runs inside
	// the main run loop and does not return on error. Without this guard a
	// persistent step error would re-enter fail on every loop iteration,
	// producing a log storm and redundant teardown calls.
	if !e.publishShutdown(err) {
		e.requestShutdown()
		return
	}
	// Revoke authority and signal shutdown before logging can block, but log
	// the fatal cause before worker joins or storage teardown can hide it.
	e.requestShutdown()
	if err != nil {
		slog.Error("etcd raft engine shutting down due to error",
			slog.String("node_id", e.localID),
			slog.Uint64("raft_node_id", e.nodeID),
			slog.Any("err", err),
		)
	}
	e.finishShutdown(e.currentErrorOrClosed())
}

func (e *Engine) failPending(err error) {
	proposals, reads, configs := e.drainPending()
	e.failPendingProtectedBatchEvent(err)
	for _, req := range proposals {
		req.done <- proposalResult{err: err}
	}
	for _, req := range reads {
		req.done <- readResult{err: err}
	}
	for _, req := range configs {
		req.done <- adminResult{err: err}
	}
}

func (e *Engine) storePendingProposal(req proposalRequest) bool {
	req.releaseInput()
	e.pending.Lock()
	defer e.pending.Unlock()
	if err := contextErr(req.ctx); err != nil {
		req.done <- proposalResult{err: err}
		return false
	}
	e.pendingProposals[req.id] = req
	return true
}

func (e *Engine) popPendingProposal(id uint64) (proposalRequest, bool) {
	e.pending.Lock()
	defer e.pending.Unlock()
	req, ok := e.pendingProposals[id]
	if ok {
		delete(e.pendingProposals, id)
	}
	return req, ok
}

func (e *Engine) cancelPendingProposal(id uint64) {
	if id == 0 {
		return
	}
	e.pending.Lock()
	delete(e.pendingProposals, id)
	e.pending.Unlock()
}

func (e *Engine) storePendingRead(req readRequest) bool {
	e.pending.Lock()
	defer e.pending.Unlock()
	if err := contextErr(req.ctx); err != nil {
		req.done <- readResult{err: err}
		return false
	}
	e.pendingReads[req.id] = req
	return true
}

func (e *Engine) pendingRead(id uint64) (readRequest, bool) {
	e.pending.Lock()
	defer e.pending.Unlock()
	req, ok := e.pendingReads[id]
	return req, ok
}

func (e *Engine) cancelPendingRead(id uint64) {
	if id == 0 {
		return
	}
	e.pending.Lock()
	if req := e.pendingReads[id]; req.batch != nil {
		req.batch.remaining--
		if req.batch.remaining == 0 {
			delete(e.pendingReadBatches, req.batch.ids[0])
		}
	}
	delete(e.pendingReads, id)
	e.pending.Unlock()
}

func (e *Engine) storePendingConfig(req adminRequest) error {
	e.pending.Lock()
	defer e.pending.Unlock()
	if len(e.pendingConfigs) >= defaultMaxPendingConfigs {
		return errors.WithStack(errTooManyPendingConfigs)
	}
	e.pendingConfigs[req.id] = req
	return nil
}

func (e *Engine) popPendingConfig(id uint64) (adminRequest, bool) {
	e.pending.Lock()
	defer e.pending.Unlock()
	req, ok := e.pendingConfigs[id]
	if ok {
		delete(e.pendingConfigs, id)
	}
	return req, ok
}

func (e *Engine) cancelPendingConfig(id uint64) {
	if id == 0 {
		return
	}
	e.pending.Lock()
	delete(e.pendingConfigs, id)
	e.pending.Unlock()
}

func (e *Engine) readyReads(applied uint64) []readRequest {
	e.pending.Lock()
	defer e.pending.Unlock()

	ready := make([]readRequest, 0)
	for id, req := range e.pendingReads {
		if req.target == 0 || req.target > applied {
			continue
		}
		delete(e.pendingReads, id)
		ready = append(ready, req)
	}
	return ready
}

func (e *Engine) drainPending() ([]proposalRequest, []readRequest, []adminRequest) {
	e.pending.Lock()
	defer e.pending.Unlock()

	proposals := make([]proposalRequest, 0, len(e.pendingProposals))
	for id, req := range e.pendingProposals {
		delete(e.pendingProposals, id)
		proposals = append(proposals, req)
	}
	reads := make([]readRequest, 0, len(e.pendingReads))
	for id, req := range e.pendingReads {
		delete(e.pendingReads, id)
		reads = append(reads, req)
	}
	clear(e.pendingReadBatches)
	configs := make([]adminRequest, 0, len(e.pendingConfigs))
	for id, req := range e.pendingConfigs {
		delete(e.pendingConfigs, id)
		configs = append(configs, req)
	}
	return proposals, reads, configs
}

func (e *Engine) currentError() error {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.runErr
}

func (e *Engine) currentErrorOrClosed() error {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.runErr != nil {
		return e.runErr
	}
	return errors.WithStack(errClosed)
}

func (e *Engine) currentConfiguration() raftengine.Configuration {
	e.mu.RLock()
	defer e.mu.RUnlock()
	cfg := raftengine.Configuration{
		Servers: append([]raftengine.Server(nil), e.config.Servers...),
	}
	return cfg
}

func (e *Engine) currentConfigIndex() uint64 {
	return e.configIndex.Load()
}

func (e *Engine) markPendingConfChange(index uint64) {
	for {
		current := e.pendingConfChangeIndex.Load()
		if index <= current {
			return
		}
		if e.pendingConfChangeIndex.CompareAndSwap(current, index) {
			return
		}
	}
}

func (e *Engine) clearPendingConfChange(appliedIndex uint64) {
	for {
		current := e.pendingConfChangeIndex.Load()
		if current == 0 || appliedIndex < current {
			return
		}
		if e.pendingConfChangeIndex.CompareAndSwap(current, 0) {
			return
		}
	}
}

func (e *Engine) hasPendingConfChange() bool {
	return e.pendingConfChangeIndex.Load() != 0
}

// reconcilePendingConfChangeFence drops a volatile fence when a later Ready
// proves that the proposal at that index was overwritten after leadership
// loss. A missing index is not enough: the proposal may still live only in
// raft's unstable log, so the fence remains until storage covers the index.
func (e *Engine) reconcilePendingConfChangeFence() error {
	return e.reconcilePendingConfChangeFenceAt(e.appliedIndex.Load())
}

func (e *Engine) reconcilePendingConfChangeFenceAt(applied uint64) error {
	pending := e.pendingConfChangeIndex.Load()
	if pending == 0 {
		return nil
	}
	if e.storage == nil {
		return nil
	}
	if applied >= pending {
		e.clearPendingConfChange(pending)
		return nil
	}
	covered, isConfChange, err := e.persistedPendingConfChange(pending)
	if err != nil {
		return err
	}
	if !covered {
		return nil
	}
	if !isConfChange {
		e.pendingConfChangeIndex.CompareAndSwap(pending, 0)
	}
	return nil
}

func (e *Engine) persistedPendingConfChange(index uint64) (bool, bool, error) {
	firstIndex, err := e.storage.FirstIndex()
	if err != nil {
		return false, false, errors.Wrap(err, "reconcile pending conf-change fence: first index")
	}
	lastIndex, err := e.storage.LastIndex()
	if err != nil {
		return false, false, errors.Wrap(err, "reconcile pending conf-change fence: last index")
	}
	if lastIndex < index {
		return false, false, nil
	}
	if index < firstIndex {
		return true, false, nil
	}
	if index == math.MaxUint64 {
		return false, false, errors.New("reconcile pending conf-change fence: index overflows half-open range")
	}
	entries, err := e.storage.Entries(index, index+1, math.MaxUint64)
	if err != nil {
		return false, false, errors.Wrapf(err, "reconcile pending conf-change fence: entry %d", index)
	}
	if len(entries) != 1 {
		return false, false, errors.Errorf("reconcile pending conf-change fence: expected one entry at %d, got %d", index, len(entries))
	}
	entryType := entries[0].GetType()
	return true, entryType == raftpb.EntryConfChange || entryType == raftpb.EntryConfChangeV2, nil
}

func (e *Engine) shouldCampaignSingleNode() bool {
	// Count VOTERS in the current configuration, not all servers --
	// a learner does not vote and must not block the single-voter
	// fast-path Campaign(). After learner support landed,
	// len(cfg.Servers) includes learners, so the previous check
	// would skip Campaign() in a 1-voter + N-learner cluster on
	// restart and incur a full electionTimeout latency for no
	// reason. See docs/design/2026_04_26_implemented_raft_learner.md
	// §4.6 / §3.3 (the audit of len(e.peers) overloads).
	cfg := e.currentConfiguration()
	var soleVoter raftengine.Server
	voterCount := 0
	for _, s := range cfg.Servers {
		if s.Suffrage != SuffrageVoter {
			continue
		}
		voterCount++
		soleVoter = s
	}
	return voterCount == 1 && soleVoter.ID == e.localID
}

func (e *Engine) resolveMembershipPeer(id, address string) (Peer, error) {
	if e.requiresMVCCSnapshotRoutes() && id != "" && address != "" {
		if peer, ok := e.peerForID(id); ok {
			peer.Address = address
			return peer, nil
		}
	}
	return e.resolveAdminPeer(id, address)
}

func (e *Engine) resolveAdminPeer(id string, address string) (Peer, error) {
	if e.transport != nil {
		if peer, ok := e.transport.peerByIdentity(id, address); ok {
			return peer, nil
		}
	}
	e.mu.RLock()
	for _, peer := range e.peers {
		if id != "" && peer.ID != id {
			continue
		}
		if address != "" && peer.Address != address {
			continue
		}
		e.mu.RUnlock()
		return peer, nil
	}
	e.mu.RUnlock()
	return normalizePeer(Peer{ID: id, Address: address})
}

func (e *Engine) setConfigIndex(index uint64) {
	for {
		current := e.configIndex.Load()
		if index <= current {
			return
		}
		if e.configIndex.CompareAndSwap(current, index) {
			return
		}
	}
}

func (e *Engine) resetSnapshotConfChangeFence() {
	// The snapshot replaced the log and its address inventory. A reply to
	// the previous leader carries its own one-use route across this boundary.
	e.pendingConfChangeIndex.Store(0) // ApplySnapshot discarded the prior suffix.
	if p := e.storagePipeline; p != nil && p.receiving != nil {
		for _, entry := range p.receiving.message.Entries {
			e.restorePendingConfChangeFenceFromEntry(entry)
		}
	}
}

func (e *Engine) setConfigurationFromConfState(conf raftpb.ConfState, index uint64) {
	for id := range e.peers {
		if !slices.Contains(conf.GetVoters(), id) && !slices.Contains(conf.GetLearners(), id) && !slices.Contains(conf.GetVotersOutgoing(), id) && !slices.Contains(conf.GetLearnersNext(), id) {
			e.removePeer(id)
		}
	}
	e.mu.Lock()
	e.config = configurationFromConfState(e.peers, conf)
	e.mu.Unlock()
	e.setConfigIndex(index)
}

func (e *Engine) nextID() uint64 {
	return e.nextRequestID.Add(1)
}

func normalizeOpenConfig(cfg OpenConfig) (OpenConfig, persistedPeers, bool, error) {
	cfg = normalizeIdentity(cfg)
	peers, ok, err := loadPersistedPeersState(cfg.DataDir)
	if err != nil {
		return OpenConfig{}, persistedPeers{}, false, err
	}
	if err := validateBootstrapSeed(peers, ok, cfg.BootstrapSeed); err != nil {
		return OpenConfig{}, persistedPeers{}, false, err
	}
	if ok {
		cfg.Peers = peers.Peers
	}
	cfg = normalizePeersConfig(cfg)
	cfg = normalizeTimingConfig(cfg)
	cfg = normalizeLimitConfig(cfg)
	return cfg, peers, ok, nil
}

func validateBootstrapSeed(persisted persistedPeers, persistedOK bool, configured []Peer) error {
	if !persistedOK || !persisted.BootstrapSeedActive || len(configured) == 0 {
		return nil
	}
	normalizedConfigured, err := normalizePersistedPeers(configured)
	if err != nil {
		return err
	}
	if samePeerList(normalizedConfigured, persisted.BootstrapSeed) {
		return nil
	}
	return errors.Wrapf(errClusterMismatch,
		"bootstrap seed differs from persisted seed: configured=%v persisted=%v",
		normalizedConfigured, persisted.BootstrapSeed)
}

func samePeerList(a, b []Peer) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func validateOpenPeers(snapshot raftpb.Snapshot, peers []Peer, persisted persistedPeers, persistedOK bool) error {
	if len(peers) == 0 {
		return nil
	}
	if snapshot.GetMetadata().GetIndex() == 0 || len(snapshot.GetMetadata().GetConfState().GetVoters()) == 0 {
		return nil
	}
	if !persistedOK {
		return validateConfState(confStateValue(snapshot.GetMetadata().GetConfState()), peers)
	}
	if persisted.Index > snapshot.GetMetadata().GetIndex() {
		return nil
	}
	return validateConfState(confStateValue(snapshot.GetMetadata().GetConfState()), peers)
}

func normalizeIdentity(cfg OpenConfig) OpenConfig {
	if cfg.NodeID == 0 && cfg.LocalID != "" {
		cfg.NodeID = DeriveNodeID(cfg.LocalID)
	}
	if cfg.LocalID == "" && cfg.NodeID != 0 {
		cfg.LocalID = strconv.FormatUint(cfg.NodeID, 10)
	}
	return cfg
}

func normalizePeersConfig(cfg OpenConfig) OpenConfig {
	// Only fill cfg.Peers with a single-peer self-list when an explicit
	// Bootstrap flag was passed. Historically we defaulted to a local-only
	// peer list whenever cfg.Peers was empty, but that silently bypassed the
	// self-bootstrap guard in normalizePeers: a node with a wiped data dir
	// and no persisted peers would arrive here with cfg.Peers empty, get a
	// self-only list injected, and then sail past the len(peers) == 0 guard
	// — the exact split-brain scenario the guard is supposed to prevent.
	// When Bootstrap is false and no persisted peers were loaded,
	// normalizePeers will reject the empty list via errNoPeersConfigured.
	if cfg.Bootstrap && len(cfg.Peers) == 0 && cfg.LocalAddress != "" && cfg.LocalID != "" {
		cfg.Peers = []Peer{{
			NodeID:  cfg.NodeID,
			ID:      cfg.LocalID,
			Address: cfg.LocalAddress,
		}}
	}
	return cfg
}

func normalizeTimingConfig(cfg OpenConfig) OpenConfig {
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = defaultTickInterval
	}
	if cfg.HeartbeatTick <= 0 {
		cfg.HeartbeatTick = defaultHeartbeatTick
	}
	if cfg.ElectionTick <= 0 {
		cfg.ElectionTick = defaultElectionTick
	}
	return cfg
}

func normalizeLimitConfig(cfg OpenConfig) OpenConfig {
	if cfg.MaxInflightMsg <= 0 {
		cfg.MaxInflightMsg = defaultMaxInflightMsg
	}
	if cfg.MaxSizePerMsg == 0 {
		cfg.MaxSizePerMsg = defaultMaxSizePerMsg
	}
	return cfg
}

func inboundQueueCapacity(peerCount, maxInflight int) int {
	if maxInflight <= 0 {
		maxInflight = defaultMaxInflightMsg
	}
	if peerCount < 1 {
		peerCount = 1
	}

	scaled := defaultMaxInflightMsg
	if maxInflight <= defaultMaxInflightMsg && peerCount <= defaultMaxInflightMsg/maxInflight {
		scaled = peerCount * maxInflight
	}
	capacity := max(maxInflight, scaled)
	return max(minInboundQueueCapacity, capacity)
}

func validateConfig(cfg OpenConfig) error {
	if err := validateNativeAdmissionConfig(cfg); err != nil {
		return err
	}
	switch {
	case cfg.NodeID == 0:
		return errors.WithStack(errNodeIDRequired)
	case cfg.DataDir == "":
		return errors.WithStack(errDataDirRequired)
	case cfg.StateMachine == nil:
		return errors.WithStack(errStateMachineUnset)
	case cfg.ElectionTick <= cfg.HeartbeatTick:
		return errors.New("election tick must be greater than heartbeat tick")
	default:
		return nil
	}
}

func translateState(state etcdraft.StateType) raftengine.State {
	switch state {
	case etcdraft.StateFollower:
		return raftengine.StateFollower
	case etcdraft.StatePreCandidate:
		return raftengine.StateCandidate
	case etcdraft.StateCandidate:
		return raftengine.StateCandidate
	case etcdraft.StateLeader:
		return raftengine.StateLeader
	default:
		return raftengine.StateUnknown
	}
}

func pendingEntries(commitIndex uint64, appliedIndex uint64) uint64 {
	if commitIndex <= appliedIndex {
		return 0
	}
	return commitIndex - appliedIndex
}

func maxUint64(left uint64, right uint64) uint64 {
	if left >= right {
		return left
	}
	return right
}

func configurationFromConfState(peers map[uint64]Peer, conf raftpb.ConfState) raftengine.Configuration {
	if len(conf.Voters) == 0 && len(conf.Learners) == 0 {
		return raftengine.Configuration{}
	}

	servers := make([]raftengine.Server, 0, len(conf.Voters)+len(conf.Learners))
	for _, nodeID := range conf.Voters {
		servers = append(servers, configServerForNode(peers, nodeID, SuffrageVoter))
	}
	for _, nodeID := range conf.Learners {
		servers = append(servers, configServerForNode(peers, nodeID, SuffrageLearner))
	}
	return raftengine.Configuration{Servers: servers}
}

func configServerForNode(peers map[uint64]Peer, nodeID uint64, suffrage string) raftengine.Server {
	if peer, ok := peers[nodeID]; ok {
		return raftengine.Server{
			ID:       peer.ID,
			Address:  peer.Address,
			Suffrage: suffrage,
		}
	}
	return raftengine.Server{
		ID:       strconv.FormatUint(nodeID, 10),
		Address:  "",
		Suffrage: suffrage,
	}
}

// learnerSetFromConfState builds the apply-loop-owned isLearnerNode
// cache from a ConfState. Returns nil for an empty / voter-only conf
// state (callers treat nil as "no learners").
func learnerSetFromConfState(conf raftpb.ConfState) map[uint64]bool {
	if len(conf.Learners) == 0 {
		return nil
	}
	out := make(map[uint64]bool, len(conf.Learners))
	for _, nodeID := range conf.Learners {
		out[nodeID] = true
	}
	return out
}

func numRemoteServers(servers []raftengine.Server, localID string) uint64 {
	var count uint64
	for _, server := range servers {
		if server.ID == localID {
			continue
		}
		count++
	}
	return count
}

func lastContactFor(state raftengine.State, leaderNodeID uint64, lastFrom uint64, lastAt time.Time) time.Duration {
	if state == raftengine.StateLeader {
		return 0
	}
	if state != raftengine.StateFollower {
		return unknownLastContact
	}
	if lastAt.IsZero() {
		return unknownLastContact
	}
	if leaderNodeID != 0 && lastFrom != leaderNodeID {
		return unknownLastContact
	}
	return time.Since(lastAt)
}

func contextErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func readyNeedsPersistence(rd etcdraft.Ready) bool {
	return !etcdraft.IsEmptySnap(rd.Snapshot) || len(rd.Entries) > 0 || !etcdraft.IsEmptyHardState(rd.HardState)
}

func maxAppliedIndex(snapshot raftpb.Snapshot) uint64 {
	return snapshot.GetMetadata().GetIndex()
}

func (e *Engine) enqueueStep(ctx context.Context, msg raftpb.Message) error {
	if e.storagePipeline != nil {
		return e.enqueuePipelineStep(ctx, msg)
	}
	ch := e.stepChannelFor(msg.GetType())

	if isBlockingInboundStepMsg(msg.GetType()) {
		return e.enqueueBlockingStep(ctx, ch, msg)
	}

	select {
	case <-ctx.Done():
		return errors.WithStack(ctx.Err())
	case <-e.doneCh:
		return e.currentErrorOrClosed()
	case ch <- msg:
		return nil
	default:
		e.stepQueueFullCount.Add(1)
		return errors.WithStack(errStepQueueFull)
	}
}

func (e *Engine) stepChannelFor(msgType raftpb.MessageType) chan raftpb.Message {
	if isInboundPriorityMsg(msgType) && e.priorityStepCh != nil {
		return e.priorityStepCh
	}
	return e.stepCh
}

func (e *Engine) enqueueBlockingStep(ctx context.Context, ch chan raftpb.Message, msg raftpb.Message) error {
	select {
	case ch <- msg:
		return nil
	default:
		e.stepQueueFullCount.Add(1)
	}

	select {
	case <-ctx.Done():
		return errors.WithStack(ctx.Err())
	case <-e.doneCh:
		return e.currentErrorOrClosed()
	case ch <- msg:
		return nil
	}
}

func (e *Engine) validateInboundSnapshot(snapshot *raftpb.Snapshot) error {
	metadata := snapshot.GetMetadata()
	if !e.requiresMVCCSnapshotRoutes() || len(metadata.ProtoReflect().GetUnknown()) == 0 {
		return validateIncomingSnapshot(snapshot)
	}
	if proto.Size(metadata) > pipelineControlBytes {
		return errors.Wrap(errStorageWorkInvalidReservation, "received snapshot metadata")
	}
	if _, err := readSnapshotAddressUpdates(metadata); err != nil {
		return err
	}
	// Validate the remaining fields under the ordinary snapshot rules. The
	// MVCC frame verifier authenticates the route fences before native Step.
	check := snapshotMetadataOnly(snapshot)
	rewriteSnapshotAddressUpdates(check.Metadata, nil)
	check.Data = snapshot.Data
	return validateIncomingSnapshot(check)
}

func (e *Engine) handleTransportMessage(ctx context.Context, msg raftpb.Message) error {
	if msg.GetType() == raftpb.MsgProp {
		return errors.WithStack(errPeerProposalForbidden)
	}
	if msg.GetType() == raftpb.MsgSnap {
		if err := e.validateInboundSnapshot(msg.Snapshot); err != nil {
			return err
		}
	}
	receive := snapshotReceiveFromContext(ctx, msg)
	if err := e.waitForTransportStart(ctx, receive); err != nil {
		return err
	}
	return e.admitTransportMessage(ctx, msg)
}

func (e *Engine) preflightTransportSnapshot(ctx context.Context, msg raftpb.Message) error {
	select {
	case <-e.closeCh:
		return e.currentErrorOrClosed()
	case <-ctx.Done():
		return errors.WithStack(ctx.Err())
	case <-e.doneCh:
		return e.currentErrorOrClosed()
	case <-e.startedCh:
		frame, err := e.verifyMVCCPeerContext(ctx, msg)
		if err == nil && e.requiresMVCCSnapshotRoutes() {
			if len(frame.SnapshotPeers) == 0 {
				return errors.WithStack(status.Error(codes.FailedPrecondition, "authenticated MVCC snapshot requires a signed peer inventory"))
			}
			sender := Peer{NodeID: msg.GetFrom(), ID: frame.SenderID, Address: frame.SenderAddress}
			return e.verifyMVCCSnapshotRoute(msg.GetSnapshot().GetMetadata().GetConfState(), sender, frame.SnapshotPeers)
		}
		return err
	}
}

func (e *Engine) admitTransportMessage(ctx context.Context, msg raftpb.Message) error {
	frame, err := e.verifyMVCCPeerPayloadFrame(ctx, msg)
	if err != nil {
		return err
	}
	return e.admitVerifiedTransportMessage(ctx, msg, frame)
}

func (e *Engine) admitVerifiedTransportMessage(ctx context.Context, msg raftpb.Message, frame mvccPeerWireContext) error {
	if len(frame.Grants) != 0 {
		if err := e.retainMVCCPromotionGrants(ctx, msg, frame.Grants); err != nil {
			return err
		}
	}
	receive := snapshotReceiveFromContext(ctx, msg)
	if receipt := peersession.CapturedReceipt(ctx); receipt != nil {
		// The asynchronous pipeline has no receipt-bound native Step for
		// deferred snapshot and control work. Refuse before taking ownership.
		if e.storagePipeline != nil {
			return errors.WithStack(peersession.ErrDenied)
		}
		return e.enqueueProtectedStep(ctx, msg, receipt, receive)
	}
	if receive != nil || e.recoveredAdmission != nil || e.admissionChanged != nil {
		return errors.WithStack(peersession.ErrDenied)
	}
	return e.enqueueStep(ctx, msg)
}

func (e *Engine) waitForTransportStart(ctx context.Context, receive *snapshotReceive) error {
	var closing <-chan struct{}
	if receive != nil {
		closing = e.closeCh
	}
	select {
	case <-closing:
		return e.currentErrorOrClosed()
	case <-ctx.Done():
		return errors.WithStack(ctx.Err())
	case <-e.doneCh:
		return e.currentErrorOrClosed()
	case <-e.startedCh:
		return nil
	}
}

func (e *Engine) recordLeaderContact(msg raftpb.Message) {
	if !isLeaderContactMessage(msg.GetType()) || msg.GetFrom() == 0 {
		return
	}
	e.lastLeaderContactFrom = msg.GetFrom()
	e.lastLeaderContactAt = time.Now()
}

func isLeaderContactMessage(msgType raftpb.MessageType) bool {
	return msgType == raftpb.MsgApp ||
		msgType == raftpb.MsgHeartbeat ||
		msgType == raftpb.MsgSnap ||
		msgType == raftpb.MsgReadIndexResp
}

func (e *Engine) startDispatchWorkers() {
	if e.peerDispatchers == nil {
		return
	}
	for nodeID := range e.peers {
		if nodeID == e.nodeID {
			continue
		}
		e.startPeerDispatcher(nodeID)
	}
}

func (e *Engine) startPeerDispatcher(nodeID uint64) {
	if _, exists := e.peerDispatchers[nodeID]; exists {
		return
	}
	size := e.perPeerQueueSize
	if size <= 0 {
		size = defaultMaxInflightMsg
	}
	baseCtx := e.dispatchCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx, cancel := context.WithCancel(baseCtx)
	pd := &peerQueues{
		heartbeat:     make(chan dispatchRequest, defaultHeartbeatBufPerPeer),
		election:      make(chan dispatchRequest, defaultElectionBufPerPeer),
		heartbeatResp: make(chan dispatchRequest, defaultHeartbeatRespBufPerPeer),
		readIndexResp: make(chan dispatchRequest, defaultReadIndexRespBufPerPeer),
		snapshot:      make(chan dispatchRequest, defaultSnapshotLaneBufPerPeer),
		ctx:           ctx,
		cancel:        cancel,
	}
	var workers []chan dispatchRequest
	if e.dispatcherLanesEnabled {
		// Split MsgHeartbeatResp, election traffic, ReadIndex heartbeat
		// responses, MsgApp/MsgAppResp (replication), MsgSnap (snapshot), and
		// misc (other) onto independent goroutines so a bulky snapshot transfer
		// cannot stall replication or follower heartbeat responses. Each channel
		// still serves a single peer, so within-type ordering (the raft invariant
		// we care about for MsgApp) is preserved.
		pd.replication = make(chan dispatchRequest, size)
		pd.other = make(chan dispatchRequest, defaultOtherLaneBufPerPeer)
		workers = []chan dispatchRequest{pd.heartbeat, pd.election, pd.heartbeatResp, pd.readIndexResp, pd.replication, pd.snapshot, pd.other}
	} else {
		pd.normal = make(chan dispatchRequest, size)
		workers = []chan dispatchRequest{pd.normal, pd.heartbeat, pd.election, pd.heartbeatResp, pd.readIndexResp, pd.snapshot}
	}
	e.peerDispatchers[nodeID] = pd
	e.dispatchWG.Add(len(workers))
	for _, w := range workers {
		go e.runDispatchWorker(ctx, w)
	}
}

// walRetention returns the WAL segment retention cap for this engine. As
// with snapshotThreshold, the value is cached at Open so the purge path
// does not re-parse ELASTICKV_RAFT_MAX_WAL_FILES on every snapshot release.
// A zero cache (tests that bypass Open) falls back to defaultMaxWALFiles.
func (e *Engine) walRetention() int {
	if e.maxWALFiles == 0 {
		return defaultMaxWALFiles
	}
	return e.maxWALFiles
}

// snapshotThreshold returns the FSM-snapshot trigger threshold for this
// engine. The value is cached once at Open via snapshotEveryFromEnv so the
// hot path (maybePersistLocalSnapshot runs per Ready-drain) does not re-parse
// the env var or re-emit warnings on every loop iteration. When the engine is
// constructed directly (e.g. in unit tests that bypass Open) snapshotEvery is
// zero; fall back to defaultSnapshotEvery rather than treating zero as "never
// snapshot", which would silently break those tests.
func (e *Engine) snapshotThreshold() uint64 {
	if e.snapshotEvery == 0 {
		return defaultSnapshotEvery
	}
	return e.snapshotEvery
}

// SnapshotEvery returns the configured FSM-snapshot trigger threshold for
// admin/control-plane code that needs to reason about snapshot headroom.
func (e *Engine) SnapshotEvery() uint64 {
	return e.snapshotThreshold()
}

// snapshotEveryFromEnv returns the FSM-snapshot trigger threshold (in applied
// raft entries past the last snapshot). Operators can override via
// ELASTICKV_RAFT_SNAPSHOT_COUNT; invalid or missing values fall back to
// defaultSnapshotEvery. Values < 1 are clamped to 1 rather than rejected so a
// misconfiguration errs on the side of MORE-frequent snapshots (smaller WAL
// footprint) instead of disabling snapshotting entirely.
func snapshotEveryFromEnv() uint64 {
	v := strings.TrimSpace(os.Getenv(snapshotEveryEnvVar))
	if v == "" {
		return defaultSnapshotEvery
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		slog.Warn("invalid ELASTICKV_RAFT_SNAPSHOT_COUNT; using default",
			"value", v, "default", defaultSnapshotEvery)
		return defaultSnapshotEvery
	}
	if n < 1 {
		return 1
	}
	return n
}

// dispatcherLanesEnabledFromEnv returns true when the multi-lane dispatcher has
// been explicitly opted into via ELASTICKV_RAFT_DISPATCHER_LANES. The value
// is parsed with strconv.ParseBool, which accepts the standard tokens
// (1, t, T, TRUE, true, True enable; 0, f, F, FALSE, false, False disable).
// An empty string or any unrecognized value disables the feature.
func dispatcherLanesEnabledFromEnv() bool {
	v := strings.TrimSpace(os.Getenv(dispatcherLanesEnvVar))
	enabled, err := strconv.ParseBool(v)
	if err != nil {
		return false
	}
	return enabled
}

func preVoteEnabledFromEnv() bool {
	v := strings.TrimSpace(os.Getenv(preVoteEnvVar))
	if v == "" {
		return true
	}
	enabled, err := strconv.ParseBool(v)
	if err != nil {
		slog.Warn("invalid ELASTICKV_RAFT_PRE_VOTE; using default",
			"value", v, "default", true)
		return true
	}
	return enabled
}

// closePeerLanes closes every non-nil dispatch channel on pd so that the
// drain loops in runDispatchWorker exit. It is safe to call with any dispatch
// layout because unused lanes are nil.
func closePeerLanes(pd *peerQueues) {
	for _, ch := range []chan dispatchRequest{pd.heartbeat, pd.election, pd.heartbeatResp, pd.readIndexResp, pd.normal, pd.replication, pd.snapshot, pd.other} {
		if ch != nil {
			close(ch)
		}
	}
}

// runDispatchWorker drains ch until the channel is closed, the engine stops,
// or the per-peer context is cancelled (e.g. by removePeer). The ctx.Done()
// arm ensures old workers exit promptly when a peer is removed and
// immediately re-added, preventing stale goroutines from shadowing new ones.
func (e *Engine) runDispatchWorker(ctx context.Context, ch chan dispatchRequest) {
	defer e.dispatchWG.Done()
	defer retireQueuedDispatchRequests(ch)
	for {
		select {
		case <-e.dispatchStopCh:
			return
		case <-ctx.Done():
			return
		case req, ok := <-ch:
			if !ok {
				return
			}
			if ctx.Err() != nil {
				if err := req.Close(); err != nil {
					slog.Error("etcd raft dispatch: failed to close request", "err", err)
				}
				return
			}
			e.handleDispatchRequest(ctx, req)
		}
	}
}

func (e *Engine) handleDispatchRequest(ctx context.Context, req dispatchRequest) {
	defer closeDispatchRequest(req)
	if req.snapshotContext != nil {
		var release func()
		ctx, release = snapshotTermContext(ctx, req.snapshotContext)
		defer release()
		if ctx.Err() != nil {
			return
		}
	}
	dispatchErr := e.dispatchTransport(ctx, req)
	if req.snapshotContext != nil && req.snapshotContext.Err() != nil {
		return
	}
	if dispatchErr == nil {
		e.reportSnapshotDispatchSuccess(req)
		return
	}
	if errors.Is(dispatchErr, ctx.Err()) {
		return
	}
	e.recordDispatchFailure(&req.msg, dispatchErr)
	// A refused heartbeat leaves queued appends intact. Even a delayed
	// refusal must not rewind the peer's current replication progress.
	if req.msg.GetType() == raftpb.MsgHeartbeat && isHeartbeatIngressFull(dispatchErr) {
		return
	}
	e.reportDispatchFailure(req)
}

func (e *Engine) recordDispatchFailure(msg *raftpb.Message, dispatchErr error) {
	code := dispatchErrorCodeOf(dispatchErr)
	count := e.recordDispatchErrorCode(code)
	if shouldLogDispatchEvent(count) {
		if logger := slog.Default(); logger.Enabled(context.Background(), slog.LevelWarn) {
			logger.Warn("etcd raft outbound dispatch failed",
				"node_id", e.nodeID,
				"to", msg.GetTo(),
				"type", msg.GetType().String(),
				"dispatch_error_count", count,
				"code", code,
				"err", dispatchErr,
			)
		}
	}
}

func (e *Engine) reportSnapshotDispatchSuccess(req dispatchRequest) {
	if req.msg.GetType() != raftpb.MsgSnap {
		return
	}
	report := snapshotOutcome(req.msg, req.snapshotAttempt)
	report.snapshotFinish = true
	e.postReliableDispatchReport(report)
}

func (e *Engine) stopDispatchWorkers() {
	e.signalDispatchStop()
	e.dispatchWG.Wait()
}

func (e *Engine) signalDispatchStop() {
	e.dispatchOnce.Do(func() {
		if e.dispatchCancel != nil {
			e.dispatchCancel()
		}
		if e.dispatchStopCh != nil {
			close(e.dispatchStopCh)
		}
	})
}

func (e *Engine) startSnapshotWorker() {
	if e.snapshotReqCh == nil {
		return
	}
	e.snapshotWG.Add(1)
	ctx, cancel := context.WithCancel(context.Background())
	e.snapshotCancel = cancel
	go e.runSnapshotWorker(ctx)
}

func (e *Engine) runSnapshotWorker(ctx context.Context) {
	defer e.snapshotWG.Done()
	for {
		select {
		case <-e.snapshotStopCh:
			return
		case req := <-e.snapshotReqCh:
			result := snapshotResult{
				index: req.index,
				err:   e.persistLocalSnapshotWithContext(ctx, req),
			}
			if result.err != nil && !errors.Is(result.err, errCatchUpSnapshotWrite) {
				if e.snapshotWorkerErr == nil {
					e.snapshotWorkerErr = result.err
				} else {
					e.snapshotWorkerErr = errors.Join(e.snapshotWorkerErr, result.err)
				}
			}
			select {
			case <-e.snapshotStopCh:
				return
			case e.snapshotResCh <- result:
			}
		}
	}
}

func (e *Engine) stopSnapshotWorker() error {
	e.signalSnapshotStop()
	return e.joinSnapshotWorker()
}

func (e *Engine) signalSnapshotStop() {
	e.snapshotOnce.Do(func() {
		if e.snapshotStopCh != nil {
			close(e.snapshotStopCh)
		}
		if e.snapshotCancel != nil {
			e.snapshotCancel()
		}
	})
}

func (e *Engine) joinSnapshotWorker() error {
	e.snapshotWG.Wait()
	e.drainLocalSnapshots()
	return e.snapshotShutdownError()
}

func (e *Engine) leaderInfo(leaderNodeID uint64) raftengine.LeaderInfo {
	if leaderNodeID == 0 {
		return raftengine.LeaderInfo{}
	}
	e.mu.RLock()
	peer, ok := e.peers[leaderNodeID]
	e.mu.RUnlock()
	if e.sharedGRPCListener && e.transport != nil && e.requiresMVCCSnapshotRoutes() {
		route := e.transport.verifiedRoute(leaderNodeID)
		// Election reply addresses have no accepted leader term.
		if route.term != 0 && route.peer.Address != "" {
			peer = selectPeerRoute(peer, route)
			ok = true
		}
	}
	if ok {
		return raftengine.LeaderInfo{ID: peer.ID, Address: peer.Address}
	}
	return raftengine.LeaderInfo{ID: strconv.FormatUint(leaderNodeID, 10)}
}

func (e *Engine) resolveConfigChange(index uint64, context []byte) {
	id, peer, ok := decodeConfChangeContext(context)
	if !ok {
		return
	}
	req, ok := e.popPendingConfig(id)
	if !ok {
		return
	}
	// A caller may immediately use this index to promote the learner. Publish
	// its configuration and peer progress together before waking the caller.
	// Committed entries still in this Ready can resolve other requests.
	e.publishStatus(e.observeNativeStatus())
	req.done <- adminResult{
		index: index,
		peer:  peer,
	}
}

func (e *Engine) peerForID(id string) (Peer, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	for _, peer := range e.peers {
		if peer.ID == id {
			return peer, true
		}
	}
	if id == e.localID {
		return Peer{
			NodeID:  e.nodeID,
			ID:      e.localID,
			Address: e.localAddress,
		}, true
	}
	for _, server := range e.config.Servers {
		if server.ID != id {
			continue
		}
		return Peer{
			NodeID:  DeriveNodeID(server.ID),
			ID:      server.ID,
			Address: server.Address,
		}, true
	}
	return Peer{}, false
}

func (e *Engine) resolveTransferTarget(target Peer) (Peer, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if len(e.config.Servers) == 0 {
		return Peer{}, errors.WithStack(errLeadershipTransferNotReady)
	}
	if target.ID == "" && target.Address == "" {
		return e.defaultTransferTargetLocked()
	}
	return e.namedTransferTargetLocked(target)
}

func (e *Engine) resolveTransferTargets(req adminRequest) ([]Peer, error) {
	if len(req.transferCandidates) == 0 {
		target, err := e.resolveTransferTarget(req.peer)
		if err != nil {
			return nil, err
		}
		return []Peer{target}, nil
	}
	targets := make([]Peer, 0, len(req.transferCandidates))
	for _, candidate := range req.transferCandidates {
		target, err := e.resolveTransferTarget(candidate)
		if err != nil {
			return nil, err
		}
		targets = append(targets, target)
	}
	return targets, nil
}

func (e *Engine) transferTargetEligible(target Peer, maxLag uint64) error {
	status := e.rawNode.Status()
	progress, ok := status.Progress[target.NodeID]
	if !ok {
		return errors.Wrapf(errLeadershipTransferNoHealthyTarget, "target id=%d has no progress", target.NodeID)
	}
	if progress.IsLearner {
		return errors.Wrapf(errLeadershipTransferNoHealthyTarget, "target id=%d is learner", target.NodeID)
	}
	if !progress.RecentActive {
		return errors.Wrapf(errLeadershipTransferNoHealthyTarget, "target id=%d is not recently active", target.NodeID)
	}
	lastIndex, err := e.storage.LastIndex()
	if err != nil {
		return errors.WithStack(err)
	}
	threshold := uint64(0)
	if lastIndex > maxLag {
		threshold = lastIndex - maxLag
	}
	if progress.Match < threshold {
		return errors.Wrapf(errLeadershipTransferTargetNotCaughtUp,
			"target id=%d match=%d want>=%d last_index=%d max_lag=%d",
			target.NodeID, progress.Match, threshold, lastIndex, maxLag)
	}
	return nil
}

func (e *Engine) defaultTransferTargetLocked() (Peer, error) {
	for _, server := range e.config.Servers {
		if server.ID == e.localID {
			continue
		}
		return peerFromServer(e.peers, server), nil
	}
	return Peer{}, errors.WithStack(errLeadershipTransferNotReady)
}

func (e *Engine) namedTransferTargetLocked(target Peer) (Peer, error) {
	for _, server := range e.config.Servers {
		if target.ID != "" && server.ID != target.ID {
			continue
		}
		if target.Address != "" && server.Address != target.Address {
			continue
		}
		if server.ID == e.localID {
			return Peer{}, errors.WithStack(errLeadershipTransferTarget)
		}
		return peerFromServer(e.peers, server), nil
	}
	if target.ID != "" {
		return Peer{}, errors.Wrapf(errTransportPeerUnknown, "id=%q", target.ID)
	}
	return Peer{}, errors.Wrapf(errTransportPeerUnknown, "address=%q", target.Address)
}

// upsertPeer updates the address cache for a peer. It deliberately
// does NOT touch e.config.Servers — suffrage is determined by the
// post-change ConfState which the apply loop threads through
// refreshConfigServers. Today's call sites are the apply-loop helpers
// applyAddedPeer / applyUpdatedPeer (both reached from
// applyConfigPeerChange) which run before refreshConfigServers within
// the same apply iteration.
func (e *Engine) upsertPeer(peer Peer) {
	e.publishCommittedPeer(peer, 0)
}

func (e *Engine) publishCommittedPeer(peer Peer, addressUpdateTerm uint64) {
	if peer.NodeID == 0 {
		peer.NodeID = DeriveNodeID(peer.ID)
	}
	if peer.ID == "" {
		peer.ID = strconv.FormatUint(peer.NodeID, 10)
	}

	e.mu.Lock()
	if e.peers == nil {
		e.peers = make(map[uint64]Peer)
	}
	e.peers[peer.NodeID] = peer
	e.mu.Unlock()

	if e.transport != nil {
		e.transport.upsertCommittedPeer(peer, addressUpdateTerm)
	}
	if e.peerDispatchers != nil && peer.NodeID != e.nodeID {
		e.startPeerDispatcher(peer.NodeID)
	}
}

func (e *Engine) nextPeersAfterConfigChange(changeType raftpb.ConfChangeType, nodeID uint64, context []byte, confState raftpb.ConfState) ([]Peer, error) {
	e.mu.RLock()
	next := clonePeerMap(e.peers)
	e.mu.RUnlock()
	applyConfigPeerChangeToMap(next, changeType, nodeID, context)
	return peerListForConfState(next, confState)
}

func (e *Engine) nextPeersAfterConfigChangeV2(cc raftpb.ConfChangeV2, confState raftpb.ConfState) ([]Peer, error) {
	e.mu.RLock()
	next := clonePeerMap(e.peers)
	e.mu.RUnlock()
	for _, change := range cc.GetChanges() {
		applyConfigPeerChangeToMap(next, change.GetType(), change.GetNodeId(), cc.GetContext())
	}
	return peerListForConfState(next, confState)
}

// annotatePeerSuffrageInSlice stamps a bootstrap/restart peer slice from the
// authoritative ConfState loaded from disk.
func annotatePeerSuffrageInSlice(peers []Peer, conf raftpb.ConfState) {
	if len(peers) == 0 {
		return
	}
	learners := make(map[uint64]bool, len(conf.Learners))
	for _, id := range conf.Learners {
		learners[id] = true
	}
	voters := make(map[uint64]bool, len(conf.Voters))
	for _, id := range conf.Voters {
		voters[id] = true
	}
	for i := range peers {
		switch {
		case learners[peers[i].NodeID]:
			peers[i].Suffrage = SuffrageLearner
		case voters[peers[i].NodeID]:
			peers[i].Suffrage = SuffrageVoter
		}
	}
}

func (e *Engine) removePeer(nodeID uint64) {
	if nodeID == 0 {
		return
	}

	e.mu.Lock()
	delete(e.peers, nodeID)
	// e.voterCount has already been refreshed for the post-change
	// ConfState by refreshVoterCache earlier in the apply iteration
	// (see applyConfigChange / applyConfigChangeV2). The ack tracker
	// quorum threshold below uses the voter count, not the address
	// cache size, because a learner ack must not contribute to the
	// voter-majority denominator. See
	// docs/design/2026_04_26_implemented_raft_learner.md §4.6.
	postRemovalVoterCount := e.voterCount
	e.mu.Unlock()

	// Drop the peer's recorded ack so a reconfiguration cannot leave a
	// stale entry that falsely satisfies the new cluster's majority.
	// followerQuorum is computed against the POST-removal voter count; a
	// shrink to <=1 would otherwise pass 0 here, which
	// quorumAckTracker.removePeer treats as "keep the current instant"
	// and would surface stale liveness to LastQuorumAck if the cluster
	// subsequently grew back. Clear the tracker explicitly in that
	// case so any future multi-node membership starts fresh.
	if postRemovalVoterCount <= 1 {
		e.ackTracker.reset()
	} else {
		e.ackTracker.removePeer(nodeID, followerQuorumForClusterSize(postRemovalVoterCount))
	}

	e.stopPeerDispatcher(nodeID)
	if e.transport != nil {
		e.transport.RemovePeer(nodeID)
	}
	delete(e.mvccPeerApplied, nodeID)
}

func (e *Engine) stopPeerDispatcher(nodeID uint64) {
	if pd, ok := e.peerDispatchers[nodeID]; ok {
		pd.removedAt = max(e.nativeConfigurationIndex, e.applied)
		delete(e.peerDispatchers, nodeID)
		pd.cancel()
		closePeerLanes(pd)
	}
}

func (e *Engine) hasPeer(nodeID uint64) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	_, ok := e.peers[nodeID]
	return ok
}

func (r *proposalRequest) releaseInput() {
	r.payload, r.envelope = nil, nil
}

// Only reuse a frame whose body is the very slice checked by admission.
// Directly constructed requests may have no prebuilt envelope.
func (r proposalRequest) raftEnvelope() []byte {
	id, body, ok := decodeProposalEnvelope(r.envelope)
	if ok && id == r.id && len(body) == len(r.payload) && (len(body) == 0 || &body[0] == &r.payload[0]) {
		return r.envelope
	}
	return encodeProposalEnvelope(r.id, r.payload)
}

func encodeProposalEnvelope(id uint64, payload []byte) []byte {
	out := make([]byte, envelopeHeaderSize+len(payload))
	out[0] = proposalEnvelopeVersion
	binary.BigEndian.PutUint64(out[1:envelopeHeaderSize], id)
	copy(out[envelopeHeaderSize:], payload)
	return out
}

func decodeProposalEnvelope(data []byte) (uint64, []byte, bool) {
	if len(data) < envelopeHeaderSize || data[0] != proposalEnvelopeVersion {
		return 0, nil, false
	}
	return binary.BigEndian.Uint64(data[1:envelopeHeaderSize]), data[envelopeHeaderSize:], true
}

func shouldLogDispatchEvent(count uint64) bool {
	return count == 1 || count%128 == 0
}

func (e *Engine) recordDroppedDispatch(msg raftpb.Message, attempt snapshotDispatchAttempt, laneFull bool) {
	count := e.dispatchDropCount.Add(1)
	if shouldLogDispatchEvent(count) {
		if logger := slog.Default(); logger.Enabled(context.Background(), slog.LevelWarn) {
			logger.Warn("dropping etcd raft outbound message",
				"node_id", e.nodeID,
				"to", msg.GetTo(),
				"type", msg.GetType().String(),
				"drop_count", count,
			)
		}
	}
	// A full heartbeat lane says nothing about the peer's append FIFO.
	// Raft retries heartbeats (including pending reads) on its normal tick.
	if laneFull && msg.GetType() == raftpb.MsgHeartbeat {
		return
	}
	e.reportDroppedDispatch(msg, attempt)
}

func (e *Engine) reportDroppedDispatch(msg raftpb.Message, attempt snapshotDispatchAttempt) {
	report := e.failedDispatchReport(msg)
	if msg.GetType() == raftpb.MsgSnap {
		e.deferReadyDispatchReport(snapshotOutcome(msg, attempt))
		return
	}
	if e.dispatchReportCh == nil {
		return
	}
	e.postDispatchReport(report)
}

func (e *Engine) reportFailedDispatch(msg raftpb.Message) {
	e.reportDispatchFailure(dispatchRequest{msg: msg})
}

func (e *Engine) reportDispatchFailure(req dispatchRequest) {
	report := e.failedDispatchReport(req.msg)
	if req.msg.GetType() == raftpb.MsgSnap {
		report = snapshotOutcome(req.msg, req.snapshotAttempt)
		report.snapshotTerm = req.msg.GetTerm()
		report.snapshotRetry = true
		e.postReliableDispatchReport(report)
		return
	}
	e.postDispatchReport(report)
}

func (e *Engine) deferReadyDispatchReport(report dispatchReport) {
	e.deferredReadyDispatchReports = append(e.deferredReadyDispatchReports, report)
}

func (e *Engine) flushDeferredDispatchReports() {
	if len(e.deferredReadyDispatchReports) == 0 {
		return
	}
	reports := e.deferredReadyDispatchReports
	e.deferredReadyDispatchReports = nil
	for _, report := range reports {
		e.handleDispatchReport(report)
	}
}

// dispatchErrorCodeOf extracts the grpc status code name from err, or
// returns a synthetic bucket ("Canceled" / "DeadlineExceeded" when the
// Go stdlib error matches, "Unknown" otherwise). Keeps the label set
// bounded to grpc's ~15 canonical codes + 1 fallback.
func dispatchErrorCodeOf(err error) string {
	if err == nil {
		return "OK"
	}
	if s, ok := status.FromError(err); ok {
		return s.Code().String()
	}
	if errors.Is(err, context.Canceled) {
		return "Canceled"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "DeadlineExceeded"
	}
	return "Unknown"
}

func (e *Engine) dispatchTransport(ctx context.Context, req dispatchRequest) error {
	var replyAddress string
	if a := e.peerMVCCAuth; a != nil {
		if req.msg.GetType() == raftpb.MsgPreVoteResp || req.msg.GetType() == raftpb.MsgVoteResp {
			// The local vote reply context is dispatch metadata only.
			replyAddress = string(req.msg.GetContext())
			req.msg.Context = nil
		}
		digest, err := e.mvccPeerSnapshotDigest(ctx, req.msg)
		if err != nil {
			return err
		}
		var appliedIndex uint64
		if !e.UsesProtectedMembership() {
			appliedIndex = e.appliedIndex.Load()
		}
		route := req.senderRoute
		req.msg, err = a.signFrame(req.msg, mvccPeerWireContext{Participation: req.participation, AppliedIndex: appliedIndex, Payload: digest,
			SenderID: route.ID, SenderAddress: route.Address, SnapshotPeers: route.Peers,
			Promotion: req.promotionProof, Grants: req.promotionGrants})
		if err != nil {
			return err
		}
	}
	if e.dispatchFn != nil {
		return e.dispatchFn(ctx, req)
	}
	if replyAddress != "" {
		return e.transport.dispatchElectionReply(ctx, req.msg, replyAddress)
	}
	return e.transport.Dispatch(ctx, req.msg)
}

func prepareDispatchRequest(msg raftpb.Message) dispatchRequest {
	return dispatchRequest{msg: cloneDispatchMessage(msg)}
}

func (r dispatchRequest) Close() error {
	if r.snapshotCloseOnce != nil {
		r.snapshotCloseOnce.Do(r.snapshotUnpin)
	}
	r.permit.Release()
	return nil
}

func cloneDispatchMessage(msg raftpb.Message) raftpb.Message {
	// Unknown fields can own a much larger backing array than their wire length.
	// Clone the complete protobuf, including optional headers and nested messages.
	cloned := proto.CloneOf(&msg)
	preserveDispatchNilMessages(cloned, &msg)
	return *cloned
}

func preserveDispatchNilMessages(cloned, source *raftpb.Message) {
	// Protobuf normalizes nil repeated messages to empty messages. Preserve the
	// existing nil sentinels rather than manufacture a different input to Raft.
	for i, entry := range source.Entries {
		if entry == nil {
			cloned.Entries[i] = nil
		}
	}
	for i, response := range source.Responses {
		if response == nil {
			cloned.Responses[i] = nil
			continue
		}
		preserveDispatchNilMessages(cloned.Responses[i], response)
	}
}

func (e *Engine) handleSnapshotResult(result snapshotResult) error {
	e.snapshotInFlight = false
	if errors.Is(result.err, errCatchUpSnapshotWrite) {
		e.snapshotRetryAt = time.Now().Add(catchUpSnapshotRetryDelay)
		slog.Warn("etcd raft catch-up snapshot write failed", "index", result.index, "error", result.err)
		return nil
	}
	if result.err != nil {
		return result.err
	}
	return e.maybePersistLocalSnapshot()
}

func (e *Engine) persistLocalSnapshot(req snapshotRequest) error {
	return e.persistLocalSnapshotWithContext(context.Background(), req)
}

func (e *Engine) persistLocalSnapshotWithContext(ctx context.Context, req snapshotRequest) error {
	ctx, release := snapshotTermContext(ctx, req.leadership)
	defer release()
	if e.fsmSnapDir == "" {
		// No fsmSnapDir set (in-memory or test engine): use the legacy path.
		if ctx.Err() != nil {
			return errors.WithStack(req.snapshot.Close())
		}
		payload, err := snapshotBytesAndClose(req.snapshot, e.dataDir)
		if err != nil {
			return err
		}
		publish := e.lockLocalSnapshotPublication(nil)
		defer e.snapshotMu.Unlock()
		if !publish {
			return nil // snapshotBytesAndClose already released the handle
		}
		return e.persistLocalSnapshotRequestLocked(req, payload)
	}
	capture, _ := req.snapshot.(*localSnapshotCapture)
	publish := e.lockLocalSnapshotPublication(capture)
	defer e.snapshotMu.Unlock()

	if !publish || ctx.Err() != nil {
		return e.closeLocalSnapshotLocked(req.snapshot)
	}
	if ready, err := e.localSnapshotExportReadyLocked(req); !ready || err != nil {
		return err
	}
	return e.writeAndPublishLocalSnapshot(ctx, req)
}

// After the payload stream completes, the file writer still has buffered bytes
// to flush and a file to sync, close, rename and directory-sync.
type catchUpSnapshotExport struct {
	limitedCatchUpSnapshot
	payloadComplete bool
}

func (s *catchUpSnapshotExport) WriteTo(w io.Writer) (int64, error) {
	n, err := s.limitedCatchUpSnapshot.WriteTo(w)
	s.payloadComplete = err == nil
	return n, err
}

func (s *catchUpSnapshotExport) retryableWrite(err error) bool {
	if !s.payloadComplete || errors.Is(err, io.ErrShortWrite) {
		return true
	}
	var fileErr *os.PathError
	return errors.As(err, &fileErr) && fileErr.Op == "write"
}

func (e *Engine) writeAndPublishLocalSnapshot(ctx context.Context, req snapshotRequest) error {
	// Release and purge only after the new descriptor name and WAL record are
	// durable. A failed local capture must preserve every previous pair.
	snapshot := req.snapshot
	var limited *catchUpSnapshotExport
	start := time.Now()
	if req.forNewMember {
		limited = &catchUpSnapshotExport{limitedCatchUpSnapshot: limitedCatchUpSnapshot{Snapshot: snapshot, ctx: ctx}}
		snapshot = limited
		slog.Info("etcd raft catch-up snapshot started", "group_id", e.groupID, "node_id", e.nodeID, "index", req.index)
	}
	crc32c, writeErr := writeFSMSnapshotFile(snapshot, e.fsmSnapDir, req.index)
	if closeErr := e.closeLocalSnapshotLocked(req.snapshot); closeErr != nil {
		return errors.Join(writeErr, closeErr)
	}
	if writeErr != nil {
		if limited != nil && limited.retryableWrite(writeErr) {
			return errors.WithStack(errors.Mark(writeErr, errCatchUpSnapshotWrite))
		}
		return writeErr
	}
	token := encodeSnapshotToken(req.index, crc32c)
	if err := e.persistLocalSnapshotRequestLocked(req, token); err != nil {
		return err
	}
	if limited != nil {
		slog.Info("etcd raft catch-up snapshot finished", "group_id", e.groupID, "node_id", e.nodeID,
			"index", req.index, "payload_bytes", limited.written, "duration", time.Since(start))
	}
	return nil
}

func (e *Engine) persistLocalSnapshotPayload(index uint64, payload []byte) error {
	// Keep restore and local snapshot publication serialized end-to-end so a
	// follower snapshot cannot swap in newer FSM state while an older local
	// snapshot is still being published to raft storage and disk.
	publish := e.lockLocalSnapshotPublication(nil)
	defer e.snapshotMu.Unlock()
	if !publish {
		return nil
	}
	return e.persistLocalSnapshotPayloadLocked(index, payload, nil)
}

func (e *Engine) persistLocalSnapshotPayloadLocked(index uint64, payload []byte, confState *raftpb.ConfState) error {
	return e.persistLocalSnapshotRequestLocked(snapshotRequest{index: index, confState: confState}, payload)
}

func (e *Engine) persistLocalSnapshotRequestLocked(req snapshotRequest, payload []byte) error {
	index := req.index
	current, err := installedSnapshotReference(e.storage)
	if err != nil {
		return errors.WithStack(err)
	}
	if index <= current.metadata.GetIndex() {
		return nil
	}

	if err := e.bumpDurableAppliedIndexBeforeSave(index); err != nil {
		return err
	}

	snapshot, err := buildLocalSnapshot(e.storage, index, payload)
	if err != nil {
		return e.handleLocalSnapshotPersistResult(index, err)
	}
	if req.confState != nil {
		snapshot.Metadata.ConfState = req.confState
	}
	snapshot.Metadata.ProtoReflect().SetUnknown(req.addressUpdates)
	_, err = persistCapturedLocalSnapshot(e.persist, snapshot, func(snapshot *raftpb.Snapshot) error {
		e.snapshotRosterMu.Lock()
		defer e.snapshotRosterMu.Unlock()
		if err := publishLocalSnapshot(e.storage, snapshot); err != nil {
			return err
		}
		e.snapshotRoster = newRetainedSnapshotRoster(snapshot, req.peers)
		return nil
	})
	if err := e.handleLocalSnapshotPersistResult(index, err); err != nil {
		return err
	}
	e.releaseProtectedReceivedFSMSnapshotsUpToLocked(index)
	return nil
}

func (e *Engine) handleLocalSnapshotPersistResult(index uint64, err error) error {
	switch {
	case err == nil:
		e.snapshotDiskPhase().purge(index, e.protectedReceivedFSMSnapshotIndexesLocked())
		return nil
	case errors.Is(err, etcdraft.ErrCompacted),
		errors.Is(err, etcdraft.ErrUnavailable),
		errors.Is(err, etcdraft.ErrSnapOutOfDate):
		return nil
	default:
		return err
	}
}

func (e *Engine) snapshotDiskPhase() snapshotDiskPhase {
	return snapshotDiskPhase{
		persist:     e.persist,
		dataDir:     e.dataDir,
		fsmSnapDir:  e.fsmSnapDir,
		maxWALFiles: e.walRetention(),
	}
}

func encodeReadContext(id uint64) []byte {
	out := make([]byte, envelopeHeaderSize)
	out[0] = readContextVersion
	binary.BigEndian.PutUint64(out[1:envelopeHeaderSize], id)
	return out
}

func decodeReadContext(data []byte) (uint64, bool) {
	if len(data) != envelopeHeaderSize || data[0] != readContextVersion {
		return 0, false
	}
	return binary.BigEndian.Uint64(data[1:envelopeHeaderSize]), true
}

func encodeConfChangeContext(id uint64, peer Peer) ([]byte, error) {
	idLen, err := uint16Len(len(peer.ID))
	if err != nil {
		return nil, err
	}
	addressLen, err := uint16Len(len(peer.Address))
	if err != nil {
		return nil, err
	}

	out := make([]byte, confChangeFixedSize+len(peer.ID)+len(peer.Address))
	out[0] = confChangeContextVersion
	binary.BigEndian.PutUint64(out[1:9], id)
	binary.BigEndian.PutUint64(out[9:17], peer.NodeID)
	binary.BigEndian.PutUint16(out[17:19], idLen)
	binary.BigEndian.PutUint16(out[19:21], addressLen)
	offset := confChangeFixedSize
	copy(out[offset:offset+len(peer.ID)], peer.ID)
	offset += len(peer.ID)
	copy(out[offset:offset+len(peer.Address)], peer.Address)
	return out, nil
}

func decodeConfChangeContext(data []byte) (uint64, Peer, bool) {
	if len(data) < confChangeFixedSize || (data[0] != confChangeContextVersion && data[0] != confChangeAddressContextVersion) {
		return 0, Peer{}, false
	}
	idLen := int(binary.BigEndian.Uint16(data[17:19]))
	addressLen := int(binary.BigEndian.Uint16(data[19:21]))
	if len(data) != confChangeFixedSize+idLen+addressLen {
		return 0, Peer{}, false
	}
	offset := confChangeFixedSize
	peerID := string(data[offset : offset+idLen])
	offset += idLen
	address := string(data[offset : offset+addressLen])
	return binary.BigEndian.Uint64(data[1:9]), Peer{
		NodeID:  binary.BigEndian.Uint64(data[9:17]),
		ID:      peerID,
		Address: address,
	}, true
}

func uint16Len(n int) (uint16, error) {
	if n < 0 || n > 0xffff {
		return 0, errors.WithStack(errConfChangeContextTooLarge)
	}
	return uint16(n), nil
}

func peerFromServer(peers map[uint64]Peer, server raftengine.Server) Peer {
	if nodeID, ok := configServerNodeID(peers, server); ok {
		if peer, ok := peers[nodeID]; ok {
			return peer
		}
		return Peer{
			NodeID:  nodeID,
			ID:      server.ID,
			Address: server.Address,
		}
	}
	return Peer{
		NodeID:  DeriveNodeID(server.ID),
		ID:      server.ID,
		Address: server.Address,
	}
}

func configServerNodeID(peers map[uint64]Peer, server raftengine.Server) (uint64, bool) {
	for nodeID, peer := range peers {
		if server.ID != "" && peer.ID == server.ID {
			return nodeID, true
		}
		if server.Address != "" && peer.Address == server.Address {
			return nodeID, true
		}
	}
	return 0, false
}
