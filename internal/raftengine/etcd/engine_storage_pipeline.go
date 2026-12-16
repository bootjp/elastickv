package etcd

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	etcdraft "go.etcd.io/raft/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

var (
	errStoragePipelineResource = errors.New("asynchronous storage prototype terminal resource limit")
)

const (
	pipelineBulkBytes           = 512 << 20
	pipelineControlBytes        = 8 << 20
	pipelineBulkItems           = 128
	pipelineControlItems        = 256
	pipelineControlIngressShare = 2 // split control capacity between ingress and the resulting Ready
	pipelineActorQueue          = 16
	pipelineEntryRoom           = 128 << 20
	pipelineUncommittedBytes    = 256 << 20
	pipelineTaskOverhead        = 512
	pipelineEntryOverhead       = 256
	pipelineResponseOverhead    = 64
)

type pipelineIngress struct {
	reply   *storageWorkPermit
	message raftpb.Message
	permit  *storageWorkPermit
	lease   *pipelineSnapshotLease
	decode  *storageWorkPermit
}

func (input *pipelineIngress) release() {
	input.reply.Release()
	permit, decode := input.permit, input.decode
	if permit != nil {
		*input = pipelineIngress{}
	} else {
		// A network ReadIndex transfers both its permit and this exact message
		// header to RawNode. Mutating the header would corrupt pending/readOnly.
		input.decode = nil
	}
	permit.Release()
	decode.Release()
}

type pipelineCommitReply struct {
	dispatcher       *peerQueues
	index, diskFence uint64
	routed           bool
	route            removedLeaderRoute
	request          dispatchRequest
}

type pipelineTask struct {
	work             storageWork
	permit           *storageWorkPermit
	message          *raftpb.Message
	inputs           []normalApplyInput
	receipts         []normalApplyReceipt // written by apply actor, read after completion
	startup          bool
	startupMigration bool
	diskSequence     uint64
	diskFence        uint64
	configDisk       *pipelineConfigurationRequest
	configEnv        pipelineConfigurationEnvironment
	configPermits    []*storageWorkPermit
	snapshotPlan     *pipelineSnapshotPlan
	snapshotStage    pipelineSnapshotStage
	normalization    *pipelineSnapshotNormalization
}

// engineStoragePipeline is an unactivated runtime. Its own
// queues have finite byte AND item reservations across deferred, executing and
// unconsumed completion states. These are not the full ingress/unstable/outbound
// atomic-Ready debt contract, nor a bound on durable MemoryStorage or FSM memory.
// Only the owner accesses the ledger, deferred queues and lifecycle counters.
type engineStoragePipeline struct {
	persist etcdstorage.Storage
	disk    *storageWorker
	apply   *storageWorker
	ledger  *asyncUnstableLedger
	// The owner advances this after publishing a native configuration image.
	// Queued apply inputs compare it without reading RawNode from the actor.
	configurationEpoch atomic.Uint64

	diskBulk, diskControl, applyBudget *storageWorkBudget
	diskQueueBudget, applyQueueBudget  *storageWorkBudget
	proposalBudget, bulkIngressBudget  *storageWorkBudget
	priorityIngressBudget, readyBudget *storageWorkBudget
	readBudget                         *storageWorkBudget
	outboundBulk, outboundControl      *storageWorkBudget
	bulkOwnership, controlOwnership    *storageWorkBudget
	bulk, priority                     chan pipelineIngress
	deferredSnapshots                  []pipelineIngress
	failedIngress                      []*pipelineIngress
	readOwnership                      map[uint64]*pipelineReadOwnership
	networkReadOwnership               map[pipelineNetworkReadKey]*pipelineNetworkReadOwnership
	readyReadRetire                    []*storageWorkPermit
	bulkPaused                         atomic.Bool
	stopping                           atomic.Bool
	ingressMu                          sync.Mutex
	failureMu                          sync.Mutex
	failure                            error

	diskDeferred, applyDeferred       []*pipelineTask
	diskOutstanding, applyOutstanding int
	diskIssued, diskRetired           uint64
	configurationDiskFence            uint64
	shutdownCommit                    uint64
	walApplyCursor                    uint64
	startupMigrated                   bool
	applyCursor                       uint64 // apply actor only, seeded before first submission
	// Local response callbacks still run immediately. Only the peer message
	// crosses the apply fence, charged against the outbound control budget.
	commitIndex                atomic.Uint64 // also read by transport ingress to classify heartbeats
	commitDisk                 uint64
	stepReply, snapshotReply   *storageWorkPermit
	commitReplies              []*pipelineCommitReply
	commitMessages             map[*raftpb.Message]*pipelineCommitReply
	failedReady                *etcdraft.Ready
	failedReadyPermit          *storageWorkPermit
	startupQueued, startupDone bool
	campaignChecked, started   bool
	quiescing, actorsQuiesced  bool
	configurationBudget        *storageWorkBudget
	configurationHistoryBudget *storageWorkBudget
	configurationHistory       []pipelineConfigurationRetention
	configuration              *pipelineConfigurationPlan
	snapshotResources          *pipelineSnapshotResources
	snapshotFiles              *pipelineSnapshotFiles
	snapshotBudget             *storageWorkBudget
	snapshotIngressBudget      *storageWorkBudget
	snapshotPins               map[*pipelineSnapshotPlan]uint64
	checkpoint                 *pipelineSnapshotPlan
	checkpointAttempt          uint64
	receiving                  *pipelineSnapshotPlan
	heldSnapshotDisk           []storageWorkCompletion
	receivedApplyFloor         uint64 // apply actor only
	publishedSnapshotFloor     uint64 // owner only
	snapshotView               *pipelineSnapshotStorageView
	recoveryNormalization      *pipelineSnapshotNormalization
	normalizingReceived        *pipelineSnapshotPlan
	normalizations             map[*pipelineSnapshotNormalization]bool
}

func newEngineStoragePipeline(persist etcdstorage.Storage) (*engineStoragePipeline, error) {
	if persist == nil {
		return nil, errors.WithStack(errInvalidAsyncStorageAppend)
	}
	apply, err := newStorageWorker(pipelineActorQueue)
	if err != nil {
		return nil, err
	}
	resources := &pipelineSnapshotResources{}
	disk, err := newFinalizingStorageWorker(pipelineActorQueue, func() error {
		<-apply.done
		return resources.closeAll()
	})
	if err != nil {
		apply.quiesce()
		<-apply.done
		return nil, err
	}
	p := &engineStoragePipeline{
		persist: persist, disk: disk, apply: apply,
		ledger:            newAsyncUnstableLedger(newStorageWorkBudget(pipelineBulkBytes, pipelineBulkItems)),
		diskBulk:          newStorageWorkBudget(pipelineBulkBytes, pipelineBulkItems),
		diskControl:       newStorageWorkBudget(pipelineControlBytes, pipelineControlItems),
		applyBudget:       newStorageWorkBudget(pipelineBulkBytes, pipelineBulkItems),
		diskQueueBudget:   newStorageWorkBudget(pipelineBulkBytes+pipelineControlBytes, pipelineBulkItems+pipelineControlItems),
		applyQueueBudget:  newStorageWorkBudget(pipelineBulkBytes, pipelineBulkItems),
		proposalBudget:    newStorageWorkBudget(pipelineBulkBytes, pipelineBulkItems),
		bulkIngressBudget: newStorageWorkBudget(pipelineBulkBytes, pipelineBulkItems),
		// Leave room for the Ready produced by a full control ingress queue.
		priorityIngressBudget: newStorageWorkBudget(pipelineControlBytes/pipelineControlIngressShare, pipelineControlItems/pipelineControlIngressShare),
		outboundBulk:          newStorageWorkBudget(pipelineBulkBytes, pipelineBulkItems),
		outboundControl:       newStorageWorkBudget(pipelineControlBytes, pipelineControlItems),
		// One owner-held Ready is charged while routing it. On a terminal
		// routing failure it stays retained until RawNode disposal and joins.
		readyBudget:                newStorageWorkBudget(pipelineBulkBytes, 1),
		bulk:                       make(chan pipelineIngress, pipelineBulkItems),
		priority:                   make(chan pipelineIngress, pipelineControlItems),
		configurationBudget:        newStorageWorkBudget(pipelineControlBytes, pipelineControlItems),
		configurationHistoryBudget: newStorageWorkBudget(pipelineControlBytes, pipelineControlItems),
		snapshotResources:          resources,
		snapshotBudget:             newStorageWorkBudget(pipelineBulkBytes, pipelineActorQueue),
		snapshotIngressBudget:      newStorageWorkBudget(pipelineBulkBytes, pipelineActorQueue),
		snapshotPins:               make(map[*pipelineSnapshotPlan]uint64),
	}
	p.connectOwnershipBudgets()
	return p, nil
}

func (e *Engine) reserveProposalPayload(bytes uint64) (*storageWorkPermit, error) {
	if e.storagePipeline == nil {
		return nil, nil
	}
	return e.reservePipelineProposal(bytes)
}

// reservePipelineProposal precedes caller copies. The caller owns this permit
// through its return; the unstable ledger separately owns RawNode references.
func (e *Engine) reservePipelineProposal(bytes uint64) (*storageWorkPermit, error) {
	p := e.storagePipeline
	if p.stopping.Load() || e.isClosing() {
		return nil, e.currentErrorOrClosed()
	}
	if p.bulkPaused.Load() {
		return nil, errors.WithStack(errStorageWorkBackpressure)
	}
	if bytes > (math.MaxUint64-pipelineTaskOverhead)/3 {
		return nil, errors.WithStack(errStorageWorkInvalidReservation)
	}
	// The envelope allocation has exactly header+payload length. Entry/owner
	// metadata must also fit the admitted first-entry exception, before Propose.
	if bytes > pipelineMaxOwnedInputBytes-pipelinePhysicalEntryBytes-envelopeHeaderSize {
		return nil, errors.WithStack(errStorageWorkInvalidReservation)
	}
	return p.proposalBudget.tryAcquire(bytes*3 + pipelinePhysicalEntryBytes*4)
}

// enqueuePipelineStep owns accepted transport input, not authenticated local
// completion tokens. Neither a full queue nor a byte limit waits on disk.
func (e *Engine) enqueuePipelineStep(ctx context.Context, message raftpb.Message) error {
	if err := contextErr(ctx); err != nil {
		return err
	}
	obsolete := e.requiresMVCCSnapshotRoutes() && message.GetType() == raftpb.MsgSnap &&
		snapshotIndex(message.GetSnapshot()) <= e.AppliedIndex()
	if err := validatePipelineIngressWithObsolete(&message, obsolete); err != nil {
		return err
	}
	p := e.storagePipeline
	p.ingressMu.Lock()
	defer p.ingressMu.Unlock()
	if p.stopping.Load() || e.isClosing() {
		return e.currentErrorOrClosed()
	}
	return e.admitPipelineStep(message)
}

func validatePipelineIngress(message *raftpb.Message) error {
	return validatePipelineIngressWithObsolete(message, false)
}

func validatePipelineIngressWithObsolete(message *raftpb.Message, obsolete bool) error {
	if etcdraft.IsLocalMsg(message.GetType()) || etcdraft.IsLocalMsgTarget(message.GetFrom()) ||
		etcdraft.IsLocalMsgTarget(message.GetTo()) || len(message.Responses) > 0 {
		return errors.WithStack(etcdraft.ErrStepLocalMsg)
	}
	return validatePipelineSnapshotIngress(message, obsolete)
}

// Called with ingressMu held, including the stop-admission check.
func (e *Engine) admitPipelineStep(message raftpb.Message) error {
	p := e.storagePipeline
	budget, ch := p.bulkIngressBudget, p.bulk
	if p.priorityStep(&message) {
		budget, ch = p.priorityIngressBudget, p.priority
	} else if p.bulkPaused.Load() {
		e.stepQueueFullCount.Add(1)
		return errors.WithStack(errStepQueueFull)
	}
	if message.GetType() == raftpb.MsgReadIndex {
		budget = p.readBudget
	}
	if message.GetType() == raftpb.MsgSnap {
		if p.bulkPaused.Load() {
			return errors.WithStack(errStepQueueFull)
		}
		budget = p.snapshotIngressBudget
	}
	return e.reservePipelineIngress(message, budget, ch)
}

// A heartbeat that can advance commit can produce an apply task. Give it
// the same admission and dequeue gates as an append. A stale lower local
// watermark only sends extra traffic through the bounded bulk lane.
func (p *engineStoragePipeline) priorityStep(message *raftpb.Message) bool {
	if message.GetType() == raftpb.MsgHeartbeat {
		return message.GetCommit() <= p.commitIndex.Load()
	}
	return isInboundPriorityMsg(message.GetType()) || message.GetType() == raftpb.MsgAppResp
}

// Reserve the original leader response before Step can commit a removal. The
// Raft append reply has only scalars. A heartbeat echoes its request context.
func (p *engineStoragePipeline) reserveIngressReply(msg *raftpb.Message) (*storageWorkPermit, error) {
	const scalarReplyBytes = 2 << 10
	if msg.GetType() == raftpb.MsgHeartbeat {
		return p.outboundControl.tryAcquire(scalarReplyBytes + uint64(len(msg.Context))*outboundCapacityFactor)
	}
	if msg.GetType() == raftpb.MsgApp || msg.GetType() == raftpb.MsgSnap {
		return p.outboundControl.tryAcquire(scalarReplyBytes)
	}
	return nil, nil
}

func (e *Engine) reservePipelineIngress(message raftpb.Message, budget *storageWorkBudget, ch chan pipelineIngress) error {
	p := e.storagePipeline
	reply, err := p.reserveIngressReply(&message)
	if err != nil {
		e.stepQueueFullCount.Add(1)
		return errors.WithStack(errStepQueueFull)
	}
	defer func() { reply.Release() }()
	decode, err := p.reservePipelineConfigurationDecode(&message)
	if err != nil {
		return err
	}
	defer func() { decode.Release() }()
	// Use the same conservative bill as outbound ownership, before cloning any
	// payload. A shallow detach can retain a much larger caller backing array.
	permit, err := budget.tryAcquire(pipelineCloneMessageBytes(&message))
	if err == nil {
		message = cloneDispatchMessage(message)
		if budget != p.priorityIngressBudget && pipelineOwnedMessageBytes(&message) > pipelineMaxOwnedInputBytes {
			permit.Release()
			return errors.WithStack(errStepQueueFull)
		}
		lease, err := p.snapshotIngressLease(&message)
		if err != nil {
			permit.Release()
			return err
		}
		select {
		case ch <- pipelineIngress{message: message, permit: permit, lease: lease, decode: decode, reply: reply}:
			decode, reply = nil, nil
			return nil
		default:
			p.snapshotResources.forget(lease)
			permit.Release()
		}
	}
	e.stepQueueFullCount.Add(1)
	return errors.WithStack(errStepQueueFull)
}

func (p *engineStoragePipeline) firstFailure(err error) error {
	p.failureMu.Lock()
	defer p.failureMu.Unlock()
	if p.failure == nil && err != nil {
		p.failure = err
	}
	return p.failure
}

// All opaque local responses are routed here, in their original order. Each
// self Step is folded before another mutation or a following remote response.
func (e *Engine) routePipelineResponses(messages []*raftpb.Message) error {
	for _, message := range messages {
		if failure := e.storagePipeline.firstFailure(nil); failure != nil {
			return failure
		}
		if message == nil {
			return errors.WithStack(errInvalidStorageWork)
		}
		if message.GetTo() == e.nodeID {
			if err := e.stepPipelineResponse(message); err != nil {
				return err
			}
		} else if err := e.sendPipelineMessage(message); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) stepPipelineResponse(message *raftpb.Message) error {
	term := e.rawNode.BasicStatus().GetTerm()
	if err := e.stepRawNode(message); err != nil {
		return errors.WithStack(err)
	}
	if message.GetType() == raftpb.MsgStorageAppendResp {
		e.storagePipeline.ledger.stabilize(message, term)
	}
	return e.foldPipelineReady()
}

func (e *Engine) sendPipelineMessage(message *raftpb.Message) error {
	p := e.storagePipeline
	if reply := p.commitMessages[message]; reply != nil {
		reply.routed = true
		delete(p.commitMessages, message)
		return nil
	}
	if e.skipDispatchMessage(*message) {
		return nil
	}
	return e.enqueueDispatchMessage(*message)
}

func pipelineMessageBytes(message *raftpb.Message) uint64 {
	// Include detached pointer slices, input/receipt descriptors and task state,
	// not just serialized payload. Payload backing retention is also ledgered.
	size := proto.Size(message)
	if size < 0 {
		return math.MaxUint64
	}
	headers := pipelineMessageHeaders(message)
	if uint64(size) > math.MaxUint64-headers {
		return math.MaxUint64
	}
	return uint64(size) + headers
}

func pipelineMessageHeaders(message *raftpb.Message) uint64 {
	size := uint64(pipelineTaskOverhead) + uint64(len(message.Entries))*pipelineEntryOverhead + uint64(len(message.Responses))*pipelineResponseOverhead
	for _, response := range message.Responses {
		if response != nil {
			size += pipelineMessageHeaders(response)
		}
	}
	return size
}

func (e *Engine) foldPipelineReady() error {
	p := e.storagePipeline
	if failure := p.firstFailure(nil); failure != nil {
		return failure
	}
	for e.rawNode.HasReady() {
		e.rebindPipelinePendingReads()
		rd, size, err := e.borrowPipelineReady()
		if err != nil {
			return err
		}
		permit, err := p.reserveReadyOwnership(*rd, size)
		if err != nil {
			// Upstream has no append-Ready size bound. Full ingress/atomic
			// overshoot admission is still an activation gate for this runtime.
			return errors.Wrap(errStoragePipelineResource, "atomic Ready exceeds prototype routing headroom")
		}
		p.failedReadyPermit = permit
		if err := e.handleBorrowedPipelineReady(*rd); err != nil {
			return err
		}
		p.failedReady, p.failedReadyPermit = nil, nil
		*rd = etcdraft.Ready{}
		permit.Release()
		p.retireReadyReads()
		if p.snapshotView != nil {
			p.snapshotView.retireClones()
		}
		// Async Ready is accepted by Ready itself, not a later Advance. Only
		// now release local drop feedback, including mandatory SnapshotFailure.
		e.flushDeferredDispatchReports()
	}
	if p.snapshotView != nil {
		p.snapshotView.retireClones()
	}
	return nil
}

func (e *Engine) handleBorrowedPipelineReady(rd etcdraft.Ready) error {
	p := e.storagePipeline
	if hasMVCCWALJournal(p.persist) && !etcdraft.IsEmptySnap(rd.Snapshot) {
		if !e.snapshotTransition.Load() || p.diskOutstanding != 0 || p.applyOutstanding != 0 {
			return errors.WithStack(errMVCCSnapshotGenerationRequired)
		}
		return e.installReceivedMVCCReady(rd)
	}
	return e.routePipelineReady(rd)
}

func (p *engineStoragePipeline) reserveReadyOwnership(rd etcdraft.Ready, size uint64) (*storageWorkPermit, error) {
	permit, err := p.readyBudget.tryAcquire(size)
	if err != nil {
		return nil, err
	}
	root, bulk := p.controlOwnership, false
	for _, message := range rd.Messages {
		if (message.GetType() == raftpb.MsgStorageAppend || message.GetType() == raftpb.MsgStorageApply) &&
			(len(message.Entries) != 0 || message.Snapshot != nil) {
			root, bulk = p.bulkOwnership, true
			break
		}
	}
	parent, err := root.acquire(size, 1, bulk)
	if err != nil {
		permit.Release()
		return nil, err
	}
	permit.parent = parent
	return permit, nil
}

func (e *Engine) routePipelineReady(rd etcdraft.Ready) error {
	e.fencePipelineCommitReplies(&rd)
	e.capturePromotionWALRoutes()
	for _, message := range rd.Messages {
		if err := e.routePipelineReadyMessage(message); err != nil {
			return err
		}
	}
	if e.pendingWALVerifiedRoutes != nil {
		// A heartbeat response can bypass the Raft append thread. Serialize
		// the route-only write behind earlier HardState on the disk worker.
		if err := e.queuePipelineVerifiedRoutes(); err != nil {
			return err
		}
	}
	e.handlePipelineReadStates(rd.ReadStates)
	return nil
}

// A heartbeat reply can precede the local append message in Ready.
// Tag both standalone and nested responses before routing any message.
func (e *Engine) fencePipelineCommitReplies(rd *etcdraft.Ready) {
	p := e.storagePipeline
	previous := p.commitIndex.Load()
	if rd.GetCommit() > e.applied {
		p.commitIndex.Store(rd.GetCommit())
		p.commitDisk = p.diskIssued + 1
	}
	index := max(p.commitIndex.Load(), e.followerCommit)
	if index <= e.applied && p.commitDisk <= p.diskRetired {
		return
	}
	for _, msg := range rd.Messages {
		if msg.GetType() == raftpb.MsgStorageAppend {
			msg.Responses = e.tagPipelineCommitReplies(msg.Responses, previous, index, p.commitDisk)
		}
	}
	rd.Messages = e.tagPipelineCommitReplies(rd.Messages, previous, index, p.commitDisk)
}

// Only safely retryable control responses can be withheld under pressure.
// Keep local storage completions in their original order.
func (e *Engine) tagPipelineCommitReplies(messages []*raftpb.Message, previous, index, disk uint64) []*raftpb.Message {
	var keep []*raftpb.Message
	for i, msg := range messages {
		if isFollowerResponse(msg.GetType()) && !e.skipDispatchMessage(*msg) && !e.holdPipelineCommitReply(msg, previous, index, disk) {
			e.dispatchDropCount.Add(1)
			if keep == nil {
				keep = make([]*raftpb.Message, 0, len(messages))
				keep = append(keep, messages[:i]...)
			}
		} else if keep != nil {
			keep = append(keep, msg)
		}
	}
	if keep != nil {
		return keep
	}
	return messages
}

func (e *Engine) holdPipelineCommitReply(msg *raftpb.Message, previous, index, disk uint64) bool {
	req := dispatchRequest{msg: *msg, commitReply: true}
	if e.peerMVCCAuth != nil {
		if err := e.captureMVCCDispatch(&req); err != nil {
			return false
		}
	}
	p := e.storagePipeline
	bytes := pipelineAddBytes(outboundDispatchBytes(&req.msg), outboundPromotionBytes(req))
	routeBytes := uint64(len(req.senderRoute.ID)+len(req.senderRoute.Address)) * outboundCapacityFactor
	bytes = pipelineAddBytes(bytes, routeBytes)
	bytes = pipelineAddBytes(bytes, outboundSnapshotPeerBytes(req.senderRoute.Peers))
	if p.stepReply != nil && bytes <= p.stepReply.bytes {
		req.msg = cloneDispatchMessage(req.msg)
		req.permit = p.stepReply
		p.stepReply = nil
	} else {
		var ok bool
		req, ok = e.tryOwnDispatchRequest(req)
		if !ok {
			return false
		}
	}
	route := e.captureRemovedLeaderRoute(msg, previous, index)
	reply := &pipelineCommitReply{dispatcher: e.peerDispatchers[msg.GetTo()], index: index, diskFence: disk, route: route, request: req}
	if p.commitMessages == nil {
		p.commitMessages = make(map[*raftpb.Message]*pipelineCommitReply)
	}
	p.commitMessages[msg] = reply
	p.commitReplies = append(p.commitReplies, reply)
	return true
}

func (e *Engine) releasePipelineCommitReplies() error {
	p := e.storagePipeline
	if len(p.commitReplies) > 0 {
		if err := p.firstFailure(nil); err != nil {
			return err
		}
	}
	kept := p.commitReplies[:0]
	for _, reply := range p.commitReplies {
		if !reply.routed || p.diskRetired < reply.diskFence || e.applied < reply.index || e.snapshotTransition.Load() || !e.tryDispatchPipelineCommitReply(reply) {
			kept = append(kept, reply)
		}
	}
	clear(p.commitReplies[len(kept):])
	p.commitReplies = kept
	return nil
}

func (e *Engine) tryDispatchPipelineCommitReply(reply *pipelineCommitReply) bool {
	req := reply.request
	pd := e.peerDispatchers[req.msg.GetTo()]
	if pd == nil || pd != reply.dispatcher {
		if peer := reply.route.take(reply.dispatcher, reply.index); peer.NodeID != 0 {
			e.sendRemovedLeaderReply(peer, req)
		} else {
			closeDispatchRequest(req)
		}
		return true
	}
	lane := e.selectDispatchLaneForMessage(pd, req.msg)
	select {
	case lane <- req:
		return true
	default:
		return false
	}
}

func (e *Engine) routePipelineReadyMessage(message *raftpb.Message) error {
	if message == nil {
		return errors.WithStack(errInvalidStorageWork)
	}
	if message.GetType() == raftpb.MsgStorageAppend {
		return e.queuePipelineAppend(message)
	}
	if message.GetType() == raftpb.MsgStorageApply {
		return e.queuePipelineApply(message)
	}
	if message.GetTo() == e.nodeID {
		return errors.Wrap(errInvalidStorageWork, "unexpected Ready self response")
	}
	err := e.sendPipelineMessage(message)
	e.retirePipelineNetworkRead(message)
	return err
}

func (e *Engine) handlePipelineReadStates(states []etcdraft.ReadState) {
	// Even VerifyLeader's read receipt waits for the actually applied prefix.
	for _, state := range states {
		if id, ok := decodeReadContext(state.RequestCtx); ok {
			if owned := e.storagePipeline.readOwnership[id]; owned != nil {
				owned.ready, owned.pendingCommit = true, false
			}
			e.recordPipelineReadIndex(id, state.Index)
		}
	}
}

func (e *Engine) recordPipelineReadIndex(id, index uint64) {
	e.pending.Lock()
	defer e.pending.Unlock()
	if req, found := e.pendingReads[id]; found {
		req.target, req.waitApplied = index, true
		e.pendingReads[id] = req
	}
}

func detachPipelineMessage(message *raftpb.Message) {
	// Detach pointer arrays without copying user data. Task lifetime must not
	// pin an unrelated unstable suffix through an upstream slice's capacity.
	message.Entries = append([]*raftpb.Entry(nil), message.Entries...)
	message.Responses = append([]*raftpb.Message(nil), message.Responses...)
	for _, response := range message.Responses {
		if response != nil {
			detachPipelineMessage(response)
		}
	}
}

func (e *Engine) queuePipelineAppend(message *raftpb.Message) error {
	p := e.storagePipeline
	if !etcdraft.IsEmptySnap(message.Snapshot) {
		return e.queuePipelineReceivedSave(message)
	}
	if err := p.ledger.retain(message); err != nil {
		return errors.Wrap(errStoragePipelineResource, err.Error())
	}
	budget := p.diskBulk
	if len(message.Entries) == 0 {
		budget = p.diskControl
	}
	routes := e.takeWALVerifiedRoutes()
	size := pipelineTaskMessageBytes(message) + retainedWALVerifiedRouteBytes(routes)
	permit, err := budget.tryAcquire(size)
	if err != nil {
		return errors.Wrap(errStoragePipelineResource, err.Error())
	}
	detachPipelineMessage(message)
	work, err := asyncStorageAppendWorkWithRoutes(p.persist, message, routes)
	if err != nil {
		permit.Release()
		return err
	}
	p.queuePipelineAppendWork(&pipelineTask{permit: permit, message: message}, work, size)
	return nil
}

func (e *Engine) queuePipelineVerifiedRoutes() error {
	p := e.storagePipeline
	routes := e.takeWALVerifiedRoutes()
	size := pipelineTaskOverhead + retainedWALVerifiedRouteBytes(routes)
	permit, err := p.diskControl.tryAcquire(size)
	if err != nil {
		return errors.Wrap(errStoragePipelineResource, "verified route persistence")
	}
	work := storageWork{run: func() (any, error) {
		return nil, persistReadyWithRoutes(p.persist, etcdraft.Ready{}, nil, routes)
	}}
	p.queuePipelineAppendWork(&pipelineTask{permit: permit}, work, size)
	return nil
}

func (p *engineStoragePipeline) queuePipelineAppendWork(task *pipelineTask, work storageWork, size uint64) {
	run := work.run
	work.run = func() (any, error) {
		if err := p.firstFailure(nil); err != nil {
			return nil, err
		}
		value, err := runStorageWork(run)
		if err != nil {
			err = p.firstFailure(err)
		}
		return value, err
	}
	work.token, work.retainedBytes = task, size
	task.work = work
	p.diskIssued++
	task.diskSequence = p.diskIssued
	// A follower can inherit a membership change and win leadership before
	// its disk actor publishes the append. Fence that interval as well.
	for _, entry := range task.message.GetEntries() {
		if entry.GetType() == raftpb.EntryConfChange || entry.GetType() == raftpb.EntryConfChangeV2 {
			p.configurationDiskFence = task.diskSequence
		}
	}
	p.diskDeferred = append(p.diskDeferred, task)
	p.diskOutstanding++
}

func (e *Engine) queuePipelineApply(message *raftpb.Message) error {
	p := e.storagePipeline
	if message.GetTo() != etcdraft.LocalApplyThread || !etcdraft.IsEmptySnap(message.Snapshot) {
		return errors.WithStack(errInvalidStorageWork)
	}
	permit, err := p.applyBudget.tryAcquire(pipelineTaskMessageBytes(message))
	if err != nil {
		return errors.Wrap(errStoragePipelineResource, err.Error())
	}
	detachPipelineMessage(message)
	task := &pipelineTask{permit: permit, message: message, inputs: make([]normalApplyInput, len(message.Entries)), diskFence: p.diskIssued}
	task.configEnv = pipelineConfigurationEnvironment{fsm: e.fsm, dataDir: e.dataDir, fsmSnapDir: e.fsmSnapDir, maxWALFiles: e.maxWALFiles}
	for i, entry := range message.Entries {
		task.inputs[i] = e.prepareNormalApply(*entry, false)
	}
	task.work = storageWork{token: task, retainedBytes: pipelineTaskMessageBytes(message), run: func() (any, error) {
		_, err := runStorageWork(func() (any, error) {
			return nil, p.executePipelineApply(task)
		})
		if err != nil {
			err = p.firstFailure(err)
		}
		return nil, err
	}}
	p.applyDeferred = append(p.applyDeferred, task)
	p.applyOutstanding++
	return nil
}

func (p *engineStoragePipeline) executePipelineApply(task *pipelineTask) error {
	entries := task.message.Entries
	walCursor := max(p.walApplyCursor, p.receivedApplyFloor)
	if err := authorizeMVCCApply(p.persist, walCursor, entries); err != nil {
		return err
	}
	var refreshed pipelineNormalConfiguration
	for i, input := range task.inputs {
		if err := p.firstFailure(nil); err != nil {
			return err
		}
		if input.index <= p.receivedApplyFloor {
			// Unlike cold-start volatile replay, a live received snapshot has
			// already restored this whole prefix, including volatile state.
			continue
		}
		if task.message.Entries[i].GetType() != raftpb.EntryNormal {
			if err := p.executePipelineConfiguration(task, task.message.Entries[i]); err != nil {
				return err
			}
			continue
		}
		if err := p.applyPipelineNormalEntry(task, &input, &refreshed); err != nil {
			return err
		}
	}
	if len(entries) != 0 {
		p.walApplyCursor = max(p.walApplyCursor, entries[len(entries)-1].GetIndex())
	}
	return nil
}

func (p *engineStoragePipeline) applyPipelineNormalEntry(task *pipelineTask, input *normalApplyInput, refreshed *pipelineNormalConfiguration) error {
	input.duplicate = input.index <= p.applyCursor
	if err := p.refreshPipelineNormalConfiguration(task, input, refreshed); err != nil {
		return err
	}
	receipt := executeNormalApply(*input)
	if receipt.err != nil {
		return receipt.err
	}
	task.receipts = append(task.receipts, receipt)
	if input.index > p.applyCursor {
		p.applyCursor = input.index
	}
	return nil
}

type pipelineNormalConfiguration struct {
	epoch uint64
	image *raftengine.NativeConfiguration
}

func (p *engineStoragePipeline) refreshPipelineNormalConfiguration(task *pipelineTask, input *normalApplyInput, refreshed *pipelineNormalConfiguration) error {
	epoch := p.configurationEpoch.Load()
	if input.duplicate || input.configEpoch == epoch {
		return nil
	}
	if refreshed.epoch != epoch {
		prefix := task.receipts
		task.receipts = nil
		image, err := p.normalApplyConfigurationAtPrefix(task, prefix)
		if err != nil {
			return err
		}
		refreshed.epoch, refreshed.image = epoch, image
	}
	input.nativeConfig = refreshed.image
	return nil
}

func flushPipelineTasks(worker *storageWorker, queue *[]*pipelineTask, budget *storageWorkBudget, fence uint64) error {
	for len(*queue) > 0 {
		task := (*queue)[0]
		if task.diskFence > fence {
			return nil
		}
		if err := worker.trySubmit(task.work, budget); err != nil {
			if errors.Is(err, errStorageWorkBackpressure) {
				return nil
			}
			return err
		}
		(*queue)[0] = nil
		*queue = (*queue)[1:]
	}
	return nil
}

func (p *engineStoragePipeline) flush() error {
	if err := flushPipelineTasks(p.disk, &p.diskDeferred, p.diskQueueBudget, math.MaxUint64); err != nil {
		return err
	}
	return flushPipelineTasks(p.apply, &p.applyDeferred, p.applyQueueBudget, p.diskRetired)
}

func (task *pipelineTask) retire() {
	permit := task.permit
	for _, configPermit := range task.configPermits {
		configPermit.Release()
	}
	*task = pipelineTask{}
	permit.Release()
}

func (e *Engine) completePipelineDisk(completion storageWorkCompletion) error {
	p := e.storagePipeline
	task, ok := completion.token.(*pipelineTask)
	if !ok || task == nil {
		return errors.WithStack(errInvalidStorageWork)
	}
	if task.normalization != nil {
		defer completion.Release()
		defer task.retire()
		p.diskOutstanding--
		p.diskRetired = maxUint64(p.diskRetired, task.diskSequence)
		return e.completePipelineNormalization(task.normalization, completion.err)
	}
	if task.snapshotPlan != nil {
		defer completion.Release()
		return e.completePipelineSnapshotDisk(task, completion.err)
	}
	if p.receiving != nil && task.configDisk == nil && completion.err == nil {
		p.heldSnapshotDisk = append(p.heldSnapshotDisk, completion)
		p.diskRetired = maxUint64(p.diskRetired, task.diskSequence)
		return nil
	}
	defer completion.Release()
	defer task.retire()
	p.diskOutstanding--
	p.diskRetired = maxUint64(p.diskRetired, task.diskSequence)
	return e.publishPipelineAppend(task, completion.err)
}

func (e *Engine) publishPipelineAppend(task *pipelineTask, err error) error {
	p := e.storagePipeline
	if task.configDisk != nil {
		return e.completePipelineConfigurationDisk(task.configDisk, err)
	}
	if err != nil {
		return err
	}
	if failure := p.firstFailure(nil); failure != nil {
		return failure
	}
	message := task.message
	if message == nil {
		return nil // A route-only save has no RawNode response or memory publication.
	}
	// MemoryStorage publication is owner-only and follows real Save/Sync.
	if err := e.pipelineMemoryStorageMutable(); err != nil {
		return err
	}
	if err := e.applyReadyEntries(message.Entries); err != nil {
		return errors.WithStack(err)
	}
	hs := &raftpb.HardState{Term: message.Term, Vote: message.Vote, Commit: message.Commit}
	if err := e.applyReadyHardState(hs); err != nil {
		return err
	}
	return e.routePipelineResponses(message.Responses)
}

func (e *Engine) completePipelineApply(completion storageWorkCompletion) error {
	p := e.storagePipeline
	defer completion.Release()
	task, ok := completion.token.(*pipelineTask)
	if !ok || task == nil {
		return errors.WithStack(errInvalidStorageWork)
	}
	defer task.retire()
	p.applyOutstanding--
	if task.snapshotPlan != nil {
		return e.completePipelineSnapshotApply(task, completion.err)
	}
	if err := e.publishPipelineReceipts(task.receipts); err != nil {
		return err
	}
	if completion.err != nil {
		return completion.err
	}
	if task.startupMigration {
		e.finishStartupReplayPeers()
		p.startupMigrated = true
		p.startupQueued = false
		return nil
	}
	if task.startup {
		p.startupDone = true
		return nil
	}
	if p.firstFailure(nil) != nil {
		return nil
	}
	if err := e.routePipelineApplyResponses(task.message.Responses); err != nil {
		return err
	}
	return e.releasePipelineCommitReplies()
}

func (e *Engine) publishPipelineReceipts(receipts []normalApplyReceipt) error {
	p := e.storagePipeline
	// Preserve completed prefix verdicts even if this task (or the other actor)
	// subsequently failed. The failed entry never has a successful receipt.
	for _, receipt := range receipts {
		if p.quiescing && receipt.index > p.shutdownCommit && !receipt.duplicate {
			// Drain real FSM effects, but shutdown did not confirm the caller's
			// outcome when this entry only became committed during quiescence.
			e.setApplied(receipt.index)
			continue
		}
		if err := e.publishNormalApply(receipt); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) stepPipelinePeer(message *raftpb.Message, routes mvccInboundRoutes) error {
	if message.GetType() == raftpb.MsgSnap || !etcdraft.IsEmptySnap(message.Snapshot) {
		e.nativeConfigurationCache = nil
	}
	if err := e.stepWithMVCCReplyRoute(message, routes); err != nil {
		return err
	}
	if isLeaderContactMessage(message.GetType()) {
		e.followerCommit = e.rawNode.BasicStatus().GetCommit()
	}
	return nil
}

func (e *Engine) stepPipelineOwner(message *raftpb.Message) error {
	verified, routes, err := e.unwrapMVCCPeerMessage(context.Background(), *message)
	if errors.Is(err, errMVCCPeerParticipation) {
		return nil
	}
	if err != nil {
		return err
	}
	message = &verified
	if message.GetType() == raftpb.MsgSnap || !etcdraft.IsEmptySnap(message.Snapshot) {
		return e.queuePipelineReceivedFrontWithLease(message, nil, routes.snapshot)
	}
	e.recordLeaderContact(*message)
	if err := e.stepPipelinePeer(message, routes); err != nil {
		if errors.Is(err, etcdraft.ErrStepPeerNotFound) {
			return nil
		}
		return err
	}
	e.recordQuorumAck(*message)
	return nil
}

// startupPipeline is invoked only after replay's real actor receipts and all
// resulting self responses have drained. No owner-side durable FSM call occurs.
func (e *Engine) startupPipeline() error {
	p := e.storagePipeline
	if p.recoveryNormalization != nil {
		return nil
	}
	if needsPreCampaignRecovery(e.fsm) && !p.startupMigrated {
		return e.queuePipelineStartup(true)
	}
	if !p.campaignChecked {
		return e.preparePipelineCampaign()
	}
	if !p.startupQueued {
		return e.queuePipelineStartup(false)
	} else if p.startupDone {
		before, status := e.observeNativeStatus()
		if err := e.publishRecoveredAdmission(); err != nil {
			e.invalidateAdmission()
			return err
		}
		e.admissionPublished, e.admissionDirty = true, false
		p.started = true
		e.publishStatus(before, status)
		e.markStarted()
	}
	return nil
}

func (e *Engine) preparePipelineCampaign() error {
	if err := e.validateMVCCSnapshotRouteStartup(); err != nil {
		return err
	}
	e.storagePipeline.campaignChecked = true
	if e.rawNode.BasicStatus().RaftState != etcdraft.StateLeader && e.shouldCampaignSingleNode() {
		return errors.WithStack(e.rawNode.Campaign())
	}
	return nil
}

func (e *Engine) queuePipelineStartup(migration bool) error {
	p := e.storagePipeline
	permit, err := p.applyBudget.tryAcquire(pipelineTaskOverhead)
	if err != nil {
		return errors.Wrap(errStoragePipelineResource, "startup receipt reservation")
	}
	fsm, index, dataDir, peers := e.fsm, e.applied, e.dataDir, e.startupReplayPeers
	task := &pipelineTask{permit: permit, startup: true, startupMigration: migration, diskFence: p.diskIssued}
	task.work = storageWork{token: task, retainedBytes: pipelineTaskOverhead, run: func() (any, error) {
		return nil, p.runPipelineStartup(fsm, index, dataDir, migration, peers)
	}}
	p.applyDeferred = append(p.applyDeferred, task)
	p.applyOutstanding++
	p.startupQueued = true
	return nil
}

func (p *engineStoragePipeline) runPipelineStartup(fsm StateMachine, index uint64, dataDir string, migration bool, peers *configApplyPlan) error {
	if err := p.firstFailure(nil); err != nil {
		return err
	}
	_, err := runStorageWork(func() (any, error) {
		if writer, ok := fsm.(raftengine.AppliedIndexWriter); ok && index != 0 {
			if err := writer.SetDurableAppliedIndex(index); err != nil {
				return nil, errors.WithStack(err)
			}
		}
		if !migration && needsPreCampaignRecovery(fsm) {
			return nil, syncStartupRecovery(p.persist, fsm, dataDir)
		}
		if err := completeStartupRecovery(p.persist, fsm, dataDir, index); err != nil {
			return nil, err
		}
		return nil, finishStartupReplayPublication(fsm, dataDir, peers)
	})
	if err != nil {
		return p.firstFailure(err)
	}
	return nil
}

func (e *Engine) beginPipelineShutdown(err error) {
	p := e.storagePipeline
	if !p.quiescing {
		p.shutdownCommit = e.rawNode.BasicStatus().GetCommit()
	}
	if err != nil {
		err = p.firstFailure(err)
	}
	p.ingressMu.Lock()
	p.stopping.Store(true)
	p.ingressMu.Unlock()
	p.bulkPaused.Store(true)
	p.quiescing = true
	e.publishShutdown(err)
	// A failure after graceful authority revocation still needs its first cause.
	if err != nil {
		e.mu.Lock()
		if e.runErr == nil {
			e.runErr = err
		}
		e.mu.Unlock()
	}
	// Quiescence no longer consumes reliable transport reports. Signal their
	// terminal escape before joining workers, without retiring an active request.
	e.requestShutdown()
}

func retirePipelineDeferred(queue *[]*pipelineTask, outstanding *int) {
	for _, task := range *queue {
		if task.configDisk != nil {
			task.configDisk.reply <- pipelineConfigurationReply{err: errStorageWorkerClosed}
		}
		if task.snapshotPlan != nil && (task.snapshotStage == pipelineReceivedSave || task.snapshotStage == pipelineReceivedRelease) {
			task.snapshotPlan.frontReply <- errStorageWorkerClosed
		}
		task.retire()
		*outstanding--
	}
	*queue = nil
}

func (p *engineStoragePipeline) stopActorsOnFailure() {
	retirePipelineDeferred(&p.diskDeferred, &p.diskOutstanding)
	retirePipelineDeferred(&p.applyDeferred, &p.applyOutstanding)
	p.disk.quiesce()
	p.apply.quiesce()
	p.actorsQuiesced = true
}

func (p *engineStoragePipeline) updateAdmission() {
	diskBytes, diskItems := p.diskBulk.usage()
	applyBytes, applyItems := p.applyBudget.usage()
	debtBytes, debtItems := p.bulkOwnership.debt()
	p.bulkPaused.Store(p.quiescing || !p.started || debtBytes != 0 || debtItems != 0 || len(p.diskDeferred) > 0 || len(p.applyDeferred) > 0 ||
		diskBytes > pipelineBulkBytes-pipelineEntryRoom || applyBytes > pipelineBulkBytes-pipelineEntryRoom ||
		diskItems >= pipelineBulkItems-1 || applyItems >= pipelineBulkItems-1)
}

func (p *engineStoragePipeline) retireIngress() {
	p.retireFailedIngress()
	for i := range p.deferredSnapshots {
		p.deferredSnapshots[i].release()
	}
	p.deferredSnapshots = nil
	for _, ch := range []chan pipelineIngress{p.bulk, p.priority} {
		for {
			select {
			case input := <-ch:
				input.release()
			default:
				goto next
			}
		}
	next:
	}
}

func (p *engineStoragePipeline) retireFailedIngress() {
	for _, input := range p.failedIngress {
		// Only after joins/RawNode disposal: even a transferred ReadIndex
		// message header no longer has an upstream reader at this boundary.
		input.message = raftpb.Message{}
		input.release()
	}
	p.failedIngress = nil
}

// runStoragePipeline never calls Advance, fail, shutdown or a synchronous
// snapshot helper. The outer Engine.run owns doneCh. Even on fatal shutdown,
// storage is not closed until both actors deliver all actual completions.
func (e *Engine) runStoragePipeline() {
	p := e.storagePipeline
	if p.snapshotView == nil {
		e.beginPipelineShutdown(errors.Wrap(errInvalidStorageWork, "async snapshot storage view required"))
	}
	p.applyCursor = e.applied
	p.commitIndex.Store(e.rawNode.BasicStatus().GetCommit())
	p.walApplyCursor = e.rawNode.BasicStatus().Applied
	e.initPipelineSnapshotFiles()
	ticker := time.NewTicker(e.tickInterval)
	defer ticker.Stop()
	completions := pipelineCompletionStreams{disk: p.disk.completions, apply: p.apply.completions}
	for {
		again, err := e.preparePipelineTurn()
		if err != nil {
			e.beginPipelineShutdown(err)
			continue
		}
		if again {
			continue
		}
		if completions.disk == nil && completions.apply == nil {
			e.finishStoragePipeline()
			return
		}
		p.updateAdmission()
		if !p.quiescing && p.started {
			e.refreshStatus()
			e.resolveReadyReads()
			e.handlePipelineAdmin()
		}
		if err := e.selectPipelineEvent(ticker.C, &completions); err != nil {
			e.beginPipelineShutdown(err)
		}
	}
}

func (e *Engine) preparePipelineTurn() (bool, error) {
	p := e.storagePipeline
	if failure := p.firstFailure(nil); failure != nil {
		e.retirePipelineAfterFailure(failure)
		return false, nil
	}
	if e.isClosing() && !p.quiescing {
		e.beginPipelineShutdown(nil)
	}
	if err := e.queuePipelineRecoveryNormalization(); err != nil {
		return false, err
	}
	if err := e.sendPipelineLearnerSnapshots(); err != nil {
		return false, err
	}
	if err := e.foldPipelineReady(); err != nil {
		return false, err
	}
	if !p.quiescing {
		e.retirePipelineReadOwnership()
	}
	again, err := e.progressPipelineRecoveryActors()
	if err != nil || again {
		return again, err
	}
	p.updateAdmission()
	return e.consumeDeferredPipelineSnapshot()
}

func (e *Engine) retirePipelineAfterFailure(failure error) {
	p := e.storagePipeline
	e.beginPipelineShutdown(failure)
	if !p.actorsQuiesced {
		e.retireHeldSnapshotDisk()
		p.stopActorsOnFailure()
	}
}

func (e *Engine) progressPipelineRecoveryActors() (bool, error) {
	again, err := e.progressPipelineActors()
	if err != nil {
		return false, err
	}
	if err := e.completePipelineSnapshotRecovery(); err != nil {
		return false, err
	}
	return again, e.releasePipelineCommitReplies()
}

func (e *Engine) queuePipelineRecoveryNormalization() error {
	p := e.storagePipeline
	if p.quiescing || p.recoveryNormalization == nil || p.recoveryNormalization.queued {
		return nil
	}
	return e.queuePipelineNormalization(p.recoveryNormalization)
}

func (e *Engine) consumeDeferredPipelineSnapshot() (bool, error) {
	p := e.storagePipeline
	if p.waitingForAuthenticatedSnapshot() && (p.quiescing || p.diskOutstanding != 0 || p.applyOutstanding != 0) {
		return false, nil
	}
	if !p.bulkPaused.Load() && p.receiving == nil && p.normalizingReceived == nil && len(p.deferredSnapshots) > 0 {
		input := p.deferredSnapshots[0]
		p.deferredSnapshots[0] = pipelineIngress{}
		p.deferredSnapshots = p.deferredSnapshots[1:]
		return true, e.consumePipelineIngress(input)
	}
	return false, nil
}

func (e *Engine) progressPipelineActors() (bool, error) {
	p := e.storagePipeline
	if p.actorsQuiesced {
		return false, nil
	}
	if !p.waitingForAuthenticatedSnapshot() {
		if err := e.maybeQueuePipelineCheckpoint(); err != nil {
			return false, err
		}
	}
	if err := p.flush(); err != nil {
		return false, err
	}
	if p.diskOutstanding != 0 || p.applyOutstanding != 0 || e.rawNode.HasReady() {
		return false, nil
	}
	if p.quiescing {
		p.disk.quiesce()
		p.apply.quiesce()
		p.actorsQuiesced = true
		return false, nil
	}
	if !p.started {
		return true, e.startupPipeline()
	}
	return false, nil
}

func (e *Engine) finishStoragePipeline() {
	p := e.storagePipeline
	// Closed completion channels precede worker done; join the final epilogue.
	<-p.disk.done
	<-p.apply.done
	e.nativeConfigurationCache = nil
	e.rawNode = nil
	for _, reply := range p.commitReplies {
		closeDispatchRequest(reply.request)
	}
	p.commitReplies, p.commitMessages = nil, nil
	p.snapshotReply.Release()
	p.snapshotReply = nil
	p.failedReady = nil
	p.failedReadyPermit.Release()
	p.failedReadyPermit = nil
	p.retireFailedIngress()
	if p.snapshotView != nil {
		p.snapshotView.close()
	}
	e.retirePipelineNormalizations()
	p.retireReadyReads()
	e.retirePipelineReadOwnership()
	e.retirePipelineSnapshotPins()
	e.snapshotConfigurations = snapshotConfigurationHistory{}
	p.retireConfigurationHistory()
	p.configuration = nil
	p.ledger.discard()
	p.retireIngress()
	e.finishShutdown(e.currentErrorOrClosed())
}

type pipelineCompletionStreams struct {
	disk, apply <-chan storageWorkCompletion
}

type pipelineInputStreams struct {
	tick           <-chan time.Time
	proposal       <-chan proposalRequest
	read           <-chan readRequest
	bulk, priority <-chan pipelineIngress
	reports        <-chan dispatchReport
	close          <-chan struct{}
}

func (e *Engine) pipelineInputs(tick <-chan time.Time) pipelineInputStreams {
	p := e.storagePipeline
	var inputs pipelineInputStreams
	if p.quiescing {
		return inputs
	}
	if p.waitingForAuthenticatedSnapshot() {
		inputs.close = e.closeCh
		return inputs
	}
	inputs.close, inputs.priority, inputs.reports = e.closeCh, p.priority, e.dispatchReportCh
	if p.started {
		inputs.tick, inputs.read = tick, e.readCh
	}
	if !p.bulkPaused.Load() {
		inputs.proposal, inputs.bulk = e.proposeCh, p.bulk
	}
	return inputs
}

func (e *Engine) selectPipelineEvent(tick <-chan time.Time, completions *pipelineCompletionStreams) error {
	inputs := e.pipelineInputs(tick)
	select {
	case <-inputs.close:
		e.beginPipelineShutdown(nil)
	case <-inputs.tick:
		e.tickPipeline()
	case request := <-inputs.proposal:
		e.handlePipelineProposal(request)
	case request := <-inputs.read:
		e.handlePipelineRead(request)
	case input := <-inputs.priority:
		return e.consumePipelineIngress(input)
	case input := <-inputs.bulk:
		return e.consumePipelineIngress(input)
	case report := <-inputs.reports:
		e.reportPipelineDispatch(report)
	case completion, ok := <-completions.disk:
		return e.consumePipelineDisk(completion, ok, completions)
	case completion, ok := <-completions.apply:
		return e.consumePipelineApply(completion, ok, completions)
	}
	return nil
}

func (e *Engine) handlePipelineAdmin() {
	if e.storagePipeline.waitingForAuthenticatedSnapshot() {
		return
	}
	select {
	case request := <-e.adminCh:
		if e.configurationTransition.Load() {
			request.done <- adminResult{err: errors.WithStack(errMembershipConfChangePending)}
		} else {
			e.admitPipelineAdmin(request)
		}
	default:
	}
}

func (e *Engine) tickPipeline() {
	if e.storagePipeline.firstFailure(nil) == nil {
		e.storagePipeline.checkpointAttempt = 0
		e.rawNode.Tick()
	}
}

func (e *Engine) reportPipelineDispatch(report dispatchReport) {
	if e.storagePipeline.firstFailure(nil) == nil {
		e.handleDispatchReport(report)
	}
}

func (e *Engine) consumePipelineDisk(completion storageWorkCompletion, open bool, streams *pipelineCompletionStreams) error {
	if !open {
		streams.disk = nil
		return nil
	}
	if _, ok := completion.token.(pipelineSnapshotFinalization); ok {
		return completion.err
	}
	return e.completePipelineDisk(completion)
}

func (e *Engine) consumePipelineApply(completion storageWorkCompletion, open bool, streams *pipelineCompletionStreams) error {
	if !open {
		streams.apply = nil
		return nil
	}
	if request, ok := completion.token.(*pipelineSnapshotRequest); ok {
		if request.phase == pipelineReceivedFront {
			p := e.storagePipeline
			p.stepReply, p.snapshotReply = p.snapshotReply, nil
			defer p.finishStepReply()
		}
		return e.handlePipelineSnapshotRequest(request)
	}
	if request, ok := completion.token.(*pipelineConfigurationRequest); ok {
		return e.handlePipelineConfiguration(*request)
	}
	return e.completePipelineApply(completion)
}

func (e *Engine) handlePipelineProposal(request proposalRequest) {
	if failure := e.storagePipeline.firstFailure(nil); failure != nil {
		request.done <- proposalResult{err: failure}
		return
	}
	e.handleProposal(request)
}

func (e *Engine) handlePipelineRead(request readRequest) {
	if failure := e.storagePipeline.firstFailure(nil); failure != nil {
		request.done <- readResult{err: failure}
		return
	}
	e.admitPipelineRead(request)
}

func (e *Engine) consumePipelineIngress(input pipelineIngress) error {
	p := e.storagePipeline
	if input.message.GetType() == raftpb.MsgSnap && hasMVCCWALJournal(p.persist) {
		if p.diskOutstanding != 0 || p.applyOutstanding != 0 {
			p.deferredSnapshots = append(p.deferredSnapshots, input)
			e.beginSnapshotTransition()
			return nil
		}
		defer p.finishPipelineIngress(&input)
		p.stepReply, input.reply = input.reply, nil
		defer p.finishStepReply()
		return e.processAuthenticatedPipelineSnapshot(&input)
	}
	if p.shouldDeferSnapshotIngress(&input.message) {
		// Already accepted snapshots keep their ingress permit/lease. Move no
		// payload and leave the priority lane available for heartbeat/vote.
		p.deferredSnapshots = append(p.deferredSnapshots, input)
		return nil
	}
	p.stepReply, input.reply = input.reply, nil
	defer p.finishStepReply()
	e.retainPipelineNetworkRead(&input)
	defer p.finishPipelineIngress(&input)
	if err := e.storagePipeline.firstFailure(nil); err != nil {
		return err
	}
	if err := e.stepPipelineIngress(&input); err != nil {
		return err
	}
	// Transfer ownership to emitted work/unstable before ingress retirement.
	return e.foldPipelineReady()
}

func (e *Engine) stepPipelineIngress(input *pipelineIngress) error {
	p := e.storagePipeline
	if input.message.GetType() != raftpb.MsgSnap {
		return e.stepPipelineOwner(&input.message)
	}
	verified, routes, err := e.unwrapMVCCPeerMessage(context.Background(), input.message)
	if err != nil {
		var closeErr error
		if input.lease != nil {
			p.snapshotResources.forget(input.lease)
			closeErr = input.lease.close()
		}
		if errors.Is(err, errMVCCPeerParticipation) {
			return closeErr
		}
		return errors.Join(err, closeErr)
	}
	if err := e.queuePipelineReceivedFrontWithLease(&verified, input.lease, routes.snapshot); err != nil {
		return err
	}
	if p.normalizingReceived != nil {
		p.snapshotReply, p.stepReply = p.stepReply, nil
	}
	return nil
}

func (p *engineStoragePipeline) shouldDeferSnapshotIngress(msg *raftpb.Message) bool {
	if msg.GetType() != raftpb.MsgSnap || p.quiescing {
		return false
	}
	bytes, items := p.bulkOwnership.debt()
	return bytes != 0 || items != 0 || p.receiving != nil || p.normalizingReceived != nil
}

func (p *engineStoragePipeline) finishPipelineIngress(input *pipelineIngress) {
	if p.failedReady != nil {
		// RawNode has accepted this input but output reservation/routing failed.
		// Keep its existing reservation until real joins and RawNode disposal,
		// even when the failed Ready has no newly acquired permit of its own.
		p.failedIngress = append(p.failedIngress, input)
		return
	}
	input.release()
}

func (p *engineStoragePipeline) finishStepReply() {
	p.stepReply.Release()
	p.stepReply = nil
}
