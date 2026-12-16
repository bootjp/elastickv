package etcd

import (
	"maps"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type pipelineConfigurationPhase uint8

const (
	pipelineConfigurationFront pipelineConfigurationPhase = iota
	pipelineConfigurationNormalPrefix
	pipelineConfigurationPeers
	pipelineConfigurationSave
	pipelineConfigurationRelease
	pipelineConfigurationPublish
)

type pipelineConfigurationEnvironment struct {
	fsm                 StateMachine
	dataDir, fsmSnapDir string
	maxWALFiles         int
}

// Only the owner constructs this plan. All protocol state and peer addresses
// remain immutable until the enclosing apply task's completion is retired.
type pipelineConfigurationPlan struct {
	configApplyPlan
	v1                       *raftpb.ConfChange
	v2                       *raftpb.ConfChangeV2
	term                     uint64
	skipPersistence, capture bool
	snapshotPlan             *pipelineSnapshotPlan
	reservedBytes            uint64
}

type pipelineConfigurationRequest struct {
	phase    pipelineConfigurationPhase
	task     *pipelineTask
	entry    *raftpb.Entry
	prefix   []normalApplyReceipt
	plan     *pipelineConfigurationPlan
	snapshot *raftpb.Snapshot
	reply    chan pipelineConfigurationReply
}

type pipelineConfigurationReply struct {
	plan         *pipelineConfigurationPlan
	nativeConfig *raftengine.NativeConfiguration
	err          error
}

type pipelineConfigurationRetention struct {
	index  uint64
	permit *storageWorkPermit
}

func (p *engineStoragePipeline) retireConfigurationHistory() {
	for _, retained := range p.configurationHistory {
		retained.permit.Release()
	}
	p.configurationHistory = nil
}

func pipelineConfigurationBytes(message proto.Message) uint64 {
	switch value := message.(type) {
	case *raftpb.Snapshot:
		return pipelineOwnedSnapshotBytes(value)
	case *raftpb.ConfState:
		return pipelineOwnedConfStateBytes(value)
	case *raftpb.ConfChange:
		return pipelineAddBytes(pipelineTaskOverhead, pipelineAddBytes(uint64(cap(value.Context)), uint64(cap(value.ProtoReflect().GetUnknown()))))
	case *raftpb.ConfChangeV2:
		bytes := pipelineAddBytes(pipelineTaskOverhead, pipelineAddBytes(uint64(cap(value.Context)), uint64(cap(value.ProtoReflect().GetUnknown()))))
		bytes = pipelineAddBytes(bytes, pipelineArrayBytes(cap(value.Changes), pipelinePointerBytes))
		for _, change := range value.Changes {
			if change != nil {
				bytes = pipelineAddBytes(bytes, pipelineAddBytes(pipelineTaskOverhead, uint64(cap(change.ProtoReflect().GetUnknown()))))
			}
		}
		return bytes
	default:
	}
	size := proto.Size(message)
	if size < 0 {
		return pipelineControlBytes + 1
	}
	// Decoded configuration records have no bulk byte slices; account optional
	// fields, change descriptors and allocator rounding, including unknowns.
	return pipelineAddBytes(pipelineArrayBytes(size, pipelinePhysicalEntryBytes), pipelineTaskOverhead)
}

func (e *Engine) recordPipelineConfiguration(plan configApplyPlan) error {
	p := e.storagePipeline
	if err := e.prunePipelineConfigurationHistory(); err != nil {
		return err
	}
	permit, err := p.configurationHistoryBudget.tryAcquire(pipelineConfigurationBytes(&plan.confState))
	if err != nil {
		return errors.Wrap(errStoragePipelineResource, "retained configuration history limit")
	}
	if err := e.recordSnapshotConfiguration(plan); err != nil {
		permit.Release()
		return err
	}
	p.configurationHistory = append(p.configurationHistory, pipelineConfigurationRetention{index: plan.index, permit: permit})
	return e.prunePipelineConfigurationHistory()
}

func (e *Engine) prunePipelineConfigurationHistory() error {
	p := e.storagePipeline
	floor, err := e.storedSnapshotIndex()
	if err != nil {
		return errors.WithStack(err)
	}
	for _, index := range p.snapshotPins {
		if index < floor {
			floor = index
		}
	}
	e.snapshotConfigurations.pruneThrough(floor)
	if len(e.snapshotConfigurations.entries) == 0 {
		return nil
	}
	base := e.snapshotConfigurations.entries[0].index
	for len(p.configurationHistory) > 0 && p.configurationHistory[0].index < base {
		p.configurationHistory[0].permit.Release()
		p.configurationHistory[0] = pipelineConfigurationRetention{}
		p.configurationHistory = p.configurationHistory[1:]
	}
	return nil
}

func (p *engineStoragePipeline) configurationRequest(request pipelineConfigurationRequest) (*pipelineConfigurationPlan, error) {
	request.reply = make(chan pipelineConfigurationReply, 1)
	// Typed callbacks share the apply stream's FIFO, but are not work receipts:
	// the enclosing task remains executing and retains both reservations.
	p.apply.completions <- storageWorkCompletion{token: &request}
	reply := <-request.reply
	return reply.plan, reply.err
}

func (p *engineStoragePipeline) normalApplyConfigurationAtPrefix(task *pipelineTask, prefix []normalApplyReceipt) (*raftengine.NativeConfiguration, error) {
	request := pipelineConfigurationRequest{
		phase: pipelineConfigurationNormalPrefix, task: task, prefix: prefix,
		reply: make(chan pipelineConfigurationReply, 1),
	}
	p.apply.completions <- storageWorkCompletion{token: &request}
	reply := <-request.reply
	return reply.nativeConfig, reply.err
}

func (p *engineStoragePipeline) executePipelineConfiguration(task *pipelineTask, entry *raftpb.Entry) error {
	prefix := task.receipts
	task.receipts = nil
	plan, err := p.configurationRequest(pipelineConfigurationRequest{
		phase: pipelineConfigurationFront, task: task, entry: entry, prefix: prefix,
	})
	if err != nil {
		return err
	}
	fsm := task.configEnv.fsm
	clear := (&Engine{fsm: fsm}).deliverApplyIdentity(entry, entry.GetData())
	err = recordNamespaceConfigurationWithPromotion(fsm, plan.index, plan.confState, plan.promotion)
	clear()
	if err != nil {
		return err
	}
	request := pipelineConfigurationRequest{task: task, plan: plan}
	if !plan.skipPersistence {
		request.phase = pipelineConfigurationPeers
		if _, err := p.configurationRequest(request); err != nil {
			return err
		}
		if err := p.persistPipelineConfiguration(request); err != nil {
			return err
		}
	}
	request.phase = pipelineConfigurationPublish
	if _, err := p.configurationRequest(request); err != nil {
		return err
	}
	if plan.index > p.applyCursor {
		p.applyCursor = plan.index
	}
	return nil
}

func (p *engineStoragePipeline) persistPipelineConfiguration(request pipelineConfigurationRequest) error {
	if !request.plan.capture {
		return nil
	}
	snapshot, err := capturePipelineConfiguration(request.task.configEnv, request.plan)
	if err != nil {
		return err
	}
	if snapshot == nil {
		return nil
	}
	request.snapshot = snapshot
	request.phase = pipelineConfigurationSave
	if _, err := p.configurationRequest(request); err != nil {
		return err
	}
	request.phase = pipelineConfigurationRelease
	_, err = p.configurationRequest(request)
	return err
}

func capturePipelineConfiguration(env pipelineConfigurationEnvironment, plan *pipelineConfigurationPlan) (*raftpb.Snapshot, error) {
	snapshot, err := env.fsm.Snapshot()
	if err != nil {
		// Only capture itself can defer. Close, serialization and durable-index
		// errors are fatal even if they happen to wrap the same sentinel.
		if errors.Is(err, raftengine.ErrSnapshotDeferred) {
			return nil, nil
		}
		return nil, errors.WithStack(err)
	}
	plan.snapshotPlan.lease.snapshot = snapshot
	if writer, ok := env.fsm.(raftengine.AppliedIndexWriter); ok {
		if err := writer.SetDurableAppliedIndex(plan.index); err != nil {
			return nil, errors.WithStack(err)
		}
	}
	return plan.snapshotPlan.snapshot, nil
}

func (e *Engine) handlePipelineConfiguration(request pipelineConfigurationRequest) error {
	if request.phase == pipelineConfigurationNormalPrefix {
		return e.handlePipelineNormalPrefix(request)
	}
	if request.phase == pipelineConfigurationFront {
		if err := e.publishPipelineReceipts(request.prefix); err != nil {
			request.reply <- pipelineConfigurationReply{err: err}
			return err
		}
	}
	if err := e.storagePipeline.firstFailure(nil); err != nil {
		request.reply <- pipelineConfigurationReply{err: err}
		return err
	}
	if request.phase == pipelineConfigurationFront {
		plan, err := e.frontPipelineConfiguration(request)
		request.reply <- pipelineConfigurationReply{plan: plan, err: err}
		return err
	}
	if request.plan == nil || request.plan != e.storagePipeline.configuration {
		request.reply <- pipelineConfigurationReply{err: errInvalidStorageWork}
		return errors.WithStack(errInvalidStorageWork)
	}
	if request.phase == pipelineConfigurationPublish {
		err := e.publishPipelineConfiguration(request.plan)
		request.reply <- pipelineConfigurationReply{err: err}
		return err
	}
	if err := e.queuePipelineConfigurationDisk(request); err != nil {
		request.reply <- pipelineConfigurationReply{err: err}
		return err
	}
	return nil
}

func (e *Engine) handlePipelineNormalPrefix(request pipelineConfigurationRequest) error {
	if err := e.publishPipelineReceipts(request.prefix); err != nil {
		request.reply <- pipelineConfigurationReply{err: err}
		return err
	}
	if err := e.storagePipeline.firstFailure(nil); err != nil {
		request.reply <- pipelineConfigurationReply{err: err}
		return err
	}
	request.reply <- pipelineConfigurationReply{nativeConfig: e.captureApplyNativeConfiguration()}
	return nil
}

func (e *Engine) frontPipelineConfiguration(request pipelineConfigurationRequest) (*pipelineConfigurationPlan, error) {
	plan, err := e.reservePipelineConfiguration(request)
	if err != nil {
		return nil, err
	}
	switch request.entry.GetType() {
	case raftpb.EntryConfChange:
		plan.v1 = &raftpb.ConfChange{}
		if err := proto.Unmarshal(request.entry.GetData(), plan.v1); err != nil {
			return nil, errors.WithStack(err)
		}
	case raftpb.EntryConfChangeV2:
		plan.v2 = &raftpb.ConfChangeV2{}
		if err := proto.Unmarshal(request.entry.GetData(), plan.v2); err != nil {
			return nil, errors.WithStack(err)
		}
	case raftpb.EntryNormal:
		return nil, errors.WithStack(errInvalidStorageWork)
	default:
		return nil, errors.WithStack(errInvalidStorageWork)
	}
	e.configurationTransition.Store(true)
	e.ackTracker.reset()
	e.singleNodeLeaderAckMonoNs.Store(0)
	e.fireLeaderLossCallbacks()
	if plan.v1 != nil {
		plan.configApplyPlan, err = e.transitionConfChange(request.entry.GetIndex(), *plan.v1)
	} else {
		plan.configApplyPlan, err = e.transitionConfChangeV2(request.entry.GetIndex(), *plan.v2)
	}
	if err != nil {
		return nil, err
	}
	return e.finishPipelineConfigurationPlan(plan)
}

func (e *Engine) reservePipelineConfiguration(request pipelineConfigurationRequest) (*pipelineConfigurationPlan, error) {
	size, err := e.pipelineConfigurationPreflightBytes(request.entry)
	if err != nil {
		return nil, err
	}
	permit, err := e.storagePipeline.configurationBudget.tryAcquire(size)
	if err != nil {
		return nil, errors.Wrap(errStoragePipelineResource, "configuration preflight reservation")
	}
	request.task.configPermits = append(request.task.configPermits, permit)
	return &pipelineConfigurationPlan{reservedBytes: size, term: request.entry.GetTerm()}, nil
}

func (e *Engine) finishPipelineConfigurationPlan(plan *pipelineConfigurationPlan) (*pipelineConfigurationPlan, error) {
	size := pipelineConfigurationBytes(&plan.confState)
	if plan.v1 != nil {
		size += pipelineConfigurationBytes(plan.v1)
	} else {
		size += pipelineConfigurationBytes(plan.v2) + uint64(len(plan.v2.GetChanges()))*pipelineEntryOverhead
	}
	for _, peer := range plan.peers {
		size += uint64(len(peer.ID) + len(peer.Address) + pipelineEntryOverhead)
	}
	if size > plan.reservedBytes {
		return nil, errors.Wrap(errStoragePipelineResource, "configuration preflight projection exceeded")
	}
	snapshotIndex, err := e.storedSnapshotIndex()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	plan.skipPersistence = e.currentConfigIndex() >= plan.index || e.stageStartupReplayPeers(plan.configApplyPlan)
	plan.capture = e.shouldCapturePipelineConfiguration(plan.index, snapshotIndex)
	if plan.capture {
		captured, err := e.newPipelineSnapshotPlan(nil)
		if err != nil {
			return nil, err
		}
		captured.snapshot = &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(plan.index), Term: proto.Uint64(plan.term), ConfState: proto.CloneOf(&plan.confState)}}
		if e.requiresMVCCSnapshotRoutes() {
			updates := maps.Clone(e.snapshotAddressUpdates)
			updates.apply(plan.change(), plan.previousConf, &plan.confState, plan.index, plan.term)
			captured.snapshot.Metadata.ProtoReflect().SetUnknown(updates.encode(plan.index, &plan.confState))
		}
		captured.peers = append([]Peer(nil), plan.peers...)
		e.storagePipeline.snapshotPins[captured] = plan.index
		captured.files.pin(plan.index)
		plan.snapshotPlan = captured
	}
	e.storagePipeline.configuration = plan
	return plan, e.foldPipelineReady()
}

func (e *Engine) shouldCapturePipelineConfiguration(index, snapshotIndex uint64) bool {
	return index >= e.applied && index > snapshotIndex && e.startupReplayCleanup == nil
}

func (e *Engine) queuePipelineConfigurationDisk(request pipelineConfigurationRequest) error {
	p := e.storagePipeline
	size := uint64(pipelineTaskOverhead)
	if request.snapshot != nil {
		size += pipelineConfigurationBytes(request.snapshot)
	}
	budget := p.diskControl
	if request.phase == pipelineConfigurationSave {
		budget = p.diskBulk
	}
	permit, err := budget.tryAcquire(size)
	if err != nil {
		return errors.Wrap(errStoragePipelineResource, "configuration disk reservation")
	}
	task := &pipelineTask{permit: permit, configDisk: &request}
	env := request.task.configEnv
	task.work = storageWork{token: task, retainedBytes: size, run: func() (any, error) {
		if err := p.firstFailure(nil); err != nil {
			return nil, err
		}
		_, err := runStorageWork(func() (any, error) { return nil, runPipelineConfigurationDisk(p, env, request) })
		if err != nil {
			err = p.firstFailure(err)
		}
		return nil, err
	}}
	p.diskIssued++
	task.diskSequence = p.diskIssued
	p.diskDeferred = append(p.diskDeferred, task)
	p.diskOutstanding++
	return nil
}

func runPipelineConfigurationDisk(p *engineStoragePipeline, env pipelineConfigurationEnvironment, request pipelineConfigurationRequest) error {
	switch request.phase {
	case pipelineConfigurationPeers:
		return writeCurrentPersistedPeers(env.dataDir, request.plan.index, request.plan.peers)
	case pipelineConfigurationSave:
		if err := writePipelineCheckpoint(request.plan.snapshotPlan); err != nil {
			return err
		}
		return errors.WithStack(p.persist.SaveSnap(request.snapshot))
	case pipelineConfigurationRelease:
		if err := p.persist.Release(request.snapshot); err != nil {
			return errors.WithStack(err)
		}
		if request.plan.snapshotPlan != nil {
			_ = request.plan.snapshotPlan.files.purge(env, p.persist)
		}
		return nil
	case pipelineConfigurationFront, pipelineConfigurationNormalPrefix, pipelineConfigurationPublish:
		return errors.WithStack(errInvalidStorageWork)
	}
	return errors.WithStack(errInvalidStorageWork)
}

func (e *Engine) completePipelineConfigurationDisk(request *pipelineConfigurationRequest, err error) error {
	if failure := e.storagePipeline.firstFailure(nil); failure != nil {
		err = failure
	}
	if err == nil && request.phase == pipelineConfigurationSave {
		if err := e.pipelineMemoryStorageMutable(); err != nil {
			request.reply <- pipelineConfigurationReply{err: err}
			return err
		}
		snapshot := request.snapshot
		var published *raftpb.Snapshot
		published, err = publishLocalSnapshotDescriptor(e.storage, snapshot)
		if err == nil && e.storagePipeline.snapshotView != nil {
			e.storagePipeline.snapshotView.publish(published, true)
		}
	}
	request.reply <- pipelineConfigurationReply{err: err}
	return errors.WithStack(err)
}

func (plan *pipelineConfigurationPlan) change() raftpb.ConfChangeI {
	if plan.v1 != nil {
		return plan.v1
	}
	return plan.v2
}

func (e *Engine) publishPipelineConfiguration(plan *pipelineConfigurationPlan) error {
	if err := e.recordPipelineConfiguration(plan.configApplyPlan); err != nil {
		return err
	}
	if e.requiresMVCCSnapshotRoutes() {
		e.snapshotAddressUpdates.apply(plan.change(), plan.previousConf, &plan.confState, plan.index, plan.term)
	}
	if plan.v1 != nil {
		cc := plan.v1
		e.publishConfigChange(cc.GetType(), cc.GetNodeId(), cc.GetContext(), plan.index, plan.term, plan.confState)
	} else {
		e.publishConfigChangeV2(*plan.v2, plan.index, plan.term, plan.confState)
	}
	e.clearPendingConfChange(plan.index)
	e.setApplied(plan.index)
	e.ackTracker.reset()
	e.singleNodeLeaderAckMonoNs.Store(0)
	e.configurationTransition.Store(false)
	e.storagePipeline.configuration = nil
	e.storagePipeline.configurationEpoch.Add(1)
	if plan.snapshotPlan != nil {
		e.retirePipelineSnapshot(plan.snapshotPlan)
	}
	if !e.storagePipeline.quiescing || plan.index <= e.storagePipeline.shutdownCommit {
		if plan.v1 != nil {
			e.resolveConfigChange(plan.index, plan.v1.GetContext())
		} else {
			e.resolveConfigChange(plan.index, plan.v2.GetContext())
		}
	}
	e.alarmIfJoinedAsVoter(plan.confState)
	return nil
}
