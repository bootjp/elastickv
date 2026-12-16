package etcd

import (
	"bytes"
	"context"
	"io"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/confchange"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

func (e *Engine) attachAuthenticatedStoragePipeline(cfg OpenConfig, snapshot *raftpb.Snapshot) error {
	if !hasMVCCWALJournal(e.persist) || cfg.NativeAdmission != nil {
		return errors.New("asynchronous MVCC storage requires the local authenticated WAL journal")
	}
	p, err := newEngineStoragePipeline(e.persist)
	if err != nil {
		return err
	}
	e.storagePipeline = p
	p.applyCursor = e.applied
	e.initPipelineSnapshotFiles()
	if err := e.attachPipelineSnapshotView(cfg, snapshot); err != nil {
		e.stopUnstartedStoragePipeline()
		return err
	}
	return nil
}

func (e *Engine) stopUnstartedStoragePipeline() {
	p := e.storagePipeline
	if p == nil {
		return
	}
	p.stopActorsOnFailure()
	<-p.disk.done
	<-p.apply.done
	if p.snapshotView != nil {
		p.snapshotView.close()
	}
	e.retirePipelineNormalizations()
}

func (p *engineStoragePipeline) waitingForAuthenticatedSnapshot() bool {
	return len(p.deferredSnapshots) != 0 && hasMVCCWALJournal(p.persist)
}

// Both actors are idle before the native Step. The owner consumes the whole
// snapshot Ready itself so an old actor receipt cannot reach the new RawNode.
func (e *Engine) processAuthenticatedPipelineSnapshot(input *pipelineIngress) (retErr error) {
	p := e.storagePipeline
	defer func() {
		if retErr == nil {
			e.snapshotTransition.Store(len(p.deferredSnapshots) != 0 || p.receiving != nil ||
				p.normalizingReceived != nil || e.pipelineSnapshotRecoveryPending)
		}
	}()
	if input.lease != nil {
		defer p.snapshotResources.forget(input.lease)
		defer func() { retErr = errors.Join(retErr, input.lease.close()) }()
	}
	verified, routes, err := e.unwrapMVCCPeerMessage(context.Background(), input.message)
	if errors.Is(err, errMVCCPeerParticipation) {
		return nil
	}
	if err != nil {
		return err
	}
	e.beginSnapshotTransition()
	if err := e.withNative(context.Background(), nil, func() error {
		e.recordLeaderContact(verified)
		return e.stepPipelinePeer(&verified, routes)
	}); err != nil {
		return err
	}
	if e.rawNode.HasReady() {
		e.snapshotRoutes = routes.snapshot
		defer func() { e.snapshotRoutes = nil }()
		return e.foldPipelineReady()
	}
	return nil
}

func (e *Engine) queuePipelineReceivedFront(message *raftpb.Message) error {
	return e.queuePipelineReceivedFrontWithLease(message, nil, nil)
}

func (e *Engine) queuePipelineReceivedFrontWithLease(message *raftpb.Message, lease *pipelineSnapshotLease, candidate *snapshotRouteCandidate) error {
	obsolete := snapshotIndex(message.GetSnapshot()) <= e.rawNode.BasicStatus().GetCommit()
	if err := validatePipelineIngressWithObsolete(message, obsolete && e.requiresMVCCSnapshotRoutes()); err != nil {
		return err
	}
	if obsolete {
		// The native reject/current-prefix response does not install or clone
		// this body. Keep its real storage-response durability gating intact.
		plan, err := e.newPipelineSnapshotPlanWithLease(nil, lease)
		if err != nil {
			return err
		}
		if err := e.queuePipelineSnapshotDisk(plan, pipelineReceivedDiscard); err != nil {
			return err
		}
		return e.stepPipelinePeer(message, candidate.inboundRoutes())
	}
	plan, err := e.newPipelineSnapshotPlanWithLease(message, lease)
	if err != nil {
		return err
	}
	plan.routes = candidate
	n, err := e.newPipelineNormalization(plan.snapshot, plan.env, plan, false)
	if err != nil {
		return err
	}
	e.storagePipeline.normalizingReceived = plan
	return e.queuePipelineNormalization(n)
}

func (e *Engine) frontPipelineReceivedSnapshot(request *pipelineSnapshotRequest) error {
	p, plan := e.storagePipeline, request.plan
	state := plan.snapshot.GetMetadata().GetConfState()
	_, _, err := confchange.Restore(confchange.Changer{Tracker: tracker.MakeProgressTracker(defaultMaxInflightMsg, 0), LastIndex: plan.snapshot.GetMetadata().GetIndex()}, state)
	if err != nil {
		request.reply <- err
		return errors.WithStack(err)
	}
	inventory, err := e.pipelineReceivedInventory(plan, state)
	if err != nil {
		request.reply <- err
		return err
	}
	reply := plan.routes.inboundRoutes()
	plan.routes = nil
	plan.peers = inventory.members
	plan.addressUpdates = inventory.addressUpdates
	plan.walPeers = e.snapshotWALPeers(plan.peers)
	permit, err := p.snapshotBudget.tryAcquire(pipelinePeerInventoryBytes(plan.peers) + pipelineTaskOverhead)
	if err != nil {
		request.reply <- err
		return errors.Wrap(errStoragePipelineResource, "received snapshot inventory")
	}
	plan.permits = append(plan.permits, permit)
	plan.frontReply = request.reply
	p.receiving = plan
	if p.normalizingReceived == plan {
		p.normalizingReceived = nil
	}
	e.beginSnapshotTransition()
	e.recordLeaderContact(*plan.message)
	if err := e.stepPipelinePeer(plan.message, reply); err != nil {
		request.reply <- err
		return errors.WithStack(err)
	}
	if err := e.foldPipelineReady(); err != nil {
		request.reply <- err
		return err
	}
	if plan.appendTask == nil {
		p.receiving = nil
		e.snapshotTransition.Store(false)
		request.reply <- nil
	}
	return nil
}

func (e *Engine) pipelineReceivedInventory(plan *pipelineSnapshotPlan, state *raftpb.ConfState) (receivedSnapshotInventory, error) {
	inventory, err := e.resolveSnapshotInventory(plan.snapshot, plan.routes)
	if e.validateReceivedSnapshot == nil && !e.hasProtectedSnapshotRecovery() {
		return inventory, err
	}
	// Protected preflight consumes a stable voter/learner inventory. Use the
	// same roster check as synchronous install before handing that view to it.
	if err == nil {
		local := Peer{NodeID: e.nodeID, ID: e.localID, Address: e.localAddress}
		if e.persist == nil && local.ID == "" && local.Address == "" {
			local = e.peers[e.nodeID]
		}
		inventory.members, err = receivedRoster(inventory.roster, state, local)
	}
	if err != nil {
		return receivedSnapshotInventory{}, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	plan.preflight = e.validateReceivedPayload
	return inventory, nil
}

func (e *Engine) queuePipelineReceivedSave(message *raftpb.Message) error {
	p := e.storagePipeline
	if hasMVCCWALJournal(p.persist) {
		return errors.WithStack(errMVCCSnapshotGenerationRequired)
	}
	plan := p.receiving
	if plan == nil || !sameReceivedSnapshot(message.GetSnapshot().GetMetadata(), plan.snapshot.GetMetadata()) {
		return errors.WithStack(errInvalidStorageWork)
	}
	plan.message = message
	plan.snapshot = message.Snapshot
	plan.accepted = true
	e.invalidateTTLInlineRecoveryProof()
	if e.recoveredAdmission != nil {
		e.invalidateAdmission()
	}
	detachPipelineMessage(message)
	// RawNode restore has physically replaced its unstable entry slice. Earlier
	// actor borrows keep their independent reservations until real completion.
	p.ledger.releaseEpoch()
	view := *message
	view.Snapshot = nil
	if err := p.ledger.retain(&view); err != nil {
		return err
	}
	return e.queuePipelineSnapshotDisk(plan, pipelineReceivedSave)
}

func requiresReceivedSnapshotJournal(fsm StateMachine) bool {
	switch fsm.(type) {
	case raftengine.PendingSnapshotTailRestorer, raftengine.SnapshotGenerationTailRestorer:
		return true
	default:
		return false
	}
}

func (p *engineStoragePipeline) savePipelineReceivedSnapshot(plan *pipelineSnapshotPlan) error {
	// A KV FSM must validate the isolated candidate before the snapshot marker
	// reaches the WAL. The asynchronous no-journal path writes that marker in
	// this disk phase and restores the FSM later, so refuse this unsupported
	// combination before any persistence. Production KV pipelines attach only
	// with an authenticated MVCC WAL journal.
	if requiresReceivedSnapshotJournal(plan.env.fsm) && !hasMVCCWALJournal(p.persist) {
		return errors.WithStack(errMVCCSnapshotGenerationRequired)
	}
	snapshot := plan.snapshot
	if plan.preflight != nil {
		reader, err := plan.openValidatedPayload()
		if err != nil {
			return err
		}
		plan.lease.reader = reader
		return persistAsyncStorageAppendWithSnapshotPeers(p.persist, plan.message, plan.walPeers)
	}
	if isSnapshotToken(snapshot.GetData()) {
		token, err := decodeSnapshotToken(snapshot.GetData())
		if err != nil {
			return err
		}
		if token.Index != snapshot.GetMetadata().GetIndex() {
			return errors.WithStack(ErrFSMSnapshotTokenInvalid)
		}
		plan.lease.reader, err = plan.files.openReceived(plan.env, token.Index, token.CRC32C)
		if err != nil {
			return err
		}
	} else {
		plan.lease.reader = io.NopCloser(bytes.NewReader(snapshot.GetData()))
	}
	return persistAsyncStorageAppendWithSnapshotPeers(p.persist, plan.message, plan.walPeers)
}

// Run protected validation on the disk worker immediately before WAL save.
// Restore consumes the same pinned file, including when its pathname is replaced.
func (plan *pipelineSnapshotPlan) openValidatedPayload() (io.ReadCloser, error) {
	plan.files.mu.Lock()
	body, err := pinReceivedPayload(plan.env.fsmSnapDir, plan.snapshot)
	plan.files.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if err := plan.preflight(plan.peers, snapshotCut(plan.snapshot), body); err != nil {
		return nil, errors.Join(err, body.close())
	}
	if err := body.verifyPath(); err != nil {
		return nil, errors.Join(err, body.close())
	}
	if body.file != nil {
		return &limitedReadCloser{Reader: body.reader(), Closer: body.file}, nil
	}
	return io.NopCloser(body.reader()), nil
}

func (p *engineStoragePipeline) restorePipelineSnapshot(plan *pipelineSnapshotPlan) error {
	if err := p.snapshotRequest(pipelineSnapshotRequest{phase: pipelineReceivedFront, plan: plan}); err != nil {
		return err
	}
	if !plan.accepted {
		return nil
	}
	index := snapshotIndex(plan.snapshot)
	if err := restoreReceivedPayload(plan.env.fsm, index, plan.lease.reader, nil); err != nil {
		return errors.WithStack(err)
	}
	// Verify/read all bytes even if a valid FSM parser stops before EOF. The
	// token's full checksum was verified on disk before any FSM side effect.
	if _, err := io.Copy(io.Discard, plan.lease.reader); err != nil {
		return errors.WithStack(err)
	}
	if err := recoverNamespaceConfiguration(plan.env.fsm, *plan.snapshot); err != nil {
		return err
	}
	if writer, ok := plan.env.fsm.(raftengine.AppliedIndexWriter); ok {
		if err := writer.SetDurableAppliedIndex(index); err != nil {
			return errors.WithStack(err)
		}
	}
	if err := p.snapshotRequest(pipelineSnapshotRequest{phase: pipelineReceivedFinish, plan: plan}); err != nil {
		return err
	}
	p.applyCursor, p.receivedApplyFloor = index, index
	return p.snapshotRequest(pipelineSnapshotRequest{phase: pipelineReceivedPublish, plan: plan})
}

func (p *engineStoragePipeline) releasePipelineReceivedSnapshot(plan *pipelineSnapshotPlan) error {
	if err := plan.lease.close(); err != nil {
		return err
	}
	if err := savePersistedPeers(plan.env.dataDir, plan.snapshot.GetMetadata().GetIndex(), plan.peers); err != nil {
		return err
	}
	return errors.WithStack(p.persist.Release(plan.snapshot))
}

func (e *Engine) publishPipelineReceivedSnapshot(plan *pipelineSnapshotPlan) error {
	if err := e.pipelineMemoryStorageMutable(); err != nil {
		return err
	}
	p := e.storagePipeline
	if err := e.flushHeldSnapshotDisk(); err != nil {
		return err
	}
	snapshot := plan.snapshot
	configurationIndex, err := e.receivedSnapshotConfigurationIndex(snapshot.GetMetadata().GetIndex())
	if err != nil {
		return err
	}
	if err := e.storage.ApplySnapshot(snapshot); err != nil {
		return errors.WithStack(err)
	}
	e.rememberSnapshotRoster(snapshot, plan.walPeers)
	e.nativeConfigurationIndex = configurationIndex
	if p.snapshotView != nil {
		p.snapshotView.publish(snapshot, true)
	}
	if err := e.applyReadyEntries(plan.message.Entries); err != nil {
		return errors.WithStack(err)
	}
	if err := e.applyReadyHardState(&raftpb.HardState{Term: plan.message.Term, Vote: plan.message.Vote, Commit: plan.message.Commit}); err != nil {
		return err
	}
	if err := e.resetPipelineSnapshotConfiguration(snapshot); err != nil {
		return err
	}
	e.snapshotConfigurationReplayIndex = 0
	e.applied = snapshot.GetMetadata().GetIndex()
	e.resetSnapshotConfChangeFence()
	state := confStateValue(snapshot.GetMetadata().GetConfState())
	if err := e.publishSnapshotRoutes(receivedSnapshotInventory{members: plan.peers, addressUpdates: plan.addressUpdates, index: snapshotIndex(snapshot)}); err != nil {
		return err
	}
	e.refreshVoterCache(state)
	e.setConfigurationFromConfState(state, configurationIndex)
	p.configurationEpoch.Add(1)
	p.publishedSnapshotFloor = e.applied
	p.receiving = nil
	// An observer of AppliedIndex must also see the snapshot's membership.
	e.appliedIndex.Store(e.applied)
	return e.finishPipelinePublishedSnapshot(plan, state)
}

func (e *Engine) finishPipelinePublishedSnapshot(plan *pipelineSnapshotPlan, state raftpb.ConfState) error {
	if e.recoveredAdmission != nil {
		e.pipelineSnapshotRecoveryPending = true
	} else {
		e.snapshotTransition.Store(false)
	}
	if err := e.routePipelineResponses(plan.message.Responses); err != nil {
		return err
	}
	e.alarmIfJoinedAsVoter(state)
	if err := e.flushPublishedSnapshotDisk(); err != nil {
		return err
	}
	if err := e.refreshMVCCSenderCutoverAfterSnapshot(context.Background()); err != nil {
		return err
	}
	return e.completePipelineSnapshotRecovery()
}

func (e *Engine) completePipelineSnapshotRecovery() error {
	if !e.pipelineSnapshotRecoveryPending {
		return nil
	}
	// The snapshot and its native tail may be durable before the apply actor
	// publishes the same committed prefix. Keep admission closed until then.
	if e.rawNode.BasicStatus().GetCommit() > e.applied {
		return nil
	}
	if err := e.publishRecoveredAdmission(); err != nil {
		return err
	}
	e.pipelineSnapshotRecoveryPending = false
	e.admissionPublished = true
	e.admissionDirty = false
	e.snapshotTransition.Store(false)
	return nil
}

func (e *Engine) flushHeldSnapshotDisk() error {
	p := e.storagePipeline
	held := p.heldSnapshotDisk
	p.heldSnapshotDisk = nil
	// Publish earlier FIFO append receipts before installing the new storage
	// base. Later appends remain retained until the base has been installed.
	for i, completion := range held {
		task, ok := completion.token.(*pipelineTask)
		if !ok {
			p.heldSnapshotDisk = append(p.heldSnapshotDisk, held[i:]...)
			return errors.WithStack(errInvalidStorageWork)
		}
		if task.diskSequence > p.receiving.appendTask.diskSequence {
			p.heldSnapshotDisk = append(p.heldSnapshotDisk, held[i:]...)
			return nil
		}
		receiving := p.receiving
		p.receiving = nil
		err := e.completePipelineDisk(completion)
		p.receiving = receiving
		if err != nil {
			p.heldSnapshotDisk = append(p.heldSnapshotDisk, held[i+1:]...)
			return err
		}
	}
	return nil
}

func (e *Engine) retireHeldSnapshotDisk() {
	p := e.storagePipeline
	for _, completion := range p.heldSnapshotDisk {
		completion.Release()
		if task, ok := completion.token.(*pipelineTask); ok {
			task.retire()
			p.diskOutstanding--
		}
	}
	p.heldSnapshotDisk = nil
}

func (e *Engine) flushPublishedSnapshotDisk() error {
	p := e.storagePipeline
	if p.receiving != nil {
		return nil
	}
	held := p.heldSnapshotDisk
	p.heldSnapshotDisk = nil
	for i, completion := range held {
		if err := e.completePipelineDisk(completion); err != nil {
			p.heldSnapshotDisk = append(p.heldSnapshotDisk, held[i+1:]...)
			return err
		}
	}
	return nil
}
