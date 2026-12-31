package etcd

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMVCCWALV2QuarantineDeadlineWhileWriterBlocked(t *testing.T) {
	_, s := openObservedJournal(t)
	e := &Engine{closeCh: make(chan struct{}), status: raftengine.Status{State: raftengine.StateLeader}}
	e.isLeader.Store(true)
	e.singleNodeLeaderAckMonoNs.Store(123)
	policy := walV2InspectionPolicy{deadline: &e.walV2Deadline, interval: time.Hour, maxAge: 300 * time.Millisecond, rate: 32 << 20, maxBytes: 1 << 20}
	s.startInspection(policy, e.quarantineWALV2, e.walV2Checking.Store)
	t.Cleanup(func() { s.stopInspection(); require.NoError(t, s.Close()) })
	func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		require.NoError(t, e.CheckServing(t.Context()))
		require.False(t, e.LastQuorumAck().IsZero())
		// Hold the same lock as a writer blocked in Sync. The inspection
		// worker cannot take the lock to start its exclusive check.
		<-time.After(time.Until(s.scrub.lastVerified.Add(policy.maxAge)))
		require.Equal(t, codes.Unavailable, status.Code(e.CheckServing(t.Context())))
		require.True(t, e.LastQuorumAck().IsZero())
		require.True(t, e.ReadinessState().Restoring)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := e.Propose(ctx, []byte("late"))
		require.Equal(t, codes.Unavailable, status.Code(err))
	}()
	require.Eventually(t, func() bool { return e.CheckServing(t.Context()) == nil }, 4*time.Second, time.Millisecond)
}

type walV2FaultDuringSync struct {
	mvccWALV2Writer
	notify func()
}

func (w walV2FaultDuringSync) Sync() error {
	if err := w.mvccWALV2Writer.Sync(); err != nil {
		return err
	}
	w.notify()
	return nil
}

func TestMVCCWALV2ScrubFailurePreventsReceiptPublication(t *testing.T) {
	j, s := openObservedJournal(t)
	previous := j.current
	fault := errors.New("pinned digest mismatch during sync")
	e := &Engine{closeCh: make(chan struct{})}
	policy := walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 32 << 20, maxBytes: 1 << 20}
	s.startInspection(policy, e.quarantineWALV2, e.walV2Checking.Store)
	t.Cleanup(func() { s.stopInspection(); require.NoError(t, s.Close()) })
	writer, ok := any(s.w).(mvccWALV2Writer)
	require.True(t, ok)
	s.mu.Lock()
	defer s.mu.Unlock()
	b := previous.Boundary
	entries := []*raftpb.Entry{testMVCCWALEntry(b.Last+1, b.Term, "must remain prepared")}
	err := s.saveInspectedV2(nil, entries, walV2FaultDuringSync{writer, func() { s.scrub.notifyFailure(fault) }})
	require.ErrorIs(t, err, fault)
	require.True(t, j.pending)
	require.Equal(t, previous, j.current)
	var disk mvccWALRecoveryReceipt
	require.NoError(t, readMVCCWALJournalRecord(j.dir, mvccWALCommitFile, &disk))
	require.Equal(t, previous, disk)
	require.FileExists(t, filepath.Join(j.dir, mvccWALPrepareFile))
}

func TestMVCCWALV2ScrubFailureRevokesLeaseDuringSave(t *testing.T) {
	j, s := openObservedJournal(t)
	e := &Engine{closeCh: make(chan struct{}), status: raftengine.Status{State: raftengine.StateLeader}}
	e.isLeader.Store(true)
	e.singleNodeLeaderAckMonoNs.Store(123)
	require.NoError(t, e.CheckServing(t.Context()))
	require.False(t, e.LastQuorumAck().IsZero())
	b := j.current.Boundary
	f, err := os.OpenFile(filepath.Join(j.dir, walDirName, b.LastSegment), os.O_RDWR, 0)
	require.NoError(t, err)
	var data [1]byte
	_, err = f.ReadAt(data[:], 8)
	require.NoError(t, err)
	data[0] ^= 1
	_, err = f.WriteAt(data[:], 8)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	s.startInspection(walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 1 << 26, maxBytes: 1 << 20}, e.quarantineWALV2, e.walV2Checking.Store)
	t.Cleanup(func() { s.stopInspection(); require.NoError(t, s.Close()) })
	s.mu.Lock()
	defer s.mu.Unlock()
	require.True(t, s.beginScanLocked(t.Context(), s.scrub))
	job := s.scrub.active
	select {
	case <-job.finished:
	case <-time.After(5 * time.Second):
		t.Fatal("scan depended on the save lock")
	}
	require.ErrorContains(t, job.err, "digest differs")
	require.Error(t, e.CheckServing(t.Context()))
	require.True(t, e.LastQuorumAck().IsZero())
	require.ErrorIs(t, e.walV2QuarantineError(), job.err)
}

func TestMVCCWALV2QuarantineDuringMembershipChange(t *testing.T) {
	req := adminRequest{id: 1, done: make(chan adminResult, 1)}
	e := &Engine{closeCh: make(chan struct{}), doneCh: make(chan struct{}),
		status:         raftengine.Status{State: raftengine.StateLeader, Leader: raftengine.LeaderInfo{ID: "A"}},
		pendingConfigs: map[uint64]adminRequest{1: req}}
	fault := errors.New("WAL inspection failed")
	e.quarantineWALV2(fault)
	e.failPending(e.currentErrorOrClosed())
	t.Run("pending config", func(t *testing.T) {
		res, err := e.finishAdminRequest(t.Context(), req, <-req.done)
		require.Zero(t, res.index)
		require.ErrorIs(t, err, fault)
		require.ErrorIs(t, err, raftengine.ErrLeadershipLost)
	})
	t.Run("transfer", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := e.waitForLeadershipTransfer(ctx, Peer{ID: "B", NodeID: 2})
		require.ErrorIs(t, err, fault)
		require.ErrorIs(t, err, raftengine.ErrLeadershipLost)
	})
}

func TestMVCCWALV2QueuedReadIsFenced(t *testing.T) {
	e := &Engine{closeCh: make(chan struct{}), doneCh: make(chan struct{}), readCh: make(chan readRequest)}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result := make(chan readResult, 1)
	go func() {
		index, err := e.LinearizableRead(ctx)
		result <- readResult{index: index, err: err}
	}()
	fault := errors.New("late read fault")
	select {
	case req := <-e.readCh:
		e.quarantineWALV2(fault)
		req.done <- readResult{index: 53}
	case <-ctx.Done():
		t.Fatal("read did not reach owner")
	}
	res := <-result
	require.ErrorIs(t, res.err, fault)
	require.Zero(t, res.index)
}

func TestMVCCWALV2QuarantineStopsIdleEngine(t *testing.T) {
	for _, async := range []bool{false, true} {
		name := "sync"
		if async {
			name = "async"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			_, receipt := seedMVCCStartupReceipt(t, dir)
			st, err := store.OpenRecoveredRaftPebbleStore(filepath.Join(dir, "fsm.db"))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			cfg := testMVCCStartupConfig(dir, nil, NewGRPCTransport(nil))
			attachTestMVCCCertificate(t, &cfg, receipt)
			j := &mvccWALJournal{dir: dir, certificate: *cfg.mvccStartupCertificate}
			require.NoError(t, j.initialize(t.Context()))
			cfg.mvccStartupCertificate, cfg.mvccWALJournal, cfg.asyncMVCCStorage = nil, j, async
			cfg.StateMachine = kv.NewKvFSMWithHLC(st, kv.NewHLC(), testMVCCActivationAuthorizer(),
				kv.WithAuthenticatedMVCCStartup(func(_ context.Context, a store.MVCCActivation, commit uint64) ([32]byte, error) {
					return j.current.verifyStartupCut(a.Group, a.Index, a.Term, commit, a.Lineage, a.EntryDigest)
				}))
			e, err := Open(t.Context(), cfg)
			require.NoError(t, err)
			fault := errors.New("test disk mismatch")
			t.Cleanup(func() { require.ErrorIs(t, e.Close(), fault) })
			require.Equal(t, raftengine.StateLeader, e.State())
			e.walV2Checking.Store(true)
			_, err = e.Propose(t.Context(), nil)
			require.Equal(t, codes.Unavailable, status.Code(err))
			_, err = e.LinearizableRead(t.Context())
			require.Equal(t, codes.Unavailable, status.Code(err))
			require.True(t, e.ReadinessState().Restoring)
			e.walV2Checking.Store(false)

			native, ok := nativeStorageFor(e.persist)
			require.True(t, ok)
			native.mu.Lock()
			j.pending = true
			e.quarantineWALV2(fault)
			native.mu.Unlock()
			e.quarantineWALV2(errors.New("later fault"))
			require.Equal(t, raftengine.StateShutdown, e.State())
			require.True(t, e.LastQuorumAck().IsZero())
			require.ErrorIs(t, e.Err(), fault)
			_, err = e.Propose(t.Context(), nil)
			require.ErrorIs(t, err, fault)
			select {
			case <-e.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("idle engine did not stop after WAL quarantine")
			}
		})
	}
}

func TestMVCCWALV2QuarantineFencesQueuedResults(t *testing.T) {
	e := &Engine{closeCh: make(chan struct{}), doneCh: make(chan struct{})}
	fault := errors.New("late WAL mismatch")
	req := prepareDispatchRequest(raftpb.Message{Type: raftpb.MsgAppResp.Enum(), To: new(uint64(2))})
	dispatched := 0
	e.dispatchFn = func(context.Context, dispatchRequest) error {
		dispatched++
		return nil
	}
	e.quarantineWALV2(fault)
	e.handleDispatchRequest(t.Context(), req)
	require.Zero(t, dispatched)
	require.ErrorIs(t, e.dispatchTransport(t.Context(), req), fault)
	require.ErrorIs(t, e.handoffDispatch(t.Context(), req, ""), fault)
	require.Zero(t, dispatched)
	res, err := e.finishAdminRequest(t.Context(), adminRequest{}, adminResult{index: 53})
	require.ErrorIs(t, err, fault)
	require.ErrorIs(t, err, raftengine.ErrLeadershipLost)
	require.Zero(t, res.index)
}

func TestMVCCWALV2QuarantinePreservesRejection(t *testing.T) {
	done := make(chan proposalResult, 1)
	e := &Engine{closeCh: make(chan struct{}), doneCh: make(chan struct{}), pendingProposals: map[uint64]proposalRequest{1: {done: done}}}
	fault := errors.New("failed scan")
	e.quarantineWALV2(fault)
	_, err := e.finishWALV2Proposal(t.Context(), proposalResult{err: raftengine.ErrStaleAdmissionTerm})
	require.ErrorIs(t, err, raftengine.ErrStaleAdmissionTerm)
	require.NotErrorIs(t, err, raftengine.ErrLeadershipLost)
	e.failPending(fault)
	_, err = e.finishWALV2Proposal(t.Context(), <-done)
	require.ErrorIs(t, err, raftengine.ErrLeadershipLost)
	require.ErrorIs(t, err, fault)
}

func TestMVCCWALV2QuarantineAtReceiptRename(t *testing.T) {
	j, s := openObservedJournal(t)
	b := j.current.Boundary
	i := b.Last + 1
	data := []*raftpb.Entry{testMVCCWALEntry(i, b.Term+1, "apply")}
	require.NoError(t, s.Save(&raftpb.HardState{Term: new(b.Term + 1), Commit: &i}, data))
	s.startInspection(walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 32 << 20, maxBytes: 1 << 20}, func(error) {}, func(bool) {})
	t.Cleanup(func() { s.stopInspection(); require.NoError(t, s.Close()) })
	require.NoError(t, authorizeMVCCApply(s, i-1, data))
	path := filepath.Join(j.dir, mvccWALCommitFile)
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	fault := errors.New("failed while syncing temporary receipt")
	// Hold the publication gate until the real receipt has reached its
	// temporary file. Latch the fault under the same gate as notifyFailure.
	w := s.scrub
	done := make(chan error, 1)
	func() {
		w.publication.Lock()
		defer w.publication.Unlock()
		go func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			done <- j.publishReceipt(mvccWALPreparation{Sequence: j.current.Sequence + 1, After: j.current.Boundary.logical()}, j.current.Boundary)
		}()
		require.Eventually(t, func() bool {
			names, err := filepath.Glob(path + ".tmp-*")
			return err == nil && len(names) == 1
		}, 5*time.Second, time.Millisecond)
		w.fault.Store(&walV2Quarantine{err: fault})
	}()
	require.ErrorIs(t, <-done, fault)
	require.ErrorIs(t, authorizeMVCCApply(s, i-1, data), fault)
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestMVCCWALV2DispatchedProposalResult(t *testing.T) {
	for _, quarantine := range []bool{false, true} {
		name := "checking"
		if quarantine {
			name = "quarantined"
		}
		t.Run(name, func(t *testing.T) {
			e := &Engine{proposeCh: make(chan proposalRequest), closeCh: make(chan struct{}), doneCh: make(chan struct{})}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			results := make(chan proposalResult, 1)
			go func() {
				result, err := e.Propose(ctx, []byte("mutation"))
				results <- proposalResult{result: result, err: err}
			}()
			select {
			case request := <-e.proposeCh:
				committed := proposalResult{result: &raftengine.ProposalResult{CommitIndex: 5}}
				if quarantine {
					e.quarantineWALV2(errors.New("test disk mismatch"))
				} else {
					e.walV2Checking.Store(true)
				}
				request.done <- committed
			case <-ctx.Done():
				t.Fatal("proposal never reached the owner")
			}
			result := <-results
			if quarantine {
				require.ErrorIs(t, result.err, raftengine.ErrLeadershipLost)
				require.Nil(t, result.result)
			} else {
				require.NoError(t, result.err)
				require.Equal(t, uint64(5), result.result.CommitIndex)
			}
		})
	}
}

func TestMVCCWALV2QuarantineFreezesPendingDiskCompletion(t *testing.T) {
	e := newOwnedPipelineApplyWitness(t, newPipelineFailureFSM(nil))
	e.closeCh = make(chan struct{})
	p := e.storagePipeline
	require.NoError(t, e.rawNode.Step(&raftpb.Message{
		Type: messageTypePtr(raftpb.MsgApp), From: uint64Ptr(1), To: uint64Ptr(2),
		Term: uint64Ptr(2), Index: uint64Ptr(1), LogTerm: uint64Ptr(1), Commit: uint64Ptr(2),
		Entries: []*raftpb.Entry{{Index: uint64Ptr(2), Term: uint64Ptr(2)}},
	}))
	require.NoError(t, e.foldPipelineReady())
	require.NoError(t, p.flush())
	completion := awaitOwnedPipelineCompletion(t, p.disk)
	require.NoError(t, completion.err)
	before := p.diskRetired
	fault := errors.New("test disk mismatch")
	e.quarantineWALV2(fault)
	require.ErrorIs(t, e.completePipelineDisk(completion), fault)
	require.Equal(t, before, p.diskRetired)
	require.Empty(t, p.applyDeferred)
	require.ErrorIs(t, e.routePipelineResponses([]*raftpb.Message{{Type: messageTypePtr(raftpb.MsgAppResp)}}), fault)
}
