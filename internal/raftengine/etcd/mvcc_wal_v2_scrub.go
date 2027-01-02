package etcd

import (
	"context"
	"encoding/hex"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
)

// Only explicitly converted groups and test fixtures use these limits.
type walV2InspectionPolicy struct {
	interval, maxAge time.Duration
	rate             int64
	maxBytes         uint64
	deadline         *atomic.Pointer[time.Time]
}

func (e *Engine) startWALV2Scrub() {
	s, ok := nativeStorageFor(e.persist)
	if !ok || s.mvccJournal == nil || !s.mvccJournal.canWriteV2() {
		return
	}
	const interval = 10 * time.Second
	const limit = 32 << 20
	s.startInspection(walV2InspectionPolicy{
		interval: interval, maxAge: time.Minute, rate: limit, maxBytes: limit, deadline: &e.walV2Deadline,
	}, e.quarantineWALV2, e.walV2Checking.Store)
}

func (e *Engine) stopWALV2Scrub() {
	if s, ok := nativeStorageFor(e.persist); ok {
		s.stopInspection()
	}
}

// Mutable fields except the atomic failure latch are protected
// by nativeRaftStorage.mu. A scan owns its pin until it closes finished.
// Padding uses cancelable TryLock retries so a checkpoint or budget check can
// hold mu, cancel the scan and wait for finished.
type walV2Scrubber struct {
	policy       walV2InspectionPolicy
	cancel       context.CancelFunc
	done         chan struct{}
	quarantine   func(error)
	checking     func(bool)
	active       *walV2Scan
	publication  sync.Mutex
	fault        atomic.Pointer[walV2Quarantine]
	replacing    bool
	lastVerified time.Time
	bytePrefix   walV2VerifiedPrefix
	firstScan    *walV2CompletedInspection
	paused       bool
	reported     bool
	debt         uint64
}

type walV2Scan struct {
	pin      *mvccWALV2Pin
	cancel   context.CancelFunc
	started  time.Time
	afterPin uint64
	finished chan struct{}
	err      error
}

func (s *nativeRaftStorage) startInspection(policy walV2InspectionPolicy, quarantine func(error), checking func(bool)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.scrub != nil || s.mvccJournal.current.Version != mvccWALV2 {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := &walV2Scrubber{policy: policy, quarantine: quarantine, checking: checking, cancel: cancel, done: make(chan struct{})}
	w.recordVerified(time.Now())
	w.setRecoveredPrefix(s.mvccJournal)
	s.scrub = w
	s.mvccJournal.inspection = w
	go s.runInspection(ctx, w)
}

func (s *nativeRaftStorage) stopInspection() {
	// Open installs the scrubber once before publishing the engine. Its
	// cancel and done fields are immutable. Cancel before taking any lock
	// so a timer-driven verification holding mu can stop between reads.
	if w := s.scrub; w != nil {
		w.cancel()
		<-w.done
	}
}

type walV2CompletedInspection struct {
	mvccWALRecoveryReceipt
	mode string
}

func (w *walV2Scrubber) completeInspectionLocked(r mvccWALRecoveryReceipt, mode string) {
	if w != nil && !w.replacing && w.firstScan == nil {
		w.firstScan = &walV2CompletedInspection{r, mode}
	}
}

func (w *walV2Scrubber) beginReplacementLocked() {
	w.replacing = true
	w.firstScan = nil
	w.reported = false
}

func (w *walV2Scrubber) takeFirstScanLocked() *walV2CompletedInspection {
	if w.replacing || w.reported || w.firstScan == nil {
		return nil
	}
	w.reported = true
	return w.firstScan
}

// Only the immutable event and logger escape the worker. A slow log
// sink cannot hold the storage lock, stall inspections or delay shutdown.
// Keep at most one output in flight per worker. The generation identifies
// the inspected WAL even if the sink delivers the event after replacement.
func reportInitialScan(ctx context.Context, first *walV2CompletedInspection) <-chan struct{} {
	done := make(chan struct{})
	logger := slog.Default()
	go func() {
		defer close(done)
		logger.InfoContext(ctx, "WAL v2 initial inspection completed", "mode", first.mode, "group_id", first.Binding.Group, "replica_id", first.Binding.Replica,
			"generation", hex.EncodeToString(first.Binding.Generation[:]), "sequence", first.Sequence, "commit", first.Boundary.Commit)
	}()
	return done
}

func (s *nativeRaftStorage) nextInspection(w *walV2Scrubber, canReport bool) (time.Duration, <-chan struct{}, *walV2CompletedInspection) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var first *walV2CompletedInspection
	if canReport && w.failure() == nil {
		first = w.takeFirstScanLocked()
	}
	var completed <-chan struct{}
	if w.active != nil {
		completed = w.active.finished
	}
	due := time.Until(w.lastVerified.Add(w.policy.maxAge))
	if w.replacing || s.mvccJournal.pending {
		due = w.policy.maxAge
	}
	return due, completed, first
}

func (s *nativeRaftStorage) runInspection(ctx context.Context, w *walV2Scrubber) {
	defer close(w.done)

	ticker := time.NewTicker(w.policy.interval)
	defer ticker.Stop()
	var logging <-chan struct{}
	for {
		due, completed, first := s.nextInspection(w, logging == nil)
		if first != nil && ctx.Err() == nil {
			logging = reportInitialScan(ctx, first)
		}
		deadline := time.NewTimer(due)
		start := false
		select {
		case <-ctx.Done():
		case <-ticker.C:
			start = true
		case <-deadline.C:
		case <-completed:
		case <-logging:
			logging = nil
		}
		deadline.Stop()
		if !s.inspectOnce(ctx, w, start) {
			return
		}
	}
}

func (s *nativeRaftStorage) inspectOnce(ctx context.Context, w *walV2Scrubber, start bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ctx.Err() != nil || w.failure() != nil || s.mvccJournal.pending {
		_ = s.drainScrubLocked()
		return false
	}
	if w.replacing {
		return true
	}
	if err := s.finishScanLocked(false); err != nil {
		return false
	}
	if err := s.checkBudgetLocked(ctx, nil); err != nil {
		return false
	}
	if start && w.active == nil {
		return s.beginScanLocked(ctx, w)
	}
	return true
}

func (s *nativeRaftStorage) beginScanLocked(ctx context.Context, w *walV2Scrubber) bool {
	pin, err := pinMVCCWALV2(ctx, s.mvccJournal)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			_ = s.failInspectionLocked(err)
		}
		return false
	}
	scanCtx, cancel := context.WithCancel(ctx)
	job := &walV2Scan{pin: pin, started: time.Now(), finished: make(chan struct{}), cancel: cancel}
	w.active = job
	go func() {
		defer close(job.finished)
		job.err = pin.scan(scanCtx, w.policy.rate)
		if job.err == nil {
			job.err = pin.scanActiveTail(s)
		}
		// A writer may be stalled in Sync under mu. Quarantine before
		// publishing completion. Generation replacement first joins us.
		if job.err != nil && !errors.Is(job.err, context.Canceled) {
			w.notifyFailure(job.err)
		}
	}()
	return true
}

// Join before replacing a generation or dropping any part of a verified
// interval. A real error already returned by the scanner wins over cancel.
func (s *nativeRaftStorage) drainScrubLocked() error {
	if s.scrub == nil {
		return nil
	}
	return s.finishScanLocked(true)
}

func (s *nativeRaftStorage) finishScanLocked(abort bool) error {
	w := s.scrub
	job := w.active
	if job == nil {
		return w.failure()
	}
	if !job.ready(abort) {
		return nil
	}
	err := job.err
	if err == nil && !abort {
		err = job.pin.checkLocked(s.mvccJournal)
	}
	job.cancel()
	// Shutdown can cancel the pin during the final path checks, even
	// after the caller chose a normal join. Give no credit in either
	// case. Descriptor close failures still go through quarantine below.
	if errors.Is(err, context.Canceled) {
		abort = true
		err = nil
	}
	w.active = nil
	if err = errors.Join(err, job.pin.close()); err != nil {
		return s.failInspectionLocked(err)
	}
	if !abort {
		// A newer receipt is allowed. It gets no credit for bytes appended
		// concurrently, or for time spent reading the pinned prefix.
		w.debt = job.afterPin
		w.bytePrefix = walV2VerifiedPrefix{job.pin.receipt, job.pin.cursor}
		// A stream of small appends cannot keep postponing a padding check.
		w.creditScanLocked(job)
	}
	return w.failure()
}

func (w *walV2Scrubber) creditScanLocked(job *walV2Scan) {
	// After expiry, admission can already be closed. A late pin only verifies
	// its old receipt, so leave the deadline in place for an exclusive check.
	if !job.pin.paddingVerified || time.Since(w.lastVerified) >= w.policy.maxAge {
		return
	}
	w.recordVerified(job.started)
	w.completeInspectionLocked(job.pin.receipt, "background")
}

func (job *walV2Scan) ready(abort bool) bool {
	if abort {
		job.cancel()
		<-job.finished
	} else {
		select {
		case <-job.finished:
		default:
			return false
		}
	}
	return true
}

func (s *nativeRaftStorage) failInspectionLocked(err error) error {
	s.mvccJournal.pending = true
	if w := s.scrub; w != nil {
		w.notifyFailure(err)
		return w.failure()
	}
	return err
}

func (w *walV2Scrubber) notifyFailure(err error) {
	fault := &walV2Quarantine{err: errors.Wrap(err, "WAL inspection failed")}
	w.publication.Lock()
	first := w.fault.CompareAndSwap(nil, fault)
	w.publication.Unlock()
	if first {
		w.quarantine(fault.err)
	}
}

// Order the two directory mutations against fault notification. No write,
// sync, storage lock acquisition or callback runs under publication.
func (w *walV2Scrubber) mutateDirectory(op func() error) error {
	if w == nil {
		return op()
	}
	w.publication.Lock()
	defer w.publication.Unlock()
	if err := w.failure(); err != nil {
		return err
	}
	return op()
}

func (w *walV2Scrubber) failure() error {
	if w != nil {
		if f := w.fault.Load(); f != nil {
			return f.err
		}
	}
	return nil
}

func (w *walV2Scrubber) recordVerified(start time.Time) {
	w.lastVerified = start
	if w.policy.deadline != nil {
		deadline := start.Add(w.policy.maxAge)
		w.policy.deadline.Store(&deadline)
	}
}

func (s *nativeRaftStorage) resetScrubLocked() {
	if w := s.scrub; w != nil {
		w.recordVerified(time.Now())
		w.setRecoveredPrefix(s.mvccJournal)
		w.debt = 0
		w.replacing = false
	}
}

func (w *walV2Scrubber) setRecoveredPrefix(j *mvccWALJournal) {
	w.bytePrefix = walV2VerifiedPrefix{}
	// Recovery and checkpoints decode the WAL. A cursor produced by the
	// observer alone cannot start an inspection interval.
	if c := j.committed.v2Cursor; c != nil && c.lastWriteBytes == 0 {
		w.bytePrefix = walV2VerifiedPrefix{j.current, c}
	}
}

func (s *nativeRaftStorage) verifyBeforeWALChangeLocked(ctx context.Context) error {
	if err := s.drainScrubLocked(); err != nil {
		return err
	}
	j := s.mvccJournal
	if s.scrub != nil {
		if err := verifyMVCCWALV2ScrubHead(j); err != nil {
			return s.failInspectionLocked(err)
		}
	}
	if err := j.loadCurrentWAL(ctx); err != nil {
		if j.current.Version == mvccWALV2 {
			return s.failInspectionLocked(err)
		}
		return err
	}
	s.scrub.completeInspectionLocked(j.current, "exclusive")
	return nil
}

// Save owns the storage lock throughout the observer callbacks. Pause as
// soon as the in-flight frames reach the limit, before the writer can
// block in sync. Only committed bytes are added to the running debt.
func (w *walV2Scrubber) observeBytesLocked(written uint64) {
	if w != nil && (w.debt >= w.policy.maxBytes || written >= w.policy.maxBytes-w.debt) {
		w.pauseLocked()
	}
}

func (w *walV2Scrubber) pauseLocked() {
	if !w.paused {
		w.paused = true
		w.checking(true)
	}
}

func (s *nativeRaftStorage) verifyBudgetLocked(ctx context.Context, full bool) error {
	w := s.scrub
	if err := s.drainScrubLocked(); err != nil {
		return err
	}
	j := s.mvccJournal
	prefix := w.bytePrefix
	if full {
		prefix = walV2VerifiedPrefix{}
	}
	// Snapshot retention can run concurrently with a budget check. Verify
	// the authenticated WAL window without enumerating snapshot files.
	cursor, err := prefix.verifyLocked(ctx, j)
	if err != nil {
		// Shutdown cancels only timer-driven work. Do not credit an
		// interrupted check or reopen admission during teardown.
		if ctx.Err() != nil && errors.Is(err, context.Canceled) {
			return err
		}
		return s.failInspectionLocked(err)
	}
	w.bytePrefix = walV2VerifiedPrefix{j.current, cursor}
	w.debt = 0
	if full {
		w.recordVerified(time.Now())
		w.completeInspectionLocked(j.current, "exclusive")
	}
	return nil
}

func (s *nativeRaftStorage) checkBudgetLocked(ctx context.Context, observe func(float64)) error {
	w := s.scrub
	ageExpired := time.Since(w.lastVerified) >= w.policy.maxAge
	if !w.paused && w.debt < w.policy.maxBytes && !ageExpired {
		return nil
	}
	w.pauseLocked()
	if observe != nil {
		started := time.Now()
		defer func() { observe(time.Since(started).Seconds()) }()
	}
	full := ageExpired || w.bytePrefix.cursor == nil
	if !full {
		if err := s.verifyBudgetLocked(ctx, false); err != nil {
			return err
		}
		// Checking the suffix neither qualifies the replica nor defers its
		// independent full inspection. Recheck the age before reopening.
		full = time.Since(w.lastVerified) >= w.policy.maxAge
	}
	if full {
		if err := s.verifyBudgetLocked(ctx, true); err != nil {
			return err
		}
	}
	w.paused = false
	w.checking(false)
	return nil
}

func (s *nativeRaftStorage) saveInspectedV2(state *raftpb.HardState, entries []*raftpb.Entry, writer mvccWALV2Writer) error {
	j, w := s.mvccJournal, s.scrub
	if w == nil {
		return j.saveV2(state, entries, writer)
	}
	if err := s.guardInspectedSaveLocked(w); err != nil {
		return err
	}
	prev := j.current.Sequence
	if err := j.saveV2(state, entries, writer); err != nil {
		return s.failInspectionLocked(err)
	}
	if j.current.Sequence == prev {
		return nil
	}
	n := j.committed.v2Cursor.lastWriteBytes
	w.debt += n
	if w.active != nil {
		w.active.afterPin += n
	}
	return s.guardInspectedSaveLocked(w)
}

func (s *nativeRaftStorage) guardInspectedSaveLocked(w *walV2Scrubber) error {
	if err := w.failure(); err != nil {
		s.mvccJournal.pending = true
		return err
	}
	if s.mvccJournal.pending || w.replacing {
		return errors.New("WAL verification fence is closed")
	}
	// Successful completion checks (including padding) belong to the
	// inspection worker, never to an ordinary save. A known scan failure
	// must still fence the next append before the worker acquires mu.
	if job := w.active; job != nil {
		select {
		case <-job.finished:
			if job.err != nil && !errors.Is(job.err, context.Canceled) {
				return s.failInspectionLocked(job.err)
			}
		default:
		}
	}
	return s.checkBudgetLocked(context.Background(), s.mvccJournal.observeReadback)
}
