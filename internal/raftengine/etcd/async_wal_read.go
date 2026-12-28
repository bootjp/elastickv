package etcd

// Give one waiting local ReadIndex a turn while the disk actor is checking
// an authenticated append. The next turn always uses the normal select,
// including completions, ticks and shutdown. A nil input preserves the
// startup and snapshot gates. No RawNode calls run on the disk worker.
func (e *Engine) preferVerificationRead(read <-chan readRequest) bool {
	p := e.storagePipeline
	if p.readPreferred || p.diskOutstanding == 0 || read == nil || !hasMVCCWALJournal(p.persist) {
		p.readPreferred = false
		return false
	}
	select {
	case req := <-read:
		p.readPreferred = true
		e.handlePipelineRead(req)
		return true
	default:
		return false
	}
}

// A pipeline object identifies one lifetime of its disk completion stream.
// A term change alone must not discard a durable follower append.
func (p *engineStoragePipeline) issueDiskTask(task *pipelineTask) {
	p.diskIssued++
	task.diskOwner = p
	task.diskSequence = p.diskIssued
}

// A read succeeds at the send, not at an earlier admission check. Each
// request has a private, single-result buffered channel (submitReadRequest).
// No pending-map lock, storage operation or callback runs under failureMu.
func (p *engineStoragePipeline) publishVerifiedRead(req readRequest) {
	p.failureMu.Lock()
	defer p.failureMu.Unlock()
	if p.failure != nil {
		req.done <- readResult{err: p.failure}
		return
	}
	req.done <- readResult{index: req.target}
}

// The owner must continue draining accepted work after a fatal failure,
// without making any more of that work available to the apply queue.
// Graceful quiescence still needs to drain the committed prefix.
func (p *engineStoragePipeline) retireDiskFence(seq uint64, err error) error {
	p.failureMu.Lock()
	defer p.failureMu.Unlock()
	if p.failure != nil {
		return p.failure
	}
	if err != nil {
		p.failure = err
		return err
	}
	p.diskRetired = maxUint64(p.diskRetired, seq)
	return nil
}
