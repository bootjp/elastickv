package etcd

import "github.com/cockroachdb/errors"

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
func (p *engineStoragePipeline) validateAppendReceipt(task *pipelineTask) error {
	if task.diskOwner != p || task.diskSequence == 0 || task.diskSequence != p.diskRetired+1 || task.diskSequence > p.diskIssued {
		return p.firstFailure(errors.Wrap(errInvalidStorageWork, "unexpected WAL verification completion"))
	}
	return nil
}
