package raftengine

// PhaseObservers records completed operations. Duration callbacks receive seconds. Callbacks must be
// concurrent-safe and nonblocking. The owner can hold the pending read mutex.
type PhaseObservers struct {
	ReadIndex, AppliedWait, PipelineApply, WALReadback func(float64)
	QuorumWriteAcknowledged                            func()
}
