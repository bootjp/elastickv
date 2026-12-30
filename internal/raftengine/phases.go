package raftengine

// PhaseObservers receives seconds for completed phases. Callbacks must be
// concurrent-safe and nonblocking. The owner can hold the pending read mutex.
type PhaseObservers struct {
	ReadIndex, AppliedWait, PipelineApply, WALReadback func(float64)
}
