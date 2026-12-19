package raftengine

// AppendBatchClassifier is an optional FSM hint for grouping already-waiting
// follower appends before one synchronous Ready. Implementations inspect only
// the supplied cleartext FSM payload and return true only for known data-only
// commands. Without this hint the engine schedules one message at a time.
// Each message retains its admission checks; WAL persistence, ordered committed
// apply and response dispatch must keep their existing durability boundaries.
type AppendBatchClassifier interface {
	IsAppendBatchPayload(payload []byte) bool
}
