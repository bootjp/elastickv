package adapter

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/tidwall/redcon"
)

const (
	redisDefaultProtectedExecutions = 4
	redisExecutionWaitLimit         = 4
	redisExecutionWaitTimeout       = 250 * time.Millisecond
	redisAdmissionCommandNameLimit  = 64
)

var errRedisExecutionLimit = errors.New("BUSY protected command execution capacity exhausted")

// Admission precedes backend/proxy materialization, not merely RESP encoding.
// The serving command retains its slot through child joins and network output.
type redisProtectedExecutionBudget struct {
	mu                sync.Mutex
	limit, used, peak int
	waiters           []chan struct{}
}

func (b *redisProtectedExecutionBudget) acquire() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.acquireLocked()
}

func (b *redisProtectedExecutionBudget) acquireLocked() bool {
	limit := b.limit
	if limit <= 0 {
		limit = redisDefaultProtectedExecutions
	}
	if b.used >= limit {
		return false
	}
	b.used++
	if b.used > b.peak {
		b.peak = b.used
	}
	return true
}

// Wait before dispatch, without copying commands, starting backend work or
// replacing a retained MULTI owner. A release hands its slot directly to the
// oldest waiter so new arrivals cannot bypass a queued EXEC.
func (b *redisProtectedExecutionBudget) acquireOrdinary(ctx context.Context) bool {
	b.mu.Lock()
	if ctx.Err() != nil || len(b.waiters) >= redisExecutionWaitLimit {
		b.mu.Unlock()
		return false
	}
	if b.acquireLocked() {
		b.mu.Unlock()
		return true
	}
	ready := make(chan struct{})
	b.waiters = append(b.waiters, ready)
	b.mu.Unlock()

	wait, cancel := context.WithTimeout(ctx, redisExecutionWaitTimeout)
	defer cancel()
	select {
	case <-ready:
		if wait.Err() == nil {
			return true
		}
	case <-wait.Done():
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if i := slices.Index(b.waiters, ready); i >= 0 {
		b.waiters = slices.Delete(b.waiters, i, i+1)
	} else {
		// The release raced cancellation and already transferred its slot.
		b.releaseLocked()
	}
	return false
}

func (b *redisProtectedExecutionBudget) release() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.releaseLocked()
}

func (b *redisProtectedExecutionBudget) releaseLocked() {
	if b.used <= 0 {
		panic("redis execution budget accounting underflow")
	}
	if len(b.waiters) != 0 {
		close(b.waiters[0])
		b.waiters = slices.Delete(b.waiters, 0, 1)
		return
	}
	b.used--
}

func releaseRedisExecution(b *redisProtectedExecutionBudget) {
	if b != nil {
		b.release()
	}
}

func (r *RedisServer) acquireProtectedExecution(conn redcon.Conn, cmd redcon.Command) (*redisProtectedExecutionBudget, bool) {
	if r.requestAdmission == nil {
		return nil, true
	}
	budget := &r.executionBudget
	if redisBlockingExecution(cmd) {
		// Sleeping consumers must not monopolize their producers' lane.
		if r.blockingExecutionBudget.acquire() {
			return &r.blockingExecutionBudget, true
		}
	} else if budget.acquireOrdinary(r.baseRequestContext()) {
		return budget, true
	}
	// Reject before ownership or backend work. Closing also discards a retained
	// MULTI and prevents buffered commands from being reinterpreted as new work.
	conn.WriteError(errRedisExecutionLimit.Error())
	conn.ReadPipeline()
	_ = conn.Close()
	return nil, false
}

func redisBlockingExecution(cmd redcon.Command) bool {
	if len(cmd.Args) == 0 || len(cmd.Args[0]) > redisAdmissionCommandNameLimit {
		return false
	}
	name := strings.ToUpper(string(cmd.Args[0]))
	return isRedisIdleWaitCommand(name)
}
