package kv

import (
	"context"
	"sync"

	"github.com/cockroachdb/errors"
)

const maxCASAdmissionAttempts = 4096

// Only CAS proposals for the same key share a lane. Waiting requests recheck
// after the predecessor finishes; neither a lane nor its release proves commit.
// Digests bound retained key memory. A collision only adds contention.
type casProposalGate struct {
	mu     sync.Mutex
	active map[[32]byte]chan struct{}
	slots  chan struct{}
}

func newCASProposalGate(limit int) *casProposalGate {
	return &casProposalGate{active: make(map[[32]byte]chan struct{}), slots: make(chan struct{}, limit)}
}

func (g *casProposalGate) acquire(ctx context.Context, closed <-chan struct{}, key [32]byte, mismatch func() bool) (func(), error) {
	select {
	case g.slots <- struct{}{}:
	default:
		return nil, errors.Wrap(ErrVersionCASUnavailable, "CAS admission limit reached")
	}
	retained := false
	defer func() {
		if !retained {
			<-g.slots
		}
	}()
	for {
		if err := casAdmissionContextError(ctx, closed); err != nil {
			return nil, err
		}
		pending, owned := g.claim(key)
		if owned {
			retained = true
			return g.confirmClaim(key, pending, mismatch)
		}
		if mismatch() {
			return nil, &casPrecheckMismatch{}
		}
		if err := waitCASPredecessor(ctx, closed, pending); err != nil {
			return nil, err
		}
	}
}

func (g *casProposalGate) confirmClaim(key [32]byte, pending chan struct{}, mismatch func() bool) (func(), error) {
	release := g.release(key, pending)
	if mismatch() {
		release()
		return nil, &casPrecheckMismatch{}
	}
	return release, nil
}

func casAdmissionContextError(ctx context.Context, closed <-chan struct{}) error {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	select {
	case <-closed:
		return errShuttingDown
	default:
		return nil
	}
}

func waitCASPredecessor(ctx context.Context, closed, pending <-chan struct{}) error {
	select {
	case <-ctx.Done():
		return errors.WithStack(ctx.Err())
	case <-closed:
		return errShuttingDown
	case <-pending:
		return nil
	}
}

func (g *casProposalGate) claim(key [32]byte) (chan struct{}, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if pending, exists := g.active[key]; exists {
		return pending, false
	}
	pending := make(chan struct{})
	g.active[key] = pending
	return pending, true
}

func (g *casProposalGate) release(key [32]byte, pending chan struct{}) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			delete(g.active, key)
			close(pending)
			g.mu.Unlock()
			<-g.slots
		})
	}
}
