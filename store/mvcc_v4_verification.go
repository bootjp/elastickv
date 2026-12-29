package store

import (
	"crypto/sha256"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// Only the successful verification is cached. All reads still resolve
// ownership and use the current scoped snapshot or batch.
type generationVerificationKey struct {
	header, seal                      [sha256.Size]byte
	ownerIndex, catalogVersion, pages uint64
}

type generationVerificationCache struct {
	revision atomic.Uint64
	mu       sync.Mutex
	db       *pebble.DB
	verified map[generationVerificationKey]struct{}
}

func (c *generationVerificationCache) invalidateOnReadError(err error) {
	if !errors.Is(err, ErrReadBudgetExceeded) {
		c.invalidate()
	}
}

func (c *generationVerificationCache) invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.revision.Add(1)
	clear(c.verified)
}

func (c *generationVerificationCache) contains(sc *raftEntryScope, key generationVerificationKey) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.db != sc.db || c.revision.Load() != sc.generationRevision {
		return false
	}
	_, ok := c.verified[key]
	return ok
}

func (c *generationVerificationCache) remember(sc *raftEntryScope, key generationVerificationKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.revision.Load() != sc.generationRevision {
		return
	}
	const maxVerifiedBrackets = 128
	if c.db != sc.db || len(c.verified) >= maxVerifiedBrackets {
		c.db = sc.db
		clear(c.verified)
	}
	if c.verified == nil {
		c.verified = make(map[generationVerificationKey]struct{})
	}
	c.verified[key] = struct{}{}
}
