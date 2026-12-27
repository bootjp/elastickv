package adapter

import (
	"hash/maphash"
	"sync"
	"sync/atomic"
)

const fanoutStripeCount = 64

// The process-local hash only selects a lock. The full queue name identifies
// the counter, and SQS partition routing is independent of this hash.
var fanoutHashSeed = maphash.MakeSeed()

type fanoutCounters [fanoutStripeCount]fanoutStripe

type fanoutStripe struct {
	mu        sync.Mutex
	counters  map[string]*fanoutCounter
	published atomic.Pointer[fanoutCounter]
}

type fanoutCounter struct {
	name  string
	value atomic.Uint32
}

func (f *fanoutCounters) stripe(queue string) *fanoutStripe {
	return &f[maphash.String(fanoutHashSeed, queue)%fanoutStripeCount]
}

func (f *fanoutCounters) getOrCreate(queue string) *atomic.Uint32 {
	s := f.stripe(queue)
	if c := s.published.Load(); c != nil && c.name == queue {
		return &c.value
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// Only publish while holding the lock. A miss must recheck the map in
	// case a concurrent drop and recreation replaced the counter.
	c := s.counters[queue]
	publish := c == nil || s.published.Load() == nil
	if c == nil {
		if s.counters == nil {
			s.counters = make(map[string]*fanoutCounter)
		}
		c = &fanoutCounter{name: queue}
		s.counters[queue] = c
	}
	// Reads of colliding names must not continually evict one another.
	if publish {
		s.published.Store(c)
	}
	return &c.value
}

func (f *fanoutCounters) drop(queue string) {
	s := f.stripe(queue)
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.counters, queue)
	if c := s.published.Load(); c != nil && c.name == queue {
		s.published.Store(nil)
	}
}
