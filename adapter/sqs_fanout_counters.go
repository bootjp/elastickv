package adapter

import (
	"sync"
	"sync/atomic"
)

// The lock protects the registry. Receivers increment their queue's counter
// independently after lookup. Dropping a queue never recycles its pointer.
type fanoutCounters struct {
	mu       sync.RWMutex
	counters map[string]*atomic.Uint32
}

func (f *fanoutCounters) load(queue string) (*atomic.Uint32, bool) {
	f.mu.RLock()
	counter, ok := f.counters[queue]
	f.mu.RUnlock()
	return counter, ok
}

func (f *fanoutCounters) getOrCreate(queue string) *atomic.Uint32 {
	if counter, ok := f.load(queue); ok {
		return counter
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if counter := f.counters[queue]; counter != nil {
		return counter
	}
	if f.counters == nil {
		f.counters = make(map[string]*atomic.Uint32)
	}
	counter := new(atomic.Uint32)
	f.counters[queue] = counter
	return counter
}

func (f *fanoutCounters) drop(queue string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.counters, queue)
}
