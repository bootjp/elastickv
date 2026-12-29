package adapter

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSQSReceiveFanoutSinglePartitionSkipsRegistry(t *testing.T) {
	var s SQSServer
	for _, partitions := range []uint32{0, 1} {
		require.Equal(t, uint32(0), s.nextReceiveFanoutStart("single", partitions))
	}
	_, ok := s.receiveFanoutCounters.load("single")
	require.False(t, ok)
}

func TestSQSReceiveFanoutConcurrentFirstUse(t *testing.T) {
	var s SQSServer
	const workers = 64
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			<-start
			s.nextReceiveFanoutStart("q", 4)
		})
	}
	close(start)
	wg.Wait()
	counter, ok := s.receiveFanoutCounters.load("q")
	require.True(t, ok)
	require.Equal(t, uint32(workers), counter.Load())
	s.dropReceiveFanoutCounter("q")
	require.Equal(t, uint32(1), s.nextReceiveFanoutStart("q", 4))
	counter.Add(1)
	require.Equal(t, uint32(2), s.nextReceiveFanoutStart("q", 4))
}

// Inspect the authoritative map without creating or publishing a counter.
func (f *fanoutCounters) load(queue string) (*atomic.Uint32, bool) {
	s := f.stripe(queue)
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.counters[queue]
	if c == nil {
		return nil, false
	}
	return &c.value, true
}

func TestSQSReceiveFanoutWarmLookupDoesNotWaitForWriter(t *testing.T) {
	var f fanoutCounters
	const name = "ready.fifo"
	want := f.getOrCreate(name)
	// A published entry stays readable even when the writer lock is held.
	// The timeout guards against a blocked lookup.
	mu := &f.stripe(name).mu
	mu.Lock()
	defer mu.Unlock()
	hit := make(chan *atomic.Uint32, 1)
	go func() { hit <- f.getOrCreate(name) }()
	select {
	case got := <-hit:
		require.Same(t, want, got)
	case <-time.After(5 * time.Second):
		t.Fatal("lookup of an already published counter waited on the writer")
	}
}

func collidingFanoutQueues(t *testing.T, f *fanoutCounters) (string, string) {
	t.Helper()
	// One more queue than stripes guarantees a collision for every hash seed.
	seen := make(map[*fanoutStripe]string)
	for i := 0; i <= fanoutStripeCount; i++ {
		name := fmt.Sprintf("queue-%d.fifo", i)
		s := f.stripe(name)
		if other, ok := seen[s]; ok {
			return other, name
		}
		seen[s] = name
	}
	t.Fatal("no colliding queues")
	return "", ""
}

func TestSQSReceiveFanoutStripeCollision(t *testing.T) {
	var f fanoutCounters
	a, b := collidingFanoutQueues(t, &f)
	s := f.stripe(a)
	first, second := f.getOrCreate(a), f.getOrCreate(b)
	first.Add(5)
	second.Add(7)
	require.Same(t, first, f.getOrCreate(a))
	require.Equal(t, uint32(5), first.Load())
	require.Equal(t, uint32(7), second.Load())
	require.Same(t, s.counters[b], s.published.Load())

	// Removing a colliding queue leaves the published entry intact.
	f.drop(a)
	_, ok := f.load(a)
	require.False(t, ok)
	require.Same(t, s.counters[b], s.published.Load())
	fresh := f.getOrCreate(a)
	require.NotSame(t, first, fresh)
	first.Add(1)
	require.Zero(t, fresh.Load())

	// Removing the published queue lets the next read refill the slot.
	f.drop(a)
	require.Nil(t, s.published.Load())
	require.Same(t, second, f.getOrCreate(b))
	require.Same(t, s.counters[b], s.published.Load())
	f.drop(b)
	require.Nil(t, s.published.Load())
	require.Empty(t, s.counters)
}

func TestSQSReceiveFanoutConcurrentDrop(t *testing.T) {
	var f fanoutCounters
	a, b := collidingFanoutQueues(t, &f)
	stable := f.getOrCreate(b)
	const rounds, workers = 512, 4
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			<-start
			for range rounds {
				f.getOrCreate(a).Add(1)
				f.getOrCreate(b).Add(1)
			}
		})
	}
	close(start)
	for range rounds {
		f.drop(a)
	}
	wg.Wait()
	require.Equal(t, uint32(workers*rounds), stable.Load())
	require.Same(t, stable, f.getOrCreate(b))
	old := f.getOrCreate(a)
	f.drop(a)
	require.NotSame(t, old, f.getOrCreate(a))
}
