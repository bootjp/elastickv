package adapter

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/testutil"
)

func TestKeyWaiterRegistry_SignalWakesRegisteredWaiter(t *testing.T) {
	t.Parallel()
	reg := newKeyWaiterRegistry()
	w, release := reg.Register([][]byte{[]byte("z-a")})
	defer release()

	reg.Signal([]byte("z-a"))

	testutil.Recv(t, w.C, time.Second, "Signal did not wake waiter")
}

func TestKeyWaiterRegistry_SignalUnrelatedKeyDoesNotWake(t *testing.T) {
	t.Parallel()
	reg := newKeyWaiterRegistry()
	w, release := reg.Register([][]byte{[]byte("z-a")})
	defer release()

	reg.Signal([]byte("z-b"))

	testutil.NoRecv(t, w.C, 50*time.Millisecond, "Signal on unrelated key woke waiter")
}

func TestKeyWaiterRegistry_MultiKeyWaiterWokenByAnyKey(t *testing.T) {
	t.Parallel()
	reg := newKeyWaiterRegistry()
	w, release := reg.Register([][]byte{[]byte("a"), []byte("b"), []byte("c")})
	defer release()

	reg.Signal([]byte("b"))

	testutil.Recv(t, w.C, time.Second, "multi-key waiter not woken by middle key")
}

func TestKeyWaiterRegistry_DuplicateKeysDeduplicated(t *testing.T) {
	t.Parallel()
	reg := newKeyWaiterRegistry()
	w, release := reg.Register([][]byte{[]byte("dup"), []byte("dup")})
	defer release()

	reg.Signal([]byte("dup"))

	testutil.Recv(t, w.C, time.Second, "dedup waiter not signaled")
	reg.Signal([]byte("dup"))
	testutil.Recv(t, w.C, time.Second, "post-drain Signal failed to wake waiter")
	testutil.NoRecv(t, w.C, 20*time.Millisecond, "waiter received a phantom third wake")
}

func TestKeyWaiterRegistry_CoalescesPreDrainSignals(t *testing.T) {
	t.Parallel()
	reg := newKeyWaiterRegistry()
	w, release := reg.Register([][]byte{[]byte("k")})
	defer release()

	reg.Signal([]byte("k"))
	reg.Signal([]byte("k"))
	reg.Signal([]byte("k"))

	testutil.Recv(t, w.C, time.Second, "waiter not signaled by burst")
	testutil.NoRecv(t, w.C, 20*time.Millisecond, "burst was not coalesced — waiter saw a second wake")
}

func TestKeyWaiterRegistry_SignalFullDowngradesCoalescedFastSignal(t *testing.T) {
	t.Parallel()
	reg := newKeyWaiterRegistry()
	w, release := reg.Register([][]byte{[]byte("k")})
	defer release()

	reg.Signal([]byte("k"))
	reg.SignalFull([]byte("k"))

	fast := waitForBlockedCommandUpdate(context.Background(), w, time.Now().Add(time.Second), defaultRedisBlockWaitFallback)
	if fast {
		t.Fatal("SignalFull must force the next wake to use the full re-check")
	}
}

func TestKeyWaiterRegistry_SignalFullPreservesQueuedFullWake(t *testing.T) {
	t.Parallel()
	reg := newKeyWaiterRegistry()
	w, release := reg.Register([][]byte{[]byte("k")})
	defer release()

	reg.SignalFull([]byte("k"))
	testutil.Recv(t, w.C, time.Second, "first SignalFull did not wake waiter")

	reg.SignalFull([]byte("k"))
	if w.fastSignalAllowed() {
		t.Fatal("first full wake was consumed as a fast signal")
	}
	testutil.Recv(t, w.C, time.Second, "second SignalFull did not wake waiter")
	if w.fastSignalAllowed() {
		t.Fatal("second full wake lost its full classification")
	}
}

func TestKeyWaiterRegistry_RepeatedReleasePreservesOtherWaiters(t *testing.T) {
	t.Parallel()
	reg := newKeyWaiterRegistry()
	shared, private := []byte("shared"), []byte("private")
	w, release := reg.Register([][]byte{shared, private})
	peer, releasePeer := reg.Register([][]byte{shared})
	release()
	release()

	reg.Signal(private)
	if len(peer.C) != 0 {
		t.Fatal("private key woke the shared-key waiter")
	}
	reg.Signal(shared)
	testutil.Recv(t, peer.C, time.Second, "releasing a waiter removed its peer")
	select {
	case <-w.C:
		t.Fatal("released waiter received a signal")
	default:
	}

	releasePeer()
	reg.Signal(shared)
	if got := len(reg.waiters); got != 0 {
		t.Fatalf("registry retained %d keys without waiters", got)
	}
}

func TestKeyWaiterRegistry_NilRegistryIsNoOp(t *testing.T) {
	t.Parallel()
	var reg *keyWaiterRegistry
	w, release := reg.Register([][]byte{[]byte("k")})
	defer release()
	if w == nil {
		t.Fatal("nil registry must return a usable waiter")
	}
	if w.C == nil {
		t.Fatal("nil registry waiter must have a non-nil channel")
	}
	// Buffered-1 invariant: a non-blocking direct send must succeed
	// without deadlocking. (In production, Signal is a no-op for nil
	// registries; this only matters for test stubs that hand-send
	// into w.C — but the contract is documented as buffered-1 either
	// way, and an unbuffered channel would deadlock here.)
	select {
	case w.C <- struct{}{}:
	default:
		t.Fatal("nil-registry waiter channel must be buffered (size 1)")
	}
	select {
	case <-w.C:
	default:
		t.Fatal("nil-registry waiter channel did not deliver the manual send")
	}
	reg.Signal([]byte("k"))
}

func TestKeyWaiterRegistry_ManyWaitersFanOut(t *testing.T) {
	t.Parallel()
	reg := newKeyWaiterRegistry()
	const n = 10
	waiters := make([]*keyWaiter, 0, n)
	releases := make([]func(), 0, n)
	for range n {
		w, rel := reg.Register([][]byte{[]byte("fan")})
		waiters = append(waiters, w)
		releases = append(releases, rel)
	}
	defer func() {
		for _, rel := range releases {
			rel()
		}
	}()

	reg.Signal([]byte("fan"))

	for i, w := range waiters {
		testutil.Recv(t, w.C, time.Second, "waiter %d not signaled", i)
	}
}

func TestKeyWaiterRegistry_ConcurrentRegisterSignal(t *testing.T) {
	t.Parallel()
	reg := newKeyWaiterRegistry()
	const goroutines = 64
	const iterations = 100
	var wakes atomic.Int64

	var start, done sync.WaitGroup
	start.Add(1)
	for i := 0; i < goroutines; i++ {
		done.Add(1)
		go func() {
			defer done.Done()
			start.Wait()
			for j := 0; j < iterations; j++ {
				w, release := reg.Register([][]byte{[]byte("hot")})
				reg.Signal([]byte("hot"))
				// Signal queues the wake before returning. No other goroutine
				// receives from this waiter's channel.
				select {
				case _, ok := <-w.C:
					if ok {
						wakes.Add(1)
					}
				default:
				}
				release()
			}
		}()
	}
	start.Done()
	done.Wait()
	if got := wakes.Load(); got != int64(goroutines*iterations) {
		t.Fatalf("expected %d waiters to receive a signal, got %d", goroutines*iterations, got)
	}
}
