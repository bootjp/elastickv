package kv

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type redisFenceGCDelayedWorkerStore struct {
	store.MVCCStore
	mu       sync.Mutex
	attempts int
	cursors  [][]byte
	done     chan struct{}
	doneOnce sync.Once
}

func (s *redisFenceGCDelayedWorkerStore) RedisFenceGCProgress(context.Context) (store.RedisFenceGCProgress, error) {
	return store.RedisFenceGCProgress{Sequence: 1}, nil
}

func (s *redisFenceGCDelayedWorkerStore) PlanRedisFenceGC(_ context.Context, cursor []byte, physical bool) (store.RedisFenceGCPage, error) {
	if !physical {
		return store.RedisFenceGCPage{}, nil
	}
	s.mu.Lock()
	s.cursors = append(s.cursors, append([]byte(nil), cursor...))
	s.mu.Unlock()
	if bytes.Equal(cursor, []byte("next-page")) {
		s.doneOnce.Do(func() { close(s.done) })
		return store.RedisFenceGCPage{}, nil
	}
	return store.RedisFenceGCPage{
		Candidates: []store.RedisFenceRetirement{{Key: []byte("!redis|txn-wide-hash|delayed"), CommitTS: 1}},
		Cursor:     []byte("next-page"),
	}, nil
}

func (s *redisFenceGCDelayedWorkerStore) ReclaimRedisFenceGC(ctx context.Context, _ []store.RedisFenceRetirement) error {
	s.mu.Lock()
	s.attempts++
	attempt := s.attempts
	s.mu.Unlock()
	if attempt == 1 {
		return errors.New("transient reclaim failure")
	}
	select {
	case <-time.After(redisFenceGCWorkTimeout + 100*time.Millisecond):
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

func TestRedisFenceGCWorkerRetriesSlowReclaimWithoutLosingPage(t *testing.T) {
	nodes := newRedisFenceGCTestCluster(t)
	leader := waitRedisFenceGCLeader(t, nodes, "")
	wrapped := &redisFenceGCDelayedWorkerStore{MVCCStore: leader.group.Store, done: make(chan struct{})}
	leader.group.Store = wrapped
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		RunRedisFenceGC(ctx, 1, leader.group, 1)
		close(stopped)
	}()
	select {
	case <-wrapped.done:
	case <-time.After(12 * time.Second):
		t.Fatal("worker did not retry and complete slow physical reclaim")
	}
	cancel()
	<-stopped
	wrapped.mu.Lock()
	defer wrapped.mu.Unlock()
	require.Equal(t, 2, wrapped.attempts)
	require.Len(t, wrapped.cursors, 3)
	require.Empty(t, wrapped.cursors[0])
	require.Empty(t, wrapped.cursors[1], "failed reclaim must retry the same page")
	require.Equal(t, []byte("next-page"), wrapped.cursors[2], "successful reclaim must advance the cursor")
}
