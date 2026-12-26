package adapter

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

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
