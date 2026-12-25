package adapter

import (
	"context"
	"time"

	"github.com/bootjp/elastickv/distribution"
)

const splitPreflightContinuationDelay = 100 * time.Millisecond

// A short wake is only a scheduling hint. Every attempt still enters through
// the ordinary leader, capability and ownership checks. Do not accelerate a
// completed preflight into its fence, or turn stalled work into a busy loop.
func (s *DistributionServer) splitJobPreflightContinuation(ctx context.Context, previous distribution.SplitJob) (bool, error) {
	if !previous.PreflightIncomplete() {
		return false, nil
	}
	current, found, err := s.catalog.SplitJob(ctx, previous.JobID)
	if err != nil {
		return false, splitJobCatalogStatusError(err)
	}
	if !found || current.Phase != previous.Phase || !current.PreflightIncomplete() {
		return false, nil
	}
	return current.PreflightAdvanced(previous), nil
}

func waitSplitJobRunner(ctx context.Context, tick <-chan time.Time, continueSoon bool, delay ...time.Duration) bool {
	var wake <-chan time.Time
	if continueSoon {
		interval := splitPreflightContinuationDelay
		if len(delay) != 0 && delay[0] > 0 {
			interval = delay[0]
		}
		timer := time.NewTimer(interval)
		defer timer.Stop()
		wake = timer.C
	}
	select {
	case <-ctx.Done():
		return false
	case <-tick:
		return true
	case <-wake:
		return true
	}
}
