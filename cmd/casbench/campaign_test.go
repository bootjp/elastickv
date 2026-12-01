package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestTraceMatchesArmsAndPartitions(t *testing.T) {
	t.Parallel()
	spec := trialSpec{Name: "pair", Cell: cellPrimary, Rate: 1024, Duration: time.Second, Seed: traceSeed}
	first := makeTrace(spec)
	spec.Arm = armCAS
	require.Equal(t, first, makeTrace(spec))
	require.Len(t, first, 1024)
	for _, item := range first {
		require.Equal(t, item.ID%trialWorkers, item.Key/(primaryKeys/trialWorkers))
		require.GreaterOrEqual(t, item.ScheduledNS, int64(0))
		require.Less(t, item.ScheduledNS, int64(time.Second))
	}
	for attempt := 0; attempt < maxAttempts-1; attempt++ {
		for id := 0; id < 1000; id++ {
			delay := retryDelay(traceSeed, id, attempt)
			require.Equal(t, delay, retryDelay(traceSeed, id, attempt))
			require.GreaterOrEqual(t, delay, time.Duration(0))
			require.LessOrEqual(t, delay, time.Millisecond<<attempt)
		}
	}
}

func TestCancelledGeneratorRetainsEveryUnsentArrival(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	spec := trialSpec{Cell: cellPrimary, Rate: 100, Duration: time.Second}
	records, _ := executeTrial(ctx, spec, func(context.Context, arrival, int, time.Time) eventRecord {
		t.Fatal("cancelled arrivals must not be sent")
		return eventRecord{}
	})
	require.Len(t, records, 100)
	for id, record := range records {
		require.Equal(t, id, record.ID)
		require.Equal(t, outcomeUnsent, record.Outcome)
	}
}

func TestExpiredQueueTimeIsNotOmitted(t *testing.T) {
	t.Parallel()
	state := new(loadState)
	record := state.trialCaller(armCAS)(t.Context(), arrival{ID: 1}, 0, time.Now().Add(-2*time.Second))
	require.Equal(t, outcomeExpired, record.Outcome)
	require.Empty(t, record.Attempts)
	require.Greater(t, record.EndNS, int64(operationDeadline))
	summary := summarize(trialSpec{Duration: time.Second}, []eventRecord{record}, time.Second)
	require.Equal(t, 1, summary.Missed)
	require.Greater(t, summary.AllP99NS, int64(operationDeadline))
}

func TestUnprovenMutationFailuresCannotBeRetried(t *testing.T) {
	t.Parallel()
	for _, failure := range []error{status.Error(codes.Aborted, "raw"), status.Error(codes.Unavailable, "lost"), context.DeadlineExceeded} {
		require.Equal(t, outcomeUnknown, classifyUpdate(armCAS, 1, nil, failure))
	}
	certified, err := status.New(codes.Aborted, "rejected").WithDetails(&errdetails.ErrorInfo{Domain: "elastickv.public.grpc", Reason: "PROVEN_NONCOMMIT"})
	require.NoError(t, err)
	require.Equal(t, outcomeRejected, classifyUpdate(armCAS, 1, nil, certified.Err()))
	require.Equal(t, outcomeUnknown, classifyUpdate(armCAS, 1, &pb.CompareAndSwapResponse{}, nil))
	require.Equal(t, outcomeUnknown, classifyUpdate(armCAS, 2, &pb.CompareAndSwapResponse{Result: &pb.CompareAndSwapResponse_NewCommitTs{NewCommitTs: 2}}, nil))
}

func TestAcknowledgmentChainRejectsFabricatedOrReusedVersions(t *testing.T) {
	t.Parallel()
	before := map[int]knownHead{0: {TS: 1}}
	good := []eventRecord{{arrival: arrival{Key: 0}, Attempts: []attemptRecord{{Expected: 2, New: 3, Result: outcomeSuccess}}},
		{arrival: arrival{Key: 0}, Attempts: []attemptRecord{{Expected: 1, New: 2, Result: outcomeSuccess}}}}
	require.NoError(t, verifyChains(before, good))
	bad := append([]eventRecord{}, good...)
	bad = append(bad, eventRecord{arrival: arrival{Key: 0}, Attempts: []attemptRecord{{Expected: 2, New: 4, Result: outcomeSuccess}}})
	require.Error(t, verifyChains(before, bad))
	require.Error(t, verifyChains(before, good[:1]))
}

func TestDecisionNeedsCalibratedProtocolAndEveryPair(t *testing.T) {
	t.Parallel()
	c := &campaign{config: campaignConfig{Duration: decisionDuration, Warmup: decisionWarmup, Pairs: decisionPairs, Cell: cellPrimary}}
	for pair := 0; pair < decisionPairs; pair++ {
		for _, arm := range []string{armFresh, armCAS} {
			p99 := int64(100)
			if arm == armCAS {
				p99 = 80
			}
			c.summaries = append(c.summaries, trialSummary{Spec: trialSpec{Name: fmt.Sprintf("pair-%02d-%s", pair, arm)}, Scheduled: 2000, Success: 2000, SuccessRate: 100, SuccessP99NS: p99})
		}
	}
	require.True(t, c.report().Passed)
	c.config.Rate = 100
	require.False(t, c.report().Passed, "fixed diagnostic rates cannot establish adoption")
	c.config.Rate = 0
	c.summaries[0].Unknown = 1
	require.False(t, c.report().Passed)
	c.summaries[0].Unknown = 0
	c.summaries[0].Success = 999
	require.False(t, c.report().Passed)
}

func TestPrimaryCalibrationChargesFailedUpdates(t *testing.T) {
	t.Parallel()
	s := trialSummary{Spec: trialSpec{Cell: cellPrimary}, Scheduled: 100, Success: 98}
	require.False(t, s.calibrationPass())
	s.Spec.Cell = cellHot
	require.True(t, s.calibrationPass(), "contention calibration uses definitive completed outcomes")
}

func TestFrozenPairPlanAlternatesWithoutChangingArrivalSeeds(t *testing.T) {
	t.Parallel()
	c := &campaign{config: campaignConfig{Duration: decisionDuration, Warmup: decisionWarmup, Pairs: decisionPairs, Cell: cellPrimary}}
	plan := c.pairPlan(80)
	require.Len(t, plan, decisionPairs*4)
	for pair := 0; pair < decisionPairs; pair++ {
		first, second := plan[pair*4+1], plan[pair*4+3]
		require.Equal(t, first.Seed, second.Seed)
		require.Equal(t, first.Rate, second.Rate)
		require.Equal(t, first.Duration, second.Duration)
		require.Equal(t, makeTrace(first), makeTrace(second), "payload IDs, keys, arrivals and retry seeds must match across arms")
		if pair%2 == 0 {
			require.Equal(t, armFresh, first.Arm)
		} else {
			require.Equal(t, armCAS, first.Arm)
		}
	}
}

func TestStabilityRefusesUncommittedTail(t *testing.T) {
	t.Parallel()
	c := &campaign{config: campaignConfig{Endpoint: "leader:50051"}}
	node := &pb.RaftAdminStatusResponse{SupportsReplicatedCatalogCas: true, SupportsVersionAdoption: true,
		LeaderAddress: c.config.Endpoint, CommitIndex: 7, AppliedIndex: 7, LastLogIndex: 8}
	require.ErrorIs(t, c.validateNode(node, c.config.Endpoint), errUndrained)
	node.LastLogIndex = 7
	require.NoError(t, c.validateNode(node, c.config.Endpoint))
}
