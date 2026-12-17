package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTrialArrivalLimit(t *testing.T) {
	spec := trialSpec{Arm: armCAS, Cell: cellHot, Rate: maximumRate, Duration: maximumArrivals / maximumRate * time.Second}
	require.NoError(t, validateTrial(spec))
	spec.Duration += time.Second / maximumRate + 1
	require.Error(t, validateTrial(spec))
	spec.Duration = time.Hour
	require.Error(t, validateTrial(spec))
	c := campaignConfig{Output: "unused", Endpoint: "unused", Cell: cellPrimary, Pairs: 1, Duration: time.Second, Warmup: time.Hour, Rate: maximumRate}
	require.Error(t, c.validate())
}
