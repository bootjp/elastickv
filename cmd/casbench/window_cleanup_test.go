package main

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/casbenchmark/meter"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func TestPartialMeterStart(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	beginErr, cleanupErr := errors.New("start failed"), errors.New("cleanup failed")
	var calls []string
	err := beginMeters(ctx, "hot", []string{"a", "b", "c", "d"}, func(call context.Context, node, action string) (meter.Result, error) {
		calls = append(calls, node+":"+action)
		require.NoError(t, call.Err())
		switch {
		case node == "c":
			cancel()
			return meter.Result{}, beginErr
		case node == "a" && action == "end:hot":
			return meter.Result{}, cleanupErr
		}
		return meter.Result{}, nil
	})
	require.ErrorIs(t, err, beginErr)
	require.ErrorIs(t, err, cleanupErr)
	require.Equal(t, []string{"a:begin:hot", "b:begin:hot", "c:begin:hot", "a:end:hot", "b:end:hot"}, calls)
}
