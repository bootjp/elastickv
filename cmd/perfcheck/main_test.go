package main

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestScheduledDiagnosisArguments(t *testing.T) {
	workflow, err := os.ReadFile("../../.github/workflows/grpc-latency-diagnostic.yml")
	require.NoError(t, err)
	_, invocation, ok := strings.Cut(string(workflow), `"$RUNNER_TEMP/perfcheck" diagnose`)
	require.True(t, ok)
	var args []string
	for line := range strings.SplitSeq(invocation, "\n") {
		args = append(args, strings.Fields(strings.ReplaceAll(line, `"`, ""))...)
		if !strings.HasSuffix(strings.TrimSpace(line), `\`) {
			break
		}
		args = args[:len(args)-1]
	}
	exit, err := run(t.Context(), append([]string{"diagnose"}, args...))
	// The unexpanded workflow variables are rejected after argument parsing.
	require.Equal(t, 2, exit)
	require.ErrorContains(t, err, "expected full commit SHA")
}
