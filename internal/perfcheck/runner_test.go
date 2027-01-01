package perfcheck

import (
	"maps"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVerifyResultRejectsWrongRevisionAndOutput(t *testing.T) {
	p, err := selectProfile(GRPC, 0)
	require.NoError(t, err)
	root := t.TempDir()
	m := runMetadata{Base: "base", Head: "candidate", Profile: GRPC, RunAttempt: "2",
		Digests: map[string]string{baseline: "aaa", candidate: "bbb"}}
	require.NoError(t, writeJSON(root+"/run.json", m))
	var rows []row
	n := 4.0
	for s := range maps.Keys(p.signals()) {
		r := row{Phase: s[0], Role: s[1], Operation: s[2], Metric: s[3]}
		if r.Metric == rejectMetric {
			r.BaselinePercent, r.CandidatePercent = &n, &n
		} else {
			r.BaselineMS, r.CandidateMS = &n, &n
		}
		rows = append(rows, r)
	}
	require.NoError(t, writeVerdict(root, "PASS", rows, verdict{Result: pass}))
	got, err := verifyResult(root, m, p, 0)
	require.NoError(t, err)
	require.Len(t, got, 100)
	_, err = verifyResult(root, m, p, 1)
	require.ErrorContains(t, err, "exit")
	old := m
	old.RunAttempt = "1"
	_, err = verifyResult(root, old, p, 0)
	require.ErrorContains(t, err, "identity")
	require.NoError(t, writeJSON(root+"/rows.json", []row{}))
	_, err = verifyResult(root, m, p, 0)
	require.ErrorContains(t, err, "digest")
}
