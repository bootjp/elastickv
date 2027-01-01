package perfcheck

import (
	"maps"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDefaultRunPathsStayOutsideWorkingDirectory(t *testing.T) {
	base := t.TempDir()
	t.Setenv("TMPDIR", base)
	checkout := t.TempDir()
	t.Chdir(checkout)
	cfg := RunConfig{HeadDir: ".", Harness: "."}
	require.NoError(t, defaultRunPaths(&cfg))
	require.Equal(t, base, filepath.Dir(filepath.Dir(cfg.Output)))
	require.Equal(t, filepath.Dir(cfg.Output), filepath.Dir(cfg.Scratch))
	require.NoDirExists(t, cfg.Output)
	require.NoDirExists(t, cfg.Scratch)
}

func TestStandaloneRejectsUnsupportedUIDBeforeCreatingEvidence(t *testing.T) {
	sha := strings.Repeat("a", 40)
	output := filepath.Join(t.TempDir(), "results")
	exit, err := Measure(t.Context(), MeasurementConfig{Profile: Legacy, BaseSHA: sha, HeadSHA: sha, Output: output, UID: 65534})
	require.Equal(t, failedExit, exit)
	require.ErrorContains(t, err, "standalone measurement does not support --server-uid")
	require.NoDirExists(t, output)
}

func TestVerifyResultRejectsWrongRevisionAndOutput(t *testing.T) {
	p, err := selectProfile(GRPC, 0)
	require.NoError(t, err)
	root := t.TempDir()
	m := runMetadata{Base: strings.Repeat("a", 40), Head: strings.Repeat("b", 40), Profile: GRPC,
		WorkflowSHA: strings.Repeat("c", 40), RunID: "12345", RunAttempt: "2", Tool: strings.Repeat("d", 64),
		Digests: map[string]string{baseline: strings.Repeat("e", 64), candidate: strings.Repeat("f", 64)}}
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
	for name, change := range map[string]func(*runMetadata){
		"base":      func(r *runMetadata) { r.Base = r.Head },
		"candidate": func(r *runMetadata) { r.Head = r.Base },
		"workflow":  func(r *runMetadata) { r.WorkflowSHA = r.Head },
		"run":       func(r *runMetadata) { r.RunID = "12344" },
		"attempt":   func(r *runMetadata) { r.RunAttempt = "1" },
		"driver":    func(r *runMetadata) { r.Tool = r.Digests[baseline] },
		"binary":    func(r *runMetadata) { r.Digests[candidate] = r.Digests[baseline] },
	} {
		t.Run(name, func(t *testing.T) {
			old := m
			old.Digests = maps.Clone(m.Digests)
			change(&old)
			_, err := verifyResult(root, old, p, 0)
			require.ErrorContains(t, err, "identity")
		})
	}
	require.NoError(t, writeVerdict(root, "PASS", rows[:len(rows)-1], verdict{Result: pass}))
	_, err = verifyResult(root, m, p, 0)
	require.ErrorContains(t, err, "missing comparison rows")
	require.NoError(t, writeJSON(root+"/rows.json", []row{}))
	_, err = verifyResult(root, m, p, 0)
	require.ErrorContains(t, err, "digest")
}
