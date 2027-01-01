package perfcheck

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	policyRepo         = "repos/owner/project"
	policyRunPath      = policyRepo + "/actions/runs/123"
	policyJobPath      = policyRunPath + "/attempts/2/jobs?per_page=100"
	policyArtifactPath = policyRunPath + "/artifacts?per_page=100"
)

func policyFixture(base, head, merge string) map[string]string {
	const repo = policyRepo
	const runPath = policyRunPath
	const workflow = ".github/workflows/api-latency-gate.yml"
	blob := fmt.Sprintf(`{"type":"file","sha":%q}`, strings.Repeat("d", 40))
	return map[string]string{
		repo + "/git/ref/heads/main": fmt.Sprintf(`{"object":{"sha":%q}}`, base),
		repo + "/actions/workflows/api-latency-gate.yml/runs?event=pull_request&per_page=1&head_sha=" + head: `{"workflow_runs":[{"id":123,"run_attempt":2}]}`,
		runPath: fmt.Sprintf(`{"id":123,"run_attempt":2,"event":"pull_request","status":"completed","path":%q,"head_sha":%q,
			"pull_requests":[{"number":1,"base":{"ref":"main"},"head":{"sha":%q}}]}`, workflow, head, head),
		repo + "/pulls/1": fmt.Sprintf(`{"number":1,"state":"open","merge_commit_sha":%q,"head":{"sha":%q},
			"base":{"ref":"main","sha":%q,"repo":{"full_name":"owner/project"}}}`, merge, head, base),
		repo + "/git/commits/" + merge:                       fmt.Sprintf(`{"parents":[{"sha":%q},{"sha":%q}]}`, base, head),
		repo + "/contents/" + workflow + "?ref=" + base:      blob,
		repo + "/contents/" + workflow + "?ref=" + merge:     blob,
		repo + "/contents/cmd/perfcheck/main.go?ref=" + base: blob,
		policyJobPath: fmt.Sprintf(`{"jobs":[{"name":"API latency (3-node) measurement","head_sha":%q,"conclusion":"success",
			"steps":[{"name":"Build and run the paired Go comparison","conclusion":"success"}]}]}`, head),
		policyArtifactPath: fmt.Sprintf(`{"artifacts":[{"name":"api-latency-gate-%s-2","digest":"sha256:%s"}]}`, merge, strings.Repeat("e", 64)),
	}
}

func TestVerifyPolicyRequiresApprovedWorkflowAndCurrentAttempt(t *testing.T) {
	const repo, runPath, jobPath, artifactPath = policyRepo, policyRunPath, policyJobPath, policyArtifactPath
	base, head, merge := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
	candidatePath := repo + "/contents/" + apiWorkflowPath + "?ref=" + merge
	before := policyFixture(base, head, merge)
	for _, tc := range []struct{ name, path, old, replacement, want string }{
		{name: "approved"},
		{name: "wrong event", path: runPath, old: `"pull_request"`, replacement: `"workflow_dispatch"`, want: "reviewed PR measurement"},
		{name: "old attempt", path: runPath, old: `"run_attempt":2`, replacement: `"run_attempt":1`, want: "completed attempt"},
		{name: "new PR head", path: repo + "/pulls/1", old: head, replacement: strings.Repeat("f", 40), want: "unique current PR"},
		{name: "wrong merge parent", path: repo + "/git/commits/" + merge, old: base, replacement: head, want: "expected base and PR head"},
		{name: "unapproved workflow", path: candidatePath, old: strings.Repeat("d", 40), replacement: head, want: "changes the approved"},
		{name: "skipped measurement", path: jobPath, old: `"success"}]}]`, replacement: `"skipped"}]}]`, want: "did not complete"},
		{name: "canceled check", path: jobPath, old: `"conclusion":"success",`, replacement: `"conclusion":"cancelled",`, want: "did not complete"},
		{name: "old artifact", path: artifactPath, old: merge, replacement: head, want: "missing or ambiguous artifact"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lookup := func(_ context.Context, path string, out any) error {
				data := before[path]
				require.NotEmpty(t, data, path)
				if path == tc.path {
					require.Contains(t, data, tc.old)
					data = strings.Replace(data, tc.old, tc.replacement, 1)
				}
				return json.Unmarshal([]byte(data), out)
			}
			err := verifyPolicy(t.Context(), PolicyConfig{Repository: "owner/project", BaseSHA: base, Run: 123, Attempt: 2}, lookup)
			if tc.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
		})
	}
}

func TestReconcileAPIStatusPublishesOnlyForCurrentPRHead(t *testing.T) {
	base, head, merge, next := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40), strings.Repeat("f", 40)
	fixture := policyFixture(base, head, merge)
	latest := policyRepo + "/actions/workflows/api-latency-gate.yml/runs?event=pull_request&per_page=1&head_sha=" + head
	for _, tc := range []struct{ name, path, old, replacement, state string }{
		{name: "latest approved", state: "success"},
		{name: "currently running", path: policyRunPath, old: `"completed"`, replacement: `"in_progress"`, state: "pending"},
		{name: "missing artifact", path: policyArtifactPath, old: fixture[policyArtifactPath], replacement: `{"artifacts":[]}`, state: "failure"},
		{name: "skipped step", path: policyJobPath, old: `"success"}]}]`, replacement: `"skipped"}]}]`, state: "failure"},
		{name: "old artifact", path: policyArtifactPath, old: merge, replacement: head, state: "failure"},
		{name: "stale run", path: latest, old: `"id":123`, replacement: `"id":124`},
		{name: "stale attempt", path: policyRunPath, old: `"run_attempt":2`, replacement: `"run_attempt":3`},
		{name: "new head", path: policyRepo + "/pulls/1", old: head, replacement: next},
		{name: "new base", path: policyRepo + "/git/ref/heads/main", old: base, replacement: next},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := maps.Clone(fixture)
			if tc.path != "" {
				require.Contains(t, data[tc.path], tc.old)
				data[tc.path] = strings.Replace(data[tc.path], tc.old, tc.replacement, 1)
			}
			lookup := func(_ context.Context, path string, out any) error {
				require.Contains(t, data, path)
				return json.Unmarshal([]byte(data[path]), out)
			}
			var recorded []apiStatus
			publish := func(_ context.Context, route string, status apiStatus) error {
				require.Equal(t, policyRepo+"/statuses/"+head, route)
				require.Equal(t, apiGateContext, status.Context)
				recorded = append(recorded, status)
				return nil
			}
			err := reconcileAPIStatus(t.Context(), PolicyConfig{Repository: "owner/project", BaseSHA: base, Run: 123, Attempt: 2}, lookup, publish)
			if tc.state == "" {
				require.Error(t, err)
				require.Empty(t, recorded)
			} else {
				require.NoError(t, err)
				require.Len(t, recorded, 1)
				require.Equal(t, tc.state, recorded[0].State)
			}
		})
	}
}

func TestReconcileAPIStatusRechecksBeforePublishing(t *testing.T) {
	base, head, merge, next := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40), strings.Repeat("f", 40)
	fixture := policyFixture(base, head, merge)
	fixture[policyRepo+"/git/commits/"+next] = fixture[policyRepo+"/git/commits/"+merge]
	cfg := PolicyConfig{Repository: "owner/project", BaseSHA: base, Run: 123, Attempt: 2}
	for _, tc := range []struct{ name, path, old, replacement, want string }{
		{"merge revision", policyRepo + "/pulls/1", merge, next, "changed during verification"},
		{"run status", policyRunPath, `"completed"`, `"in_progress"`, "changed during verification"},
		{"run attempt", policyRunPath, `"run_attempt":2`, `"run_attempt":3`, "expected the current API"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var observedEvidence, changed bool
			lookup := func(_ context.Context, path string, out any) error {
				data := fixture[path]
				require.NotEmpty(t, data, path)
				if observedEvidence && path == tc.path {
					require.Contains(t, data, tc.old)
					data = strings.Replace(data, tc.old, tc.replacement, 1)
					changed = true
				}
				if path == policyArtifactPath {
					observedEvidence = true
				}
				return json.Unmarshal([]byte(data), out)
			}
			publish := func(context.Context, string, apiStatus) error {
				t.Fatal("published after the measurement or merge changed")
				return nil
			}
			require.ErrorContains(t, reconcileAPIStatus(t.Context(), cfg, lookup, publish), tc.want)
			require.True(t, changed, "GitHub state changed only after the evidence lookup")
		})
	}
}
