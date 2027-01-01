package perfcheck

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVerifyPolicyRequiresApprovedWorkflowAndCurrentAttempt(t *testing.T) {
	const repo = "repos/owner/project"
	const runPath = repo + "/actions/runs/123"
	const workflow = ".github/workflows/api-latency-gate.yml"
	base, head, merge := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
	blob := fmt.Sprintf(`{"type":"file","sha":%q}`, strings.Repeat("d", 40))
	jobPath := runPath + "/attempts/2/jobs?per_page=100"
	artifactPath := runPath + "/artifacts?per_page=100"
	basePath := repo + "/contents/" + workflow + "?ref=" + base
	candidatePath := repo + "/contents/" + workflow + "?ref=" + merge
	before := map[string]string{
		runPath: fmt.Sprintf(`{"id":123,"run_attempt":2,"event":"pull_request","status":"completed","path":%q,"head_sha":%q,
			"pull_requests":[{"number":1,"base":{"ref":"main"},"head":{"sha":%q}}]}`, workflow, head, head),
		repo + "/pulls/1": fmt.Sprintf(`{"number":1,"state":"open","merge_commit_sha":%q,"head":{"sha":%q},
			"base":{"ref":"main","sha":%q,"repo":{"full_name":"owner/project"}}}`, merge, head, base),
		repo + "/git/commits/" + merge: fmt.Sprintf(`{"parents":[{"sha":%q},{"sha":%q}]}`, base, head),
		basePath:                       blob,
		candidatePath:                  blob,
		repo + "/contents/cmd/perfcheck/main.go?ref=" + base: blob,
		jobPath: fmt.Sprintf(`{"jobs":[{"name":"API latency (3-node)","head_sha":%q,"conclusion":"success",
			"steps":[{"name":"Build and run the paired Go comparison","conclusion":"success"}]}]}`, head),
		artifactPath: fmt.Sprintf(`{"artifacts":[{"name":"api-latency-gate-%s-2","digest":"sha256:%s"}]}`, merge, strings.Repeat("e", 64)),
	}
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
