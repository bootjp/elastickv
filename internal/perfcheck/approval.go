package perfcheck

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

type apiStatus struct {
	State       string `json:"state"`
	Context     string `json:"context"`
	Description string `json:"description"`
	TargetURL   string `json:"target_url"`
}

type statusWriter func(context.Context, string, apiStatus) error

// ReconcileAPIStatus publishes a status for the live PR head. A
// separate installation token keeps measurement jobs outside the trust boundary.
func ReconcileAPIStatus(ctx context.Context, cfg PolicyConfig) error {
	token := os.Getenv("PERFCHECK_STATUS_TOKEN")
	if token == "" {
		return errors.New("missing API status publisher installation token")
	}
	return reconcileAPIStatus(ctx, cfg, readGitHubJSON, func(ctx context.Context, route string, status apiStatus) error {
		return postAPIStatus(ctx, route, status, token)
	})
}

func reconcileAPIStatus(ctx context.Context, cfg PolicyConfig, lookup policyLookup, publish statusWriter) error {
	run, pr, err := currentAPIAttempt(ctx, cfg, lookup)
	if err != nil {
		return err
	}
	repo := "repos/" + cfg.Repository
	status := apiStatus{State: "pending", Context: apiGateContext, Description: "Waiting for the current API measurement",
		TargetURL: fmt.Sprintf("https://github.com/%s/actions/runs/%d/attempts/%d", cfg.Repository, run.ID, run.Attempt)}
	if run.Status == "completed" {
		if err := verifyAPIApproval(ctx, cfg, run, pr, lookup); err != nil {
			status.State, status.Description = "failure", "Current API measurement could not be approved"
			fmt.Printf("API evidence rejected: %v\n", err)
		} else {
			status.State, status.Description = successConclusion, fmt.Sprintf("Approved API measurement against main %s", pr.Base.SHA[:12])
		}
	}
	// Recheck mutable GitHub state after inspecting artifacts. A newer delivery
	// handles a changed attempt or merge SHA and this delivery publishes nothing.
	current, live, err := currentAPIAttempt(ctx, cfg, lookup)
	if err != nil {
		return err
	}
	if pr.Merge != live.Merge || current.Status != run.Status {
		return errors.New("API measurement or test merge changed during verification")
	}
	if err := publish(ctx, repo+"/statuses/"+pr.Head.SHA, status); err != nil {
		return err
	}
	fmt.Printf("Published %s for PR #%d head %s, base %s, test merge %s, run %d attempt %d\n",
		status.State, pr.Number, pr.Head.SHA, pr.Base.SHA, pr.Merge, run.ID, run.Attempt)
	return nil
}

func currentAPIAttempt(ctx context.Context, cfg PolicyConfig, lookup policyLookup) (policyRun, policyPR, error) {
	if !cfg.valid() {
		return policyRun{}, policyPR{}, errors.New("expected repository, full policy SHA, run ID and attempt")
	}
	repo := "repos/" + cfg.Repository
	var ref struct{ Object struct{ SHA string } }
	if err := lookup(ctx, repo+"/git/ref/heads/"+mainBranch, &ref); err != nil {
		return policyRun{}, policyPR{}, err
	}
	if ref.Object.SHA != cfg.BaseSHA {
		return policyRun{}, policyPR{}, errors.New("approved base is no longer the tip of main")
	}
	run, err := currentAPIRun(ctx, cfg, repo, lookup)
	if err != nil {
		return policyRun{}, policyPR{}, err
	}
	pr, err := findPolicyPR(ctx, cfg, repo, run, lookup)
	if err != nil {
		return policyRun{}, policyPR{}, err
	}
	return run, pr, verifyMergeParents(ctx, repo, cfg.BaseSHA, pr, lookup)
}

func currentAPIRun(ctx context.Context, cfg PolicyConfig, repo string, lookup policyLookup) (policyRun, error) {
	var run policyRun
	if err := lookup(ctx, fmt.Sprintf("%s/actions/runs/%d", repo, cfg.Run), &run); err != nil {
		return run, err
	}
	if !run.matchesAttempt(cfg) {
		return run, errors.New("expected the current API pull-request measurement attempt")
	}
	var latest struct {
		Runs []policyRun `json:"workflow_runs"`
	}
	path := repo + "/actions/workflows/api-latency-gate.yml/runs?event=pull_request&per_page=1&head_sha=" + run.Head
	if err := lookup(ctx, path, &latest); err != nil {
		return run, err
	}
	if len(latest.Runs) != 1 || latest.Runs[0].ID != run.ID || latest.Runs[0].Attempt != run.Attempt {
		return run, errors.New("a newer API run or attempt superseded this delivery")
	}
	return run, nil
}

func verifyAPIApproval(ctx context.Context, cfg PolicyConfig, run policyRun, pr policyPR, lookup policyLookup) error {
	repo := "repos/" + cfg.Repository
	if err := verifyPolicySource(ctx, repo, cfg.BaseSHA, pr, run.Path, lookup); err != nil {
		return err
	}
	return verifyPolicyEvidence(ctx, fmt.Sprintf("%s/actions/runs/%d", repo, run.ID), run, pr.Merge, apiMeasurement, lookup)
}

func postAPIStatus(ctx context.Context, route string, status apiStatus, token string) error {
	payload, err := json.Marshal(status)
	if err != nil {
		return fmt.Errorf("encode API commit status: %w", err)
	}
	// Route consists of a validated repository and the verified PR head SHA.
	cmd := exec.CommandContext(ctx, "gh", "api", "--hostname", "github.com", "--method", "POST", route, "--input", "-") //nolint:gosec // Fixed API operation and argument vector.
	cmd.Env = append(publisherEnv(), "GH_TOKEN="+token)
	cmd.Stdin = bytes.NewReader(payload)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("publish API commit status: %w", err)
	}
	return nil
}

func publisherEnv() []string {
	var env []string
	for _, item := range os.Environ() {
		name, _, _ := strings.Cut(item, "=")
		switch name {
		case "GH_TOKEN", "GITHUB_TOKEN", "PERFCHECK_STATUS_TOKEN", "GH_DEBUG":
		default:
			env = append(env, item)
		}
	}
	return env
}
