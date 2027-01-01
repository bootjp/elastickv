package perfcheck

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

const (
	mainBranch        = "main"
	apiWorkflowPath   = ".github/workflows/api-latency-gate.yml"
	apiGateContext    = "API latency (3-node)"
	pullRequestEvent  = "pull_request"
	successConclusion = "success"
)

var artifactDigest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// PolicyConfig identifies a read-only provenance check on an Actions attempt.
type PolicyConfig struct {
	Repository string
	BaseSHA    string
	Run        int64
	Attempt    int
}

type measurementPolicy struct{ check, step, artifact string }

var apiMeasurement = measurementPolicy{"API latency (3-node) measurement", "Build and run the paired Go comparison", "api-latency-gate"}

type policyRef struct {
	Ref  string `json:"ref"`
	SHA  string `json:"sha"`
	Repo struct {
		Name string `json:"full_name"`
	} `json:"repo"`
}

type policyPR struct {
	Number int       `json:"number"`
	State  string    `json:"state"`
	Merge  string    `json:"merge_commit_sha"`
	Base   policyRef `json:"base"`
	Head   policyRef `json:"head"`
}

func (p policyPR) links(head string) bool {
	return p.Number > 0 && p.Head.SHA == head && p.Base.Ref == mainBranch
}

func (p policyPR) current(cfg PolicyConfig, association policyPR) bool {
	return p.Number == association.Number && p.State == "open" && p.links(association.Head.SHA) &&
		strings.EqualFold(p.Base.Repo.Name, cfg.Repository) && p.Base.SHA == cfg.BaseSHA && fullSHA.MatchString(p.Merge)
}

type policyRun struct {
	ID      int64      `json:"id"`
	Attempt int        `json:"run_attempt"`
	Event   string     `json:"event"`
	Status  string     `json:"status"`
	Path    string     `json:"path"`
	Head    string     `json:"head_sha"`
	PRs     []policyPR `json:"pull_requests"`
}

func (r policyRun) matches(cfg PolicyConfig) bool {
	return r.Status == "completed" && r.matchesAttempt(cfg)
}

func (r policyRun) matchesAttempt(cfg PolicyConfig) bool {
	return r.Path == apiWorkflowPath && r.Event == pullRequestEvent && r.ID == cfg.Run &&
		r.Attempt == cfg.Attempt && fullSHA.MatchString(r.Head)
}

type checkStep struct {
	Name       string `json:"name"`
	Conclusion string `json:"conclusion"`
}

type policyJob struct {
	checkStep
	Head  string      `json:"head_sha"`
	Steps []checkStep `json:"steps"`
}

type policyArtifact struct {
	Name    string `json:"name"`
	Digest  string `json:"digest"`
	Expired bool   `json:"expired"`
}

type policyLookup func(context.Context, string, any) error

func readGitHubJSON(ctx context.Context, route string, out any) error {
	payload, err := command(ctx, "", "gh", "api", route)
	if err != nil {
		return err
	}
	if err := json.Unmarshal([]byte(payload), out); err != nil {
		return fmt.Errorf("decode GitHub response for %s: %w", route, err)
	}
	return nil
}

// VerifyPolicy checks the actual job and artifact from an approved workflow.
// It does not load or execute any PR files and does not post a check status.
func VerifyPolicy(ctx context.Context, cfg PolicyConfig) error {
	return verifyPolicy(ctx, cfg, readGitHubJSON)
}

func verifyPolicy(ctx context.Context, cfg PolicyConfig, lookup policyLookup) error {
	if !cfg.valid() {
		return errors.New("expected repository, full policy SHA, run ID and attempt")
	}
	repo := "repos/" + cfg.Repository
	runPath := fmt.Sprintf("%s/actions/runs/%d", repo, cfg.Run)
	var run policyRun
	if err := lookup(ctx, runPath, &run); err != nil {
		return err
	}
	if !run.matches(cfg) {
		return errors.New("expected the completed attempt of a reviewed PR measurement workflow")
	}
	pr, err := findPolicyPR(ctx, cfg, repo, run, lookup)
	if err != nil {
		return err
	}
	if err := verifyPolicySource(ctx, repo, cfg.BaseSHA, pr, run.Path, lookup); err != nil {
		return err
	}
	if err := verifyPolicyEvidence(ctx, runPath, run, pr.Merge, apiMeasurement, lookup); err != nil {
		return err
	}
	fmt.Printf("Verified %s: PR #%d, head %s, base %s, test merge %s, run %d attempt %d\n",
		apiGateContext, pr.Number, pr.Head.SHA, pr.Base.SHA, pr.Merge, cfg.Run, cfg.Attempt)
	return nil
}

func (cfg PolicyConfig) valid() bool {
	return repositoryName.MatchString(cfg.Repository) && fullSHA.MatchString(cfg.BaseSHA) && cfg.Run > 0 && cfg.Attempt > 0
}

func findPolicyPR(ctx context.Context, cfg PolicyConfig, repo string, run policyRun, lookup policyLookup) (policyPR, error) {
	prs := run.PRs
	if len(prs) == 0 {
		// Fork PRs can be absent from Actions' run association. Require an
		// unambiguous current PR with the exact source SHA in this repository.
		if err := lookup(ctx, repo+"/commits/"+run.Head+"/pulls?per_page=100", &prs); err != nil {
			return policyPR{}, err
		}
	}
	var matches []policyPR
	for _, association := range prs {
		if !association.links(run.Head) {
			continue
		}
		var live policyPR
		if err := lookup(ctx, fmt.Sprintf("%s/pulls/%d", repo, association.Number), &live); err != nil {
			return policyPR{}, err
		}
		if live.current(cfg, association) {
			matches = append(matches, live)
		}
	}
	if len(matches) != 1 {
		return policyPR{}, errors.New("no unique current PR for the measured head and approved base")
	}
	return matches[0], nil
}

func verifyPolicySource(ctx context.Context, repo, base string, pr policyPR, path string, lookup policyLookup) error {
	if err := verifyMergeParents(ctx, repo, base, pr, lookup); err != nil {
		return err
	}
	before, err := policyBlob(ctx, repo, path, base, lookup)
	if err != nil {
		return fmt.Errorf("approved workflow is unavailable: %w", err)
	}
	after, err := policyBlob(ctx, repo, path, pr.Merge, lookup)
	if err != nil {
		return err
	}
	if after != before {
		return errors.New("test merge changes the approved measurement workflow")
	}
	if _, err := policyBlob(ctx, repo, "cmd/perfcheck/main.go", base, lookup); err != nil {
		return fmt.Errorf("approved Go harness is unavailable: %w", err)
	}
	return nil
}

func verifyMergeParents(ctx context.Context, repo, base string, pr policyPR, lookup policyLookup) error {
	var merge struct {
		Parents []struct{ SHA string } `json:"parents"`
	}
	if err := lookup(ctx, repo+"/git/commits/"+pr.Merge, &merge); err != nil {
		return err
	}
	var got []string
	for _, p := range merge.Parents {
		got = append(got, p.SHA)
	}
	if !slices.Equal(got, []string{base, pr.Head.SHA}) {
		return errors.New("current test merge does not contain the expected base and PR head")
	}
	return nil
}

func policyBlob(ctx context.Context, repo, path, sha string, lookup policyLookup) (string, error) {
	var blob struct{ SHA, Type string }
	if err := lookup(ctx, repo+"/contents/"+path+"?ref="+sha, &blob); err != nil {
		return "", err
	}
	if blob.Type != "file" || !fullSHA.MatchString(blob.SHA) {
		return "", fmt.Errorf("expected a file for %s", path)
	}
	return blob.SHA, nil
}

func verifyPolicyEvidence(ctx context.Context, runPath string, run policyRun, merge string, policy measurementPolicy, lookup policyLookup) error {
	if err := verifyMeasurementJob(ctx, runPath, run, policy, lookup); err != nil {
		return err
	}
	var evidence struct{ Artifacts []policyArtifact }
	if err := lookup(ctx, runPath+"/artifacts?per_page=100", &evidence); err != nil {
		return err
	}
	name := fmt.Sprintf("%s-%s-%d", policy.artifact, merge, run.Attempt)
	count := 0
	for _, artifact := range evidence.Artifacts {
		if artifact.Name == name && !artifact.Expired && artifactDigest.MatchString(artifact.Digest) {
			count++
		}
	}
	if count != 1 {
		return errors.New("missing or ambiguous artifact for the current test merge and run attempt")
	}
	return nil
}

func verifyMeasurementJob(ctx context.Context, runPath string, run policyRun, policy measurementPolicy, lookup policyLookup) error {
	var jobs struct{ Jobs []policyJob }
	if err := lookup(ctx, fmt.Sprintf("%s/attempts/%d/jobs?per_page=100", runPath, run.Attempt), &jobs); err != nil {
		return err
	}
	var measured []policyJob
	for _, job := range jobs.Jobs {
		if job.Name == policy.check {
			measured = append(measured, job)
		}
	}
	if len(measured) != 1 || measured[0].Head != run.Head || measured[0].Conclusion != successConclusion ||
		!slices.Contains(measured[0].Steps, checkStep{policy.step, successConclusion}) {
		return errors.New("approved measurement did not complete successfully in this attempt")
	}
	return nil
}
