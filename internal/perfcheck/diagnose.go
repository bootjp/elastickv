package perfcheck

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	bisectDivisor    = 2
	maxWindow        = 32
	historicalSource = "historical-source"
	unknown          = "INCONCLUSIVE"
)

var repositoryName = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)

// DiagnosisConfig points diagnosis at an already fetched main history.
type DiagnosisConfig struct {
	RunConfig
	History, MainSHA, Repository string
}

type pullRequest struct {
	Number int    `json:"number"`
	Merge  string `json:"merge_commit_sha"`
	Merged string `json:"merged_at"`
	Base   struct {
		Ref string `json:"ref"`
	} `json:"base"`
}

type boundary struct {
	SHA string `json:"sha"`
	PR  int    `json:"pull_request,omitempty"`
}

type diagnosis struct {
	Status       string   `json:"status"`
	Base         string   `json:"baseline_sha"`
	Head         string   `json:"candidate_sha"`
	Signal       signal   `json:"signal,omitempty"`
	Good         string   `json:"last_good,omitempty"`
	Bad          string   `json:"first_bad,omitempty"`
	BoundaryPR   *int     `json:"boundary_pull_request,omitempty"`
	ConfirmedPR  *int     `json:"confirmed_pull_request,omitempty"`
	Adjacent     bool     `json:"adjacent_regression"`
	OtherSignals []signal `json:"other_initial_signals,omitempty"`
	Error        string   `json:"error,omitempty"`
}

func firstParentWindow(line []string, base, head string) ([]string, error) {
	first, last := slices.Index(line, head), slices.Index(line, base)
	if first < 0 || last <= first || last-first > maxWindow {
		return nil, fmt.Errorf("expected a window of 1 to %d first-parent transitions on main", maxWindow)
	}
	out := slices.Clone(line[first:last])
	slices.Reverse(out)
	return out, nil
}

func mainPR(p pullRequest) bool { return p.Base.Ref == mainBranch && p.Merged != "" }

func exactMatches(sha string, prs []pullRequest) []pullRequest {
	var exact []pullRequest
	for _, p := range prs {
		if mainPR(p) && p.Merge == sha {
			exact = append(exact, p)
		}
	}
	return exact
}

func rebaseInterior(index int, commits []string, positions map[string]int, associations map[string][]pullRequest) bool {
	var merged []pullRequest
	for _, p := range associations[commits[index]] {
		if mainPR(p) {
			merged = append(merged, p)
		}
	}
	if len(merged) != 1 {
		return false
	}
	p := merged[0]
	end := positions[p.Merge]
	if end <= index || len(exactMatches(p.Merge, associations[p.Merge])) != 1 {
		return false
	}
	for _, sha := range commits[index+1 : end+1] {
		if !slices.ContainsFunc(associations[sha], func(other pullRequest) bool {
			return mainPR(other) && other.Number == p.Number && other.Merge == p.Merge
		}) {
			return false
		}
	}
	return true
}

func prBoundaries(commits []string, associations map[string][]pullRequest) []boundary {
	var boundaries []boundary
	positions := make(map[string]int, len(commits))
	for i, sha := range commits {
		positions[sha] = i
	}
	for i, sha := range commits {
		exact := exactMatches(sha, associations[sha])
		switch {
		case len(exact) == 1:
			boundaries = append(boundaries, boundary{SHA: sha, PR: exact[0].Number})
		case len(exact) == 0 && rebaseInterior(i, commits, positions, associations):
			// A rebased PR is one boundary at its final first-parent commit.
		default:
			boundaries = append(boundaries, boundary{SHA: sha})
		}
	}
	return boundaries
}

func boundarySearch(base string, boundaries []boundary, bad func(string) (bool, error)) (string, boundary, error) {
	good, failing := -1, len(boundaries)-1
	for failing-good > 1 {
		middle := good + (failing-good)/bisectDivisor
		regressed, err := bad(boundaries[middle].SHA)
		if err != nil {
			return "", boundary{}, err
		}
		if regressed {
			failing = middle
		} else {
			good = middle
		}
	}
	if good != -1 {
		base = boundaries[good].SHA
	}
	return base, boundaries[failing], nil
}

func strength(r row) float64 {
	a, b := r.values()
	if *a == 0 {
		return math.Inf(1)
	}
	return *b / *a
}

func regressionSignals(rows []row) (signal, []signal) {
	var failures []row
	for _, r := range rows {
		if r.Regression {
			failures = append(failures, r)
		}
	}
	slices.SortFunc(failures, func(a, b row) int {
		if a.Hits != b.Hits {
			return b.Hits - a.Hits
		}
		if before, after := strings.HasPrefix(a.Metric, "scheduled"), strings.HasPrefix(b.Metric, "scheduled"); before != after {
			if before {
				return 1
			}
			return -1
		}
		if x, y := strength(a), strength(b); x != y {
			if x > y {
				return -1
			}
			return 1
		}
		x, y := a.signal(), b.signal()
		return slices.Compare(x[:], y[:])
	})
	var other []signal
	for _, r := range failures[1:] {
		other = append(other, r.signal())
	}
	return failures[0].signal(), other
}

func loadAssociations(ctx context.Context, repo string, commits []string) (map[string][]pullRequest, error) {
	if !repositoryName.MatchString(repo) {
		return nil, errors.New("expected an owner/repository name")
	}
	out := make(map[string][]pullRequest)
	for _, sha := range commits {
		payload, err := command(ctx, "", "gh", "api", fmt.Sprintf("repos/%s/commits/%s/pulls", repo, sha), "--paginate", "--slurp")
		if err != nil {
			return nil, err
		}
		var pages [][]pullRequest
		if err := json.Unmarshal([]byte(payload), &pages); err != nil {
			return nil, fmt.Errorf("decode PR associations: %w", err)
		}
		for _, page := range pages {
			out[sha] = append(out[sha], page...)
		}
	}
	return out, nil
}

type historyRunner struct {
	ctx      context.Context
	checkout string
	runner   runner
	cache    map[[2]string][]row
}

func (h historyRunner) evaluate(base, head string, confirm bool) ([]row, error) {
	key := [2]string{base, head}
	if seen, exists := h.cache[key]; exists && !confirm {
		return seen, nil
	}
	fmt.Printf("Measuring %.12s..%.12s\n", base, head)
	for _, sha := range key {
		if _, err := os.Stat(h.runner.server(sha)); err == nil {
			continue
		}
		if _, err := command(h.ctx, h.checkout, "git", "checkout", "--quiet", "--detach", sha); err != nil {
			return nil, err
		}
		if err := h.runner.buildServer(h.ctx, h.checkout, sha); err != nil {
			return nil, err
		}
	}
	rows, err := h.runner.compare(h.ctx, base, head, confirm)
	if err == nil {
		h.cache[key] = rows
	}
	return rows, err
}

// Diagnose uses the same probe for every candidate and attributes a measured
// regression only after reproducing the selected signal across adjacent PRs.
func Diagnose(ctx context.Context, cfg DiagnosisConfig) (int, error) {
	defer showElapsed(time.Now())
	if err := defaultRunPaths(&cfg.RunConfig); err != nil {
		return failedExit, err
	}
	if err := normalize(&cfg.Output, &cfg.Scratch, &cfg.Harness, &cfg.History); err != nil {
		return failedExit, err
	}
	p, err := selectProfile(GRPC, cfg.Seconds)
	if err != nil {
		return failedExit, err
	}
	if err := verifyCheckout(ctx, cfg.History, cfg.MainSHA); err != nil {
		return failedExit, err
	}
	line, err := command(ctx, cfg.History, "git", "rev-list", "--first-parent", cfg.MainSHA)
	if err != nil {
		return failedExit, err
	}
	commits, err := firstParentWindow(strings.Fields(line), cfg.BaseSHA, cfg.HeadSHA)
	if err != nil {
		return failedExit, err
	}
	if err := mkdir(cfg.Scratch); err != nil {
		return failedExit, err
	}
	r, err := newRunner(ctx, cfg.RunConfig, p)
	if err != nil {
		return failedExit, err
	}
	path := filepath.Join(cfg.Output, "diagnosis.json")
	d := diagnosis{Base: cfg.BaseSHA, Head: cfg.HeadSHA}
	exit, err := diagnoseHistory(ctx, cfg, r, commits, &d)
	if err != nil {
		d.Status, d.Error = unknown, err.Error()
	}
	return publishDiagnosis(path, d, exit, err)
}

func publishDiagnosis(path string, d diagnosis, exit int, err error) (int, error) {
	if writeErr := writeJSON(path, d); writeErr != nil {
		return failedExit, join(err, writeErr)
	}
	return exit, err
}

func diagnoseHistory(ctx context.Context, cfg DiagnosisConfig, r runner, commits []string, result *diagnosis) (int, error) {
	checkout := filepath.Join(cfg.Scratch, historicalSource)
	if _, err := command(ctx, "", "git", "clone", "--shared", "--quiet", "--no-checkout", cfg.History, checkout); err != nil {
		return failedExit, err
	}
	h := historyRunner{ctx: ctx, checkout: checkout, runner: r, cache: make(map[[2]string][]row)}
	initial, err := h.evaluate(cfg.BaseSHA, cfg.HeadSHA, false)
	if err != nil {
		return failedExit, err
	}
	if !regressions(initial) {
		result.Status = "NO_REGRESSION"
		return publish(fmt.Sprintf("No gRPC regression from `%s` to `%s`.\n\n%s",
			cfg.BaseSHA, cfg.HeadSHA, r.profile.table(initial)), false)
	}
	result.Signal, result.OtherSignals = regressionSignals(initial)
	associations, err := loadAssociations(ctx, cfg.Repository, commits)
	if err != nil {
		return failedExit, err
	}
	boundaries := prBoundaries(commits, associations)
	if err := writeJSON(filepath.Join(cfg.Output, "pr-boundaries.json"), boundaries); err != nil {
		return failedExit, err
	}
	return confirmBoundary(cfg, h, boundaries, result)
}

func confirmBoundary(cfg DiagnosisConfig, h historyRunner, boundaries []boundary, result *diagnosis) (int, error) {
	selected := func(rows []row) bool {
		return slices.ContainsFunc(rows, func(r row) bool { return r.Regression && r.signal() == result.Signal })
	}
	good, bad, err := boundarySearch(cfg.BaseSHA, boundaries, func(sha string) (bool, error) {
		rows, err := h.evaluate(cfg.BaseSHA, sha, false)
		return selected(rows), err
	})
	if err != nil {
		return failedExit, err
	}
	result.Good, result.Bad = good, bad.SHA
	if bad.PR > 0 {
		result.BoundaryPR = &bad.PR
	}
	_, alreadyMeasured := h.cache[[2]string{good, bad.SHA}]
	confirmation, err := h.evaluate(good, bad.SHA, alreadyMeasured)
	if err != nil {
		return failedExit, err
	}
	result.Adjacent = selected(confirmation)
	result.Status = unknown
	status := "The adjacent comparison did not reproduce the selected regression."
	if result.Adjacent {
		result.Status = "CONFIRMED_UNATTRIBUTED_COMMIT"
		status = "Reproduced the selected regression across an unattributed main commit."
		if bad.PR > 0 {
			result.Status, result.ConfirmedPR = "CONFIRMED_PR", &bad.PR
			status = fmt.Sprintf("Reproduced the selected regression across [PR #%d](https://github.com/%s/pull/%d).",
				bad.PR, cfg.Repository, bad.PR)
		}
	}
	return publish(fmt.Sprintf("### gRPC latency diagnosis\n\n%s\n\n- Signal `%s`\n- Previous boundary `%s`\n- First failing boundary `%s`\n- Other failing rows in the initial comparison %d\n",
		status, strings.Join(result.Signal[:], " / "), good, bad.SHA, len(result.OtherSignals)), true)
}
