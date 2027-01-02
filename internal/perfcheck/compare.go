// Package perfcheck runs isolated, paired comparisons of ElasticKV builds.
package perfcheck

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

const (
	Legacy = "standalone"
	API    = "api"
	GRPC   = "grpc"
	WAL    = "wal"

	healthy  = "healthy"
	degraded = "one_follower_down"
	leader   = "leader"
	follower = "follower"
	putItem  = "PutItem"
	getItem  = "GetItem"
	setOp    = "SET"
	getOp    = "GET"
	members  = "SMEMBERS"
	put      = "Put"

	clusterRounds  = 3
	clusterCount   = 300
	clusterHits    = 2
	clusterRatio   = 150
	apiRounds      = 5
	apiCount       = 600
	apiHits        = 4
	apiInterval    = 40 * time.Millisecond
	grpcInterval   = 80 * time.Millisecond
	legacyRounds   = 5
	legacyCount    = 500
	legacyHits     = 4
	legacyRatio    = 135
	percent        = 100
	rejectMetric   = "proven noncommit rate"
	rejectFloor    = 0.5
	rejectWarning  = 1
	noncommit      = "proven_noncommit"
	failedExit     = 2
	regressionExit = 1
)

var (
	clusterPhases = []string{healthy, degraded}
	roles         = []string{leader, follower}
	apiOps        = []string{putItem, getItem, members}
	grpcOps       = []string{"RawGet", "RawPut", "RawScanAt", "Get", put, "Scan"}
	legacyPhases  = []string{"fresh", "populated"}
	legacyOps     = []string{getOp, setOp, getItem, putItem}
)

type percentile struct {
	rank  int
	floor float64
}

type profile struct {
	name, workload string
	operations     []string
	phases, roles  []string
	count, rounds  int
	interval       time.Duration
	percentiles    []percentile
	ratio          int64
	hits           int
	medianRequired bool
}

func selectProfile(name string, seconds int) (profile, error) {
	cluster := profile{name: name, phases: clusterPhases, roles: roles, count: clusterCount,
		rounds: clusterRounds, hits: clusterHits, ratio: clusterRatio,
		percentiles: []percentile{{95, 10}, {99, 20}}}
	switch name {
	case Legacy:
		return profile{name: name, operations: legacyOps, phases: legacyPhases, roles: []string{""},
			count: legacyCount, rounds: legacyRounds, hits: legacyHits, ratio: legacyRatio,
			percentiles: []percentile{{50, 1}, {95, 1}, {99, 3}}, medianRequired: true}, nil
	case API:
		cluster.operations, cluster.interval = apiOps, apiInterval
		cluster.rounds, cluster.count, cluster.hits = apiRounds, apiCount, apiHits
	case GRPC:
		cluster.operations, cluster.interval = grpcOps, grpcInterval
		cluster.workload = "mixed-read-raw-put-separate-transactional-put-and-proven-noncommit"
	default:
		return profile{}, fmt.Errorf("unknown profile %q", name)
	}
	if seconds != 0 {
		if seconds < 12 || seconds > 120 {
			return profile{}, errors.New("phase duration must be between 12 and 120 seconds")
		}
		cluster.count = int((time.Duration(seconds) * time.Second) / cluster.interval)
		if cluster.count < clusterCount {
			return profile{}, fmt.Errorf("phase duration must provide at least %d samples per stream", clusterCount)
		}
	}
	return cluster, nil
}

type sample struct {
	Sequence  *int    `json:"sequence,omitempty"`
	Wire      int64   `json:"wire_ns"`
	Scheduled int64   `json:"scheduled_ns"`
	Bytes     int     `json:"response_bytes,omitempty"`
	Outcome   string  `json:"outcome,omitempty"`
	Error     *string `json:"error"`
}

type streams map[string]map[string][]sample
type trial map[string]streams

type signal [4]string

type row struct {
	Phase             string    `json:"phase"`
	Role              string    `json:"role"`
	Operation         string    `json:"operation"`
	Metric            string    `json:"metric"`
	BaselineMS        *float64  `json:"baseline_ms,omitempty"`
	CandidateMS       *float64  `json:"candidate_ms,omitempty"`
	BaselineRoundsMS  []float64 `json:"baseline_rounds_ms,omitempty"`
	CandidateRoundsMS []float64 `json:"candidate_rounds_ms,omitempty"`
	BaselinePercent   *float64  `json:"baseline_percent,omitempty"`
	CandidatePercent  *float64  `json:"candidate_percent,omitempty"`
	BaselineRounds    []float64 `json:"baseline_rounds_percent,omitempty"`
	CandidateRounds   []float64 `json:"candidate_rounds_percent,omitempty"`
	Hits              int       `json:"breached_pairs"`
	Regression        bool      `json:"regression"`
}

func (r row) signal() signal {
	return signal{r.Phase, r.Role, r.Operation, r.Metric}
}

func (r row) values() (*float64, *float64) {
	if r.Metric == rejectMetric {
		return r.BaselinePercent, r.CandidatePercent
	}
	return r.BaselineMS, r.CandidateMS
}

func validRPC(op string, i int, s sample) bool {
	if s.Sequence == nil || *s.Sequence != i {
		return false
	}
	return (s.Outcome == "ok" && s.Bytes > 0) || (op == put && s.Outcome == noncommit && s.Bytes == 0)
}

func (p profile) validatePhase(s streams) error {
	if len(s) != len(p.roles) {
		return errors.New("missing or unexpected endpoint roles")
	}
	for _, role := range p.roles {
		if len(s[role]) != len(p.operations) {
			return fmt.Errorf("%s: missing or unexpected APIs", role)
		}
		for _, op := range p.operations {
			if err := p.validateStream(op, s[role][op]); err != nil {
				return fmt.Errorf("%s %s: %w", role, op, err)
			}
		}
	}
	return nil
}

func (p profile) validateStream(op string, samples []sample) error {
	for i, v := range samples {
		if v.Error != nil {
			return fmt.Errorf("sample %d: %s", i, *v.Error)
		}
		if v.Wire <= 0 || v.Scheduled < v.Wire || (p.name == GRPC && !validRPC(op, i, v)) {
			return fmt.Errorf("invalid sample %d", i)
		}
	}
	if len(samples) != p.count {
		return fmt.Errorf("incomplete samples (%d/%d)", len(samples), p.count)
	}
	return nil
}

func (p profile) validateTrials(trials []trial) error {
	if len(trials) != p.rounds {
		return errors.New("missing paired runs")
	}
	for i, t := range trials {
		if len(t) != len(p.phases) {
			return fmt.Errorf("pair %d: unexpected phases", i+1)
		}
		for _, phase := range p.phases {
			if err := p.validatePhase(t[phase]); err != nil {
				return fmt.Errorf("pair %d %s: %w", i+1, phase, err)
			}
		}
	}
	return nil
}

func ranked(t []trial, phase, role, op string, scheduled bool) ([][]int64, error) {
	result := make([][]int64, 0, len(t))
	for _, run := range t {
		var times []int64
		for _, s := range run[phase][role][op] {
			if s.Outcome == noncommit {
				continue
			}
			n := s.Wire
			if scheduled {
				n = s.Scheduled
			}
			times = append(times, n)
		}
		if len(times) == 0 {
			return nil, fmt.Errorf("%s %s %s: no successful samples", phase, role, op)
		}
		slices.Sort(times)
		result = append(result, times)
	}
	return result, nil
}

func atPercentile(runs [][]int64, rank int) []int64 {
	values := make([]int64, 0, len(runs))
	for _, times := range runs {
		i := (len(times)*rank + percent - 1) / percent
		values = append(values, times[i-1])
	}
	return values
}

func median[T ~float64 | ~int64](values []T) T {
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	return sorted[len(sorted)/2]
}

func paired[T ~float64 | ~int64](before, after []T, exceeds func(T, T) bool) int {
	hits := 0
	for i, old := range before {
		if exceeds(old, after[i]) {
			hits++
		}
	}
	return hits
}

func (p profile) latencyRows(base, head []trial, phase, role, op string, scheduled bool) ([]row, error) {
	before, err := ranked(base, phase, role, op, scheduled)
	if err != nil {
		return nil, err
	}
	after, err := ranked(head, phase, role, op, scheduled)
	if err != nil {
		return nil, err
	}
	prefix := "wire "
	if scheduled {
		prefix = "scheduled "
	} else if p.name == Legacy {
		prefix = ""
	}
	var rows []row
	for _, point := range p.percentiles {
		a := atPercentile(before, point.rank)
		x := float64(median(a)) / float64(time.Millisecond)
		r := row{Phase: phase, Role: role, Operation: op,
			Metric: fmt.Sprintf("%sp%d", prefix, point.rank), BaselineMS: &x}
		if len(after) != 0 {
			p.compareLatency(&r, a, atPercentile(after, point.rank), point.floor)
		}
		rows = append(rows, r)
	}
	return rows, nil
}

func (p profile) compareLatency(r *row, base, candidate []int64, floor float64) {
	y := float64(median(candidate)) / float64(time.Millisecond)
	r.CandidateMS = &y
	if p.name == API || p.name == GRPC {
		r.BaselineRoundsMS, r.CandidateRoundsMS = milliseconds(base), milliseconds(candidate)
	}
	r.Hits, r.Regression = p.latencyOutcome(base, candidate, floor)
}

func (p profile) latencyOutcome(base, candidate []int64, floor float64) (int, bool) {
	if p.name == API {
		return p.apiLatencyOutcome(base, candidate, floor)
	}
	exceeds := func(x, y int64) bool {
		return p.latencyExceeded(x, y, floor)
	}
	hits := paired(base, candidate, exceeds)
	if p.name == GRPC {
		return hits, hits >= p.hits && paired(candidate, base, exceeds) == 0
	}
	return hits, hits >= p.hits && (!p.medianRequired || exceeds(median(base), median(candidate)))
}

func (p profile) latencyExceeded(base, candidate int64, floor float64) bool {
	return percent*candidate > base*p.ratio && candidate-base > int64(floor*float64(time.Millisecond))
}

func (p profile) apiLatencyOutcome(base, candidate []int64, floor float64) (int, bool) {
	const minimumPerOrder = apiHits / 2
	var baselineFirst, candidateFirst int
	for i, old := range base {
		if p.latencyExceeded(old, candidate[i], floor) {
			if trialOrder(i)[0] == baseline {
				baselineFirst++
			} else {
				candidateFirst++
			}
		}
	}
	return baselineFirst + candidateFirst, baselineFirst >= minimumPerOrder && candidateFirst >= minimumPerOrder
}

func milliseconds(timings []int64) []float64 {
	ms := make([]float64, len(timings))
	for i, ns := range timings {
		ms[i] = float64(ns) / float64(time.Millisecond)
	}
	return ms
}

func rejectionCounts(runs []trial, phase, role string) []int64 {
	result := make([]int64, 0, len(runs))
	for _, run := range runs {
		stream := run[phase][role][put]
		var count int64
		for _, s := range stream {
			if s.Outcome == noncommit {
				count++
			}
		}
		result = append(result, count)
	}
	return result
}

func displayRejectionRates(counts []int64, total int64) []float64 {
	rates := make([]float64, len(counts))
	for i, n := range counts {
		rates[i] = percent * float64(n) / float64(total)
	}
	return rates
}

func (p profile) rejectionRow(base, head []trial, phase, role string) row {
	a, b := rejectionCounts(base, phase, role), rejectionCounts(head, phase, role)
	total := int64(p.count)
	hits := paired(a, b, func(x, y int64) bool {
		// The validated streams have the same denominator. One half of a
		// percentage point is one request per 200 scheduled requests.
		return percent*y > x*p.ratio && 2*percent*(y-x) >= total
	})
	baseRates, headRates := displayRejectionRates(a, total), displayRejectionRates(b, total)
	x, y := median(baseRates), median(headRates)
	return row{Phase: phase, Role: role, Operation: put, Metric: rejectMetric,
		BaselinePercent: &x, CandidatePercent: &y, BaselineRounds: baseRates,
		CandidateRounds: headRates, Hits: hits, Regression: hits >= p.hits}
}

func (p profile) roleRows(base, head []trial, phase, role string) ([]row, error) {
	if p.name != GRPC {
		return p.roleLatencies(base, head, phase, role, false)
	}
	outcome := p.rejectionRow(base, head, phase, role)
	putLatencyUnavailable := slices.Contains(outcome.CandidateRounds, percent)
	if putLatencyUnavailable && !outcome.Regression {
		return nil, fmt.Errorf("%s %s Put: no successful samples in a candidate round without a confirmed noncommit regression", phase, role)
	}
	rows, err := p.roleLatencies(base, head, phase, role, putLatencyUnavailable)
	if err != nil {
		return nil, err
	}
	return append(rows, outcome), nil
}

func (p profile) roleLatencies(base, head []trial, phase, role string, putLatencyUnavailable bool) ([]row, error) {
	var all []row
	for _, op := range p.operations {
		latencyHead := head
		if op == put && putLatencyUnavailable {
			// A missing round prevents a paired latency comparison. Keep the
			// baseline summary and use the noncommit regression as the signal.
			latencyHead = nil
		}
		for _, scheduled := range []bool{false, true} {
			if scheduled && p.name == Legacy {
				break
			}
			rows, err := p.latencyRows(base, latencyHead, phase, role, op, scheduled)
			if err != nil {
				return nil, err
			}
			all = append(all, rows...)
		}
	}
	return all, nil
}

func (p profile) compare(base, head []trial) ([]row, error) {
	if err := p.validateTrials(base); err != nil {
		return nil, fmt.Errorf("baseline: %w", err)
	}
	if err := p.validateTrials(head); err != nil {
		return nil, fmt.Errorf("candidate: %w", err)
	}
	var all []row
	for _, phase := range p.phases {
		for _, role := range p.roles {
			rows, err := p.roleRows(base, head, phase, role)
			if err != nil {
				return nil, err
			}
			all = append(all, rows...)
		}
	}
	return all, nil
}

func regressions(rows []row) bool {
	return slices.ContainsFunc(rows, func(r row) bool { return r.Regression })
}

func (p profile) table(rows []row) string {
	var output strings.Builder
	if p.name == API {
		fmt.Fprintf(&output, "%d paired rounds, %d samples per operation and endpoint per phase. A regression must exceed the ratio and absolute floor in at least %d pairs. The reported latency is the median of each side's round percentiles.\n\n", p.rounds, p.count, p.hits)
	}
	if p.name == GRPC {
		fmt.Fprintf(&output, "A latency regression requires at least %d candidate breaches and no baseline breach in the opposite direction.\n\n", p.hits)
	}
	writeBaselineNoncommitWarnings(&output, rows)
	output.WriteString("| Phase | Endpoint | API | Metric | Base | Candidate | Breached pairs | Result |\n")
	output.WriteString("|---|---|---|---|---:|---:|---:|---|\n")
	for _, r := range rows {
		x, y := r.values()
		unit, result := "ms", "ok"
		if r.Metric == rejectMetric {
			unit = "%"
		}
		if r.Regression {
			result = "REGRESSION"
		}
		candidate, pairs := "—", "—"
		if y != nil {
			candidate = fmt.Sprintf("%.3f %s", *y, unit)
			pairs = fmt.Sprintf("%d/%d", r.Hits, p.rounds)
		} else {
			result = "unavailable"
		}
		fmt.Fprintf(&output, "| %s | %s | %s | %s | %.3f %s | %s | %s | %s |\n",
			r.Phase, r.Role, r.Operation, r.Metric, *x, unit, candidate, pairs, result)
	}
	return output.String()
}

func writeBaselineNoncommitWarnings(output *strings.Builder, rows []row) {
	for _, r := range rows {
		if r.Metric != rejectMetric || len(r.BaselineRounds) == 0 {
			continue
		}
		if peak := slices.Max(r.BaselineRounds); peak > rejectWarning {
			fmt.Fprintf(output, "%s %s Put: baseline noncommit exceeded %d%% (max %.3f%%). The verdict uses paired changes.\n\n",
				r.Phase, r.Role, rejectWarning, peak)
		}
	}
}
