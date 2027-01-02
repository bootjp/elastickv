package perfcheck

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func fixture(p profile, ns int64) []trial {
	trials := make([]trial, p.rounds)
	for i := range trials {
		t := make(trial)
		for _, phase := range p.phases {
			t[phase] = make(streams)
			for _, role := range p.roles {
				t[phase][role] = make(map[string][]sample)
				for _, op := range p.operations {
					stream := make([]sample, p.count)
					for i := range stream {
						stream[i] = sample{Sequence: &i, Wire: ns, Scheduled: ns, Bytes: 100, Outcome: "ok"}
					}
					t[phase][role][op] = stream
				}
			}
		}
		trials[i] = t
	}
	return trials
}

func TestExactPairedLatencyThresholds(t *testing.T) {
	cases := []struct {
		profile         string
		pairs           int
		base, candidate time.Duration
		want            bool
	}{
		{Legacy, 3, time.Millisecond, 10 * time.Millisecond, false},
		{Legacy, 4, time.Millisecond, 4 * time.Millisecond, true},
		{Legacy, 4, 1353 * time.Microsecond, 2353 * time.Microsecond, false},
		{Legacy, 4, 1353 * time.Microsecond, 2353*time.Microsecond + 1, true},
		{API, 1, 10 * time.Millisecond, 99 * time.Millisecond, false},
		{API, 3, 10 * time.Millisecond, 31 * time.Millisecond, false},
		{API, 4, 10 * time.Millisecond, 31 * time.Millisecond, true},
		{GRPC, 2, 40 * time.Millisecond, 60 * time.Millisecond, false},
		{GRPC, 2, 40 * time.Millisecond, 60*time.Millisecond + 1, true},
	}
	for _, test := range cases {
		t.Run(fmt.Sprintf("%s/%v/%v/%d", test.profile, test.base, test.candidate, test.pairs), func(t *testing.T) {
			p, err := selectProfile(test.profile, 0)
			require.NoError(t, err)
			base, head := fixture(p, test.base.Nanoseconds()), fixture(p, test.base.Nanoseconds())
			bad := fixture(p, test.candidate.Nanoseconds())
			copy(head[:test.pairs], bad)
			rows, err := p.compare(base, head)
			require.NoError(t, err)
			for _, r := range rows {
				if r.Metric == "p95" || r.Metric == "wire p99" {
					require.Equal(t, test.want, r.Regression, "%+v", r)
				}
			}
		})
	}
}

func TestLegacyAlsoRequiresTheMedianToBreach(t *testing.T) {
	p, err := selectProfile(Legacy, 0)
	require.NoError(t, err)
	base := fixture(p, time.Millisecond.Nanoseconds())
	head := fixture(p, (10 * time.Millisecond).Nanoseconds())
	base[0] = fixture(p, (11 * time.Millisecond).Nanoseconds())[0]
	base[1] = fixture(p, (9 * time.Millisecond).Nanoseconds())[0]
	base[2] = fixture(p, (9 * time.Millisecond).Nanoseconds())[0]
	head[0] = fixture(p, (20 * time.Millisecond).Nanoseconds())[0]
	head[1] = fixture(p, (20 * time.Millisecond).Nanoseconds())[0]
	head[2] = fixture(p, (8 * time.Millisecond).Nanoseconds())[0]
	rows, err := p.compare(base, head)
	require.NoError(t, err)
	for _, r := range rows {
		require.Equal(t, 4, r.Hits)
	}
	require.False(t, regressions(rows))
}

func TestAPIRequiresRepeatableTailRegression(t *testing.T) {
	p, err := selectProfile(API, 0)
	require.NoError(t, err)
	for _, test := range []struct {
		name  string
		pairs []int
		want  bool
	}{
		{name: "two noisy candidate rounds", pairs: []int{0, 1}},
		{name: "four hits concentrated in one build order", pairs: []int{0, 1, 2, 4}},
		{name: "four hits across both build orders", pairs: []int{0, 1, 2, 3}, want: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			base, head := fixture(p, 10_000_000), fixture(p, 10_000_000)
			for _, i := range test.pairs {
				for j := range p.count {
					s := &head[i][degraded][leader][putItem][j]
					s.Wire, s.Scheduled = 41_000_000, 41_000_000
				}
			}
			rows, err := p.compare(base, head)
			require.NoError(t, err)
			require.Equal(t, test.want, regressions(rows))
			require.NoError(t, p.verifyRows(rows))
			if test.name == "four hits concentrated in one build order" {
				for i, r := range rows {
					if r.Hits == 4 {
						rows[i].Regression = true
					}
				}
				require.ErrorContains(t, p.verifyRows(rows), "invalid comparison value")
			}
		})
	}
	require.Equal(t, 5, p.rounds)
	require.Equal(t, 600, p.count)
}

func TestAPIRanksScheduledTailIndependently(t *testing.T) {
	p, err := selectProfile(API, 0)
	require.NoError(t, err)
	for _, slow := range []int{6, 7} {
		base, head := fixture(p, 2_000_000), fixture(p, 2_000_000)
		for _, pair := range head[:p.hits] {
			for i := range slow {
				pair[healthy][follower][putItem][i].Scheduled = 50_000_000
			}
		}
		rows, err := p.compare(base, head)
		require.NoError(t, err)
		require.Len(t, rows, 48)
		for _, r := range rows {
			if slow == 7 && r.signal() == (signal{healthy, follower, putItem, "scheduled p99"}) {
				require.Equal(t, 50.0, *r.CandidateMS)
				require.Equal(t, []float64{2, 2, 2, 2, 2}, r.BaselineRoundsMS)
				require.Equal(t, []float64{50, 50, 50, 50, 2}, r.CandidateRoundsMS)
				require.Equal(t, p.hits, r.Hits)
				require.True(t, r.Regression)
			} else {
				require.Equal(t, 2.0, *r.CandidateMS)
				require.False(t, r.Regression)
			}
		}
	}
}

func TestAPIVerdictRequiresAllRoundPercentiles(t *testing.T) {
	p, err := selectProfile(API, 0)
	require.NoError(t, err)
	runs := fixture(p, 2_000_000)
	rows, err := p.compare(runs, runs)
	require.NoError(t, err)
	require.NoError(t, p.verifyRows(rows))
	rows[0].CandidateRoundsMS = rows[0].CandidateRoundsMS[1:]
	require.ErrorContains(t, p.verifyRows(rows), "invalid comparison value")
}

func TestGRPCNoncommitsAreSeparateFromSuccessfulLatency(t *testing.T) {
	p, err := selectProfile(GRPC, 0)
	require.NoError(t, err)
	base, head := fixture(p, 2_000_000), fixture(p, 2_000_000)
	for i := range 2 {
		for j := range 2 {
			s := &head[i][healthy][follower][put][j]
			s.Outcome, s.Bytes, s.Wire = noncommit, 0, 100_000
		}
	}
	rows, err := p.compare(base, head)
	require.NoError(t, err)
	nBad := 0
	for _, r := range rows {
		if r.Regression {
			require.Equal(t, signal{healthy, follower, put, rejectMetric}, r.signal())
			nBad++
		}
	}
	require.Equal(t, 1, nBad)
}

func TestGRPCTotalPutRejectionIsDiagnosable(t *testing.T) {
	p, err := selectProfile(GRPC, 0)
	require.NoError(t, err)
	base, head := fixture(p, 2_000_000), fixture(p, 2_000_000)
	for i, pair := range head {
		stream := pair[healthy][follower][put]
		for j := range stream {
			stream[j].Outcome, stream[j].Bytes = noncommit, 0
		}
		if i == 0 {
			_, err := p.compare(base, head)
			require.ErrorContains(t, err, "without a confirmed noncommit regression")
		}
	}
	rows, err := p.compare(base, head)
	require.NoError(t, err)
	require.Len(t, rows, 100)
	selected, other := regressionSignals(rows)
	require.Equal(t, signal{healthy, follower, put, rejectMetric}, selected)
	require.Empty(t, other)
	for _, r := range rows {
		if r.signal() == selected {
			require.Equal(t, []float64{100, 100, 100}, r.CandidateRounds)
			require.Equal(t, p.rounds, r.Hits)
		}
	}

	root := t.TempDir()
	m := runMetadata{Profile: GRPC}
	require.NoError(t, writeJSON(filepath.Join(root, "run.json"), m))
	report := p.table(rows)
	require.Contains(t, report, "| healthy | follower | Put | wire p95 | 2.000 ms | — | — | unavailable |")
	require.NoError(t, writeVerdict(root, report, rows, verdict{Result: regression}))
	verified, err := verifyResult(root, m, p, regressionExit)
	require.NoError(t, err)
	zero := 0.0
	for i, r := range verified {
		if r.signal() == (signal{healthy, follower, put, "wire p95"}) {
			require.NotNil(t, r.BaselineMS)
			require.Nil(t, r.CandidateMS)
			verified[i].CandidateMS = &zero
		}
	}
	require.ErrorContains(t, p.verifyRows(verified), "invalid comparison value")
	for i, r := range rows {
		if r.signal() == selected {
			rows[i].CandidateRounds = []float64{99, 99, 99}
		}
	}
	require.ErrorContains(t, p.verifyRows(rows), "invalid comparison value")
}

func TestGRPCLatencyRequiresNoBreachesInTheOppositeDirection(t *testing.T) {
	p, err := selectProfile(GRPC, 0)
	require.NoError(t, err)
	for _, tc := range []struct {
		name         string
		lastBaseline int64
		regression   bool
	}{
		{name: "opposite direction stall", lastBaseline: 300_000_000},
		{name: "two candidate breaches and one neutral pair", lastBaseline: 15_000_000, regression: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base, head := fixture(p, 15_000_000), fixture(p, 15_000_000)
			for i, candidateNS := range []int64{145_000_000, 61_000_000} {
				for j := range p.count {
					s := &head[i][degraded][leader][put][j]
					s.Wire, s.Scheduled = candidateNS, candidateNS
				}
			}
			for j := range p.count {
				s := &base[2][degraded][leader][put][j]
				s.Wire, s.Scheduled = tc.lastBaseline, tc.lastBaseline
			}
			rows, err := p.compare(base, head)
			require.NoError(t, err)
			require.Equal(t, tc.regression, regressions(rows))
			require.NoError(t, p.verifyRows(rows))
			for i, r := range rows {
				if r.signal() == (signal{degraded, leader, put, "wire p99"}) {
					require.Equal(t, 2, r.Hits)
					require.Len(t, r.BaselineRoundsMS, p.rounds)
					rows[i].Regression = !r.Regression
				}
			}
			require.ErrorContains(t, p.verifyRows(rows), "invalid comparison value")
		})
	}
}

func TestGRPCComparesNoncommitsAboveBaselineWarning(t *testing.T) {
	p, err := selectProfile(GRPC, 0)
	require.NoError(t, err)
	for _, tc := range []struct {
		name       string
		counts     [3]int
		regression bool
	}{
		{name: "identical outcomes", counts: [3]int{5, 8, 4}},
		{name: "recorded candidate improvement", counts: [3]int{3, 1, 0}},
		{name: "repeatable degradation", counts: [3]int{8, 13, 7}, regression: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base, head := fixture(p, 2_000_000), fixture(p, 2_000_000)
			for i, baselineCount := range [3]int{5, 8, 4} {
				for j := range baselineCount {
					s := &base[i][healthy][follower][put][j]
					s.Outcome, s.Bytes = noncommit, 0
				}
				for j := range tc.counts[i] {
					s := &head[i][healthy][follower][put][j]
					s.Outcome, s.Bytes = noncommit, 0
				}
			}
			rows, err := p.compare(base, head)
			require.NoError(t, err)
			require.NoError(t, p.verifyRows(rows))
			require.Equal(t, tc.regression, regressions(rows))
			for _, r := range rows {
				if r.signal() == (signal{healthy, follower, put, rejectMetric}) {
					require.Equal(t, []float64{5.0 / 3, 8.0 / 3, 4.0 / 3}, r.BaselineRounds)
					require.Equal(t, tc.regression, r.Regression)
				}
			}
			require.Contains(t, p.table(rows), "healthy follower Put: baseline noncommit exceeded 1%")
		})
	}
}

func TestGRPCRejectsBaselineWithoutSuccessfulPut(t *testing.T) {
	p, err := selectProfile(GRPC, 0)
	require.NoError(t, err)
	base, head := fixture(p, 2_000_000), fixture(p, 2_000_000)
	stream := base[0][healthy][follower][put]
	for i := range stream {
		stream[i].Outcome, stream[i].Bytes = noncommit, 0
	}
	_, err = p.compare(base, head)
	require.ErrorContains(t, err, "healthy follower Put: no successful samples")
}

func TestGRPCNoncommitThresholdUsesExactCounts(t *testing.T) {
	p, err := selectProfile(GRPC, 48)
	require.NoError(t, err)
	require.Equal(t, 600, p.count)
	for _, headCount := range []int{7, 8} {
		base, head := fixture(p, 2_000_000), fixture(p, 2_000_000)
		for i := range p.rounds {
			for j := range 5 {
				s := &base[i][healthy][leader][put][j]
				s.Outcome, s.Bytes = noncommit, 0
			}
			for j := range headCount {
				s := &head[i][healthy][leader][put][j]
				s.Outcome, s.Bytes = noncommit, 0
			}
		}
		rows, err := p.compare(base, head)
		require.NoError(t, err)
		var matching []row
		for _, r := range rows {
			if r.signal() == (signal{healthy, leader, put, rejectMetric}) {
				matching = append(matching, r)
			}
		}
		require.Len(t, matching, 1)
		require.Equal(t, headCount == 8, matching[0].Regression)
		if headCount == 8 {
			require.Equal(t, 3, matching[0].Hits)
		}
	}
}

func TestPhaseRejectsMissingAndInvalidMeasurements(t *testing.T) {
	p, err := selectProfile(GRPC, 0)
	require.NoError(t, err)
	stream := func() streams { return fixture(p, 1_000_000)[0][healthy] }
	missing := stream()
	delete(missing[leader], "Scan")
	require.ErrorContains(t, p.validatePhase(missing), "unexpected APIs")
	partial := stream()
	partial[leader][put] = partial[leader][put][:299]
	require.ErrorContains(t, p.validatePhase(partial), "299/300")
	invalid := stream()
	invalid[leader][put][0].Sequence = nil
	require.ErrorContains(t, p.validatePhase(invalid), "invalid sample")
	rejected := stream()
	r := &rejected[leader]["RawPut"][0]
	r.Outcome, r.Bytes = noncommit, 0
	require.ErrorContains(t, p.validatePhase(rejected), "invalid sample")
}
