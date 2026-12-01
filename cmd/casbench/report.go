package main

import (
	"fmt"
	"slices"
)

type pairedInterval struct {
	Median float64 `json:"median"`
	Lower  float64 `json:"second_order"`
	Upper  float64 `json:"ninth_order"`
}
type campaignReport struct {
	DecisionEligible bool           `json:"decision_eligible"`
	Passed           bool           `json:"passed"`
	Reasons          []string       `json:"reasons"`
	P99              pairedInterval `json:"paired_p99_ratio"`
	Goodput          pairedInterval `json:"paired_goodput_ratio"`
	Summaries        []trialSummary `json:"summaries"`
}

func interval(ratios []float64) pairedInterval {
	if len(ratios) != decisionPairs {
		return pairedInterval{}
	}
	slices.Sort(ratios)
	return pairedInterval{Median: (ratios[4] + ratios[5]) / bisectionDivisor, Lower: ratios[1], Upper: ratios[8]}
}

func (c *campaign) report() campaignReport {
	r := campaignReport{DecisionEligible: c.config.Duration >= decisionDuration && c.config.Warmup >= decisionWarmup && c.config.Pairs == decisionPairs && c.config.Rate == 0, Summaries: c.summaries}
	var latency, throughput []float64
	for pair := 0; pair < c.config.Pairs; pair++ {
		control, candidate := c.pairSummaries(pair)
		p99, goodput := r.addPair(control, candidate)
		latency, throughput = append(latency, p99), append(throughput, goodput)
	}
	r.P99, r.Goodput = interval(latency), interval(throughput)
	limit := 0.90
	if c.config.Cell == cellHot {
		limit = 1.05
	}
	if r.P99.Upper > limit {
		r.Reasons = append(r.Reasons, "upper paired p99 ratio exceeds decision threshold")
	}
	if r.Goodput.Lower < goodputLowerLimit {
		r.Reasons = append(r.Reasons, "lower paired goodput ratio below threshold")
	}
	if !r.DecisionEligible {
		r.Reasons = append(r.Reasons, "diagnostic parameters; not an adoption decision")
	}
	r.Passed = r.DecisionEligible && len(r.Reasons) == 0
	return r
}

const minimumP99Samples = 1000

func (r *campaignReport) addPair(control, candidate trialSummary) (float64, float64) {
	if control.SuccessP99NS == 0 || candidate.SuccessP99NS == 0 || control.SuccessRate == 0 {
		r.Reasons = append(r.Reasons, "missing paired successes")
		return 0, 0
	}
	for _, arm := range []trialSummary{control, candidate} {
		if arm.Success < minimumP99Samples || !arm.onTime() {
			r.Reasons = append(r.Reasons, arm.Spec.Name+": sample/outcome gate failed")
		}
	}
	return float64(candidate.SuccessP99NS) / float64(control.SuccessP99NS), candidate.SuccessRate / control.SuccessRate
}

func (c *campaign) pairSummaries(pair int) (trialSummary, trialSummary) {
	var control, candidate trialSummary
	for _, s := range c.summaries {
		if s.Spec.Name == fmt.Sprintf("pair-%02d-fresh", pair) {
			control = s
		}
		if s.Spec.Name == fmt.Sprintf("pair-%02d-cas", pair) {
			candidate = s
		}
	}
	return control, candidate
}
