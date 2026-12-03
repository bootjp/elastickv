package main

const (
	armFresh               = "fresh"
	armCAS                 = "cas"
	cellPrimary            = "primary"
	cellHot                = "hot"
	outcomeExpired         = "expired"
	outcomeSuccess         = "success"
	outcomeMismatch        = "mismatch"
	outcomeUnknown         = "unknown"
	outcomeUnsent          = "unsent"
	outcomeRejected        = "rejected"
	outcomeExhausted       = "exhausted"
	outcomeRefreshError    = "refresh_error"
	percentageDenominator  = 100
	p99Percentile          = 99
	p95Percentile          = 95
	p50Percentile          = 50
	decisionOfferedPercent = 80
	goodputLowerLimit      = 0.95
	calibrationTolerance   = 0.05
	maximumMissFraction    = 0.01
	bisectionDivisor       = 2
)
