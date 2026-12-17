package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	pb "github.com/bootjp/elastickv/proto"
)

const trialWorkers = 8
const primaryKeys = 65536
const trialValueBytes = 1024
const operationDeadline = time.Second
const maxAttempts = 4
const traceSeed = uint64(1535)

type arrival struct {
	Run         string `json:"run"`
	Seed        uint64 `json:"seed"`
	ID          int    `json:"id"`
	Key         int    `json:"key"`
	ScheduledNS int64  `json:"scheduled_ns"`
}

type attemptRecord struct {
	Expected uint64 `json:"expected,string"`
	New      uint64 `json:"new,string,omitempty"`
	SentNS   int64  `json:"sent_ns"`
	EndNS    int64  `json:"end_ns"`
	Result   string `json:"result"`
	Code     string `json:"grpc_code,omitempty"`
}

type eventRecord struct {
	arrival
	Worker   int             `json:"worker"`
	EndNS    int64           `json:"end_ns"`
	Outcome  string          `json:"outcome"`
	Reads    int             `json:"refresh_reads"`
	Attempts []attemptRecord `json:"attempts"`
}

type trialSpec struct {
	Name     string        `json:"name"`
	Arm      string        `json:"arm"`
	Cell     string        `json:"cell"`
	Rate     int           `json:"rate"`
	Duration time.Duration `json:"duration_ns"`
	Seed     uint64        `json:"seed"`
}

type trialSummary struct {
	Spec             trialSpec      `json:"spec"`
	Scheduled        int            `json:"scheduled"`
	Outcomes         map[string]int `json:"outcomes"`
	Unknown          int            `json:"unknown"`
	Missed           int            `json:"deadline_misses"`
	Unsent           int            `json:"unsent"`
	Success          int            `json:"success"`
	OnTimeSuccess    int            `json:"on_time_success"`
	OnTimeDefinitive int            `json:"on_time_definitive"`
	Timeouts         int            `json:"write_timeouts"`
	Attempts         int            `json:"attempts"`
	Reads            int            `json:"refresh_reads"`
	SuccessP99NS     int64          `json:"success_p99_ns"`
	SuccessP50NS     int64          `json:"success_p50_ns"`
	SuccessP95NS     int64          `json:"success_p95_ns"`
	AllP99NS         int64          `json:"all_outcome_p99_ns"`
	AllP50NS         int64          `json:"all_outcome_p50_ns"`
	AllP95NS         int64          `json:"all_outcome_p95_ns"`
	SuccessRate      float64        `json:"success_per_s"`
	ElapsedNS        int64          `json:"elapsed_ns"`
	ClientCalls      map[string]int `json:"client_calls"`
}

type trialCall func(context.Context, arrival, int, time.Time) eventRecord

// Keep trace and attempt history bounded without silently reducing load.
const maximumArrivals = 1 << 20

func (s trialSpec) arrivals() int64 {
	return int64(s.Rate) * int64(s.Duration) / int64(time.Second)
}

func makeTrace(spec trialSpec) []arrival {
	count := int(spec.arrivals())
	trace := make([]arrival, count)
	rng := deterministicStream{seed: spec.Seed}
	run := strings.ReplaceAll(spec.Name, "-"+spec.Arm, "")
	for i := range trace {
		key := 0
		if spec.Cell == cellPrimary {
			key = (i%trialWorkers)*(primaryKeys/trialWorkers) + int(rng.bounded(primaryKeys/trialWorkers))
		}
		trace[i] = arrival{Run: run, Seed: spec.Seed, ID: i, Key: key, ScheduledNS: int64(i) * int64(time.Second) / int64(spec.Rate)}
	}
	return trace
}

type deterministicStream struct{ seed, counter uint64 }

// SHA-256 with rejection sampling supplies reproducible uniform draws, not
// credentials. Arrival generation is outside all measurement windows.
func (s *deterministicStream) bounded(bound uint32) uint32 {
	if bound == 0 {
		return 0
	}
	var input [16]byte
	for {
		binary.LittleEndian.PutUint64(input[:8], s.seed)
		binary.LittleEndian.PutUint64(input[8:], s.counter)
		s.counter++
		digest := sha256.Sum256(input[:])
		value := binary.LittleEndian.Uint32(digest[:4])
		if value >= -bound%bound {
			return value % bound
		}
	}
}

func waitUntil(ctx context.Context, target time.Time) bool {
	delay := time.Until(target)
	if delay <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// Every scheduled arrival is retained, including queue overflow and work that
// expires before a worker can send it. Deadlines start at scheduled arrival.
func executeTrial(ctx context.Context, spec trialSpec, call trialCall) ([]eventRecord, time.Duration) {
	trace := makeTrace(spec)
	queues := make([]chan arrival, trialWorkers)
	completed := make([][]eventRecord, trialWorkers)
	unsent := make([]eventRecord, 0)
	start := time.Now().Add(time.Second)
	var workers sync.WaitGroup
	for worker := range queues {
		queues[worker] = make(chan arrival, max(1, spec.Rate/trialWorkers+1))
		workers.Go(func() {
			for item := range queues[worker] {
				completed[worker] = append(completed[worker], call(ctx, item, worker, start))
			}
		})
	}
	for _, item := range trace {
		if !waitUntil(ctx, start.Add(time.Duration(item.ScheduledNS))) {
			unsent = append(unsent, eventRecord{arrival: item, Outcome: outcomeUnsent, EndNS: time.Since(start).Nanoseconds()})
			continue
		}
		select {
		case queues[item.ID%trialWorkers] <- item:
		default:
			unsent = append(unsent, eventRecord{arrival: item, Outcome: outcomeUnsent, EndNS: time.Since(start).Nanoseconds()})
		}
	}
	for _, queue := range queues {
		close(queue)
	}
	workers.Wait()
	_ = waitUntil(ctx, start.Add(spec.Duration))
	elapsed := time.Since(start)
	for _, events := range completed {
		unsent = append(unsent, events...)
	}
	slices.SortFunc(unsent, func(a, b eventRecord) int { return a.ID - b.ID })
	return unsent, elapsed
}

func summarize(spec trialSpec, records []eventRecord, elapsed time.Duration) trialSummary {
	s := trialSummary{Spec: spec, Scheduled: len(records), Outcomes: make(map[string]int), ElapsedNS: int64(elapsed)}
	var success, all []int64
	for _, record := range records {
		latency := max(0, record.EndNS-record.ScheduledNS)
		all = append(all, latency)
		s.Outcomes[record.Outcome]++
		s.Attempts += len(record.Attempts)
		s.Reads += record.Reads
		s.OnTimeDefinitive += definitiveOnTimeOutcomeCount(record.Outcome, latency)
		if record.Outcome == outcomeSuccess {
			success = append(success, latency)
			s.Success++
			if latency <= int64(operationDeadline) {
				s.OnTimeSuccess++
			}
		}
		if record.Outcome == outcomeUnknown {
			s.Unknown++
		}
		for _, step := range record.Attempts {
			if step.Code == "DeadlineExceeded" {
				s.Timeouts++
			}
		}
		if record.Outcome == outcomeUnsent {
			s.Unsent++
		} else if latency > int64(operationDeadline) || record.Outcome == outcomeExpired {
			s.Missed++
		}
	}
	slices.Sort(success)
	slices.Sort(all)
	s.SuccessP99NS, s.AllP99NS = quantile(success, p99Percentile), quantile(all, p99Percentile)
	s.SuccessP50NS, s.AllP50NS = quantile(success, p50Percentile), quantile(all, p50Percentile)
	s.SuccessP95NS, s.AllP95NS = quantile(success, p95Percentile), quantile(all, p95Percentile)
	s.SuccessRate = float64(s.Success) / spec.Duration.Seconds()
	s.ClientCalls = clientCallCounts(spec.Arm, s.Attempts, s.Reads)
	return s
}

func clientCallCounts(arm string, attempts, reads int) map[string]int {
	method := "/benchmark.FencedOnePhase/Fresh"
	if arm == armCAS {
		method = pb.TransactionalKV_CompareAndSwap_FullMethodName
	}
	return map[string]int{method: attempts, pb.TransactionalKV_Get_FullMethodName: reads}
}

func quantile(values []int64, percentile int) int64 {
	if len(values) == 0 {
		return 0
	}
	return values[(len(values)*percentile+percentageDenominator-1)/percentageDenominator-1]
}

func (s trialSummary) onTime() bool {
	return s.Scheduled > 0 && s.Success > 0 && s.Unknown == 0 && float64(s.Missed+s.Unsent)/float64(s.Scheduled) <= maximumMissFraction
}

func (s trialSummary) calibrationPass() bool {
	if s.Scheduled <= 0 {
		return false
	}
	if s.Spec.Cell == cellHot {
		return float64(s.OnTimeDefinitive)/float64(s.Scheduled) >= 1-maximumMissFraction
	}
	return float64(s.OnTimeSuccess)/float64(s.Scheduled) >= 1-maximumMissFraction
}

func definitiveOnTimeOutcomeCount(outcome string, latency int64) int {
	if latency > int64(operationDeadline) {
		return 0
	}
	switch outcome {
	case outcomeSuccess, outcomeExhausted, outcomeRefreshError:
		return 1
	default:
		return 0
	}
}

func validateTrial(spec trialSpec) error {
	if spec.Arm != armCAS && spec.Arm != armFresh {
		return fmt.Errorf("unknown arm %q", spec.Arm)
	}
	if spec.Cell != cellPrimary && spec.Cell != cellHot {
		return fmt.Errorf("unknown cell %q", spec.Cell)
	}
	if spec.Rate < 1 || spec.Rate > maximumRate || spec.Duration < time.Second || spec.Duration > time.Hour {
		return fmt.Errorf("invalid bounded rate/duration")
	}
	if spec.arrivals() > maximumArrivals {
		return fmt.Errorf("scheduled operations exceed window limit %d", maximumArrivals)
	}
	return nil
}
