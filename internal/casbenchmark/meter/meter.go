// Package meter supplies counters for explicitly instrumented benchmark builds.
// Normal server builds do not import this package.
package meter

import (
	"context"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
)

type sample struct {
	name     string
	started  time.Time
	before   runtime.MemStats
	cpu      syscall.Rusage
	cpuValid bool
	mu       sync.RWMutex
	counters sync.Map
}

type Result struct {
	StartedUTC time.Time         `json:"started_utc"`
	CASMode    string            `json:"cas_mode"`
	Name       string            `json:"name"`
	ElapsedNS  int64             `json:"elapsed_ns"`
	AllocBytes uint64            `json:"alloc_bytes"`
	Mallocs    uint64            `json:"mallocs"`
	GCPauseNS  uint64            `json:"gc_pause_ns"`
	HeapBytes  uint64            `json:"heap_bytes"`
	CPUMicros  int64             `json:"cpu_micros"`
	CPUValid   bool              `json:"cpu_valid"`
	Counters   map[string]uint64 `json:"counters"`
	InFlight   int64             `json:"in_flight"`
}

var active atomic.Pointer[sample]
var windows sync.Mutex
var inFlight atomic.Int64
var adaptiveCAS atomic.Bool

// ApplyOnlyCAS preserves the old path only in an explicitly instrumented build.
func ApplyOnlyCAS() bool { return os.Getenv("ELASTICKV_CAS_BENCH_APPLY_ONLY") == "1" }

func EnableAdaptiveCAS() { adaptiveCAS.Store(true) }

func casMode() string {
	if adaptiveCAS.Load() {
		return "adaptive-precheck-key-admission-follower-batch"
	}
	return "apply-only"
}

func InFlight() int64 { return inFlight.Load() }

// Preparing only applies to the disposable legacy baseline fixture. The
// measurement gate refuses this mode; protected measured nodes use normal
// lease renewal and shutdown behavior.
func Preparing() bool { return os.Getenv("ELASTICKV_CAS_BENCH_PREPARE") == "1" }

// Begin refuses to replace an unfinished window.
func Begin(name string) bool {
	windows.Lock()
	defer windows.Unlock()
	if Preparing() || name == "" || len(name) > 128 || active.Load() != nil {
		return false
	}
	s := &sample{name: name, started: time.Now()}
	runtime.ReadMemStats(&s.before)
	s.cpuValid = syscall.Getrusage(syscall.RUSAGE_SELF, &s.cpu) == nil
	active.Store(s)
	return true
}

func End(name string) (Result, bool) {
	windows.Lock()
	defer windows.Unlock()
	s := active.Load()
	if s == nil || s.name != name {
		return Result{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	active.Store(nil)
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	r := Result{StartedUTC: s.started.UTC(), CASMode: casMode(), Name: name, ElapsedNS: time.Since(s.started).Nanoseconds(),
		AllocBytes: after.TotalAlloc - s.before.TotalAlloc, Mallocs: after.Mallocs - s.before.Mallocs,
		GCPauseNS: after.PauseTotalNs - s.before.PauseTotalNs, HeapBytes: after.HeapAlloc,
		Counters: make(map[string]uint64)}
	var usage syscall.Rusage
	if s.cpuValid && syscall.Getrusage(syscall.RUSAGE_SELF, &usage) == nil {
		r.CPUValid = true
		r.CPUMicros = (usage.Utime.Nano() + usage.Stime.Nano() - s.cpu.Utime.Nano() - s.cpu.Stime.Nano()) / int64(time.Microsecond)
	}
	s.counters.Range(func(key, value any) bool {
		name, validName := key.(string)
		count, validCount := value.(*atomic.Uint64)
		if validName && validCount {
			r.Counters[name] = count.Load()
		}
		return true
	})
	return r, true
}

// Count includes background activity during the same wall-clock window.
// Counters are not claimed to be a per-request causal trace.
func Count(name string, value uint64) {
	if s := active.Load(); s != nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
		if active.Load() != s {
			return
		}
		count, found := s.counters.Load(name)
		if !found {
			count, _ = s.counters.LoadOrStore(name, new(atomic.Uint64))
		}
		if counter, ok := count.(*atomic.Uint64); ok {
			counter.Add(value)
		}
	}
}

func Unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	if info.FullMethod != "/benchmark.FencedOnePhase/Window" {
		inFlight.Add(1)
		defer inFlight.Add(-1)
	}
	Count(info.FullMethod, 1)
	return next(ctx, req)
}

type WireStats struct{}

func (WireStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }
func (WireStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (WireStats) HandleConn(context.Context, stats.ConnStats)                       {}
func (WireStats) HandleRPC(_ context.Context, event stats.RPCStats) {
	switch payload := event.(type) {
	case *stats.InPayload:
		Count("grpc_receive_wire_bytes", uint64(max(payload.WireLength, 0)))
	case *stats.OutPayload:
		Count("grpc_send_wire_bytes", uint64(max(payload.WireLength, 0)))
	}
}
