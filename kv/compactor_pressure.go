package kv

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
)

type pressureSignal struct {
	avg10 float64
	valid bool
}

type compactionPressure struct {
	cpu pressureSignal
	io  pressureSignal
}

// WithFSMCompactorLinuxPressure enables Linux PSI admission and bounded fallback
// budgets when a kernel or container does not expose a pressure signal.
func WithFSMCompactorLinuxPressure() FSMCompactorOption {
	return func(c *FSMCompactor) {
		c.readPressure = readLinuxCompactionPressure
	}
}

func (c *FSMCompactor) compactionBudget(ctx context.Context, groupID uint64, status raftengine.Status) (time.Duration, bool) {
	const (
		leaderCPULimit   = 10
		leaderIOLimit    = 3
		followerCPULimit = 25
		followerIOLimit  = 10
	)
	budget := c.timeout
	cpuLimit, ioLimit := float64(followerCPULimit), float64(followerIOLimit)
	leader := status.State == raftengine.StateLeader
	if leader {
		budget = min(budget, c.leaderTimeout)
		cpuLimit, ioLimit = leaderCPULimit, leaderIOLimit
	}
	if c.readPressure == nil {
		return budget, true
	}

	load := c.readPressure()
	if load.cpu.avg10 >= cpuLimit || load.io.avg10 >= ioLimit {
		c.logger.DebugContext(ctx, "skipping fsm compaction under CPU or I/O pressure",
			"group_id", groupID, "leader", leader, "cpu_pressure_avg10", load.cpu.avg10, "io_pressure_avg10", load.io.avg10)
		return 0, false
	}
	if !load.cpu.valid || !load.io.valid || load.cpu.avg10 >= cpuLimit/2 || load.io.avg10 >= ioLimit/2 {
		budget /= 2
	}
	return max(budget, time.Nanosecond), true
}

func readLinuxCompactionPressure() compactionPressure {
	dirs := []string{"/proc/pressure", "/sys/fs/cgroup"}
	// A shared cgroup namespace can expose the process's scope below the
	// mount root. A private namespace already exposes it at the mount root.
	if data, err := os.ReadFile("/proc/self/cgroup"); err == nil {
		for line := range strings.SplitSeq(string(data), "\n") {
			if path, ok := strings.CutPrefix(line, "0::"); ok && filepath.IsAbs(path) && path != "/" {
				dirs = append(dirs, filepath.Join("/sys/fs/cgroup", path))
				break
			}
		}
	}

	var load compactionPressure
	for _, dir := range dirs {
		cgroup := dir != "/proc/pressure"
		mergePressure(&load.cpu, readPressureSignal(dir, "cpu", cgroup))
		mergePressure(&load.io, readPressureSignal(dir, "io", cgroup))
	}
	return load
}

func readPressureSignal(dir, resource string, cgroup bool) pressureSignal {
	if cgroup {
		resource += ".pressure"
	}
	data, err := os.ReadFile(filepath.Join(dir, resource))
	if err != nil {
		return pressureSignal{}
	}
	return parsePressureAvg10(string(data))
}

func parsePressureAvg10(data string) pressureSignal {
	for line := range strings.SplitSeq(data, "\n") {
		if fields, ok := strings.CutPrefix(line, "some "); ok {
			for field := range strings.FieldsSeq(fields) {
				value, ok := strings.CutPrefix(field, "avg10=")
				if !ok {
					continue
				}
				avg10, err := strconv.ParseFloat(value, 64)
				if err == nil && avg10 >= 0 && avg10 <= 100 {
					return pressureSignal{avg10: avg10, valid: true}
				}
				return pressureSignal{}
			}
		}
	}
	return pressureSignal{}
}

func mergePressure(dst *pressureSignal, sample pressureSignal) {
	if sample.valid {
		dst.avg10 = max(dst.avg10, sample.avg10)
		dst.valid = true
	}
}
