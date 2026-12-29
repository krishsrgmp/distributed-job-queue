package main

import (
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// self is the name cmd/ceiling's own CPU use is reported under.
const self = "ceiling"

// proc is a coordinator named in start-system.sh's PID file.
type proc struct {
	name string // node1, node2 or node3
	pid  int
}

func readCoordinatorPIDs(path string) ([]proc, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read the coordinators' PIDs: %w", err)
	}
	return parsePIDs(string(data))
}

// parsePIDs reads the "coordinator-<node> <pid>" lines. A worker line is an
// error: workers would take jobs from the pollers.
func parsePIDs(s string) ([]proc, error) {
	var procs []proc
	for _, line := range strings.Split(s, "\n") {
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		name, ok := strings.CutPrefix(f[0], "coordinator-")
		if !ok || len(f) != 2 {
			return nil, fmt.Errorf("PID file: unexpected line %q; the cluster must have 0 workers", line)
		}
		pid, err := strconv.Atoi(f[1])
		if err != nil {
			return nil, fmt.Errorf("PID file: %q: %w", line, err)
		}
		procs = append(procs, proc{name: name, pid: pid})
	}
	if len(procs) == 0 {
		return nil, fmt.Errorf("PID file: no coordinators in it")
	}
	return procs, nil
}

// cpuSample is the CPU time each process has used since it started.
type cpuSample struct {
	at   time.Time
	used map[string]time.Duration
}

// sampleCPU reads the coordinators' CPU time from ps, which has a resolution of
// 10 ms on macOS and 1 s on Linux, and this process's own from the kernel.
func sampleCPU(procs []proc) (cpuSample, error) {
	s := cpuSample{used: map[string]time.Duration{}}
	if len(procs) > 0 { // store mode has no coordinators
		if err := s.addCoordinators(procs); err != nil {
			return s, err
		}
	}
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return s, fmt.Errorf("getrusage: %w", err)
	}
	s.used[self] = time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
	s.at = time.Now()
	return s, nil
}

func (s cpuSample) addCoordinators(procs []proc) error {
	pids := make([]string, len(procs))
	for i, p := range procs {
		pids[i] = strconv.Itoa(p.pid)
	}
	out, err := exec.Command("ps", "-o", "pid=,time=", "-p", strings.Join(pids, ",")).Output()
	if err != nil {
		return fmt.Errorf("ps for coordinator PIDs %v: %w", pids, err)
	}
	byPID, err := parsePS(string(out))
	if err != nil {
		return err
	}
	for _, p := range procs {
		used, ok := byPID[p.pid]
		if !ok {
			return fmt.Errorf("coordinator %s (pid %d) is not running", p.name, p.pid)
		}
		s.used[p.name] = used
	}
	return nil
}

// parsePS reads lines of "<pid> <cpu time>".
func parsePS(out string) (map[int]time.Duration, error) {
	used := map[int]time.Duration{}
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		f := strings.Fields(line)
		if len(f) != 2 {
			return nil, fmt.Errorf("ps: unexpected line %q", line)
		}
		pid, err := strconv.Atoi(f[0])
		if err != nil {
			return nil, fmt.Errorf("ps: unexpected line %q", line)
		}
		if used[pid], err = parseCPUTime(f[1]); err != nil {
			return nil, err
		}
	}
	return used, nil
}

// parseCPUTime parses ps's [[days-]hours:]minutes:seconds[.fraction]. macOS
// prints 75:02.31, and Linux prints 01:15:02.
func parseCPUTime(s string) (time.Duration, error) {
	bad := fmt.Errorf("ps: cannot read CPU time %q", s)
	var days int
	rest := s
	if d, r, ok := strings.Cut(s, "-"); ok {
		var err error
		if days, err = strconv.Atoi(d); err != nil {
			return 0, bad
		}
		rest = r
	}
	parts := strings.Split(rest, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, bad
	}
	var seconds float64
	for _, p := range parts {
		v, err := strconv.ParseFloat(p, 64)
		if err != nil {
			return 0, bad
		}
		seconds = seconds*60 + v
	}
	seconds += float64(days) * 24 * 3600
	return time.Duration(seconds * float64(time.Second)), nil
}

// cpuUsage is the average number of cores each process kept busy between two
// samples: 1.0 is one core at 100%.
func cpuUsage(before, after cpuSample) map[string]float64 {
	elapsed := after.at.Sub(before.at).Seconds()
	cores := map[string]float64{}
	for name, used := range after.used {
		if elapsed > 0 {
			cores[name] = (used - before.used[name]).Seconds() / elapsed
		}
	}
	return cores
}
