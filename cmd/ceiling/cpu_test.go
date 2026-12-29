package main

import (
	"testing"
	"time"
)

func TestParseCPUTime(t *testing.T) {
	good := map[string]time.Duration{
		"0:00.04":    40 * time.Millisecond,                      // macOS
		"75:02.31":   75*time.Minute + 2310*time.Millisecond,     // macOS, over an hour
		"01:15:02":   time.Hour + 15*time.Minute + 2*time.Second, // Linux
		"2-01:00:03": 49*time.Hour + 3*time.Second,               // Linux, days
	}
	for in, want := range good {
		got, err := parseCPUTime(in)
		if err != nil || (got-want).Abs() > time.Microsecond {
			t.Errorf("parseCPUTime(%q) = %s, %v; want %s", in, got, err, want)
		}
	}
	for _, in := range []string{"", "12", "1:x", "x-1:00", "1:2:3:4"} {
		if got, err := parseCPUTime(in); err == nil {
			t.Errorf("parseCPUTime(%q) = %s, want an error", in, got)
		}
	}
}

func TestParsePS(t *testing.T) {
	got, err := parsePS("  501   0:01.50\n12345 1:00.00\n")
	if err != nil || len(got) != 2 || got[501] != 1500*time.Millisecond || got[12345] != time.Minute {
		t.Errorf("got %v, %v", got, err)
	}
	if _, err := parsePS(""); err == nil {
		t.Error("no output from ps was accepted")
	}
}

func TestParsePIDs(t *testing.T) {
	got, err := parsePIDs("coordinator-node1 11\ncoordinator-node2 22\n")
	if err != nil || len(got) != 2 || got[0] != (proc{"node1", 11}) || got[1] != (proc{"node2", 22}) {
		t.Errorf("got %v, %v", got, err)
	}
	for _, in := range []string{"", "coordinator-node1 11\nworker 33\n", "coordinator-node1 x\n"} {
		if _, err := parsePIDs(in); err == nil {
			t.Errorf("parsePIDs(%q): want an error", in)
		}
	}
}

func TestCPUUsage(t *testing.T) {
	t0 := time.Now()
	before := cpuSample{at: t0, used: map[string]time.Duration{"node1": 5 * time.Second, self: time.Second}}
	after := cpuSample{at: t0.Add(10 * time.Second), used: map[string]time.Duration{"node1": 20 * time.Second, self: 3 * time.Second}}
	got := cpuUsage(before, after)
	if !near(got["node1"], 1.5) || !near(got[self], 0.2) {
		t.Errorf("got %v, want node1 1.5 and ceiling 0.2 cores", got)
	}
}
