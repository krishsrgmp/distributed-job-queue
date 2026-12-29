package main

import (
	"math"
	"slices"
	"testing"
	"time"
)

func near(a, b float64) bool { return math.Abs(a-b) < 1e-6 }

func TestPercentileNearestRank(t *testing.T) {
	var hundred []time.Duration
	for i := 1; i <= 100; i++ {
		hundred = append(hundred, time.Duration(i))
	}
	tests := []struct {
		name   string
		sorted []time.Duration
		p      int
		want   time.Duration
	}{
		{"empty", nil, 50, 0},
		{"one value", []time.Duration{7}, 99, 7},
		{"p50 of 100", hundred, 50, 50},
		{"p99 of 100", hundred, 99, 99},
		{"p50 of an even count is the lower middle", []time.Duration{1, 2, 3, 4}, 50, 2},
		{"p99 of a short list is the largest", []time.Duration{1, 2, 3, 4}, 99, 4},
	}
	for _, tt := range tests {
		if got := percentile(tt.sorted, tt.p); got != tt.want {
			t.Errorf("%s: got %d, want %d", tt.name, got, tt.want)
		}
	}
}

func TestNewResult(t *testing.T) {
	const msec = time.Millisecond
	// Out of order on purpose: samples arrive grouped by poller.
	samples := []sample{
		{poll: 3 * msec, record: 5 * msec, effect: 7 * msec, complete: 2 * msec, doneAt: 4 * time.Second},
		{poll: 1 * msec, record: 5 * msec, effect: 9 * msec, complete: 4 * msec, doneAt: 1 * time.Second},
	}
	wall := lastDone(samples)
	if wall != 4*time.Second {
		t.Fatalf("lastDone = %s, want the latest completion, 4s", wall)
	}

	start := time.Date(2026, 12, 28, 19, 47, 25, 123_456_789, time.UTC)
	r := newResult(modeFull, 3, 2, samples, start, wall, 1500*msec, nil)
	if !r.StartedAt.Equal(start.Truncate(msec)) || !slices.Equal(r.BySecond, []int{0, 1, 0, 1}) {
		t.Errorf("started at %s, by second %v; want .123 and [0 1 0 1]", r.StartedAt, r.BySecond)
	}
	if r.Jobs != 2 || !near(r.JobsPerSec, 0.5) || !near(r.WallSec, 4) || !near(r.SubmitSec, 1.5) {
		t.Errorf("got jobs=%d rate=%v wall=%v submit=%v", r.Jobs, r.JobsPerSec, r.WallSec, r.SubmitSec)
	}
	want := []stepStats{
		{"PollJob", 2, 1, 3},
		{"record file", 5, 5, 5},
		{"effect store", 8, 7, 9},
		{"CompleteJob", 3, 2, 4},
	}
	if len(r.Steps) != len(want) {
		t.Fatalf("steps = %+v, want %d of them", r.Steps, len(want))
	}
	for i, w := range want {
		g := r.Steps[i]
		if g.Name != w.Name || !near(g.Mean, w.Mean) || !near(g.P50, w.P50) || !near(g.P99, w.P99) {
			t.Errorf("step %d = %+v, want %+v", i, g, w)
		}
	}

	if got := newResult(modeCoordinator, 1, 2, samples, start, wall, 0, nil).Steps; len(got) != 2 {
		t.Errorf("coordinator mode reports %d steps, want only PollJob and CompleteJob", len(got))
	}
}

func TestCountBySecond(t *testing.T) {
	const msec = time.Millisecond
	samples := []sample{{doneAt: 2500 * msec}, {doneAt: 0}, {doneAt: 999 * msec}, {doneAt: 1000 * msec}}
	if got := countBySecond(samples, 2500*msec); !slices.Equal(got, []int{2, 1, 1}) {
		t.Errorf("got %v, want [2 1 1]", got)
	}
	// Ending on a whole second must not add a second or lose the last job.
	if got := countBySecond([]sample{{doneAt: 2000 * msec}}, 2000*msec); !slices.Equal(got, []int{0, 1}) {
		t.Errorf("got %v, want [0 1]", got)
	}
	if got := countBySecond(nil, 0); len(got) != 0 {
		t.Errorf("no samples: got %v", got)
	}
}

func TestQuarterRates(t *testing.T) {
	sec := time.Second
	samples := []sample{{doneAt: 1 * sec}, {doneAt: 2 * sec}, {doneAt: 3 * sec}, {doneAt: 7 * sec}, {doneAt: 8 * sec}}
	// Quarters of 8 s are [0,2) [2,4) [4,6) [6,8], so 1, 2, 0 and 2 completions
	// in 2 s each. The last completion, at 8 s exactly, belongs to the last one.
	want := [4]float64{0.5, 1, 0, 1}
	got := quarterRates(samples, 8*sec)
	for i := range want {
		if !near(got[i], want[i]) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}
