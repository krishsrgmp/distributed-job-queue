package main

import (
	"fmt"
	"io"
	"slices"
	"time"
)

// result is one run, as printed and as saved with --out.
type result struct {
	Mode        string  `json:"mode"`
	Nodes       int     `json:"nodes"`
	Concurrency int     `json:"concurrency"`
	Jobs        int     `json:"jobs"`
	SubmitSec   float64 `json:"submit_seconds"` // untimed part, for planning
	WallSec     float64 `json:"wall_seconds"`
	JobsPerSec  float64 `json:"jobs_per_second"`

	// StartedAt is when the timed part started, to the millisecond, so the
	// coordinators' logs can be matched to BySecond.
	StartedAt time.Time `json:"started_at"`

	// BySecond is how many jobs were completed in each second of the timed part.
	// The last second is cut short by the end of the run.
	BySecond []int `json:"jobs_completed_by_second"`

	// Quarters is jobs/sec in each quarter of the timed part. A trend means the
	// rate depends on how long the run is or how many jobs are queued.
	Quarters [4]float64 `json:"jobs_per_second_by_quarter"`

	Steps []stepStats `json:"steps"`

	// BusiestShare is how much of the work one writer did, 0 to 1 (store mode).
	BusiestShare float64 `json:"busiest_writer_share,omitempty"`

	// PauseMS is the average pause before an effect, as it really was, and
	// Flushes is each flusher's syncs per second (store mode).
	PauseMS float64   `json:"pause_ms,omitempty"`
	Flushes []float64 `json:"flushes_per_second,omitempty"`

	// Cores is the average number of cores each process kept busy during the
	// timed part. In full mode, cmd/ceiling's includes the effect store.
	Cores map[string]float64 `json:"cores"`
}

// stepStats describes one step's duration over every job, in milliseconds. The
// means add up to the time a poller spends on a job; the percentiles don't.
type stepStats struct {
	Name string  `json:"name"`
	Mean float64 `json:"mean_ms"`
	P50  float64 `json:"p50_ms"`
	P99  float64 `json:"p99_ms"`
}

func newResult(mode string, nodes, concurrency int, samples []sample, start time.Time, wall, submit time.Duration, cores map[string]float64) *result {
	r := &result{
		Mode:        mode,
		Nodes:       nodes,
		Concurrency: concurrency,
		Jobs:        len(samples),
		SubmitSec:   submit.Seconds(),
		WallSec:     wall.Seconds(),
		StartedAt:   start.Truncate(time.Millisecond),
		BySecond:    countBySecond(samples, wall),
		Quarters:    quarterRates(samples, wall),
		Cores:       cores,
	}
	if wall > 0 {
		r.JobsPerSec = float64(len(samples)) / wall.Seconds()
	}

	add := func(name string, get func(sample) time.Duration) {
		durations := make([]time.Duration, len(samples))
		for i, s := range samples {
			durations[i] = get(s)
		}
		r.Steps = append(r.Steps, newStepStats(name, durations))
	}
	get := map[string]func(sample) time.Duration{
		stepPoll:     func(s sample) time.Duration { return s.poll },
		stepRecord:   func(s sample) time.Duration { return s.record },
		stepEffect:   func(s sample) time.Duration { return s.effect },
		stepComplete: func(s sample) time.Duration { return s.complete },
	}
	for _, name := range stepsOf(mode) {
		add(name, get[name])
	}
	return r
}

const (
	stepPoll     = "PollJob"
	stepRecord   = "record file"
	stepEffect   = "effect store"
	stepComplete = "CompleteJob"
)

// stepsOf lists what a poller does for each job in a mode, in order.
func stepsOf(mode string) []string {
	switch mode {
	case modeFull:
		return []string{stepPoll, stepRecord, stepEffect, stepComplete}
	case modeStore:
		return []string{stepEffect}
	default:
		return []string{stepPoll, stepComplete}
	}
}

func newStepStats(name string, durations []time.Duration) stepStats {
	s := stepStats{Name: name}
	if len(durations) == 0 {
		return s
	}
	slices.Sort(durations)
	var sum time.Duration
	for _, d := range durations {
		sum += d
	}
	s.Mean = ms(sum) / float64(len(durations))
	s.P50 = ms(percentile(durations, 50))
	s.P99 = ms(percentile(durations, 99))
	return s
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// percentile returns the p-th percentile, p in 1..100, of a sorted slice by the
// nearest-rank method, as the load test does.
func percentile(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := (len(sorted)*p + 99) / 100 // rounded up
	return sorted[max(rank, 1)-1]
}

// lastDone is when the last completion was acknowledged, since the start.
func lastDone(samples []sample) time.Duration {
	var last time.Duration
	for _, s := range samples {
		last = max(last, s.doneAt)
	}
	return last
}

// countBySecond counts the completions in each second of the wall-clock time.
func countBySecond(samples []sample, wall time.Duration) []int {
	counts := make([]int, (wall+time.Second-1)/time.Second) // rounded up
	for _, s := range samples {
		// The last completion is at wall itself, which can be a whole second.
		counts[min(int(s.doneAt/time.Second), len(counts)-1)]++
	}
	return counts
}

// quarterRates is jobs/sec in each quarter of the wall-clock time.
func quarterRates(samples []sample, wall time.Duration) [4]float64 {
	var rates [4]float64
	if wall <= 0 {
		return rates
	}
	for _, s := range samples {
		q := min(int(4*s.doneAt/wall), 3) // the last completion is at wall itself
		rates[q] += 4 / wall.Seconds()
	}
	return rates
}

func (r *result) print(w io.Writer) {
	fmt.Fprintln(w)
	fmt.Fprintln(w, "──────────── ceiling results ────────────")
	if r.Mode == modeStore {
		fmt.Fprintf(w, "setup            : %s mode, no cluster, %d writer(s)\n", r.Mode, r.Concurrency)
	} else {
		fmt.Fprintf(w, "setup            : %s mode, %d node(s), %d poller(s)\n", r.Mode, r.Nodes, r.Concurrency)
		fmt.Fprintf(w, "jobs             : %d, all COMPLETED on the first attempt on every node\n", r.Jobs)
		fmt.Fprintf(w, "submit (untimed) : %.3f s\n", r.SubmitSec)
	}
	if r.Mode != modeCoordinator {
		fmt.Fprintf(w, "applied effects  : %d, one per job\n", r.Jobs)
	}
	fmt.Fprintf(w, "started at       : %s\n", r.StartedAt.Format("2006-01-02 15:04:05.000 -0700"))
	fmt.Fprintf(w, "wall-clock time  : %.3f s\n", r.WallSec)
	fmt.Fprintf(w, "throughput       : %.2f jobs/sec\n", r.JobsPerSec)
	fmt.Fprintf(w, "by quarter       : %.0f, %.0f, %.0f, %.0f jobs/sec\n",
		r.Quarters[0], r.Quarters[1], r.Quarters[2], r.Quarters[3])
	for _, s := range r.Steps {
		fmt.Fprintf(w, "%-12s (ms): mean %.2f  p50 %.2f  p99 %.2f\n", s.Name, s.Mean, s.P50, s.P99)
	}
	if r.Mode == modeStore {
		fmt.Fprintf(w, "busiest writer   : %.0f%% of the effects\n", 100*r.BusiestShare)
		fmt.Fprintf(w, "average pause    : %.2f ms\n", r.PauseMS)
		fmt.Fprintf(w, "flushes per sec  : %s\n", joinRates(r.Flushes))
	}
	fmt.Fprint(w, "CPU (cores busy) :")
	names := make([]string, 0, len(r.Cores))
	for name := range r.Cores {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		fmt.Fprintf(w, " %s %.2f", name, r.Cores[name])
	}
	fmt.Fprintln(w)
	fmt.Fprintln(w, "─────────────────────────────────────────")
}
