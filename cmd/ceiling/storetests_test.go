package main

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"job-queue/internal/effects"
)

func TestRandomPauseStaysInRange(t *testing.T) {
	const average = 10 * time.Millisecond
	var sum time.Duration
	low, high := average, average
	for range 10000 {
		p := randomPause(average)
		if p < 6*time.Millisecond || p > 14*time.Millisecond {
			t.Fatalf("pause of %s, want 6 to 14 ms", p)
		}
		sum += p
		low, high = min(low, p), max(high, p)
	}
	if mean := sum / 10000; (mean - average).Abs() > 200*time.Microsecond {
		t.Errorf("mean pause %s, want about %s", mean, average)
	}
	if low > 7*time.Millisecond || high < 13*time.Millisecond {
		t.Errorf("pauses only from %s to %s; want them spread over 6 to 14 ms", low, high)
	}
}

func TestFlushRates(t *testing.T) {
	got := flushRates([]int64{10, 0}, []int64{110, 50}, 2*time.Second)
	if len(got) != 2 || !near(got[0], 50) || !near(got[1], 25) {
		t.Errorf("got %v, want [50 25]", got)
	}
	if joinRates(got) != "50, 25" || joinRates(nil) != "none" {
		t.Errorf("printed as %q and %q", joinRates(got), joinRates(nil))
	}
}

func TestStoreModeWithFlushers(t *testing.T) {
	dir := t.TempDir()
	r, err := measureStore(options{mode: modeStore, concurrency: 1, jobs: 100000, flushers: 2,
		duration: 300 * time.Millisecond, effectsDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Flushes) != 2 || r.Flushes[0] <= 0 || r.Flushes[1] <= 0 {
		t.Errorf("flushes per second = %v, want two rates above 0", r.Flushes)
	}
	// Stopped by the time, not by the job list.
	if r.Jobs == 0 || r.Jobs == 100000 || r.WallSec < 0.2 || r.WallSec > 5 {
		t.Errorf("%d effects in %.3f s, want it to stop at about 0.3 s", r.Jobs, r.WallSec)
	}
	for _, name := range []string{"flusher-1", "flusher-2"} {
		if m, _ := filepath.Glob(effects.FileName(dir, name)); len(m) != 1 {
			t.Errorf("%s has no file of its own", name)
		}
	}
}

func TestStoreModePauses(t *testing.T) {
	r, err := measureStore(options{mode: modeStore, concurrency: 2, jobs: 100000, pause: 20 * time.Millisecond,
		duration: 400 * time.Millisecond, effectsDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if r.PauseMS < 12 {
		t.Errorf("average pause %.2f ms, want at least 0.6 of 20 ms", r.PauseMS)
	}
	// Two writers with a pause of 12 ms or more each cannot do more than this.
	if most := 2 * (400/12 + 2); r.Jobs == 0 || r.Jobs > most {
		t.Errorf("%d effects, want 1 to %d", r.Jobs, most)
	}
	// The pause is not part of the step.
	if r.Steps[0].P50 > r.PauseMS {
		t.Errorf("effect step p50 %.2f ms with an average pause of %.2f ms", r.Steps[0].P50, r.PauseMS)
	}
}

func TestStoreTestsSummary(t *testing.T) {
	dir := t.TempDir()
	run := func(name, exit, result, output string) {
		writeFile(t, filepath.Join(dir, name), "meta.txt", "commit: x\nexit: "+exit+"\n")
		writeFile(t, filepath.Join(dir, name), "result.json", result)
		writeFile(t, filepath.Join(dir, name), "output.txt", output)
	}
	res := func(rate, p50, mean, p99, flushes string) string {
		return `{"jobs_per_second": ` + rate + `, "busiest_writer_share": 1, "flushes_per_second": [` + flushes + `],
			"steps": [{"name": "effect store", "p50_ms": ` + p50 + `, "mean_ms": ` + mean + `, "p99_ms": ` + p99 + `}]}`
	}
	run("round2-c1-flushers2", "0", res("300", "3", "4", "9", "200, 210"), "")
	run("round1-c1-flushers2", "0", res("100", "1", "2", "7", "100, 110"), "")
	run("round3-c1-flushers2", "0", res("200", "2", "3", "8", "150, 160"), "")
	run("round1-c8-pause33.3ms", "0", res("77", "19", "70", "900", ""), "")
	run("round2-c8-pause33.3ms", "3", "", "ceiling: FAILED: after 5 of 60000 jobs and 5.1s: 60% by one writer: poller-1: x\n")
	run("round1-c4-pause31.5ms", "1", "", "") // failed

	runs, err := loadStoreTests(dir)
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	printStoreTests(&b, runs)
	want := []string{
		"| c1-flushers2 | 1 | 100.0 | 1.00 | 2.00 | 7.00 | 0.00 | 100% | 100, 110 |",
		"| c1-flushers2 | 2 | 300.0 | 3.00 | 4.00 | 9.00 | 0.00 | 100% | 200, 210 |",
		"| c1-flushers2 | 3 | 200.0 | 2.00 | 3.00 | 8.00 | 0.00 | 100% | 150, 160 |",
		"| **c1-flushers2** | **median** | **200.0** | **2.00** | **3.00** | **8.00** | 0.00 | | |",
		"| c8-pause33.3ms | 1 | 77.0 | 19.00 | 70.00 | 900.00 | 0.00 | 100% | none |",
		"| c8-pause33.3ms | 2 | failed: effect store timeout after 5 of 60000 jobs and 5.1s: 60% by one writer | | | | | | |",
		"| **c8-pause33.3ms** | **median** | none: 1 of 2 runs timed out | | | | | | |",
	}
	got := strings.Split(strings.TrimSpace(b.String()), "\n")[2:]
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("got:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
