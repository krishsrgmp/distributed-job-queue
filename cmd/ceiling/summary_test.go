package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestMedian(t *testing.T) {
	in := []float64{9, 1, 5}
	if got := median(in); got != 5 {
		t.Errorf("odd count: got %v, want 5", got)
	}
	if in[0] != 9 {
		t.Error("median reordered its argument")
	}
	if got := median([]float64{4, 1, 3, 2}); got != 2.5 {
		t.Errorf("even count: got %v, want 2.5", got)
	}
	if got := median(nil); got != 0 {
		t.Errorf("empty: got %v, want 0", got)
	}
}

func TestFindCeiling(t *testing.T) {
	tests := []struct {
		name   string
		points []point
		want   verdict
		ok     bool
	}{
		{"flat from 16", []point{{1, 100}, {4, 300}, {8, 500}, {16, 700}, {32, 750}, {64, 740}},
			verdict{true, 16, 750}, true},
		{"never flat", []point{{1, 100}, {4, 300}, {8, 500}, {16, 700}, {32, 900}, {64, 1100}},
			verdict{false, 0, 1100}, true},
		{"exactly 10% is not flat", []point{{32, 1000}, {64, 1100}},
			verdict{false, 0, 1100}, true},
		{"an early flat stretch that rises again", []point{{4, 300}, {8, 310}, {16, 500}, {32, 520}},
			verdict{true, 16, 520}, true},
		{"falling counts as flat", []point{{8, 500}, {16, 600}, {32, 550}, {64, 400}},
			verdict{true, 16, 600}, true},
		{"flat all the way down stops at the gap", []point{{1, 500}, {4, 500}, {8, 500}},
			verdict{true, 4, 500}, true},
		{"1 to 4 is not a doubling", []point{{1, 100}, {4, 300}}, verdict{}, false},
		{"one point", []point{{64, 100}}, verdict{}, false},
	}
	for _, tt := range tests {
		got, ok := findCeiling(tt.points)
		if got != tt.want || ok != tt.ok {
			t.Errorf("%s: got %+v, %v; want %+v, %v", tt.name, got, ok, tt.want, tt.ok)
		}
	}
}

func runAt(mode string, nodes, c int, rates ...float64) []savedRun {
	var runs []savedRun
	for i, rate := range rates {
		runs = append(runs, savedRun{round: i + 1, setup: setup{mode, nodes}, concurrency: c, res: result{JobsPerSec: rate}})
	}
	return runs
}

func TestRisingSetupsUsesMedians(t *testing.T) {
	runs := slices.Concat(
		runAt(modeFull, 1, 32, 100, 100, 100), runAt(modeFull, 1, 64, 105, 900, 104), // median +5%
		runAt(modeCoordinator, 3, 32, 100, 100, 100), runAt(modeCoordinator, 3, 64, 120, 121, 1), // median +20%
		runAt(modeCoordinator, 1, 64, 500),                            // nothing at 32
		runAt(modeWorkers, 1, 32, 10), runAt(modeWorkers, 1, 64, 100), // not a measured setup
	)
	got := risingSetups(runs, 64)
	if want := []setup{{modeCoordinator, 3}}; !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

const loadTestOutput = `2026/12/27 20:17:35 loadtest: 500/500 done

──────────── load test results ────────────
jobs submitted      : 500
COMPLETED           : 500
PERMANENTLY_FAILED  : 0
status              : all jobs reached a terminal state
wall-clock time     : 4m10s
throughput and latency include COMPLETED and PERMANENTLY_FAILED jobs:
throughput          : 1.7 jobs/sec
`

func TestParseLoadTest(t *testing.T) {
	r, err := parseLoadTest(loadTestOutput)
	if err != nil || r.Jobs != 500 || !near(r.WallSec, 250) || !near(r.JobsPerSec, 2) {
		t.Errorf("got %+v, %v; want 500 jobs in 250 s, so 2 jobs/sec and not the printed 1.7", r, err)
	}
	if _, err := parseLoadTest("loadtest: no jobs were accepted"); err == nil {
		t.Error("output without results was accepted")
	}
}

func TestLoadRunsSkipsUnfinished(t *testing.T) {
	dir := t.TempDir()
	write := func(run, file, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Join(dir, run), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, run, file), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	good := `{"jobs": 70, "jobs_per_second": 5, "wall_seconds": 14, "started_at": "2026-12-28T19:47:40.5-05:00",
		"jobs_completed_by_second": [8,8,8,8,8,8,8, 2,2,2,2,2,2,2]}`
	writeFile(t, filepath.Join(dir, "round2-full-nodes3-c16", "logs"), "coordinator-node1.log", nodeLogText)
	write("round2-full-nodes3-c16", "meta.txt", "commit: x\nexit: 0\n")
	write("round2-full-nodes3-c16", "result.json", good)
	write("round1-workers-nodes1-c4", "meta.txt", "exit: 0\n")
	write("round1-workers-nodes1-c4", "output.txt", loadTestOutput)
	write("round1-full-nodes3-c16", "meta.txt", "exit: 1\n") // failed
	write("round1-full-nodes3-c16", "result.json", good)
	write("round3-full-nodes3-c16", "meta.txt", "commit: x\n") // interrupted
	write("round1-full-nodes3-c16.unfinished-1", "meta.txt", "exit: 0\n")

	// Timed out: no result.json, but the output says how far it got.
	write("round3-full-nodes1-c64", "meta.txt", "exit: 3\n")
	write("round3-full-nodes1-c64", "output.txt",
		"2026/12/28 14:01:37 ceiling: FAILED: after 357 of 1500 jobs and 5.046s: poller-030: effect store lock timeout: database is locked\n")
	// Store mode has no logs directory.
	write("round1-store-nodes0-c8", "meta.txt", "exit: 0\n")
	write("round1-store-nodes0-c8", "result.json", `{"mode": "store", "jobs": 9, "jobs_per_second": 3}`)

	runs, err := loadRuns(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 4 {
		t.Fatalf("got %d runs, want the 3 finished ones and the timeout: %+v", len(runs), runs)
	}
	store, workers, full, timeout := runs[0], runs[1], runs[2], runs[3]
	if store.setup != (setup{modeStore, 0}) || store.concurrency != 8 || !near(store.res.JobsPerSec, 3) {
		t.Errorf("store mode run = %+v", store)
	}
	if got := timeout.failure(); got != "failed: effect store timeout after 357 of 1500 jobs and 5.046s" {
		t.Errorf("the timeout is described as %q", got)
	}
	if !timeout.timedOut || timeout.concurrency != 64 || workers.timedOut || full.timedOut {
		t.Errorf("only the C=64 run timed out, got %+v", runs)
	}
	if workers.setup != (setup{modeWorkers, 1}) || workers.concurrency != 4 || !near(workers.res.JobsPerSec, 2) {
		t.Errorf("load test run = %+v", workers)
	}
	if full.setup != (setup{modeFull, 3}) || full.round != 2 || full.concurrency != 16 || !near(full.res.JobsPerSec, 5) {
		t.Errorf("ceiling run = %+v", full)
	}
	// The snapshot started 7.517 s in and ended 7.648 s in.
	if len(full.snap.during) != 1 || !near(full.snap.before, 8) || !near(full.snap.after, 2) {
		t.Errorf("snapshot = %+v, want one, with 8 jobs/sec before it and 2 after", full.snap)
	}
}

// One timeout removes the median at that concurrency, however good the others.
func TestTimeoutsAreNotAveragedAway(t *testing.T) {
	runs := slices.Concat(
		runAt(modeFull, 1, 4, 100, 100, 100), runAt(modeFull, 1, 8, 95, 95, 95), runAt(modeFull, 1, 16, 300, 300),
		[]savedRun{{round: 3, setup: setup{modeFull, 1}, concurrency: 16, timedOut: true}},
		runAt(modeWorkers, 1, 16, 70),
	)
	if got, want := curve(runs, setup{modeFull, 1}), []point{{4, 100}, {8, 95}}; !slices.Equal(got, want) {
		t.Errorf("curve = %v, want %v", got, want)
	}
	var b strings.Builder
	printSummary(&b, runs)
	for _, want := range []string{
		"| 16 | 3 | | | failed: effect store timeout |",
		"ceiling about 100 jobs/sec: flat from C=4.",
		"not part of the verdict: C=16 (1 of 3 runs timed out).",
		"| 1 | 16 | 70.0 | 70.0 | none: effect store timeouts | |",
	} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("missing %q in:\n%s", want, b.String())
		}
	}
}

// Every row of a table must have as many cells as its header.
func TestSummaryTablesAreRegular(t *testing.T) {
	runs := slices.Concat(runAt(modeFull, 3, 4, 100), snapped(runAt(modeFull, 3, 8, 100), 90),
		[]savedRun{{round: 1, setup: setup{modeFull, 3}, concurrency: 16, timedOut: true}},
		runAt(modeStore, 0, 4, 500), runAt(modeCoordinator, 1, 4, 100), runAt(modeWorkers, 3, 4, 90), runAt(modeWorkers, 3, 16, 90), runAt(modeWorkers, 1, 4, 90))
	var b strings.Builder
	printSummary(&b, runs)
	printStoreComparison(&b, slices.Concat(runAt(modeStore, 0, 4, 500), runAt(modeStore, 0, 8, 500), runAt(modeStore, 0, 16, 500)), runs)
	want := 0
	for _, line := range strings.Split(b.String(), "\n") {
		if !strings.HasPrefix(line, "|") {
			want = 0
			continue
		}
		got := strings.Count(line, "|")
		if want == 0 {
			want = got
		}
		if got != want {
			t.Errorf("%d separators, want %d: %s", got, want, line)
		}
	}
}

func TestPrintSummary(t *testing.T) {
	runs := slices.Concat(
		runAt(modeFull, 1, 4, 100, 102, 98), snapped(runAt(modeFull, 1, 8, 104, 105, 106), 130),
		runAt(modeWorkers, 1, 4, 80, 81, 79),
	)
	var b strings.Builder
	printSummary(&b, runs)
	for _, want := range []string{
		"| **4** | **median** | | | **100.0** |",
		"| **8** | **median** | | | **105.0** (+5%) |",
		"ceiling about 105 jobs/sec: flat from C=4.",
		"The leader took a snapshot in 3 of 6 runs. Using only the time before it: at least 130 jobs/sec",
		"| at 0.0 s | 130 / – |",
		"| 1 | 4 | 80.0, 81.0, 79.0 | 80.0 | 100.0 | -20.0% **over the 15% limit** |",
	} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("missing %q in:\n%s", want, b.String())
		}
	}
}
