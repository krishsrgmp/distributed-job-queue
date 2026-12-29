package main

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"job-queue/internal/effects"
)

func TestMeasureStore(t *testing.T) {
	o := options{mode: modeStore, concurrency: 4, jobs: 60, effectsDir: t.TempDir()}
	r, err := measureStore(o)
	if err != nil {
		t.Fatal(err)
	}
	if r.Mode != modeStore || r.Nodes != 0 || r.Concurrency != 4 || r.Jobs != 60 || r.JobsPerSec <= 0 || r.StartedAt.IsZero() {
		t.Errorf("result = %+v", r)
	}
	if len(r.Steps) != 1 || r.Steps[0].Name != stepEffect || r.Steps[0].P50 <= 0 || r.Steps[0].P99 < r.Steps[0].P50 {
		t.Errorf("steps = %+v, want only a timed effect store", r.Steps)
	}
	if r.BusiestShare < 0.25 || r.BusiestShare > 1 {
		t.Errorf("busiest of 4 writers did %v of the work", r.BusiestShare)
	}
	if _, ok := r.Cores[self]; !ok || len(r.Cores) != 1 {
		t.Errorf("cores = %v, want only this process", r.Cores)
	}
	applied, err := effects.ReadApplied(o.effectsDir)
	if err != nil {
		t.Fatal(err)
	}
	if records, err := effects.ReadDir(o.effectsDir); len(applied) != 60 || err != nil || len(records) != 0 {
		t.Errorf("%d effects and %d records (%v), want 60 and none", len(applied), len(records), err)
	}

	// The directory now holds a store, so a second run in it would not be a new one.
	_, err = measureStore(o)
	checkErr(t, "used directory", err, "already exists")

	o.effectsDir, o.minWall = t.TempDir(), time.Hour
	_, err = measureStore(o)
	checkErr(t, "too short", err, "less than --min-wall")
}

// A job applied twice must fail the run, not count as a fast effect.
func TestStoreRunRejectsSecondEffect(t *testing.T) {
	applied, err := effects.OpenApplied(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer applied.Close()
	w := &poller{id: "w", applied: applied, jobs: &jobList{ids: []string{"a", "b", "a"}}}
	samples, _, _, err := runPollers([]*poller{w})
	checkErr(t, "job a twice", err, "job a already had an effect")
	if len(samples) != 2 {
		t.Errorf("%d samples, want the 2 that were applied", len(samples))
	}
}

// The summary finds this text in the output of a run that timed out.
func TestStoppedEarlyIsReadBack(t *testing.T) {
	err := stoppedEarly(9, 20, 5100*time.Millisecond, errStoreTimeout)
	if !errors.Is(err, errStoreTimeout) {
		t.Errorf("%v is no longer errStoreTimeout", err)
	}
	m := stoppedAfter.FindStringSubmatch("ceiling: FAILED: " + err.Error())
	if m == nil || m[1] != "after 9 of 20 jobs and 5.1s" {
		t.Errorf("read back %q", m)
	}
}

// With the store locked by someone else, a run must time out, not hang or pass.
func TestStoreModeTimeoutNamesTheBusiestShare(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	applied, err := effects.OpenApplied(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer applied.Close()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(dir, effects.AppliedFile))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	_, _, _, err = runPollers([]*poller{{id: "w", applied: applied, jobs: newJobList(1)}})
	if !errors.Is(err, errStoreTimeout) {
		t.Errorf("got %v, want errStoreTimeout", err)
	}
	m := stoppedAfter.FindStringSubmatch("FAILED: " + stoppedEarly(3, 9, time.Second, fmt.Errorf("%.0f%% by one writer: %w", 100., err)).Error())
	if m == nil || m[1] != "after 3 of 9 jobs and 1s: 100% by one writer" {
		t.Errorf("read back %q", m)
	}
}

func TestBusiestShare(t *testing.T) {
	did := func(n int) *poller { return &poller{samples: make([]sample, n)} }
	if got := busiestShare([]*poller{did(1), did(6), did(1)}); !near(got, 0.75) {
		t.Errorf("got %v, want 0.75", got)
	}
	if got := busiestShare([]*poller{did(0), did(0)}); got != 0 {
		t.Errorf("no effects: got %v, want 0", got)
	}
}

// withEffect gives runs an effect store step with this mean.
func withEffect(runs []savedRun, means ...float64) []savedRun {
	for i := range runs {
		runs[i].res.Steps = []stepStats{{Name: stepEffect, Mean: means[i], P50: means[i] / 2, P99: means[i] * 10}}
	}
	return runs
}

func TestPrintStoreComparison(t *testing.T) {
	store := slices.Concat(
		withEffect(runAt(modeStore, 0, 4, 900, 1000, 1100), 3, 4, 5),
		withEffect(runAt(modeStore, 0, 16, 500), 30))
	full := slices.Concat(
		withEffect(runAt(modeFull, 1, 4, 80, 70, 75), 20, 24, 22),
		withEffect(runAt(modeFull, 3, 4, 40), 36),
		[]savedRun{{round: 1, setup: setup{modeFull, 1}, concurrency: 16, timedOut: true}})
	var b strings.Builder
	printStoreComparison(&b, store, full)
	for _, want := range []string{
		"| 4 | store mode, no cluster | 1000.0 |  | 4.00 | 2.00 | 40.00 |",
		"| 4 | full mode, 1 node(s) | 75.0 | 13.3 times as fast | 22.00 | 11.00 | 220.00 |",
		"| 4 | full mode, 3 node(s) | 40.0 | 25.0 times as fast | 36.00 | 18.00 | 360.00 |",
		"| 16 | full mode, 1 node(s) | none: 1 of 1 runs timed out | | | | |",
		"| 16 | full mode, 3 node(s) | not run | | | | |",
	} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("missing %q in:\n%s", want, b.String())
		}
	}
}
