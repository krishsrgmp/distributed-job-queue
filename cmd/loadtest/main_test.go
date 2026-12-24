package main

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"job-queue/internal/store"
	pb "job-queue/proto"
)

// tempDB writes jobs into a real node database and opens it the way the tool
// does.
func tempDB(t *testing.T, jobs map[string]pb.JobStatus) *sql.DB {
	t.Helper()
	path := filepath.Join(t.TempDir(), "jobs.db")
	st, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	for id, s := range jobs {
		if err := st.Save(&pb.Job{Id: id, Payload: []byte("p"), Status: s}); err != nil {
			t.Fatal(err)
		}
	}
	dbs := openDBs(path)
	t.Cleanup(func() { closeDBs(dbs) })
	return dbs[0]
}

func submittedAt(at time.Time, ids ...string) map[string]time.Time {
	m := map[string]time.Time{}
	for _, id := range ids {
		m[id] = at
	}
	return m
}

func TestOnlyCompletedAndPermanentlyFailedAreTerminal(t *testing.T) {
	jobs := map[string]pb.JobStatus{"not-ours": pb.JobStatus_COMPLETED}
	submitted := map[string]time.Time{}
	for n, name := range pb.JobStatus_name {
		jobs[name] = pb.JobStatus(n)
		submitted[name] = time.Now()
	}
	db := tempDB(t, jobs)

	finished := map[string]outcome{}
	n, err := scanTerminal(db, submitted, finished, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 || len(finished) != 2 {
		t.Fatalf("scan added %d, finished = %v; want exactly the two terminal jobs", n, finished)
	}
	for _, s := range []pb.JobStatus{pb.JobStatus_COMPLETED, pb.JobStatus_PERMANENTLY_FAILED} {
		if got, ok := finished[s.String()]; !ok || got.status != s {
			t.Errorf("job %s: recorded %v (found %v)", s, got.status, ok)
		}
	}
}

// Nodes apply the same job at slightly different times. It counts once, at the
// time it was first seen.
func TestScanCountsAJobOnceAcrossNodes(t *testing.T) {
	first := tempDB(t, map[string]pb.JobStatus{"a": pb.JobStatus_COMPLETED, "b": pb.JobStatus_RUNNING})
	second := tempDB(t, map[string]pb.JobStatus{"a": pb.JobStatus_COMPLETED, "b": pb.JobStatus_PERMANENTLY_FAILED})
	t0 := time.Now()
	submitted := submittedAt(t0, "a", "b")
	finished := map[string]outcome{}

	if n := scanTerminalAll([]*sql.DB{first, second}, submitted, finished, t0); n != 2 {
		t.Fatalf("first scan added %d, want 2", n)
	}
	if n := scanTerminalAll([]*sql.DB{first, second}, submitted, finished, t0.Add(time.Minute)); n != 0 {
		t.Fatalf("second scan added %d, want 0", n)
	}
	if !finished["a"].at.Equal(t0) || finished["b"].status != pb.JobStatus_PERMANENTLY_FAILED {
		t.Fatalf("finished = %v", finished)
	}
}

// 3 COMPLETED and 1 PERMANENTLY_FAILED in 8 s: the two are counted apart, and
// throughput and latency cover all four, as the output says.
func TestReportSeparatesPermanentlyFailed(t *testing.T) {
	t0 := time.Now()
	finished := map[string]outcome{
		"a": {pb.JobStatus_COMPLETED, t0.Add(1 * time.Second)},
		"b": {pb.JobStatus_COMPLETED, t0.Add(2 * time.Second)},
		"c": {pb.JobStatus_COMPLETED, t0.Add(4 * time.Second)},
		"d": {pb.JobStatus_PERMANENTLY_FAILED, t0.Add(8 * time.Second)},
	}
	r := summarize(t0, t0.Add(time.Hour), submittedAt(t0, "a", "b", "c", "d"), finished, false)
	var b strings.Builder
	r.print(&b)
	for _, want := range []string{
		"jobs submitted      : 4\n",
		"COMPLETED           : 3\n",
		"PERMANENTLY_FAILED  : 1\n",
		"all jobs reached a terminal state",
		"wall-clock time     : 8s\n",
		"throughput and latency include COMPLETED and PERMANENTLY_FAILED jobs",
		"throughput          : 0.5 jobs/sec\n",
		"latency min / max   : 1000 ms / 8000 ms\n",
	} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("output lacks %q:\n%s", want, b.String())
		}
	}
}

func TestReportTimedOut(t *testing.T) {
	t0 := time.Now()
	for finishedJobs, want := range map[int]string{
		0: "TIMED OUT after 1m0s (3 still unfinished)",
		1: "TIMED OUT after 1m0s (2 still unfinished)",
	} {
		finished := map[string]outcome{}
		for i := 0; i < finishedJobs; i++ {
			finished[fmt.Sprint(i)] = outcome{pb.JobStatus_COMPLETED, t0.Add(time.Second)}
		}
		r := summarize(t0, t0.Add(time.Minute), submittedAt(t0, "0", "1", "2"), finished, true)
		r.timeout = time.Minute
		var b strings.Builder
		r.print(&b)
		if !strings.Contains(b.String(), want) || r.wall != time.Minute {
			t.Errorf("%d finished: wall %s, output:\n%s", finishedJobs, r.wall, b.String())
		}
	}
}
