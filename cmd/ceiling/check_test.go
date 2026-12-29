package main

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"job-queue/internal/effects"
	"job-queue/internal/store"
	pb "job-queue/proto"
)

func TestCheckJobs(t *testing.T) {
	ok := jobRow{status: pb.JobStatus_COMPLETED, attempt: 1}
	tests := []struct {
		name string
		rows map[string]jobRow
		want string // part of the error; empty means none
	}{
		{"all completed", map[string]jobRow{"a": ok, "b": ok}, ""},
		{"still running", map[string]jobRow{"a": ok, "b": {status: pb.JobStatus_RUNNING, attempt: 1}}, "job b is RUNNING"},
		{"missing", map[string]jobRow{"a": ok}, "job b is missing"},
		{"completed after a requeue", map[string]jobRow{"a": ok, "b": {status: pb.JobStatus_COMPLETED, attempt: 2, rescues: 1}}, "rescues=1"},
		{"completed after a failure", map[string]jobRow{"a": ok, "b": {status: pb.JobStatus_COMPLETED, attempt: 2, retries: 1}}, "retries=1"},
		{"one too many", map[string]jobRow{"a": ok, "b": ok, "c": ok}, "3 jobs in the database"},
	}
	for _, tt := range tests {
		checkErr(t, tt.name, checkJobs([]string{"a", "b"}, tt.rows), tt.want)
	}
}

func TestCheckEffects(t *testing.T) {
	a, b, c := effects.Applied{JobID: "a"}, effects.Applied{JobID: "b"}, effects.Applied{JobID: "c"}
	tests := []struct {
		name    string
		applied []effects.Applied
		want    string
	}{
		{"one each", []effects.Applied{a, b}, ""},
		{"missing", []effects.Applied{a}, "job b has 0"},
		{"twice", []effects.Applied{a, b, b}, "job b has 2"},
		{"another job's", []effects.Applied{a, b, c}, "3 applied effects for 2 jobs"},
	}
	for _, tt := range tests {
		checkErr(t, tt.name, checkEffects([]string{"a", "b"}, tt.applied), tt.want)
	}
}

func checkErr(t *testing.T, name string, err error, want string) {
	t.Helper()
	switch {
	case want == "" && err != nil:
		t.Errorf("%s: unexpected error: %v", name, err)
	case want != "" && (err == nil || !strings.Contains(err.Error(), want)):
		t.Errorf("%s: got error %v, want one containing %q", name, err, want)
	}
}

// The queries must match the database a coordinator really writes.
func TestReadCoordinatorDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	st, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	done := &pb.Job{Id: "a", Payload: []byte("x"), Status: pb.JobStatus_COMPLETED, Attempt: 2, RetryCount: 3, RescueCount: 4}
	for _, j := range []*pb.Job{done, {Id: "b", Payload: []byte("x")}} {
		if err := st.Save(j); err != nil {
			t.Fatal(err)
		}
	}

	nodes, err := openNodes([]string{path})
	if err != nil {
		t.Fatal(err)
	}
	defer closeNodes(nodes)
	rows, err := nodes[0].jobs()
	if err != nil {
		t.Fatal(err)
	}
	if want := (jobRow{status: pb.JobStatus_COMPLETED, attempt: 2, retries: 3, rescues: 4}); len(rows) != 2 || rows["a"] != want {
		t.Errorf("rows = %+v, want a = %+v", rows, want)
	}
	if err := nodes[0].waitForCount(countAll, 2, 0); err != nil {
		t.Error(err)
	}
	if err := nodes[0].waitForCount(countCompleted, 1, 0); err != nil {
		t.Error(err)
	}
	if err := nodes[0].waitForCount(countCompleted, 2, time.Millisecond); err == nil {
		t.Error("waited for 2 COMPLETED jobs and found them, but there is only 1")
	}
}
