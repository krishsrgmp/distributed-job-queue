package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"job-queue/internal/effects"
	pb "job-queue/proto"
)

// Why an execution's effect was not applied. Every case is the same shape, two
// successful executions and one applied effect, so the check must pass in all
// of them and only the label may differ.
func TestEffectNotAppliedLabel(t *testing.T) {
	const (
		job   = "f273834a-aca8-4d41-9d39-fef76bdc2572"
		other = "0d6c1f52-0000-4000-8000-000000000000"
		lost  = "33a10ca5-9100-4edc-9da6-586623f0d2a1"
		won   = "2caaeee3-6541-4a4a-922d-cc71bb9d5060"
		pre   = "[c9f4f70d] 2026/12/21 21:33:21 "

		received = pre + "worker: received job id=" + job + ` payload="chaos-109" retries=0 attempt=1` + "\n" +
			pre + "worker: executing job id=" + job + " attempt=1 (simulated work for 2.182s)\n"
		recorded = pre + "worker: side effect recorded job id=" + job + " execution=" + lost + " outcome=success retries=0\n"
		already  = pre + "worker: effect already applied job id=" + job + " by execution=" + won + " (worker e428663e, attempt 2); not applied again\n"
		storeErr = pre + "worker: ERROR — effect for job id=" + job + " attempt=1 not applied: database is locked\n"
		nextJob  = pre + "worker: received job id=" + other + ` payload="chaos-110" retries=0 attempt=1` + "\n"
		again    = pre + "worker: received job id=" + job + ` payload="chaos-109" retries=0 attempt=3` + "\n"
		otherHit = pre + "worker: effect already applied job id=" + other + " by execution=e9 (worker e428663e, attempt 2); not applied again\n"
	)
	killedAt := time.Date(2026, 12, 21, 21, 33, 23, 0, time.UTC)
	before, after := killedAt.Add(-time.Second), killedAt.Add(3*time.Minute)

	for _, c := range []struct {
		name    string
		log     string
		killed  bool
		applied time.Time // when the winning effect was applied
		want    string
	}{
		{"f273834a: killed before logging even the record", received, true, after, labelKilledBefore},
		{"10fb88dc: killed after logging the record", received + recorded, true, after, labelKilledBefore},
		{"logged already applied", received + recorded + already, false, before, labelAlreadyApplied},
		{"logged already applied, then killed", received + recorded + already, true, before, labelAlreadyApplied},
		{"killed, but the effect was there first", received + recorded, true, before, labelUnexplained},
		{"never killed, no line", received + recorded, false, after, labelUnexplained},
		{"already applied, but for another job", received + recorded + nextJob + otherHit, false, before, labelUnexplained},
		{"already applied, but for a later run of the job", received + recorded + again + already, false, before, labelUnexplained},
		{"killed later, on another job", received + recorded + nextJob, true, after, labelUnexplained},
		{"store error", received + recorded + storeErr, false, after, labelStoreError},
		{"store error, then killed", received + recorded + storeErr, true, after, labelStoreError},
		{"no log", "", false, after, labelUnexplained},
	} {
		t.Run(c.name, func(t *testing.T) {
			w9 := &proc{role: "worker-9", log: filepath.Join(t.TempDir(), "worker-9.log")}
			w54 := &proc{role: "worker-54"}
			if err := os.WriteFile(w9.log, []byte(c.log), 0o644); err != nil {
				t.Fatal(err)
			}
			if c.killed {
				w9.killedAt = killedAt
			}
			h := &harness{
				cl:        &cluster{workers: []*proc{w9, w54}},
				workerIDs: map[*proc]string{w9: "c9f4f70d", w54: "e428663e"},
				submitted: []string{job},
			}
			r := h.checkEffects(&state{
				ref: []row{{ID: job, Status: pb.JobStatus_COMPLETED, Attempt: 2}},
				records: []effects.Record{
					{JobID: job, WorkerID: "c9f4f70d", ExecutionID: lost, Outcome: effects.OutcomeSuccess},
					{JobID: job, WorkerID: "e428663e", ExecutionID: won, Outcome: effects.OutcomeSuccess},
				},
				applied: []effects.Applied{{JobID: job, ExecutionID: won, WorkerID: "e428663e", Attempt: 2, AtUnixNano: c.applied.UnixNano()}},
			})
			if !r.pass {
				t.Errorf("the label changed the verdict: %v", r.evidence)
			}
			if got := labelOf(t, r, lost); got != c.want {
				t.Errorf("label = %q, want %q", got, c.want)
			}
			if got := labelOf(t, r, won); got != "effect APPLIED" {
				t.Errorf("winner's label = %q", got)
			}
		})
	}
}

// labelOf returns what the evidence says about one execution.
func labelOf(t *testing.T, r result, execution string) string {
	t.Helper()
	for _, e := range r.evidence {
		if _, label, ok := strings.Cut(e, "execution="+execution+"  "); ok {
			return label
		}
	}
	t.Fatalf("no evidence line for execution %s: %v", execution, r.evidence)
	return ""
}
