package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// Lines from a real node1 log.
const nodeLogText = `2026/12/28 19:46:59 coordinator: node node1 serving gRPC on 127.0.0.1:50051
2026-12-28T19:47:01.223-0500 [INFO]  raft: entering candidate state: node="Node at 127.0.0.1:51051 [Candidate]" term=2
2026-12-28T19:47:01.239-0500 [INFO]  raft: entering leader state: leader="Node at 127.0.0.1:51051 [Leader]"
2026/12/28 19:47:01 coordinator: became leader — reset heartbeats for 0 running job(s), workers have 10s to check in
2026-12-28T19:47:48.017-0500 [INFO]  raft: starting snapshot up to: index=258658
2026-12-28T19:47:48.017-0500 [INFO]  snapshot: creating new snapshot: path=/data/node1/raft/snapshots/2-258658-1798505268017.tmp
2026-12-28T19:47:48.075-0500 [INFO]  raft: compacting logs: from=1 to=248574
2026-12-28T19:47:48.148-0500 [INFO]  raft: snapshot complete up to: index=258658
`

func at(t *testing.T, clock string) time.Time {
	t.Helper()
	v, err := time.Parse(raftTime, "2026-12-28T"+clock+"-0500")
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func writeFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestLeaderSnapshots(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "coordinator-node1.log", nodeLogText)
	// Led first, then lost it; its snapshot is a follower's.
	writeFile(t, dir, "coordinator-node2.log",
		"2026-12-28T19:47:00.100-0500 [INFO]  raft: entering leader state: leader=node2\n"+
			"2026-12-28T19:47:30.000-0500 [INFO]  raft: starting snapshot up to: index=5\n"+
			"2026-12-28T19:47:30.010-0500 [INFO]  raft: snapshot complete up to: index=5\n")
	// Becomes leader only after the timed part has started.
	writeFile(t, dir, "coordinator-node3.log",
		"2026-12-28T19:49:00.000-0500 [INFO]  raft: entering leader state: leader=node3\n")

	got, err := leaderSnapshots(dir, at(t, "19:47:25.000"))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !got[0].start.Equal(at(t, "19:47:48.017")) ||
		!got[0].end.Equal(at(t, "19:47:48.148")) || got[0].compacted != 248574 {
		t.Errorf("got %+v, want node1's one snapshot", got)
	}
	if _, err := leaderSnapshots(dir, at(t, "19:46:00.000")); err == nil {
		t.Error("found a leader before any was elected")
	}
}

func TestFindSnapshotEffect(t *testing.T) {
	start := at(t, "12:00:00.000")
	snap := func(from, to time.Duration) snapshot {
		return snapshot{start: start.Add(from), end: start.Add(to), compacted: 7}
	}
	const sec = time.Second
	// 16.5 s: 100 a second, then a slow 8th second, then 40 a second. The last
	// half second has half as many.
	counts := []int{100, 100, 100, 100, 100, 100, 100, 10, 40, 40, 40, 40, 40, 40, 40, 40, 20}
	wall := 16*sec + sec/2

	tests := []struct {
		name          string
		snaps         []snapshot
		during        int
		earlier       int
		before, after float64
	}{
		{"none", nil, 0, 0, 0, 0},
		{"mid-run, leaving out the second it is in", []snapshot{snap(7*sec+200*time.Millisecond, 7*sec+300*time.Millisecond)}, 1, 0, 100, 40},
		{"on a whole second", []snapshot{snap(7*sec, 8*sec)}, 1, 0, 100, 40},
		{"too early for a before rate", []snapshot{snap(4900*time.Millisecond, 7900*time.Millisecond)}, 1, 0, 0, 40},
		{"too late for an after rate", []snapshot{snap(7*sec, 12*sec)}, 1, 0, 100, 0},
		{"never finished", []snapshot{{start: start.Add(7 * sec)}}, 1, 0, 100, 0},
		{"before the start", []snapshot{snap(-3*sec, -2*sec)}, 0, 1, 0, 0},
		{"after the end", []snapshot{snap(17*sec, 18*sec)}, 0, 0, 0, 0},
		{"two, measured around the first", []snapshot{snap(7*sec, 8*sec), snap(12*sec, 13*sec)}, 2, 0, 100, 40},
	}
	for _, tt := range tests {
		e := findSnapshotEffect(tt.snaps, start, wall, counts)
		if len(e.during) != tt.during || e.earlier != tt.earlier || !near(e.before, tt.before) || !near(e.after, tt.after) {
			t.Errorf("%s: got %d during, %d earlier, before %v, after %v; want %d, %d, %v, %v", tt.name,
				len(e.during), e.earlier, e.before, e.after, tt.during, tt.earlier, tt.before, tt.after)
		}
	}

	e := findSnapshotEffect([]snapshot{snap(-sec, 0), snap(7*sec, 8*sec), snap(12*sec, 13*sec)}, start, wall, counts)
	when, rates := e.cells()
	if when != "before the start; at 7.0 s, 7 log entries deleted; at 12.0 s, 7 log entries deleted" || rates != "100 / 40" {
		t.Errorf("cells = %q, %q", when, rates)
	}
}

// snapped is runAt for runs whose leader took a snapshot part way through.
func snapped(runs []savedRun, before float64) []savedRun {
	for i := range runs {
		runs[i].snap = snapshotEffect{during: []snapshot{{}}, before: before}
	}
	return runs
}

func TestCompareBeforeSnapshots(t *testing.T) {
	s := setup{modeCoordinator, 1}
	base := func() []savedRun {
		return slices.Concat(runAt(s.mode, 1, 16, 500), runAt(s.mode, 1, 32, 1000, 1000, 1000))
	}
	early := runAt(s.mode, 1, 64, 1050, 1050)
	early[0].snap.earlier = 1

	tests := []struct {
		name string
		runs []savedRun
		want string // empty means nothing to say
	}{
		{"no snapshots", slices.Concat(base(), runAt(s.mode, 1, 64, 1050)), ""},
		{"flat only because of the snapshot", slices.Concat(base(), snapped(runAt(s.mode, 1, 64, 1050, 1050), 1500)),
			"at least 1500 jobs/sec: still rising at the highest C. **This is a different verdict.**"},
		{"same verdict", slices.Concat(base(), snapped(runAt(s.mode, 1, 64, 1050), 1060)),
			"ceiling about 1060 jobs/sec: flat from C=32. The verdict is the same."},
		{"flat from a different C", slices.Concat(runAt(s.mode, 1, 16, 1000), runAt(s.mode, 1, 32, 1050), snapped(runAt(s.mode, 1, 32, 1050), 1300), runAt(s.mode, 1, 64, 1060)),
			"**It goes flat at a different C.**"},
		{"snapshot too early to use", slices.Concat(base(), snapped(runAt(s.mode, 1, 64, 1050), 0)),
			"(1 run(s) left out, with less than 5s before one): no verdict"},
		{"snapshot during the submits", slices.Concat(base(), early), "(1 run(s) left out, with less than 5s before one): ceiling about 1050"},
		{"nothing left to compare", slices.Concat(runAt(s.mode, 1, 32, 1000), snapped(runAt(s.mode, 1, 64, 1050), 0)), "no verdict"},
	}
	for _, tt := range tests {
		got := compareBeforeSnapshots(tt.runs, s)
		if (tt.want == "") != (got == "") || !strings.Contains(got, tt.want) {
			t.Errorf("%s: got %q, want it to contain %q", tt.name, got, tt.want)
		}
	}
}

// A snapshot must not stop the script from trying 128 pollers.
func TestRisingBeforeSnapshotCounts(t *testing.T) {
	runs := slices.Concat(runAt(modeCoordinator, 1, 32, 1000), snapped(runAt(modeCoordinator, 1, 64, 1050), 1500))
	if got := risingSetups(runs, 64); !slices.Equal(got, []setup{{modeCoordinator, 1}}) {
		t.Errorf("got %v, want coordinator mode on 1 node", got)
	}
}
