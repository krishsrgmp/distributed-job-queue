package main

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// minBefore is the shortest time before a snapshot that gives a usable rate.
const minBefore = 5 * time.Second

// snapshot is one Raft snapshot, from a coordinator's log. After writing it, Raft
// deletes the log entries it covers, except the newest 10,240.
type snapshot struct {
	start, end time.Time // end is zero if it had not finished when the log ended
	compacted  int       // log entries deleted
}

// nodeLog is what one coordinator's log says about leadership and snapshots.
type nodeLog struct {
	leaderSince []time.Time
	snapshots   []snapshot
}

const raftTime = "2006-01-02T15:04:05.000-0700"

var compacting = regexp.MustCompile(`from=(\d+) to=(\d+)`)

func parseNodeLog(path string) (nodeLog, error) {
	f, err := os.Open(path)
	if err != nil {
		return nodeLog{}, err
	}
	defer f.Close()

	var l nodeLog
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		stamp, msg, ok := strings.Cut(sc.Text(), " ")
		if !ok || !strings.Contains(msg, "raft: ") {
			continue
		}
		leader := strings.Contains(msg, "raft: entering leader state")
		starting := strings.Contains(msg, "raft: starting snapshot up to")
		compact := strings.Contains(msg, "raft: compacting logs")
		complete := strings.Contains(msg, "raft: snapshot complete up to")
		if !leader && !starting && !compact && !complete {
			continue
		}
		at, err := time.Parse(raftTime, stamp)
		if err != nil {
			return l, fmt.Errorf("%s: %w", path, err)
		}
		switch n := len(l.snapshots) - 1; {
		case leader:
			l.leaderSince = append(l.leaderSince, at)
		case starting:
			l.snapshots = append(l.snapshots, snapshot{start: at})
		case n < 0:
			return l, fmt.Errorf("%s: a snapshot ends that never started: %q", path, sc.Text())
		case compact:
			m := compacting.FindStringSubmatch(msg)
			if m == nil {
				return l, fmt.Errorf("%s: cannot read %q", path, sc.Text())
			}
			from, _ := strconv.Atoi(m[1]) // the pattern allows only digits
			to, _ := strconv.Atoi(m[2])
			l.snapshots[n].compacted = to - from + 1
		case complete:
			l.snapshots[n].end = at
		}
	}
	if err := sc.Err(); err != nil {
		return l, fmt.Errorf("%s: %w", path, err)
	}
	return l, nil
}

// leaderSnapshots returns the snapshots of the node that led when the timed part
// started: the last one to have become leader by then.
func leaderSnapshots(logDir string, start time.Time) ([]snapshot, error) {
	paths, err := filepath.Glob(filepath.Join(logDir, "coordinator-*.log"))
	if err != nil {
		return nil, err
	}
	var leader nodeLog
	var since time.Time
	for _, path := range paths {
		l, err := parseNodeLog(path)
		if err != nil {
			return nil, err
		}
		for _, at := range l.leaderSince {
			if !at.After(start) && at.After(since) {
				leader, since = l, at
			}
		}
	}
	if since.IsZero() {
		return nil, fmt.Errorf("%s: no coordinator says it was leader at %s", logDir, start.Format(raftTime))
	}
	return leader.snapshots, nil
}

// snapshotEffect is what the leader's snapshots say about one run.
type snapshotEffect struct {
	earlier int           // snapshots that started before the timed part
	during  []snapshot    // snapshots that started during it
	at      time.Duration // when the first of those started, since the start

	// before and after are jobs/sec up to the first snapshot during the timed
	// part, and from its end. 0 means there was too little time to say.
	before, after float64
}

// findSnapshotEffect uses the whole seconds that ended before the snapshot
// started, and those that began after it finished. The seconds in between, and
// the last one if the run ended part way through it, are counted by their real
// length or not at all.
func findSnapshotEffect(snaps []snapshot, start time.Time, wall time.Duration, bySecond []int) snapshotEffect {
	var e snapshotEffect
	for _, s := range snaps {
		switch {
		case s.start.Before(start):
			e.earlier++
		case s.start.Before(start.Add(wall)):
			e.during = append(e.during, s)
		}
	}
	if len(e.during) == 0 {
		return e
	}
	first := e.during[0]
	e.at = first.start.Sub(start)
	if e.at >= minBefore {
		n := int(e.at / time.Second)
		e.before = float64(sumInts(bySecond[:n])) / float64(n)
	}
	if !first.end.IsZero() {
		n := int((first.end.Sub(start) + time.Second - 1) / time.Second) // rounded up
		if left := wall - time.Duration(n)*time.Second; left >= minBefore {
			e.after = float64(sumInts(bySecond[n:])) / left.Seconds()
		}
	}
	return e
}

func sumInts(v []int) int {
	total := 0
	for _, n := range v {
		total += n
	}
	return total
}

// cells are the summary's two columns about snapshots.
func (e snapshotEffect) cells() (when, rates string) {
	var parts []string
	if e.earlier > 0 {
		parts = append(parts, "before the start")
	}
	for i, s := range e.during {
		// Later snapshots are placed relative to the first.
		at := e.at + s.start.Sub(e.during[0].start)
		text := fmt.Sprintf("at %.1f s", at.Seconds())
		if s.compacted > 0 {
			text += fmt.Sprintf(", %d log entries deleted", s.compacted)
		}
		if i == 0 {
			rates = rateOrDash(e.before) + " / " + rateOrDash(e.after)
		}
		parts = append(parts, text)
	}
	if len(parts) == 0 {
		return "no", ""
	}
	return strings.Join(parts, "; "), rates
}

func rateOrDash(rate float64) string {
	if rate == 0 {
		return "–"
	}
	return fmt.Sprintf("%.0f", rate)
}
