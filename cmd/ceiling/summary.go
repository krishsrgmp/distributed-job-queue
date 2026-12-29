package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	// modeWorkers is the cross-check: the load test with that many real workers
	// and no simulated work. It is measured by cmd/loadtest, not by this tool.
	modeWorkers = "workers"

	// flatGain: throughput is flat once doubling the pollers adds less than this.
	flatGain = 0.10

	// crossCheckLimit is the largest difference between full mode and real
	// workers that needs no explanation.
	crossCheckLimit = 0.15
)

// setup is what is being compared; every setup runs once per round.
type setup struct {
	mode  string
	nodes int
}

type savedRun struct {
	round       int
	setup       setup
	concurrency int
	timedOut    bool   // failed with exitStoreTimeout, so res is empty
	res         result // for modeWorkers, only Jobs, WallSec and JobsPerSec

	snap snapshotEffect // only for cmd/ceiling's own runs
}

var runName = regexp.MustCompile(`^round(\d+)-(coordinator|full|workers)-nodes(\d+)-c(\d+)$`)

// loadRuns reads every finished run in dir. A run is finished if its meta.txt
// says exit: 0, or exit: 3 for an effect store timeout. Renamed runs, such as
// <name>.unfinished-1, never match.
func loadRuns(dir string) ([]savedRun, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var runs []savedRun
	for _, e := range entries {
		m := runName.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		path := filepath.Join(dir, e.Name())
		meta, err := os.ReadFile(filepath.Join(path, "meta.txt"))
		if err != nil {
			continue
		}
		var r savedRun
		lines := strings.Split(string(meta), "\n")
		r.timedOut = slices.Contains(lines, fmt.Sprintf("exit: %d", exitStoreTimeout))
		if !r.timedOut && !slices.Contains(lines, "exit: 0") {
			continue
		}
		r.round, _ = strconv.Atoi(m[1]) // the pattern allows only digits
		r.setup.mode = m[2]
		r.setup.nodes, _ = strconv.Atoi(m[3])
		r.concurrency, _ = strconv.Atoi(m[4])
		if r.timedOut {
			runs = append(runs, r)
			continue
		}
		if r.setup.mode == modeWorkers {
			out, err := os.ReadFile(filepath.Join(path, "output.txt"))
			if err != nil {
				return nil, err
			}
			if r.res, err = parseLoadTest(string(out)); err != nil {
				return nil, fmt.Errorf("%s: %w", e.Name(), err)
			}
		} else {
			data, err := os.ReadFile(filepath.Join(path, "result.json"))
			if err != nil {
				return nil, err
			}
			if err := json.Unmarshal(data, &r.res); err != nil {
				return nil, fmt.Errorf("%s: %w", e.Name(), err)
			}
			snaps, err := leaderSnapshots(filepath.Join(path, "logs"), r.res.StartedAt)
			if err != nil {
				return nil, err
			}
			wall := time.Duration(r.res.WallSec * float64(time.Second))
			r.snap = findSnapshotEffect(snaps, r.res.StartedAt, wall, r.res.BySecond)
		}
		runs = append(runs, r)
	}
	return runs, nil
}

var (
	loadTestJobs = regexp.MustCompile(`(?m)^COMPLETED +: (\d+)$`)
	loadTestWall = regexp.MustCompile(`(?m)^wall-clock time +: (\S+)$`)
)

// parseLoadTest reads the load test's output. Throughput is calculated here from
// the wall-clock time, because the load test prints it with only one decimal.
func parseLoadTest(out string) (result, error) {
	jobs := loadTestJobs.FindStringSubmatch(out)
	wall := loadTestWall.FindStringSubmatch(out)
	if jobs == nil || wall == nil {
		return result{}, fmt.Errorf("no load test results in the output")
	}
	n, err := strconv.Atoi(jobs[1])
	if err != nil {
		return result{}, err
	}
	d, err := time.ParseDuration(wall[1])
	if err != nil {
		return result{}, err
	}
	if d <= 0 {
		return result{}, fmt.Errorf("wall-clock time is %s", d)
	}
	return result{Jobs: n, WallSec: d.Seconds(), JobsPerSec: float64(n) / d.Seconds()}, nil
}

func median(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	v = slices.Clone(v)
	slices.Sort(v)
	if mid := len(v) / 2; len(v)%2 == 1 {
		return v[mid]
	} else {
		return (v[mid-1] + v[mid]) / 2
	}
}

// point is a setup's median throughput at one concurrency.
type point struct {
	c    int
	rate float64
}

// curve returns a setup's points in order of concurrency. A concurrency where
// any run timed out has no point: a median of only the runs that got through
// would describe the lucky ones.
func curve(runs []savedRun, s setup) []point {
	return curveOf(runs, s, func(r savedRun) (float64, bool) { return r.res.JobsPerSec, true })
}

// curveBeforeSnapshots is curve using only the part of each run before the
// leader's first snapshot. A run without a usable part is left out, and so is a
// concurrency with no other run.
func curveBeforeSnapshots(runs []savedRun, s setup) []point {
	return curveOf(runs, s, savedRun.rateBeforeSnapshot)
}

// rateBeforeSnapshot is the whole run's rate if the leader took no snapshot. ok
// is false if it took one before the timed part or too soon into it.
func (r savedRun) rateBeforeSnapshot() (rate float64, ok bool) {
	switch {
	case r.snap.earlier > 0:
		return 0, false
	case len(r.snap.during) == 0:
		return r.res.JobsPerSec, true
	default:
		return r.snap.before, r.snap.before > 0
	}
}

func curveOf(runs []savedRun, s setup, rateOf func(savedRun) (float64, bool)) []point {
	rates := map[int][]float64{}
	for _, r := range runs {
		if r.setup != s {
			continue
		}
		if rate, ok := rateOf(r); ok {
			rates[r.concurrency] = append(rates[r.concurrency], rate)
		}
	}
	for _, r := range runs {
		if r.setup == s && r.timedOut {
			delete(rates, r.concurrency)
		}
	}
	var points []point
	for c, v := range rates {
		points = append(points, point{c: c, rate: median(v)})
	}
	slices.SortFunc(points, func(a, b point) int { return a.c - b.c })
	return points
}

// verdict is where a curve stops rising.
type verdict struct {
	flat bool
	from int     // if flat: the concurrency from which no doubling adds flatGain
	rate float64 // the highest median from there on, or the highest of all
}

// findCeiling looks at each doubling of the concurrency, starting from the last.
// The curve is flat if the last one adds less than flatGain, and it is flat from
// the first of the unbroken series of such doublings that ends there. An earlier
// flat stretch that rises again does not count. ok is false if the last two
// points are not a doubling, so there is nothing to judge.
func findCeiling(points []point) (v verdict, ok bool) {
	n := len(points)
	if n < 2 || points[n-1].c != 2*points[n-2].c {
		return verdict{}, false
	}
	first := n - 1
	for first > 0 && points[first].c == 2*points[first-1].c && gain(points[first-1], points[first]) < flatGain {
		first--
	}
	v.flat = first < n-1
	if v.flat {
		v.from = points[first].c
	} else {
		first = 0
	}
	for _, p := range points[first:] {
		v.rate = max(v.rate, p.rate)
	}
	return v, true
}

func gain(from, to point) float64 { return to.rate/from.rate - 1 }

func (v verdict) String() string {
	if v.flat {
		return fmt.Sprintf("ceiling about %.0f jobs/sec: flat from C=%d", v.rate, v.from)
	}
	return fmt.Sprintf("at least %.0f jobs/sec: still rising at the highest C", v.rate)
}

// setups lists the measured setups, without the cross-check, in a fixed order.
func setups(runs []savedRun) []setup {
	var out []setup
	for _, r := range runs {
		if r.setup.mode != modeWorkers && !slices.Contains(out, r.setup) {
			out = append(out, r.setup)
		}
	}
	slices.SortFunc(out, func(a, b setup) int {
		if d := strings.Compare(a.mode, b.mode); d != 0 {
			return d
		}
		return a.nodes - b.nodes
	})
	return out
}

// risingSetups returns the setups whose median still rises by flatGain or more
// from c/2 pollers to c, over whole runs or over the time before snapshots.
// Either is enough: a snapshot could hide a rise that a higher c would show.
func risingSetups(runs []savedRun, c int) []setup {
	var out []setup
	for _, s := range setups(runs) {
		if rises(curve(runs, s), c) || rises(curveBeforeSnapshots(runs, s), c) {
			out = append(out, s)
		}
	}
	return out
}

func rises(points []point, c int) bool {
	var half, full point
	for _, p := range points {
		switch p.c {
		case c / 2:
			half = p
		case c:
			full = p
		}
	}
	return half.rate > 0 && full.rate > 0 && gain(half, full) >= flatGain
}

// compareBeforeSnapshots says whether the verdict would be different with only
// the time before snapshots. It returns "" if no run had a snapshot.
func compareBeforeSnapshots(runs []savedRun, s setup) string {
	total, had, unusable := 0, 0, 0
	for _, r := range runs {
		if r.setup != s || r.timedOut {
			continue
		}
		total++
		if r.snap.earlier > 0 || len(r.snap.during) > 0 {
			had++
		}
		if _, ok := r.rateBeforeSnapshot(); !ok {
			unusable++
		}
	}
	if had == 0 {
		return ""
	}
	text := fmt.Sprintf("The leader took a snapshot in %d of %d runs. Using only the time before it", had, total)
	if unusable > 0 {
		text += fmt.Sprintf(" (%d run(s) left out, with less than %s before one)", unusable, minBefore)
	}
	wholeCurve, beforeCurve := curve(runs, s), curveBeforeSnapshots(runs, s)
	whole, wholeOK := findCeiling(wholeCurve)
	before, beforeOK := findCeiling(beforeCurve)
	switch {
	// The verdict is about the highest C. Without it, a shorter curve would
	// answer another question.
	case !beforeOK || beforeCurve[len(beforeCurve)-1].c != wholeCurve[len(wholeCurve)-1].c:
		return text + ": no verdict, because too few runs are left at the highest C or at half of it."
	case !wholeOK || before.flat != whole.flat:
		return fmt.Sprintf("%s: %s. **This is a different verdict.**", text, before)
	case before.from != whole.from:
		return fmt.Sprintf("%s: %s. **It goes flat at a different C.**", text, before)
	default:
		return fmt.Sprintf("%s: %s. The verdict is the same.", text, before)
	}
}

// printSummary prints every run, the medians, where each curve goes flat, and
// the cross-check, as Markdown tables.
func printSummary(w io.Writer, runs []savedRun) {
	slices.SortStableFunc(runs, func(a, b savedRun) int {
		if d := a.concurrency - b.concurrency; d != 0 {
			return d
		}
		return a.round - b.round
	})

	for _, s := range setups(runs) {
		points := curve(runs, s)
		fmt.Fprintf(w, "## %s mode, %d node(s)\n\n", s.mode, s.nodes)
		steps := []string{"PollJob", "CompleteJob"}
		if s.mode == modeFull {
			steps = []string{"PollJob", "record file", "effect store", "CompleteJob"}
		}
		fmt.Fprintf(w, "| C | Round | Jobs | Wall (s) | Jobs/sec | By quarter | Leader snapshot | Before / after it (jobs/sec) |")
		for _, name := range steps {
			fmt.Fprintf(w, " %s p50 / p99 (ms) |", name)
		}
		fmt.Fprintf(w, " Cores: ceiling | Cores: node1, node2, node3 |\n|%s\n", strings.Repeat("---|", 10+len(steps)))

		var dropped []string
		for _, c := range concurrencies(runs, s) {
			total, timedOut := 0, 0
			for _, r := range runs {
				if r.setup != s || r.concurrency != c {
					continue
				}
				total++
				if r.timedOut {
					timedOut++
					fmt.Fprintf(w, "| %d | %d | | | failed: effect store timeout | | | |%s | |\n", c, r.round, strings.Repeat(" |", len(steps)))
					continue
				}
				fmt.Fprintf(w, "| %d | %d | %d | %.3f | %.1f | %.0f, %.0f, %.0f, %.0f |", c, r.round, r.res.Jobs,
					r.res.WallSec, r.res.JobsPerSec, r.res.Quarters[0], r.res.Quarters[1], r.res.Quarters[2], r.res.Quarters[3])
				when, rates := r.snap.cells()
				fmt.Fprintf(w, " %s | %s |", when, rates)
				for _, name := range steps {
					st := r.res.step(name)
					fmt.Fprintf(w, " %.2f / %.2f |", st.P50, st.P99)
				}
				var nodes []string
				for n := 1; n <= s.nodes; n++ {
					nodes = append(nodes, fmt.Sprintf("%.2f", r.res.Cores[fmt.Sprintf("node%d", n)]))
				}
				fmt.Fprintf(w, " %.2f | %s |\n", r.res.Cores[self], strings.Join(nodes, ", "))
			}

			i := slices.IndexFunc(points, func(p point) bool { return p.c == c })
			if i < 0 {
				dropped = append(dropped, fmt.Sprintf("C=%d (%d of %d runs timed out)", c, timedOut, total))
				continue
			}
			p := points[i]
			change := ""
			if i > 0 && p.c == 2*points[i-1].c {
				change = fmt.Sprintf(" (%+.0f%%)", 100*gain(points[i-1], p))
			}
			fmt.Fprintf(w, "| **%d** | **median** | | | **%.1f**%s | | | |", p.c, p.rate, change)
			for _, name := range steps {
				var p50, p99 []float64
				for _, r := range runs {
					if r.setup == s && r.concurrency == p.c {
						p50 = append(p50, r.res.step(name).P50)
						p99 = append(p99, r.res.step(name).P99)
					}
				}
				fmt.Fprintf(w, " %.2f / %.2f |", median(p50), median(p99))
			}
			fmt.Fprintln(w, " | |")
		}
		if v, ok := findCeiling(points); ok {
			fmt.Fprintf(w, "\n%s.\n\n", v)
		} else {
			fmt.Fprintf(w, "\nNo verdict: the two highest C with a median are not a doubling.\n\n")
		}
		if text := compareBeforeSnapshots(runs, s); text != "" {
			fmt.Fprintf(w, "%s\n\n", text)
		}
		if len(dropped) > 0 {
			fmt.Fprintf(w, "No median, so not part of the verdict: %s.\n\n", strings.Join(dropped, ", "))
		}
	}
	printCrossCheck(w, runs)
}

// concurrencies lists every C a setup was run at, in order, timed out or not.
func concurrencies(runs []savedRun, s setup) []int {
	var out []int
	for _, r := range runs {
		if r.setup == s && !slices.Contains(out, r.concurrency) {
			out = append(out, r.concurrency)
		}
	}
	slices.Sort(out)
	return out
}

func (r result) step(name string) stepStats {
	for _, s := range r.Steps {
		if s.Name == name {
			return s
		}
	}
	return stepStats{}
}

func printCrossCheck(w io.Writer, runs []savedRun) {
	fmt.Fprintf(w, "## Cross-check: real workers against full mode\n\n")
	fmt.Fprintln(w, "| Nodes | Workers or pollers | Real workers, each run (jobs/sec) | Median | Full mode median | Difference |")
	fmt.Fprintln(w, "|---|---|---|---|---|---|")
	for _, nodes := range []int{1, 3} {
		full := map[int]float64{}
		for _, p := range curve(runs, setup{modeFull, nodes}) {
			full[p.c] = p.rate
		}
		s := setup{modeWorkers, nodes}
		for _, p := range curve(runs, s) {
			var each []string
			for _, r := range runs {
				if r.setup == s && r.concurrency == p.c {
					each = append(each, fmt.Sprintf("%.1f", r.res.JobsPerSec))
				}
			}
			fmt.Fprintf(w, "| %d | %d | %s | %.1f | ", nodes, p.c, strings.Join(each, ", "), p.rate)
			if full[p.c] == 0 {
				if slices.Contains(concurrencies(runs, setup{modeFull, nodes}), p.c) {
					fmt.Fprintln(w, "none: effect store timeouts | |")
				} else {
					fmt.Fprintln(w, "not run | |")
				}
				continue
			}
			diff := p.rate/full[p.c] - 1
			note := ""
			if diff > crossCheckLimit || diff < -crossCheckLimit {
				note = " **over the 15% limit**"
			}
			fmt.Fprintf(w, "%.1f | %+.1f%%%s |\n", full[p.c], 100*diff, note)
		}
	}
}
