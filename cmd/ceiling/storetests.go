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
)

// storeTest is one run of scripts/store.sh. label is its setup, such as
// "c1-flushers2" or "c4-pause31.5ms".
type storeTest struct {
	round   int
	label   string
	failure string // set if it timed out, and res is then empty
	res     result
}

var storeTestName = regexp.MustCompile(`^round(\d+)-(c\d+-\S+)$`)

// loadStoreTests reads every finished run in dir, in order of setup and round.
func loadStoreTests(dir string) ([]storeTest, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var runs []storeTest
	for _, e := range entries {
		m := storeTestName.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		path := filepath.Join(dir, e.Name())
		meta, err := os.ReadFile(filepath.Join(path, "meta.txt"))
		if err != nil {
			return nil, err
		}
		r := storeTest{label: m[2]}
		r.round, _ = strconv.Atoi(m[1]) // the pattern allows only digits
		lines := strings.Split(string(meta), "\n")
		switch {
		case slices.Contains(lines, fmt.Sprintf("exit: %d", exitStoreTimeout)):
			out, err := os.ReadFile(filepath.Join(path, "output.txt"))
			if err != nil {
				return nil, err
			}
			r.failure = "failed: effect store timeout"
			if m := stoppedAfter.FindSubmatch(out); m != nil {
				r.failure += " " + string(m[1])
			}
		case slices.Contains(lines, "exit: 0"):
			data, err := os.ReadFile(filepath.Join(path, "result.json"))
			if err != nil {
				return nil, err
			}
			if err := json.Unmarshal(data, &r.res); err != nil {
				return nil, fmt.Errorf("%s: %w", e.Name(), err)
			}
		default:
			continue
		}
		runs = append(runs, r)
	}
	slices.SortStableFunc(runs, func(a, b storeTest) int {
		if d := strings.Compare(a.label, b.label); d != 0 {
			return d
		}
		return a.round - b.round
	})
	return runs, nil
}

// printStoreTests prints every run and the medians per setup. As in the other
// summary, a setup where any run timed out has no median.
func printStoreTests(w io.Writer, runs []storeTest) {
	fmt.Fprintln(w, "| Setup | Round | Effects/sec | Effect step p50 (ms) | Mean (ms) | p99 (ms) | Average pause (ms) | Busiest writer | Flushes/sec, each flusher |")
	fmt.Fprintln(w, "|---|---|---|---|---|---|---|---|---|")
	for i := 0; i < len(runs); {
		end := i
		for end < len(runs) && runs[end].label == runs[i].label {
			end++
		}
		group := runs[i:end]
		i = end

		var rate, p50, mean, p99, pause []float64
		for _, r := range group {
			if r.failure != "" {
				fmt.Fprintf(w, "| %s | %d | %s | | | | | | |\n", r.label, r.round, r.failure)
				continue
			}
			st := r.res.step(stepEffect)
			fmt.Fprintf(w, "| %s | %d | %.1f | %.2f | %.2f | %.2f | %.2f | %.0f%% | %s |\n", r.label, r.round,
				r.res.JobsPerSec, st.P50, st.Mean, st.P99, r.res.PauseMS, 100*r.res.BusiestShare, joinRates(r.res.Flushes))
			rate, p50, mean = append(rate, r.res.JobsPerSec), append(p50, st.P50), append(mean, st.Mean)
			p99, pause = append(p99, st.P99), append(pause, r.res.PauseMS)
		}
		if len(rate) < len(group) {
			fmt.Fprintf(w, "| **%s** | **median** | none: %d of %d runs timed out | | | | | | |\n", group[0].label, len(group)-len(rate), len(group))
			continue
		}
		fmt.Fprintf(w, "| **%s** | **median** | **%.1f** | **%.2f** | **%.2f** | **%.2f** | %.2f | | |\n", group[0].label,
			median(rate), median(p50), median(mean), median(p99), median(pause))
	}
}
