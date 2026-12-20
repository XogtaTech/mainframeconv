package main

import (
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// runStats measures one conversion and reports what it cost: wall-clock time,
// throughput, how much of the machine's CPU was actually used, and the high
// water mark of memory. A mainframe extract is a capacity-planning question as
// much as a correctness one — "will the nightly batch fit in the window, and in
// the container's memory limit" — and that is unanswerable from a record count
// alone.
//
// The report goes to stderr, so it never contaminates `-out -` piped to another
// process, and it is printed only when a conversion actually ran and succeeded.
type runStats struct {
	enabled  bool
	start    time.Time
	dataPath string
	shards   int

	records int
	done    bool
}

func newRunStats(enabled bool, dataPath string, shards int) *runStats {
	if shards < 1 {
		shards = 1
	}
	return &runStats{enabled: enabled, start: time.Now(), dataPath: dataPath, shards: shards}
}

// finished records a successful conversion of n records. Until it is called
// nothing is reported, so the error paths and the non-converting modes
// (-version, -reclen-only) stay silent.
func (s *runStats) finished(n int) {
	if s == nil {
		return
	}
	s.records, s.done = n, true
}

func (s *runStats) report(w io.Writer) {
	if s == nil || !s.enabled || !s.done {
		return
	}
	elapsed := time.Since(s.start)
	secs := elapsed.Seconds()

	var b strings.Builder
	fmt.Fprintf(&b, "stats: %s records in %s", humanCount(int64(s.records)), humanDuration(elapsed))
	if secs > 0 {
		fmt.Fprintf(&b, " — %s rec/s", humanCount(int64(float64(s.records)/secs)))
	}
	if n, ok := inputSize(s.dataPath); ok {
		fmt.Fprintf(&b, ", %s read", humanBytes(uint64(n))) // #nosec G115 -- a file size, never negative
		if secs > 0 {
			fmt.Fprintf(&b, " (%s/s)", humanBytes(uint64(float64(n)/secs)))
		}
	}
	b.WriteByte('\n')

	fmt.Fprintf(&b, "stats: cpu %d cores, GOMAXPROCS %d, %d shard%s",
		runtime.NumCPU(), runtime.GOMAXPROCS(0), s.shards, plural(s.shards))
	if cpu, ok := processCPUTime(); ok {
		fmt.Fprintf(&b, " — %s cpu time", humanDuration(cpu))
		if secs > 0 {
			fmt.Fprintf(&b, ", %.0f%% of one core", cpu.Seconds()/secs*100)
		}
	}
	b.WriteByte('\n')

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	b.WriteString("stats: memory")
	if rss, ok := peakRSSBytes(); ok {
		fmt.Fprintf(&b, " peak RSS %s,", humanBytes(rss))
	}
	fmt.Fprintf(&b, " go heap %s in use, %s allocated in total\n",
		humanBytes(ms.HeapInuse), humanBytes(ms.TotalAlloc))

	fmt.Fprint(w, b.String())
}

// inputSize returns the size of the data file, or false when it is a pipe and
// there is nothing to measure.
func inputSize(path string) (int64, bool) {
	if path == "" || path == "-" {
		return 0, false
	}
	fi, err := os.Stat(path)
	if err != nil || !fi.Mode().IsRegular() {
		return 0, false
	}
	return fi.Size(), true
}

func plural(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

// humanDuration keeps three significant figures at any scale, so a 40ms run and
// a four-hour run are both readable.
func humanDuration(d time.Duration) string {
	switch {
	case d < time.Millisecond:
		return d.Round(time.Microsecond).String()
	case d < time.Second:
		return d.Round(100 * time.Microsecond).String()
	case d < time.Minute:
		return d.Round(10 * time.Millisecond).String()
	default:
		return d.Round(time.Second).String()
	}
}

func humanBytes(n uint64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := uint64(unit), 0
	for v := n / unit; v >= unit && exp < 4; v /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTP"[exp])
}

// humanCount groups thousands so a record count is readable at a glance.
func humanCount(n int64) string {
	s := strconv.FormatInt(n, 10)
	neg := strings.HasPrefix(s, "-")
	if neg {
		s = s[1:]
	}
	var out []byte
	for i, c := range []byte(s) {
		if i > 0 && (len(s)-i)%3 == 0 {
			out = append(out, ',')
		}
		out = append(out, c)
	}
	if neg {
		return "-" + string(out)
	}
	return string(out)
}
