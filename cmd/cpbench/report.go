package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

var roundSuffix = regexp.MustCompile(`-r\d+$`)

type row struct {
	ops, p50, p95, p99, setP99, hit, cpu, rss float64
	server                                    map[string]float64
	errors                                    uint64
}

func median(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	if len(s)%2 == 1 {
		return s[len(s)/2]
	}
	return (s[len(s)/2-1] + s[len(s)/2]) / 2
}

// resources is written next to each result by scripts/bench.ps1: server
// process CPU seconds and peak working set during the measured run.
type resources struct {
	CPUSeconds  float64 `json:"cpu_seconds"`
	WallSeconds float64 `json:"wall_seconds"`
	PeakRSSMiB  float64 `json:"peak_rss_mib"`
	Processes   int     `json:"processes"`
	// Server holds deltas of CachePilot server counters over the measured run.
	Server map[string]float64 `json:"server"`
}

func printReport(dir string) error {
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return err
	}
	sort.Strings(files)
	groups := map[string][]row{}
	fmt.Println("### Individual runs")
	fmt.Println()
	fmt.Println("| Run | ops/s | GET p50 µs | GET p95 µs | GET p99 µs | SET p99 µs | hit ratio | server CPU (cores) | peak RSS MiB | errors |")
	fmt.Println("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	for _, f := range files {
		if strings.HasSuffix(f, ".res.json") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		var r Result
		if err := json.Unmarshal(b, &r); err != nil || r.Name == "" {
			continue
		}
		cpu, rss := "–", "–"
		var srv map[string]float64
		if rb, err := os.ReadFile(strings.TrimSuffix(f, ".json") + ".res.json"); err == nil {
			var res resources
			if json.Unmarshal(rb, &res) == nil && res.WallSeconds > 0 {
				srv = res.Server
				cpu = fmt.Sprintf("%.2f", res.CPUSeconds/res.WallSeconds)
				rss = fmt.Sprintf("%.0f", res.PeakRSSMiB)
			}
		}
		g, s := r.Latency["get"], r.Latency["set"]
		base := roundSuffix.ReplaceAllString(r.Name, "")
		rw := row{ops: r.Throughput, p50: g.P50, p95: g.P95, p99: g.P99, setP99: s.P99, hit: r.HitRatio, errors: r.Errors, server: srv}
		if cpu != "–" {
			fmt.Sscanf(cpu, "%g", &rw.cpu)
			fmt.Sscanf(rss, "%g", &rw.rss)
		}
		groups[base] = append(groups[base], rw)
		setP99 := "–"
		if s.Count > 0 {
			setP99 = fmt.Sprintf("%.0f", s.P99)
		}
		fmt.Printf("| %s | %.0f | %.0f | %.0f | %.0f | %s | %.1f%% | %s | %s | %d |\n",
			r.Name, r.Throughput, g.P50, g.P95, g.P99, setP99, r.HitRatio*100, cpu, rss, r.Errors)
	}
	printMedians(groups)
	return nil
}

// printMedians summarises repeated rounds (names ending in -rN) by median.
// printServerCounters shows server-side effects (engine hit ratio, origin
// fetches, prefetching, forwarding, hot-key local reads), median of rounds.
func printServerCounters(groups map[string][]row) {
	names := make([]string, 0, len(groups))
	for n, g := range groups {
		if len(g) > 0 && g[0].server != nil {
			names = append(names, n)
		}
	}
	if len(names) == 0 {
		return
	}
	sort.Strings(names)
	fmt.Println()
	fmt.Println("### Server-side counters during the measured run (median of rounds)")
	fmt.Println()
	fmt.Println("| Config | engine hit ratio | origin fetches | prefetched | prefetch hits | forwarded | hot-key local reads |")
	fmt.Println("|---|---:|---:|---:|---:|---:|---:|")
	for _, n := range names {
		var hr, of, pl, ph, fw, hl []float64
		for _, r := range groups[n] {
			if r.server == nil {
				continue
			}
			h, m := r.server["hits"], r.server["misses"]
			if h+m > 0 {
				hr = append(hr, h/(h+m))
			}
			of = append(of, r.server["origin_fetches"])
			pl = append(pl, r.server["prefetch_loaded"])
			ph = append(ph, r.server["prefetch_hits"])
			fw = append(fw, r.server["forwarded"])
			hl = append(hl, r.server["hot_local_reads"])
		}
		fmt.Printf("| %s | %.1f%% | %.0f | %.0f | %.0f | %.0f | %.0f |\n", n, median(hr)*100, median(of), median(pl), median(ph), median(fw), median(hl))
	}
}

func printMedians(groups map[string][]row) {
	defer printServerCounters(groups)
	repeated := false
	for _, g := range groups {
		if len(g) > 1 {
			repeated = true
		}
	}
	if !repeated {
		return
	}
	names := make([]string, 0, len(groups))
	for n := range groups {
		names = append(names, n)
	}
	sort.Strings(names)
	fmt.Println()
	fmt.Println("### Median of rounds")
	fmt.Println()
	fmt.Println("| Config | rounds | median ops/s | min–max ops/s | GET p50 µs | GET p99 µs | server CPU (cores) | ops per CPU-second | peak RSS MiB |")
	fmt.Println("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
	for _, n := range names {
		g := groups[n]
		col := func(f func(row) float64) []float64 {
			out := make([]float64, len(g))
			for i, r := range g {
				out[i] = f(r)
			}
			return out
		}
		ops := col(func(r row) float64 { return r.ops })
		cpu := median(col(func(r row) float64 { return r.cpu }))
		eff := "–"
		if cpu > 0 {
			eff = fmt.Sprintf("%.0f", median(ops)/cpu)
		}
		sort.Float64s(ops)
		fmt.Printf("| %s | %d | %.0f | %.0f–%.0f | %.0f | %.0f | %.2f | %s | %.0f |\n", n, len(g), median(ops), ops[0], ops[len(ops)-1],
			median(col(func(r row) float64 { return r.p50 })), median(col(func(r row) float64 { return r.p99 })), cpu, eff,
			median(col(func(r row) float64 { return r.rss })))
	}
}
