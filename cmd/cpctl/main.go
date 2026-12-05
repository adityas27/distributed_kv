// Command cpctl is the CachePilot command-line client and terminal dashboard.
//
//	cpctl                         interactive shell against 127.0.0.1:7001
//	cpctl -a 10.0.0.2:7001 get k  one-shot command
//	cpctl top                     live cluster dashboard (uses the HTTP port)
//	cpctl status                  one-shot cluster summary
//	cpctl role node4 active       activate / deactivate a node
//	cpctl hot -n 2000 product:1   generate a hot-key burst (demo helper)
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/adityas27/distributed_kv/internal/protocol"
	"github.com/adityas27/distributed_kv/pkg/client"
)

func main() {
	addr := flag.String("a", "127.0.0.1:7001", "node client address (host:port)")
	httpAddr := flag.String("http", "", "node HTTP address (default: same host, port+200)")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: cpctl [-a host:port] [-http host:port] [command args...]")
		fmt.Fprintln(os.Stderr, "commands: any cache command (GET/SET/DEL/TTL/...), top, status, role <node> <active|standby>, hot [-n N] <key>, snapshot")
		flag.PrintDefaults()
	}
	flag.Parse()
	h := *httpAddr
	if h == "" {
		h = deriveHTTP(*addr)
	}
	args := flag.Args()
	if len(args) == 0 {
		repl(*addr, h)
		return
	}
	if err := runCmd(*addr, h, args); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func deriveHTTP(addr string) string {
	host, port := addr, "7001"
	if i := strings.LastIndex(addr, ":"); i >= 0 {
		host, port = addr[:i], addr[i+1:]
	}
	var p int
	fmt.Sscanf(port, "%d", &p)
	return fmt.Sprintf("%s:%d", host, p+200)
}

func runCmd(addr, httpAddr string, args []string) error {
	switch strings.ToLower(args[0]) {
	case "top":
		return top(httpAddr)
	case "status":
		ov, err := fetch(httpAddr)
		if err != nil {
			return err
		}
		render(ov, httpAddr)
		return nil
	case "role":
		if len(args) != 3 {
			return fmt.Errorf("usage: role <node> <active|standby>")
		}
		return post(httpAddr, fmt.Sprintf("/api/admin/role?node=%s&role=%s", args[1], args[2]))
	case "snapshot":
		return post(httpAddr, "/api/admin/snapshot")
	case "hot":
		return hot(addr, args[1:])
	}
	c := client.New(addr)
	defer c.Close()
	v, err := c.DoStrings(args...)
	if err != nil && v.Type != protocol.TypeError {
		return err
	}
	printValue(v, "")
	return nil
}

func repl(addr, httpAddr string) {
	fmt.Printf("cpctl connected to %s (type 'help', 'top', 'status' or 'quit')\n", addr)
	sc := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print(addr + "> ")
		if !sc.Scan() {
			return
		}
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if line == "quit" || line == "exit" {
			return
		}
		if line == "help" {
			fmt.Println("GET k | SET k v [EX s] | DEL k.. | EXISTS k | TTL k | EXPIRE k s | MGET k.. | INFO | DBSIZE | PING")
			fmt.Println("status | top | role <node> <active|standby> | hot [-n N] <key> | snapshot")
			continue
		}
		args := splitArgs(line)
		if err := runCmd(addr, httpAddr, args); err != nil {
			fmt.Println("(error)", err)
		}
	}
}

func splitArgs(line string) []string {
	var out []string
	var cur strings.Builder
	inQ := false
	for _, r := range line {
		switch {
		case r == '"':
			inQ = !inQ
		case r == ' ' && !inQ:
			if cur.Len() > 0 {
				out = append(out, cur.String())
				cur.Reset()
			}
		default:
			cur.WriteRune(r)
		}
	}
	if cur.Len() > 0 {
		out = append(out, cur.String())
	}
	return out
}

func printValue(v protocol.Value, indent string) {
	switch v.Type {
	case protocol.TypeNull:
		fmt.Println(indent + "(nil)")
	case protocol.TypeInt:
		fmt.Printf("%s(integer) %d\n", indent, v.Int)
	case protocol.TypeError:
		fmt.Println(indent + "(error) " + string(v.Str))
	case protocol.TypeArray:
		for i, e := range v.Array {
			fmt.Printf("%s%d) ", indent, i+1)
			printValue(e, "")
		}
	default:
		s := string(v.Str)
		if strings.HasPrefix(s, "{") {
			var anyv any
			if json.Unmarshal(v.Str, &anyv) == nil {
				b, _ := json.MarshalIndent(anyv, indent, "  ")
				fmt.Println(string(b))
				return
			}
		}
		fmt.Println(indent + s)
	}
}

// hot hammers one key with GETs (demo helper for hot-key detection).
func hot(addr string, args []string) error {
	fs := flag.NewFlagSet("hot", flag.ContinueOnError)
	n := fs.Int("n", 20000, "number of reads")
	workers := fs.Int("c", 8, "concurrent connections")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("usage: hot [-n N] [-c conns] <key>")
	}
	key := fs.Arg(0)
	c := client.New(addr)
	defer c.Close()
	if _, err := c.Get(key); err == client.ErrNil {
		_ = c.Set(key, []byte("hot-value"), 0)
	}
	start := time.Now()
	done := make(chan int)
	for w := 0; w < *workers; w++ {
		go func() {
			cnt := 0
			for i := 0; i < *n / *workers; i++ {
				if _, err := c.Get(key); err == nil {
					cnt++
				}
			}
			done <- cnt
		}()
	}
	total := 0
	for w := 0; w < *workers; w++ {
		total += <-done
	}
	el := time.Since(start)
	fmt.Printf("%d reads of %q in %v (%.0f reads/s)\n", total, key, el.Round(time.Millisecond), float64(total)/el.Seconds())
	return nil
}

func post(httpAddr, path string) error {
	resp, err := http.Post("http://"+httpAddr+path, "text/plain", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var out any
	json.NewDecoder(resp.Body).Decode(&out)
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s: %v", resp.Status, out)
	}
	fmt.Println("ok:", out)
	return nil
}

// ---- terminal dashboard -------------------------------------------------------

type overview struct {
	Cluster struct {
		Self      string             `json:"self"`
		Leader    string             `json:"leader"`
		Ring      []string           `json:"ring"`
		Ownership map[string]float64 `json:"ownership"`
		Members   []struct {
			ID     string `json:"id"`
			State  string `json:"state"`
			Role   string `json:"role"`
			Client string `json:"client"`
		} `json:"members"`
		Events []struct {
			Time   time.Time `json:"time"`
			Node   string    `json:"node"`
			Change string    `json:"change"`
		} `json:"events"`
	} `json:"cluster"`
	Nodes []struct {
		ID     string `json:"id"`
		Engine struct {
			Keys       int64   `json:"keys"`
			MemoryUsed int64   `json:"memory_used"`
			MemoryMax  int64   `json:"memory_max"`
			HitRatio   float64 `json:"hit_ratio"`
			Evictions  uint64  `json:"evictions"`
		} `json:"engine"`
		Load struct {
			Ops float64 `json:"ops"`
			CPU float64 `json:"cpu"`
		} `json:"load"`
		Latency map[string]struct {
			P50 float64 `json:"p50_us"`
			P99 float64 `json:"p99_us"`
		} `json:"latency"`
		Counters    map[string]uint64 `json:"counters"`
		Replication map[string]any    `json:"replication"`
	} `json:"nodes"`
	Intelligence struct {
		Mode string `json:"mode"`
		Hot  []struct {
			Key       string  `json:"key"`
			Rate      float64 `json:"rate"`
			Forecast  float64 `json:"forecast"`
			Predicted bool    `json:"predicted"`
		} `json:"hot"`
		Autoscale struct {
			Enabled        bool    `json:"enabled"`
			ActiveNodes    int     `json:"active_nodes"`
			StandbyNodes   int     `json:"standby_nodes"`
			ClusterOps     float64 `json:"cluster_ops"`
			ForecastOps    float64 `json:"forecast_ops"`
			Utilisation    float64 `json:"utilisation"`
			CostPerHour    float64 `json:"cost_per_hour"`
			Recommendation string  `json:"recommendation"`
		} `json:"autoscale"`
		Decisions []struct {
			Time     time.Time `json:"time"`
			Kind     string    `json:"kind"`
			Subject  string    `json:"subject"`
			Detail   string    `json:"detail"`
			Executed bool      `json:"executed"`
		} `json:"decisions"`
	} `json:"intelligence"`
}

func fetch(httpAddr string) (*overview, error) {
	c := http.Client{Timeout: 2 * time.Second}
	resp, err := c.Get("http://" + httpAddr + "/api/overview")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var ov overview
	return &ov, json.NewDecoder(resp.Body).Decode(&ov)
}

func top(httpAddr string) error {
	for {
		ov, err := fetch(httpAddr)
		fmt.Print("\033[H\033[2J")
		if err != nil {
			fmt.Printf("CachePilot top — %s unreachable: %v\n", httpAddr, err)
		} else {
			render(ov, httpAddr)
		}
		fmt.Println("\n(refreshing every second — Ctrl+C to exit)")
		time.Sleep(time.Second)
	}
}

func mib(b int64) float64 { return float64(b) / (1 << 20) }

func render(ov *overview, httpAddr string) {
	cl := ov.Cluster
	fmt.Printf("CachePilot cluster via %s  |  leader %s  |  ring %v  |  %s\n\n", cl.Self, cl.Leader, cl.Ring, time.Now().Format("15:04:05"))
	fmt.Printf("%-8s %-8s %-8s %-22s %9s %9s %12s %7s %13s %9s %6s\n", "NODE", "STATE", "ROLE", "ADDRESS", "OPS/S", "KEYS", "MEM MiB", "HIT%", "GET p50/p99µs", "FWD", "OWN%")
	byID := map[string]int{}
	for i, n := range ov.Nodes {
		byID[n.ID] = i
	}
	for _, m := range cl.Members {
		i, ok := byID[m.ID]
		if !ok {
			fmt.Printf("%-8s %-8s %-8s %-22s %9s\n", m.ID, m.State, m.Role, m.Client, "-")
			continue
		}
		n := ov.Nodes[i]
		g := n.Latency["get"]
		fmt.Printf("%-8s %-8s %-8s %-22s %9.0f %9d %5.1f/%-6.0f %6.1f%% %6.0f/%-6.0f %9d %5.1f%%\n", m.ID, m.State, m.Role, m.Client,
			n.Load.Ops, n.Engine.Keys, mib(n.Engine.MemoryUsed), mib(n.Engine.MemoryMax), n.Engine.HitRatio*100, g.P50, g.P99,
			n.Counters["forwarded"], cl.Ownership[m.ID]*100)
	}
	in := ov.Intelligence
	fmt.Printf("\nINTELLIGENCE (%s)\n", in.Mode)
	if len(in.Hot) == 0 {
		fmt.Println("  hot keys: none")
	}
	for _, h := range in.Hot {
		tag := "hot"
		if h.Predicted {
			tag = "predicted"
		}
		fmt.Printf("  %-30s %8.0f ops/s  forecast %8.0f  [%s]\n", h.Key, h.Rate, h.Forecast, tag)
	}
	a := in.Autoscale
	if a.Enabled {
		fmt.Printf("  autoscale: %s | active %d standby %d | load %.0f ops/s forecast %.0f | util %.0f%% | $%.2f/h\n",
			a.Recommendation, a.ActiveNodes, a.StandbyNodes, a.ClusterOps, a.ForecastOps, a.Utilisation*100, a.CostPerHour)
	}
	ds := in.Decisions
	sort.SliceStable(ds, func(i, j int) bool { return ds[i].Time.After(ds[j].Time) })
	if len(ds) > 6 {
		ds = ds[:6]
	}
	fmt.Println("\nRECENT DECISIONS")
	for _, d := range ds {
		ex := ""
		if !d.Executed {
			ex = " (advice)"
		}
		fmt.Printf("  %s %-18s %-20s %s%s\n", d.Time.Format("15:04:05"), d.Kind, d.Subject, d.Detail, ex)
	}
	ev := cl.Events
	if len(ev) > 6 {
		ev = ev[len(ev)-6:]
	}
	fmt.Println("\nMEMBERSHIP EVENTS")
	for _, e := range ev {
		fmt.Printf("  %s %-8s %s\n", e.Time.Format("15:04:05"), e.Node, e.Change)
	}
}
