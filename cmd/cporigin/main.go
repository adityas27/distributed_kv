// Command cporigin is a simulated slow backing database for demos and
// benchmarks of read-through caching, predictive prewarming and
// refresh-ahead. GET /kv/{key} returns a deterministic value for the key
// after a configurable delay; /stats reports how many requests it served.
//
//	cporigin -addr :7300 -latency 20ms
//	cachepilot ... --origin http://<host>:7300/kv/{key}
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

func main() {
	addr := flag.String("addr", ":7300", "listen address")
	latency := flag.Duration("latency", 20*time.Millisecond, "simulated query latency")
	size := flag.Int("value", 256, "value size in bytes")
	missPrefix := flag.String("missing-prefix", "none:", "keys with this prefix return 404")
	flag.Parse()

	var served, notFound atomic.Uint64
	http.HandleFunc("/kv/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/kv/")
		time.Sleep(*latency)
		if strings.HasPrefix(key, *missPrefix) {
			notFound.Add(1)
			http.NotFound(w, r)
			return
		}
		served.Add(1)
		body := []byte(fmt.Sprintf("origin-value(%s)", key))
		for len(body) < *size {
			body = append(body, '.')
		}
		w.Write(body)
	})
	http.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]uint64{"served": served.Load(), "not_found": notFound.Load()})
	})
	log.Printf("cporigin listening on %s (latency %v)", *addr, *latency)
	log.Fatal(http.ListenAndServe(*addr, nil))
}
