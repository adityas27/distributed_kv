package node

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/adityas27/distributed_kv/internal/engine"
	"github.com/adityas27/distributed_kv/internal/intelligence"
	"github.com/adityas27/distributed_kv/internal/protocol"
	"github.com/adityas27/distributed_kv/internal/server"
)

var (
	okReply   = protocol.Value{Type: protocol.TypeSimple, Str: []byte("OK")}
	nullReply = protocol.Value{Type: protocol.TypeNull}
)

func errReply(msg string) protocol.Value {
	return protocol.Value{Type: protocol.TypeError, Str: []byte(msg)}
}

func intReply(n int64) protocol.Value { return protocol.Value{Type: protocol.TypeInt, Int: n} }

func bulkReply(b []byte) protocol.Value { return protocol.Value{Type: protocol.TypeBulk, Str: b} }

func upper(b []byte) string {
	// fast path for the common commands
	switch len(b) {
	case 3:
		if (b[0]|0x20) == 'g' && (b[1]|0x20) == 'e' && (b[2]|0x20) == 't' {
			return "GET"
		}
		if (b[0]|0x20) == 's' && (b[1]|0x20) == 'e' && (b[2]|0x20) == 't' {
			return "SET"
		}
		if (b[0]|0x20) == 'd' && (b[1]|0x20) == 'e' && (b[2]|0x20) == 'l' {
			return "DEL"
		}
	}
	return strings.ToUpper(string(b))
}

// ---- client port -------------------------------------------------------------

type clientHandler struct{ n *Node }

func (h clientHandler) Handle(s *server.Session, args [][]byte, w *protocol.Writer) {
	h.n.handleClient(s, args, w)
}

func (n *Node) handleClient(s *server.Session, args [][]byte, w *protocol.Writer) {
	cmd := upper(args[0])
	start := time.Now()
	switch cmd {
	case "GET":
		if len(args) != 2 {
			w.WriteError("ERR wrong number of arguments for 'get' command")
			return
		}
		key := string(args[1])
		v := n.routeGet(key)
		w.WriteValue(v)
		n.metrics.gets.Add(1)
		n.metrics.getLat.Observe(time.Since(start))
		if n.intel.Enabled() {
			n.intel.Record(intelligence.Event{Op: intelligence.OpGet, Key: key, Prev: s.LastKey, Hit: v.Type == protocol.TypeBulk})
			s.LastKey = key
		}
	case "SET":
		key, val, _, errMsg := parseSet(args)
		if errMsg != "" {
			w.WriteError(errMsg)
			return
		}
		if int64(len(key)) > int64(n.cfg.Cache.MaxKeySize) {
			w.WriteError("ERR key too large")
			return
		}
		if int64(len(val)) > int64(n.cfg.Cache.MaxValueSize) {
			w.WriteError("ERR value too large")
			return
		}
		w.WriteValue(n.routeWrite(key, args))
		n.metrics.sets.Add(1)
		n.metrics.setLat.Observe(time.Since(start))
		if n.intel.Enabled() {
			n.intel.Record(intelligence.Event{Op: intelligence.OpSet, Key: key})
		}
	case "DEL", "UNLINK":
		if len(args) < 2 {
			w.WriteError("ERR wrong number of arguments for 'del' command")
			return
		}
		var total int64
		for _, k := range args[1:] {
			v := n.routeWrite(string(k), [][]byte{[]byte("DEL"), k})
			if v.IsError() {
				w.WriteValue(v)
				return
			}
			total += v.Int
			if n.intel.Enabled() {
				n.intel.Record(intelligence.Event{Op: intelligence.OpDel, Key: string(k)})
			}
		}
		w.WriteInt(total)
		n.metrics.dels.Add(1)
		n.metrics.delLat.Observe(time.Since(start))
	case "EXISTS":
		if len(args) < 2 {
			w.WriteError("ERR wrong number of arguments for 'exists' command")
			return
		}
		var total int64
		for _, k := range args[1:] {
			v := n.routeRead(string(k), [][]byte{[]byte("EXISTS"), k})
			if v.IsError() {
				w.WriteValue(v)
				return
			}
			total += v.Int
		}
		w.WriteInt(total)
	case "TTL", "PTTL":
		if len(args) != 2 {
			w.WriteError("ERR wrong number of arguments")
			return
		}
		w.WriteValue(n.routeRead(string(args[1]), args))
	case "EXPIRE", "PEXPIRE", "PERSIST":
		if len(args) < 2 {
			w.WriteError("ERR wrong number of arguments")
			return
		}
		w.WriteValue(n.routeWrite(string(args[1]), args))
	case "MGET":
		w.WriteArrayHeader(len(args) - 1)
		for _, k := range args[1:] {
			w.WriteValue(n.routeGet(string(k)))
		}
		n.metrics.gets.Add(uint64(len(args) - 1))
	case "PING":
		if len(args) > 1 {
			w.WriteBulk(args[1])
		} else {
			w.WriteSimple("PONG")
		}
	case "ECHO":
		if len(args) != 2 {
			w.WriteError("ERR wrong number of arguments for 'echo' command")
			return
		}
		w.WriteBulk(args[1])
	case "DBSIZE":
		w.WriteInt(n.store.Len())
	case "INFO":
		w.WriteBulkString(n.infoText())
	case "CLUSTERINFO", "CP.CLUSTER":
		b, _ := json.Marshal(n.clusterView())
		w.WriteBulk(b)
	case "CP.TOPOLOGY":
		b, _ := json.Marshal(n.topology())
		w.WriteBulk(b)
	case "CP.STATS":
		b, _ := json.Marshal(n.nodeStatus())
		w.WriteBulk(b)
	case "SELECT", "CLIENT", "READONLY":
		w.WriteSimple("OK")
	case "COMMAND", "CONFIG":
		// redis-cli and redis-benchmark probe these on connect.
		w.WriteArrayHeader(0)
	case "QUIT":
		w.WriteSimple("OK")
		s.Close = true
	default:
		w.WriteError("ERR unknown command '" + cmd + "'")
	}
}

// parseSet validates SET key value [EX s | PX ms].
func parseSet(args [][]byte) (key string, val []byte, ttl time.Duration, errMsg string) {
	if len(args) < 3 {
		return "", nil, 0, "ERR wrong number of arguments for 'set' command"
	}
	key, val = string(args[1]), args[2]
	for i := 3; i < len(args); i++ {
		opt := upper(args[i])
		switch opt {
		case "EX", "PX":
			if i+1 >= len(args) {
				return "", nil, 0, "ERR syntax error"
			}
			v, err := strconv.ParseInt(string(args[i+1]), 10, 64)
			if err != nil || v <= 0 {
				return "", nil, 0, "ERR invalid expire time in 'set' command"
			}
			if opt == "EX" {
				ttl = time.Duration(v) * time.Second
			} else {
				ttl = time.Duration(v) * time.Millisecond
			}
			i++
		default:
			return "", nil, 0, "ERR syntax error"
		}
	}
	return key, val, ttl, ""
}

// ---- routing -----------------------------------------------------------------

// routeGet serves a GET locally when this node may answer it (primary, an
// owner under read_policy=any, or a hot key with a local copy) and forwards
// it to the key's owners otherwise.
func (n *Node) routeGet(key string) protocol.Value {
	r := n.ring()
	var buf [8]string
	owners := r.AppendOwners(buf[:0], key, n.cfg.Cluster.ReplicationFactor)
	if len(owners) == 0 {
		return errReply("CLUSTERDOWN no active nodes own data")
	}
	if owners[0] == n.id || (n.cfg.Cluster.ReadPolicy == "any" && contains(owners, n.id)) {
		return n.localGet(key, owners[0] == n.id)
	}
	if n.intel.ServeLocally(key) {
		if v, ok := n.store.Get(key); ok {
			n.metrics.hotLocal.Add(1)
			return bulkReply(v)
		}
	}
	return n.forward(owners, [][]byte{[]byte("GET"), []byte(key)}, true)
}

// routeRead forwards read-only key commands (EXISTS/TTL) to the primary.
func (n *Node) routeRead(key string, args [][]byte) protocol.Value {
	owners := n.ring().Owners(key, n.cfg.Cluster.ReplicationFactor)
	if len(owners) == 0 {
		return errReply("CLUSTERDOWN no active nodes own data")
	}
	if owners[0] == n.id {
		return n.execLocal(args)
	}
	return n.forward(owners, args, true)
}

// routeWrite executes a mutation on the key's primary. Writes are not
// redirected to a replica when the primary is unreachable: the client gets
// TRYAGAIN until failure detection removes the primary from the ring.
func (n *Node) routeWrite(key string, args [][]byte) protocol.Value {
	r := n.ring()
	primary := r.Primary(key)
	if primary == "" {
		return errReply("CLUSTERDOWN no active nodes own data")
	}
	if primary == n.id {
		return n.execLocal(args)
	}
	return n.forward([]string{primary}, args, false)
}

// forward sends args to the first reachable node in targets via CP.FWD.
// Reads fall through to the next owner if the primary is unreachable.
func (n *Node) forward(targets []string, args [][]byte, fallback bool) protocol.Value {
	fargs := make([][]byte, 0, len(args)+1)
	fargs = append(fargs, []byte("CP.FWD"))
	fargs = append(fargs, args...)
	var lastErr error
	for i, t := range targets {
		if t == n.id {
			return n.execLocal(args)
		}
		m, ok := n.members.Member(t)
		if !ok {
			continue
		}
		start := time.Now()
		v, err := n.pool.Call(m.ClusterAddr, fargs...)
		n.metrics.forwarded.Add(1)
		n.metrics.fwdLat.Observe(time.Since(start))
		if err == nil {
			return v
		}
		lastErr = err
		n.metrics.fwdErrors.Add(1)
		if !fallback || i == len(targets)-1 {
			break
		}
	}
	if lastErr == nil {
		lastErr = errors.New("no reachable owner")
	}
	return errReply("TRYAGAIN owner unreachable: " + lastErr.Error())
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// ---- local execution (this node acts as the key's owner) ------------------------

func (n *Node) localGet(key string, isPrimary bool) protocol.Value {
	if v, ok := n.store.Get(key); ok {
		n.metrics.noteHit(key)
		return bulkReply(v)
	}
	if n.origin != nil && isPrimary {
		if v, ok := n.loadFromOrigin(key); ok {
			return bulkReply(v)
		}
	}
	return nullReply
}

// execLocal runs a key command against the local store as its owner.
func (n *Node) execLocal(args [][]byte) protocol.Value {
	switch upper(args[0]) {
	case "GET":
		if len(args) != 2 {
			return errReply("ERR wrong number of arguments")
		}
		key := string(args[1])
		return n.localGet(key, n.ring().Primary(key) == n.id || !n.ring().Has(n.id))
	case "SET":
		key, val, ttl, errMsg := parseSet(args)
		if errMsg != "" {
			return errReply(errMsg)
		}
		var exp int64
		if ttl > 0 {
			exp = time.Now().Add(ttl).UnixNano()
		}
		// protocol.ReadCommand allocates every argument freshly, so the
		// store can take ownership of val without copying.
		if _, err := n.write(key, val, exp); err != nil {
			return errReply(err.Error())
		}
		return okReply
	case "DEL":
		if len(args) != 2 {
			return errReply("ERR wrong number of arguments")
		}
		existed, err := n.del(string(args[1]))
		if err != nil {
			return errReply(err.Error())
		}
		if existed {
			return intReply(1)
		}
		return intReply(0)
	case "EXISTS":
		if _, ok := n.store.Peek(string(args[1])); ok {
			return intReply(1)
		}
		return intReply(0)
	case "TTL", "PTTL":
		it, ok := n.store.Peek(string(args[1]))
		if !ok {
			return intReply(-2)
		}
		if it.ExpireAt == 0 {
			return intReply(-1)
		}
		rem := time.Until(time.Unix(0, it.ExpireAt))
		if upper(args[0]) == "TTL" {
			return intReply(int64((rem + time.Second/2) / time.Second))
		}
		return intReply(rem.Milliseconds())
	case "EXPIRE", "PEXPIRE":
		if len(args) != 3 {
			return errReply("ERR wrong number of arguments")
		}
		v, err := strconv.ParseInt(string(args[2]), 10, 64)
		if err != nil {
			return errReply("ERR value is not an integer or out of range")
		}
		d := time.Duration(v) * time.Second
		if upper(args[0]) == "PEXPIRE" {
			d = time.Duration(v) * time.Millisecond
		}
		key := string(args[1])
		it, ok := n.store.Peek(key)
		if !ok {
			return intReply(0)
		}
		if d <= 0 {
			_, err = n.del(key)
		} else {
			_, err = n.write(key, it.Value, time.Now().Add(d).UnixNano())
		}
		if err != nil {
			return errReply(err.Error())
		}
		return intReply(1)
	case "PERSIST":
		key := string(args[1])
		it, ok := n.store.Peek(key)
		if !ok || it.ExpireAt == 0 {
			return intReply(0)
		}
		if _, err := n.write(key, it.Value, 0); err != nil {
			return errReply(err.Error())
		}
		return intReply(1)
	}
	return errReply("ERR unsupported forwarded command")
}

// write performs a local write as the key's primary: assign a version, apply
// to memory, log to the WAL, replicate. A WAL failure is returned (and the
// write is not replicated) so the client is never told OK for a write that
// is not durable.
func (n *Node) write(key string, val []byte, expireAt int64) (uint64, error) {
	v := n.clock.Next()
	it := engine.Item{Key: key, Value: val, ExpireAt: expireAt, Version: v}
	if n.store.Apply(it) {
		if err := n.logSet(it); err != nil {
			return v, err
		}
	}
	n.replicate(replOp{key: key, val: val, expireAt: expireAt, version: v})
	return v, nil
}

func (n *Node) del(key string) (bool, error) {
	v := n.clock.Next()
	existed := n.store.Delete(key, v)
	if err := n.logDelete(key, v); err != nil {
		return existed, err
	}
	n.replicate(replOp{del: true, key: key, version: v})
	return existed, nil
}

// ---- cluster port ----------------------------------------------------------------

type clusterHandler struct{ n *Node }

func (h clusterHandler) Handle(s *server.Session, args [][]byte, w *protocol.Writer) {
	h.n.handleCluster(s, args, w)
}

func (n *Node) handleCluster(s *server.Session, args [][]byte, w *protocol.Writer) {
	switch upper(args[0]) {
	case "CP.HB":
		if len(args) != 2 {
			w.WriteError("ERR bad heartbeat")
			return
		}
		reply, err := n.members.HandleHeartbeat(args[1])
		if err != nil {
			w.WriteError("ERR " + err.Error())
			return
		}
		w.WriteBulk(reply)
	case "CP.FWD":
		if len(args) < 2 {
			w.WriteError("ERR bad forward")
			return
		}
		n.metrics.served.Add(1)
		w.WriteValue(n.execLocal(args[1:]))
	case "CP.APPLY":
		body := args[1:]
		if len(body)%5 != 0 {
			w.WriteError("ERR bad apply batch")
			return
		}
		var applied int64
		for i := 0; i < len(body); i += 5 {
			ver, err1 := strconv.ParseUint(string(body[i+3]), 10, 64)
			ttl, err2 := strconv.ParseInt(string(body[i+4]), 10, 64)
			if err1 != nil || err2 != nil {
				w.WriteError("ERR bad apply entry")
				return
			}
			ok, err := n.applyRemote(bytes.Equal(body[i], []byte("D")), string(body[i+1]), body[i+2], ver, ttl)
			if err != nil {
				// the sender keeps a hint and retries the whole batch later
				w.WriteError(err.Error())
				return
			}
			if ok {
				applied++
			}
		}
		n.metrics.replApplied.Add(uint64(applied))
		w.WriteInt(applied)
	case "CP.PREFETCH":
		if len(args) == 2 {
			go n.prefetchLocal(string(args[1]))
		}
		w.WriteSimple("OK")
	case "PING":
		w.WriteSimple("PONG")
	default:
		// Allow ordinary client commands on the cluster port too (tooling).
		n.handleClient(s, args, w)
	}
}

// ---- views -------------------------------------------------------------------------

// Topology is what a cluster-aware client needs to route requests itself.
type Topology struct {
	VNodes            int               `json:"vnodes"`
	ReplicationFactor int               `json:"replication_factor"`
	Nodes             []string          `json:"nodes"`
	ClientAddrs       map[string]string `json:"client_addrs"`
}

func (n *Node) topology() Topology {
	r := n.ring()
	t := Topology{VNodes: r.VNodes(), ReplicationFactor: n.cfg.Cluster.ReplicationFactor, Nodes: r.Nodes(), ClientAddrs: map[string]string{}}
	for _, m := range n.members.Members() {
		t.ClientAddrs[m.ID] = m.ClientAddr
	}
	return t
}

func (n *Node) infoText() string {
	st := n.store.Stats()
	var b strings.Builder
	b.WriteString("# Server\r\ncachepilot_node:" + n.id + "\r\nuptime_in_seconds:" + strconv.Itoa(int(time.Since(n.started).Seconds())) + "\r\n")
	b.WriteString("# Cluster\r\nring_nodes:" + strings.Join(n.ring().Nodes(), ",") + "\r\nleader:" + n.members.Leader() + "\r\n")
	b.WriteString("# Keyspace\r\nkeys:" + strconv.FormatInt(st.Keys, 10) + "\r\nused_memory:" + strconv.FormatInt(st.MemoryUsed, 10) + "\r\n")
	b.WriteString("# Stats\r\nkeyspace_hits:" + strconv.FormatUint(st.Hits, 10) + "\r\nkeyspace_misses:" + strconv.FormatUint(st.Misses, 10) +
		"\r\nevicted_keys:" + strconv.FormatUint(st.Evictions, 10) + "\r\nexpired_keys:" + strconv.FormatUint(st.Expired, 10) + "\r\n")
	return b.String()
}
