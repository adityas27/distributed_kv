// Package client is a Go client for CachePilot (it also works against Redis
// for the subset of commands CachePilot implements).
//
// A Client holds a pool of connections to one address. A ClusterClient
// fetches the cluster topology and sends each key straight to its primary,
// saving the forwarding hop that a plain client pays when it talks to a
// non-owner node.
package client

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adityas27/distributed_kv/internal/protocol"
	"github.com/adityas27/distributed_kv/internal/ring"
)

// ErrNil is returned by Get for a missing key.
var ErrNil = errors.New("cachepilot: nil")

// ServerError is an error reply from the server.
type ServerError string

func (e ServerError) Error() string { return string(e) }

type conn struct {
	c net.Conn
	r *bufio.Reader
	w *protocol.Writer
}

// Client is a pooled single-address client, safe for concurrent use.
type Client struct {
	addr    string
	timeout time.Duration
	mu      sync.Mutex
	idle    []*conn
	maxIdle int
}

// New returns a client for addr (host:port).
func New(addr string) *Client {
	return &Client{addr: addr, timeout: 5 * time.Second, maxIdle: 64}
}

// SetTimeout sets the per-request I/O timeout.
func (c *Client) SetTimeout(d time.Duration) { c.timeout = d }

func (c *Client) Addr() string { return c.addr }

func (c *Client) get() (*conn, error) {
	c.mu.Lock()
	if n := len(c.idle); n > 0 {
		cn := c.idle[n-1]
		c.idle = c.idle[:n-1]
		c.mu.Unlock()
		return cn, nil
	}
	c.mu.Unlock()
	nc, err := net.DialTimeout("tcp", c.addr, c.timeout)
	if err != nil {
		return nil, err
	}
	if tc, ok := nc.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	return &conn{c: nc, r: bufio.NewReaderSize(nc, 32<<10), w: protocol.NewWriter(bufio.NewWriterSize(nc, 32<<10))}, nil
}

func (c *Client) put(cn *conn, ok bool) {
	if !ok {
		cn.c.Close()
		return
	}
	c.mu.Lock()
	if len(c.idle) < c.maxIdle {
		c.idle = append(c.idle, cn)
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	cn.c.Close()
}

// Do sends one command and returns the raw reply.
func (c *Client) Do(args ...[]byte) (protocol.Value, error) {
	cn, err := c.get()
	if err != nil {
		return protocol.Value{}, err
	}
	_ = cn.c.SetDeadline(time.Now().Add(c.timeout))
	cn.w.WriteCommand(args...)
	if err := cn.w.Flush(); err != nil {
		c.put(cn, false)
		return protocol.Value{}, err
	}
	v, err := protocol.ReadReply(cn.r)
	c.put(cn, err == nil)
	if err != nil {
		return protocol.Value{}, err
	}
	if v.IsError() {
		return v, ServerError(v.Str)
	}
	return v, nil
}

// DoStrings is Do with string arguments.
func (c *Client) DoStrings(args ...string) (protocol.Value, error) {
	b := make([][]byte, len(args))
	for i, a := range args {
		b[i] = []byte(a)
	}
	return c.Do(b...)
}

// Pipeline sends cmds in one batch and returns their replies in order.
func (c *Client) Pipeline(cmds [][][]byte) ([]protocol.Value, error) {
	cn, err := c.get()
	if err != nil {
		return nil, err
	}
	_ = cn.c.SetDeadline(time.Now().Add(c.timeout))
	for _, a := range cmds {
		cn.w.WriteCommand(a...)
	}
	if err := cn.w.Flush(); err != nil {
		c.put(cn, false)
		return nil, err
	}
	out := make([]protocol.Value, 0, len(cmds))
	for range cmds {
		v, err := protocol.ReadReply(cn.r)
		if err != nil {
			c.put(cn, false)
			return out, err
		}
		out = append(out, v)
	}
	c.put(cn, true)
	return out, nil
}

func (c *Client) Ping() error { _, err := c.DoStrings("PING"); return err }

// Set stores key=value with an optional TTL (0 = none).
func (c *Client) Set(key string, value []byte, ttl time.Duration) error {
	if ttl > 0 {
		_, err := c.Do([]byte("SET"), []byte(key), value, []byte("PX"), []byte(strconv.FormatInt(ttl.Milliseconds(), 10)))
		return err
	}
	_, err := c.Do([]byte("SET"), []byte(key), value)
	return err
}

// Get returns the value or ErrNil.
func (c *Client) Get(key string) ([]byte, error) {
	v, err := c.Do([]byte("GET"), []byte(key))
	if err != nil {
		return nil, err
	}
	if v.Type == protocol.TypeNull {
		return nil, ErrNil
	}
	return v.Str, nil
}

// Del deletes key and reports whether it existed.
func (c *Client) Del(key string) (bool, error) {
	v, err := c.Do([]byte("DEL"), []byte(key))
	return v.Int == 1, err
}

// TTL returns the remaining TTL (-1 none, -2 missing) in seconds.
func (c *Client) TTL(key string) (int64, error) {
	v, err := c.DoStrings("TTL", key)
	return v.Int, err
}

// JSON runs a command returning a JSON bulk string and decodes it into out.
func (c *Client) JSON(out any, args ...string) error {
	v, err := c.DoStrings(args...)
	if err != nil {
		return err
	}
	return json.Unmarshal(v.Str, out)
}

// Close closes idle connections.
func (c *Client) Close() {
	c.mu.Lock()
	for _, cn := range c.idle {
		cn.c.Close()
	}
	c.idle = nil
	c.mu.Unlock()
}

// ---- cluster-aware client --------------------------------------------------

// Topology mirrors the server's CP.TOPOLOGY reply.
type Topology struct {
	VNodes            int               `json:"vnodes"`
	ReplicationFactor int               `json:"replication_factor"`
	Nodes             []string          `json:"nodes"`
	ClientAddrs       map[string]string `json:"client_addrs"`
}

// ClusterClient routes each key directly to its primary node. It refreshes
// its topology periodically and whenever a node returns an error.
type ClusterClient struct {
	seeds   []string
	mu      sync.RWMutex
	ring    *ring.Ring
	topo    Topology
	clients map[string]*Client
	fetched time.Time

	refreshing atomic.Bool
	refreshes  atomic.Int64
}

// NewCluster creates a cluster-aware client using seeds (client addresses).
func NewCluster(seeds ...string) (*ClusterClient, error) {
	cc := &ClusterClient{seeds: seeds, clients: map[string]*Client{}}
	if err := cc.Refresh(); err != nil {
		return nil, err
	}
	return cc, nil
}

// Refresh reloads the topology from the first reachable seed or known node.
func (cc *ClusterClient) Refresh() error {
	cands := append([]string(nil), cc.seeds...)
	cc.mu.RLock()
	for _, a := range cc.topo.ClientAddrs {
		cands = append(cands, a)
	}
	cc.mu.RUnlock()
	var lastErr error
	for _, a := range cands {
		var t Topology
		if err := cc.client(a).JSON(&t, "CP.TOPOLOGY"); err != nil {
			lastErr = err
			continue
		}
		cc.mu.Lock()
		cc.topo, cc.ring, cc.fetched = t, ring.New(t.Nodes, t.VNodes), time.Now()
		cc.mu.Unlock()
		cc.refreshes.Add(1)
		return nil
	}
	return fmt.Errorf("cachepilot: no seed reachable: %v", lastErr)
}

func (cc *ClusterClient) client(addr string) *Client {
	cc.mu.RLock()
	c := cc.clients[addr]
	cc.mu.RUnlock()
	if c != nil {
		return c
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if c = cc.clients[addr]; c == nil {
		c = New(addr)
		cc.clients[addr] = c
	}
	return c
}

// For returns the client for key's primary.
func (cc *ClusterClient) For(key string) *Client {
	cc.mu.RLock()
	stale := time.Since(cc.fetched) > 5*time.Second
	id := cc.ring.Primary(key)
	addr := cc.topo.ClientAddrs[id]
	cc.mu.RUnlock()
	// at most one background refresh at a time (single-flight): without
	// this, every request made while the topology is stale would start its
	// own refresh and flood the servers with connections.
	if stale && cc.refreshing.CompareAndSwap(false, true) {
		go func() {
			defer cc.refreshing.Store(false)
			_ = cc.Refresh()
		}()
	}
	if addr == "" {
		addr = cc.seeds[0]
	}
	return cc.client(addr)
}

func (cc *ClusterClient) retry(key string, fn func(*Client) error) error {
	err := fn(cc.For(key))
	if err == nil || errors.Is(err, ErrNil) {
		return err
	}
	var se ServerError
	if errors.As(err, &se) && !strings.HasPrefix(string(se), "TRYAGAIN") && !strings.HasPrefix(string(se), "CLUSTERDOWN") {
		return err // a real command error: retrying elsewhere will not help
	}
	if rerr := cc.Refresh(); rerr == nil {
		err = fn(cc.For(key))
	}
	return err
}

func (cc *ClusterClient) Get(key string) (v []byte, err error) {
	err = cc.retry(key, func(c *Client) error { v, err = c.Get(key); return err })
	return v, err
}

func (cc *ClusterClient) Set(key string, value []byte, ttl time.Duration) error {
	return cc.retry(key, func(c *Client) error { return c.Set(key, value, ttl) })
}

func (cc *ClusterClient) Del(key string) (ok bool, err error) {
	err = cc.retry(key, func(c *Client) error { ok, err = c.Del(key); return err })
	return ok, err
}

func (cc *ClusterClient) Close() {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	for _, c := range cc.clients {
		c.Close()
	}
}
