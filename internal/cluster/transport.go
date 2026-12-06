package cluster

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/adityas27/distributed_kv/internal/protocol"
)

// ErrPeerUnavailable is returned when a peer cannot be reached.
var ErrPeerUnavailable = errors.New("peer unavailable")

type peerConn struct {
	c  net.Conn
	r  *bufio.Reader
	w  *protocol.Writer
	ok bool
}

// Pool keeps a bounded set of idle RESP connections per peer address and
// performs request/response calls over them.
type Pool struct {
	mu      sync.Mutex
	idle    map[string][]*peerConn
	maxIdle int
	timeout time.Duration
	dialTO  time.Duration
	closed  bool
}

func NewPool(maxIdle int, timeout time.Duration) *Pool {
	if maxIdle <= 0 {
		maxIdle = 16
	}
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	dialTO := timeout
	if dialTO > time.Second {
		dialTO = time.Second
	}
	return &Pool{idle: map[string][]*peerConn{}, maxIdle: maxIdle, timeout: timeout, dialTO: dialTO}
}

func (p *Pool) get(addr string) (*peerConn, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, ErrPeerUnavailable
	}
	if l := p.idle[addr]; len(l) > 0 {
		pc := l[len(l)-1]
		p.idle[addr] = l[:len(l)-1]
		p.mu.Unlock()
		return pc, nil
	}
	p.mu.Unlock()
	c, err := net.DialTimeout("tcp", addr, p.dialTO)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrPeerUnavailable, addr, err)
	}
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
		_ = tc.SetKeepAlive(true)
		_ = tc.SetKeepAlivePeriod(15 * time.Second)
	}
	return &peerConn{c: c, r: bufio.NewReaderSize(c, 64<<10), w: protocol.NewWriter(bufio.NewWriterSize(c, 64<<10)), ok: true}, nil
}

func (p *Pool) put(addr string, pc *peerConn) {
	if !pc.ok {
		pc.c.Close()
		return
	}
	p.mu.Lock()
	if p.closed || len(p.idle[addr]) >= p.maxIdle {
		p.mu.Unlock()
		pc.c.Close()
		return
	}
	p.idle[addr] = append(p.idle[addr], pc)
	p.mu.Unlock()
}

// Call sends one command and waits for its reply. A connection that hits an
// I/O error is discarded; a stale pooled connection is retried once on a
// fresh connection (safe because all internal commands are idempotent).
func (p *Pool) Call(addr string, args ...[]byte) (protocol.Value, error) {
	return p.CallTimeout(addr, p.timeout, args...)
}

func (p *Pool) CallTimeout(addr string, timeout time.Duration, args ...[]byte) (protocol.Value, error) {
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		pc, err := p.get(addr)
		if err != nil {
			return protocol.Value{}, err
		}
		v, err := pc.roundTrip(timeout, args)
		p.put(addr, pc)
		if err == nil {
			return v, nil
		}
		lastErr = err
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			break // don't double the wait on a slow peer
		}
	}
	return protocol.Value{}, fmt.Errorf("%w: %s: %v", ErrPeerUnavailable, addr, lastErr)
}

func (pc *peerConn) roundTrip(timeout time.Duration, args [][]byte) (protocol.Value, error) {
	_ = pc.c.SetDeadline(time.Now().Add(timeout))
	pc.w.WriteCommand(args...)
	if err := pc.w.Flush(); err != nil {
		pc.ok = false
		return protocol.Value{}, err
	}
	v, err := protocol.ReadReply(pc.r)
	if err != nil {
		pc.ok = false
		return protocol.Value{}, err
	}
	return v, nil
}

// Drop closes idle connections to addr (after the peer is declared dead).
func (p *Pool) Drop(addr string) {
	p.mu.Lock()
	l := p.idle[addr]
	delete(p.idle, addr)
	p.mu.Unlock()
	for _, pc := range l {
		pc.c.Close()
	}
}

func (p *Pool) Close() {
	p.mu.Lock()
	p.closed = true
	all := p.idle
	p.idle = map[string][]*peerConn{}
	p.mu.Unlock()
	for _, l := range all {
		for _, pc := range l {
			pc.c.Close()
		}
	}
}

// Args converts strings to the [][]byte form used by Call.
func Args(s ...string) [][]byte {
	out := make([][]byte, len(s))
	for i, v := range s {
		out[i] = []byte(v)
	}
	return out
}
