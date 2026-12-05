// Package server is a small RESP TCP server used for both the client port
// and the cluster (node-to-node) port.
package server

import (
	"bufio"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adityas27/distributed_kv/internal/protocol"
)

// Session is per-connection state visible to the handler.
type Session struct {
	ID       uint64
	Remote   string
	Internal bool // accepted on the cluster port
	// LastKey is the last key this connection read; the intelligence layer
	// uses consecutive pairs to learn access sequences for prewarming.
	LastKey string
	Close   bool // handler sets this to close the connection after replying
}

// Handler executes one command and writes its reply.
type Handler interface {
	Handle(s *Session, args [][]byte, w *protocol.Writer)
}

// Options configures a Server.
type Options struct {
	Name        string
	Internal    bool
	MaxConns    int
	IdleTimeout time.Duration
	Logger      *slog.Logger
}

// Server accepts connections and dispatches commands to a Handler.
type Server struct {
	opts    Options
	h       Handler
	ln      net.Listener
	nextID  atomic.Uint64
	active  atomic.Int64
	total   atomic.Uint64
	slots   chan struct{}
	mu      sync.Mutex
	conns   map[net.Conn]struct{}
	closing atomic.Bool
	wg      sync.WaitGroup
}

func New(opts Options, h Handler) *Server {
	if opts.MaxConns <= 0 {
		opts.MaxConns = 10000
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Server{opts: opts, h: h, slots: make(chan struct{}, opts.MaxConns), conns: map[net.Conn]struct{}{}}
}

// Listen binds addr. Serve must be called to accept connections.
func (s *Server) Listen(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s.ln = ln
	return nil
}

// Addr returns the bound address (useful with port 0 in tests).
func (s *Server) Addr() net.Addr { return s.ln.Addr() }

// Serve accepts connections until Close is called.
func (s *Server) Serve() error {
	for {
		c, err := s.ln.Accept()
		if err != nil {
			if s.closing.Load() {
				return nil
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			return err
		}
		select {
		case s.slots <- struct{}{}:
		default:
			w := bufio.NewWriter(c)
			_, _ = w.WriteString("-ERR max number of clients reached\r\n")
			_ = w.Flush()
			c.Close()
			continue
		}
		s.mu.Lock()
		if s.closing.Load() {
			s.mu.Unlock()
			c.Close()
			<-s.slots
			continue
		}
		s.conns[c] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go s.serveConn(c)
	}
}

func (s *Server) serveConn(c net.Conn) {
	defer func() {
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		c.Close()
		<-s.slots
		s.active.Add(-1)
		s.wg.Done()
	}()
	s.active.Add(1)
	s.total.Add(1)
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
		_ = tc.SetKeepAlive(true)
	}
	sess := &Session{ID: s.nextID.Add(1), Remote: c.RemoteAddr().String(), Internal: s.opts.Internal}
	r := bufio.NewReaderSize(c, 32<<10)
	w := protocol.NewWriter(bufio.NewWriterSize(c, 32<<10))
	for {
		if s.opts.IdleTimeout > 0 {
			_ = c.SetReadDeadline(time.Now().Add(s.opts.IdleTimeout))
		}
		args, err := protocol.ReadCommand(r)
		if err != nil {
			if !errors.Is(err, io.EOF) && !isClosedErr(err) && !s.closing.Load() {
				if errors.Is(err, protocol.ErrProtocol) || errors.Is(err, protocol.ErrTooLarge) {
					w.WriteError("ERR " + err.Error())
					_ = w.Flush()
				}
			}
			return
		}
		s.h.Handle(sess, args, w)
		// Only flush when no further pipelined commands are already buffered.
		if r.Buffered() == 0 || w.Buffered() > 16<<10 {
			_ = c.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := w.Flush(); err != nil {
				return
			}
		}
		if sess.Close {
			_ = w.Flush()
			return
		}
	}
}

func isClosedErr(err error) bool {
	return errors.Is(err, net.ErrClosed) || strings.Contains(err.Error(), "forcibly closed") ||
		strings.Contains(err.Error(), "connection reset")
}

// Stats returns (active connections, total accepted).
func (s *Server) Stats() (int64, uint64) { return s.active.Load(), s.total.Load() }

// Close stops accepting and closes all connections, waiting for handlers.
func (s *Server) Close() {
	if !s.closing.CompareAndSwap(false, true) {
		return
	}
	if s.ln != nil {
		s.ln.Close()
	}
	s.mu.Lock()
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		s.opts.Logger.Warn("timed out waiting for connections to close", "server", s.opts.Name)
	}
}
