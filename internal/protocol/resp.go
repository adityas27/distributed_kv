// Package protocol implements the subset of RESP2 (the Redis serialization
// protocol) that CachePilot speaks on both its client and cluster ports.
//
// Using RESP means standard tooling (redis-cli, redis-benchmark, any Redis
// client library) can talk to a CachePilot node, and it lets the benchmark
// drive CachePilot and Redis with identical client code.
package protocol

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
)

// Limits protect the server from hostile or broken clients.
const (
	MaxArgs        = 1024 * 64
	MaxBulkLen     = 512 * 1024 * 1024
	MaxInlineBytes = 64 * 1024
)

var (
	ErrProtocol = errors.New("protocol error")
	ErrTooLarge = errors.New("protocol error: payload too large")
)

// ReadCommand reads one client command. Both the RESP array form
// (*2\r\n$3\r\nGET\r\n$1\r\nk\r\n) and the inline form (GET k\r\n) used by
// telnet/netcat are accepted. Returned slices are freshly allocated.
func ReadCommand(r *bufio.Reader) ([][]byte, error) {
	for {
		b, err := r.Peek(1)
		if err != nil {
			return nil, err
		}
		if b[0] == '*' {
			return readArray(r)
		}
		line, err := readLine(r, MaxInlineBytes)
		if err != nil {
			return nil, err
		}
		args := splitInline(line)
		if len(args) == 0 {
			continue // blank line: keep reading
		}
		return args, nil
	}
}

func readArray(r *bufio.Reader) ([][]byte, error) {
	line, err := readLine(r, MaxInlineBytes)
	if err != nil {
		return nil, err
	}
	n, err := parseInt(line[1:])
	if err != nil || n < 0 {
		return nil, fmt.Errorf("%w: invalid multibulk length", ErrProtocol)
	}
	if n > MaxArgs {
		return nil, ErrTooLarge
	}
	args := make([][]byte, 0, n)
	for i := int64(0); i < n; i++ {
		hdr, err := readLine(r, MaxInlineBytes)
		if err != nil {
			return nil, err
		}
		if len(hdr) == 0 || hdr[0] != '$' {
			return nil, fmt.Errorf("%w: expected '$'", ErrProtocol)
		}
		bl, err := parseInt(hdr[1:])
		if err != nil || bl < 0 {
			return nil, fmt.Errorf("%w: invalid bulk length", ErrProtocol)
		}
		if bl > MaxBulkLen {
			return nil, ErrTooLarge
		}
		buf := make([]byte, bl+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		if buf[bl] != '\r' || buf[bl+1] != '\n' {
			return nil, fmt.Errorf("%w: bulk not terminated by CRLF", ErrProtocol)
		}
		args = append(args, buf[:bl:bl])
	}
	return args, nil
}

// readLine reads up to '\n' and strips the trailing CRLF / LF.
func readLine(r *bufio.Reader, max int) ([]byte, error) {
	var out []byte
	for {
		chunk, err := r.ReadSlice('\n')
		if err == nil {
			out = append(out, chunk...)
			break
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			out = append(out, chunk...)
			if len(out) > max {
				return nil, ErrTooLarge
			}
			continue
		}
		if errors.Is(err, io.EOF) && len(out)+len(chunk) > 0 {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	if len(out) > max {
		return nil, ErrTooLarge
	}
	out = out[:len(out)-1]
	if n := len(out); n > 0 && out[n-1] == '\r' {
		out = out[:n-1]
	}
	return out, nil
}

// splitInline splits on spaces/tabs, honouring simple double quotes so that
// `SET greeting "hello world"` works from netcat.
func splitInline(line []byte) [][]byte {
	var args [][]byte
	i := 0
	for i < len(line) {
		for i < len(line) && (line[i] == ' ' || line[i] == '\t') {
			i++
		}
		if i >= len(line) {
			break
		}
		if line[i] == '"' {
			j := i + 1
			var cur []byte
			for j < len(line) && line[j] != '"' {
				if line[j] == '\\' && j+1 < len(line) {
					j++
				}
				cur = append(cur, line[j])
				j++
			}
			args = append(args, cur)
			i = j + 1
			continue
		}
		j := i
		for j < len(line) && line[j] != ' ' && line[j] != '\t' {
			j++
		}
		arg := make([]byte, j-i)
		copy(arg, line[i:j])
		args = append(args, arg)
		i = j
	}
	return args
}

func parseInt(b []byte) (int64, error) {
	if len(b) == 0 || len(b) > 20 {
		return 0, ErrProtocol
	}
	return strconv.ParseInt(string(b), 10, 64)
}

// Writer wraps a buffered writer with RESP encoders. Callers must Flush.
type Writer struct {
	w   *bufio.Writer
	num [32]byte
}

func NewWriter(w *bufio.Writer) *Writer { return &Writer{w: w} }

func (w *Writer) Flush() error { return w.w.Flush() }

// Buffered reports whether output is pending (used to batch pipelined replies).
func (w *Writer) Buffered() int { return w.w.Buffered() }

func (w *Writer) WriteSimple(s string) {
	w.w.WriteByte('+')
	w.w.WriteString(s)
	w.w.WriteString("\r\n")
}

func (w *Writer) WriteError(s string) {
	w.w.WriteByte('-')
	w.w.WriteString(s)
	w.w.WriteString("\r\n")
}

func (w *Writer) WriteInt(n int64) {
	w.w.WriteByte(':')
	w.w.Write(strconv.AppendInt(w.num[:0], n, 10))
	w.w.WriteString("\r\n")
}

func (w *Writer) WriteBulk(b []byte) {
	w.w.WriteByte('$')
	w.w.Write(strconv.AppendInt(w.num[:0], int64(len(b)), 10))
	w.w.WriteString("\r\n")
	w.w.Write(b)
	w.w.WriteString("\r\n")
}

func (w *Writer) WriteBulkString(s string) {
	w.w.WriteByte('$')
	w.w.Write(strconv.AppendInt(w.num[:0], int64(len(s)), 10))
	w.w.WriteString("\r\n")
	w.w.WriteString(s)
	w.w.WriteString("\r\n")
}

func (w *Writer) WriteNull() { w.w.WriteString("$-1\r\n") }

func (w *Writer) WriteArrayHeader(n int) {
	w.w.WriteByte('*')
	w.w.Write(strconv.AppendInt(w.num[:0], int64(n), 10))
	w.w.WriteString("\r\n")
}

// WriteCommand encodes args as a RESP array of bulk strings (client side).
func (w *Writer) WriteCommand(args ...[]byte) {
	w.WriteArrayHeader(len(args))
	for _, a := range args {
		w.WriteBulk(a)
	}
}

// WriteValue encodes an arbitrary reply value (used when relaying a
// forwarded reply back to the original client).
func (w *Writer) WriteValue(v Value) {
	switch v.Type {
	case TypeSimple:
		w.WriteSimple(string(v.Str))
	case TypeError:
		w.WriteError(string(v.Str))
	case TypeInt:
		w.WriteInt(v.Int)
	case TypeBulk:
		w.WriteBulk(v.Str)
	case TypeNull:
		w.WriteNull()
	case TypeArray:
		w.WriteArrayHeader(len(v.Array))
		for _, e := range v.Array {
			w.WriteValue(e)
		}
	}
}

// ValueType enumerates reply kinds.
type ValueType byte

const (
	TypeSimple ValueType = '+'
	TypeError  ValueType = '-'
	TypeInt    ValueType = ':'
	TypeBulk   ValueType = '$'
	TypeArray  ValueType = '*'
	TypeNull   ValueType = '_'
)

// Value is a decoded reply.
type Value struct {
	Type  ValueType
	Str   []byte
	Int   int64
	Array []Value
}

func (v Value) IsError() bool { return v.Type == TypeError }

func (v Value) String() string {
	switch v.Type {
	case TypeInt:
		return strconv.FormatInt(v.Int, 10)
	case TypeNull:
		return "(nil)"
	case TypeArray:
		return fmt.Sprintf("array[%d]", len(v.Array))
	}
	return string(v.Str)
}

// ReadReply decodes one reply value.
func ReadReply(r *bufio.Reader) (Value, error) {
	return readReplyDepth(r, 0)
}

func readReplyDepth(r *bufio.Reader, depth int) (Value, error) {
	if depth > 32 {
		return Value{}, fmt.Errorf("%w: nesting too deep", ErrProtocol)
	}
	line, err := readLine(r, MaxInlineBytes)
	if err != nil {
		return Value{}, err
	}
	if len(line) == 0 {
		return Value{}, fmt.Errorf("%w: empty reply line", ErrProtocol)
	}
	switch line[0] {
	case '+':
		return Value{Type: TypeSimple, Str: line[1:]}, nil
	case '-':
		return Value{Type: TypeError, Str: line[1:]}, nil
	case ':':
		n, err := parseInt(line[1:])
		if err != nil {
			return Value{}, fmt.Errorf("%w: bad integer", ErrProtocol)
		}
		return Value{Type: TypeInt, Int: n}, nil
	case '$':
		n, err := parseInt(line[1:])
		if err != nil {
			return Value{}, fmt.Errorf("%w: bad bulk length", ErrProtocol)
		}
		if n < 0 {
			return Value{Type: TypeNull}, nil
		}
		if n > MaxBulkLen {
			return Value{}, ErrTooLarge
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return Value{}, err
		}
		return Value{Type: TypeBulk, Str: buf[:n:n]}, nil
	case '*':
		n, err := parseInt(line[1:])
		if err != nil {
			return Value{}, fmt.Errorf("%w: bad array length", ErrProtocol)
		}
		if n < 0 {
			return Value{Type: TypeNull}, nil
		}
		if n > MaxArgs {
			return Value{}, ErrTooLarge
		}
		arr := make([]Value, 0, n)
		for i := int64(0); i < n; i++ {
			e, err := readReplyDepth(r, depth+1)
			if err != nil {
				return Value{}, err
			}
			arr = append(arr, e)
		}
		return Value{Type: TypeArray, Array: arr}, nil
	}
	return Value{}, fmt.Errorf("%w: unknown reply type %q", ErrProtocol, line[0])
}
