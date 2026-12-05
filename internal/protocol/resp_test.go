package protocol

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func reader(s string) *bufio.Reader { return bufio.NewReader(strings.NewReader(s)) }

func TestReadCommandArray(t *testing.T) {
	args, err := ReadCommand(reader("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhe\r\nl\r\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(args) != 3 || string(args[0]) != "SET" || string(args[2]) != "he\r\nl" {
		t.Fatalf("got %q", args)
	}
}

func TestReadCommandInline(t *testing.T) {
	r := reader("\r\nSET greeting \"hello world\"\r\nGET  x\n")
	a, err := ReadCommand(r)
	if err != nil || len(a) != 3 || string(a[2]) != "hello world" {
		t.Fatalf("got %q %v", a, err)
	}
	a, err = ReadCommand(r)
	if err != nil || len(a) != 2 || string(a[1]) != "x" {
		t.Fatalf("got %q %v", a, err)
	}
	if _, err := ReadCommand(r); !errors.Is(err, io.EOF) {
		t.Fatalf("want EOF, got %v", err)
	}
}

func TestReadCommandPipelined(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(bufio.NewWriter(&buf))
	for i := 0; i < 100; i++ {
		w.WriteCommand([]byte("GET"), []byte("key"))
	}
	w.Flush()
	r := bufio.NewReader(&buf)
	for i := 0; i < 100; i++ {
		a, err := ReadCommand(r)
		if err != nil || string(a[1]) != "key" {
			t.Fatalf("cmd %d: %q %v", i, a, err)
		}
	}
}

func TestReadCommandErrors(t *testing.T) {
	for _, in := range []string{
		"*1\r\n:3\r\n",            // not a bulk
		"*1\r\n$-5\r\nabc\r\n",    // negative length
		"*1\r\n$3\r\nabcde\r\n",   // missing CRLF after bulk
		"*x\r\n",                  // bad count
		"*99999999999\r\n",        // too many args
		"*1\r\n$999999999999\r\n", // too large bulk
	} {
		if _, err := ReadCommand(reader(in)); err == nil {
			t.Errorf("%q: expected error", in)
		}
	}
	if _, err := ReadCommand(reader("*2\r\n$3\r\nGET\r\n")); !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("truncated: got %v", err)
	}
}

func TestReplyRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(bufio.NewWriter(&buf))
	vals := []Value{
		{Type: TypeSimple, Str: []byte("OK")},
		{Type: TypeError, Str: []byte("ERR boom")},
		{Type: TypeInt, Int: -42},
		{Type: TypeBulk, Str: []byte("bin\x00ary\r\n")},
		{Type: TypeNull},
		{Type: TypeArray, Array: []Value{{Type: TypeInt, Int: 1}, {Type: TypeBulk, Str: []byte("x")}}},
	}
	for _, v := range vals {
		w.WriteValue(v)
	}
	w.Flush()
	r := bufio.NewReader(&buf)
	for i, want := range vals {
		got, err := ReadReply(r)
		if err != nil {
			t.Fatal(err)
		}
		if got.Type != want.Type || string(got.Str) != string(want.Str) || got.Int != want.Int || len(got.Array) != len(want.Array) {
			t.Fatalf("value %d: got %+v want %+v", i, got, want)
		}
	}
}

// FuzzReadCommand checks the parser never panics or over-allocates on
// arbitrary input, and that whatever it parses re-encodes identically.
func FuzzReadCommand(f *testing.F) {
	for _, s := range []string{"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", "PING\r\n", "SET a \"b c\"\r\n", "*0\r\n", "$3\r\nabc\r\n", "*1\r\n$0\r\n\r\n"} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		r := bufio.NewReader(bytes.NewReader(data))
		for i := 0; i < 16; i++ {
			args, err := ReadCommand(r)
			if err != nil {
				return
			}
			var buf bytes.Buffer
			w := NewWriter(bufio.NewWriter(&buf))
			w.WriteCommand(args...)
			w.Flush()
			again, err := ReadCommand(bufio.NewReader(&buf))
			if err != nil || len(again) != len(args) {
				t.Fatalf("re-encode mismatch: %q vs %q (%v)", args, again, err)
			}
			for j := range args {
				if !bytes.Equal(args[j], again[j]) {
					t.Fatalf("arg %d differs", j)
				}
			}
		}
	})
}

func FuzzReadReply(f *testing.F) {
	for _, s := range []string{"+OK\r\n", "-ERR x\r\n", ":12\r\n", "$3\r\nabc\r\n", "$-1\r\n", "*2\r\n:1\r\n$1\r\nx\r\n"} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = ReadReply(bufio.NewReader(bytes.NewReader(data)))
	})
}
