package persistence

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// memTarget is a minimal last-writer-wins map used as a persistence target.
type memTarget struct {
	mu   sync.Mutex
	data map[string]Record
}

func newMem() *memTarget { return &memTarget{data: map[string]Record{}} }

func (m *memTarget) ApplyRecord(r Record) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur, ok := m.data[r.Key]; ok && cur.Version > r.Version {
		return
	}
	if r.Op == OpDelete {
		m.data[r.Key] = Record{Op: OpDelete, Key: r.Key, Version: r.Version}
		return
	}
	m.data[r.Key] = r
}

func (m *memTarget) EachRecord(emit func(Record) error) error {
	m.mu.Lock()
	recs := make([]Record, 0, len(m.data))
	for _, r := range m.data {
		if r.Op == OpSet {
			recs = append(recs, r)
		}
	}
	m.mu.Unlock()
	for _, r := range recs {
		if err := emit(r); err != nil {
			return err
		}
	}
	return nil
}

func (m *memTarget) live() map[string]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]string{}
	for k, r := range m.data {
		if r.Op == OpSet {
			out[k] = string(r.Value)
		}
	}
	return out
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func TestRecordRoundTrip(t *testing.T) {
	in := []Record{
		{Op: OpSet, Key: "k", Value: []byte("v"), Version: 7, ExpireAt: 123},
		{Op: OpSet, Key: "", Value: nil, Version: 1},
		{Op: OpDelete, Key: "gone", Version: 9},
		{Op: OpSet, Key: "big", Value: bytes.Repeat([]byte("x"), 70000), Version: 2},
	}
	var buf []byte
	for _, r := range in {
		buf = AppendRecord(buf, r)
	}
	rr := NewRecordReader(bytes.NewReader(buf))
	for i, want := range in {
		got, err := rr.Next()
		if err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
		if got.Op != want.Op || got.Key != want.Key || !bytes.Equal(got.Value, want.Value) || got.Version != want.Version || got.ExpireAt != want.ExpireAt {
			t.Fatalf("record %d mismatch: %+v", i, got)
		}
	}
	if _, err := rr.Next(); err != io.EOF {
		t.Fatalf("want EOF, got %v", err)
	}
}

func TestCorruptionDetected(t *testing.T) {
	buf := AppendRecord(nil, Record{Op: OpSet, Key: "k", Value: []byte("value"), Version: 1})
	for i := range buf {
		bad := append([]byte(nil), buf...)
		bad[i] ^= 0x40
		if _, err := NewRecordReader(bytes.NewReader(bad)).Next(); err == nil {
			// flipping a bit must never yield a different valid record
			t.Fatalf("bit flip at byte %d not detected", i)
		}
	}
}

func FuzzDecodePayload(f *testing.F) {
	f.Add(AppendRecord(nil, Record{Op: OpSet, Key: "k", Value: []byte("v"), Version: 1})[headerSize:])
	f.Add([]byte{1, 2, 3})
	f.Fuzz(func(t *testing.T, p []byte) {
		r, err := DecodePayload(p)
		if err != nil {
			return
		}
		// anything that decodes must re-encode to the same payload
		again := AppendRecord(nil, r)[headerSize:]
		if !bytes.Equal(again, p) {
			t.Fatalf("decode/encode not symmetric")
		}
	})
}

func open(t *testing.T, dir string, target Target, opts ...func(*Options)) (*Manager, RecoveryStats) {
	t.Helper()
	o := Options{Dir: dir, Fsync: FsyncEverySec, Logger: quiet}
	for _, f := range opts {
		f(&o)
	}
	m, st, err := Open(o, target)
	if err != nil {
		t.Fatal(err)
	}
	return m, st
}

func TestWALReplay(t *testing.T) {
	dir := t.TempDir()
	m, _ := open(t, dir, newMem())
	for i := 0; i < 100; i++ {
		if err := m.Append(Record{Op: OpSet, Key: fmt.Sprint("k", i%10), Value: []byte(fmt.Sprint(i)), Version: uint64(i + 1)}); err != nil {
			t.Fatal(err)
		}
	}
	m.Append(Record{Op: OpDelete, Key: "k3", Version: 1000})
	if err := m.Close(false); err != nil {
		t.Fatal(err)
	}
	tgt := newMem()
	m2, st := open(t, dir, tgt)
	defer m2.Close(false)
	live := tgt.live()
	if st.WALRecords != 101 || len(live) != 9 || live["k9"] != "99" {
		t.Fatalf("replayed %d records, live=%v", st.WALRecords, live)
	}
	if _, ok := live["k3"]; ok {
		t.Fatal("deleted key recovered")
	}
	if st.MaxVersion != 1000 {
		t.Fatalf("max version %d", st.MaxVersion)
	}
}

// Simulates a crash in the middle of a write: the final record is torn.
func TestTornTailTruncated(t *testing.T) {
	dir := t.TempDir()
	m, _ := open(t, dir, newMem())
	for i := 0; i < 10; i++ {
		m.Append(Record{Op: OpSet, Key: fmt.Sprint("k", i), Value: []byte("v"), Version: uint64(i + 1)})
	}
	seq := m.wal.Seq()
	m.Close(false)
	path := filepath.Join(dir, segmentName(seq))
	full, _ := os.ReadFile(path)
	partial := AppendRecord(nil, Record{Op: OpSet, Key: "torn", Value: bytes.Repeat([]byte("z"), 100), Version: 99})
	os.WriteFile(path, append(full, partial[:len(partial)/2]...), 0o644)

	tgt := newMem()
	m2, st := open(t, dir, tgt)
	if st.WALRecords != 10 || st.TruncatedBytes == 0 || len(tgt.live()) != 10 {
		t.Fatalf("stats %+v live=%d", st, len(tgt.live()))
	}
	// new writes after truncation must be readable on the next recovery
	m2.Append(Record{Op: OpSet, Key: "after", Value: []byte("ok"), Version: 100})
	m2.Close(false)
	tgt3 := newMem()
	m3, st3 := open(t, dir, tgt3)
	defer m3.Close(false)
	if tgt3.live()["after"] != "ok" || st3.TruncatedBytes != 0 {
		t.Fatalf("write after truncation lost: %+v", st3)
	}
}

func TestSnapshotAndCompaction(t *testing.T) {
	dir := t.TempDir()
	tgt := newMem()
	m, _ := open(t, dir, tgt)
	write := func(k, v string, ver uint64) {
		r := Record{Op: OpSet, Key: k, Value: []byte(v), Version: ver}
		tgt.ApplyRecord(r) // memory first, then log (as the node does)
		m.Append(r)
	}
	for i := 0; i < 50; i++ {
		write(fmt.Sprint("a", i), "1", uint64(i+1))
	}
	if err := m.Snapshot(); err != nil {
		t.Fatal(err)
	}
	write("a1", "updated", 500)
	write("b", "new", 501)
	m.Close(false)

	segs, _ := listSegments(dir)
	snaps, _ := listSeq(dir, "snapshot-", ".snap")
	if len(snaps) != 1 || segs[0] < snaps[0] {
		t.Fatalf("old segments not compacted: segs=%v snaps=%v", segs, snaps)
	}
	tgt2 := newMem()
	m2, st := open(t, dir, tgt2)
	defer m2.Close(false)
	live := tgt2.live()
	if st.SnapshotRecords != 50 || st.WALRecords != 2 || len(live) != 51 || live["a1"] != "updated" {
		t.Fatalf("recovery %+v live=%d a1=%q", st, len(live), live["a1"])
	}
}

func TestCorruptSnapshotFallsBack(t *testing.T) {
	dir := t.TempDir()
	tgt := newMem()
	m, _ := open(t, dir, tgt)
	r := Record{Op: OpSet, Key: "k", Value: []byte("v"), Version: 1}
	tgt.ApplyRecord(r)
	m.Append(r)
	m.Snapshot()
	m.Close(false)
	snaps, _ := listSeq(dir, "snapshot-", ".snap")
	p := filepath.Join(dir, snapshotName(snaps[0]))
	data, _ := os.ReadFile(p)
	os.WriteFile(p, data[:len(data)-3], 0o644) // truncated trailer
	tgt2 := newMem()
	m2, st := open(t, dir, tgt2)
	defer m2.Close(false)
	if st.SnapshotSeq != 0 {
		t.Fatal("corrupt snapshot was used")
	}
	_ = st
}

func TestConcurrentAppendGroupCommit(t *testing.T) {
	for _, policy := range []FsyncPolicy{FsyncAlways, FsyncEverySec, FsyncNo} {
		dir := t.TempDir()
		src := newMem()
		m, _ := open(t, dir, src, func(o *Options) { o.Fsync = policy })
		var wg sync.WaitGroup
		const G, N = 16, 200
		for g := 0; g < G; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				for i := 0; i < N; i++ {
					r := Record{Op: OpSet, Key: fmt.Sprintf("g%d-%d", g, i), Value: []byte("v"), Version: uint64(g*N + i + 1)}
					src.ApplyRecord(r) // memory first, then log (node contract)
					if err := m.Append(r); err != nil {
						t.Error(err)
						return
					}
				}
			}(g)
		}
		// snapshots racing with the writers must never lose a write
		snapDone := make(chan struct{})
		go func() {
			defer close(snapDone)
			for i := 0; i < 5; i++ {
				if err := m.Snapshot(); err != nil {
					t.Error(err)
				}
				time.Sleep(time.Millisecond)
			}
		}()
		wg.Wait()
		<-snapDone
		m.Close(false)
		tgt := newMem()
		_, st, err := Recover(dir, tgt, quiet)
		if err != nil {
			t.Fatal(err)
		}
		if got := len(tgt.live()); got != G*N {
			t.Fatalf("policy %d: recovered %d of %d (stats %+v)", policy, got, G*N, st)
		}
	}
}

func TestPeriodicSnapshot(t *testing.T) {
	dir := t.TempDir()
	tgt := newMem()
	m, _ := open(t, dir, tgt, func(o *Options) { o.SnapshotWALBytes = 1024 })
	defer m.Close(false)
	for i := 0; i < 100; i++ {
		r := Record{Op: OpSet, Key: fmt.Sprint(i), Value: bytes.Repeat([]byte("v"), 64), Version: uint64(i + 1)}
		tgt.ApplyRecord(r)
		m.Append(r)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if snaps, _ := listSeq(dir, "snapshot-", ".snap"); len(snaps) > 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("size-triggered snapshot did not happen")
}

func BenchmarkAppendEverySec(b *testing.B) {
	m, _, _ := Open(Options{Dir: b.TempDir(), Fsync: FsyncEverySec, Logger: quiet}, newMem())
	defer m.Close(false)
	val := bytes.Repeat([]byte("v"), 100)
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			m.Append(Record{Op: OpSet, Key: "key", Value: val, Version: uint64(i)})
			i++
		}
	})
}
