package persistence

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// FsyncPolicy mirrors Redis' appendfsync setting.
type FsyncPolicy int

const (
	// FsyncEverySec: every acknowledged write has reached the OS (survives a
	// process crash); the file is fsynced once per second (an OS crash or
	// power loss can lose up to ~1s of writes).
	FsyncEverySec FsyncPolicy = iota
	// FsyncAlways: every acknowledged write has been fsynced to disk.
	// Concurrent writers are group-committed into a single fsync.
	FsyncAlways
	// FsyncNo: writes reach the OS; flushing to disk is left to the OS.
	FsyncNo
)

func ParseFsync(s string) (FsyncPolicy, error) {
	switch strings.ToLower(s) {
	case "", "everysec":
		return FsyncEverySec, nil
	case "always":
		return FsyncAlways, nil
	case "no", "none", "os":
		return FsyncNo, nil
	}
	return 0, fmt.Errorf("unknown fsync policy %q (want always|everysec|no)", s)
}

var ErrClosed = errors.New("persistence: wal closed")

// WAL is a segmented, group-committing write-ahead log.
//
// Append encodes the record into a shared in-memory batch and blocks until a
// background flusher has written that batch to the OS (and fsynced it, for
// FsyncAlways). Concurrent appenders therefore share one write syscall and
// one fsync instead of serialising on them.
type WAL struct {
	dir    string
	policy FsyncPolicy

	mu       sync.Mutex
	cond     *sync.Cond
	batch    []byte
	spare    []byte
	batchSeq uint64 // id of the batch currently being filled
	doneSeq  uint64 // highest batch id durably written
	err      error  // sticky write error
	closed   bool
	flushing bool

	file    *os.File
	seq     uint64 // current segment sequence
	size    int64  // bytes in current segment
	dirty   bool   // written since last fsync
	wake    chan struct{}
	stop    chan struct{}
	stopped chan struct{}
}

func segmentName(seq uint64) string { return fmt.Sprintf("wal-%016d.log", seq) }

// listSegments returns existing WAL segment sequences in ascending order.
func listSegments(dir string) ([]uint64, error) {
	return listSeq(dir, "wal-", ".log")
}

func listSeq(dir, prefix, suffix string) ([]uint64, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []uint64
	for _, e := range ents {
		n := e.Name()
		if !strings.HasPrefix(n, prefix) || !strings.HasSuffix(n, suffix) {
			continue
		}
		v, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimPrefix(n, prefix), suffix), 10, 64)
		if err == nil {
			out = append(out, v)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

// OpenWAL opens a new segment with sequence seq for appending.
func OpenWAL(dir string, seq uint64, policy FsyncPolicy) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	w := &WAL{dir: dir, policy: policy, wake: make(chan struct{}, 1),
		stop: make(chan struct{}), stopped: make(chan struct{}), batchSeq: 1}
	w.cond = sync.NewCond(&w.mu)
	if err := w.openSegment(seq); err != nil {
		return nil, err
	}
	go w.flushLoop()
	return w, nil
}

func (w *WAL) openSegment(seq uint64) error {
	f, err := os.OpenFile(filepath.Join(w.dir, segmentName(seq)), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	w.file, w.seq, w.size = f, seq, st.Size()
	return nil
}

// Append durably logs r according to the fsync policy.
func (w *WAL) Append(r Record) error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return ErrClosed
	}
	if w.err != nil {
		err := w.err
		w.mu.Unlock()
		return err
	}
	w.batch = AppendRecord(w.batch, r)
	my := w.batchSeq
	w.mu.Unlock()

	select {
	case w.wake <- struct{}{}:
	default:
	}

	w.mu.Lock()
	for w.doneSeq < my && w.err == nil && !w.closed {
		w.cond.Wait()
	}
	err := w.err
	if err == nil && w.doneSeq < my {
		err = ErrClosed
	}
	w.mu.Unlock()
	return err
}

func (w *WAL) flushLoop() {
	defer close(w.stopped)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-w.wake:
			w.flushBatch()
		case <-tick.C:
			if w.policy == FsyncEverySec {
				w.mu.Lock()
				w.syncLocked()
				w.mu.Unlock()
			}
		case <-w.stop:
			w.flushBatch()
			return
		}
	}
}

// flushBatch writes the pending batch outside the lock so that new appends
// can accumulate into the next batch meanwhile (group commit).
func (w *WAL) flushBatch() {
	w.mu.Lock()
	if len(w.batch) == 0 || w.flushing {
		w.mu.Unlock()
		return
	}
	w.flushing = true
	buf := w.batch
	w.batch = w.spare[:0]
	seq := w.batchSeq
	w.batchSeq++
	f := w.file
	w.mu.Unlock()

	_, err := f.Write(buf)
	if err == nil && w.policy == FsyncAlways {
		err = f.Sync()
	}

	w.mu.Lock()
	w.flushing = false
	w.spare = buf[:0]
	if err != nil {
		w.err = fmt.Errorf("wal write: %w", err)
	} else {
		w.size += int64(len(buf))
		w.dirty = w.policy != FsyncAlways
	}
	w.doneSeq = seq
	w.cond.Broadcast()
	more := len(w.batch) > 0
	w.mu.Unlock()
	if more {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
}

func (w *WAL) syncLocked() {
	if w.dirty && w.file != nil {
		if err := w.file.Sync(); err == nil {
			w.dirty = false
		}
	}
}

// drainLocked waits until no batch is pending or in flight. Caller holds mu.
func (w *WAL) drainLocked() {
	for (len(w.batch) > 0 || w.flushing) && w.err == nil {
		if !w.flushing {
			// flush inline: release lock while writing
			w.mu.Unlock()
			w.flushBatch()
			w.mu.Lock()
			continue
		}
		w.cond.Wait()
	}
}

// Rotate seals the current segment and starts a new one, returning the new
// segment's sequence. Everything appended before Rotate returns is in a
// segment with a lower sequence.
func (w *WAL) Rotate() (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, ErrClosed
	}
	w.drainLocked()
	if w.err != nil {
		return 0, w.err
	}
	if err := w.file.Sync(); err != nil {
		return 0, err
	}
	if err := w.file.Close(); err != nil {
		return 0, err
	}
	if err := w.openSegment(w.seq + 1); err != nil {
		w.err = err
		return 0, err
	}
	w.dirty = false
	return w.seq, nil
}

// Seq returns the active segment sequence.
func (w *WAL) Seq() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.seq
}

// Size returns the size of the active segment in bytes.
func (w *WAL) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.size
}

// Sync forces buffered data to disk.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.drainLocked()
	if w.file == nil {
		return ErrClosed
	}
	return w.file.Sync()
}

// Close flushes, fsyncs and closes the log. Pending appends complete first.
func (w *WAL) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.drainLocked()
	w.closed = true
	w.cond.Broadcast()
	w.mu.Unlock()
	close(w.stop)
	<-w.stopped
	w.mu.Lock()
	defer w.mu.Unlock()
	var err error
	if w.file != nil {
		if e := w.file.Sync(); e != nil {
			err = e
		}
		if e := w.file.Close(); e != nil && err == nil {
			err = e
		}
		w.file = nil
	}
	return err
}

// RemoveSegmentsBefore deletes sealed segments with sequence < seq.
func RemoveSegmentsBefore(dir string, seq uint64) error {
	segs, err := listSegments(dir)
	if err != nil {
		return err
	}
	for _, s := range segs {
		if s < seq {
			if err := os.Remove(filepath.Join(dir, segmentName(s))); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return nil
}
