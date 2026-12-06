package persistence

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Target is what the manager persists: something that can enumerate its
// records and accept replayed ones. The node's store adapter implements it.
type Target interface {
	// ApplyRecord applies a replayed record (last-writer-wins by version).
	ApplyRecord(Record)
	// EachRecord enumerates the current state as OpSet records.
	EachRecord(emit func(Record) error) error
}

// Options configures a Manager.
type Options struct {
	Dir              string
	Fsync            FsyncPolicy
	SnapshotInterval time.Duration // 0 disables periodic snapshots
	SnapshotWALBytes int64         // snapshot when the active segment exceeds this; 0 disables
	Logger           *slog.Logger
}

// RecoveryStats summarises what Recover did.
type RecoveryStats struct {
	SnapshotSeq     uint64        `json:"snapshot_seq"`
	SnapshotRecords int           `json:"snapshot_records"`
	WALSegments     int           `json:"wal_segments"`
	WALRecords      int           `json:"wal_records"`
	TruncatedBytes  int64         `json:"truncated_bytes"`
	MaxVersion      uint64        `json:"max_version"`
	Duration        time.Duration `json:"duration_ns"`
}

// Manager owns the WAL and snapshot lifecycle for one node.
type Manager struct {
	opts   Options
	target Target
	wal    *WAL
	log    *slog.Logger

	snapMu    sync.Mutex
	lastSnap  time.Time
	snapshots int
	stop      chan struct{}
	done      chan struct{}
	closeMu   sync.Mutex
	closed    bool
}

// Open recovers state from opts.Dir into target and opens the WAL for new
// writes. It returns the manager and recovery statistics.
func Open(opts Options, target Target) (*Manager, RecoveryStats, error) {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, RecoveryStats{}, err
	}
	stats, nextSeq, err := Recover(opts.Dir, target, opts.Logger)
	if err != nil {
		return nil, stats, err
	}
	w, err := OpenWAL(opts.Dir, nextSeq, opts.Fsync)
	if err != nil {
		return nil, stats, err
	}
	m := &Manager{opts: opts, target: target, wal: w, log: opts.Logger,
		lastSnap: time.Now(), stop: make(chan struct{}), done: make(chan struct{})}
	go m.loop()
	return m, stats, nil
}

// Recover loads the newest valid snapshot and replays later WAL segments.
// A torn record at the end of the final segment (crash mid-write) is
// truncated. It returns the sequence the next WAL segment should use.
func Recover(dir string, target Target, log *slog.Logger) (RecoveryStats, uint64, error) {
	start := time.Now()
	var st RecoveryStats
	apply := func(r Record) {
		if r.Version > st.MaxVersion {
			st.MaxVersion = r.Version
		}
		target.ApplyRecord(r)
	}

	snaps, err := listSeq(dir, "snapshot-", ".snap")
	if err != nil {
		return st, 0, err
	}
	// newest valid snapshot wins; corrupt ones are skipped
	for i := len(snaps) - 1; i >= 0; i-- {
		n, err := ReadSnapshot(filepath.Join(dir, snapshotName(snaps[i])), apply)
		if err != nil {
			log.Warn("skipping unreadable snapshot", "seq", snaps[i], "err", err)
			continue
		}
		st.SnapshotSeq, st.SnapshotRecords = snaps[i], n
		break
	}

	segs, err := listSegments(dir)
	if err != nil {
		return st, 0, err
	}
	next := st.SnapshotSeq
	if next == 0 {
		next = 1
	}
	for i, seq := range segs {
		if seq < st.SnapshotSeq {
			continue
		}
		last := i == len(segs)-1
		n, trunc, err := replaySegment(filepath.Join(dir, segmentName(seq)), apply, last)
		if err != nil {
			return st, 0, err
		}
		st.WALSegments++
		st.WALRecords += n
		st.TruncatedBytes += trunc
		if trunc > 0 && !last {
			log.Warn("corrupt record in sealed WAL segment; remainder skipped", "seq", seq, "bytes", trunc)
		}
		if seq >= next {
			next = seq + 1
		}
	}
	st.Duration = time.Since(start)
	return st, next, nil
}

func replaySegment(path string, apply func(Record), truncate bool) (int, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return 0, 0, err
	}
	rr := NewRecordReader(newBufReader(f))
	n := 0
	var bad error
	for {
		r, err := rr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			bad = err
			break
		}
		apply(r)
		n++
	}
	f.Close()
	if bad == nil {
		return n, 0, nil
	}
	lost := info.Size() - rr.Offset()
	if truncate {
		if err := os.Truncate(path, rr.Offset()); err != nil {
			return n, lost, fmt.Errorf("truncate torn wal tail: %w", err)
		}
	}
	return n, lost, nil
}

// Append logs a mutation.
func (m *Manager) Append(r Record) error { return m.wal.Append(r) }

// Snapshot writes a full snapshot and discards the WAL segments it covers.
func (m *Manager) Snapshot() error {
	m.snapMu.Lock()
	defer m.snapMu.Unlock()
	seq, err := m.wal.Rotate()
	if err != nil {
		return err
	}
	// The snapshot is taken *after* rotation. Every mutation is applied to
	// memory before it is logged, so anything logged in segments < seq is
	// already visible to EachRecord. Mutations racing with the scan land in
	// segment >= seq and are replayed on top (idempotent by version).
	start := time.Now()
	n, err := WriteSnapshot(m.opts.Dir, seq, m.target.EachRecord)
	if err != nil {
		return err
	}
	if err := RemoveSegmentsBefore(m.opts.Dir, seq); err != nil {
		return err
	}
	RemoveSnapshotsBefore(m.opts.Dir, seq)
	m.lastSnap = time.Now()
	m.snapshots++
	m.log.Info("snapshot written", "seq", seq, "records", n, "took", time.Since(start).Round(time.Millisecond))
	return nil
}

func (m *Manager) loop() {
	defer close(m.done)
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-m.stop:
			return
		case <-t.C:
		}
		due := m.opts.SnapshotInterval > 0 && time.Since(m.lastSnap) >= m.opts.SnapshotInterval
		big := m.opts.SnapshotWALBytes > 0 && m.wal.Size() >= m.opts.SnapshotWALBytes
		if due || big {
			if err := m.Snapshot(); err != nil {
				m.log.Error("snapshot failed", "err", err)
			}
		}
	}
}

// Info reports persistence status for observability.
func (m *Manager) Info() map[string]any {
	m.snapMu.Lock()
	defer m.snapMu.Unlock()
	return map[string]any{
		"dir": m.opts.Dir, "wal_segment": m.wal.Seq(), "wal_segment_bytes": m.wal.Size(),
		"snapshots_taken": m.snapshots, "last_snapshot": m.lastSnap,
	}
}

// Close stops background snapshots and closes the WAL. If finalSnapshot is
// set a snapshot is taken first so the next start-up is fast.
func (m *Manager) Close(finalSnapshot bool) error {
	m.closeMu.Lock()
	defer m.closeMu.Unlock()
	if m.closed {
		return nil
	}
	m.closed = true
	close(m.stop)
	<-m.done
	if finalSnapshot {
		if err := m.Snapshot(); err != nil {
			m.log.Error("final snapshot failed", "err", err)
		}
	}
	return m.wal.Close()
}

func newBufReader(f *os.File) *bufio.Reader { return bufio.NewReaderSize(f, 1<<20) }
