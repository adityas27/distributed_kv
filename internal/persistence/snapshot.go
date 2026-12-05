package persistence

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
)

var snapshotMagic = []byte("CPSNAP01")

func snapshotName(seq uint64) string { return fmt.Sprintf("snapshot-%016d.snap", seq) }

// WriteSnapshot atomically writes a snapshot covering all WAL segments with
// sequence < seq. iterate must call emit for every item to persist.
//
// Layout: magic | records... | trailer record (OpDelete, key "\x00end",
// Version = record count). A snapshot without a valid trailer is ignored.
func WriteSnapshot(dir string, seq uint64, iterate func(emit func(Record) error) error) (int, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 0, err
	}
	final := filepath.Join(dir, snapshotName(seq))
	tmp := final + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return 0, err
	}
	bw := bufio.NewWriterSize(f, 1<<20)
	count := 0
	var scratch []byte
	fail := func(e error) (int, error) {
		f.Close()
		os.Remove(tmp)
		return 0, e
	}
	if _, err := bw.Write(snapshotMagic); err != nil {
		return fail(err)
	}
	err = iterate(func(r Record) error {
		scratch = AppendRecord(scratch[:0], r)
		count++
		_, e := bw.Write(scratch)
		return e
	})
	if err != nil {
		return fail(err)
	}
	scratch = AppendRecord(scratch[:0], Record{Op: OpDelete, Key: "\x00end", Version: uint64(count)})
	if _, err := bw.Write(scratch); err != nil {
		return fail(err)
	}
	if err := bw.Flush(); err != nil {
		return fail(err)
	}
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return 0, err
	}
	if err := os.Rename(tmp, final); err != nil {
		os.Remove(tmp)
		return 0, err
	}
	syncDir(dir)
	return count, nil
}

// syncDir makes a rename durable on POSIX systems (not supported on Windows).
func syncDir(dir string) {
	if runtime.GOOS == "windows" {
		return
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		d.Close()
	}
}

var errNoTrailer = errors.New("snapshot: missing or invalid trailer")

// ReadSnapshot streams the records of a snapshot file to fn. It fails if the
// file is truncated or corrupt; records are only delivered after the whole
// file has been validated, so a bad snapshot never partially applies.
func ReadSnapshot(path string, fn func(Record)) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	br := bufio.NewReaderSize(f, 1<<20)
	magic := make([]byte, len(snapshotMagic))
	if _, err := io.ReadFull(br, magic); err != nil || string(magic) != string(snapshotMagic) {
		return 0, fmt.Errorf("snapshot %s: bad magic", path)
	}
	rr := NewRecordReader(br)
	var recs []Record
	for {
		r, err := rr.Next()
		if err != nil {
			return 0, fmt.Errorf("snapshot %s: %w", path, errNoTrailer)
		}
		if r.Op == OpDelete && r.Key == "\x00end" {
			if r.Version != uint64(len(recs)) {
				return 0, fmt.Errorf("snapshot %s: %w", path, errNoTrailer)
			}
			break
		}
		recs = append(recs, r)
	}
	for _, r := range recs {
		fn(r)
	}
	return len(recs), nil
}

// RemoveSnapshotsBefore deletes snapshots with sequence < seq.
func RemoveSnapshotsBefore(dir string, seq uint64) {
	seqs, _ := listSeq(dir, "snapshot-", ".snap")
	for _, s := range seqs {
		if s < seq {
			os.Remove(filepath.Join(dir, snapshotName(s)))
		}
	}
}
