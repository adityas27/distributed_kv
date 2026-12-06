// Package persistence provides durability for a node's local store:
// a segmented write-ahead log (WAL) with CRC-protected records and group
// commit, periodic snapshots, and crash recovery.
//
// Files in the data directory:
//
//	wal-<seq>.log        WAL segments, replayed in sequence order
//	snapshot-<seq>.snap  full state; covers every WAL segment with a lower seq
//
// Recovery loads the newest valid snapshot and replays every segment whose
// sequence is >= the snapshot's. Records carry entry versions and are applied
// last-writer-wins, so replaying a record twice is harmless.
package persistence

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

// Op is a record operation.
type Op byte

const (
	OpSet    Op = 1
	OpDelete Op = 2
)

// Record is one logged mutation. ExpireAt is absolute unix nanoseconds.
type Record struct {
	Op       Op
	Key      string
	Value    []byte
	ExpireAt int64
	Version  uint64
}

const (
	headerSize    = 8                 // u32 payload length + u32 crc32c
	maxRecordSize = 600 * 1024 * 1024 // guards against reading garbage lengths
)

var (
	crcTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrCorrupt marks a record that failed validation (bad CRC, impossible
	// length, or a torn write at the end of a segment).
	ErrCorrupt = errors.New("persistence: corrupt record")
)

// AppendRecord appends the framed encoding of r to dst.
func AppendRecord(dst []byte, r Record) []byte {
	start := len(dst)
	dst = append(dst, 0, 0, 0, 0, 0, 0, 0, 0) // header placeholder
	dst = append(dst, byte(r.Op))
	dst = binary.LittleEndian.AppendUint64(dst, r.Version)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(r.ExpireAt))
	dst = binary.AppendUvarint(dst, uint64(len(r.Key)))
	dst = append(dst, r.Key...)
	dst = binary.AppendUvarint(dst, uint64(len(r.Value)))
	dst = append(dst, r.Value...)
	payload := dst[start+headerSize:]
	binary.LittleEndian.PutUint32(dst[start:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(dst[start+4:], crc32.Checksum(payload, crcTable))
	return dst
}

// DecodePayload parses a record payload (without the frame header).
func DecodePayload(p []byte) (Record, error) {
	var r Record
	if len(p) < 1+8+8 {
		return r, ErrCorrupt
	}
	r.Op = Op(p[0])
	if r.Op != OpSet && r.Op != OpDelete {
		return r, ErrCorrupt
	}
	r.Version = binary.LittleEndian.Uint64(p[1:])
	r.ExpireAt = int64(binary.LittleEndian.Uint64(p[9:]))
	p = p[17:]
	kl, n := binary.Uvarint(p)
	if n <= 0 || n != uvarintLen(kl) || kl > uint64(len(p)-n) {
		return r, ErrCorrupt
	}
	p = p[n:]
	r.Key = string(p[:kl])
	p = p[kl:]
	vl, n := binary.Uvarint(p)
	if n <= 0 || n != uvarintLen(vl) || vl != uint64(len(p)-n) {
		return r, ErrCorrupt
	}
	if vl > 0 {
		r.Value = append([]byte(nil), p[n:]...)
	}
	return r, nil
}

// uvarintLen is the length of the minimal (canonical) encoding of v; the
// decoder rejects overlong varints so every record has exactly one encoding.
func uvarintLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

// RecordReader iterates framed records from a stream.
type RecordReader struct {
	r      io.Reader
	hdr    [headerSize]byte
	buf    []byte
	offset int64 // bytes of fully valid records consumed so far
}

func NewRecordReader(r io.Reader) *RecordReader { return &RecordReader{r: r} }

// Offset is the byte offset just past the last valid record returned.
func (rr *RecordReader) Offset() int64 { return rr.offset }

// Next returns the next record, io.EOF at a clean end, or ErrCorrupt for a
// torn/corrupt record (the caller decides whether to truncate there).
func (rr *RecordReader) Next() (Record, error) {
	if _, err := io.ReadFull(rr.r, rr.hdr[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return Record{}, io.EOF
		}
		return Record{}, ErrCorrupt // partial header = torn write
	}
	n := binary.LittleEndian.Uint32(rr.hdr[:4])
	sum := binary.LittleEndian.Uint32(rr.hdr[4:])
	if n == 0 || n > maxRecordSize {
		return Record{}, ErrCorrupt
	}
	if cap(rr.buf) < int(n) {
		rr.buf = make([]byte, n)
	}
	rr.buf = rr.buf[:n]
	if _, err := io.ReadFull(rr.r, rr.buf); err != nil {
		return Record{}, ErrCorrupt
	}
	if crc32.Checksum(rr.buf, crcTable) != sum {
		return Record{}, ErrCorrupt
	}
	rec, err := DecodePayload(rr.buf)
	if err != nil {
		return Record{}, err
	}
	rr.offset += int64(headerSize) + int64(n)
	return rec, nil
}
