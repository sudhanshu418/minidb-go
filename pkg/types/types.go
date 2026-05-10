package types

import (
	"encoding/binary"
	"fmt"
	"io"
	"math"
)

// Basic Identifier Types
type TableID uint32
type TxnID uint64
type PageID uint64

// Datum represents a value in a tuple.
// For now, we use interface{}, but later we can make this more type-safe.
type Datum interface{}

// Tuple represents a row in the database.
type Tuple struct {
	Values []Datum
	// MVCC Header
	Xmin TxnID
	Xmax TxnID
}

// Schema defines the structure of a table.
type Schema struct {
	ColNames []string
	ColTypes []string // simplified: "int", "string", etc.
}

// Common errors
var ErrEOF = io.EOF
var ErrTableNotFound = fmt.Errorf("table not found")
var ErrTxnAborted = fmt.Errorf("transaction aborted")

// Compact binary format for persisted tuples. Replaces the previous gob
// encoding, which was slow (new encoder per call) and — more importantly —
// silently dropped Xmin/Xmax so MVCC state was lost on flush.
//
// Layout:
//   [u64 Xmin] [u64 Xmax] [u32 numValues]
//   per value: [u8 typeTag] + payload
//
// Type tags:
//   0 = nil
//   1 = int    (encoded as int64)
//   2 = string (u32 len + bytes)
//   3 = int64
//   4 = bool   (1 byte)
//   5 = float64
//   6 = uint64
const (
	tagNil     = 0
	tagInt     = 1
	tagString  = 2
	tagInt64   = 3
	tagBool    = 4
	tagFloat64 = 5
	tagUint64  = 6
)

func appendUint32(b []byte, v uint32) []byte {
	var tmp [4]byte
	binary.BigEndian.PutUint32(tmp[:], v)
	return append(b, tmp[:]...)
}

func appendUint64(b []byte, v uint64) []byte {
	var tmp [8]byte
	binary.BigEndian.PutUint64(tmp[:], v)
	return append(b, tmp[:]...)
}

func readUint32(r *bytesReader) (uint32, error) {
	if r.pos+4 > len(r.buf) {
		return 0, io.ErrUnexpectedEOF
	}
	v := binary.BigEndian.Uint32(r.buf[r.pos:])
	r.pos += 4
	return v, nil
}

func readUint64(r *bytesReader) (uint64, error) {
	if r.pos+8 > len(r.buf) {
		return 0, io.ErrUnexpectedEOF
	}
	v := binary.BigEndian.Uint64(r.buf[r.pos:])
	r.pos += 8
	return v, nil
}

type bytesReader struct {
	buf []byte
	pos int
}

// Serialize encodes the tuple into a compact binary form.
func (t *Tuple) Serialize() ([]byte, error) {
	// Pre-size a reasonable buffer: header + per-value overhead.
	buf := make([]byte, 0, 20+len(t.Values)*8)
	buf = appendUint64(buf, uint64(t.Xmin))
	buf = appendUint64(buf, uint64(t.Xmax))
	buf = appendUint32(buf, uint32(len(t.Values)))

	for _, v := range t.Values {
		switch x := v.(type) {
		case nil:
			buf = append(buf, tagNil)
		case int:
			buf = append(buf, tagInt)
			buf = appendUint64(buf, uint64(int64(x)))
		case int64:
			buf = append(buf, tagInt64)
			buf = appendUint64(buf, uint64(x))
		case uint64:
			buf = append(buf, tagUint64)
			buf = appendUint64(buf, x)
		case string:
			buf = append(buf, tagString)
			buf = appendUint32(buf, uint32(len(x)))
			buf = append(buf, x...)
		case bool:
			buf = append(buf, tagBool)
			if x {
				buf = append(buf, 1)
			} else {
				buf = append(buf, 0)
			}
		case float64:
			buf = append(buf, tagFloat64)
			buf = appendUint64(buf, math.Float64bits(x))
		default:
			return nil, fmt.Errorf("unsupported datum type %T", v)
		}
	}
	return buf, nil
}

// DeserializeTuple decodes the compact binary form.
func DeserializeTuple(data []byte) (*Tuple, error) {
	r := &bytesReader{buf: data}

	xmin, err := readUint64(r)
	if err != nil {
		return nil, err
	}
	xmax, err := readUint64(r)
	if err != nil {
		return nil, err
	}
	n, err := readUint32(r)
	if err != nil {
		return nil, err
	}

	values := make([]Datum, n)
	for i := uint32(0); i < n; i++ {
		if r.pos >= len(r.buf) {
			return nil, io.ErrUnexpectedEOF
		}
		tag := r.buf[r.pos]
		r.pos++
		switch tag {
		case tagNil:
			values[i] = nil
		case tagInt:
			v, err := readUint64(r)
			if err != nil {
				return nil, err
			}
			values[i] = int(int64(v))
		case tagInt64:
			v, err := readUint64(r)
			if err != nil {
				return nil, err
			}
			values[i] = int64(v)
		case tagUint64:
			v, err := readUint64(r)
			if err != nil {
				return nil, err
			}
			values[i] = v
		case tagString:
			l, err := readUint32(r)
			if err != nil {
				return nil, err
			}
			if r.pos+int(l) > len(r.buf) {
				return nil, io.ErrUnexpectedEOF
			}
			values[i] = string(r.buf[r.pos : r.pos+int(l)])
			r.pos += int(l)
		case tagBool:
			if r.pos >= len(r.buf) {
				return nil, io.ErrUnexpectedEOF
			}
			values[i] = r.buf[r.pos] != 0
			r.pos++
		case tagFloat64:
			v, err := readUint64(r)
			if err != nil {
				return nil, err
			}
			values[i] = math.Float64frombits(v)
		default:
			return nil, fmt.Errorf("unknown datum tag %d", tag)
		}
	}

	return &Tuple{
		Values: values,
		Xmin:   TxnID(xmin),
		Xmax:   TxnID(xmax),
	}, nil
}
