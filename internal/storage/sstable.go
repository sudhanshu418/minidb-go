package storage

import (
	"bufio"
	"encoding/binary"
	"io"
	"os"
	"sort"

	"minidb/pkg/types"
)

// SSTableWriter writes sorted key-values to a file.
// The underlying file descriptor is wrapped in a bufio.Writer so that
// WriteTuple does not emit four separate syscalls per row.
type SSTableWriter struct {
	file *os.File
	buf  *bufio.Writer
}

func NewSSTableWriter(path string) (*SSTableWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &SSTableWriter{file: f, buf: bufio.NewWriter(f)}, nil
}

// WriteTuple writes a key-value pair. Keys must be sorted.
// Format: KeyLen(4) + Key + ValLen(4) + Value
func (w *SSTableWriter) WriteTuple(key string, tuple *types.Tuple) error {
	valBytes, err := tuple.Serialize()
	if err != nil {
		return err
	}

	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(key)))
	if _, err := w.buf.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.buf.WriteString(key); err != nil {
		return err
	}
	binary.BigEndian.PutUint32(hdr[:], uint32(len(valBytes)))
	if _, err := w.buf.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.buf.Write(valBytes); err != nil {
		return err
	}
	return nil
}

func (w *SSTableWriter) Close() error {
	if err := w.buf.Flush(); err != nil {
		w.file.Close()
		return err
	}
	return w.file.Close()
}

// SSTableReader caches the full SSTable in memory on open.
// Keys are held in sorted order so Get is O(log N) and Iterator is O(1)
// per step with no disk I/O or deserialization on the hot path.
type SSTableReader struct {
	path string
	keys []string
	vals []*types.Tuple
}

func NewSSTableReader(path string) (*SSTableReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	r := &SSTableReader{path: path}
	reader := bufio.NewReader(f)
	var hdr [4]byte

	for {
		if _, err := io.ReadFull(reader, hdr[:]); err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}
		keyLen := binary.BigEndian.Uint32(hdr[:])

		keyBytes := make([]byte, keyLen)
		if _, err := io.ReadFull(reader, keyBytes); err != nil {
			return nil, err
		}

		if _, err := io.ReadFull(reader, hdr[:]); err != nil {
			return nil, err
		}
		valLen := binary.BigEndian.Uint32(hdr[:])

		valBytes := make([]byte, valLen)
		if _, err := io.ReadFull(reader, valBytes); err != nil {
			return nil, err
		}

		tuple, err := types.DeserializeTuple(valBytes)
		if err != nil {
			return nil, err
		}

		r.keys = append(r.keys, string(keyBytes))
		r.vals = append(r.vals, tuple)
	}

	return r, nil
}

func (r *SSTableReader) Close() error {
	return nil
}

// Get returns the tuple for key via binary search on the cached index.
func (r *SSTableReader) Get(key string) (*types.Tuple, bool) {
	i := sort.SearchStrings(r.keys, key)
	if i < len(r.keys) && r.keys[i] == key {
		return r.vals[i], true
	}
	return nil, false
}

// Iterator returns an iterator over the SSTable contents.
func (r *SSTableReader) Iterator() *SSTableIterator {
	return &SSTableIterator{reader: r, idx: 0}
}

type SSTableIterator struct {
	reader *SSTableReader
	idx    int
	err    error
}

func (it *SSTableIterator) Next() (string, *types.Tuple, bool) {
	if it.idx >= len(it.reader.keys) {
		return "", nil, false
	}
	k := it.reader.keys[it.idx]
	v := it.reader.vals[it.idx]
	it.idx++
	return k, v, true
}

func (it *SSTableIterator) Error() error {
	return it.err
}

func (it *SSTableIterator) Close() error {
	return nil
}
