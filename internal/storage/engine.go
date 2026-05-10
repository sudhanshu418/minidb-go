package storage

import (
	"container/heap"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"minidb/internal/storage/index"
	"minidb/internal/txn"
	"minidb/internal/wal"
	"minidb/pkg/types"
)

// StorageEngine defines the interface for data storage.
type StorageEngine interface {
	CreateTable(ctx context.Context, schema types.Schema) (types.TableID, error)
	InsertTuple(ctx context.Context, tid types.TableID, tup *types.Tuple, tx types.TxnID) error
	ScanTable(ctx context.Context, tid types.TableID, tx types.TxnID) (TupleIterator, error)
	GetTuple(ctx context.Context, tid types.TableID, key string, tx types.TxnID) (*types.Tuple, error)

	// Indexing support
	CreateSecondaryIndex(name string) error
	RegisterIndex(tid types.TableID, colIdx int, name string)
	GetIndex(name string) *index.HashIndex

	// Maintenance
	Flush(ctx context.Context) error
	Compact(ctx context.Context) error

	Close() error
}

// TupleIterator abstracts scanning results.
type TupleIterator interface {
	Next() (string, *types.Tuple, bool)
	Close() error
}

// LSMEngine is an implementation of StorageEngine using LSM trees.
type LSMEngine struct {
	mu         sync.RWMutex
	dataDir    string
	wal        *wal.WAL
	memTable   *MemTable
	txnManager *txn.TxnManager

	// Indexes
	indexes      map[string]*index.HashIndex
	tableIndexes map[types.TableID]map[int]string

	// SSTables (Ordered: Newest -> Oldest for priority on reads)
	sstables []*SSTableReader
}

func NewLSMEngine(dataDir string, wal *wal.WAL, tm *txn.TxnManager) *LSMEngine {
	e := &LSMEngine{
		dataDir:      dataDir,
		wal:          wal,
		memTable:     NewMemTable(),
		txnManager:   tm,
		indexes:      make(map[string]*index.HashIndex),
		tableIndexes: make(map[types.TableID]map[int]string),
	}
	// Durability: fsync the WAL before any Commit is marked committed.
	tm.SetCommitSyncer(func(ctx context.Context) error {
		return wal.Flush(ctx)
	})
	return e
}

func (e *LSMEngine) CreateTable(ctx context.Context, schema types.Schema) (types.TableID, error) {
	return 1, nil
}

func (e *LSMEngine) CreateSecondaryIndex(name string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, ok := e.indexes[name]; ok {
		return fmt.Errorf("index %s already exists", name)
	}
	e.indexes[name] = index.NewHashIndex()
	return nil
}

func (e *LSMEngine) RegisterIndex(tid types.TableID, colIdx int, name string) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if _, ok := e.tableIndexes[tid]; !ok {
		e.tableIndexes[tid] = make(map[int]string)
	}
	e.tableIndexes[tid][colIdx] = name
}

func (e *LSMEngine) GetIndex(name string) *index.HashIndex {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.indexes[name]
}

// encodeKey converts a Datum into the string PK used by the storage layer.
// Hot path — avoids fmt.Sprintf reflection for the common scalar types.
func encodeKey(d types.Datum) string {
	switch v := d.(type) {
	case string:
		return v
	case int:
		return strconv.Itoa(v)
	case int64:
		return strconv.FormatInt(v, 10)
	case uint64:
		return strconv.FormatUint(v, 10)
	default:
		return fmt.Sprintf("%v", d)
	}
}

func (e *LSMEngine) InsertTuple(ctx context.Context, tid types.TableID, tup *types.Tuple, tx types.TxnID) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	// update MVCC info
	tup.Xmin = tx
	tup.Xmax = 0

	if len(tup.Values) == 0 {
		return fmt.Errorf("tuple has no values")
	}
	key := encodeKey(tup.Values[0])

	// WAL Entry
	data, err := tup.Serialize()
	if err != nil {
		return err
	}

	if _, err := e.wal.Append(ctx, data); err != nil {
		return err
	}

	// Tell the TxnManager this txn has writes, so its Commit will
	// fsync the WAL. Read-only txns skip the fsync entirely.
	e.txnManager.MarkDirty(tx)

	// Write to MemTable
	e.memTable.Put(key, tup)

	// Write to Secondary Indexes
	if cols, ok := e.tableIndexes[tid]; ok {
		for colIdx, idxName := range cols {
			if colIdx < len(tup.Values) {
				if idx, ok := e.indexes[idxName]; ok {
					val := tup.Values[colIdx]
					idx.Insert(val, key) // Map Val -> PK
				}
			}
		}
	}

	return nil
}

func (e *LSMEngine) ScanTable(ctx context.Context, tid types.TableID, tx types.TxnID) (TupleIterator, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	iters := make([]TupleIterator, 0, 1+len(e.sstables))
	// 1. MemTable (Highest Priority)
	iters = append(iters, &EngineIterator{mit: e.memTable.Iterator()})

	// 2. SSTables (Newest -> Oldest)
	for _, sst := range e.sstables {
		iters = append(iters, sst.Iterator())
	}

	// Merge Iterator
	mergeIter := NewMergeIterator(iters)

	return &TxnIterator{
		iter: mergeIter,
		tm:   e.txnManager,
		tx:   tx,
	}, nil
}

func (e *LSMEngine) GetTuple(ctx context.Context, tid types.TableID, key string, tx types.TxnID) (*types.Tuple, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	// Check MemTable
	if val, ok := e.memTable.Get(key); ok {
		if e.txnManager.IsVisible(tx, val) {
			return val, nil
		}
	}

	// Check SSTables (Newest -> Oldest). Each reader has an in-memory
	// sorted index, so Get is O(log N) per table instead of a full scan.
	for _, sst := range e.sstables {
		if v, ok := sst.Get(key); ok {
			if e.txnManager.IsVisible(tx, v) {
				return v, nil
			}
			// Found but not visible to this txn; keep looking in older
			// generations for an earlier visible version.
		}
	}

	return nil, types.ErrTableNotFound
}

func (e *LSMEngine) Close() error {
	for _, sst := range e.sstables {
		sst.Close()
	}
	return e.wal.Close()
}

// Flush writes MemTable to SSTable
func (e *LSMEngine) Flush(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.memTable.size == 0 {
		return nil
	}

	// swap memtable
	oldMem := e.memTable
	e.memTable = NewMemTable()

	timestamp := time.Now().UnixNano()
	filename := filepath.Join(e.dataDir, fmt.Sprintf("%d.sst", timestamp))

	writer, err := NewSSTableWriter(filename)
	if err != nil {
		return err
	}

	// Write
	it := oldMem.Iterator()
	for {
		k, v, ok := it.Next()
		if !ok {
			break
		}
		if err := writer.WriteTuple(k, v); err != nil {
			writer.Close()
			return err
		}
	}
	writer.Close()

	// Open for reading and prepend to list (Newest first)
	reader, err := NewSSTableReader(filename)
	if err != nil {
		return err
	}
	e.sstables = append([]*SSTableReader{reader}, e.sstables...)

	return nil
}

// Compact merges all SSTables into one.
func (e *LSMEngine) Compact(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if len(e.sstables) <= 1 {
		return nil // Nothing to compact
	}

	// Create Merge Iterator for all SSTables
	iters := make([]TupleIterator, 0, len(e.sstables))
	for _, sst := range e.sstables {
		iters = append(iters, sst.Iterator())
	}
	mergeIter := NewMergeIterator(iters)

	// Output File
	timestamp := time.Now().UnixNano()
	filename := filepath.Join(e.dataDir, fmt.Sprintf("compacted_%d.sst", timestamp))
	writer, err := NewSSTableWriter(filename)
	if err != nil {
		return err
	}

	// Write
	for {
		k, v, ok := mergeIter.Next()
		if !ok {
			break
		}
		// TODO: GC here? Remove aborted?
		if err := writer.WriteTuple(k, v); err != nil {
			writer.Close()
			return err
		}
	}
	writer.Close()

	// Collect old paths before replacing the slice so we can remove them.
	oldPaths := make([]string, 0, len(e.sstables))
	for _, sst := range e.sstables {
		oldPaths = append(oldPaths, sst.path)
		sst.Close()
	}

	// Replace with new
	reader, err := NewSSTableReader(filename)
	if err != nil {
		return err
	}
	e.sstables = []*SSTableReader{reader}

	// Delete old SSTable files. Best-effort: compaction has already
	// succeeded and the new SSTable is in place, so failing to remove
	// stale files shouldn't abort compaction.
	for _, p := range oldPaths {
		_ = os.Remove(p)
	}

	return nil
}

// Helpers

type EngineIterator struct {
	mit *MemTableIterator
}

func (it *EngineIterator) Next() (string, *types.Tuple, bool) { return it.mit.Next() }
func (it *EngineIterator) Close() error                       { return nil }

// mergeHeap implements a min-heap of sub-iterators keyed by current key.
// Ties break on descending iterator index so newer generations (lower
// index, since we store Newest->Oldest) win when duplicates collide.
type mergeHeapEntry struct {
	key  string
	val  *types.Tuple
	idx  int // source iterator index (smaller = newer)
	iter TupleIterator
}

type mergeHeap []*mergeHeapEntry

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	if h[i].key != h[j].key {
		return h[i].key < h[j].key
	}
	return h[i].idx < h[j].idx
}
func (h mergeHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x interface{}) { *h = append(*h, x.(*mergeHeapEntry)) }
func (h *mergeHeap) Pop() interface{} {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

type MergeIterator struct {
	iters []TupleIterator
	h     mergeHeap
}

func NewMergeIterator(iters []TupleIterator) *MergeIterator {
	m := &MergeIterator{iters: iters}
	m.h = make(mergeHeap, 0, len(iters))
	for i, it := range iters {
		if k, v, ok := it.Next(); ok {
			m.h = append(m.h, &mergeHeapEntry{key: k, val: v, idx: i, iter: it})
		}
	}
	heap.Init(&m.h)
	return m
}

func (m *MergeIterator) Next() (string, *types.Tuple, bool) {
	if m.h.Len() == 0 {
		return "", nil, false
	}

	// Smallest key + newest generation sits at the root.
	top := heap.Pop(&m.h).(*mergeHeapEntry)
	k, v := top.key, top.val

	// Advance the source we just consumed.
	if nk, nv, ok := top.iter.Next(); ok {
		heap.Push(&m.h, &mergeHeapEntry{key: nk, val: nv, idx: top.idx, iter: top.iter})
	}

	// Skip older duplicates of the same key from any other source.
	for m.h.Len() > 0 && m.h[0].key == k {
		dup := heap.Pop(&m.h).(*mergeHeapEntry)
		if nk, nv, ok := dup.iter.Next(); ok {
			heap.Push(&m.h, &mergeHeapEntry{key: nk, val: nv, idx: dup.idx, iter: dup.iter})
		}
	}

	return k, v, true
}

func (m *MergeIterator) Close() error {
	for _, it := range m.iters {
		it.Close()
	}
	return nil
}

// TxnIterator wraps an iterator and filters invisible tuples.
type TxnIterator struct {
	iter TupleIterator
	tm   *txn.TxnManager
	tx   types.TxnID
}

func (it *TxnIterator) Next() (string, *types.Tuple, bool) {
	for {
		k, v, ok := it.iter.Next()
		if !ok {
			return "", nil, false
		}
		if it.tm.IsVisible(it.tx, v) {
			return k, v, true
		}
	}
}

func (it *TxnIterator) Close() error {
	return it.iter.Close()
}
