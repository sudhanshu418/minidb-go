package storage

import (
	"sort"
	"sync"

	"minidb/pkg/types"
)

// MemTable is an in-memory table.
// For simplicity, we use a map and sort keys on scan.
type MemTable struct {
	mu   sync.RWMutex
	data map[string]*types.Tuple
	size uint64 // Approximate count
}

func NewMemTable() *MemTable {
	return &MemTable{
		data: make(map[string]*types.Tuple),
	}
}

func (m *MemTable) Put(key string, tuple *types.Tuple) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = tuple
	m.size += 1 // Increment count
}

func (m *MemTable) Get(key string) (*types.Tuple, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	val, ok := m.data[key]
	return val, ok
}

func (m *MemTable) Size() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.data)
}

// Iterator returns a snapshot iterator over the memtable. Keys and
// values are captured under a single lock acquisition so Next does not
// re-enter the mutex per step.
func (m *MemTable) Iterator() *MemTableIterator {
	m.mu.RLock()
	keys := make([]string, 0, len(m.data))
	for k := range m.data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	vals := make([]*types.Tuple, len(keys))
	for i, k := range keys {
		vals[i] = m.data[k]
	}
	m.mu.RUnlock()

	return &MemTableIterator{
		keys: keys,
		vals: vals,
	}
}

type MemTableIterator struct {
	keys []string
	vals []*types.Tuple
	idx  int
}

func (it *MemTableIterator) Next() (string, *types.Tuple, bool) {
	if it.idx >= len(it.keys) {
		return "", nil, false
	}
	k := it.keys[it.idx]
	v := it.vals[it.idx]
	it.idx++
	return k, v, true
}
