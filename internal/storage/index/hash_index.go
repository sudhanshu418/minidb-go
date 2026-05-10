package index

import (
	"sync"
)

// Index defines an interface for secondary indexes.
type Index interface {
	Insert(key interface{}, value string) // Value is PK or Tuple Pointer (here PK: string)
	Get(key interface{}) []string         // Returns list of PKs
}

// HashIndex is a simple in-memory hash map index supporting equality
// lookups. For each indexed value we keep both the ordered slice of
// PKs (so Get returns a stable list) and a set used for O(1) dedup on
// insert.
type HashIndex struct {
	mu sync.RWMutex
	// Key -> []PK (ordered)
	data map[interface{}][]string
	// Key -> set of PKs for dedup
	seen map[interface{}]map[string]struct{}
}

func NewHashIndex() *HashIndex {
	return &HashIndex{
		data: make(map[interface{}][]string),
		seen: make(map[interface{}]map[string]struct{}),
	}
}

func (idx *HashIndex) Insert(key interface{}, pk string) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	set, ok := idx.seen[key]
	if !ok {
		set = make(map[string]struct{})
		idx.seen[key] = set
	}
	if _, dup := set[pk]; dup {
		return
	}
	set[pk] = struct{}{}
	idx.data[key] = append(idx.data[key], pk)
}

func (idx *HashIndex) Get(key interface{}) []string {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if vals, ok := idx.data[key]; ok {
		ret := make([]string, len(vals))
		copy(ret, vals)
		return ret
	}
	return nil
}
