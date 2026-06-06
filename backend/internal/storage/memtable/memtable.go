package memtable

import (
	"bytes"
	"sync"

	"github.com/google/btree"
)

type Entry struct {
	Key     []byte
	Value   []byte
	Deleted bool
}

func (e *Entry) Less(than *Entry) bool {
	return bytes.Compare(e.Key, than.Key) < 0
}

type MemTable struct {
	tree    *btree.BTreeG[*Entry]
	size    int64
	maxSize int64
	mu      sync.RWMutex
}

func NewMemTable(maxSize int64) *MemTable {
	return &MemTable{
		tree:    btree.NewG(32, func(a, b *Entry) bool { return a.Less(b) }),
		maxSize: maxSize,
		size:    0,
	}
}

func (m *MemTable) Put(key, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry := &Entry{Key: key, Value: value, Deleted: false}
	
	old, found := m.tree.Get(entry)
	if found {
		m.size -= int64(len(old.Key) + len(old.Value))
	}
	
	m.tree.ReplaceOrInsert(entry)
	m.size += int64(len(key) + len(value))
	
	return nil
}

func (m *MemTable) Get(key []byte) ([]byte, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entry, found := m.tree.Get(&Entry{Key: key})
	if !found || entry.Deleted {
		return nil, false
	}
	return entry.Value, true
}

func (m *MemTable) Delete(key []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	entry := &Entry{Key: key, Deleted: true}
	old, found := m.tree.Get(entry)
	if found {
		m.size -= int64(len(old.Key) + len(old.Value))
	}
	
	m.tree.ReplaceOrInsert(entry)
	m.size += int64(len(key))
	
	return nil
}

type Iterator struct {
	Items []*Entry
	Pos   int
}

func (it *Iterator) Next() bool {
	it.Pos++
	return it.Pos < len(it.Items)
}

func (it *Iterator) Current() ([]byte, []byte, bool) {
	if it.Pos < 0 || it.Pos >= len(it.Items) {
		return nil, nil, false
	}
	entry := it.Items[it.Pos]
	return entry.Key, entry.Value, entry.Deleted
}

func (it *Iterator) Rewind() {
	it.Pos = -1
}

func (m *MemTable) Iterator() *Iterator {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var items []*Entry
	m.tree.Ascend(func(entry *Entry) bool {
		items = append(items, &Entry{
			Key:     append([]byte(nil), entry.Key...),
			Value:   append([]byte(nil), entry.Value...),
			Deleted: entry.Deleted,
		})
		return true
	})

	return &Iterator{Items: items, Pos: -1}
}

func (m *MemTable) IsFull() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.size >= m.maxSize
}

func (m *MemTable) Size() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.size
}
