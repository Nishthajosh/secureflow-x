package memtable_test

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/secureflow-x/secureflow/internal/storage/memtable"
)

func TestPutAndGet(t *testing.T) {
	m := memtable.NewMemTable(1024 * 1024)

	cases := []struct {
		key   string
		value string
	}{
		{"hello", "world"},
		{"foo", "bar"},
		{"key1", "value1"},
	}

	for _, c := range cases {
		if err := m.Put([]byte(c.key), []byte(c.value)); err != nil {
			t.Fatalf("Put(%q) failed: %v", c.key, err)
		}
	}

	for _, c := range cases {
		got, ok := m.Get([]byte(c.key))
		if !ok {
			t.Errorf("Get(%q) = not found, expected found", c.key)
			continue
		}
		if !bytes.Equal(got, []byte(c.value)) {
			t.Errorf("Get(%q) = %q, want %q", c.key, got, c.value)
		}
	}
}

func TestGetMissing(t *testing.T) {
	m := memtable.NewMemTable(1024 * 1024)
	_, ok := m.Get([]byte("missing"))
	if ok {
		t.Error("Get(missing) = found, want not found")
	}
}

func TestOverwrite(t *testing.T) {
	m := memtable.NewMemTable(1024 * 1024)
	m.Put([]byte("key"), []byte("old"))
	m.Put([]byte("key"), []byte("new"))

	got, ok := m.Get([]byte("key"))
	if !ok {
		t.Fatal("Get after overwrite: not found")
	}
	if !bytes.Equal(got, []byte("new")) {
		t.Errorf("Get after overwrite = %q, want %q", got, "new")
	}
}

func TestDelete(t *testing.T) {
	m := memtable.NewMemTable(1024 * 1024)
	m.Put([]byte("toDelete"), []byte("value"))
	m.Delete([]byte("toDelete"))

	_, ok := m.Get([]byte("toDelete"))
	if ok {
		t.Error("Get after Delete = found, want tombstoned/not found")
	}
}

func TestSortedIterator(t *testing.T) {
	m := memtable.NewMemTable(1024 * 1024)

	keys := []string{"charlie", "alice", "bob", "delta", "eve"}
	for _, k := range keys {
		m.Put([]byte(k), []byte("val-"+k))
	}

	it := m.Iterator()
	var result []string
	for it.Next() {
		k, _, _ := it.Current()
		result = append(result, string(k))
	}

	for i := 1; i < len(result); i++ {
		if result[i] < result[i-1] {
			t.Errorf("iterator not sorted at index %d: %q > %q", i, result[i-1], result[i])
		}
	}
}

func TestSizeTracking(t *testing.T) {
	m := memtable.NewMemTable(1024 * 1024)

	if m.Size() != 0 {
		t.Errorf("initial size = %d, want 0", m.Size())
	}

	key := []byte("size-test-key")
	val := []byte("size-test-value")
	m.Put(key, val)

	expected := int64(len(key) + len(val))
	if m.Size() != expected {
		t.Errorf("size after Put = %d, want %d", m.Size(), expected)
	}
}

func TestIsFull(t *testing.T) {
	m := memtable.NewMemTable(100)
	if m.IsFull() {
		t.Error("new empty memtable should not be full")
	}

	// Fill it past 100 bytes
	for i := 0; i < 20; i++ {
		m.Put([]byte(fmt.Sprintf("key-%02d", i)), []byte("val"))
	}

	if !m.IsFull() {
		t.Error("memtable should be full after filling past maxSize")
	}
}

func TestIteratorWithTombstone(t *testing.T) {
	m := memtable.NewMemTable(1024 * 1024)
	m.Put([]byte("alive"), []byte("yes"))
	m.Put([]byte("dead"), []byte("no"))
	m.Delete([]byte("dead"))

	it := m.Iterator()
	deletedSeen := false
	for it.Next() {
		k, _, del := it.Current()
		if bytes.Equal(k, []byte("dead")) {
			deletedSeen = true
			if !del {
				t.Error("expected 'dead' to be marked as deleted in iterator")
			}
		}
	}
	if !deletedSeen {
		t.Error("expected deleted tombstone entry in iterator, but not seen")
	}
}

func TestPutUpdatesExistingSize(t *testing.T) {
	m := memtable.NewMemTable(1024 * 1024)
	m.Put([]byte("k"), []byte("short"))
	sizeAfterFirst := m.Size()

	m.Put([]byte("k"), []byte("a-much-longer-value-here"))
	sizeAfterSecond := m.Size()

	if sizeAfterSecond <= sizeAfterFirst {
		t.Errorf("size should grow after replacing with larger value: first=%d, second=%d",
			sizeAfterFirst, sizeAfterSecond)
	}
}
