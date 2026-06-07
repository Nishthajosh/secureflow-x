package sstable

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/secureflow-x/secureflow/internal/storage/memtable"
)

func testDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp(".", "sstable-test-*")
	if err != nil {
		t.Fatalf("mkdir temp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func buildTable(t *testing.T) *SSTable {
	t.Helper()
	dir := testDir(t)
	mt := memtable.NewMemTable(1024)
	for _, kv := range []struct{ key, value string }{{"alpha", "1"}, {"bravo", "2"}, {"charlie", "3"}} {
		if err := mt.Put([]byte(kv.key), []byte(kv.value)); err != nil {
			t.Fatalf("memtable put: %v", err)
		}
	}
	table, err := WriteSSTable(filepath.Join(dir, "table.sst"), 0, mt.Iterator())
	if err != nil {
		t.Fatalf("write sstable: %v", err)
	}
	t.Cleanup(func() { _ = table.Close() })
	return table
}

func TestSSTableWriteRead(t *testing.T) {
	table := buildTable(t)
	opened, err := OpenSSTable(table.Path())
	if err != nil {
		t.Fatalf("open sstable: %v", err)
	}
	defer opened.Close()

	value, found, err := opened.Get([]byte("bravo"))
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !found || string(value) != "2" {
		t.Fatalf("expected bravo=2, got found=%v value=%q", found, string(value))
	}
}

func TestSSTableScan(t *testing.T) {
	table := buildTable(t)
	opened, err := OpenSSTable(table.Path())
	if err != nil {
		t.Fatalf("open sstable: %v", err)
	}
	defer opened.Close()

	iter := opened.Iterator()
	keys := make([]string, 0)
	for iter.Next() {
		key, _, _ := iter.Current()
		keys = append(keys, string(key))
	}

	expected := []string{"alpha", "bravo", "charlie"}
	if len(keys) != len(expected) {
		t.Fatalf("expected %d keys, got %d", len(expected), len(keys))
	}
	for i := range expected {
		if keys[i] != expected[i] {
			t.Fatalf("expected key %q at index %d, got %q", expected[i], i, keys[i])
		}
	}
}

func TestSSTableBloomFilter(t *testing.T) {
	table := buildTable(t)
	opened, err := OpenSSTable(table.Path())
	if err != nil {
		t.Fatalf("open sstable: %v", err)
	}
	defer opened.Close()

	if opened.bloom == nil {
		t.Fatal("expected bloom filter to be initialized")
	}
	if !opened.bloom.MayContain([]byte("alpha")) {
		t.Fatal("expected bloom filter to contain inserted key")
	}
	if _, found, err := opened.Get([]byte("missing")); err != nil || found {
		t.Fatalf("expected missing key lookup to be not found, got found=%v err=%v", found, err)
	}
}
