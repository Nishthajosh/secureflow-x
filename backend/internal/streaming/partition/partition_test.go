package partition

import (
	"os"
	"testing"
)

func testDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp(".", "partition-test-*")
	if err != nil {
		t.Fatalf("mkdir temp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestPartitionAppend(t *testing.T) {
	p, err := NewPartition("events", 0, testDir(t))
	if err != nil {
		t.Fatalf("new partition: %v", err)
	}
	offset, err := p.Append([]byte("key"), []byte("value"), map[string]string{"source": "test"})
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	if offset != 0 {
		t.Fatalf("expected first offset to be 0, got %d", offset)
	}
	if p.LatestOffset() != 0 {
		t.Fatalf("expected latest offset 0, got %d", p.LatestOffset())
	}
}

func TestPartitionRead(t *testing.T) {
	p, err := NewPartition("events", 0, testDir(t))
	if err != nil {
		t.Fatalf("new partition: %v", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := p.Append([]byte{byte('a' + i)}, []byte{byte('1' + i)}, nil); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	records, err := p.Read(1, 2)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(records))
	}
	if records[0].Offset != 1 || records[1].Offset != 2 {
		t.Fatalf("unexpected offsets: %+v", records)
	}
}

func TestPartitionRetentionPolicy(t *testing.T) {
	p, err := NewPartition("events", 0, testDir(t))
	if err != nil {
		t.Fatalf("new partition: %v", err)
	}
	for i := 0; i < 2; i++ {
		if _, err := p.Append([]byte("key"), []byte("value"), nil); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	records, err := p.Read(0, 10)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("expected records to be retained, got %d", len(records))
	}
	if p.EarliestOffset() != 0 || p.LatestOffset() != 1 {
		t.Fatalf("unexpected offsets earliest=%d latest=%d", p.EarliestOffset(), p.LatestOffset())
	}
}
