package wal

import (
	"io"
	"os"
	"path/filepath"
	"testing"
)

func testDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp(".", "wal-test-*")
	if err != nil {
		t.Fatalf("mkdir temp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestWALAppendAndRead(t *testing.T) {
	path := filepath.Join(testDir(t), "wal.log")
	log, err := NewWAL(path)
	if err != nil {
		t.Fatalf("new wal: %v", err)
	}
	defer log.Close()

	entries := []WALEntry{{Type: EntryTypePut, Key: []byte("alpha"), Value: []byte("1")}, {Type: EntryTypeDelete, Key: []byte("beta")}}
	for _, entry := range entries {
		if err := log.Append(entry); err != nil {
			t.Fatalf("append: %v", err)
		}
	}

	replayed, err := log.Replay()
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(replayed) != len(entries) {
		t.Fatalf("expected %d entries, got %d", len(entries), len(replayed))
	}
	if string(replayed[0].Key) != "alpha" || string(replayed[0].Value) != "1" {
		t.Fatalf("unexpected first entry: %+v", replayed[0])
	}
	if replayed[1].Type != EntryTypeDelete || string(replayed[1].Key) != "beta" {
		t.Fatalf("unexpected second entry: %+v", replayed[1])
	}
}

func TestWALRecoveryAfterCrash(t *testing.T) {
	path := filepath.Join(testDir(t), "wal.log")
	log, err := NewWAL(path)
	if err != nil {
		t.Fatalf("new wal: %v", err)
	}
	if err := log.Append(WALEntry{Type: EntryTypePut, Key: []byte("recover"), Value: []byte("value")}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	recovered, err := NewWAL(path)
	if err != nil {
		t.Fatalf("reopen wal: %v", err)
	}
	defer recovered.Close()

	replayed, err := recovered.Replay()
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(replayed) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(replayed))
	}
	if string(replayed[0].Key) != "recover" || string(replayed[0].Value) != "value" {
		t.Fatalf("unexpected replay entry: %+v", replayed[0])
	}
}

func TestWALCRCValidation(t *testing.T) {
	path := filepath.Join(testDir(t), "wal.log")
	log, err := NewWAL(path)
	if err != nil {
		t.Fatalf("new wal: %v", err)
	}
	if err := log.Append(WALEntry{Type: EntryTypePut, Key: []byte("crc"), Value: []byte("value")}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read wal: %v", err)
	}
	data[len(data)-1] ^= 0xFF
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write wal: %v", err)
	}

	corrupt, err := NewWAL(path)
	if err != nil {
		t.Fatalf("reopen wal: %v", err)
	}
	defer corrupt.Close()

	if _, err := corrupt.Replay(); err != io.ErrUnexpectedEOF {
		t.Fatalf("expected %v, got %v", io.ErrUnexpectedEOF, err)
	}
}
