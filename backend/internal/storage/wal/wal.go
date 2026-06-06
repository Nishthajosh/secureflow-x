package wal

import (
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

type EntryType byte

const (
	EntryTypePut    EntryType = 1
	EntryTypeDelete EntryType = 2
)

type WALEntry struct {
	Type  EntryType
	Key   []byte
	Value []byte
}

type WAL struct {
	file *os.File
	mu   sync.Mutex
	path string
}

func NewWAL(path string) (*WAL, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	return &WAL{file: file, path: path}, nil
}

func (w *WAL) Append(entry WALEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Calculate total size
	totalSize := 1 + 4 + len(entry.Key) + 4 + len(entry.Value)
	buf := make([]byte, 4+4+totalSize) // length + crc32 + data

	// Write length
	binary.LittleEndian.PutUint32(buf[0:4], uint32(totalSize))

	// Write data
	pos := 8
	buf[pos] = byte(entry.Type)
	pos++
	binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(entry.Key)))
	pos += 4
	copy(buf[pos:], entry.Key)
	pos += len(entry.Key)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(entry.Value)))
	pos += 4
	copy(buf[pos:], entry.Value)

	// Calculate and write CRC32
	crc := crc32.ChecksumIEEE(buf[8:])
	binary.LittleEndian.PutUint32(buf[4:8], crc)

	_, err := w.file.Write(buf)
	if err != nil {
		return err
	}

	return w.file.Sync()
}

func (w *WAL) Replay() ([]WALEntry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	_, err := w.file.Seek(0, 0)
	if err != nil {
		return nil, err
	}

	var entries []WALEntry

	for {
		var lengthBuf [4]byte
		_, err := io.ReadFull(w.file, lengthBuf[:])
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}

		length := binary.LittleEndian.Uint32(lengthBuf[:])

		// Read CRC + data
		dataBuf := make([]byte, 4+length)
		_, err = io.ReadFull(w.file, dataBuf)
		if err != nil {
			return nil, err
		}

		// Verify CRC
		storedCRC := binary.LittleEndian.Uint32(dataBuf[0:4])
		actualCRC := crc32.ChecksumIEEE(dataBuf[4:])
		if storedCRC != actualCRC {
			return nil, io.ErrUnexpectedEOF
		}

		// Parse entry
		pos := 4
		entryType := EntryType(dataBuf[pos])
		pos++
		keyLen := binary.LittleEndian.Uint32(dataBuf[pos : pos+4])
		pos += 4
		key := make([]byte, keyLen)
		copy(key, dataBuf[pos:pos+int(keyLen)])
		pos += int(keyLen)
		valueLen := binary.LittleEndian.Uint32(dataBuf[pos : pos+4])
		pos += 4
		value := make([]byte, valueLen)
		copy(value, dataBuf[pos:pos+int(valueLen)])

		entries = append(entries, WALEntry{
			Type:  entryType,
			Key:   key,
			Value: value,
		})
	}

	return entries, nil
}

func (w *WAL) Rotate() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.file.Close(); err != nil {
		return err
	}

	newFile, err := os.OpenFile(w.path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	w.file = newFile
	return nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}
