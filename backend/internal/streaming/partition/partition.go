package partition

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type PartitionRecord struct {
	Offset    int64
	Timestamp int64
	Key       []byte
	Value     []byte
	Headers   map[string]string
}

type Partition struct {
	topicName   string
	index       int
	dataDir     string
	activeFile  *os.File
	indexFile   *os.File
	startOffset int64
	endOffset   int64
	size        int64
	mu          sync.RWMutex
}

func NewPartition(topicName string, index int, dataDir string) (*Partition, error) {
	partitionDir := filepath.Join(dataDir, topicName, fmt.Sprintf("partition-%d", index))
	if err := os.MkdirAll(partitionDir, 0755); err != nil {
		return nil, err
	}

	dataFile := filepath.Join(partitionDir, "data.log")
	indexFilePath := filepath.Join(partitionDir, "index.idx")

	file, err := os.OpenFile(dataFile, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}

	idxFile, err := os.OpenFile(indexFilePath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		file.Close()
		return nil, err
	}

	stat, _ := file.Stat()
	size := stat.Size()

	return &Partition{
		topicName:   topicName,
		index:       index,
		dataDir:     dataDir,
		activeFile:  file,
		indexFile:   idxFile,
		startOffset: 0,
		endOffset:   0,
		size:        size,
	}, nil
}

func (p *Partition) Append(key, value []byte, headers map[string]string) (int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	offset := p.endOffset
	timestamp := time.Now().Unix()

	// Serialize headers
	headersBuf := serializeHeaders(headers)

	// Build record: [offset][timestamp][key_len][key][value_len][value][headers_len][headers]
	recordSize := 8 + 8 + 4 + len(key) + 4 + len(value) + 4 + len(headersBuf)
	buf := make([]byte, recordSize)

	pos := 0
	binary.LittleEndian.PutUint64(buf[pos:pos+8], uint64(offset))
	pos += 8
	binary.LittleEndian.PutUint64(buf[pos:pos+8], uint64(timestamp))
	pos += 8
	binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(key)))
	pos += 4
	copy(buf[pos:], key)
	pos += len(key)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(value)))
	pos += 4
	copy(buf[pos:], value)
	pos += len(value)
	binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(headersBuf)))
	pos += 4
	copy(buf[pos:], headersBuf)

	// Write to file
	n, err := p.activeFile.Write(buf)
	if err != nil {
		return 0, err
	}

	// Update index (offset → file position)
	indexEntry := make([]byte, 16)
	binary.LittleEndian.PutUint64(indexEntry[0:8], uint64(offset))
	binary.LittleEndian.PutUint64(indexEntry[8:16], uint64(p.size))
	p.indexFile.Write(indexEntry)

	p.size += int64(n)
	p.endOffset++

	return offset, nil
}

func (p *Partition) Read(startOffset, limit int64) ([]PartitionRecord, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if startOffset < p.startOffset {
		return nil, fmt.Errorf("offset out of range")
	}
	if startOffset >= p.endOffset {
		return make([]PartitionRecord, 0), nil
	}

	// Seek to offset
	filePos, err := p.findFilePosition(startOffset)
	if err != nil {
		return nil, err
	}

	p.activeFile.Seek(filePos, 0)

	records := make([]PartitionRecord, 0, limit)
	for int64(len(records)) < limit {
		record, err := p.readRecord()
		if err != nil {
			break
		}
		records = append(records, record)
	}

	return records, nil
}

func (p *Partition) readRecord() (PartitionRecord, error) {
	header := make([]byte, 16)
	if _, err := p.activeFile.Read(header); err != nil {
		return PartitionRecord{}, err
	}

	offset := int64(binary.LittleEndian.Uint64(header[0:8]))
	timestamp := int64(binary.LittleEndian.Uint64(header[8:16]))

	var keyLen, valueLen, headersLen uint32
	binary.Read(p.activeFile, binary.LittleEndian, &keyLen)
	key := make([]byte, keyLen)
	p.activeFile.Read(key)

	binary.Read(p.activeFile, binary.LittleEndian, &valueLen)
	value := make([]byte, valueLen)
	p.activeFile.Read(value)

	binary.Read(p.activeFile, binary.LittleEndian, &headersLen)
	headersBuf := make([]byte, headersLen)
	p.activeFile.Read(headersBuf)
	headers := deserializeHeaders(headersBuf)

	return PartitionRecord{
		Offset:    offset,
		Timestamp: timestamp,
		Key:       key,
		Value:     value,
		Headers:   headers,
	}, nil
}

func (p *Partition) findFilePosition(offset int64) (int64, error) {
	// Linear scan through index file (simplified)
	p.indexFile.Seek(0, 0)

	for {
		entry := make([]byte, 16)
		if _, err := p.indexFile.Read(entry); err != nil {
			break
		}

		entryOffset := int64(binary.LittleEndian.Uint64(entry[0:8]))
		filePos := int64(binary.LittleEndian.Uint64(entry[8:16]))

		if entryOffset == offset {
			return filePos, nil
		}
	}

	return 0, fmt.Errorf("offset not found in index")
}

func (p *Partition) LatestOffset() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.endOffset - 1
}

func (p *Partition) EarliestOffset() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.startOffset
}

func serializeHeaders(headers map[string]string) []byte {
	if len(headers) == 0 {
		return nil
	}
	// Simple format: [count][key_len][key][value_len][value]...
	buf := make([]byte, 0)
	countBuf := make([]byte, 4)
	binary.LittleEndian.PutUint32(countBuf, uint32(len(headers)))
	buf = append(buf, countBuf...)

	for k, v := range headers {
		klenBuf := make([]byte, 4)
		binary.LittleEndian.PutUint32(klenBuf, uint32(len(k)))
		buf = append(buf, klenBuf...)
		buf = append(buf, []byte(k)...)

		vlenBuf := make([]byte, 4)
		binary.LittleEndian.PutUint32(vlenBuf, uint32(len(v)))
		buf = append(buf, vlenBuf...)
		buf = append(buf, []byte(v)...)
	}
	return buf
}

func deserializeHeaders(data []byte) map[string]string {
	if len(data) < 4 {
		return nil
	}

	count := binary.LittleEndian.Uint32(data[0:4])
	headers := make(map[string]string)
	pos := 4

	for i := uint32(0); i < count; i++ {
		if pos+4 > len(data) {
			break
		}
		klen := binary.LittleEndian.Uint32(data[pos : pos+4])
		pos += 4
		if pos+int(klen) > len(data) {
			break
		}
		key := string(data[pos : pos+int(klen)])
		pos += int(klen)

		if pos+4 > len(data) {
			break
		}
		vlen := binary.LittleEndian.Uint32(data[pos : pos+4])
		pos += 4
		if pos+int(vlen) > len(data) {
			break
		}
		value := string(data[pos : pos+int(vlen)])
		pos += int(vlen)

		headers[key] = value
	}

	return headers
}
