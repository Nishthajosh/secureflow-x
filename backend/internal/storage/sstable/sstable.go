package sstable

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"

	"github.com/secureflow-x/secureflow/internal/storage/bloom"
	"github.com/secureflow-x/secureflow/internal/storage/memtable"
)

const (
	MagicNumber = 0x53534442 // "SSDB"
)

type IndexEntry struct {
	Key    []byte
	Offset int64
}

type SSTable struct {
	path    string
	level   int
	minKey  []byte
	maxKey  []byte
	bloom   *bloom.BloomFilter
	index   []IndexEntry
	size    int64
	file    *os.File
}

func WriteSSTable(path string, level int, iter *memtable.Iterator) (*SSTable, error) {
	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var minKey, maxKey []byte
	var index []IndexEntry
	bloomFilter := bloom.NewBloomFilter(10000, 0.01)
	
	offset := int64(0)
	blockEntries := 0
	blockBuf := bytes.Buffer{}
	
	iter.Rewind()
	for iter.Next() {
		key, value, deleted := iter.Current()
		
		if minKey == nil {
			minKey = append([]byte(nil), key...)
		}
		maxKey = append([]byte(nil), key...)
		
		bloomFilter.Add(key)
		
		// Write to block buffer
		if blockEntries == 0 {
			index = append(index, IndexEntry{
				Key:    append([]byte(nil), key...),
				Offset: offset,
			})
		}
		
		var deletedByte byte
		if deleted {
			deletedByte = 1
		}
		
		// key_len, key, value_len, value, deleted_flag
		binary.Write(&blockBuf, binary.LittleEndian, uint32(len(key)))
		blockBuf.Write(key)
		binary.Write(&blockBuf, binary.LittleEndian, uint32(len(value)))
		blockBuf.Write(value)
		blockBuf.WriteByte(deletedByte)
		
		blockEntries++
		
		// Flush block every 4KB
		if blockBuf.Len() >= 4096 {
			numEntriesBuf := make([]byte, 4)
			binary.LittleEndian.PutUint32(numEntriesBuf, uint32(blockEntries))
			n, err := file.Write(numEntriesBuf)
			if err != nil {
				return nil, err
			}
			offset += int64(n)
			
			n, err = file.Write(blockBuf.Bytes())
			if err != nil {
				return nil, err
			}
			offset += int64(n)
			
			blockBuf.Reset()
			blockEntries = 0
		}
	}
	
	// Flush remaining block
	if blockBuf.Len() > 0 {
		numEntriesBuf := make([]byte, 4)
		binary.LittleEndian.PutUint32(numEntriesBuf, uint32(blockEntries))
		n, err := file.Write(numEntriesBuf)
		if err != nil {
			return nil, err
		}
		offset += int64(n)
		
		n, err = file.Write(blockBuf.Bytes())
		if err != nil {
			return nil, err
		}
		offset += int64(n)
	}
	
	indexOffset := offset
	
	// Write index block
	binary.Write(file, binary.LittleEndian, uint32(len(index)))
	for _, entry := range index {
		binary.Write(file, binary.LittleEndian, uint32(len(entry.Key)))
		file.Write(entry.Key)
		binary.Write(file, binary.LittleEndian, uint64(entry.Offset))
	}
	
	bloomOffset, _ := file.Seek(0, 1)
	
	// Write bloom filter
	bloomData := bloomFilter.Serialize()
	binary.Write(file, binary.LittleEndian, uint32(len(bloomData)))
	file.Write(bloomData)
	
	// Write footer
	binary.Write(file, binary.LittleEndian, uint64(indexOffset))
	binary.Write(file, binary.LittleEndian, uint64(bloomOffset))
	binary.Write(file, binary.LittleEndian, uint64(MagicNumber))
	
	fileInfo, _ := file.Stat()
	size := fileInfo.Size()
	
	return &SSTable{
		path:   path,
		level:  level,
		minKey: minKey,
		maxKey: maxKey,
		bloom:  bloomFilter,
		index:  index,
		size:   size,
	}, nil
}

func OpenSSTable(path string) (*SSTable, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}

	// Read footer (24 bytes from end)
	fileInfo, _ := file.Stat()
	size := fileInfo.Size()
	
	file.Seek(size-24, 0)
	
	var indexOffset, bloomOffset, magic uint64
	binary.Read(file, binary.LittleEndian, &indexOffset)
	binary.Read(file, binary.LittleEndian, &bloomOffset)
	binary.Read(file, binary.LittleEndian, &magic)
	
	if magic != MagicNumber {
		file.Close()
		return nil, io.ErrUnexpectedEOF
	}
	
	// Read index
	file.Seek(int64(indexOffset), 0)
	var indexLen uint32
	binary.Read(file, binary.LittleEndian, &indexLen)
	
	index := make([]IndexEntry, indexLen)
	for i := uint32(0); i < indexLen; i++ {
		var keyLen uint32
		binary.Read(file, binary.LittleEndian, &keyLen)
		key := make([]byte, keyLen)
		file.Read(key)
		var offset uint64
		binary.Read(file, binary.LittleEndian, &offset)
		index[i] = IndexEntry{Key: key, Offset: int64(offset)}
	}
	
	// Read bloom filter
	file.Seek(int64(bloomOffset), 0)
	var bloomLen uint32
	binary.Read(file, binary.LittleEndian, &bloomLen)
	bloomData := make([]byte, bloomLen)
	file.Read(bloomData)
	bloomFilter := bloom.DeserializeBloom(bloomData)
	
	var minKey, maxKey []byte
	if len(index) > 0 {
		minKey = index[0].Key
		maxKey = index[len(index)-1].Key
	}
	
	return &SSTable{
		path:   path,
		minKey: minKey,
		maxKey: maxKey,
		bloom:  bloomFilter,
		index:  index,
		size:   size,
		file:   file,
	}, nil
}

func (s *SSTable) Get(key []byte) ([]byte, bool, error) {
	// Check bloom filter
	if !s.bloom.MayContain(key) {
		return nil, false, nil
	}
	
	// Binary search in index
	blockIdx := -1
	for i := 0; i < len(s.index); i++ {
		if bytes.Compare(key, s.index[i].Key) >= 0 {
			blockIdx = i
		} else {
			break
		}
	}
	
	if blockIdx == -1 {
		return nil, false, nil
	}
	
	// Read block
	if s.file == nil {
		file, err := os.Open(s.path)
		if err != nil {
			return nil, false, err
		}
		s.file = file
	}
	
	offset := s.index[blockIdx].Offset
	s.file.Seek(offset, 0)
	
	var numEntries uint32
	binary.Read(s.file, binary.LittleEndian, &numEntries)
	
	// Scan block
	for i := uint32(0); i < numEntries; i++ {
		var keyLen uint32
		binary.Read(s.file, binary.LittleEndian, &keyLen)
		entryKey := make([]byte, keyLen)
		s.file.Read(entryKey)
		
		var valueLen uint32
		binary.Read(s.file, binary.LittleEndian, &valueLen)
		entryValue := make([]byte, valueLen)
		s.file.Read(entryValue)
		
		var deletedByte byte
		binary.Read(s.file, binary.LittleEndian, &deletedByte)
		
		if bytes.Equal(entryKey, key) {
			if deletedByte == 1 {
				return nil, false, nil
			}
			return entryValue, true, nil
		}
	}
	
	return nil, false, nil
}

func (s *SSTable) Iterator() *memtable.Iterator {
	// Simplified: read entire SSTable into memory
	if s.file == nil {
		file, _ := os.Open(s.path)
		s.file = file
	}
	
	var items []*memtable.Entry
	
	for i := 0; i < len(s.index); i++ {
		offset := s.index[i].Offset
		s.file.Seek(offset, 0)
		
		var numEntries uint32
		binary.Read(s.file, binary.LittleEndian, &numEntries)
		
		for j := uint32(0); j < numEntries; j++ {
			var keyLen uint32
			binary.Read(s.file, binary.LittleEndian, &keyLen)
			key := make([]byte, keyLen)
			s.file.Read(key)
			
			var valueLen uint32
			binary.Read(s.file, binary.LittleEndian, &valueLen)
			value := make([]byte, valueLen)
			s.file.Read(value)
			
			var deletedByte byte
			binary.Read(s.file, binary.LittleEndian, &deletedByte)
			
			items = append(items, &memtable.Entry{
				Key:     key,
				Value:   value,
				Deleted: deletedByte == 1,
			})
		}
	}
	
	return &memtable.Iterator{Items: items, Pos: -1}
}

func (s *SSTable) Close() error {
	if s.file != nil {
		return s.file.Close()
	}
	return nil
}

func (s *SSTable) Path() string {
	return s.path
}

func (s *SSTable) Level() int {
	return s.level
}

func (s *SSTable) MinKey() []byte {
	return s.minKey
}

func (s *SSTable) MaxKey() []byte {
	return s.maxKey
}
