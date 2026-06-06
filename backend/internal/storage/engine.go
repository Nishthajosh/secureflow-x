package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/secureflow-x/secureflow/internal/storage/compaction"
	"github.com/secureflow-x/secureflow/internal/storage/memtable"
	"github.com/secureflow-x/secureflow/internal/storage/sstable"
	"github.com/secureflow-x/secureflow/internal/storage/wal"
	"go.uber.org/zap"
)

type EngineStatus struct {
	MemTableSize    int64
	MemTableMaxSize int64
	ImmutableCount  int
	LevelCounts     []int
	TotalSSTables   int
}

type Engine struct {
	wal       *wal.WAL
	memTable  *memtable.MemTable
	imm       []*memtable.MemTable
	levels    [][]*sstable.SSTable
	compactor *compaction.Compactor
	mu        sync.RWMutex
	logger    *zap.Logger
	dataDir   string
	walPath   string
}

func NewEngine(dataDir string, logger *zap.Logger) (*Engine, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, err
	}

	walPath := filepath.Join(dataDir, "wal.log")
	walInstance, err := wal.NewWAL(walPath)
	if err != nil {
		return nil, err
	}

	memTableMaxSize := int64(64 * 1024 * 1024) // 64MB
	memTableInstance := memtable.NewMemTable(memTableMaxSize)

	// Replay WAL
	entries, err := walInstance.Replay()
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if entry.Type == wal.EntryTypePut {
			memTableInstance.Put(entry.Key, entry.Value)
		} else if entry.Type == wal.EntryTypeDelete {
			memTableInstance.Delete(entry.Key)
		}
	}

	compactorInstance := compaction.NewCompactor(dataDir, logger)

	engine := &Engine{
		wal:       walInstance,
		memTable:  memTableInstance,
		imm:       make([]*memtable.MemTable, 0),
		levels:    make([][]*sstable.SSTable, 5),
		compactor: compactorInstance,
		logger:    logger,
		dataDir:   dataDir,
		walPath:   walPath,
	}

	// Load existing SSTables
	if err := engine.loadSSTables(); err != nil {
		return nil, err
	}

	return engine, nil
}

func (e *Engine) loadSSTables() error {
	files, err := os.ReadDir(e.dataDir)
	if err != nil {
		return err
	}

	for _, file := range files {
		if filepath.Ext(file.Name()) == ".sst" {
			path := filepath.Join(e.dataDir, file.Name())
			table, err := sstable.OpenSSTable(path)
			if err != nil {
				e.logger.Warn("Failed to open SSTable", zap.String("path", path), zap.Error(err))
				continue
			}
			level := table.Level()
			if level < len(e.levels) {
				e.levels[level] = append(e.levels[level], table)
			}
		}
	}

	return nil
}

func (e *Engine) Put(key, value []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	// Write to WAL
	if err := e.wal.Append(wal.WALEntry{
		Type:  wal.EntryTypePut,
		Key:   key,
		Value: value,
	}); err != nil {
		return err
	}

	// Write to MemTable
	if err := e.memTable.Put(key, value); err != nil {
		return err
	}

	// Check if MemTable is full
	if e.memTable.IsFull() {
		if err := e.flushMemTable(); err != nil {
			return err
		}
	}

	return nil
}

func (e *Engine) Get(key []byte) ([]byte, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	// Check MemTable
	if value, found := e.memTable.Get(key); found {
		return value, nil
	}

	// Check immutable MemTables
	for i := len(e.imm) - 1; i >= 0; i-- {
		if value, found := e.imm[i].Get(key); found {
			return value, nil
		}
	}

	// Check SSTables (L0, L1, L2, ...)
	for _, level := range e.levels {
		for i := len(level) - 1; i >= 0; i-- {
			value, found, err := level[i].Get(key)
			if err != nil {
				return nil, err
			}
			if found {
				return value, nil
			}
		}
	}

	return nil, fmt.Errorf("key not found")
}

func (e *Engine) Delete(key []byte) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	// Write to WAL
	if err := e.wal.Append(wal.WALEntry{
		Type: wal.EntryTypeDelete,
		Key:  key,
	}); err != nil {
		return err
	}

	// Write tombstone to MemTable
	return e.memTable.Delete(key)
}

func (e *Engine) flushMemTable() error {
	// Move current MemTable to immutable
	e.imm = append(e.imm, e.memTable)
	e.memTable = memtable.NewMemTable(64 * 1024 * 1024)
	
	// Rotate WAL
	if err := e.wal.Rotate(); err != nil {
		return err
	}

	// Flush immutable MemTable to SSTable
	go e.flushImmutable()

	return nil
}

func (e *Engine) flushImmutable() {
	e.mu.Lock()
	if len(e.imm) == 0 {
		e.mu.Unlock()
		return
	}
	
	toFlush := e.imm[0]
	e.imm = e.imm[1:]
	e.mu.Unlock()

	iter := toFlush.Iterator()
	sstPath := filepath.Join(e.dataDir, fmt.Sprintf("L0-%d.sst", len(e.levels[0])))
	
	newTable, err := sstable.WriteSSTable(sstPath, 0, iter)
	if err != nil {
		e.logger.Error("Failed to flush MemTable", zap.Error(err))
		return
	}

	e.mu.Lock()
	e.levels[0] = append(e.levels[0], newTable)
	e.mu.Unlock()

	e.logger.Info("Flushed MemTable to SSTable", zap.String("path", sstPath))

	// Trigger compaction if needed
	e.maybeCompact()
}

func (e *Engine) maybeCompact() {
	e.mu.RLock()
	l0Count := len(e.levels[0])
	e.mu.RUnlock()

	if e.compactor.NeedsCompaction(0, l0Count) {
		e.mu.Lock()
		tables := e.levels[0]
		e.levels[0] = nil
		e.mu.Unlock()

		newTable, err := e.compactor.Compact(tables, 1)
		if err != nil {
			e.logger.Error("Compaction failed", zap.Error(err))
			return
		}

		e.mu.Lock()
		e.levels[1] = append(e.levels[1], newTable)
		e.mu.Unlock()
	}
}

func (e *Engine) Status() EngineStatus {
	e.mu.RLock()
	defer e.mu.RUnlock()

	status := EngineStatus{
		MemTableSize:    e.memTable.Size(),
		MemTableMaxSize: 64 * 1024 * 1024,
		ImmutableCount:  len(e.imm),
		LevelCounts:     make([]int, len(e.levels)),
		TotalSSTables:   0,
	}

	for i, level := range e.levels {
		status.LevelCounts[i] = len(level)
		status.TotalSSTables += len(level)
	}

	return status
}

func (e *Engine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if err := e.wal.Close(); err != nil {
		return err
	}

	for _, level := range e.levels {
		for _, table := range level {
			table.Close()
		}
	}

	return nil
}
