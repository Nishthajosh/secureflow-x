package compaction

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"

	"github.com/secureflow-x/secureflow/internal/storage/memtable"
	"github.com/secureflow-x/secureflow/internal/storage/sstable"
	"go.uber.org/zap"
)

type Compactor struct {
	dataDir string
	logger  *zap.Logger
}

func NewCompactor(dataDir string, logger *zap.Logger) *Compactor {
	return &Compactor{
		dataDir: dataDir,
		logger:  logger,
	}
}

func (c *Compactor) NeedsCompaction(level int, tableCount int) bool {
	switch level {
	case 0:
		return tableCount >= 4
	case 1:
		return tableCount >= 10
	default:
		return tableCount >= 10
	}
}

func (c *Compactor) Compact(tables []*sstable.SSTable, targetLevel int) (*sstable.SSTable, error) {
	if len(tables) == 0 {
		return nil, fmt.Errorf("no tables to compact")
	}

	// Merge iterators
	iters := make([]*memtable.Iterator, len(tables))
	for i, table := range tables {
		iters[i] = table.Iterator()
		iters[i].Rewind()
	}

	// Create merged iterator
	merged := c.mergeSorted(iters)
	
	// Write new SSTable
	newPath := filepath.Join(c.dataDir, fmt.Sprintf("L%d-%d.sst", targetLevel, len(tables)))
	newTable, err := sstable.WriteSSTable(newPath, targetLevel, merged)
	if err != nil {
		return nil, err
	}

	// Delete old tables
	for _, table := range tables {
		table.Close()
		os.Remove(table.Path())
	}

	c.logger.Info("Compaction complete",
		zap.Int("source_tables", len(tables)),
		zap.Int("target_level", targetLevel),
		zap.String("new_table", newPath))

	return newTable, nil
}

func (c *Compactor) mergeSorted(iters []*memtable.Iterator) *memtable.Iterator {
	type iterWithEntry struct {
		iter  *memtable.Iterator
		key   []byte
		value []byte
		deleted bool
		hasMore bool
	}

	active := make([]*iterWithEntry, 0, len(iters))
	for _, it := range iters {
		if it.Next() {
			key, value, deleted := it.Current()
			active = append(active, &iterWithEntry{
				iter: it,
				key: key,
				value: value,
				deleted: deleted,
				hasMore: true,
			})
		}
	}

	var merged []*memtable.Entry
	var lastKey []byte

	for len(active) > 0 {
		// Find minimum key
		minIdx := 0
		for i := 1; i < len(active); i++ {
			if bytes.Compare(active[i].key, active[minIdx].key) < 0 {
				minIdx = i
			}
		}

		current := active[minIdx]
		
		// Skip duplicate keys (keep most recent)
		if lastKey == nil || !bytes.Equal(current.key, lastKey) {
			if !current.deleted {
				merged = append(merged, &memtable.Entry{
					Key: append([]byte(nil), current.key...),
					Value: append([]byte(nil), current.value...),
					Deleted: false,
				})
			}
			lastKey = append([]byte(nil), current.key...)
		}

		// Advance iterator
		if current.iter.Next() {
			key, value, deleted := current.iter.Current()
			active[minIdx].key = key
			active[minIdx].value = value
			active[minIdx].deleted = deleted
		} else {
			// Remove exhausted iterator
			active = append(active[:minIdx], active[minIdx+1:]...)
		}
	}

	return &memtable.Iterator{Items: merged, Pos: -1}
}
