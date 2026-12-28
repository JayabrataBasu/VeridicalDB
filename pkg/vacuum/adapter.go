package vacuum

import (
	"encoding/binary"
	"fmt"

	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
)

// StorageAdapter wraps the existing storage.Storage to implement StorageInterface.
type StorageAdapter struct {
	storage *storage.Storage

	// Resolve gives a table's name in storage. Nil means it is the same.
	Resolve func(table string) (string, error)

	// BeforeClear, if set, is called with the dead slots of a page before they
	// are emptied and may be reused. Nothing is emptied if it fails.
	BeforeClear func(table string, pageID uint32, deadSlots []int) error
}

// NewStorageAdapter creates a new storage adapter for vacuum operations.
func NewStorageAdapter(s *storage.Storage) *StorageAdapter {
	return &StorageAdapter{storage: s}
}

func (a *StorageAdapter) file(table string) (string, error) {
	if a.Resolve == nil {
		return table, nil
	}
	return a.Resolve(table)
}

// FetchPage returns a copy of a page.
func (a *StorageAdapter) FetchPage(table string, pageID uint32) ([]byte, error) {
	file, err := a.file(table)
	if err != nil {
		return nil, err
	}
	return a.storage.ReadPage(file, pageID)
}

// GetPageCount returns the number of pages in a table.
func (a *StorageAdapter) GetPageCount(table string) (int, error) {
	file, err := a.file(table)
	if err != nil {
		return 0, err
	}
	n, err := a.storage.PageCount(file)
	return int(n), err
}

// CompactPage removes dead tuples from a page. It goes through Storage rather
// than writing the file, so it cannot overwrite a concurrent insert and the
// buffer pool sees the change.
func (a *StorageAdapter) CompactPage(table string, pageID uint32, deadSlots []int) (bytesReclaimed int64, err error) {
	file, err := a.file(table)
	if err != nil {
		return 0, err
	}
	if a.BeforeClear != nil {
		if err := a.BeforeClear(table, pageID, deadSlots); err != nil {
			return 0, err
		}
	}
	return a.storage.ClearSlots(file, pageID, deadSlots)
}

// getSlot reads slot entry from page buffer.
func (a *StorageAdapter) getSlot(buf []byte, slot int) (offset uint16, length uint16) {
	const headerSize = 24
	const slotEntrySize = 4
	off := headerSize + slot*slotEntrySize
	if off+4 > len(buf) {
		return 0, 0
	}
	return binary.LittleEndian.Uint16(buf[off : off+2]),
		binary.LittleEndian.Uint16(buf[off+2 : off+4])
}

// CatalogAdapter wraps the existing catalog to implement CatalogInterface.
type CatalogAdapter struct {
	listTablesFn func() []string
	getStatsFn   func(table string) (*TableStats, error)
}

// NewCatalogAdapter creates a new catalog adapter.
func NewCatalogAdapter(listTablesFn func() []string, getStatsFn func(table string) (*TableStats, error)) *CatalogAdapter {
	return &CatalogAdapter{
		listTablesFn: listTablesFn,
		getStatsFn:   getStatsFn,
	}
}

// ListTables returns all table names.
func (a *CatalogAdapter) ListTables() []string {
	return a.listTablesFn()
}

// GetTableStats returns statistics for a table.
func (a *CatalogAdapter) GetTableStats(table string) (*TableStats, error) {
	return a.getStatsFn(table)
}

// SimpleCatalogAdapter is a simple implementation that scans storage for stats.
type SimpleCatalogAdapter struct {
	storage   *StorageAdapter
	tableList []string
}

// NewSimpleCatalogAdapter creates a catalog adapter that computes stats by scanning.
func NewSimpleCatalogAdapter(storage *StorageAdapter, tables []string) *SimpleCatalogAdapter {
	return &SimpleCatalogAdapter{
		storage:   storage,
		tableList: tables,
	}
}

// ListTables returns all table names.
func (a *SimpleCatalogAdapter) ListTables() []string {
	return a.tableList
}

// GetTableStats computes statistics by scanning the table.
// This is expensive and should be cached in production.
func (a *SimpleCatalogAdapter) GetTableStats(table string) (*TableStats, error) {
	stats := &TableStats{
		TableName: table,
	}

	pageCount, err := a.storage.GetPageCount(table)
	if err != nil {
		return nil, fmt.Errorf("get page count: %w", err)
	}
	stats.TotalPages = int64(pageCount)

	// Scan pages to count tuples
	for pageID := 0; pageID < pageCount; pageID++ {
		pageData, err := a.storage.FetchPage(table, uint32(pageID))
		if err != nil {
			continue
		}

		if len(pageData) < 12 {
			continue
		}
		magic := binary.LittleEndian.Uint16(pageData[8:10])
		if magic != 0xDB01 {
			continue
		}

		slotCount := int(binary.LittleEndian.Uint16(pageData[10:12]))
		for slot := 0; slot < slotCount; slot++ {
			offset, length := a.storage.getSlot(pageData, slot)
			if length == 0 || offset == 0 {
				continue
			}

			stats.TotalTuples++

			// Check if tuple is dead (simplified check)
			tupleData := pageData[offset : offset+length]
			if len(tupleData) >= 16 {
				xmax := binary.LittleEndian.Uint64(tupleData[8:16])
				if xmax != 0 {
					// Has xmax set - potentially dead
					stats.DeadTuples++
				}
			}
		}
	}

	return stats, nil
}
