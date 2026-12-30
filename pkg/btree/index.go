// Package btree/index.go provides the IndexManager for managing B+ tree indexes.
// It handles index creation, deletion, and maintenance (insert/update/delete).
package btree

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
)

// CleanMarkerFile exists only while the index files are closed and complete.
const CleanMarkerFile = "indexes.clean"

// Index metadata errors
var (
	ErrIndexNotFound    = errors.New("index: not found")
	ErrIndexExists      = errors.New("index: already exists")
	ErrColumnNotFound   = errors.New("index: column not found in table")
	ErrTableNotFound    = errors.New("index: table not found")
	ErrInvalidIndexName = errors.New("index: invalid index name")
)

// IndexType represents the type of index.
type IndexType int

const (
	IndexTypeBTree IndexType = iota
	// Future: IndexTypeHash, IndexTypeGist, etc.
)

// IndexMeta holds metadata about an index. Name and TableName are qualified by
// database; see catalog.Qualify.
type IndexMeta struct {
	Name      string    `json:"name"`       // Index name (unique within database)
	TableName string    `json:"table_name"` // Table being indexed
	Columns   []string  `json:"columns"`    // Column names (for composite index)
	Unique    bool      `json:"unique"`     // Whether index enforces uniqueness
	Type      IndexType `json:"type"`       // Index type (btree, hash, etc.)
	RootPage  uint32    `json:"root_page"`  // Root page in the index file

	// Constraint marks the index of a PRIMARY KEY or UNIQUE constraint, which
	// exists as long as the constraint does.
	Constraint bool `json:"constraint,omitempty"`
}

// IndexManager manages all indexes for a database.
type IndexManager struct {
	unverified bool // see SetVerified
	dataDir    string
	indexes    map[string]*IndexMeta     // name -> metadata
	btrees     map[string]*BTree         // name -> btree instance
	pagers     map[string]*storage.Pager // name -> pager
	mu         sync.RWMutex
	pageSize   int
}

// NewIndexManager creates a new index manager.
func NewIndexManager(dataDir string, pageSize int) (*IndexManager, error) {
	if pageSize < 512 {
		pageSize = 4096 // Default
	}

	im := &IndexManager{
		dataDir:  dataDir,
		indexes:  make(map[string]*IndexMeta),
		btrees:   make(map[string]*BTree),
		pagers:   make(map[string]*storage.Pager),
		pageSize: pageSize,
	}

	// Load existing index metadata
	if err := im.loadIndexes(); err != nil {
		return nil, fmt.Errorf("load indexes: %w", err)
	}

	return im, nil
}

// metaFilePath returns the path to the index metadata file.
func (im *IndexManager) metaFilePath() string {
	return filepath.Join(im.dataDir, "indexes.json")
}

// Size returns how many bytes an index takes on disk.
func (im *IndexManager) Size(name string) int64 {
	info, err := os.Stat(im.indexFilePath(name))
	if err != nil {
		return 0
	}
	return info.Size()
}

// indexFilePath returns the path to a specific index file.
func (im *IndexManager) indexFilePath(name string) string {
	return filepath.Join(im.dataDir, fmt.Sprintf("idx_%s.db", storage.FileName(name)))
}

// loadIndexes loads index metadata from disk.
func (im *IndexManager) loadIndexes() error {
	metaPath := im.metaFilePath()

	data, err := os.ReadFile(metaPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // No indexes yet
		}
		return err
	}

	var indexes []IndexMeta
	if err := json.Unmarshal(data, &indexes); err != nil {
		return fmt.Errorf("parse index metadata: %w", err)
	}

	for i := range indexes {
		idx := &indexes[i]
		im.indexes[idx.Name] = idx
	}

	return nil
}

// saveIndexesLocked saves index metadata (caller must hold lock).
func (im *IndexManager) saveIndexesLocked() error {
	var indexes []IndexMeta
	for _, idx := range im.indexes {
		indexes = append(indexes, *idx)
	}

	data, err := json.MarshalIndent(indexes, "", "  ")
	if err != nil {
		return err
	}

	return storage.WriteFileAtomic(im.metaFilePath(), data, 0o644)
}

// CreateIndex creates a new index.
func (im *IndexManager) CreateIndex(meta IndexMeta) error {
	im.mu.Lock()
	defer im.mu.Unlock()

	if meta.Name == "" {
		return ErrInvalidIndexName
	}

	if _, exists := im.indexes[meta.Name]; exists {
		return ErrIndexExists
	}

	// Create the pager for this index
	pager, bt, err := im.createTree(meta.Name)
	if err != nil {
		return err
	}

	meta.RootPage = bt.RootPage()
	meta.Type = IndexTypeBTree

	im.indexes[meta.Name] = &meta
	im.btrees[meta.Name] = bt
	im.pagers[meta.Name] = pager

	// Persist metadata
	if err := im.saveIndexesLocked(); err != nil {
		return fmt.Errorf("save index metadata: %w", err)
	}

	return nil
}

// createTree creates an empty tree in the index's file, replacing its contents.
func (im *IndexManager) createTree(name string) (*storage.Pager, *BTree, error) {
	pager, err := im.openPager(name)
	if err != nil {
		return nil, nil, fmt.Errorf("create index pager: %w", err)
	}
	if err := pager.Truncate(); err != nil {
		_ = pager.Close()
		return nil, nil, fmt.Errorf("empty index file: %w", err)
	}
	// InvalidPageID signals a new tree. Entries include their RID, so each is
	// unique in the tree even when the keys are not.
	bt, err := New(Config{Pager: pager, PageSize: im.pageSize, Unique: true, RootPageID: InvalidPageID})
	if err != nil {
		_ = pager.Close()
		return nil, nil, fmt.Errorf("create btree: %w", err)
	}
	return pager, bt, nil
}

// openPager opens an index file. Its writes are not synced one by one: indexes
// left by a crash are rebuilt, and Close syncs the rest.
func (im *IndexManager) openPager(name string) (*storage.Pager, error) {
	pager, err := storage.OpenPager(im.dataDir, filepath.Base(im.indexFilePath(name)), im.pageSize)
	if err != nil {
		return nil, err
	}
	pager.DisableSync()
	return pager, nil
}

// TakeClean reports whether the indexes were closed cleanly, and clears that
// state. If it returns false they may not match their tables, and must be
// rebuilt. Call it once, before using them.
func (im *IndexManager) TakeClean() (bool, error) {
	err := os.Remove(filepath.Join(im.dataDir, CleanMarkerFile))
	if os.IsNotExist(err) {
		return false, nil
	}
	return err == nil, err
}

// Reset removes every entry of an index.
func (im *IndexManager) Reset(name string) error {
	im.mu.Lock()
	defer im.mu.Unlock()

	meta, ok := im.indexes[name]
	if !ok {
		return ErrIndexNotFound
	}
	if pager, ok := im.pagers[name]; ok {
		_ = pager.Close()
		delete(im.pagers, name)
		delete(im.btrees, name)
	}
	pager, bt, err := im.createTree(name)
	if err != nil {
		return err
	}
	im.pagers[name], im.btrees[name] = pager, bt
	updated := *meta
	updated.RootPage = bt.RootPage()
	im.indexes[name] = &updated
	return im.saveIndexesLocked()
}

// RenameTable moves a table's indexes to its new name.
func (im *IndexManager) RenameTable(oldName, newName string) error {
	return im.updateTable(oldName, func(meta *IndexMeta) { meta.TableName = newName })
}

// RenameColumn updates a table's indexes after one of its columns is renamed.
func (im *IndexManager) RenameColumn(table, oldName, newName string) error {
	return im.updateTable(table, func(meta *IndexMeta) {
		for i, col := range meta.Columns {
			if strings.EqualFold(col, oldName) {
				meta.Columns[i] = newName
			}
		}
	})
}

func (im *IndexManager) updateTable(table string, change func(*IndexMeta)) error {
	im.mu.Lock()
	defer im.mu.Unlock()
	changed := false
	for name, meta := range im.indexes {
		if meta.TableName != table {
			continue
		}
		updated := *meta // callers may be reading the old one
		updated.Columns = slices.Clone(meta.Columns)
		change(&updated)
		im.indexes[name] = &updated
		changed = true
	}
	if !changed {
		return nil
	}
	return im.saveIndexesLocked()
}

// DropIndex removes an index.
func (im *IndexManager) DropIndex(name string) error {
	im.mu.Lock()
	defer im.mu.Unlock()

	if _, exists := im.indexes[name]; !exists {
		return ErrIndexNotFound
	}

	// Close btree and pager if open
	if bt, ok := im.btrees[name]; ok {
		// BTree doesn't have Close, but pager does
		_ = bt
		delete(im.btrees, name)
	}
	if pager, ok := im.pagers[name]; ok {
		_ = pager.Close()
		delete(im.pagers, name)
	}

	// Remove from metadata
	delete(im.indexes, name)

	// Remove the index file
	_ = os.Remove(im.indexFilePath(name))

	// Persist metadata
	if err := im.saveIndexesLocked(); err != nil {
		return fmt.Errorf("save index metadata: %w", err)
	}

	return nil
}

// GetIndex returns the metadata for an index.
func (im *IndexManager) GetIndex(name string) (*IndexMeta, error) {
	im.mu.RLock()
	defer im.mu.RUnlock()

	idx, ok := im.indexes[name]
	if !ok {
		return nil, ErrIndexNotFound
	}
	return idx, nil
}

// ListIndexes returns all indexes, optionally filtered by table.
func (im *IndexManager) ListIndexes(tableName string) []*IndexMeta {
	im.mu.RLock()
	defer im.mu.RUnlock()

	var result []*IndexMeta
	for _, idx := range im.indexes {
		if tableName == "" || idx.TableName == tableName {
			result = append(result, idx)
		}
	}
	return result
}

// GetBTree returns the B+ tree for an index, opening it if necessary.
func (im *IndexManager) GetBTree(name string) (*BTree, error) {
	im.mu.Lock()
	defer im.mu.Unlock()

	if bt, ok := im.btrees[name]; ok {
		return bt, nil
	}

	idx, ok := im.indexes[name]
	if !ok {
		return nil, ErrIndexNotFound
	}

	// Open the pager
	pager, err := im.openPager(name)
	if err != nil {
		return nil, fmt.Errorf("open index pager: %w", err)
	}

	// Open the B+ tree with existing root
	bt, err := New(Config{
		Pager:      pager,
		PageSize:   im.pageSize,
		Unique:     true,
		RootPageID: idx.RootPage,
	})
	if err != nil {
		_ = pager.Close()
		return nil, fmt.Errorf("open btree: %w", err)
	}

	im.btrees[name] = bt
	im.pagers[name] = pager

	return bt, nil
}

// Insert adds an entry, or returns ErrDuplicateKey if the index is unique and
// has any entry for the key. Use AddEntry where old entries may remain.
func (im *IndexManager) Insert(indexName string, key []byte, rid storage.RID) error {
	meta, err := im.GetIndex(indexName)
	if err != nil {
		return err
	}
	if meta.Unique {
		switch _, err := im.SearchAll(indexName, key); {
		case err == nil:
			return ErrDuplicateKey
		case !errors.Is(err, ErrKeyNotFound):
			return err
		}
	}
	return im.AddEntry(indexName, key, rid)
}

// AddEntry adds an entry without checking uniqueness. An index keeps entries
// for deleted rows until VACUUM removes them, since older snapshots may still
// need them, so whether a key is taken depends on the rows it points to.
// Adding an entry that exists does nothing.
func (im *IndexManager) AddEntry(indexName string, key []byte, rid storage.RID) error {
	if len(key) == 0 {
		return ErrEmptyKey
	}
	bt, err := im.GetBTree(indexName)
	if err != nil {
		return err
	}
	if err := bt.Insert(im.entryKey(key, rid), rid); !errors.Is(err, ErrDuplicateKey) {
		return err
	}
	return nil
}

// RemoveEntry removes one entry. Removing one that is absent does nothing.
func (im *IndexManager) RemoveEntry(indexName string, key []byte, rid storage.RID) error {
	bt, err := im.GetBTree(indexName)
	if err != nil {
		return err
	}
	if err := bt.Delete(im.entryKey(key, rid)); !errors.Is(err, ErrKeyNotFound) {
		return err
	}
	return nil
}

// Delete removes every entry for a key.
func (im *IndexManager) Delete(indexName string, key []byte) error {
	rids, err := im.SearchAll(indexName, key)
	if err != nil {
		return err
	}
	for _, rid := range rids {
		if err := im.RemoveEntry(indexName, key, rid); err != nil {
			return err
		}
	}
	return nil
}

// Search looks up a key in an index.
func (im *IndexManager) Search(indexName string, key []byte) (storage.RID, error) {
	rids, err := im.SearchAll(indexName, key)
	if err != nil {
		return storage.RID{}, err
	}
	return rids[0], nil
}

// SearchAll finds all RIDs matching an exact key, or returns ErrKeyNotFound.
func (im *IndexManager) SearchAll(indexName string, key []byte) ([]storage.RID, error) {
	if len(key) == 0 {
		return nil, ErrEmptyKey
	}
	from, to := im.entryKey(key, storage.RID{}), im.entryKey(key, storage.RID{Page: math.MaxUint32, Slot: math.MaxUint16})
	rids, err := im.search(indexName, from, to)
	if err == nil && len(rids) == 0 {
		return nil, ErrKeyNotFound
	}
	return rids, err
}

// SearchRange returns the RIDs for keys from startKey to endKey, inclusive, in
// key order. A nil key leaves that end open. If the end of the range is a very
// long key, entries near it may be outside.
func (im *IndexManager) SearchRange(indexName string, startKey, endKey []byte) ([]storage.RID, error) {
	var from, to []byte
	if startKey != nil {
		if from = escapeKey(startKey); len(from) > im.maxPrefix() {
			from = from[:im.maxPrefix()]
		} else {
			from = im.entryKey(startKey, storage.RID{})
		}
	}
	if endKey != nil {
		if to = escapeKey(endKey); len(to) > im.maxPrefix() {
			to = append(to[:im.maxPrefix()], 0xFF, 0xFF, 0xFF)
		} else {
			to = im.entryKey(endKey, storage.RID{Page: math.MaxUint32, Slot: math.MaxUint16})
		}
	}
	return im.search(indexName, from, to)
}

func (im *IndexManager) search(indexName string, from, to []byte) ([]storage.RID, error) {
	meta, err := im.GetIndex(indexName)
	if err != nil {
		return nil, err
	}
	bt, err := im.GetBTree(indexName)
	if err != nil {
		return nil, err
	}
	rids, err := bt.SearchRange(from, to)
	if err != nil {
		return nil, err
	}
	// Fill in the table name for all RIDs (not stored in B+ tree)
	for i := range rids {
		rids[i].Table = meta.TableName
	}
	return rids, nil
}

// entryKey returns the tree key of an entry: the index key, then the RID. The
// index key is encoded so that entries sort by it first, whatever bytes it
// contains: a zero byte becomes 00 FF, and 00 00 marks the end.
//
// A key too long for the tree is cut, and a hash of all of it added. Such keys
// can still be told apart, but do not sort exactly.
func (im *IndexManager) entryKey(key []byte, rid storage.RID) []byte {
	out := escapeKey(key)
	if len(out)+8 > im.pageSize/4 {
		out = fmt.Appendf(out[:im.maxPrefix()], "%x", sha256.Sum256(key))
	}
	out = append(out, 0, 0)
	out = binary.BigEndian.AppendUint32(out, rid.Page)
	return binary.BigEndian.AppendUint16(out, rid.Slot)
}

// maxPrefix is how much of a long key is kept.
func (im *IndexManager) maxPrefix() int { return im.pageSize/4 - 8 - 2*sha256.Size }

func escapeKey(key []byte) []byte {
	out := make([]byte, 0, len(key)+8)
	for _, b := range key {
		out = append(out, b)
		if b == 0 {
			out = append(out, 0xFF)
		}
	}
	return out
}

// Close writes everything to disk and closes all open indexes.
func (im *IndexManager) Close() error {
	im.mu.Lock()
	defer im.mu.Unlock()

	// Root pages may have changed due to splits.
	for name, bt := range im.btrees {
		if idx, ok := im.indexes[name]; ok {
			updated := *idx
			updated.RootPage = bt.RootPage()
			im.indexes[name] = &updated
		}
	}
	var errs []error
	if len(im.btrees) > 0 {
		errs = append(errs, im.saveIndexesLocked())
	}
	for name, pager := range im.pagers {
		if err := errors.Join(pager.Sync(), pager.Close()); err != nil {
			errs = append(errs, fmt.Errorf("close index %s: %w", name, err))
		}
	}
	im.btrees = make(map[string]*BTree)
	im.pagers = make(map[string]*storage.Pager)

	if err := errors.Join(errs...); err != nil {
		return err // without the marker, the next open rebuilds
	}
	if im.unverified {
		return nil
	}
	return storage.WriteFileAtomic(filepath.Join(im.dataDir, CleanMarkerFile), nil, 0o644)
}

// SetVerified tells whether the indexes are known to match their tables. If
// not, Close does not mark them as clean.
func (im *IndexManager) SetVerified(ok bool) {
	im.mu.Lock()
	defer im.mu.Unlock()
	im.unverified = !ok
}

// === Key Encoding Helpers ===

// EncodeIntKey encodes an integer as a big-endian key for proper ordering.
func EncodeIntKey(v int64) []byte {
	// XOR with sign bit to make negative numbers sort correctly
	key := make([]byte, 8)
	u := uint64(v) ^ (1 << 63)
	binary.BigEndian.PutUint64(key, u)
	return key
}

// DecodeIntKey decodes a big-endian key back to an integer.
func DecodeIntKey(key []byte) int64 {
	if len(key) < 8 {
		return 0
	}
	u := binary.BigEndian.Uint64(key)
	return int64(u ^ (1 << 63))
}

// EncodeStringKey encodes a string as a key.
func EncodeStringKey(s string) []byte {
	return []byte(s)
}

// EncodeCompositeKey encodes multiple values as a composite key.
// Each value is length-prefixed to allow variable-length components.
func EncodeCompositeKey(values ...[]byte) []byte {
	var result []byte
	for _, v := range values {
		// 2-byte length prefix
		lenBytes := make([]byte, 2)
		binary.BigEndian.PutUint16(lenBytes, uint16(len(v)))
		result = append(result, lenBytes...)
		result = append(result, v...)
	}
	return result
}
