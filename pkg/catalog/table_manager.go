package catalog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
	"github.com/JayabrataBasu/VeridicalDB/pkg/wal"
)

// TableManager provides high-level table operations with typed rows. Table
// names are resolved in the database of its catalog.
type TableManager struct {
	*tableManagerState
	catalog *Catalog
}

// tableManagerState is shared by the TableManagers of every database.
type tableManagerState struct {
	storage        *storage.Storage
	columnarTables map[string]*storage.ColumnarEngine // by storage name
	dataDir        string
	pageSize       int
	wal            *wal.WAL
	txnMgr         *txn.Manager // optional; used to restore MVCC visibility on recovery
	mu             sync.RWMutex // protects columnarTables and orders DDL

	schemaMu sync.RWMutex     // see MVCCTableManager.LockSchema
	vacuumMu sync.Mutex       // held while a VACUUM runs
	onScan   func(rows int64) // see MVCCTableManager.SetScanObserver
	insertMu sync.Map         // storage name -> *sync.Mutex; see MVCCTableManager.LockInserts

	sequences sync.Map // sequenceKey -> *sequence
}

// NewTableManager creates a TableManager.
//
// It has no transaction manager to restore MVCC visibility into after
// recovery (see AUDIT_2026-10.md finding S1) — existing callers that don't
// need that (bootstrapping, read-only tooling, tests with their own
// txn.Manager wiring) are unaffected. The live engine/REPL/TUI/--serve
// paths use NewTableManagerWithTxnManager instead.
func NewTableManager(dataDir string, pageSize int, walLog *wal.WAL) (*TableManager, error) {
	return NewTableManagerWithTxnManager(dataDir, pageSize, walLog, nil)
}

// NewTableManagerWithTxnManager is like NewTableManager, but when txnMgr
// is non-nil, crash recovery restores its committed-transaction set (and
// advances its next-TxID counter) from what the WAL replay found, so rows
// written by transactions that committed before a crash/restart remain
// visible to new queries. See AUDIT_2026-10.md finding S1.
func NewTableManagerWithTxnManager(dataDir string, pageSize int, walLog *wal.WAL, txnMgr *txn.Manager) (*TableManager, error) {
	cat, err := NewCatalog(dataDir)
	if err != nil {
		return nil, err
	}
	store := storage.NewStorage(dataDir, pageSize, walLog)
	tm := &TableManager{catalog: cat, tableManagerState: &tableManagerState{
		storage:        store,
		columnarTables: make(map[string]*storage.ColumnarEngine),
		dataDir:        dataDir,
		pageSize:       pageSize,
		wal:            walLog,
		txnMgr:         txnMgr,
	}}

	// A crash between saving the catalog and creating the file leaves a table
	// without one.
	for _, meta := range cat.AllTables() {
		if ok, err := store.HasTable(meta.StorageName()); err != nil {
			return nil, err
		} else if !ok {
			if err := store.CreateTable(meta.StorageName()); err != nil {
				return nil, err
			}
		}
	}

	haveStatus := false
	if txnMgr != nil {
		if haveStatus, err = tm.loadTxnStatus(); err != nil {
			return nil, err
		}
	}

	// Perform crash recovery
	var logged map[txn.TxID]bool
	if walLog != nil {
		if logged, err = tm.recover(); err != nil {
			return nil, fmt.Errorf("crash recovery failed: %w", err)
		}
	}
	if txnMgr != nil && !haveStatus {
		if err := tm.adoptUnlogged(logged); err != nil {
			return nil, err
		}
	}

	return tm, nil
}

// TxnStatusFile holds which transactions had committed at the last checkpoint.
// The WAL tells about later ones.
const TxnStatusFile = "txn_status"

// SaveTxnStatus durably stores the output of txn.Manager.SaveStatus.
func (tm *TableManager) SaveTxnStatus(status []byte) error {
	return storage.WriteFileAtomic(filepath.Join(tm.dataDir, TxnStatusFile), status, 0o644)
}

func (tm *TableManager) loadTxnStatus() (found bool, err error) {
	path := filepath.Join(tm.dataDir, TxnStatusFile)
	status, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		if tm.wal != nil && tm.wal.Truncated() {
			return false, fmt.Errorf("%s is missing: without it, committed rows cannot be told from rolled-back ones", path)
		}
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := tm.txnMgr.LoadStatus(status); err != nil {
		return false, fmt.Errorf("%s: %w", path, err)
	}
	return true, nil
}

// adoptUnlogged deals with rows of transactions that neither the WAL nor a
// status file mentions. Early versions recorded neither. Such rows count as
// committed: nothing tells whether they were, and hiding them would lose the
// whole database. Their TxIDs must not be used again, because the rows would
// then share the fate of an unrelated transaction.
func (tm *TableManager) adoptUnlogged(logged map[txn.TxID]bool) error {
	unlogged := make(map[txn.TxID]bool)
	var last txn.TxID
	for _, meta := range tm.catalog.AllTables() {
		if strings.EqualFold(meta.StorageType, "column") {
			continue // its rows carry no TxIDs
		}
		file := meta.StorageName()
		pages, err := tm.storage.PageCount(file)
		if err != nil {
			return err
		}
		for page := range pages {
			tuples, err := tm.storage.ReadTuples(file, page)
			if err != nil {
				return err
			}
			for _, tuple := range tuples {
				header, _, err := txn.UnwrapMVCC(tuple.Data)
				if err != nil {
					return fmt.Errorf("table %s, page %d, slot %d: %w", meta.Name, page, tuple.Slot, err)
				}
				for _, id := range []txn.TxID{header.XMin, header.XMax} {
					last = max(last, id)
					if id > txn.FrozenTxID && !logged[id] {
						unlogged[id] = true
					}
				}
			}
		}
	}
	if len(unlogged) > 0 {
		fmt.Printf("Found rows of %d transactions that were never logged; treating them as committed\n", len(unlogged))
	}
	tm.txnMgr.RestoreCommitted(unlogged)
	tm.txnMgr.RestoreNextTxID(last + 1)
	return nil
}

// ForDatabase returns a TableManager over the same tables that resolves names
// in another database.
func (tm *TableManager) ForDatabase(database string) *TableManager {
	return &TableManager{tableManagerState: tm.tableManagerState, catalog: tm.catalog.ForDatabase(database)}
}

// Catalog returns the underlying catalog.
func (tm *TableManager) Catalog() *Catalog {
	return tm.catalog
}

// Storage returns the underlying storage engine.
func (tm *TableManager) Storage() *storage.Storage {
	return tm.storage
}

// DataDir returns the data directory path.
func (tm *TableManager) DataDir() string {
	return tm.dataDir
}

// PageSize returns the configured page size.
func (tm *TableManager) PageSize() int {
	return tm.pageSize
}

// CreateTable creates a new table with the given schema.
func (tm *TableManager) CreateTable(name string, cols []Column, foreignKeys []ForeignKey) error {
	return tm.CreateTableWithStorage(name, cols, foreignKeys, "row", nil)
}

// CreateTableWithStorage creates a new table with the given schema and storage type.
func (tm *TableManager) CreateTableWithStorage(name string, cols []Column, foreignKeys []ForeignKey, storageType string, partSpec *PartitionSpec) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	done, err := tm.logSchemaChange()
	if err != nil {
		return err
	}
	defer done()

	meta, err := tm.catalog.CreateTableWithPartition(name, cols, foreignKeys, storageType, partSpec)
	if err != nil {
		return err
	}
	file := meta.StorageName()

	// Columnar tables get a heap file too: rows written through MVCC live there.
	err = tm.storage.CreateTable(file)
	if err == nil && strings.EqualFold(storageType, "column") {
		var engine *storage.ColumnarEngine
		if engine, err = storage.NewColumnarEngine(tm.dataDir, file, tm.convertToStorageSchema(cols)); err == nil {
			tm.columnarTables[file] = engine
		}
	}
	if err != nil {
		return errors.Join(fmt.Errorf("create table %s: %w", name, err), tm.dropLocked(meta))
	}
	return nil
}

// logSchemaChange marks a change to table definitions in the WAL, before it is
// made and, through the returned function, after. A copy of the data directory
// that ends between the two is then recognized as well.
func (tm *TableManager) logSchemaChange() (done func(), err error) {
	if tm.wal == nil {
		return func() {}, nil
	}
	mark := func() error {
		_, err := tm.wal.AppendAndFlush(&wal.Record{Type: wal.RecordSchemaChange})
		return err
	}
	return func() { _ = mark() }, mark()
}

// DropTable removes a table and deletes its rows.
func (tm *TableManager) DropTable(name string) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	done, err := tm.logSchemaChange()
	if err != nil {
		return err
	}
	defer done()

	meta, err := tm.catalog.GetTable(name)
	if err != nil {
		return err
	}
	return tm.dropLocked(meta)
}

// dropLocked removes the catalog entry first. A crash after that leaves an
// unused file, which no later table can be given.
func (tm *TableManager) dropLocked(meta *TableMeta) error {
	if err := tm.catalog.ForDatabase(meta.Database).DropTable(meta.Name); err != nil {
		return err
	}
	file := meta.StorageName()
	if engine, ok := tm.columnarTables[file]; ok {
		_ = engine.Close()
		delete(tm.columnarTables, file)
		if err := os.RemoveAll(filepath.Join(tm.dataDir, file)); err != nil {
			return err
		}
	}
	return tm.storage.DropTable(file)
}

// Checkpoint flushes all dirty pages to disk.
func (tm *TableManager) Checkpoint() error {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	// Flush columnar tables
	for name, engine := range tm.columnarTables {
		if err := engine.Flush(); err != nil {
			return fmt.Errorf("flush columnar table %s: %w", name, err)
		}
	}

	// Redo starts at the checkpoint, so every earlier record must be in its page.
	if err := tm.storage.Flush(); err != nil {
		return fmt.Errorf("flush row storage: %w", err)
	}

	return nil
}

// Close flushes columnar tables and closes every table file.
func (tm *TableManager) Close() error {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	var errs []error
	for _, engine := range tm.columnarTables {
		errs = append(errs, engine.Close())
	}
	return errors.Join(append(errs, tm.storage.Close())...)
}

// convertToStorageSchema converts catalog columns to storage schema.
func (tm *TableManager) convertToStorageSchema(cols []Column) *storage.Schema {
	schema := &storage.Schema{
		Columns: make([]storage.ColumnInfo, len(cols)),
	}
	for i, col := range cols {
		schema.Columns[i] = storage.ColumnInfo{
			Name: col.Name,
			Type: convertToStorageType(col.Type),
		}
	}
	return schema
}

// convertToStorageType maps catalog data types to storage column types.
func convertToStorageType(dt DataType) storage.ColumnType {
	switch dt {
	case TypeInt32:
		return storage.TypeInt32
	case TypeInt64:
		return storage.TypeInt64
	case TypeText:
		return storage.TypeString
	case TypeBool:
		return storage.TypeBool
	case TypeTimestamp, TypeTimestampTZ, TypeDate:
		return storage.TypeInt64
	case TypeFloat64:
		return storage.TypeFloat64
	default:
		return storage.TypeString // Default to string
	}
}

// convertToStorageRow converts catalog values to storage row.
func (tm *TableManager) convertToStorageRow(values []Value) *storage.Row {
	row := &storage.Row{
		Values: make([]storage.Value, len(values)),
	}
	for i, v := range values {
		if v.IsNull {
			row.Values[i] = storage.Value{IsNull: true}
			continue
		}
		switch v.Type {
		case TypeInt32:
			row.Values[i] = storage.Value{Data: v.Int32}
		case TypeInt64:
			row.Values[i] = storage.Value{Data: v.Int64}
		case TypeText:
			row.Values[i] = storage.Value{Data: v.Text}
		case TypeBool:
			row.Values[i] = storage.Value{Data: v.Bool}
		case TypeTimestamp, TypeTimestampTZ:
			row.Values[i] = storage.Value{Data: v.Timestamp.UnixNano()}
		case TypeDate:
			row.Values[i] = storage.Value{Data: v.Date.Unix()}
		case TypeFloat64:
			row.Values[i] = storage.Value{Data: v.Float64}
		case TypeJSON:
			row.Values[i] = storage.Value{Data: v.JSON}
		default:
			row.Values[i] = storage.Value{Data: v.Text}
		}
	}
	return row
}

// Insert inserts a row into a table, returning the RID.
func (tm *TableManager) Insert(tableName string, values []Value) (storage.RID, error) {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	meta, err := tm.catalog.GetTable(tableName)
	if err != nil {
		return storage.RID{}, err
	}

	// Check if this is a columnar table
	if engine, ok := tm.columnarTables[meta.StorageName()]; ok {
		for i, v := range values {
			if !v.IsNull && v.Type.IsTimestamp() && !InNanos(v.Timestamp) {
				return storage.RID{}, sqlstate.Errorf("22008", "column %q of a columnar table cannot store the year %d", meta.Columns[i].Name, v.Timestamp.Year())
			}
		}
		row := tm.convertToStorageRow(values)
		return engine.Insert(row, nil)
	}

	// Row storage path
	// Encode row
	data, err := meta.EncodeRow(values)
	if err != nil {
		return storage.RID{}, fmt.Errorf("encode row: %w", err)
	}

	// Insert into storage
	rid, err := tm.storage.Insert(meta.StorageName(), data)
	if err != nil {
		return storage.RID{}, err
	}
	return rid, nil
}

// Fetch retrieves a row by RID and decodes it.
func (tm *TableManager) Fetch(tableName string, rid storage.RID) ([]Value, error) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	meta, err := tm.catalog.GetTable(tableName)
	if err != nil {
		return nil, err
	}

	// Check if this is a columnar table
	if engine, ok := tm.columnarTables[meta.StorageName()]; ok {
		row, err := engine.Fetch(rid, nil)
		if err != nil {
			return nil, err
		}
		return tm.convertFromStorageRow(row, meta.Columns), nil
	}

	rid.Table = meta.StorageName()
	data, err := tm.storage.Fetch(rid)
	if err != nil {
		return nil, err
	}

	return meta.DecodeRow(data)
}

// convertFromStorageRow converts storage row to catalog values.
func (tm *TableManager) convertFromStorageRow(row *storage.Row, cols []Column) []Value {
	values := make([]Value, len(row.Values))
	for i, v := range row.Values {
		if v.IsNull {
			values[i] = Value{Type: cols[i].Type, IsNull: true}
			continue
		}
		val := Value{Type: cols[i].Type}
		switch cols[i].Type {
		case TypeInt32:
			val.Int32 = v.Data.(int32)
		case TypeInt64:
			val.Int64 = v.Data.(int64)
		case TypeText, TypeUUID, TypeBytes:
			val.Text = v.Data.(string)
		case TypeDecimal:
			val = storedDecimal(v.Data.(string))
		case TypeBool:
			val.Bool = v.Data.(bool)
		case TypeTimestamp, TypeTimestampTZ:
			val.Timestamp = time.Unix(0, v.Data.(int64)).UTC()
		case TypeDate:
			val.Date = time.Unix(v.Data.(int64), 0).UTC()
		case TypeFloat64:
			val.Float64 = v.Data.(float64)
		case TypeJSON:
			val.JSON = v.Data.(string)
		}
		values[i] = val
	}
	return values
}

// ListTables returns all table names.
func (tm *TableManager) ListTables() []string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.catalog.ListTables()
}

// DescribeTable returns column information for a table.
func (tm *TableManager) DescribeTable(name string) ([]Column, error) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	meta, err := tm.catalog.GetTable(name)
	if err != nil {
		return nil, err
	}
	return meta.Columns, nil
}

// Delete removes a row by RID.
func (tm *TableManager) Delete(rid storage.RID) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	// Check if this is a columnar table
	if engine, ok := tm.columnarTables[rid.Table]; ok {
		return engine.Delete(rid, nil)
	}

	return tm.storage.Delete(rid)
}

// IsColumnarTable returns true if the table uses columnar storage.
func (tm *TableManager) IsColumnarTable(tableName string) bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	meta, err := tm.catalog.GetTable(tableName)
	if err != nil {
		return false
	}
	_, ok := tm.columnarTables[meta.StorageName()]
	return ok
}

// GetColumnarEngine returns the columnar engine for a table, if any.
func (tm *TableManager) GetColumnarEngine(tableName string) (*storage.ColumnarEngine, bool) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	meta, err := tm.catalog.GetTable(tableName)
	if err != nil {
		return nil, false
	}
	engine, ok := tm.columnarTables[meta.StorageName()]
	return engine, ok
}

// GetTableMeta returns the full table metadata.
func (tm *TableManager) GetTableMeta(name string) (*TableMeta, error) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.catalog.GetTable(name)
}

// AlterTable changes a table's metadata; see Catalog.AlterTable. Stored rows
// are not rewritten.
func (tm *TableManager) AlterTable(name string, change func(*TableMeta) error) (*TableMeta, error) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	done, err := tm.logSchemaChange()
	if err != nil {
		return nil, err
	}
	defer done()
	return tm.catalog.AlterTable(name, change)
}

// StartRecovery performs WAL-based crash recovery.
func (tm *TableManager) StartRecovery() error {
	_, err := tm.recover()
	return err
}

// recover also returns the transactions that the WAL mentions.
func (tm *TableManager) recover() (map[txn.TxID]bool, error) {
	recovery := wal.NewRecovery(tm.wal)

	files := make(map[string]bool)
	for _, meta := range tm.catalog.AllTables() {
		files[meta.StorageName()] = true
	}

	recovery.SetRedoHandler(func(rec *wal.Record) error {
		if !files[rec.TableName] {
			return nil // the table has since been dropped
		}
		rid := storage.RID{Table: rec.TableName, Page: rec.PageID, Slot: rec.SlotID}
		switch rec.Type {
		case wal.RecordPageWrite:
			return tm.storage.ReplayPage(rid, rec.Data, rec.LSN)
		case wal.RecordInsert:
			return tm.storage.ReplayInsert(rid, rec.Data, rec.LSN)
		case wal.RecordDelete:
			return tm.storage.ReplayDelete(rid, rec.LSN)
		case wal.RecordUpdate:
			if len(rec.Data) < 4 {
				return fmt.Errorf("invalid update record")
			}
			oldLen := binary.LittleEndian.Uint32(rec.Data[0:4])
			if len(rec.Data) < 4+int(oldLen) {
				return fmt.Errorf("invalid update record data length")
			}
			newData := rec.Data[4+oldLen:]
			return tm.storage.ReplayUpdate(rid, newData, rec.LSN)
		}
		return nil
	})

	// There is deliberately no undo handler. An unfinished transaction's
	// tuples stay in the heap, exactly as after a ROLLBACK, and MVCC hides
	// them because its TxID never committed. Physically removing them would
	// free slots that index entries may still point at.

	stats, err := recovery.Recover()
	if err != nil {
		return nil, err
	}

	if stats.TornBytes > 0 {
		fmt.Printf("Recovery removed an incomplete %d-byte record from the end of the WAL\n", stats.TornBytes)
	}
	if stats.RecordsRedone > 0 || stats.RecordsUndone > 0 {
		fmt.Printf("Recovery completed: %d redone, %d undone, %d winners, %d losers\n",
			stats.RecordsRedone, stats.RecordsUndone, stats.WinnersCount, stats.LosersCount)
	}

	// Restore MVCC visibility: without this, tm.txnMgr (if attached) is a
	// brand-new, empty manager, and every tuple written by a pre-crash
	// committed transaction becomes invisible to new queries (its XMin
	// looks like an unrecognized/aborted TxID). See AUDIT_2026-10.md
	// finding S1.
	if tm.txnMgr != nil {
		tm.txnMgr.RestoreCommitted(stats.Winners)
		tm.txnMgr.RestoreNextTxID(stats.MaxTxID + 1)
	}

	return stats.Seen, nil
}
