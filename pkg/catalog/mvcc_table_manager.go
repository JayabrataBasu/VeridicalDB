package catalog

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
	"github.com/JayabrataBasu/VeridicalDB/pkg/wal"
)

// MVCCTableManager wraps TableManager with MVCC support.
// It handles transaction visibility and proper tuple versioning.
type MVCCTableManager struct {
	tm        *TableManager
	txnMgr    *txn.Manager
	txnLogger *wal.TxnLogger
}

// NewMVCCTableManager creates an MVCC-aware table manager.
func NewMVCCTableManager(tm *TableManager, txnMgr *txn.Manager, txnLogger *wal.TxnLogger) *MVCCTableManager {
	return &MVCCTableManager{
		tm:        tm,
		txnMgr:    txnMgr,
		txnLogger: txnLogger,
	}
}

// ForDatabase returns a manager over the same tables and transactions that
// resolves table names in another database.
func (m *MVCCTableManager) ForDatabase(database string) *MVCCTableManager {
	return &MVCCTableManager{tm: m.tm.ForDatabase(database), txnMgr: m.txnMgr, txnLogger: m.txnLogger}
}

// LockSchema keeps table definitions from changing while a statement runs. A
// statement that changes them must ask for exclusive access: another one that
// read a definition just before would go on to write rows in the old layout, or
// miss a new index. It returns the function that releases the lock.
func (m *MVCCTableManager) LockSchema(exclusive bool) (unlock func()) {
	if exclusive {
		m.tm.schemaMu.Lock()
		return m.tm.schemaMu.Unlock
	}
	m.tm.schemaMu.RLock()
	return m.tm.schemaMu.RUnlock
}

// LockVacuum allows one VACUUM at a time. Two could both find the same dead
// slot, and the second free it after a new row had been put there.
func (m *MVCCTableManager) LockVacuum() (unlock func()) {
	m.tm.vacuumMu.Lock()
	return m.tm.vacuumMu.Unlock
}

// LockInserts allows one transaction at a time to check a table for duplicates
// and then add a row to it. It returns the function that releases the lock.
func (m *MVCCTableManager) LockInserts(meta *TableMeta) (unlock func()) {
	mu, _ := m.tm.insertMu.LoadOrStore(meta.StorageName(), new(sync.Mutex))
	mu.(*sync.Mutex).Lock()
	return mu.(*sync.Mutex).Unlock
}

// SetScanObserver sets a function to call after every scan with the number of
// rows it read. It must be set before the first scan.
func (m *MVCCTableManager) SetScanObserver(onScan func(rows int64)) {
	m.tm.onScan = onScan
}

// TableManager returns the underlying table manager for non-MVCC operations.
func (m *MVCCTableManager) TableManager() *TableManager {
	return m.tm
}

// TxnManager returns the transaction manager.
func (m *MVCCTableManager) TxnManager() *txn.Manager {
	return m.txnMgr
}

// CommitTxn commits a transaction. When a WAL transaction logger is attached
// (durable mode) the COMMIT record is written and flushed to disk before the
// commit is applied, so the transaction survives a restart. Otherwise it is a
// plain in-memory commit.
//
// Callers that mutate data must use this rather than TxnManager().Commit
// directly, or their writes will be rolled back by crash recovery.
func (m *MVCCTableManager) CommitTxn(txid txn.TxID) error {
	if m.txnLogger != nil {
		return m.txnLogger.Commit(txid)
	}
	return m.txnMgr.Commit(txid)
}

// AbortTxn aborts a transaction, writing and flushing an ABORT record first
// when durable.
func (m *MVCCTableManager) AbortTxn(txid txn.TxID) error {
	if m.txnLogger != nil {
		return m.txnLogger.Abort(txid)
	}
	return m.txnMgr.Abort(txid)
}

// MVCCRow represents a row with its MVCC header and decoded values.
type MVCCRow struct {
	RID    storage.RID
	Header *txn.MVCCHeader
	Values []Value
}

// Insert inserts a row with MVCC metadata.
func (m *MVCCTableManager) Insert(tableName string, values []Value, tx *txn.Transaction) (storage.RID, error) {
	meta, err := m.tm.catalog.GetTable(tableName)
	if err != nil {
		return storage.RID{}, err
	}

	// Encode the row data
	rowData, err := meta.EncodeRow(values)
	if err != nil {
		return storage.RID{}, fmt.Errorf("encode row: %w", err)
	}

	// Create MVCC header with current transaction as creator
	header := &txn.MVCCHeader{
		XMin: tx.ID,
		XMax: txn.InvalidTxID, // Not deleted
	}

	// Wrap with MVCC header
	mvccData := txn.WrapWithMVCC(header, rowData)

	// The insert is logged once its page and slot are known. Storage flushes the
	// log before it writes the page; see AUDIT_2026-10.md finding S3.
	file := meta.StorageName()
	var rid storage.RID
	var err2 error
	if m.txnLogger != nil {
		rid, err2 = m.tm.storage.InsertWithWAL(file, mvccData, func(pageID uint32, slot int) (wal.LSN, error) {
			lsn, err := m.txnLogger.LogInsert(tx.ID, file, pageID, uint16(slot), mvccData)
			if err != nil {
				return wal.InvalidLSN, fmt.Errorf("log insert: %w", err)
			}
			return lsn, nil
		})
	} else {
		rid, err2 = m.tm.storage.Insert(file, mvccData)
	}
	if err2 != nil {
		return storage.RID{}, err2
	}
	tx.Writes = append(tx.Writes, txn.Write{Table: rid.Table, Page: rid.Page, Slot: rid.Slot, Insert: true})
	return rid, nil
}

// FetchWithMVCC retrieves a row with its MVCC header.
func (m *MVCCTableManager) FetchWithMVCC(tableName string, rid storage.RID) (*MVCCRow, error) {
	meta, err := m.tm.catalog.GetTable(tableName)
	if err != nil {
		return nil, err
	}

	// Fetch raw data from storage
	rid.Table = meta.StorageName()
	data, err := m.tm.storage.Fetch(rid)
	if err != nil {
		return nil, err
	}

	// Extract MVCC header and row data
	header, rowData, err := txn.UnwrapMVCC(data)
	if err != nil {
		return nil, fmt.Errorf("unwrap MVCC: %w", err)
	}

	// Decode row values
	values, err := meta.DecodeRow(rowData)
	if err != nil {
		return nil, fmt.Errorf("decode row: %w", err)
	}

	return &MVCCRow{
		RID:    rid,
		Header: header,
		Values: values,
	}, nil
}

// errRowGone means another transaction committed a delete or update of a row
// this transaction can still see.
var errRowGone = sqlstate.Errorf(sqlstate.SerializationFailure, "cannot modify tuple: already modified by another transaction")

// MarkDeleted sets the XMax on a tuple to mark it as deleted.
// This is called during DELETE and UPDATE operations.
//
// Checking that the row may be changed and changing it are one step under the
// table's lock, so of two transactions that race for a row only one succeeds.
// See AUDIT_2026-10.md finding S2.
func (m *MVCCTableManager) MarkDeleted(rid storage.RID, tx *txn.Transaction) error {
	mark := len(tx.Writes)
	err := m.setXMax(rid.Table, rid.Page, []uint16{rid.Slot}, tx, func(slot uint16, h *txn.MVCCHeader) (txn.TxID, bool, error) {
		canMod, err := txn.CanModify(h, tx.ID, m.txnMgr)
		if err != nil {
			return 0, false, err
		}
		if !canMod {
			return 0, false, errRowGone
		}
		if err := m.txnMgr.CheckLock(tx.ID, txn.RowID{Table: rid.Table, Page: rid.Page, Slot: slot}); err != nil {
			return 0, false, err
		}
		tx.Writes = append(tx.Writes, txn.Write{Table: rid.Table, Page: rid.Page, Slot: slot, OldXMax: h.XMax})
		return tx.ID, true, nil
	})
	if err != nil {
		tx.Writes = tx.Writes[:mark]
	}
	return err
}

// LockRow keeps other transactions from changing or locking a row until tx ends.
// It fails like MarkDeleted if one has done so already.
func (m *MVCCTableManager) LockRow(rid storage.RID, tx *txn.Transaction) error {
	// The page is locked meanwhile, so that no other transaction can change the
	// row between the check and the lock.
	return m.setXMax(rid.Table, rid.Page, []uint16{rid.Slot}, tx, func(slot uint16, h *txn.MVCCHeader) (txn.TxID, bool, error) {
		canMod, err := txn.CanModify(h, tx.ID, m.txnMgr)
		if err != nil {
			return 0, false, err
		}
		if !canMod {
			return 0, false, errRowGone
		}
		return 0, false, m.txnMgr.LockRow(tx, txn.RowID{Table: rid.Table, Page: rid.Page, Slot: slot})
	})
}

// TruncateTable deletes every row visible to the transaction and returns how
// many there were. It is a DELETE that writes each page once, so like DELETE it
// can be rolled back and leaves the space for VACUUM.
func (m *MVCCTableManager) TruncateTable(tableName string, tx *txn.Transaction) (int, error) {
	meta, err := m.tm.catalog.GetTable(tableName)
	if err != nil {
		return 0, err
	}
	file := meta.StorageName()
	pages, err := m.tm.storage.PageCount(file)
	if err != nil {
		return 0, err
	}
	total := 0
	for page := uint32(0); page < pages; page++ {
		mark := len(tx.Writes)
		err := m.setXMax(file, page, nil, tx, func(slot uint16, h *txn.MVCCHeader) (txn.TxID, bool, error) {
			if !txn.IsVisible(h, tx.Snapshot, m.txnMgr, tx.ID) {
				return 0, false, nil
			}
			canMod, err := txn.CanModify(h, tx.ID, m.txnMgr)
			if err != nil {
				return 0, false, err
			}
			if !canMod {
				return 0, false, errRowGone
			}
			if err := m.txnMgr.CheckLock(tx.ID, txn.RowID{Table: file, Page: page, Slot: slot}); err != nil {
				return 0, false, err
			}
			tx.Writes = append(tx.Writes, txn.Write{Table: file, Page: page, Slot: slot, OldXMax: h.XMax})
			return tx.ID, true, nil
		})
		if err != nil {
			tx.Writes = tx.Writes[:mark]
			return total, err
		}
		total += len(tx.Writes) - mark
	}
	return total, nil
}

// setXMax changes the XMax of tuples on one page. For each slot (all if nil),
// choose gets the tuple's header and returns the new XMax and whether to set
// it. The change is logged before the page is written; see
// AUDIT_2026-10.md finding S3.
func (m *MVCCTableManager) setXMax(file string, page uint32, slots []uint16, tx *txn.Transaction, choose func(slot uint16, h *txn.MVCCHeader) (txn.TxID, bool, error)) error {
	var last wal.LSN
	change := func(slot uint16, old []byte) ([]byte, error) {
		header, _, err := txn.UnwrapMVCC(old)
		if err != nil {
			return nil, err
		}
		xmax, set, err := choose(slot, header)
		if err != nil || !set {
			return nil, err
		}
		data := bytes.Clone(old)
		if err := txn.SetXMax(data, xmax); err != nil {
			return nil, err
		}
		if m.txnLogger != nil {
			if last, err = m.txnLogger.LogUpdate(tx.ID, file, page, slot, old, data); err != nil {
				return nil, fmt.Errorf("log update: %w", err)
			}
		}
		return data, nil
	}
	if m.txnLogger == nil {
		return m.tm.storage.UpdateTuples(file, page, slots, change, nil)
	}
	return m.tm.storage.UpdateTuples(file, page, slots, change, func() (wal.LSN, error) {
		return last, nil
	})
}

// BeginStatement marks the start of a statement, so that EndStatement can undo
// it. Statements nest: a trigger's run inside the one that fired it.
func (m *MVCCTableManager) BeginStatement(tx *txn.Transaction) int {
	tx.Statements++
	return len(tx.Writes)
}

// EndStatement ends the statement begun at mark. If it failed, its changes are
// undone, leaving the rest of the transaction as it was.
func (m *MVCCTableManager) EndStatement(tx *txn.Transaction, mark int, failed bool) error {
	tx.Statements--
	if failed {
		for i := len(tx.Writes) - 1; i >= mark; i-- {
			w := tx.Writes[i]
			// An inserted row is hidden by having this transaction delete it.
			xmax := w.OldXMax
			if w.Insert {
				xmax = tx.ID
			}
			err := m.setXMax(w.Table, w.Page, []uint16{w.Slot}, tx, func(uint16, *txn.MVCCHeader) (txn.TxID, bool, error) {
				return xmax, true, nil
			})
			if err != nil && !errors.Is(err, storage.ErrTableFileMissing) {
				return fmt.Errorf("undo statement: %w", err)
			}
		}
		tx.Writes = tx.Writes[:mark]
	}
	if tx.Statements == 0 {
		tx.Writes = nil // no enclosing statement can need them
	}
	return nil
}

// Scan iterates over all tuples in a table, calling fn for each visible tuple.
// Only tuples visible to the given transaction are passed to fn.
func (m *MVCCTableManager) Scan(tableName string, tx *txn.Transaction, fn func(*MVCCRow) (bool, error)) error {
	return m.scan(tableName, func(h *txn.MVCCHeader) bool {
		return txn.IsVisible(h, tx.Snapshot, m.txnMgr, tx.ID)
	}, fn)
}

// ScanVersions calls fn for every stored row version except those whose insert
// was rolled back. An index needs all of these: a deleted version may still be
// visible to an older snapshot, and its delete may be rolled back.
func (m *MVCCTableManager) ScanVersions(tableName string, fn func(*MVCCRow) (bool, error)) error {
	return m.scan(tableName, func(h *txn.MVCCHeader) bool {
		return m.txnMgr.GetState(h.XMin) != txn.TxAborted
	}, fn)
}

func (m *MVCCTableManager) scan(tableName string, include func(*txn.MVCCHeader) bool, fn func(*MVCCRow) (bool, error)) error {
	meta, err := m.tm.catalog.GetTable(tableName)
	if err != nil {
		return err
	}
	file := meta.StorageName()
	pages, err := m.tm.storage.PageCount(file)
	if err != nil {
		return err
	}
	var read int64
	defer func() {
		if m.tm.onScan != nil && read > 0 {
			m.tm.onScan(read)
		}
	}()
	for page := uint32(0); page < pages; page++ {
		tuples, err := m.tm.storage.ReadTuples(file, page)
		if err != nil {
			return err
		}
		for _, tuple := range tuples {
			header, rowData, err := txn.UnwrapMVCC(tuple.Data)
			if err != nil {
				return fmt.Errorf("table %s, page %d, slot %d: %w", meta.Name, page, tuple.Slot, err)
			}
			if !include(header) {
				continue
			}
			values, err := meta.DecodeRow(rowData)
			if err != nil {
				return fmt.Errorf("table %s, page %d, slot %d: %w", meta.Name, page, tuple.Slot, err)
			}
			read++
			cont, err := fn(&MVCCRow{
				RID:    storage.RID{Table: file, Page: page, Slot: tuple.Slot},
				Header: header,
				Values: values,
			})
			if err != nil {
				return err
			}
			if !cont {
				return nil
			}
		}
	}
	return nil
}

// CreateTable delegates to the underlying TableManager.
func (m *MVCCTableManager) CreateTable(name string, cols []Column, foreignKeys []ForeignKey) error {
	return m.tm.CreateTable(name, cols, foreignKeys)
}

// CreateTableWithStorage delegates to the underlying TableManager.
func (m *MVCCTableManager) CreateTableWithStorage(name string, cols []Column, foreignKeys []ForeignKey, storageType string, partSpec *PartitionSpec) error {
	return m.tm.CreateTableWithStorage(name, cols, foreignKeys, storageType, partSpec)
}

// DropTable delegates to the underlying TableManager.
func (m *MVCCTableManager) DropTable(name string) error {
	return m.tm.DropTable(name)
}

// ListTables delegates to the underlying TableManager.
func (m *MVCCTableManager) ListTables() []string {
	return m.tm.ListTables()
}

// DescribeTable delegates to the underlying TableManager.
func (m *MVCCTableManager) DescribeTable(name string) ([]Column, error) {
	return m.tm.DescribeTable(name)
}

// Catalog returns the underlying catalog.
func (m *MVCCTableManager) Catalog() *Catalog {
	return m.tm.Catalog()
}

// GetTableMeta returns the full table metadata.
func (m *MVCCTableManager) GetTableMeta(name string) (*TableMeta, error) {
	return m.tm.GetTableMeta(name)
}

// RewriteTable changes a table's metadata like AlterTable, and stores each row
// version anew with the values that convert returns, or without it if that
// returns false. Which transactions see a version stays the same. The caller has
// locked the schema exclusively, and updates the indexes.
func (m *MVCCTableManager) RewriteTable(name string, change func(*TableMeta), convert func(next *TableMeta, row *MVCCRow) ([]Value, bool, error)) (*TableMeta, error) {
	meta, err := m.tm.catalog.GetTable(name)
	if err != nil {
		return nil, err
	}
	old := meta.StorageName()
	// Each file has a name never used before, which the log could mention.
	base, version := old, 0
	if i := strings.LastIndex(old, "~"); i >= 0 {
		if n, err := strconv.Atoi(old[i+1:]); err == nil {
			base, version = old[:i], n
		}
	}
	prepare := func(t *TableMeta) error {
		change(t)
		t.Layout = nil
		t.File = fmt.Sprintf("%s~%d", base, version+1)
		for i := range t.Columns {
			t.Columns[i].Micros = true
		}
		return nil
	}
	next := meta.clone()
	_ = prepare(next)
	next.finish()
	err = m.tm.storage.Load(next.File, func(add func([]byte) error) error {
		return m.ScanVersions(name, func(row *MVCCRow) (bool, error) {
			values, keep, err := convert(next, row)
			if err != nil || !keep {
				return true, err
			}
			data, err := next.EncodeRow(values)
			if err != nil {
				return false, err
			}
			return true, add(txn.WrapWithMVCC(row.Header, data))
		})
	})
	if err != nil {
		return nil, err
	}
	changed, err := m.tm.AlterTable(name, prepare)
	if err != nil {
		return nil, errors.Join(err, m.tm.storage.DropTable(next.File))
	}
	return changed, m.tm.storage.DropTable(old)
}

// AlterTable changes a table's metadata; see Catalog.AlterTable.
func (m *MVCCTableManager) AlterTable(name string, change func(*TableMeta) error) (*TableMeta, error) {
	return m.tm.AlterTable(name, change)
}
