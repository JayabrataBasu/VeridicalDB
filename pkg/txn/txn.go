// Package txn provides transaction management and MVCC support for VeridicalDB.
package txn

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"maps"
	"sync"
	"time"
)

// TxID is a unique transaction identifier.
// TxID 0 is reserved as "invalid/none".
// TxID values increase monotonically.
type TxID uint64

const (
	// InvalidTxID represents no transaction or an invalid transaction.
	InvalidTxID TxID = 0

	// FrozenTxID is a special TxID for tuples that are always visible
	// (e.g., bootstrapped/frozen tuples).
	FrozenTxID TxID = 1
)

// TxState represents the state of a transaction.
type TxState uint8

const (
	// TxInProgress indicates the transaction is still running.
	TxInProgress TxState = iota

	// TxCommitted indicates the transaction has committed successfully.
	TxCommitted

	// TxAborted indicates the transaction has been rolled back.
	TxAborted
)

func (s TxState) String() string {
	switch s {
	case TxInProgress:
		return "IN_PROGRESS"
	case TxCommitted:
		return "COMMITTED"
	case TxAborted:
		return "ABORTED"
	default:
		return "UNKNOWN"
	}
}

// Transaction represents an active database transaction.
type Transaction struct {
	ID       TxID
	State    TxState
	Snapshot *Snapshot

	// Writes lists the tuples changed by the statements now running, oldest
	// first, so that a failed statement can be undone. Statements counts them.
	// Only the goroutine running the transaction uses these.
	Writes     []Write
	Statements int

	done  chan struct{} // closed at the end
	locks []RowID       // rows locked, guarded by the Manager's mu

	exported *Snapshot // see Export; guarded by the Manager's mu

	// mu protects State changes
	mu sync.RWMutex
}

// Write records a change to one tuple.
type Write struct {
	Table   string
	Page    uint32
	Slot    uint16
	Insert  bool // the tuple was inserted; otherwise its XMax was set
	OldXMax TxID
}

// IsActive returns true if the transaction is still in progress.
func (tx *Transaction) IsActive() bool {
	tx.mu.RLock()
	defer tx.mu.RUnlock()
	return tx.State == TxInProgress
}

// IsCommitted returns true if the transaction has committed.
func (tx *Transaction) IsCommitted() bool {
	tx.mu.RLock()
	defer tx.mu.RUnlock()
	return tx.State == TxCommitted
}

// IsAborted returns true if the transaction has been aborted.
func (tx *Transaction) IsAborted() bool {
	tx.mu.RLock()
	defer tx.mu.RUnlock()
	return tx.State == TxAborted
}

// Snapshot captures the state of the database at a point in time for MVCC reads.
// A snapshot determines which tuples are visible to a transaction.
type Snapshot struct {
	// XMin is the lowest transaction ID that was active when this snapshot was taken.
	// Transactions with ID < XMin are guaranteed to be finished (committed or aborted).
	XMin TxID

	// XMax is the first transaction ID that was not yet assigned when this snapshot was taken.
	// Transactions with ID >= XMax are guaranteed to have started after this snapshot.
	XMax TxID

	// InProgress is the set of transaction IDs that were in progress when this snapshot was taken.
	// These transactions' changes should not be visible regardless of their current state.
	InProgress map[TxID]struct{}
}

// NewSnapshot creates a new snapshot with the given parameters.
func NewSnapshot(xmin, xmax TxID, inProgress []TxID) *Snapshot {
	s := &Snapshot{
		XMin:       xmin,
		XMax:       xmax,
		InProgress: make(map[TxID]struct{}, len(inProgress)),
	}
	for _, txid := range inProgress {
		s.InProgress[txid] = struct{}{}
	}
	return s
}

// IsInProgress checks if a transaction was in progress when this snapshot was taken.
func (s *Snapshot) IsInProgress(txid TxID) bool {
	_, ok := s.InProgress[txid]
	return ok
}

// MVCCHeader contains the MVCC metadata for a tuple.
// This is stored as a prefix to each tuple in the heap.
type MVCCHeader struct {
	// XMin is the TxID of the transaction that created this tuple version.
	XMin TxID

	// XMax is the TxID of the transaction that deleted/updated this tuple.
	// A value of InvalidTxID (0) means the tuple has not been deleted.
	XMax TxID
}

// HeaderSize is the size of the MVCC header in bytes.
const HeaderSize = 16 // 8 bytes for XMin + 8 bytes for XMax

// IsDeleted returns true if this tuple has been marked for deletion.
func (h *MVCCHeader) IsDeleted() bool {
	return h.XMax != InvalidTxID
}

// Manager handles transaction lifecycle and provides MVCC support.
type Manager struct {
	// observe is told of every "start", "commit" and "abort"; see SetObserver.
	observe func(event string)

	mu sync.RWMutex

	// nextTxID is the next transaction ID to assign.
	nextTxID TxID

	// active holds the transactions still running.
	active map[TxID]*Transaction

	// committed has one bit per TxID, set if that transaction committed. A TxID
	// that is neither set nor active was aborted, or was running at a crash.
	committed []uint64

	// oldestActive is the oldest transaction ID that might still be active.
	oldestActive TxID

	// waits holds which transaction another one is waiting for; see Wait.
	waits map[TxID]TxID

	// rowLocks holds which transaction has locked a row without changing it.
	rowLocks map[RowID]TxID
}

// RowID says where a row version is stored.
type RowID struct {
	Table string
	Page  uint32
	Slot  uint16
}

// LockRow locks a row until tx ends, or returns a BusyError if another
// transaction holds the lock.
func (m *Manager) LockRow(tx *Transaction, row RowID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	holder, ok := m.rowLocks[row]
	if ok && holder != tx.ID {
		return &BusyError{With: holder}
	}
	if !ok {
		m.rowLocks[row] = tx.ID
		tx.locks = append(tx.locks, row)
	}
	return nil
}

// CheckTableLocks returns a BusyError if a transaction other than self has
// locked a row of a table.
func (m *Manager) CheckTableLocks(self TxID, table string) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for row, holder := range m.rowLocks {
		if row.Table == table && holder != self {
			return &BusyError{With: holder}
		}
	}
	return nil
}

// CheckLock returns a BusyError if a transaction other than self has locked a row.
func (m *Manager) CheckLock(self TxID, row RowID) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if holder, ok := m.rowLocks[row]; ok && holder != self {
		return &BusyError{With: holder}
	}
	return nil
}

// NewManager creates a new transaction manager.
func NewManager() *Manager {
	return &Manager{
		nextTxID: 2, // 0=invalid, 1=frozen
		active:   make(map[TxID]*Transaction),
		waits:    make(map[TxID]TxID),
		rowLocks: make(map[RowID]TxID),
	}
}

func (m *Manager) setCommitted(txid TxID) {
	word := int(txid / 64)
	if word >= len(m.committed) {
		m.committed = append(m.committed, make([]uint64, word+1-len(m.committed))...)
	}
	m.committed[word] |= 1 << (txid % 64)
}

func (m *Manager) isCommitted(txid TxID) bool {
	word := txid / 64
	return word < TxID(len(m.committed)) && m.committed[word]&(1<<(txid%64)) != 0
}

// RestoreCommitted records transactions known to have committed before a
// crash/restart, so GetState (and therefore MVCC visibility) treats their
// writes as visible again. Intended to be called right after NewManager, from
// crash recovery — see AUDIT_2026-10.md finding S1 and
// pkg/wal.RecoveryStats.Winners.
func (m *Manager) RestoreCommitted(txids map[TxID]bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id := range txids {
		m.setCommitted(id)
	}
}

// RestoreNextTxID advances the next-transaction-ID counter to at least
// min, so a transaction begun after recovery never reuses a TxID that
// appeared in the WAL before the crash — reusing one could make a
// brand-new transaction falsely "self-own" (or falsely match XMax
// against) an old tuple via the xmin/xmax == currentTxID visibility
// shortcuts. A no-op if the counter is already past min.
func (m *Manager) RestoreNextTxID(min TxID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextTxID = max(m.nextTxID, min)
}

const statusMagic = "VDBTXN01"

// SaveStatus returns which transactions committed and the next TxID, for
// LoadStatus. Transactions still running count as not committed.
func (m *Manager) SaveStatus() []byte {
	m.mu.RLock()
	defer m.mu.RUnlock()
	data := make([]byte, 0, len(statusMagic)+8+len(m.committed)*8+4)
	data = append(data, statusMagic...)
	data = binary.LittleEndian.AppendUint64(data, uint64(m.nextTxID))
	for _, word := range m.committed {
		data = binary.LittleEndian.AppendUint64(data, word)
	}
	return binary.LittleEndian.AppendUint32(data, crc32.ChecksumIEEE(data))
}

// LoadStatus adds the state returned by an earlier SaveStatus.
func (m *Manager) LoadStatus(data []byte) error {
	body := len(data) - 4
	head := len(statusMagic) + 8
	if body < head || (body-head)%8 != 0 || string(data[:len(statusMagic)]) != statusMagic ||
		crc32.ChecksumIEEE(data[:body]) != binary.LittleEndian.Uint32(data[body:]) {
		return errors.New("transaction status is damaged")
	}
	m.RestoreNextTxID(TxID(binary.LittleEndian.Uint64(data[len(statusMagic):])))

	m.mu.Lock()
	defer m.mu.Unlock()
	for i := 0; head+i*8 < body; i++ {
		word := binary.LittleEndian.Uint64(data[head+i*8:])
		if i < len(m.committed) {
			m.committed[i] |= word
		} else {
			m.committed = append(m.committed, word)
		}
	}
	return nil
}

// SetObserver sets a function to call when a transaction starts or ends. It must
// be set before the first one, and must not call the manager.
func (m *Manager) SetObserver(observe func(event string)) {
	m.observe = observe
}

// Begin starts a new transaction and returns it.
func (m *Manager) Begin() *Transaction {
	m.mu.Lock()
	defer m.mu.Unlock()

	// The ID is assigned and registered in one step. Otherwise a concurrent
	// Begin could take a snapshot between the two that does not list it as
	// running, and see its changes once it commits.
	txid := m.nextTxID
	m.nextTxID++
	tx := &Transaction{
		ID:       txid,
		State:    TxInProgress,
		Snapshot: m.snapshot(txid),
		done:     make(chan struct{}),
	}
	m.active[txid] = tx
	if m.oldestActive == InvalidTxID {
		m.oldestActive = txid
	}
	if m.observe != nil {
		m.observe("start")
	}
	return tx
}

// snapshot returns what a transaction sees that reads now. The caller holds the
// lock.
func (m *Manager) snapshot(self TxID) *Snapshot {
	inProgress := make([]TxID, 0, len(m.active))
	xmin := self
	for id := range m.active {
		if id != self {
			inProgress = append(inProgress, id)
			xmin = min(xmin, id)
		}
	}
	return NewSnapshot(xmin, m.nextTxID, inProgress)
}

// Refresh makes a transaction see what has been committed until now.
func (m *Manager) Refresh(tx *Transaction) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tx.Snapshot = m.snapshot(tx.ID)
}

// Export lets other transactions see what tx sees now, except for its own
// changes, for as long as it runs. Its snapshot must not change after that.
func (m *Manager) Export(tx *Transaction) {
	m.mu.Lock()
	defer m.mu.Unlock()
	shared := *tx.Snapshot
	shared.InProgress = maps.Clone(shared.InProgress)
	if shared.InProgress == nil {
		shared.InProgress = make(map[TxID]struct{})
	}
	shared.InProgress[tx.ID] = struct{}{}
	shared.XMin = min(shared.XMin, tx.ID)
	tx.exported = &shared
}

// Import makes tx see what an exporting transaction does. It returns false if
// that one is over, since the rows may be gone by now, or exported nothing.
func (m *Manager) Import(tx *Transaction, from TxID) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	exporter := m.active[from]
	if exporter == nil || exporter.exported == nil {
		return false
	}
	tx.Snapshot = exporter.exported
	return true
}

// Wait waits until a transaction ends. self is the transaction that waits, or
// InvalidTxID if nothing can wait for it. Closing stop ends the wait as well.
func (m *Manager) Wait(self, other TxID, timeout time.Duration, stop <-chan struct{}) error {
	m.mu.Lock()
	tx, ok := m.active[other]
	if !ok {
		m.mu.Unlock()
		return nil
	}
	if self != InvalidTxID {
		for id := other; id != InvalidTxID; id = m.waits[id] {
			if id == self {
				m.mu.Unlock()
				return ErrDeadlock
			}
		}
		m.waits[self] = other
		defer func() {
			m.mu.Lock()
			delete(m.waits, self)
			m.mu.Unlock()
		}()
	}
	m.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-tx.done:
		return nil
	case <-timer.C:
		return ErrLockTimeout
	case <-stop:
		return ErrLockTimeout
	}
}

// Commit commits a transaction.
func (m *Manager) Commit(txid TxID) error {
	return m.finish(txid, TxCommitted)
}

// Abort aborts a transaction.
func (m *Manager) Abort(txid TxID) error {
	return m.finish(txid, TxAborted)
}

func (m *Manager) finish(txid TxID, state TxState) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	tx, ok := m.active[txid]
	if !ok {
		if txid > FrozenTxID && txid < m.nextTxID {
			return ErrTxNotActive
		}
		return ErrTxNotFound
	}

	tx.mu.Lock()
	tx.State = state
	tx.mu.Unlock()

	if state == TxCommitted {
		m.setCommitted(txid)
	}
	delete(m.active, txid)
	for _, row := range tx.locks {
		delete(m.rowLocks, row)
	}
	close(tx.done)
	if m.oldestActive == txid {
		m.oldestActive = InvalidTxID
		for id := range m.active {
			if m.oldestActive == InvalidTxID || id < m.oldestActive {
				m.oldestActive = id
			}
		}
	}
	if m.observe != nil {
		if state == TxCommitted {
			m.observe("commit")
		} else {
			m.observe("abort")
		}
	}
	return nil
}

// GetTransaction returns a running transaction by ID.
func (m *Manager) GetTransaction(txid TxID) (*Transaction, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	tx, ok := m.active[txid]
	return tx, ok
}

// GetState returns the state of a transaction. Unknown transactions count as
// aborted.
func (m *Manager) GetState(txid TxID) TxState {
	if txid == FrozenTxID {
		return TxCommitted
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	if _, ok := m.active[txid]; ok {
		return TxInProgress
	}
	if m.isCommitted(txid) {
		return TxCommitted
	}
	return TxAborted
}

// OldestActiveTxID returns the oldest active transaction ID.
// Returns InvalidTxID if no transactions are active.
func (m *Manager) OldestActiveTxID() TxID {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.oldestActive
}

// VacuumHorizon returns a TxID such that every running transaction sees the
// changes of every committed transaction before it. A row whose delete
// committed before the horizon is invisible to all, now and from now on.
func (m *Manager) VacuumHorizon() TxID {
	m.mu.RLock()
	defer m.mu.RUnlock()
	horizon := m.nextTxID
	for _, tx := range m.active {
		horizon = min(horizon, tx.Snapshot.XMin)
	}
	return horizon
}

// ActiveCount returns the number of active transactions.
func (m *Manager) ActiveCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.active)
}

// GetActiveTransactions returns all active transactions.
func (m *Manager) GetActiveTransactions() []*Transaction {
	m.mu.RLock()
	defer m.mu.RUnlock()
	active := make([]*Transaction, 0, len(m.active))
	for _, tx := range m.active {
		active = append(active, tx)
	}
	return active
}
