package txn

import (
	"sync"
	"testing"
)

// Finished transactions must cost next to nothing: a server may run millions.
func TestFinishedTransactionsAreNotRetained(t *testing.T) {
	m := NewManager()
	for i := 0; i < 1000; i++ {
		if err := m.Commit(m.Begin().ID); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(m.active); n != 0 {
		t.Fatalf("%d finished transactions retained", n)
	}
	if got := m.GetState(500); got != TxCommitted {
		t.Fatalf("GetState(500) = %v, want COMMITTED", got)
	}
}

func TestStatusSurvivesSaveAndLoad(t *testing.T) {
	m := NewManager()
	var committed, aborted []TxID
	for i := 0; i < 300; i++ {
		id := m.Begin().ID
		if i%3 == 0 {
			_ = m.Abort(id)
			aborted = append(aborted, id)
		} else {
			_ = m.Commit(id)
			committed = append(committed, id)
		}
	}
	open := m.Begin().ID

	loaded := NewManager()
	if err := loaded.LoadStatus(m.SaveStatus()); err != nil {
		t.Fatal(err)
	}
	for _, id := range committed {
		if loaded.GetState(id) != TxCommitted {
			t.Fatalf("transaction %d lost its commit", id)
		}
	}
	// A transaction that was open when the status was saved never finished.
	for _, id := range append(aborted, open) {
		if loaded.GetState(id) != TxAborted {
			t.Fatalf("transaction %d is %v, want ABORTED", id, loaded.GetState(id))
		}
	}
	if next := loaded.Begin().ID; next <= open {
		t.Fatalf("TxID %d reused", next)
	}
	if err := loaded.LoadStatus([]byte("junk")); err == nil {
		t.Fatal("damaged status accepted")
	}
}

// The oldest active transaction is not the oldest whose changes matter: its
// snapshot excludes transactions that were running when it began.
func TestVacuumHorizonCoversOldSnapshots(t *testing.T) {
	m := NewManager()
	deleter := m.Begin()
	reader := m.Begin()
	_ = m.Commit(deleter.ID)
	if h := m.VacuumHorizon(); h > deleter.ID {
		t.Fatalf("horizon %d is past transaction %d, whose delete %d cannot see", h, deleter.ID, reader.ID)
	}
	_ = m.Commit(reader.ID)
	if h := m.VacuumHorizon(); h <= deleter.ID {
		t.Fatalf("horizon %d did not advance", h)
	}
}

// A snapshot must list every smaller TxID that is still running. If IDs were
// assigned before being registered, one could be missed, and its rows would
// appear in the middle of the transaction.
func TestSnapshotIncludesEveryRunningTransaction(t *testing.T) {
	m := NewManager()
	var wg sync.WaitGroup
	txs := make([]*Transaction, 2000)
	for i := range txs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			txs[i] = m.Begin()
		}()
	}
	wg.Wait()
	for _, tx := range txs {
		if want := int(tx.ID) - 2; len(tx.Snapshot.InProgress) != want {
			t.Fatalf("snapshot of %d lists %d running transactions, want %d", tx.ID, len(tx.Snapshot.InProgress), want)
		}
	}
}
