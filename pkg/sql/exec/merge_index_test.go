package exec

import (
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/btree"
)

// TestMergeUpdateMaintainsSecondaryIndex is a regression test for
// AUDIT_2026-10.md finding Q2: MERGE's WHEN MATCHED THEN UPDATE used to
// write via raw mtm.MarkDeleted + mtm.Insert, bypassing index maintenance
// entirely, so a secondary index on the updated column went silently
// stale — a direct index lookup for the new value found nothing.
func TestMergeUpdateMaintainsSecondaryIndex(t *testing.T) {
	session, idxMgr, cleanup := setupIndexTest(t)
	defer cleanup()

	if _, err := session.ExecuteSQL("CREATE TABLE inventory (product_id INT, quantity INT);"); err != nil {
		t.Fatalf("create inventory: %v", err)
	}
	if _, err := session.ExecuteSQL("CREATE TABLE shipment (product_id INT, quantity INT);"); err != nil {
		t.Fatalf("create shipment: %v", err)
	}
	if _, err := session.ExecuteSQL("CREATE INDEX idx_inv_qty ON inventory (quantity);"); err != nil {
		t.Fatalf("create index: %v", err)
	}
	if _, err := session.ExecuteSQL("INSERT INTO inventory VALUES (1, 100);"); err != nil {
		t.Fatalf("seed inventory: %v", err)
	}
	if _, err := session.ExecuteSQL("INSERT INTO shipment VALUES (1, 25);"); err != nil {
		t.Fatalf("seed shipment: %v", err)
	}

	if _, err := session.ExecuteSQL(`
		MERGE INTO inventory AS i
		USING shipment AS s
		ON i.product_id = s.product_id
		WHEN MATCHED THEN UPDATE SET quantity = i.quantity + s.quantity;
	`); err != nil {
		t.Fatalf("merge: %v", err)
	}

	// New value (125) must be findable through the index.
	newKey := btree.EncodeIntKey(125)
	rid, err := idxMgr.Search("idx_inv_qty", newKey)
	if err != nil {
		t.Fatalf("index search for new value 125: %v", err)
	}
	if rid.Table == "" {
		t.Fatal("expected the index to have an entry for the new quantity (125) after MERGE UPDATE")
	}

	// The old value (100) must not return the row. Its entry stays until VACUUM,
	// for snapshots that still see the old version.
	oldKey := btree.EncodeIntKey(100)
	res, err := session.ExecuteSQL("SELECT product_id FROM inventory WHERE quantity = 100;")
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) != 0 {
		t.Errorf("lookup of the old quantity returned %v", res.Rows)
	}
	if _, err := session.ExecuteSQL("VACUUM inventory;"); err != nil {
		t.Fatal(err)
	}
	if staleRID, err := idxMgr.Search("idx_inv_qty", oldKey); err == nil {
		t.Errorf("index entry for the old quantity (100) survived VACUUM: %v", staleRID)
	}
}
