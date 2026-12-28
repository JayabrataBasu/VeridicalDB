package vacuum

import (
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
)

// CompactPage used to edit the table file behind the buffer pool's back, so
// Storage kept serving, and later wrote back, the tuples it had removed.
func TestCompactPageIsVisibleThroughStorage(t *testing.T) {
	dir := t.TempDir()
	st := storage.NewStorage(dir, 4096, nil)
	if err := st.CreateTable("t"); err != nil {
		t.Fatal(err)
	}
	dead, err := st.Insert("t", []byte("dead tuple"))
	if err != nil {
		t.Fatal(err)
	}
	live, err := st.Insert("t", []byte("live"))
	if err != nil {
		t.Fatal(err)
	}

	n, err := NewStorageAdapter(st).CompactPage("t", dead.Page, []int{int(dead.Slot)})
	if err != nil {
		t.Fatal(err)
	}
	if n != int64(len("dead tuple")) {
		t.Errorf("reclaimed %d bytes, want %d", n, len("dead tuple"))
	}
	if got, err := st.Fetch(dead); err == nil {
		t.Errorf("removed tuple still readable: %q", got)
	}
	if got, err := st.Fetch(live); err != nil || string(got) != "live" {
		t.Errorf("live tuple = %q, %v", got, err)
	}
}
