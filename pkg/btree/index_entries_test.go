package btree

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
)

func newIndex(t *testing.T, meta IndexMeta) *IndexManager {
	t.Helper()
	im, err := NewIndexManager(t.TempDir(), 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = im.Close() })
	if err := im.CreateIndex(meta); err != nil {
		t.Fatal(err)
	}
	return im
}

// Checks the index against a sorted list, with many duplicates, keys that are
// prefixes of each other or contain zero bytes, and keys of very mixed length.
func TestIndexMatchesModel(t *testing.T) {
	im := newIndex(t, IndexMeta{Name: "i", TableName: "t", Columns: []string{"c"}})
	rng := rand.New(rand.NewSource(1))
	keys := [][]byte{{0}, {0, 0}, {0, 1}, {0, 255}, {1}, {1, 0}, {1, 0, 0}, {255}, {255, 255}}
	for i := 0; i < 40; i++ {
		keys = append(keys, []byte(strings.Repeat(string(rune('a'+i%26)), 1+rng.Intn(900))))
	}
	type entry struct {
		key []byte
		rid storage.RID
	}
	var model []entry
	for i := 0; i < 6000; i++ {
		if len(model) > 0 && rng.Intn(3) == 0 {
			j := rng.Intn(len(model))
			if err := im.RemoveEntry("i", model[j].key, model[j].rid); err != nil {
				t.Fatalf("remove: %v", err)
			}
			model = append(model[:j], model[j+1:]...)
			continue
		}
		e := entry{keys[rng.Intn(len(keys))], storage.RID{Table: "t", Page: uint32(i), Slot: uint16(i % 7)}}
		if err := im.AddEntry("i", e.key, e.rid); err != nil {
			t.Fatalf("add %d-byte key: %v", len(e.key), err)
		}
		model = append(model, e)
	}
	sort.SliceStable(model, func(a, b int) bool {
		if c := bytes.Compare(model[a].key, model[b].key); c != 0 {
			return c < 0
		}
		return model[a].rid.Page < model[b].rid.Page
	})

	check := func(what string, got []storage.RID, in func(key []byte) bool) {
		t.Helper()
		var want []storage.RID
		for _, e := range model {
			if in(e.key) {
				want = append(want, e.rid)
			}
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("%s: got %d entries, want %d", what, len(got), len(want))
		}
	}
	for _, k := range keys {
		got, err := im.SearchAll("i", k)
		if err != nil && err != ErrKeyNotFound {
			t.Fatal(err)
		}
		check("SearchAll", got, func(key []byte) bool { return bytes.Equal(key, k) })
		if got, err = im.SearchRange("i", k, nil); err != nil {
			t.Fatal(err)
		}
		check("from key", got, func(key []byte) bool { return bytes.Compare(key, k) >= 0 })
		if got, err = im.SearchRange("i", nil, k); err != nil {
			t.Fatal(err)
		}
		check("to key", got, func(key []byte) bool { return bytes.Compare(key, k) <= 0 })
	}
}

func TestAddEntryTwiceKeepsOne(t *testing.T) {
	im := newIndex(t, IndexMeta{Name: "i", TableName: "t", Columns: []string{"c"}, Unique: true})
	rid := storage.RID{Table: "t", Page: 1, Slot: 2}
	for i := 0; i < 2; i++ {
		if err := im.AddEntry("i", []byte("k"), rid); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := im.SearchAll("i", []byte("k")); err != nil || len(got) != 1 {
		t.Fatalf("SearchAll = %v, %v; want one entry", got, err)
	}
}
