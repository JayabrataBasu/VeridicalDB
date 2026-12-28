package catalog

import (
	"testing"
	"time"
)

func TestRowsWithEveryTypeRoundTrip(t *testing.T) {
	day := time.Date(1066, 10, 14, 0, 0, 0, 0, time.UTC)
	at := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	values := []Value{NewInt32(-1), NewInt64(1 << 40), NewFloat64(2.5), NewText("t"), NewBool(true), NewTimestamp(at), NewDate(day), NewJSON(`{}`)}
	var cols []Column
	for i, v := range values {
		cols = append(cols, Column{ID: i, Name: string(rune('a' + i)), Type: v.Type})
	}
	schema := NewSchema(cols)
	data, err := EncodeRow(schema, values)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeRow(schema, data)
	if err != nil {
		t.Fatal(err)
	}
	for i := range values {
		if got[i].Type != values[i].Type || got[i].String() != values[i].String() {
			t.Errorf("%v: got %v, want %v", cols[i].Type, got[i], values[i])
		}
	}
}

func TestUnknownTypeIsNotStored(t *testing.T) {
	schema := NewSchema([]Column{{Name: "a", Type: TypeTrigger}})
	if _, err := EncodeRow(schema, []Value{{Type: TypeTrigger}}); err == nil {
		t.Error("encoded a value of a type that cannot be stored")
	}
}

// Older versions marked a DATE as present but did not write it.
func TestRowsWithALostDateAreReadable(t *testing.T) {
	schema := NewSchema([]Column{{Name: "id", Type: TypeInt32}, {Name: "d", Type: TypeDate}, {Name: "v", Type: TypeText}})
	old := []byte{0, 7, 0, 0, 0, 2, 0, 0, 0, 'h', 'i'}
	got, err := DecodeRow(schema, old)
	if err != nil {
		t.Fatal(err)
	}
	if got[0].Int32 != 7 || !got[1].IsNull || got[2].Text != "hi" {
		t.Errorf("got %v", got)
	}
}
