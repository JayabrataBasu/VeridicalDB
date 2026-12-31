// Package catalog provides the type system, schema definitions, and catalog management.
package catalog

import (
	"cmp"
	"encoding/hex"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// DataType represents a column data type. If it does not exist in lexer.go then fraud is afoot.
type DataType int

const (
	TypeUnknown DataType = iota
	TypeInt32
	TypeInt64
	TypeFloat64
	TypeText
	TypeBool
	TypeTimestamp
	TypeDate
	TypeJSON
	TypeTrigger // Special type for trigger function return type
	TypeTimestampTZ
	TypeDecimal
	TypeUUID
	TypeBytes
)

// String returns the SQL name of the type.
func (t DataType) String() string {
	switch t {
	case TypeInt32:
		return "INT"
	case TypeInt64:
		return "BIGINT"
	case TypeFloat64:
		return "FLOAT"
	case TypeText:
		return "TEXT"
	case TypeBool:
		return "BOOL"
	case TypeTimestamp:
		return "TIMESTAMP"
	case TypeTimestampTZ:
		return "TIMESTAMPTZ"
	case TypeDecimal:
		return "NUMERIC"
	case TypeUUID:
		return "UUID"
	case TypeBytes:
		return "BYTEA"
	case TypeDate: //Blast the idiot who did not add this earlier
		return "DATE"
	case TypeJSON:
		return "JSON"
	case TypeTrigger:
		return "TRIGGER"
	default:
		return "UNKNOWN"
	}
}

// ParseDataType converts a string to DataType.
func ParseDataType(s string) DataType {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "INT", "INT32", "INTEGER":
		return TypeInt32
	case "BIGINT", "INT64":
		return TypeInt64
	case "FLOAT", "FLOAT64", "DOUBLE", "REAL":
		return TypeFloat64
	case "DECIMAL", "NUMERIC":
		return TypeDecimal
	case "UUID":
		return TypeUUID
	case "BYTEA":
		return TypeBytes
	case "TEXT", "STRING", "VARCHAR":
		return TypeText
	case "BOOL", "BOOLEAN":
		return TypeBool
	case "TIMESTAMP", "DATETIME":
		return TypeTimestamp
	case "TIMESTAMPTZ":
		return TypeTimestampTZ
	case "DATE":
		return TypeDate
	case "JSON", "JSONB":
		return TypeJSON
	default:
		return TypeUnknown
	}
}

// IsFixedWidth returns true if the type has a fixed byte width.
func (t DataType) IsFixedWidth() bool {
	switch t {
	case TypeInt32, TypeInt64, TypeFloat64, TypeBool, TypeTimestamp, TypeTimestampTZ, TypeDate:
		return true
	default:
		return false
	}
}

// FixedWidth returns the byte width for fixed-width types, 0 otherwise.
func (t DataType) FixedWidth() int {
	switch t {
	case TypeInt32:
		return 4
	case TypeInt64, TypeFloat64, TypeTimestamp, TypeTimestampTZ, TypeDate:
		return 8
	case TypeBool:
		return 1
	default:
		return 0
	}
}

// Value represents a typed value that can be stored in a column.
type Value struct {
	Type      DataType
	IsNull    bool
	Int32     int32
	Int64     int64
	Float64   float64
	Text      string
	Bool      bool
	Timestamp time.Time
	Date      time.Time // DATE type (stores date only)
	JSON      string    // JSON stored as string, validated on insert
}

// NewInt32 creates an INT32 value.
func NewInt32(v int32) Value {
	return Value{Type: TypeInt32, Int32: v}
}

// NewInt64 creates an INT64 value.
func NewInt64(v int64) Value {
	return Value{Type: TypeInt64, Int64: v}
}

// NewFloat64 creates a FLOAT64 value.
func NewFloat64(v float64) Value {
	return Value{Type: TypeFloat64, Float64: v}
}

// NewText creates a TEXT value.
func NewText(v string) Value {
	return Value{Type: TypeText, Text: v}
}

// NewBool creates a BOOL value.
func NewBool(v bool) Value {
	return Value{Type: TypeBool, Bool: v}
}

// NewTimestamp creates a TIMESTAMP value. Timestamps are in UTC.
func NewTimestamp(v time.Time) Value {
	return Value{Type: TypeTimestamp, Timestamp: v.UTC().Round(time.Microsecond)}
}

// NewTimestampTZ creates a TIMESTAMPTZ value: a point in time, shown in UTC.
func NewTimestampTZ(v time.Time) Value {
	return Value{Type: TypeTimestampTZ, Timestamp: v.UTC().Round(time.Microsecond)}
}

// IsTimestamp reports whether a type is a TIMESTAMP, with or without time zone.
func (t DataType) IsTimestamp() bool { return t == TypeTimestamp || t == TypeTimestampTZ }

// NewDate creates a DATE value.
func NewDate(v time.Time) Value {
	return Value{Type: TypeDate, Date: v}
}

// NewJSON creates a JSON value.
func NewJSON(v string) Value {
	return Value{Type: TypeJSON, JSON: v}
}

// Null creates a NULL value of the given type.
func Null(t DataType) Value {
	return Value{Type: t, IsNull: true}
}

// String returns a human-readable representation.
func (v Value) String() string {
	if v.IsNull {
		return "NULL"
	}
	switch v.Type {
	case TypeInt32:
		return strconv.FormatInt(int64(v.Int32), 10)
	case TypeInt64:
		return strconv.FormatInt(v.Int64, 10)
	case TypeFloat64:
		if abs := math.Abs(v.Float64); abs == 0 || abs >= 1e-4 && abs < 1e15 {
			return strconv.FormatFloat(v.Float64, 'f', -1, 64)
		}
		return strconv.FormatFloat(v.Float64, 'e', -1, 64)
	case TypeText, TypeDecimal, TypeUUID:
		return v.Text
	case TypeBytes:
		return `\x` + hex.EncodeToString([]byte(v.Text))
	case TypeBool:
		if v.Bool {
			return "true"
		}
		return "false"
	case TypeTimestamp:
		return v.Timestamp.Format("2006-01-02 15:04:05.999999")
	case TypeTimestampTZ:
		return v.Timestamp.Format("2006-01-02 15:04:05.999999") + "+00"
	case TypeDate:
		return v.Date.Format("2006-01-02")
	case TypeJSON:
		return v.JSON
	default:
		return "?"
	}
}

// number returns the value of any numeric type as a float.
func (v Value) number() (n float64, isInt, ok bool) {
	switch v.Type {
	case TypeInt32, TypeInt64:
		return float64(v.integer()), true, true
	case TypeFloat64, TypeDecimal:
		return v.Float64, false, true
	}
	return 0, false, false
}

func (v Value) integer() int64 {
	if v.Type == TypeInt32 {
		return int64(v.Int32)
	}
	return v.Int64
}

// Compare compares two values. Returns -1 if v < other, 0 if v == other, 1 if v > other.
func (v Value) Compare(other Value) int {
	if v.IsNull && other.IsNull {
		return 0
	}
	if v.IsNull {
		return -1
	}
	if other.IsNull {
		return 1
	}
	if v.Type != other.Type && (!v.Type.IsTimestamp() || !other.Type.IsTimestamp()) {
		a, aIsInt, aOK := v.number()
		b, bIsInt, bOK := other.number()
		if aIsInt && bIsInt { // exactly, not as floats
			return cmp.Compare(v.integer(), other.integer())
		}
		if aOK && bOK && v.Type != TypeFloat64 && other.Type != TypeFloat64 {
			return compareDecimals(v, other)
		}
		if aOK && bOK {
			return cmp.Compare(a, b)
		}
		// Otherwise the order is arbitrary but consistent.
		if v.Type < other.Type {
			return -1
		}
		return 1
	}

	switch v.Type {
	case TypeInt32:
		if v.Int32 < other.Int32 {
			return -1
		} else if v.Int32 > other.Int32 {
			return 1
		}
		return 0
	case TypeInt64:
		if v.Int64 < other.Int64 {
			return -1
		} else if v.Int64 > other.Int64 {
			return 1
		}
		return 0
	case TypeFloat64:
		if v.Float64 < other.Float64 {
			return -1
		} else if v.Float64 > other.Float64 {
			return 1
		}
		return 0
	case TypeDecimal:
		return compareDecimals(v, other)
	case TypeText, TypeUUID, TypeBytes:
		if v.Text < other.Text {
			return -1
		} else if v.Text > other.Text {
			return 1
		}
		return 0
	case TypeBool:
		if v.Bool == other.Bool {
			return 0
		}
		if !v.Bool {
			return -1
		}
		return 1
	case TypeTimestamp, TypeTimestampTZ:
		if v.Timestamp.Before(other.Timestamp) {
			return -1
		} else if v.Timestamp.After(other.Timestamp) {
			return 1
		}
		return 0
	case TypeDate:
		if v.Date.Before(other.Date) {
			return -1
		} else if v.Date.After(other.Date) {
			return 1
		}
		return 0
	case TypeJSON:
		return compareJSON(v.JSON, other.JSON)
	default:
		return 0
	}
}

// Check is a CHECK constraint.
type Check struct {
	Name string
	Expr string // SQL
}

// Column defines a column in a table schema.
type Column struct {
	ID            int
	Name          string
	Type          DataType
	Length        int  // For VARCHAR(n): max length, 0 if unbounded; for NUMERIC, see NumericLength; SmallInt for SMALLINT
	Unique        bool // Column-level UNIQUE constraint
	NotNull       bool
	PrimaryKey    bool
	HasDefault    bool
	DefaultValue  *Value // pointer to allow nil for no default
	AutoIncrement bool
	CheckExpr     string  `json:",omitempty"` // from before CHECK constraints had names; now in Checks
	Checks        []Check `json:",omitempty"` // the table's CHECK constraints, each with one of the columns it uses

	// DefaultExpr is a default that must be evaluated for every row, as SQL. If
	// it is set, DefaultValue is only for rows older than the column.
	DefaultExpr string `json:",omitempty"`

	// LastID is a lower bound for the values an AUTO_INCREMENT column has had;
	// see MVCCTableManager.SaveIDs.
	LastID int64 `json:",omitempty"`

	// Micros tells that a TIMESTAMP is stored in microseconds. Up to version
	// 2.0.0 it was in nanoseconds, which only some years fit in.
	Micros bool `json:",omitempty"`

	// Elem is, for a column of a result that has arrays, the type of their
	// elements. Their own type is TEXT.
	Elem DataType `json:"-"`
	// SystemName is whether a system table has PostgreSQL's type "name" here, and
	// Vector whether it has a list of integers. Both are TEXT too.
	SystemName bool `json:"-"`
	Vector     bool `json:"-"`
}

// ForeignKey represents a foreign key constraint in the catalog.
type ForeignKey struct {
	Name       string   `json:"name"`
	Columns    []string `json:"columns"`
	RefTable   string   `json:"ref_table"`
	RefColumns []string `json:"ref_columns"`

	// OnDelete is what happens to the rows that refer to a deleted one:
	// "CASCADE", "SET NULL" or, if deleting it is an error, "".
	OnDelete string `json:"on_delete,omitempty"`

	// OnUpdate is likewise what happens when the key they refer to changes.
	OnUpdate string `json:"on_update,omitempty"`
}

// Schema represents the structure of a table.
type Schema struct {
	merged []int // see Merge
	hidden map[int]bool

	Columns     []Column
	ForeignKeys []ForeignKey

	names map[string]int // see AddName
}

// AddName makes column i known by another name, such as "table.column". The
// first column to get a name keeps it.
func (s *Schema) AddName(name string, i int) {
	if s.names == nil {
		s.names = make(map[string]int)
	}
	for _, n := range []string{name, strings.ToUpper(name)} {
		if _, taken := s.names[n]; !taken {
			s.names[n] = i
		}
	}
}

// Join returns a schema for the rows of s followed by those of right.
func (s *Schema) Join(right *Schema) *Schema {
	joined := &Schema{Columns: append(slices.Clone(s.Columns), right.Columns...), merged: slices.Clone(s.merged), hidden: maps.Clone(s.hidden)}
	for name, i := range s.names {
		joined.AddName(name, i)
	}
	for name, i := range right.names {
		joined.AddName(name, len(s.Columns)+i)
	}
	return joined
}

// Merge makes two columns that JOIN ... USING joined look like one: keep, which
// the name without a table then means.
func (s *Schema) Merge(name string, keep, hide int) {
	for _, n := range []string{name, strings.ToUpper(name)} {
		if s.names == nil {
			s.names = make(map[string]int)
		}
		s.names[n] = keep
	}
	if i := slices.Index(s.merged, hide); i >= 0 {
		s.merged[i] = keep
	} else if !slices.Contains(s.merged, keep) {
		s.merged = append(s.merged, keep)
	}
	if s.hidden == nil {
		s.hidden = make(map[int]bool)
	}
	s.hidden[hide] = true
}

// All returns the columns that * means.
func (s *Schema) All() []int {
	all := slices.Clone(s.merged)
	for i, col := range s.Columns {
		if !s.hidden[i] && !slices.Contains(s.merged, i) && !strings.HasPrefix(col.Name, "\x00") {
			all = append(all, i)
		}
	}
	return all
}

// NewSchema creates a schema from a slice of columns.
func NewSchema(cols []Column) *Schema {
	// assign IDs if not set
	for i := range cols {
		if cols[i].ID == 0 {
			cols[i].ID = i + 1
		}
	}
	return &Schema{Columns: cols}
}

// ColumnByName finds a column by name (case-insensitive).
func (s *Schema) ColumnByName(name string) (*Column, int) {
	if i, ok := s.names[name]; ok {
		return &s.Columns[i], i
	}
	nameUpper := strings.ToUpper(name)
	if i, ok := s.names[nameUpper]; ok {
		return &s.Columns[i], i
	}
	for i, c := range s.Columns {
		if strings.ToUpper(c.Name) == nameUpper {
			return &s.Columns[i], i
		}
	}
	return nil, -1
}

// Validate checks that values match the schema.
func (s *Schema) Validate(values []Value) error {
	if len(values) != len(s.Columns) {
		return fmt.Errorf("expected %d values, got %d", len(s.Columns), len(values))
	}
	for i, col := range s.Columns {
		v := values[i]
		if v.IsNull && col.NotNull {
			return sqlstate.Errorf(sqlstate.NotNullViolation, "column %q does not allow NULL", col.Name)
		}
		if !v.IsNull && v.Type != col.Type {
			return fmt.Errorf("column %q expects %s, got %s", col.Name, col.Type, v.Type)
		}
	}
	return nil
}
