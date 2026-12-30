package catalog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// Row encoding format:
// [null bitmap (ceil(numCols/8) bytes)] [fixed-width values inline] [var-length: offset+length pairs, then data]
//
// For simplicity in this stage, we use a slightly simpler format:
// [null bitmap] [for each column in order: if fixed, value bytes; if var, 4-byte length + data]

// EncodeRow encodes values according to schema into bytes.
func EncodeRow(schema *Schema, values []Value) ([]byte, error) {
	if err := schema.Validate(values); err != nil {
		return nil, err
	}

	numCols := len(schema.Columns)
	nullBitmapSize := (numCols + 7) / 8
	nullBitmap := make([]byte, nullBitmapSize)

	// Mark nulls in bitmap
	for i, v := range values {
		if v.IsNull {
			nullBitmap[i/8] |= 1 << (i % 8)
		}
	}

	// Estimate size
	size := nullBitmapSize
	for i, col := range schema.Columns {
		if values[i].IsNull {
			continue
		}
		if col.Type.IsFixedWidth() {
			size += col.Type.FixedWidth()
		} else if col.Type == TypeJSON {
			// 4 bytes for length + JSON data
			size += 4 + len(values[i].JSON)
		} else {
			// 4 bytes for length + data
			size += 4 + len(values[i].Text)
		}
	}

	buf := make([]byte, 0, size)
	buf = append(buf, nullBitmap...)

	// Encode each value
	for i, col := range schema.Columns {
		v := values[i]
		if v.IsNull {
			continue
		}
		switch col.Type {
		case TypeInt32:
			b := make([]byte, 4)
			binary.LittleEndian.PutUint32(b, uint32(v.Int32))
			buf = append(buf, b...)
		case TypeInt64:
			b := make([]byte, 8)
			binary.LittleEndian.PutUint64(b, uint64(v.Int64))
			buf = append(buf, b...)
		case TypeBool:
			if v.Bool {
				buf = append(buf, 1)
			} else {
				buf = append(buf, 0)
			}
		case TypeTimestamp, TypeTimestampTZ:
			b := make([]byte, 8)
			n := v.Timestamp.UnixMicro()
			if col.Type == TypeTimestamp && !col.Micros {
				if !InNanos(v.Timestamp) {
					return nil, sqlstate.Errorf("22008", "column %q cannot store the year %d: it was created by an older version", col.Name, v.Timestamp.Year())
				}
				n = v.Timestamp.UnixNano()
			}
			binary.LittleEndian.PutUint64(b, uint64(n))
			buf = append(buf, b...)
		case TypeFloat64:
			buf = binary.LittleEndian.AppendUint64(buf, math.Float64bits(v.Float64))
		case TypeDate:
			buf = binary.LittleEndian.AppendUint64(buf, uint64(v.Date.Unix()))
		case TypeText, TypeDecimal, TypeUUID, TypeBytes:
			lenB := make([]byte, 4)
			binary.LittleEndian.PutUint32(lenB, uint32(len(v.Text)))
			buf = append(buf, lenB...)
			buf = append(buf, []byte(v.Text)...)
		case TypeJSON:
			lenB := make([]byte, 4)
			binary.LittleEndian.PutUint32(lenB, uint32(len(v.JSON)))
			buf = append(buf, lenB...)
			buf = append(buf, []byte(v.JSON)...)
		default:
			return nil, fmt.Errorf("column %q: type %s cannot be stored", col.Name, col.Type)
		}
	}

	return buf, nil
}

// errRowMismatch means that a row does not have the layout it was read with.
var errRowMismatch = errors.New("row does not match its table's columns")

// DecodeRow decodes bytes into values according to schema.
func DecodeRow(schema *Schema, data []byte) ([]Value, error) {
	numCols := len(schema.Columns)

	// Rows written before ALTER TABLE ADD COLUMN have fewer columns. The number
	// is the largest one that accounts for every byte; trying that first means a
	// row with all its columns is always read as such.
	for _, datesLost := range []bool{false, true} {
		for n := numCols; n >= 1; n-- {
			values, ok := decodeColumns(schema, n, data, datesLost)
			if !ok {
				continue
			}
			for i := n; i < numCols; i++ {
				col := schema.Columns[i]
				if col.HasDefault && col.DefaultValue != nil {
					values[i] = *col.DefaultValue
				} else {
					values[i] = Null(col.Type)
				}
			}
			return values, nil
		}
	}
	if numCols == 0 {
		return nil, nil
	}
	return nil, errRowMismatch
}

// decodeColumns decodes a row that has the first n columns of schema. It
// returns false if data is not such a row. Up to version 2.0.0, a DATE was
// marked as present without being written. With datesLost, data is read as one
// of those rows, and its dates as NULL.
func decodeColumns(schema *Schema, n int, data []byte, datesLost bool) ([]Value, bool) {
	bitmapSize := (n + 7) / 8
	if len(data) < bitmapSize {
		return nil, false
	}
	bitmap, rest := data[:bitmapSize], data[bitmapSize:]
	// A null bit past the last column means there are more columns.
	if n%8 != 0 && bitmap[bitmapSize-1]>>(n%8) != 0 {
		return nil, false
	}

	values := make([]Value, len(schema.Columns))
	for i, col := range schema.Columns[:n] {
		if bitmap[i/8]&(1<<(i%8)) != 0 || datesLost && col.Type == TypeDate {
			values[i] = Null(col.Type)
			continue
		}
		size := col.Type.FixedWidth()
		if size == 0 { // variable: a length, then the data
			if len(rest) < 4 {
				return nil, false
			}
			size = int(binary.LittleEndian.Uint32(rest))
			rest = rest[4:]
		}
		if len(rest) < size {
			return nil, false
		}
		field := rest[:size]
		rest = rest[size:]

		switch col.Type {
		case TypeInt32:
			values[i] = NewInt32(int32(binary.LittleEndian.Uint32(field)))
		case TypeInt64:
			values[i] = NewInt64(int64(binary.LittleEndian.Uint64(field)))
		case TypeFloat64:
			values[i] = NewFloat64(math.Float64frombits(binary.LittleEndian.Uint64(field)))
		case TypeBool:
			values[i] = NewBool(field[0] != 0)
		case TypeTimestamp:
			n := int64(binary.LittleEndian.Uint64(field))
			t := time.UnixMicro(n)
			if !col.Micros {
				t = time.Unix(0, n) // not rounded, as indexes hold it like this
			}
			values[i] = Value{Type: TypeTimestamp, Timestamp: t.UTC()}
		case TypeTimestampTZ:
			values[i] = NewTimestampTZ(time.UnixMicro(int64(binary.LittleEndian.Uint64(field))))
		case TypeDate:
			values[i] = NewDate(time.Unix(int64(binary.LittleEndian.Uint64(field)), 0).UTC())
		case TypeText:
			values[i] = NewText(string(field))
		case TypeDecimal:
			values[i] = storedDecimal(string(field))
		case TypeUUID, TypeBytes:
			values[i] = Value{Type: col.Type, Text: string(field)}
		case TypeJSON:
			values[i] = NewJSON(string(field))
		default:
			return nil, false
		}
	}
	return values, len(rest) == 0
}
