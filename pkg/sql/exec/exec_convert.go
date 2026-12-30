package exec

import (
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/decimal"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// Conversion between data types.

func cannotRead(text string, as catalog.DataType) error {
	code := sqlstate.InvalidTextRepresentation
	if as == catalog.TypeDate || as.IsTimestamp() {
		code = sqlstate.InvalidDatetime
	}
	return sqlstate.Errorf(code, "invalid value for type %s: %q", as, text)
}

func outOfRange(v catalog.Value, t catalog.DataType) error {
	return sqlstate.Errorf(sqlstate.NumericOutOfRange, "value %v is out of range for type %s", v, t)
}

// ParseText reads a value of type t from its text form.
func ParseText(text string, t catalog.DataType) (catalog.Value, error) {
	if t == catalog.TypeText || t == catalog.TypeUnknown {
		return catalog.NewText(text), nil
	}
	trimmed := strings.TrimSpace(text)
	switch t {
	case catalog.TypeInt32, catalog.TypeInt64:
		n, err := strconv.ParseInt(trimmed, 10, 64)
		if err != nil {
			if err.(*strconv.NumError).Err == strconv.ErrRange {
				return catalog.Value{}, outOfRange(catalog.NewText(trimmed), t)
			}
			return catalog.Value{}, cannotRead(text, t)
		}
		return coerceValueMVCC(catalog.NewInt64(n), t)
	case catalog.TypeFloat64:
		n, err := strconv.ParseFloat(trimmed, 64)
		if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
			return catalog.Value{}, cannotRead(text, t)
		}
		return catalog.NewFloat64(n), nil
	case catalog.TypeDecimal:
		if d, ok := decimal.Parse(trimmed); ok {
			return catalog.NewDecimal(d), nil
		}
	case catalog.TypeUUID:
		if v, ok := catalog.ParseUUID(text); ok {
			return v, nil
		}
	case catalog.TypeBytes:
		if v, ok := catalog.ParseBytes(text); ok {
			return v, nil
		}
	case catalog.TypeBool:
		switch strings.ToLower(trimmed) {
		case "t", "true", "1", "y", "yes", "on":
			return catalog.NewBool(true), nil
		case "f", "false", "0", "n", "no", "off":
			return catalog.NewBool(false), nil
		}
	case catalog.TypeDate, catalog.TypeTimestamp, catalog.TypeTimestampTZ:
		if ts, ok := parseTime(trimmed); ok {
			if t != catalog.TypeTimestampTZ { // as it is written, whatever the offset
				_, offset := ts.Zone()
				ts = ts.Add(time.Duration(offset) * time.Second)
			}
			return coerceValueMVCC(catalog.NewTimestamp(ts), t)
		}
	case catalog.TypeJSON:
		if isValidJSON(text) {
			return catalog.NewJSON(text), nil
		}
		return catalog.Value{}, sqlstate.Errorf(sqlstate.InvalidTextRepresentation, "invalid JSON: %.100q", text)
	default:
		return catalog.Value{}, sqlstate.Errorf(sqlstate.DatatypeMismatch, "cannot convert %s to %s", catalog.TypeText, t)
	}
	return catalog.Value{}, cannotRead(text, t)
}

// parseTime reads a date with an optional time and an optional offset from UTC.
func parseTime(text string) (time.Time, bool) {
	for _, day := range []string{"2006-01-02", "2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02 15:04", "2006-01-02T15:04"} {
		for _, zone := range []string{"", "Z07:00", "-07", " UTC", " -0700 MST", " -07:00"} {
			if t, err := time.Parse(day+zone, text); err == nil {
				return t, true
			}
		}
	}
	return time.Time{}, false
}

// coerceValueMVCC converts a value to the type of the column it is stored in or
// compared with.
func coerceValueMVCC(v catalog.Value, t catalog.DataType) (catalog.Value, error) {
	switch {
	case v.IsNull:
		return catalog.Null(t), nil
	case v.Type == t || t == catalog.TypeUnknown:
		return v, nil
	case v.Type == catalog.TypeText:
		return ParseText(v.Text, t)
	}
	switch t {
	case catalog.TypeText:
		return catalog.NewText(v.String()), nil
	case catalog.TypeInt64:
		if v.Type == catalog.TypeInt32 {
			return catalog.NewInt64(int64(v.Int32)), nil
		}
	case catalog.TypeInt32:
		if v.Type == catalog.TypeInt64 {
			if v.Int64 < math.MinInt32 || v.Int64 > math.MaxInt32 {
				return catalog.Value{}, outOfRange(v, t)
			}
			return catalog.NewInt32(int32(v.Int64)), nil
		}
	case catalog.TypeDecimal:
		if _, ok := toNumeric(v); ok {
			return catalog.NewDecimal(v.Decimal()), nil
		}
	case catalog.TypeFloat64:
		if n, ok := toNumeric(v); ok {
			return catalog.NewFloat64(n), nil
		}
	case catalog.TypeDate:
		if v.Type.IsTimestamp() {
			y, m, d := v.Timestamp.Date()
			return catalog.NewDate(time.Date(y, m, d, 0, 0, 0, 0, time.UTC)), nil
		}
	case catalog.TypeTimestamp:
		if v.Type == catalog.TypeDate {
			return catalog.NewTimestamp(v.Date), nil
		}
		if v.Type == catalog.TypeTimestampTZ {
			return catalog.NewTimestamp(v.Timestamp), nil
		}
	case catalog.TypeTimestampTZ:
		if v.Type == catalog.TypeDate {
			return catalog.NewTimestampTZ(v.Date), nil
		}
		if v.Type == catalog.TypeTimestamp {
			return catalog.NewTimestampTZ(v.Timestamp), nil
		}
	}
	// A decimal that is a whole number is one.
	if v.Type == catalog.TypeDecimal && isInteger(t) {
		if n, ok := v.Decimal().Int64(); ok {
			return coerceValueMVCC(catalog.NewInt64(n), t)
		}
	}
	if v.Type == catalog.TypeFloat64 && isInteger(t) && v.Float64 == math.Trunc(v.Float64) {
		return castValue(v, t, 0)
	}
	return catalog.Value{}, sqlstate.Errorf(sqlstate.DatatypeMismatch, "cannot convert %s to %s without a CAST", v.Type, t)
}

func isInteger(t catalog.DataType) bool {
	return t == catalog.TypeInt32 || t == catalog.TypeInt64
}

// fit rounds a NUMERIC to the scale of its type, and checks that it does not
// have more digits than allowed. The type's precision and scale are in length.
func fit(v catalog.Value, t catalog.DataType, length int) (catalog.Value, error) {
	if t == catalog.TypeInt32 && length == catalog.SmallInt && !v.IsNull && int32(int16(v.Int32)) != v.Int32 {
		return v, sqlstate.Errorf(sqlstate.NumericOutOfRange, "value %s is out of range for type SMALLINT", v)
	}
	if v.IsNull || t != catalog.TypeDecimal || length == 0 {
		return v, nil
	}
	precision, scale := length>>16, length&0xFFFF
	d := v.Decimal().Round(scale)
	if d.WholeDigits() > precision-scale {
		return v, sqlstate.Errorf(sqlstate.NumericOutOfRange, "numeric field overflow: %s has more than %d digits before the point", v, precision-scale)
	}
	return catalog.NewDecimal(d), nil
}

// castValue converts a value as CAST does, which allows more than storing one
// in a column. Text is cut to length characters, if that is not 0.
func castValue(v catalog.Value, t catalog.DataType, length int) (catalog.Value, error) {
	switch {
	case v.IsNull:
	case v.Type == catalog.TypeDecimal && isInteger(t):
		n, ok := v.Decimal().Round(0).Int64()
		if !ok {
			return catalog.Value{}, outOfRange(v, t)
		}
		v = catalog.NewInt64(n)
	case v.Type == catalog.TypeFloat64 && isInteger(t):
		n := math.RoundToEven(v.Float64)
		if !(n >= math.MinInt64 && n < math.MaxInt64) {
			return catalog.Value{}, outOfRange(v, t)
		}
		v = catalog.NewInt64(int64(n))
	case v.Type == catalog.TypeBool && isInteger(t):
		n := int64(0)
		if v.Bool {
			n = 1
		}
		v = catalog.NewInt64(n)
	case isInteger(v.Type) && t == catalog.TypeBool:
		n, _ := toNumeric(v)
		return catalog.NewBool(n != 0), nil
	}
	result, err := coerceValueMVCC(v, t)
	if err == nil && t == catalog.TypeText && length > 0 && utf8.RuneCountInString(result.Text) > length {
		result = catalog.NewText(string([]rune(result.Text)[:length]))
	}
	if err == nil {
		result, err = fit(result, t, length)
	}
	if err != nil && sqlstate.Of(err) == sqlstate.DatatypeMismatch {
		return result, sqlstate.Errorf(sqlstate.DatatypeMismatch, "cannot cast %s to %s", v.Type, t)
	}
	return result, err
}

// Convert returns a value as another type, as it would be stored in a column of
// that type. Any value can be converted to text.
func Convert(v catalog.Value, t catalog.DataType) (catalog.Value, error) {
	if t == catalog.TypeText && !v.IsNull {
		return catalog.NewText(v.String()), nil
	}
	return coerceValueMVCC(v, t)
}
