package catalog

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/decimal"
)

// Values whose form needs some work: NUMERIC, UUID and BYTEA. All of them are
// kept in Value.Text: a number as it is written, a UUID in lower case with
// hyphens, and bytes as they are.

// NewDecimal creates a NUMERIC value.
func NewDecimal(d decimal.D) Value {
	text := d.String()
	approx, _ := strconv.ParseFloat(text, 64)
	return Value{Type: TypeDecimal, Text: text, Float64: approx}
}

// Decimal returns the value of any number exactly.
func (v Value) Decimal() decimal.D {
	switch v.Type {
	case TypeInt32, TypeInt64:
		return decimal.FromInt(v.integer())
	case TypeFloat64:
		d, _ := decimal.Parse(strconv.FormatFloat(v.Float64, 'g', -1, 64))
		return d
	}
	d, _ := decimal.Parse(v.Text)
	return d
}

func storedDecimal(text string) Value {
	approx, _ := strconv.ParseFloat(text, 64)
	return Value{Type: TypeDecimal, Text: text, Float64: approx}
}

// compareDecimals compares two numbers of which at least one is a NUMERIC and
// none is a FLOAT.
func compareDecimals(a, b Value) int {
	x, _, _ := a.number()
	y, _, _ := b.number()
	switch { // the nearest floats have the same order, unless they are equal
	case x < y:
		return -1
	case x > y:
		return 1
	case a.Type == b.Type && a.Text == b.Text:
		return 0
	}
	return a.Decimal().Cmp(b.Decimal())
}

// NumericLength returns the Length of a column of type NUMERIC(precision, scale).
func NumericLength(precision, scale int) int { return precision<<16 | scale }

// Numeric returns the precision and scale of a column of type NUMERIC(p, s).
func (c Column) Numeric() (precision, scale int) { return c.Length >> 16, c.Length & 0xFFFF }

// TypeSQL returns the type of a column as it is written in CREATE TABLE.
func TypeSQL(t DataType, length int) string {
	switch {
	case length == SmallInt && t == TypeInt32:
		return "SMALLINT"
	case length > 0 && t == TypeText:
		return fmt.Sprintf("VARCHAR(%d)", length)
	case length > 0 && t == TypeDecimal:
		return fmt.Sprintf("NUMERIC(%d,%d)", length>>16, length&0xFFFF)
	}
	return t.String()
}

// ParseUUID reads a UUID in any of the usual forms.
func ParseUUID(text string) (Value, bool) {
	digits := strings.ToLower(strings.TrimSpace(text))
	if strings.HasPrefix(digits, "{") && strings.HasSuffix(digits, "}") {
		digits = digits[1 : len(digits)-1]
	}
	raw, err := hex.DecodeString(strings.ReplaceAll(digits, "-", ""))
	if err != nil || len(raw) != 16 {
		return Value{}, false
	}
	return NewUUID([16]byte(raw)), true
}

// NewUUID creates a UUID value.
func NewUUID(id [16]byte) Value {
	h := hex.EncodeToString(id[:])
	return Value{Type: TypeUUID, Text: strings.Join([]string{h[:8], h[8:12], h[12:16], h[16:20], h[20:]}, "-")}
}

// NewBytes creates a BYTEA value.
func NewBytes(data []byte) Value { return Value{Type: TypeBytes, Text: string(data)} }

// ParseBytes reads the text form of a BYTEA: \x and hexadecimal digits, or text
// in which \\ stands for a backslash and \ooo for the byte with that octal code.
func ParseBytes(text string) (Value, bool) {
	if digits, ok := strings.CutPrefix(text, `\x`); ok {
		data, err := hex.DecodeString(strings.Join(strings.Fields(digits), ""))
		return NewBytes(data), err == nil
	}
	if !strings.Contains(text, `\`) {
		return NewBytes([]byte(text)), true
	}
	var data []byte
	for i := 0; i < len(text); i++ {
		if text[i] != '\\' {
			data = append(data, text[i])
			continue
		}
		if strings.HasPrefix(text[i:], `\\`) {
			data = append(data, '\\')
			i++
			continue
		}
		if i+4 > len(text) {
			return Value{}, false
		}
		code, err := strconv.ParseUint(text[i+1:i+4], 8, 8)
		if err != nil {
			return Value{}, false
		}
		data = append(data, byte(code))
		i += 3
	}
	return NewBytes(data), true
}

// JSONKey returns a text that is the same for all JSON texts with one meaning,
// however they are written: whatever the order of keys, spaces or trailing zeros.
func JSONKey(text string) string {
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber()
	var v any
	if err := decoder.Decode(&v); err != nil {
		return text
	}
	var normal func(v any) any
	normal = func(v any) any {
		switch x := v.(type) {
		case json.Number:
			if d, ok := decimal.Parse(x.String()); ok {
				return json.Number(d.Normal().String())
			}
		case []any:
			for i := range x {
				x[i] = normal(x[i])
			}
		case map[string]any: // which are written in the order of their keys
			for k := range x {
				x[k] = normal(x[k])
			}
		}
		return v
	}
	key, err := json.Marshal(normal(v))
	if err != nil {
		return text
	}
	return string(key)
}

func compareJSON(a, b string) int {
	if a == b {
		return 0
	}
	x, xErr := decimal.Parse(a)
	y, yErr := decimal.Parse(b)
	if xErr && yErr {
		return x.Cmp(y)
	}
	return strings.Compare(JSONKey(a), JSONKey(b))
}

type plainValue Value

// MarshalJSON keeps bytes that are not valid text, such as in the default of a
// column.
func (v Value) MarshalJSON() ([]byte, error) {
	if v.Type == TypeBytes {
		v.Text = hex.EncodeToString([]byte(v.Text))
	}
	return json.Marshal(plainValue(v))
}

func (v *Value) UnmarshalJSON(data []byte) error {
	if err := json.Unmarshal(data, (*plainValue)(v)); err != nil {
		return err
	}
	if v.Type == TypeBytes {
		raw, err := hex.DecodeString(v.Text)
		v.Text = string(raw)
		return err
	}
	return nil
}

// Times that fit in 64 bits as nanoseconds since 1970.
var (
	minNanos = time.Unix(0, -1<<63)
	maxNanos = time.Unix(0, 1<<63-1)
)

// InNanos reports whether a time can be given as nanoseconds since 1970, which
// is so for the years from 1678 to 2261.
func InNanos(t time.Time) bool { return !t.Before(minNanos) && !t.After(maxNanos) }

// SmallInt is the Length of an INT column that is a SMALLINT: it is stored the
// same, but holds only what fits in two bytes. Columns made by versions that did
// not check this have 0, and are INT.
const SmallInt = 2
