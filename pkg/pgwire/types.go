package pgwire

import (
	"encoding/binary"
	"encoding/hex"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/decimal"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/exec"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// Values on the wire: each has a type, known by its OID, and a text or a binary
// format.

const (
	formatText   = 0
	formatBinary = 1
)

// columnType returns the OID, size and modifier of a column's type.
func columnType(col catalog.Column) (oid int32, size int16, modifier int32) {
	if col.Elem != catalog.TypeUnknown {
		elem, _, _ := columnType(catalog.Column{Type: col.Elem})
		if col.SystemName {
			elem = OIDName
		}
		return arrayOIDs[elem], -1, -1
	}
	switch col.Type {
	case catalog.TypeInt32:
		return OIDInt4, 4, -1
	case catalog.TypeInt64:
		return OIDInt8, 8, -1
	case catalog.TypeFloat64:
		return OIDFloat8, 8, -1
	case catalog.TypeBool:
		return OIDBool, 1, -1
	case catalog.TypeDate:
		return OIDDate, 4, -1
	case catalog.TypeTimestamp:
		return OIDTimestamp, 8, -1
	case catalog.TypeTimestampTZ:
		return OIDTimestamptz, 8, -1
	case catalog.TypeJSON:
		return OIDJSONB, -1, -1
	case catalog.TypeUUID:
		return OIDUUID, 16, -1
	case catalog.TypeBytes:
		return OIDBytea, -1, -1
	case catalog.TypeDecimal:
		if col.Length > 0 {
			return OIDNumeric, -1, int32(col.Length) + 4
		}
		return OIDNumeric, -1, -1
	}
	if col.Length > 0 {
		return OIDVarchar, -1, int32(col.Length) + 4
	}
	return OIDText, -1, -1
}

// arrayOIDs gives the OID of an array by that of its elements.
var arrayOIDs = map[int32]int32{
	OIDBool: 1000, OIDInt2: 1005, OIDInt4: 1007, OIDInt8: 1016, OIDFloat4: 1021, OIDFloat8: 1022, OIDText: 1009, OIDVarchar: 1015,
	OIDBpchar: 1014, OIDName: 1003, OIDTimestamp: 1115, OIDTimestamptz: 1185, OIDDate: 1182, OIDNumeric: 1231, OIDUUID: 2951, OIDJSON: 199, OIDJSONB: 3807, OIDBytea: 1001,
}

// elementOID returns the OID of the elements of an array type, or 0.
func elementOID(array int32) int32 {
	for elem, oid := range arrayOIDs {
		if oid == array {
			return elem
		}
	}
	return 0
}

// paramOID returns the OID of a parameter's type.
func paramOID(p exec.ParamType) int32 {
	oid, _, _ := columnType(catalog.Column{Type: p.Type})
	if p.Array {
		return arrayOIDs[oid]
	}
	return oid
}

// dataType returns the type that values with an OID have here, or TypeUnknown.
func dataType(oid int32) catalog.DataType {
	switch oid {
	case OIDBool:
		return catalog.TypeBool
	case OIDInt2, OIDInt4:
		return catalog.TypeInt32
	case OIDInt8, OIDOid:
		return catalog.TypeInt64
	case OIDFloat4, OIDFloat8:
		return catalog.TypeFloat64
	case OIDNumeric:
		return catalog.TypeDecimal
	case OIDUUID:
		return catalog.TypeUUID
	case OIDBytea:
		return catalog.TypeBytes
	case OIDDate:
		return catalog.TypeDate
	case OIDTimestamp:
		return catalog.TypeTimestamp
	case OIDTimestamptz:
		return catalog.TypeTimestampTZ
	case OIDJSON, OIDJSONB:
		return catalog.TypeJSON
	case OIDText, OIDVarchar, OIDBpchar, OIDName:
		return catalog.TypeText
	}
	return catalog.TypeUnknown
}

var epoch = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

// Days and microseconds since epoch that are in the years 1 to 9999.
const (
	minDay, maxDay = -730119, 2921939
	dayMicros      = 24 * 60 * 60 * 1_000_000
)

func badBinary(oid int32) error {
	return sqlstate.Errorf("22P03", "invalid binary value for a parameter of type %d", oid)
}

// decodeParam reads the value of a parameter, which is not NULL.
func decodeParam(data []byte, oid int32, format int16) (catalog.Value, error) {
	if format == formatText {
		return exec.ParseText(string(data), dataType(oid))
	}
	be := binary.BigEndian
	size := map[int32]int{OIDBool: 1, OIDInt2: 2, OIDInt4: 4, OIDOid: 4, OIDFloat4: 4, OIDDate: 4, OIDInt8: 8, OIDFloat8: 8,
		OIDTimestamp: 8, OIDTimestamptz: 8, OIDUUID: 16}[oid]
	if size > 0 && len(data) != size {
		return catalog.Value{}, badBinary(oid)
	}
	switch oid {
	case OIDBool:
		return catalog.NewBool(data[0] != 0), nil
	case OIDInt2:
		return catalog.NewInt32(int32(int16(be.Uint16(data)))), nil
	case OIDInt4:
		return catalog.NewInt32(int32(be.Uint32(data))), nil
	case OIDOid:
		return catalog.NewInt64(int64(be.Uint32(data))), nil
	case OIDInt8:
		return catalog.NewInt64(int64(be.Uint64(data))), nil
	case OIDFloat4, OIDFloat8:
		var x float64
		if oid == OIDFloat4 {
			x = float64(math.Float32frombits(be.Uint32(data)))
		} else {
			x = math.Float64frombits(be.Uint64(data))
		}
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return catalog.Value{}, sqlstate.Errorf(sqlstate.FeatureNotSupported, "NaN and infinity are not supported")
		}
		return catalog.NewFloat64(x), nil
	case OIDNumeric:
		text, scale, ok := decodeNumeric(data)
		if !ok {
			return catalog.Value{}, badBinary(oid)
		}
		v, err := exec.ParseText(text, catalog.TypeDecimal)
		if err != nil {
			return v, err
		}
		return catalog.NewDecimal(v.Decimal().Round(scale)), nil
	case OIDDate:
		days := int32(be.Uint32(data))
		if days < minDay || days > maxDay {
			return catalog.Value{}, sqlstate.Errorf("22008", "date is out of range")
		}
		return catalog.NewDate(epoch.AddDate(0, 0, int(days))), nil
	case OIDTimestamp, OIDTimestamptz:
		micros := int64(be.Uint64(data))
		if micros < minDay*dayMicros || micros >= (maxDay+1)*dayMicros {
			return catalog.Value{}, sqlstate.Errorf("22008", "timestamp is out of range")
		}
		return exec.Convert(catalog.NewTimestamp(time.UnixMicro(epoch.UnixMicro()+micros)), dataType(oid))
	case OIDUUID:
		return catalog.NewUUID([16]byte(data)), nil
	case OIDBytea:
		return catalog.NewBytes(data), nil
	case OIDJSONB:
		if len(data) == 0 || data[0] != 1 {
			return catalog.Value{}, badBinary(oid)
		}
		return exec.ParseText(string(data[1:]), catalog.TypeJSON)
	case OIDJSON, OIDText, OIDVarchar, OIDBpchar, OIDName, OIDUnknown, oidUnknownType:
		return exec.ParseText(string(data), dataType(oid))
	}
	if elem := elementOID(oid); elem != 0 {
		return decodeArray(data, oid, elem)
	}
	return catalog.Value{}, sqlstate.Errorf(sqlstate.FeatureNotSupported, "parameters of type %d are not supported", oid)
}

// decodeNumeric returns the text of a NUMERIC: a count of base-10000 digits, the
// weight of the first one, the sign and the number of decimals, then the digits.
func decodeNumeric(data []byte) (text string, scale int, ok bool) {
	if len(data) < 8 {
		return "", 0, false
	}
	n, weight, sign := int(ReadInt16(data)), int(ReadInt16(data[2:])), uint16(ReadInt16(data[4:]))
	if n < 0 || len(data) != 8+2*n || sign != 0 && sign != 0x4000 {
		return "", 0, false // NaN, too
	}
	var b strings.Builder
	if sign != 0 {
		b.WriteByte('-')
	}
	b.WriteByte('0')
	for i := range n {
		digit := int(ReadInt16(data[8+2*i:]))
		if digit < 0 || digit > 9999 {
			return "", 0, false
		}
		text := strconv.Itoa(digit)
		b.WriteString(strings.Repeat("0", 4-len(text)) + text)
	}
	// All digits were written as one integer; the exponent puts the point back.
	return b.String() + "e" + strconv.Itoa(4*(weight-n+1)), int(ReadInt16(data[6:])), true
}

// encodeNumeric is the reverse.
func encodeNumeric(d decimal.D) []byte {
	whole, fraction, _ := strings.Cut(strings.TrimPrefix(d.String(), "-"), ".")
	whole = strings.Repeat("0", (4-len(whole)%4)%4) + whole
	weight := len(whole)/4 - 1
	digits := whole + fraction
	digits += strings.Repeat("0", (4-len(digits)%4)%4)
	for strings.HasPrefix(digits, "0000") {
		digits = digits[4:]
		weight--
	}
	for strings.HasSuffix(digits, "0000") && len(digits)%4 == 0 {
		digits = digits[:len(digits)-4]
	}
	sign := uint16(0)
	if d.Sign() < 0 {
		sign = 0x4000
	}
	if digits == "" {
		weight = 0
	}
	be := binary.BigEndian
	data := be.AppendUint16(nil, uint16(len(digits)/4))
	data = be.AppendUint16(data, uint16(int16(weight)))
	data = be.AppendUint16(data, sign)
	data = be.AppendUint16(data, uint16(d.Scale()))
	for ; digits != ""; digits = digits[4:] {
		n, _ := strconv.Atoi(digits[:4])
		data = be.AppendUint16(data, uint16(n))
	}
	return data
}

// decodeArray returns an array of one dimension in its text form.
func decodeArray(data []byte, oid, elem int32) (catalog.Value, error) {
	bad := badBinary(oid)
	if len(data) < 12 {
		return catalog.Value{}, bad
	}
	if ReadInt32(data) == 0 {
		return catalog.NewText("{}"), nil
	}
	if ReadInt32(data) != 1 || len(data) < 20 {
		return catalog.Value{}, sqlstate.Errorf(sqlstate.FeatureNotSupported, "only arrays of one dimension are supported")
	}
	elem = ReadInt32(data[8:])
	n := int(ReadInt32(data[12:]))
	data = data[20:]
	if n < 0 || n > len(data)/4 {
		return catalog.Value{}, bad
	}
	quote := strings.NewReplacer(`\`, `\\`, `"`, `\"`)
	items := make([]string, n)
	for i := range items {
		if len(data) < 4 {
			return catalog.Value{}, bad
		}
		size := int(ReadInt32(data))
		data = data[4:]
		if size == -1 {
			items[i] = "NULL"
			continue
		}
		if size < 0 || size > len(data) {
			return catalog.Value{}, bad
		}
		v, err := decodeParam(data[:size], elem, formatBinary)
		if err != nil {
			return v, err
		}
		items[i] = `"` + quote.Replace(v.String()) + `"`
		data = data[size:]
	}
	return catalog.NewText("{" + strings.Join(items, ",") + "}"), nil
}

// encodeArray is the reverse of decodeArray.
func encodeArray(v catalog.Value, elem catalog.DataType, format int16) ([]byte, error) {
	items, err := exec.ParseArray(v.String(), elem)
	if err != nil {
		return nil, err
	}
	if format == formatText {
		return []byte(exec.FormatArray(items)), nil
	}
	oid, _, _ := columnType(catalog.Column{Type: elem})
	be := binary.BigEndian
	var body []byte
	hasNull := uint32(0)
	for _, item := range items {
		if item.IsNull {
			hasNull = 1
			body = be.AppendUint32(body, math.MaxUint32)
			continue
		}
		data, err := encodeValue(item, elem, format)
		if err != nil {
			return nil, err
		}
		body = append(be.AppendUint32(body, uint32(len(data))), data...)
	}
	dimensions := uint32(1)
	if len(items) == 0 {
		dimensions = 0
	}
	data := be.AppendUint32(nil, dimensions)
	data = be.AppendUint32(data, hasNull)
	data = be.AppendUint32(data, uint32(oid))
	if dimensions > 0 {
		data = be.AppendUint32(data, uint32(len(items)))
		data = be.AppendUint32(data, 1) // the first index
	}
	return append(data, body...), nil
}

// encodeValue returns a value of a column as it is sent. It is not NULL.
func encodeValue(v catalog.Value, col catalog.DataType, format int16) ([]byte, error) {
	if v.Type != col {
		converted, err := exec.Convert(v, col)
		if err != nil {
			return nil, sqlstate.Errorf(sqlstate.DatatypeMismatch, "a column described as %s has a value of type %s", col, v.Type)
		}
		v = converted
	}
	if format == formatText {
		if v.Type == catalog.TypeBool {
			return []byte(v.String()[:1]), nil // t or f
		}
		return []byte(v.String()), nil
	}
	be := binary.BigEndian
	switch v.Type {
	case catalog.TypeBool:
		if v.Bool {
			return []byte{1}, nil
		}
		return []byte{0}, nil
	case catalog.TypeInt32:
		return be.AppendUint32(nil, uint32(v.Int32)), nil
	case catalog.TypeInt64:
		return be.AppendUint64(nil, uint64(v.Int64)), nil
	case catalog.TypeFloat64:
		return be.AppendUint64(nil, math.Float64bits(v.Float64)), nil
	case catalog.TypeDate:
		y, m, d := v.Date.Date()
		days := (time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Unix() - epoch.Unix()) / (24 * 60 * 60)
		return be.AppendUint32(nil, uint32(int32(days))), nil
	case catalog.TypeTimestamp, catalog.TypeTimestampTZ:
		return be.AppendUint64(nil, uint64(v.Timestamp.UnixMicro()-epoch.UnixMicro())), nil
	case catalog.TypeJSON:
		return append([]byte{1}, v.JSON...), nil
	case catalog.TypeDecimal:
		return encodeNumeric(v.Decimal()), nil
	case catalog.TypeBytes:
		return []byte(v.Text), nil
	case catalog.TypeUUID:
		return hex.DecodeString(strings.ReplaceAll(v.Text, "-", ""))
	}
	return []byte(v.String()), nil
}
