package pgwire

import (
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/exec"
)

// What is sent in binary must read back as the same value.
func TestBinaryValues(t *testing.T) {
	check := func(text string, dt catalog.DataType) {
		t.Helper()
		v, err := exec.ParseText(text, dt)
		if err != nil {
			t.Fatal(err)
		}
		oid, _, _ := columnType(catalog.Column{Type: dt})
		data, err := encodeValue(v, dt, formatBinary)
		if err != nil {
			t.Fatal(err)
		}
		if back, err := decodeParam(data, oid, formatBinary); err != nil || back.String() != v.String() || back.Type != dt {
			t.Errorf("%s %s came back as %s: %v", dt, v, back, err)
		}
	}
	for _, text := range []string{"0", "0.00", "1", "-1.50", "10000", "9999.9999", "0.0001", "0.00001", "-0.000000000123", "123456789012345678901234567890.1", "100000000", "1e30", "0.10000"} {
		check(text, catalog.TypeDecimal)
	}
	for range 500 {
		check(strconv.Itoa(rand.IntN(1e6))+strings.Repeat("0", rand.IntN(9))+"."+strings.Repeat("0", rand.IntN(9))+strconv.Itoa(rand.IntN(1e6)), catalog.TypeDecimal)
	}
	check("123e4567-e89b-12d3-a456-426614174000", catalog.TypeUUID)
	check(`\x00ff5c`, catalog.TypeBytes)
	check("9999-12-31 23:59:59.999999", catalog.TypeTimestamp)
	check("0001-01-01 00:00:00+00", catalog.TypeTimestampTZ)
	check("0001-01-01", catalog.TypeDate)
}
