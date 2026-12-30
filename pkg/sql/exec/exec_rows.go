package exec

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
)

// deduplicateRows removes duplicate rows from the result set.
func deduplicateRows(rows [][]catalog.Value) [][]catalog.Value {
	if len(rows) <= 1 {
		return rows
	}

	seen := make(map[string]bool)
	result := make([][]catalog.Value, 0, len(rows))

	for _, row := range rows {
		key := rowKey(row)
		if !seen[key] {
			seen[key] = true
			result = append(result, row)
		}
	}

	return result
}

// rowKey returns a string that is the same for two rows if and only if they
// have the same values, for finding groups and duplicates. NULLs are the same.
func rowKey(row []catalog.Value) string {
	var key strings.Builder
	for _, v := range row {
		if v.IsNull {
			key.WriteString("n")
			continue
		}
		text := v.String()
		if v.Type == catalog.TypeFloat64 && v.Float64 == 0 {
			text = "0" // not -0
		}
		if v.Type == catalog.TypeJSON {
			text = catalog.JSONKey(v.JSON)
		}
		if v.Type == catalog.TypeDecimal {
			text = v.Decimal().Normal().String()
		}
		if v.Type.IsTimestamp() {
			text = strconv.FormatInt(v.Timestamp.UnixMicro(), 10)
		}
		// The length keeps ("a", "bc") and ("ab", "c") apart.
		fmt.Fprintf(&key, "%d:%s", len(text), text)
	}
	return key.String()
}
