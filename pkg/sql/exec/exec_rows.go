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

// deduplicateRowsOn removes duplicates based on specific columns (DISTINCT ON).
// It keeps the first row encountered for each unique combination of the specified columns.
func deduplicateRowsOn(rows [][]catalog.Value, distinctCols []string, outputCols []string) [][]catalog.Value {
	if len(rows) <= 1 || len(distinctCols) == 0 {
		return rows
	}

	// Find indices of DISTINCT ON columns in the output
	colIndices := make([]int, 0, len(distinctCols))
	for _, dc := range distinctCols {
		for i, oc := range outputCols {
			if oc == dc {
				colIndices = append(colIndices, i)
				break
			}
		}
	}

	// If no matching columns found, return all rows
	if len(colIndices) == 0 {
		return rows
	}

	seen := make(map[string]bool)
	result := make([][]catalog.Value, 0, len(rows))

	for _, row := range rows {
		on := make([]catalog.Value, 0, len(colIndices))
		for _, idx := range colIndices {
			if idx < len(row) {
				on = append(on, row[idx])
			}
		}
		key := rowKey(on)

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
		if v.Type == catalog.TypeTimestamp {
			text = strconv.FormatInt(v.Timestamp.UnixNano(), 10)
		}
		// The length keeps ("a", "bc") and ("ab", "c") apart.
		fmt.Fprintf(&key, "%d:%s", len(text), text)
	}
	return key.String()
}
