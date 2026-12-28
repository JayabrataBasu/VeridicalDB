package exec

import (
	"fmt"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
)

// aggregatorState holds aggregation state for a single aggregate function.
type aggregatorState struct {
	count    int64 // rows counted, or values added
	sum      int64 // of the integers
	sumFloat float64
	isFloat  bool // whether sumFloat is in use
	min, max catalog.Value
	seen     map[string]bool // values so far, for DISTINCT
}

// add accumulates one value for the aggregate function fn. NULLs are ignored.
func (a *aggregatorState) add(fn string, val catalog.Value) error {
	if val.IsNull {
		return nil
	}
	switch strings.ToUpper(fn) {
	case "COUNT":
	case "SUM", "AVG":
		switch val.Type {
		case catalog.TypeInt32:
			a.sum += int64(val.Int32)
		case catalog.TypeInt64:
			a.sum += val.Int64
		case catalog.TypeFloat64:
			a.sumFloat += val.Float64
			a.isFloat = true
		default:
			return fmt.Errorf("%s needs numbers, not %s", fn, val.Type)
		}
	case "MIN":
		if a.count == 0 || compareValuesForSort(val, a.min) < 0 {
			a.min = val
		}
	case "MAX":
		if a.count == 0 || compareValuesForSort(val, a.max) > 0 {
			a.max = val
		}
	default:
		return fmt.Errorf("unsupported aggregate function: %s", fn)
	}
	a.count++
	return nil
}

// result returns the value of the aggregate function fn. Without any values it
// is NULL, or 0 for COUNT.
func (a *aggregatorState) result(fn string) catalog.Value {
	fn = strings.ToUpper(fn)
	if fn == "COUNT" {
		return catalog.NewInt64(a.count)
	}
	if a.count == 0 {
		switch fn {
		case "SUM":
			return catalog.Null(catalog.TypeInt64)
		case "AVG":
			return catalog.Null(catalog.TypeFloat64)
		}
		return catalog.Null(catalog.TypeUnknown)
	}
	total := a.sumFloat + float64(a.sum)
	switch fn {
	case "SUM":
		if a.isFloat {
			return catalog.NewFloat64(total)
		}
		return catalog.NewInt64(a.sum)
	case "AVG":
		return catalog.NewFloat64(total / float64(a.count))
	case "MIN":
		return a.min
	case "MAX":
		return a.max
	}
	return catalog.Null(catalog.TypeUnknown)
}

// addRow accumulates a row for agg.
func (a *aggregatorState) addRow(agg *ast.AggregateFunc, schema *catalog.Schema, row []catalog.Value) error {
	if agg.Arg == "*" || agg.Arg == "" && strings.EqualFold(agg.Function, "COUNT") {
		a.count++
		return nil
	}
	col, idx := schema.ColumnByName(agg.Arg)
	if col == nil {
		return fmt.Errorf("unknown column: %s", agg.Arg)
	}
	if agg.Distinct && !row[idx].IsNull {
		key := rowKey(row[idx : idx+1])
		if a.seen[key] {
			return nil
		}
		if a.seen == nil {
			a.seen = make(map[string]bool)
		}
		a.seen[key] = true
	}
	return a.add(agg.Function, row[idx])
}

// groupState holds the state for a single group in GROUP BY.
type groupState struct {
	groupKey    []catalog.Value   // values of GROUP BY columns
	aggregators []aggregatorState // aggregation state per output column
}
