package exec

import (
	"fmt"
	"slices"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/decimal"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// aggregatorState holds aggregation state for a single aggregate function.
type aggregatorState struct {
	count    int64 // rows counted, or values added
	sum      int64 // of the integers
	sumFloat float64
	isFloat  bool      // whether sumFloat is in use
	exact    decimal.D // sum of the NUMERICs
	isExact  bool
	min, max catalog.Value
	seen     map[string]bool // values so far, for DISTINCT
	all      bool            // of BOOL_AND
	any      bool            // of BOOL_OR
	items    []aggregateItem // of STRING_AGG and ARRAY_AGG
}

// aggregateItem is a value that is kept, and the values of the ORDER BY.
type aggregateItem struct {
	value, separator catalog.Value
	order            []catalog.Value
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
		case catalog.TypeInt32, catalog.TypeInt64:
			n, _ := coerceValueMVCC(val, catalog.TypeInt64)
			sum := a.sum + n.Int64
			if (sum > a.sum) != (n.Int64 > 0) && n.Int64 != 0 {
				return sqlstate.Errorf(sqlstate.NumericOutOfRange, "%s is out of range for BIGINT", fn)
			}
			a.sum = sum
		case catalog.TypeDecimal:
			a.exact = a.exact.Add(val.Decimal())
			a.isExact = true
		case catalog.TypeFloat64:
			a.sumFloat += val.Float64
			a.isFloat = true
		default:
			return sqlstate.Errorf(sqlstate.UndefinedFunction, "%s needs numbers, not %s", fn, val.Type)
		}
	case "BOOL_AND", "EVERY", "BOOL_OR":
		b, err := coerceValueMVCC(val, catalog.TypeBool)
		if err != nil {
			return err
		}
		a.all, a.any = (a.count == 0 || a.all) && b.Bool, a.any || b.Bool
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
	if a.isExact && !a.isFloat && (fn == "SUM" || fn == "AVG") {
		total := a.exact.Add(decimal.FromInt(a.sum))
		if fn == "AVG" {
			total = total.Quo(decimal.FromInt(a.count))
		}
		return catalog.NewDecimal(total)
	}
	total := a.sumFloat + float64(a.sum) + catalog.NewDecimal(a.exact).Float64
	switch fn {
	case "SUM":
		if a.isFloat {
			return catalog.NewFloat64(total)
		}
		return catalog.NewInt64(a.sum)
	case "AVG":
		return catalog.NewFloat64(total / float64(a.count))
	case "BOOL_AND", "EVERY":
		return catalog.NewBool(a.all)
	case "BOOL_OR":
		return catalog.NewBool(a.any)
	case "MIN":
		return a.min
	case "MAX":
		return a.max
	}
	return catalog.Null(catalog.TypeUnknown)
}

// list returns the value of an aggregate function that puts values together.
func (a *aggregatorState) list(agg *aggregate) catalog.Value {
	if len(a.items) == 0 {
		return catalog.Null(catalog.TypeText)
	}
	slices.SortStableFunc(a.items, func(x, y aggregateItem) int {
		for i, desc := range agg.desc {
			c := compareValuesForSort(x.order[i], y.order[i])
			if x.order[i].IsNull != y.order[i].IsNull { // NULL is the largest
				c = 1
				if y.order[i].IsNull {
					c = -1
				}
			}
			if desc {
				c = -c
			}
			if c != 0 {
				return c
			}
		}
		if agg.distinct && len(agg.desc) == 0 {
			return compareValuesForSort(x.value, y.value)
		}
		return 0
	})
	if agg.fn == "ARRAY_AGG" {
		values := make([]catalog.Value, len(a.items))
		for i, item := range a.items {
			values[i] = item.value
		}
		return arrayOf(values)
	}
	var text strings.Builder
	for i, item := range a.items {
		if i > 0 && !item.separator.IsNull {
			text.WriteString(item.separator.String())
		}
		text.WriteString(item.value.String())
	}
	return catalog.NewText(text.String())
}

// addValue is add with DISTINCT: a value that was added before is ignored.
func (a *aggregatorState) addValue(fn string, val catalog.Value, distinct bool) error {
	if !a.isNew(val, distinct) {
		return nil
	}
	return a.add(fn, val)
}

func (a *aggregatorState) isNew(val catalog.Value, distinct bool) bool {
	if distinct {
		key := rowKey([]catalog.Value{val})
		if a.seen[key] {
			return false
		}
		if a.seen == nil {
			a.seen = make(map[string]bool)
		}
		a.seen[key] = true
	}
	return true
}

// groupState holds the state for a single group in GROUP BY.
type groupState struct {
	groupKey    []catalog.Value   // values of GROUP BY columns
	aggregators []aggregatorState // aggregation state per output column
}
