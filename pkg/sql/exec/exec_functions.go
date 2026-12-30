package exec

import (
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	mrand "math/rand/v2"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // for machines without it
	"unicode/utf8"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/decimal"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// sqlFunction is a function whose result depends only on its arguments.
type sqlFunction struct {
	min, max int  // number of arguments; max is -1 for any
	nulls    bool // whether it is called if an argument is NULL, or the result is NULL
	result   catalog.DataType
	call     func(args []catalog.Value) (catalog.Value, error)
}

func badArgument(format string, args ...any) error {
	return sqlstate.Errorf("22023", format, args...)
}

func intArgument(v catalog.Value) (int64, error) {
	v, err := coerceValueMVCC(v, catalog.TypeInt64)
	return v.Int64, err
}

func timeArgument(v catalog.Value) (time.Time, error) {
	v, err := coerceValueMVCC(v, catalog.TypeTimestamp)
	return v.Timestamp, err
}

// text makes a function of the text of its only argument.
func textFunction(fn func(string) string) sqlFunction {
	return sqlFunction{1, 1, false, catalog.TypeText, func(args []catalog.Value) (catalog.Value, error) {
		return catalog.NewText(fn(args[0].String())), nil
	}}
}

func lengthFunction(fn func(string) int) sqlFunction {
	return sqlFunction{1, 1, false, catalog.TypeInt64, func(args []catalog.Value) (catalog.Value, error) {
		if args[0].Type == catalog.TypeBytes {
			return catalog.NewInt64(int64(len(args[0].Text))), nil
		}
		if args[0].Type != catalog.TypeText && args[0].Type != catalog.TypeJSON {
			return catalog.Value{}, sqlstate.Errorf(sqlstate.UndefinedFunction, "LENGTH requires a text argument, not %s", args[0].Type)
		}
		return catalog.NewInt64(int64(fn(args[0].String()))), nil
	}}
}

// trimFunction makes a function that removes characters, by default spaces, from
// the ends of a text.
func trimFunction(trim func(s, cutset string) string) sqlFunction {
	return sqlFunction{1, 2, false, catalog.TypeText, func(args []catalog.Value) (catalog.Value, error) {
		cutset := " \t\n\r"
		if len(args) == 2 {
			cutset = args[1].String()
		}
		return catalog.NewText(trim(args[0].String(), cutset)), nil
	}}
}

func datePart(part string) sqlFunction {
	return sqlFunction{1, 1, false, catalog.TypeInt32, func(args []catalog.Value) (catalog.Value, error) {
		return extract(part, args[0])
	}}
}

func extract(part string, of catalog.Value) (catalog.Value, error) {
	t, err := timeArgument(of)
	if err != nil {
		return catalog.Value{}, err
	}
	n := 0
	switch strings.ToUpper(part) {
	case "YEAR":
		n = t.Year()
	case "QUARTER":
		n = (int(t.Month()) + 2) / 3
	case "MONTH":
		n = int(t.Month())
	case "WEEK":
		_, n = t.ISOWeek()
	case "DAY":
		n = t.Day()
	case "DOW":
		n = int(t.Weekday())
	case "ISODOW":
		n = (int(t.Weekday())+6)%7 + 1
	case "DOY":
		n = t.YearDay()
	case "HOUR":
		n = t.Hour()
	case "MINUTE":
		n = t.Minute()
	case "SECOND":
		n = t.Second()
	case "EPOCH":
		return catalog.NewInt64(t.Unix()), nil
	default:
		return catalog.Value{}, badArgument("EXTRACT unknown part: %s", part)
	}
	return catalog.NewInt32(int32(n)), nil
}

func dateAdd(sign int) sqlFunction {
	return sqlFunction{3, 3, false, catalog.TypeTimestamp, func(args []catalog.Value) (catalog.Value, error) {
		t, err := timeArgument(args[0])
		if err != nil {
			return catalog.Value{}, err
		}
		n, err := intArgument(args[1])
		if err != nil {
			return catalog.Value{}, err
		}
		if n > 1e11 || n < -1e11 {
			return catalog.Value{}, sqlstate.Errorf("22008", "interval %d is out of range", n)
		}
		by := sign * int(n)
		switch unit := strings.TrimSuffix(strings.ToUpper(args[2].String()), "S"); unit {
		case "YEAR":
			t = t.AddDate(by, 0, 0)
		case "MONTH":
			t = t.AddDate(0, by, 0)
		case "WEEK":
			t = t.AddDate(0, 0, 7*by)
		case "DAY":
			t = t.AddDate(0, 0, by)
		case "HOUR", "MINUTE", "SECOND":
			seconds := map[string]int64{"HOUR": 3600, "MINUTE": 60, "SECOND": 1}[unit]
			t = time.Unix(t.Unix()+int64(by)*seconds, int64(t.Nanosecond())).UTC()
		default:
			return catalog.Value{}, badArgument("unknown interval unit: %s", args[2].String())
		}
		if y := t.Year(); y < 1 || y > 9999 {
			return catalog.Value{}, sqlstate.Errorf("22008", "timestamp is out of range")
		}
		if args[0].Type == catalog.TypeTimestampTZ {
			return catalog.NewTimestampTZ(t), nil
		}
		return catalog.NewTimestamp(t), nil
	}}
}

func dateTrunc(args []catalog.Value) (catalog.Value, error) {
	if len(args) == 3 { // as in a time zone
		local, err := timeZone([]catalog.Value{args[2], args[1]})
		if err == nil {
			local, err = dateTrunc([]catalog.Value{args[0], local})
		}
		if err != nil {
			return catalog.Value{}, err
		}
		return timeZone([]catalog.Value{args[2], local})
	}
	result := catalog.NewTimestamp
	if args[1].Type == catalog.TypeTimestampTZ {
		result = catalog.NewTimestampTZ
	}
	t, err := timeArgument(args[1])
	if err != nil {
		return catalog.Value{}, err
	}
	y, m, d := t.Date()
	switch part := strings.ToUpper(args[0].String()); part {
	case "YEAR":
		m, d = 1, 1
	case "QUARTER":
		m, d = (m-1)/3*3+1, 1
	case "MONTH":
		d = 1
	case "WEEK":
		d -= (int(t.Weekday()) + 6) % 7
	case "DAY":
	case "HOUR":
		return result(t.Truncate(time.Hour)), nil
	case "MINUTE":
		return result(t.Truncate(time.Minute)), nil
	case "SECOND":
		return result(t.Truncate(time.Second)), nil
	default:
		return catalog.Value{}, badArgument("DATE_TRUNC unknown part: %s", part)
	}
	return result(time.Date(y, m, d, 0, 0, 0, 0, time.UTC)), nil
}

// extreme makes GREATEST or LEAST: NULLs are ignored.
func extreme(op token.TokenType) sqlFunction {
	return sqlFunction{1, -1, true, catalog.TypeUnknown, func(args []catalog.Value) (catalog.Value, error) {
		best := args[0]
		for _, v := range args[1:] {
			if best.IsNull {
				best = v
			} else if better, err := compareValues(v, best, op); err != nil {
				return v, err
			} else if better {
				best = v
			}
		}
		return best, nil
	}}
}

// numeric makes a function of one number; onInt is used for integers.
func numeric(name string, onInt func(int64) (int64, bool), onFloat func(float64) float64) sqlFunction {
	return sqlFunction{1, 1, false, catalog.TypeUnknown, func(args []catalog.Value) (catalog.Value, error) {
		x, ok := toNumeric(args[0])
		if !ok {
			return catalog.Value{}, sqlstate.Errorf(sqlstate.UndefinedFunction, "%s requires a numeric argument", name)
		}
		if isInteger(args[0].Type) {
			n, _ := intArgument(args[0])
			n, ok := onInt(n)
			if !ok {
				return catalog.Value{}, sqlstate.Errorf(sqlstate.NumericOutOfRange, "%s: argument %v is out of range", name, args[0])
			}
			return coerceValueMVCC(catalog.NewInt64(n), args[0].Type)
		}
		if exact := onDecimal[name]; exact != nil && args[0].Type == catalog.TypeDecimal {
			return catalog.NewDecimal(exact(args[0].Decimal())), nil
		}
		return floatResult(name, onFloat(x))
	}}
}

// onDecimal has the functions of one number whose result is exact.
var onDecimal = map[string]func(decimal.D) decimal.D{
	"ABS": func(d decimal.D) decimal.D {
		if d.Sign() < 0 {
			return d.Neg()
		}
		return d
	},
	"FLOOR":   decimal.D.Floor,
	"CEIL":    func(d decimal.D) decimal.D { return d.Neg().Floor().Neg() },
	"CEILING": func(d decimal.D) decimal.D { return d.Neg().Floor().Neg() },
	"TRUNC":   func(d decimal.D) decimal.D { return d.Trunc(0) },
	"SIGN":    func(d decimal.D) decimal.D { return decimal.FromInt(int64(d.Sign())) },
}

// trunc drops the digits of a number after some place.
func trunc(args []catalog.Value) (catalog.Value, error) {
	if len(args) == 1 {
		return truncWhole.call(args)
	}
	if _, ok := toNumeric(args[0]); !ok {
		return catalog.Value{}, sqlstate.Errorf(sqlstate.UndefinedFunction, "TRUNC requires a numeric argument")
	}
	places, err := intArgument(args[1])
	if err != nil {
		return catalog.Value{}, err
	}
	d := catalog.NewDecimal(args[0].Decimal().Trunc(int(min(max(places, -decimal.MaxDigits), decimal.MaxScale))))
	return coerceValueMVCC(d, args[0].Type)
}

func floatResult(name string, x float64) (catalog.Value, error) {
	if math.IsNaN(x) || math.IsInf(x, 0) {
		return catalog.Value{}, sqlstate.Errorf(sqlstate.NumericOutOfRange, "%s: the result is out of range", name)
	}
	return catalog.NewFloat64(x), nil
}

func same(n int64) (int64, bool) { return n, true }

func round(args []catalog.Value) (catalog.Value, error) {
	x, ok := toNumeric(args[0])
	if !ok {
		return catalog.Value{}, sqlstate.Errorf(sqlstate.UndefinedFunction, "ROUND requires a numeric argument")
	}
	digits := int64(0)
	if len(args) == 2 {
		var err error
		if digits, err = intArgument(args[1]); err != nil {
			return catalog.Value{}, err
		}
	}
	if isInteger(args[0].Type) && digits >= 0 {
		return args[0], nil
	}
	if args[0].Type == catalog.TypeDecimal {
		return catalog.NewDecimal(args[0].Decimal().Round(int(min(max(digits, -decimal.MaxDigits), decimal.MaxScale)))), nil
	}
	if scale := math.Pow(10, float64(digits)); scale == 0 {
		x = 0
	} else if scaled := x * scale; !math.IsInf(scaled, 0) { // else x has no digits to drop
		x = math.Round(scaled) / scale
	}
	if isInteger(args[0].Type) {
		return catalog.NewInt64(int64(x)), nil // ROUND(1234, -2)
	}
	return floatResult("ROUND", x)
}

func power(args []catalog.Value) (catalog.Value, error) {
	base, ok1 := toNumeric(args[0])
	exp, ok2 := toNumeric(args[1])
	if !ok1 || !ok2 {
		return catalog.Value{}, sqlstate.Errorf(sqlstate.UndefinedFunction, "POWER requires numeric arguments")
	}
	if isInteger(args[0].Type) && isInteger(args[1].Type) && exp >= 0 {
		b, _ := intArgument(args[0])
		e, _ := intArgument(args[1])
		switch {
		case b == 0 && e > 0, b == 1:
			return catalog.NewInt64(b), nil
		case b == -1:
			return catalog.NewInt64(1 - e%2*2), nil
		case e < 64:
			if n := new(big.Int).Exp(big.NewInt(b), big.NewInt(e), nil); n.IsInt64() {
				return catalog.NewInt64(n.Int64()), nil
			}
		}
		return catalog.Value{}, sqlstate.Errorf(sqlstate.NumericOutOfRange, "POWER: the result is out of range")
	}
	return floatResult("POWER", math.Pow(base, exp))
}

func sqrt(args []catalog.Value) (catalog.Value, error) {
	x, ok := toNumeric(args[0])
	if !ok {
		return catalog.Value{}, sqlstate.Errorf(sqlstate.UndefinedFunction, "SQRT requires a numeric argument")
	}
	if x < 0 {
		return catalog.Value{}, sqlstate.Errorf("2201F", "SQRT of negative number")
	}
	if isInteger(args[0].Type) { // the integer square root
		n, _ := intArgument(args[0])
		return catalog.NewInt64(new(big.Int).Sqrt(big.NewInt(n)).Int64()), nil
	}
	return catalog.NewFloat64(math.Sqrt(x)), nil
}

// substring returns up to length characters of s from position start, which
// counts from 1. Positions before that count towards the length.
func substring(args []catalog.Value) (catalog.Value, error) {
	s := []rune(args[0].String())
	start, err := intArgument(args[1])
	if err != nil {
		return catalog.Value{}, err
	}
	end := int64(math.MaxInt64)
	if len(args) == 3 {
		length, err := intArgument(args[2])
		if err != nil {
			return catalog.Value{}, err
		}
		if length < 0 {
			return catalog.Value{}, sqlstate.Errorf("22011", "the length of a substring must not be negative")
		}
		if start <= 0 || length < math.MaxInt64-start {
			end = start + length
		}
	}
	size := int64(len(s))
	from := min(max(start, 1), size+1)
	to := min(max(end, from), size+1)
	return catalog.NewText(string(s[from-1 : to-1])), nil
}

// side makes LEFT or RIGHT. A negative n is how many characters to leave out.
func side(left bool) sqlFunction {
	return sqlFunction{2, 2, false, catalog.TypeText, func(args []catalog.Value) (catalog.Value, error) {
		s := []rune(args[0].String())
		n, err := intArgument(args[1])
		if err != nil {
			return catalog.Value{}, err
		}
		size := int64(len(s))
		if n < 0 {
			n = max(size+n, 0)
		}
		n = min(n, size)
		if left {
			return catalog.NewText(string(s[:n])), nil
		}
		return catalog.NewText(string(s[size-n:])), nil
	}}
}

const maxTextResult = 64 << 20

func pad(left bool) sqlFunction {
	return sqlFunction{2, 3, false, catalog.TypeText, func(args []catalog.Value) (catalog.Value, error) {
		s, fill := []rune(args[0].String()), []rune(" ")
		if len(args) == 3 {
			fill = []rune(args[2].String())
		}
		length, err := intArgument(args[1])
		if err != nil {
			return catalog.Value{}, err
		}
		if length > maxTextResult {
			return catalog.Value{}, sqlstate.Errorf("54000", "the result would be too long")
		}
		missing := int(max(length, 0)) - len(s)
		if missing <= 0 {
			return catalog.NewText(string(s[:max(length, 0)])), nil
		}
		if len(fill) == 0 {
			return catalog.NewText(string(s)), nil
		}
		padding := make([]rune, missing)
		for i := range padding {
			padding[i] = fill[i%len(fill)]
		}
		if left {
			return catalog.NewText(string(padding) + string(s)), nil
		}
		return catalog.NewText(string(s) + string(padding)), nil
	}}
}

func concatText(args []catalog.Value, separator string) catalog.Value {
	var parts []string
	for _, arg := range args {
		if !arg.IsNull {
			parts = append(parts, arg.String())
		}
	}
	return catalog.NewText(strings.Join(parts, separator))
}

func reverse(s string) string {
	runes := []rune(s)
	for i, j := 0, len(runes)-1; i < j; i, j = i+1, j-1 {
		runes[i], runes[j] = runes[j], runes[i]
	}
	return string(runes)
}

func initCap(s string) string {
	start := true
	return strings.Map(func(r rune) rune {
		letter := strings.ToLower(string(r)) != strings.ToUpper(string(r)) || r >= '0' && r <= '9'
		first := start
		start = !letter
		if first {
			return []rune(strings.ToUpper(string(r)))[0]
		}
		return []rune(strings.ToLower(string(r)))[0]
	}, s)
}

func positionOf(substr, s string) catalog.Value {
	i := strings.Index(s, substr)
	if i < 0 {
		return catalog.NewInt32(0)
	}
	return catalog.NewInt32(int32(utf8.RuneCountInString(s[:i]) + 1))
}

// sqlFunctions is filled in init, since some call evalFunction.
var sqlFunctions map[string]sqlFunction

var truncWhole = numeric("TRUNC", same, math.Trunc)

func init() {
	text, unknown := catalog.TypeText, catalog.TypeUnknown
	now := sqlFunction{0, 1, false, catalog.TypeTimestampTZ, func([]catalog.Value) (catalog.Value, error) {
		return catalog.NewTimestampTZ(time.Now()), nil
	}}
	mod := sqlFunction{2, 2, false, unknown, func(args []catalog.Value) (catalog.Value, error) {
		return evalArithmetic(args[0], args[1], token.TOKEN_PERCENT)
	}}
	sqlFunctions = map[string]sqlFunction{
		"COALESCE": {1, -1, true, unknown, func(args []catalog.Value) (catalog.Value, error) {
			for _, arg := range args {
				if !arg.IsNull {
					return arg, nil
				}
			}
			return args[0], nil
		}},
		"NULLIF": {2, 2, true, unknown, func(args []catalog.Value) (catalog.Value, error) {
			equal, err := compareValues(args[0], args[1], token.TOKEN_EQ)
			if equal {
				return catalog.Null(args[0].Type), err
			}
			return args[0], err
		}},
		"GREATEST": extreme(token.TOKEN_GT),
		"LEAST":    extreme(token.TOKEN_LT),

		"UPPER":            textFunction(strings.ToUpper),
		"LOWER":            textFunction(strings.ToLower),
		"INITCAP":          textFunction(initCap),
		"REVERSE":          textFunction(reverse),
		"MD5":              textFunction(func(s string) string { return fmt.Sprintf("%x", md5.Sum([]byte(s))) }),
		"LENGTH":           lengthFunction(utf8.RuneCountInString),
		"LEN":              lengthFunction(utf8.RuneCountInString),
		"CHAR_LENGTH":      lengthFunction(utf8.RuneCountInString),
		"CHARACTER_LENGTH": lengthFunction(utf8.RuneCountInString),
		"OCTET_LENGTH":     lengthFunction(func(s string) int { return len(s) }),
		"TRIM":             trimFunction(strings.Trim),
		"BTRIM":            trimFunction(strings.Trim),
		"LTRIM":            trimFunction(strings.TrimLeft),
		"RTRIM":            trimFunction(strings.TrimRight),
		"SUBSTR":           {2, 3, false, text, substring},
		"SUBSTRING":        {2, 3, false, text, substring},
		"LEFT":             side(true),
		"RIGHT":            side(false),
		"LPAD":             pad(true),
		"RPAD":             pad(false),
		"CONCAT": {0, -1, true, text, func(args []catalog.Value) (catalog.Value, error) {
			return concatText(args, ""), nil
		}},
		"JSON_BUILD_OBJECT":  {0, -1, true, catalog.TypeJSON, buildObject},
		"JSONB_BUILD_OBJECT": {0, -1, true, catalog.TypeJSON, buildObject},
		"CONCAT_WS": {1, -1, true, text, func(args []catalog.Value) (catalog.Value, error) {
			if args[0].IsNull {
				return catalog.Null(text), nil
			}
			return concatText(args[1:], args[0].String()), nil
		}},
		"REPLACE": {3, 3, false, text, func(args []catalog.Value) (catalog.Value, error) {
			if args[1].String() == "" {
				return catalog.NewText(args[0].String()), nil
			}
			return catalog.NewText(strings.ReplaceAll(args[0].String(), args[1].String(), args[2].String())), nil
		}},
		"POSITION": {2, 2, false, catalog.TypeInt32, func(args []catalog.Value) (catalog.Value, error) {
			return positionOf(args[0].String(), args[1].String()), nil
		}},
		"STRPOS": {2, 2, false, catalog.TypeInt32, func(args []catalog.Value) (catalog.Value, error) {
			return positionOf(args[1].String(), args[0].String()), nil
		}},
		"SPLIT_PART": {3, 3, false, text, func(args []catalog.Value) (catalog.Value, error) {
			n, err := intArgument(args[2])
			if err != nil {
				return catalog.Value{}, err
			}
			parts := []string{args[0].String()}
			if by := args[1].String(); by != "" {
				parts = strings.Split(parts[0], by)
			}
			if n < 1 || n > int64(len(parts)) {
				return catalog.NewText(""), nil
			}
			return catalog.NewText(parts[n-1]), nil
		}},
		"REPEAT": {2, 2, false, text, func(args []catalog.Value) (catalog.Value, error) {
			n, err := intArgument(args[1])
			if err != nil {
				return catalog.Value{}, err
			}
			s := args[0].String()
			if n = max(n, 0); s != "" && n > int64(maxTextResult/len(s)) {
				return catalog.Value{}, sqlstate.Errorf("54000", "the result would be too long")
			}
			return catalog.NewText(strings.Repeat(s, int(n))), nil
		}},
		"ARRAY": {0, -1, true, text, func(args []catalog.Value) (catalog.Value, error) { return arrayOf(args), nil }},
		"ARRAY_LENGTH": {2, 2, false, catalog.TypeInt64, func(args []catalog.Value) (catalog.Value, error) {
			items, err := parseArray(args[0].String())
			if n, _ := intArgument(args[1]); n != 1 || len(items) == 0 {
				return catalog.Null(catalog.TypeInt64), err
			}
			return catalog.NewInt64(int64(len(items))), nil
		}},
		"ARRAY_UPPER": {2, 2, false, catalog.TypeInt64, func(args []catalog.Value) (catalog.Value, error) {
			return evalFunction("ARRAY_LENGTH", args)
		}},
		"ARRAY_LOWER": {2, 2, false, catalog.TypeInt64, func(args []catalog.Value) (catalog.Value, error) {
			n, err := evalFunction("ARRAY_LENGTH", args)
			if err != nil || n.IsNull {
				return n, err
			}
			return catalog.NewInt64(1), nil
		}},
		"ARRAY_REMOVE": {2, 2, true, text, func(args []catalog.Value) (catalog.Value, error) {
			if args[0].IsNull {
				return args[0], nil
			}
			items, err := parseArray(args[0].String())
			items = slices.DeleteFunc(items, func(item catalog.Value) bool {
				return item.IsNull == args[1].IsNull && (item.IsNull || item.String() == args[1].String())
			})
			return arrayOf(items), err
		}},
		"ARRAY_POSITION": {2, 2, false, catalog.TypeInt64, func(args []catalog.Value) (catalog.Value, error) {
			items, err := parseArray(args[0].String())
			for i, item := range items {
				if !item.IsNull && item.String() == args[1].String() {
					return catalog.NewInt64(int64(i + 1)), nil
				}
			}
			return catalog.Null(catalog.TypeInt64), err
		}},
		"ARRAY_ITEM": {2, 2, false, unknown, func(args []catalog.Value) (catalog.Value, error) { // array[n]
			items, err := parseArray(args[0].String())
			if err != nil {
				return catalog.Value{}, err
			}
			n, err := intArgument(args[1])
			if strings.HasPrefix(args[0].String(), "{") {
				n-- // only vectors, as in pg_index, start at 0
			}
			if err != nil || n < 0 || n >= int64(len(items)) {
				return catalog.Null(catalog.TypeText), err
			}
			return items[n], nil
		}},
		"CARDINALITY": {1, 1, false, catalog.TypeInt64, func(args []catalog.Value) (catalog.Value, error) {
			items, err := parseArray(args[0].String())
			return catalog.NewInt64(int64(len(items))), err
		}},
		"PG_SIZE_PRETTY": {1, 1, false, text, func(args []catalog.Value) (catalog.Value, error) {
			n, err := intArgument(args[0])
			unit := 0
			for ; unit < 4 && max(n, -n) >= 10240; unit++ {
				n = (n + 512) / 1024
			}
			return catalog.NewText(fmt.Sprintf("%d %s", n, []string{"bytes", "kB", "MB", "GB", "TB"}[unit])), err
		}},
		"QUOTE_IDENT":   textFunction(token.QuoteName),
		"QUOTE_LITERAL": textFunction(func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }),

		"NOW":                   now,
		"CURRENT_TIMESTAMP":     now,
		"LOCALTIMESTAMP":        now,
		"CLOCK_TIMESTAMP":       now,
		"TRANSACTION_TIMESTAMP": now,
		"STATEMENT_TIMESTAMP":   now,
		"CURRENT_DATE": {0, 0, false, catalog.TypeDate, func([]catalog.Value) (catalog.Value, error) {
			return coerceValueMVCC(catalog.NewTimestamp(time.Now().UTC()), catalog.TypeDate)
		}},
		"YEAR":     datePart("YEAR"),
		"MONTH":    datePart("MONTH"),
		"DAY":      datePart("DAY"),
		"HOUR":     datePart("HOUR"),
		"MINUTE":   datePart("MINUTE"),
		"SECOND":   datePart("SECOND"),
		"DATE_ADD": dateAdd(1),
		"DATE_SUB": dateAdd(-1),
		"EXTRACT": {2, 2, false, catalog.TypeInt32, func(args []catalog.Value) (catalog.Value, error) {
			return extract(args[0].String(), args[1])
		}},
		"DATE_PART": {2, 2, false, catalog.TypeInt32, func(args []catalog.Value) (catalog.Value, error) {
			return extract(args[0].String(), args[1])
		}},
		"TIMEZONE":   {2, 2, false, catalog.TypeTimestamp, timeZone},
		"DATE_TRUNC": {2, 3, false, catalog.TypeTimestamp, dateTrunc},

		"ABS":     numeric("ABS", func(n int64) (int64, bool) { return max(n, -n), n != math.MinInt64 }, math.Abs),
		"FLOOR":   numeric("FLOOR", same, math.Floor),
		"CEIL":    numeric("CEIL", same, math.Ceil),
		"CEILING": numeric("CEILING", same, math.Ceil),
		"TRUNC":   {1, 2, false, unknown, trunc},
		"SIGN": numeric("SIGN", func(n int64) (int64, bool) { return min(max(n, -1), 1), true }, func(x float64) float64 {
			return min(max(math.Ceil(math.Abs(x)), 0), 1) * math.Copysign(1, x)
		}),
		"ROUND": {1, 2, false, unknown, round},
		"POWER": {2, 2, false, unknown, power},
		"POW":   {2, 2, false, unknown, power},
		"SQRT":  {1, 1, false, unknown, sqrt},
		"MOD":   mod,
		"RANDOM": {0, 0, false, catalog.TypeFloat64, func([]catalog.Value) (catalog.Value, error) {
			return catalog.NewFloat64(mrand.Float64()), nil
		}},
		"GEN_RANDOM_UUID":  uuidFunction,
		"UUID_GENERATE_V4": uuidFunction,
		"ENCODE":           {2, 2, false, text, encode},
		"DECODE":           {2, 2, false, catalog.TypeBytes, decode},
	}
}

var uuidFunction = sqlFunction{0, 0, false, catalog.TypeUUID, func([]catalog.Value) (catalog.Value, error) {
	var id [16]byte
	_, _ = rand.Read(id[:]) // never fails
	id[6], id[8] = id[6]&0x0F|0x40, id[8]&0x3F|0x80
	return catalog.NewUUID(id), nil
}}

func encode(args []catalog.Value) (catalog.Value, error) {
	data := []byte(args[0].Text)
	switch format := strings.ToLower(args[1].String()); format {
	case "hex":
		return catalog.NewText(hex.EncodeToString(data)), nil
	case "base64":
		return catalog.NewText(base64.StdEncoding.EncodeToString(data)), nil
	default:
		return catalog.Value{}, badArgument("unrecognized encoding: %q", format)
	}
}

func decode(args []catalog.Value) (catalog.Value, error) {
	var data []byte
	var err error
	text := strings.Join(strings.Fields(args[0].String()), "")
	switch format := strings.ToLower(args[1].String()); format {
	case "hex":
		data, err = hex.DecodeString(text)
	case "base64":
		data, err = base64.StdEncoding.DecodeString(text)
	default:
		return catalog.Value{}, badArgument("unrecognized encoding: %q", format)
	}
	if err != nil {
		return catalog.Value{}, badArgument("invalid %s data", args[1])
	}
	return catalog.NewBytes(data), nil
}

// isVolatile reports whether a function may return something else each time.
func isVolatile(name string) bool {
	switch name {
	case "NEXTVAL", "CURRVAL", "SETVAL", "LASTVAL",
		"PG_EXPORT_SNAPSHOT", "RANDOM", "GEN_RANDOM_UUID", "UUID_GENERATE_V4", "CLOCK_TIMESTAMP":
		return true
	}
	return false
}

// evalFunction evaluates a function call expression.
func evalFunction(name string, args []catalog.Value) (catalog.Value, error) {
	name = strings.ToUpper(name)
	fn, ok := sqlFunctions[name]
	if !ok {
		return catalog.Value{}, sqlstate.Errorf(sqlstate.UndefinedFunction, "unknown function: %s", name)
	}
	if len(args) < fn.min || fn.max >= 0 && len(args) > fn.max {
		want := strconv.Itoa(fn.min)
		if fn.max < 0 {
			want = "at least " + want
		} else if fn.max > fn.min {
			want += " to " + strconv.Itoa(fn.max)
		}
		return catalog.Value{}, sqlstate.Errorf(sqlstate.UndefinedFunction, "%s requires %s argument(s), got %d", name, want, len(args))
	}
	if !fn.nulls {
		for _, arg := range args {
			if arg.IsNull {
				result := fn.result
				if result == catalog.TypeUnknown {
					result = args[0].Type
				}
				return catalog.Null(result), nil
			}
		}
	}
	return fn.call(args)
}

// ServerVersion is the version of PostgreSQL whose protocol and catalog the
// server follows, as clients expect it.
const ServerVersion = "15.0"

// zoneOffset matches a time zone given as an offset: in hours and minutes, and
// as POSIX has it, positive to the west of Greenwich.
var zoneOffset = regexp.MustCompile(`^[A-Za-z]*([+-]?)(\d{1,2})(?::?(\d{2}))?$`)

func findZone(name string) (*time.Location, error) {
	if m := zoneOffset.FindStringSubmatch(name); m != nil {
		hours, _ := strconv.Atoi(m[2])
		minutes, _ := strconv.Atoi(m[3])
		seconds := (hours*60 + minutes) * 60
		if m[1] != "-" {
			seconds = -seconds
		}
		return time.FixedZone(name, seconds), nil
	}
	if name != "" && !strings.EqualFold(name, "local") {
		for _, spelling := range []string{name, strings.ToUpper(name)} {
			if zone, err := time.LoadLocation(spelling); err == nil {
				return zone, nil
			}
		}
	}
	return nil, badArgument("time zone %q not recognized", name)
}

// timeZone is value AT TIME ZONE zone: what clocks there show at some time, or
// the time at which they show the value.
func timeZone(args []catalog.Value) (catalog.Value, error) {
	zone, err := findZone(args[0].String())
	if err != nil {
		return catalog.Value{}, err
	}
	t, err := timeArgument(args[1])
	if err != nil {
		return catalog.Value{}, err
	}
	if args[1].Type != catalog.TypeTimestamp {
		return catalog.NewTimestamp(inZone(t.In(zone), time.UTC)), nil
	}
	return catalog.NewTimestampTZ(inZone(t, zone)), nil
}

// inZone returns when clocks in a zone show what t does.
func inZone(t time.Time, zone *time.Location) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), zone)
}

// sessionFunction evaluates a function whose result depends on the session. It
// returns false if name is not one of these.
func (e *MVCCExecutor) sessionFunction(name string, args []catalog.Value) (v catalog.Value, ok bool, err error) {
	str := func(i int) string {
		if i < len(args) && !args[i].IsNull {
			return args[i].String()
		}
		return ""
	}
	text := func(s string) (catalog.Value, bool, error) { return catalog.NewText(s), true, nil }
	null := func() (catalog.Value, bool, error) { return catalog.Null(catalog.TypeText), true, nil }

	switch strings.TrimPrefix(strings.ToUpper(name), "PG_CATALOG.") {
	case "TO_REGCLASS", "TO_REGTYPE", "TO_REGNAMESPACE", "TO_REGCLASS_NAME", "TO_REGTYPE_NAME", "TO_REGNAMESPACE_NAME":
		_, cast, _ := strings.Cut(strings.ToUpper(name), "TO_")
		if v, ok, err = e.sessionFunction(cast, args); err != nil || v.String() == "-" || v.String() == "0" { // there is none
			return null()
		}
		return v, ok, nil
	case "NEXTVAL", "CURRVAL", "SETVAL":
		v, err = e.sequenceFunction(name, args)
		return v, true, err
	case "LASTVAL":
		v, err = e.session.lastValue()
		return v, true, err
	case "PG_GET_SERIAL_SEQUENCE":
		v, err = e.serialSequence(str(0), str(1))
		return v, true, err
	case "NOW", "CURRENT_TIMESTAMP", "TRANSACTION_TIMESTAMP", "STATEMENT_TIMESTAMP":
		return catalog.NewTimestampTZ(e.cache.now), true, nil
	case "LOCALTIMESTAMP":
		return catalog.NewTimestamp(e.cache.now), true, nil
	case "REGNAMESPACE", "REGNAMESPACE_NAME": // likewise for schemas
		for _, schema := range []struct {
			oid  int64
			name string
		}{{oidPublic, infoSchema}, {oidPgCatalog, "pg_catalog"}, {oidInfoSchema, "information_schema"}} {
			if str(0) == schema.name || str(0) == strconv.FormatInt(schema.oid, 10) {
				if strings.EqualFold(name, "REGNAMESPACE") {
					return catalog.NewInt64(schema.oid), true, nil
				}
				return text(schema.name)
			}
		}
		return null()
	case "REGPROC", "REGPROC_NAME", "PG_GET_STATISTICSOBJDEF_COLUMNS": // there are none
		return null()
	case "PG_RELATION_IS_PUBLISHABLE":
		return catalog.NewBool(false), true, nil
	case "REGTYPE", "REGTYPE_NAME": // casts to REGTYPE, and from it to TEXT
		if len(args) != 1 || args[0].IsNull {
			return catalog.Null(catalog.TypeInt64), true, nil
		}
		oid := findType(str(0))
		if strings.EqualFold(name, "REGTYPE_NAME") {
			if oid == 0 {
				return text("-")
			}
			return text(formatType(strconv.FormatInt(oid, 10), ""))
		}
		if oid == 0 && str(0) != "0" {
			return v, true, sqlstate.Errorf(sqlstate.UndefinedObject, "type %q does not exist", str(0))
		}
		return catalog.NewInt64(oid), true, nil
	case "PG_TABLE_SIZE", "PG_RELATION_SIZE", "PG_TOTAL_RELATION_SIZE", "PG_INDEXES_SIZE":
		if len(args) == 0 || args[0].IsNull {
			return catalog.Null(catalog.TypeInt64), true, nil
		}
		size, err := e.size(name, args[0])
		return catalog.NewInt64(size), true, err
	case "PG_DATABASE_SIZE":
		var total int64
		for _, t := range e.tables() {
			size, err := e.size("PG_TOTAL_RELATION_SIZE", catalog.NewInt64(int64(tableOID(t))))
			if err != nil {
				return v, true, err
			}
			total += size
		}
		return catalog.NewInt64(total), true, nil
	case "REGCLASS", "REGCLASS_NAME": // casts to REGCLASS, and from it to TEXT
		if len(args) != 1 || args[0].IsNull {
			return catalog.Null(catalog.TypeInt64), true, nil
		}
		oid, relname, err := e.relation(args[0])
		if strings.EqualFold(name, "REGCLASS") {
			return catalog.NewInt64(oid), true, err
		}
		return catalog.NewText(relname), true, err
	case "CURRENT_DATE":
		v, err = coerceValueMVCC(catalog.NewTimestamp(e.cache.now), catalog.TypeDate)
		return v, true, err
	case "CURRENT_USER", "SESSION_USER", "USER", "CURRENT_ROLE":
		return text(e.userName())
	case "CURRENT_DATABASE", "CURRENT_CATALOG":
		return text(e.databaseName())
	case "CURRENT_SCHEMA":
		return text(infoSchema)
	case "CURRENT_SCHEMAS":
		var schemas []string
		if !strings.EqualFold(str(0), "false") {
			schemas = append(schemas, "pg_catalog")
		}
		if e.schemaPrefix() == "" {
			schemas = append(schemas, infoSchema)
		}
		return text("{" + strings.Join(schemas, ",") + "}")
	case "VERSION":
		return text("PostgreSQL " + ServerVersion + " compatible, VeridicalDB")
	case "PG_PARTITION_ANCESTORS":
		return null()
	case "PG_BACKEND_PID":
		return catalog.NewInt64(int64(e.backendID())), true, nil
	case "TXID_CURRENT":
		if e.session != nil {
			return catalog.NewInt64(int64(e.session.CurrentTxID())), true, nil
		}
		return catalog.NewInt64(0), true, nil
	case "CURRENT_SETTING":
		if e.session == nil {
			return null()
		}
		value, err := e.session.Setting(strings.ToLower(str(0)))
		if err != nil && strings.EqualFold(str(1), "true") {
			return null()
		}
		return catalog.NewText(value), true, err
	case "SET_CONFIG":
		if e.session == nil {
			return null()
		}
		err := e.session.set(strings.ToLower(str(0)), str(1))
		return catalog.NewText(str(1)), true, err
	case "PG_IS_IN_RECOVERY", "PG_IS_OTHER_TEMP_SCHEMA":
		return catalog.NewBool(false), true, nil
	case "PG_TABLE_IS_VISIBLE", "PG_TYPE_IS_VISIBLE", "PG_FUNCTION_IS_VISIBLE",
		"HAS_SCHEMA_PRIVILEGE", "HAS_TABLE_PRIVILEGE", "HAS_DATABASE_PRIVILEGE":
		return catalog.NewBool(true), true, nil
	case "PG_GET_USERBYID":
		return text(e.roleName(str(0)))
	case "ACLDEFAULT":
		if len(args) != 2 || args[0].IsNull || args[1].IsNull {
			return null()
		}
		return text(e.defaultACL(str(0), str(1)))
	case "PG_GET_FUNCTION_ARGUMENTS", "PG_GET_FUNCTION_IDENTITY_ARGUMENTS", "PG_GET_FUNCTION_RESULT", "PG_GET_FUNCTION_SQLBODY":
		m := e.routineByOID(str(0))
		switch {
		case m == nil || strings.HasSuffix(strings.ToUpper(name), "SQLBODY"):
			return null()
		case strings.HasSuffix(strings.ToUpper(name), "RESULT"):
			if result, ok := resultName(m).(string); ok {
				return text(result)
			}
			return null()
		}
		return text(e.routineArguments(m, !strings.Contains(strings.ToUpper(name), "IDENTITY")))
	case "PG_EXPORT_SNAPSHOT":
		v, err = e.session.exportSnapshot()
		return v, true, err
	case "PG_GET_TRIGGERDEF":
		return text(e.triggerDefinition(str(0)))
	case "PG_ENCODING_TO_CHAR":
		return text("UTF8")
	case "FORMAT_TYPE":
		return text(formatType(str(0), str(1)))
	case "OBJ_DESCRIPTION", "COL_DESCRIPTION", "SHOBJ_DESCRIPTION", "PG_GET_PARTKEYDEF":
		return null()
	case "PG_GET_EXPR":
		if args == nil || args[0].IsNull {
			return null()
		}
		return text(str(0))
	case "PG_GET_CONSTRAINTDEF", "PG_GET_INDEXDEF", "PG_GET_VIEWDEF":
		return text(e.definition(name, str(0)))
	case "ARRAY_TO_STRING":
		if len(args) == 0 || args[0].IsNull {
			return null()
		}
		values, err := parseArray(str(0))
		return concatText(values, str(1)), true, err
	}
	return v, false, nil
}

func (e *MVCCExecutor) userName() string {
	if e.session != nil && e.session.currentUser != "" {
		return e.session.currentUser
	}
	return "admin"
}

func (e *MVCCExecutor) databaseName() string {
	if e.session != nil && e.session.currentDatabase != "" {
		return e.session.currentDatabase
	}
	return "default"
}

func (e *MVCCExecutor) backendID() int32 {
	if e.session != nil {
		return e.session.BackendID
	}
	return 0
}

// buildObject makes a JSON object of keys and values that follow each other.
func buildObject(args []catalog.Value) (catalog.Value, error) {
	if len(args)%2 != 0 {
		return catalog.Value{}, badArgument("argument list must have even number of elements")
	}
	var b strings.Builder
	quote := func(s string) error {
		var out strings.Builder
		enc := json.NewEncoder(&out)
		enc.SetEscapeHTML(false)
		err := enc.Encode(s)
		b.WriteString(strings.TrimSuffix(out.String(), "\n"))
		return err
	}
	b.WriteByte('{')
	for i, v := range args {
		var err error
		switch {
		case i%2 == 0 && v.IsNull:
			return catalog.Value{}, sqlstate.Errorf("22004", "argument %d: key must not be null", i+1)
		case i%2 == 0:
			if i > 0 {
				b.WriteByte(',')
			}
			err = quote(v.String())
			b.WriteByte(':')
		case v.IsNull:
			b.WriteString("null")
		case v.Type == catalog.TypeJSON:
			b.WriteString(v.JSON)
		case v.Type == catalog.TypeBool, v.Type == catalog.TypeDecimal, v.Type == catalog.TypeFloat64, isInteger(v.Type):
			b.WriteString(v.String())
		default:
			err = quote(v.String())
		}
		if err != nil {
			return catalog.Value{}, err
		}
	}
	b.WriteByte('}')
	return catalog.NewJSON(b.String()), nil
}
