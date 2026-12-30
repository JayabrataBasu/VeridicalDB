// Package decimal has exact decimal numbers, with the rules of PostgreSQL's
// NUMERIC for how many digits results have.
package decimal

import (
	"encoding/binary"
	"math/big"
	"strconv"
	"strings"
)

// Limits on the digits before and after the point.
const (
	MaxDigits = 4000
	MaxScale  = 4000
)

// D is a decimal number: n / 10^scale. The zero value is 0. Numbers are never
// changed; operations return new ones.
type D struct {
	n     *big.Int
	scale int
}

var ten = big.NewInt(10)

func pow10(n int) *big.Int { return new(big.Int).Exp(ten, big.NewInt(int64(n)), nil) }

func (d D) int() *big.Int {
	if d.n == nil {
		return new(big.Int)
	}
	return d.n
}

// FromInt returns an integer as a decimal.
func FromInt(n int64) D { return D{n: big.NewInt(n)} }

// Parse reads a number such as -12.50 or 1.5e-3. It returns false if text is
// none, or has too many digits.
func Parse(text string) (D, bool) {
	text = strings.TrimSpace(text)
	mantissa, exponent := text, 0
	if i := strings.IndexAny(text, "eE"); i >= 0 {
		var err error
		if exponent, err = strconv.Atoi(text[i+1:]); err != nil || exponent > MaxDigits || exponent < -MaxScale {
			return D{}, false
		}
		mantissa = text[:i]
	}
	whole, fraction, _ := strings.Cut(mantissa, ".")
	negative := strings.HasPrefix(whole, "-")
	if negative || strings.HasPrefix(whole, "+") {
		whole = whole[1:]
	}
	digits := whole + fraction
	if digits == "" || strings.Trim(digits, "0123456789") != "" || len(strings.TrimLeft(whole, "0")) > MaxDigits || len(fraction) > MaxScale {
		return D{}, false
	}
	n, _ := new(big.Int).SetString(digits, 10)
	if negative {
		n.Neg(n)
	}
	scale := len(fraction) - exponent
	if scale < 0 {
		n.Mul(n, pow10(-scale))
		scale = 0
	}
	d := D{n: n, scale: scale}
	return d, d.Fits()
}

// Fits reports whether a number is within the limits.
func (d D) Fits() bool {
	return d.scale <= MaxScale && (d.int().BitLen() < 3*MaxDigits || d.digits()-d.scale <= MaxDigits)
}

// digits returns how many digits the number has without the point.
func (d D) digits() int { return len(new(big.Int).Abs(d.int()).String()) }

// WholeDigits returns how many digits there are before the point, at least 0.
func (d D) WholeDigits() int {
	if whole := d.Trunc(0); whole.Sign() != 0 {
		return whole.digits()
	}
	return 0
}

func (d D) String() string {
	digits := new(big.Int).Abs(d.int()).String()
	if d.scale > 0 {
		if missing := d.scale + 1 - len(digits); missing > 0 {
			digits = strings.Repeat("0", missing) + digits
		}
		digits = digits[:len(digits)-d.scale] + "." + digits[len(digits)-d.scale:]
	}
	if d.Sign() < 0 {
		return "-" + digits
	}
	return digits
}

// Scale returns how many digits there are after the point.
func (d D) Scale() int { return d.scale }

// Sign returns -1, 0 or 1.
func (d D) Sign() int { return d.int().Sign() }

// Int64 returns the number if it is a whole one that fits.
func (d D) Int64() (int64, bool) {
	whole := d.Trunc(0)
	return whole.int().Int64(), whole.int().IsInt64() && whole.Cmp(d) == 0
}

// align returns both numbers with the larger of their scales.
func align(a, b D) (x, y *big.Int, scale int) {
	x, y, scale = a.int(), b.int(), max(a.scale, b.scale)
	if a.scale < scale {
		x = new(big.Int).Mul(x, pow10(scale-a.scale))
	}
	if b.scale < scale {
		y = new(big.Int).Mul(y, pow10(scale-b.scale))
	}
	return x, y, scale
}

// Cmp returns -1, 0 or 1, depending on whether d is less than, equal to or
// greater than b.
func (d D) Cmp(b D) int {
	x, y, _ := align(d, b)
	return x.Cmp(y)
}

func (d D) Neg() D { return D{new(big.Int).Neg(d.int()), d.scale} }

func (d D) Add(b D) D {
	x, y, scale := align(d, b)
	return D{new(big.Int).Add(x, y), scale}
}

func (d D) Sub(b D) D { return d.Add(b.Neg()) }

func (d D) Mul(b D) D {
	return D{new(big.Int).Mul(d.int(), b.int()), d.scale + b.scale}
}

// weight returns the position of the first digit in base 10000, which is what
// PostgreSQL counts in, and the value of that digit.
func (d D) weight() (weight int, first int64) {
	if d.Sign() == 0 {
		return 0, 0
	}
	digits := new(big.Int).Abs(d.int()).String()
	before := len(digits) - d.scale // digits before the point; may be negative
	weight = (before+3)/4 - 1
	if before <= 0 {
		weight = before/4 - 1
	}
	n := before - weight*4 // digits in the first group, 1 to 4
	for len(digits) < n {
		digits += "0"
	}
	first, _ = strconv.ParseInt(digits[:n], 10, 64)
	return weight, first
}

// Quo divides by b, which is not 0. The result has at least 16 significant
// digits, and no fewer after the point than the operands.
func (d D) Quo(b D) D {
	w1, f1 := d.weight()
	w2, f2 := b.weight()
	weight := w1 - w2
	if f1 <= f2 {
		weight--
	}
	scale := min(max(16-weight*4, d.scale, b.scale, 0), 1000)
	// One more digit than wanted, then rounded.
	shift := scale + 1 + b.scale - d.scale
	x, y := d.int(), b.int()
	if shift >= 0 {
		x = new(big.Int).Mul(x, pow10(shift))
	} else {
		y = new(big.Int).Mul(y, pow10(-shift))
	}
	return D{new(big.Int).Quo(x, y), scale + 1}.Round(scale)
}

// Rem returns the remainder of dividing by b, which is not 0. It has the sign
// of d.
func (d D) Rem(b D) D {
	x, y, scale := align(d, b)
	return D{new(big.Int).Rem(x, y), scale}
}

// Trunc drops digits so that there are places after the point; if that is
// negative, zeros take the place of digits before it.
func (d D) Trunc(places int) D {
	if places >= d.scale {
		return D{new(big.Int).Mul(d.int(), pow10(min(places, MaxScale)-d.scale)), min(places, MaxScale)}
	}
	n := new(big.Int).Quo(d.int(), pow10(min(d.scale-places, 2*MaxDigits+MaxScale)))
	if places < 0 {
		return D{n.Mul(n, pow10(min(-places, 2*MaxDigits))), 0}
	}
	return D{n, places}
}

// Round is like Trunc, but rounds: halves away from zero.
func (d D) Round(places int) D {
	if places >= d.scale {
		return d.Trunc(places)
	}
	half := new(big.Int).Mul(big.NewInt(int64(5*d.Sign())), pow10(min(d.scale-places, 2*MaxDigits+MaxScale)-1))
	return D{half.Add(half, d.int()), d.scale}.Trunc(places)
}

// Floor returns the largest whole number that is not greater than d.
func (d D) Floor() D {
	whole := d.Trunc(0)
	if whole.Cmp(d) > 0 {
		whole = whole.Sub(FromInt(1))
	}
	return whole
}

// Normal returns the number without zeros at the end of its fraction. Equal
// numbers then look the same.
func (d D) Normal() D {
	if d.scale == 0 {
		return d
	}
	digits := strings.TrimRight(d.String(), "0")
	normal, _ := Parse(strings.TrimSuffix(digits, "."))
	return normal
}

// Key returns bytes that sort like the numbers. Equal numbers have the same.
func (d D) Key() []byte {
	if d.Sign() == 0 {
		return []byte{2}
	}
	digits := new(big.Int).Abs(d.int()).String()
	exponent := len(digits) - d.scale
	key := binary.BigEndian.AppendUint32([]byte{3}, uint32(exponent+1<<30))
	key = append(key, strings.TrimRight(digits, "0")...)
	if d.Sign() < 0 {
		for i := range key {
			key[i] = ^key[i]
		}
		key[0] = 1
		key = append(key, 0xFF)
	}
	return key
}
