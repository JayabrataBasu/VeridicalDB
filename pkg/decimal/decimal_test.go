package decimal

import (
	"bytes"
	"math/big"
	"math/rand/v2"
	"testing"
)

func must(t *testing.T, s string) D {
	t.Helper()
	d, ok := Parse(s)
	if !ok {
		t.Fatalf("cannot parse %q", s)
	}
	return d
}

func TestParse(t *testing.T) {
	for text, want := range map[string]string{
		"1.50": "1.50", "-0": "0", "+.5": "0.5", "5.": "5", "1e3": "1000", "1.25e1": "12.5", "12e-3": "0.012", "-0.00": "0.00", " 7 ": "7",
		"123456789012345678901234567890.123": "123456789012345678901234567890.123", "0e5": "0",
	} {
		if got := must(t, text).String(); got != want {
			t.Errorf("%q: got %s, want %s", text, got, want)
		}
	}
	for _, bad := range []string{"", ".", "-", "1.2.3", "e5", "1e", "abc", "NaN", "Infinity", "1 2", "1e999999999", "1e-999999999", "0x10", "1_000", "--1"} {
		if d, ok := Parse(bad); ok {
			t.Errorf("%q was read as %s", bad, d)
		}
	}
}

func TestArithmetic(t *testing.T) {
	a, b := must(t, "10.25"), must(t, "-0.5")
	quo, rem := a.Quo(b), a.Rem(b)
	for got, want := range map[string]string{
		a.Add(b).String(): "9.75", a.Sub(b).String(): "10.75", a.Mul(b).String(): "-5.125", rem.String(): "0.25", a.Neg().String(): "-10.25",
		quo.String():                                      "-20.5000000000000000",
		must(t, "1").Quo(must(t, "3")).String():           "0.33333333333333333333",
		must(t, "2").Quo(must(t, "3")).String():           "0.66666666666666666667",
		must(t, "20000").Quo(must(t, "3")).String():       "6666.6666666666666667",
		must(t, "0.1").Add(must(t, "0.2")).String():       "0.3",
		must(t, "-1.005").Round(2).String():               "-1.01",
		must(t, "1.5").Round(4).String():                  "1.5000",
		must(t, "1551").Round(-2).String():                "1600",
		must(t, "-2.79").Trunc(1).String():                "-2.7",
		must(t, "-2.1").Floor().String():                  "-3",
		must(t, "2.0").Floor().String():                   "2",
		must(t, "1.500").Normal().String():                "1.5",
		must(t, "100").Normal().String():                  "100",
		new(D).String():                                   "0",
		must(t, "99999999999999999999").Add(one).String(): "100000000000000000000",
	} {
		if got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
}

var one = D{n: big.NewInt(1)}

func TestKeySortsLikeTheNumber(t *testing.T) {
	list := []D{must(t, "0"), must(t, "0.0"), must(t, "1"), must(t, "1.00"), must(t, "10"), must(t, "-1"), must(t, "-1.01"), must(t, "0.001"), must(t, "-0.001"), must(t, "12"), must(t, "123")}
	r := rand.New(rand.NewPCG(1, 2))
	for range 400 {
		list = append(list, D{n: big.NewInt(r.Int64N(2000) - 1000), scale: r.IntN(8)})
	}
	for _, a := range list {
		for _, b := range list {
			if got, want := bytes.Compare(a.Key(), b.Key()), a.Cmp(b); got != want {
				t.Fatalf("%s and %s: keys compare as %d, not %d", a, b, got, want)
			}
		}
	}
}
