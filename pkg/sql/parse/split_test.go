package parse

import (
	"slices"
	"testing"
)

func TestSplit(t *testing.T) {
	for sql, want := range map[string][]string{
		``:                        nil,
		` ; `:                     nil,
		`SELECT 1`:                {`SELECT 1`},
		`SELECT 1;`:               {`SELECT 1`},
		`SELECT ';'; SELECT 2;`:   {`SELECT ';'`, ` SELECT 2`},
		`SELECT 1; SELEC; COMMIT`: {`SELECT 1`, ` SELEC; COMMIT`},
		`SELECT 1 1; COMMIT`:      {`SELECT 1 1; COMMIT`},
		`CREATE FUNCTION f() RETURNS INT AS $$ BEGIN RETURN 1; END; $$ LANGUAGE plpgsql; SELECT 1`: {
			`CREATE FUNCTION f() RETURNS INT AS $$ BEGIN RETURN 1; END; $$ LANGUAGE plpgsql`, ` SELECT 1`},
	} {
		if got := Split(sql); !slices.Equal(got, want) {
			t.Errorf("Split(%q) = %q, want %q", sql, got, want)
		}
	}
}
