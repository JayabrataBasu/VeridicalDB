package exec

import (
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/parse"
)

// TestGroupingSetsFloatSum is a regression test for AUDIT_2026-10.md
// finding Q8: GROUPING SETS/CUBE/ROLLUP's SUM/AVG silently dropped
// TypeFloat64 values (no DDL FLOAT/DOUBLE column type exists yet, so this
// exercises computeGroupingSets directly against a synthetic Float64
// column, the same way a derived float column — e.g. from a window
// function — would reach it).
func TestGroupingSetsFloatSum(t *testing.T) {
	parser := parse.NewParser("SELECT region, SUM(amount) AS total FROM sales GROUP BY GROUPING SETS ((region), ())")
	stmt, err := parser.Parse()
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	selectStmt, ok := stmt.(*ast.SelectStmt)
	if !ok {
		t.Fatalf("expected *ast.SelectStmt, got %T", stmt)
	}

	schema := &catalog.Schema{Columns: []catalog.Column{
		{Name: "region", Type: catalog.TypeText},
		{Name: "amount", Type: catalog.TypeFloat64},
	}}

	rows := [][]catalog.Value{
		{catalog.NewText("east"), catalog.NewFloat64(1.5)},
		{catalog.NewText("east"), catalog.NewFloat64(2.5)},
		{catalog.NewText("west"), catalog.NewFloat64(10.0)},
	}

	result, err := computeGroupingSets(rows, schema, selectStmt, func(ast.Expression, *catalog.Schema, []catalog.Value) (bool, error) {
		return true, nil
	})
	if err != nil {
		t.Fatalf("computeGroupingSets: %v", err)
	}

	totals := map[string]float64{}
	grandTotal := 0.0
	for _, row := range result.Rows {
		region := row[0]
		sum := row[1]
		if sum.Type != catalog.TypeFloat64 {
			t.Fatalf("expected SUM to return TypeFloat64, got %v (region=%v)", sum.Type, region)
		}
		if region.IsNull {
			grandTotal = sum.Float64
			continue
		}
		totals[region.Text] = sum.Float64
	}

	if got := totals["east"]; got != 4.0 {
		t.Errorf("expected east SUM=4.0, got %v", got)
	}
	if got := totals["west"]; got != 10.0 {
		t.Errorf("expected west SUM=10.0, got %v", got)
	}
	if grandTotal != 14.0 {
		t.Errorf("expected grand total SUM=14.0, got %v", grandTotal)
	}
}
