package exec

import "testing"

// SUM and AVG once ignored FLOAT values with GROUPING SETS, CUBE and ROLLUP.
func TestGroupingSetsFloatSum(t *testing.T) {
	session := newParitySession(t, setupTestTableManager(t))
	for _, q := range []string{
		"CREATE TABLE sales (region TEXT, amount FLOAT)",
		"INSERT INTO sales VALUES ('east', 1.5), ('east', 2.5), ('west', 10.0)",
	} {
		if _, err := session.ExecuteSQL(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	result, err := session.ExecuteSQL("SELECT region, SUM(amount) AS total FROM sales GROUP BY GROUPING SETS ((region), ())")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{"east": 4, "west": 10, "NULL": 14}
	if len(result.Rows) != len(want) {
		t.Errorf("rows: %v", result.Rows)
	}
	for _, row := range result.Rows {
		if region := row[0].String(); row[1].Float64 != want[region] {
			t.Errorf("SUM for %s = %v, want %v", region, row[1], want[region])
		}
	}
}
