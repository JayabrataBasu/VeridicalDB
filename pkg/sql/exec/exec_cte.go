package exec

import (
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
)

// cteResultSchema builds a synthetic schema for a materialised CTE result,
// inferring column types from the first row.
func cteResultSchema(cteResult *Result) *catalog.Schema {
	cols := make([]catalog.Column, len(cteResult.Columns))
	for i, name := range cteResult.Columns {
		t := catalog.TypeText
		if len(cteResult.Rows) > 0 {
			t = cteResult.Rows[0][i].Type
		}
		cols[i] = catalog.Column{ID: i, Name: name, Type: t}
	}
	return &catalog.Schema{Columns: cols}
}

// cteResultMeta wraps a CTE result as a TableMeta so the join machinery can
// treat it like a base table.
func cteResultMeta(name string, cteResult *Result) *catalog.TableMeta {
	sch := cteResultSchema(cteResult)
	return &catalog.TableMeta{Name: name, Columns: sch.Columns, Schema: sch}
}
