package exec

import (
	"fmt"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/btree"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
)

// generateCreateTableDDL generates a CREATE TABLE statement from table metadata.
// indexes are those of the table.
func generateCreateTableDDL(meta *catalog.TableMeta, indexes []*btree.IndexMeta) string {
	var lines []string
	primary := primaryKey(meta)
	for _, col := range meta.Columns {
		line := token.QuoteName(col.Name) + " " + catalog.TypeSQL(col.Type, col.Length)
		if col.NotNull {
			line += " NOT NULL"
		}
		if def := defaultSQL(col); def != "" {
			line += " DEFAULT " + def
		} else if col.HasDefault {
			line += " DEFAULT NULL"
		}
		if col.AutoIncrement {
			line += " AUTO_INCREMENT"
		}
		if col.PrimaryKey && len(primary) == 1 {
			line += " PRIMARY KEY"
		}
		if col.Unique {
			line += " UNIQUE"
		}
		lines = append(lines, line)
	}
	if len(primary) > 1 {
		lines = append(lines, "PRIMARY KEY ("+quoteNames(columnNames(meta, primary))+")")
	}
	for _, idx := range indexes {
		if columns := positions(meta, idx.Columns); idx.Constraint && len(columns) > 1 && !sameSet(columns, primary) {
			_, name := catalog.SplitQualified(idx.Name)
			lines = append(lines, fmt.Sprintf("CONSTRAINT %s UNIQUE (%s)", token.QuoteName(name), quoteNames(idx.Columns)))
		}
	}
	for _, col := range meta.Columns {
		for _, check := range col.Checks {
			lines = append(lines, "CONSTRAINT "+token.QuoteName(check.Name)+" CHECK ("+check.Expr+")")
		}
	}
	for _, fk := range meta.ForeignKeys {
		lines = append(lines, "CONSTRAINT "+token.QuoteName(fkName(meta.Name, fk))+" "+foreignKeyDDL(fk.Columns, "", fk.RefTable, fk.RefColumns, fk.OnDelete, fk.OnUpdate))
	}
	ddl := fmt.Sprintf("CREATE TABLE %s (\n  %s\n)", token.QuoteName(meta.Name), strings.Join(lines, ",\n  "))
	if strings.EqualFold(meta.StorageType, "column") {
		ddl += " USING COLUMN"
	}
	return ddl + ";"
}
