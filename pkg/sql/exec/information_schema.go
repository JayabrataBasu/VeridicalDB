package exec

import (
	"cmp"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/btree"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
)

// Tables of information_schema and pg_catalog, whose rows are made up from the
// catalog when they are read. They hold what tools need to list the tables and
// columns of a database, not everything that PostgreSQL's do.

// infoSchema is the one schema that tables are in.
const infoSchema = "public"

// OIDs of the schemas, as in PostgreSQL.
const (
	oidPgCatalog  = 11
	oidPublic     = 2200
	oidInfoSchema = 13000
	oidOwner      = 10
)

func textCol(name string) catalog.Column { return catalog.Column{Name: name, Type: catalog.TypeText} }

type systemTable struct {
	meta *catalog.TableMeta
	rows func(e *MVCCExecutor) [][]any // nil if there are none
}

var systemTables = make(map[string]*systemTable)

// systemColumns defines a system table. Each column is a name, followed by its
// type if that is not TEXT.
func systemColumns(name, columns string, rows func(e *MVCCExecutor) [][]any) {
	var cols []catalog.Column
	for _, def := range strings.Split(columns, ",") {
		words := strings.Fields(def)
		col := catalog.Column{Name: words[0], Type: catalog.TypeText}
		if len(words) > 1 {
			switch words[1] {
			case "int":
				col.Type = catalog.TypeInt32
			case "oid":
				col.Type = catalog.TypeInt64
			case "bool":
				col.Type = catalog.TypeBool
			case "float":
				col.Type = catalog.TypeFloat64
			case "vector":
				col.Vector = true
			}
		} else {
			col.SystemName = strings.HasPrefix(name, "pg_catalog.") && strings.HasSuffix(col.Name, "name")
		}
		cols = append(cols, col)
	}
	if strings.HasPrefix(name, "pg_catalog.") {
		cols = append(cols, catalog.Column{Name: "tableoid", Type: catalog.TypeInt64})
	}
	systemTables[name] = &systemTable{meta: &catalog.TableMeta{Name: name, Columns: cols, Schema: catalog.NewSchema(cols)}, rows: rows}
}

func findSystemTable(name string) *systemTable {
	lower := strings.ToLower(name)
	if t, ok := systemTables[lower]; ok {
		return t
	}
	return systemTables["pg_catalog."+lower]
}

// virtualTable returns the definition of a system table.
func virtualTable(name string) (*catalog.TableMeta, bool) {
	if t := findSystemTable(name); t != nil {
		return t.meta, true
	}
	return nil, false
}

// virtualRows returns the rows of a system table.
func (e *MVCCExecutor) virtualRows(name string) ([][]catalog.Value, error) {
	t := findSystemTable(name)
	if t == nil {
		return nil, undefinedTable(name)
	}
	if t.rows == nil {
		return nil, nil
	}
	var rows [][]catalog.Value
	for _, cells := range t.rows(e) {
		row := make([]catalog.Value, len(t.meta.Columns))
		for i, col := range t.meta.Columns {
			row[i] = catalog.Null(col.Type)
			if col.Name == "tableoid" {
				if _, base, _ := strings.Cut(t.meta.Name, "."); systemOIDs[base] != 0 {
					row[i] = catalog.NewInt64(systemOIDs[base])
				}
				continue
			}
			if i >= len(cells) {
				continue
			}
			switch v := cells[i].(type) {
			case nil:
			case string:
				row[i] = catalog.NewText(v)
			case bool:
				row[i] = catalog.NewBool(v)
			case float64:
				row[i] = catalog.NewFloat64(v)
			case int:
				if col.Type == catalog.TypeInt32 {
					row[i] = catalog.NewInt32(int32(v))
				} else {
					row[i] = catalog.NewInt64(int64(v))
				}
			}
			if !row[i].IsNull && row[i].Type != col.Type {
				return nil, fmt.Errorf("system table %s: column %s has type %s", name, col.Name, row[i].Type)
			}
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// objectOID returns a number for something that has none of its own. It depends
// on the name alone, so that it stays the same.
func objectOID(kind, name string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(kind + "\x00" + name))
	return 1<<30 | int(h.Sum32()&(1<<30-1))
}

// unqualified returns the last part of a name such as "database"."public"."x" as
// far as the parts before are the ones expected.
func unqualified(name string) string {
	var parts []string
	part, quoted := "", false
	for i := 0; i < len(name); i++ {
		switch c := name[i]; {
		case c == '"' && quoted && i+1 < len(name) && name[i+1] == '"':
			part += `"`
			i++
		case c == '"':
			quoted = !quoted
		case c == '.' && !quoted:
			parts = append(parts, part)
			part = ""
		default:
			part += string(c)
		}
	}
	if n := len(parts); n > 0 && !strings.EqualFold(parts[n-1], infoSchema) && !strings.EqualFold(parts[n-1], "pg_catalog") {
		return name
	}
	return part
}

// relation resolves what is cast to REGCLASS: the name of a table, index or view,
// or its OID.
func (e *MVCCExecutor) relation(v catalog.Value) (oid int64, name string, err error) {
	text := v.String()
	if n, err := strconv.ParseInt(text, 10, 64); err == nil {
		oid = n
	} else {
		text = unqualified(text)
		if oid, ok := systemOIDs[strings.ToLower(text)]; ok {
			return oid, strings.ToLower(text), nil
		}
	}
	rows, err := e.virtualRows("pg_catalog.pg_class")
	if err != nil {
		return 0, "", err
	}
	for _, row := range rows { // its first columns are oid and relname
		if oid != 0 && row[0].Int64 == oid || oid == 0 && strings.EqualFold(row[1].Text, text) {
			return row[0].Int64, row[1].Text, nil
		}
	}
	if oid != 0 {
		return oid, v.String(), nil
	}
	return 0, "", undefinedTable(v.String())
}

// size returns how many bytes a table and its indexes, or an index, take on disk.
func (e *MVCCExecutor) size(function string, relation catalog.Value) (int64, error) {
	oid, _, err := e.relation(relation)
	if err != nil {
		return 0, err
	}
	what := strings.ToUpper(function)
	var total int64
	for _, t := range e.tables() {
		if int64(tableOID(t)) == oid && what != "PG_INDEXES_SIZE" && t.StorageType != "column" {
			tm := e.mtm.TableManager()
			pages, err := tm.Storage().PageCount(t.StorageName())
			if err != nil {
				return 0, err
			}
			total += int64(pages) * int64(tm.PageSize())
		}
		for _, idx := range e.tableIndexes(t) {
			if int64(indexOID(idx)) == oid || int64(tableOID(t)) == oid && (what == "PG_INDEXES_SIZE" || what == "PG_TOTAL_RELATION_SIZE") {
				total += e.indexMgr.Size(idx.Name)
			}
		}
	}
	return total, nil
}

func tableOID(t *catalog.TableMeta) int { return 16384 + t.ID }

// typeOID returns the OID of a type, and its size.
func typeOID(col catalog.Column) (oid, size int) {
	switch col.Type {
	case catalog.TypeInt32:
		if col.Length == catalog.SmallInt {
			return 21, 2
		}
		return 23, 4
	case catalog.TypeInt64:
		return 20, 8
	case catalog.TypeFloat64:
		return 701, 8
	case catalog.TypeBool:
		return 16, 1
	case catalog.TypeDate:
		return 1082, 4
	case catalog.TypeTimestamp:
		return 1114, 8
	case catalog.TypeTimestampTZ:
		return 1184, 8
	case catalog.TypeDecimal:
		return 1700, -1
	case catalog.TypeUUID:
		return 2950, 16
	case catalog.TypeBytes:
		return 17, -1
	case catalog.TypeJSON:
		return 3802, -1
	}
	if col.Length > 0 {
		return 1043, -1
	}
	return 25, -1
}

var pgTypes = []struct {
	oid           int
	name, sqlName string
	size          int
	category      string
	array         int
}{
	{16, "bool", "boolean", 1, "B", 1000},
	{17, "bytea", "bytea", -1, "U", 1001},
	{18, "char", `"char"`, 1, "Z", 1002},
	{19, "name", "name", 64, "S", 1003},
	{20, "int8", "bigint", 8, "N", 1016},
	{21, "int2", "smallint", 2, "N", 1005},
	{23, "int4", "integer", 4, "N", 1007},
	{25, "text", "text", -1, "S", 1009},
	{26, "oid", "oid", 4, "N", 1028},
	{114, "json", "json", -1, "U", 199},
	{700, "float4", "real", 4, "N", 1021},
	{701, "float8", "double precision", 8, "N", 1022},
	{705, "unknown", "unknown", -2, "X", 0},
	{1042, "bpchar", "character", -1, "S", 1014},
	{1043, "varchar", "character varying", -1, "S", 1015},
	{1082, "date", "date", 4, "D", 1182},
	{1083, "time", "time without time zone", 8, "D", 1183},
	{1114, "timestamp", "timestamp without time zone", 8, "D", 1115},
	{1184, "timestamptz", "timestamp with time zone", 8, "D", 1185},
	{1700, "numeric", "numeric", -1, "N", 1231},
	{2950, "uuid", "uuid", 16, "U", 2951},
	{3802, "jsonb", "jsonb", -1, "U", 3807},
	{oidVoid, "void", "void", 4, "P", 0},
	{oidTrigger, "trigger", "trigger", 4, "P", 0},
}

// findType returns the OID of a type, given its name or its OID, or 0.
func findType(name string) int64 {
	if name = strings.ToLower(strings.TrimSpace(name)); name != `"char"` {
		name = unqualified(name)
	}
	name = cmp.Or(map[string]string{"int": "int4", "decimal": "numeric", "char": "bpchar"}[name], name)
	if n, err := strconv.ParseInt(name, 10, 32); err == nil {
		return n
	}
	for _, t := range pgTypes {
		switch name {
		case t.name, t.sqlName:
			return int64(t.oid)
		case "_" + t.name, t.name + "[]", t.sqlName + "[]":
			return int64(t.array)
		}
	}
	return 0
}

// formatType returns the SQL name of a type, given its OID and modifier.
func formatType(oid, modifier string) string {
	n, _ := strconv.Atoi(oid)
	mod, err := strconv.Atoi(modifier)
	for _, t := range pgTypes {
		switch n {
		case t.oid:
			if (n == 1043 || n == 1042) && err == nil && mod >= 4 {
				return fmt.Sprintf("%s(%d)", t.sqlName, mod-4)
			}
			if n == 1700 && err == nil && mod >= 4 {
				return fmt.Sprintf("%s(%d,%d)", t.sqlName, (mod-4)>>16, (mod-4)&0xFFFF)
			}
			return t.sqlName
		case t.array:
			return t.sqlName + "[]"
		}
	}
	return "???"
}

// typeStorage says how values are stored if they are long.
func typeStorage(size int) string {
	if size > 0 {
		return "p"
	}
	return "x"
}

func sqlTypeName(col catalog.Column) string {
	oid, _ := typeOID(col)
	return formatType(strconv.Itoa(oid), "")
}

func (e *MVCCExecutor) tables() []*catalog.TableMeta {
	var tables []*catalog.TableMeta
	for _, name := range e.mtm.Catalog().ListTables() {
		if meta, err := e.mtm.Catalog().GetTable(name); err == nil {
			tables = append(tables, meta)
		}
	}
	slices.SortFunc(tables, func(a, b *catalog.TableMeta) int { return cmp.Compare(a.Name, b.Name) })
	return tables
}

// viewColumns returns the columns of a view, or none if it no longer works.
func (e *MVCCExecutor) viewColumns(name string) []catalog.Column {
	columns, _ := e.newTyper(nil).table(name)
	return columns
}

func viewOID(v *catalog.View) int { return objectOID("view", catalog.Qualify(v.Database, v.Name)) }

func (e *MVCCExecutor) tableIndexes(meta *catalog.TableMeta) []*btree.IndexMeta {
	if e.indexMgr == nil {
		return nil
	}
	indexes := e.indexMgr.ListIndexes(meta.QualifiedName())
	slices.SortFunc(indexes, func(a, b *btree.IndexMeta) int { return cmp.Compare(a.Name, b.Name) })
	return indexes
}

// constraint is a constraint of a table, as tools want to see it.
type constraint struct {
	oid        int
	name       string
	kind       string // "p", "u", "f" or "c"
	columns    []int
	definition string
	parent     *catalog.TableMeta // of a foreign key
	theirs     []int
	parentKey  string // the name of the key it refers to
	onDelete   string
	onUpdate   string
}

func (e *MVCCExecutor) constraints(meta *catalog.TableMeta) []constraint {
	var list []constraint
	add := func(c constraint) {
		c.oid = objectOID("constraint", meta.QualifiedName()+"."+c.name)
		list = append(list, c)
	}
	declared := func(k uniqueKey) bool {
		if k.primary || len(k.columns) == 1 && meta.Columns[k.columns[0]].Unique {
			return true
		}
		return slices.ContainsFunc(e.tableIndexes(meta), func(idx *btree.IndexMeta) bool {
			_, name := catalog.SplitQualified(idx.Name)
			return idx.Constraint && name == k.name
		})
	}
	for _, k := range e.uniqueKeys(meta) {
		if !declared(k) {
			continue
		}
		c := constraint{name: k.name, kind: "u", columns: k.columns, definition: "UNIQUE"}
		if k.primary {
			c.kind, c.definition = "p", "PRIMARY KEY"
		}
		c.definition += " (" + quoteNames(columnNames(meta, k.columns)) + ")"
		add(c)
	}
	for _, fk := range meta.ForeignKeys {
		parent, own, theirs, err := e.parent(meta, fk)
		if err != nil {
			continue
		}
		c := constraint{name: fkName(meta.Name, fk), kind: "f", columns: own, parent: parent, theirs: theirs, onDelete: fk.OnDelete, onUpdate: fk.OnUpdate}
		for _, k := range e.uniqueKeys(parent) {
			if sameSet(k.columns, theirs) {
				c.parentKey = k.name
			}
		}
		c.definition = foreignKeyDDL(columnNames(meta, own), e.schemaPrefix(), parent.Name, columnNames(parent, theirs), fk.OnDelete, fk.OnUpdate)
		add(c)
	}
	for _, col := range meta.Columns {
		for _, check := range col.Checks {
			var columns []int
			for i, col := range meta.Columns {
				if catalog.MentionsColumn(check.Expr, col.Name) {
					columns = append(columns, i)
				}
			}
			add(constraint{name: check.Name, kind: "c", columns: columns, definition: "CHECK (" + check.Expr + ")"})
		}
	}
	return list
}

func foreignKeyDDL(columns []string, schema, table string, refColumns []string, onDelete, onUpdate string) string {
	ddl := fmt.Sprintf("FOREIGN KEY (%s) REFERENCES %s%s", quoteNames(columns), schema, token.QuoteName(table))
	if len(refColumns) > 0 {
		ddl += "(" + quoteNames(refColumns) + ")"
	}
	if onDelete != "" {
		ddl += " ON DELETE " + onDelete
	}
	if onUpdate != "" {
		ddl += " ON UPDATE " + onUpdate
	}
	return ddl
}

func indexDDL(idx *btree.IndexMeta, table string) string {
	unique := ""
	if idx.Unique {
		unique = "UNIQUE "
	}
	_, name := catalog.SplitQualified(idx.Name)
	return fmt.Sprintf("CREATE %sINDEX %s ON public.%s USING btree (%s)", unique, token.QuoteName(name), token.QuoteName(table), quoteNames(idx.Columns))
}

func indexOID(idx *btree.IndexMeta) int { return objectOID("index", idx.Name) }

// definition returns the SQL of a constraint, index or view, given its OID.
func (e *MVCCExecutor) definition(function, id string) string {
	oid, _ := strconv.Atoi(id)
	for _, meta := range e.tables() {
		for _, c := range e.constraints(meta) {
			if c.oid == oid {
				if c.kind == "c" {
					return "CHECK (" + e.withSchema(strings.TrimSuffix(strings.TrimPrefix(c.definition, "CHECK ("), ")")) + ")"
				}
				return c.definition
			}
		}
		for _, idx := range e.tableIndexes(meta) {
			if indexOID(idx) == oid {
				return indexDDL(idx, meta.Name)
			}
		}
		for _, idx := range e.textIndexes(meta) {
			if textIndexOID(idx) == oid {
				return textIndexDDL(idx, meta.Name)
			}
		}
	}
	for _, v := range e.mtm.Catalog().ListViews() {
		if viewOID(v) == oid || strings.EqualFold(v.Name, id) {
			return e.viewDefinition(v)
		}
	}
	return ""
}

// defaultSQL returns the default of a column as SQL, or "".
func defaultSQL(col catalog.Column) string {
	switch {
	case col.DefaultExpr != "":
		// As PostgreSQL shows it, since clients look for that.
		if rest, ok := strings.CutPrefix(col.DefaultExpr, "NEXTVAL('"); ok && strings.HasSuffix(rest, "')") {
			return "nextval('" + strings.TrimSuffix(rest, "')") + "'::regclass)"
		}
		return col.DefaultExpr
	case col.HasDefault && col.DefaultValue != nil && !col.DefaultValue.IsNull:
		return literalSQL(*col.DefaultValue)
	}
	return ""
}

func orNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// numbers formats a list of column positions, counting from 1.
func numbers(columns []int, format, separator string) string {
	parts := make([]string, len(columns))
	for i, c := range columns {
		parts[i] = strconv.Itoa(c + 1)
	}
	return fmt.Sprintf(format, strings.Join(parts, separator))
}

func yesNo(b bool) string {
	if b {
		return "YES"
	}
	return "NO"
}

func fkName(table string, fk catalog.ForeignKey) string {
	if fk.Name != "" {
		return fk.Name
	}
	return table + "_" + strings.Join(fk.Columns, "_") + "_fkey"
}

func (e *MVCCExecutor) databases() []string {
	if e.session != nil && e.session.dbMgr != nil {
		return e.session.dbMgr.ListDatabases()
	}
	return []string{e.databaseName()}
}

// users returns the names of the users, and whether each is a superuser.
func (e *MVCCExecutor) users() ([]string, func(string) bool) {
	if e.userCat == nil {
		return []string{e.userName()}, func(string) bool { return true }
	}
	names := e.userCat.ListUsers()
	slices.Sort(names)
	return names, func(name string) bool {
		user, err := e.userCat.GetUser(name)
		return err == nil && user.Superuser
	}
}

// userOID returns the OID of the owner of a table.
func (e *MVCCExecutor) userOID(name string) int {
	if name = e.ownerOf(name); name == e.userName() {
		return oidOwner
	}
	return objectOID("user", name)
}

func init() {
	information := func(name, columns string, rows func(e *MVCCExecutor) [][]any) {
		systemColumns("information_schema."+name, columns, rows)
	}
	pg := func(name, columns string, rows func(e *MVCCExecutor) [][]any) {
		systemColumns("pg_catalog."+name, columns, rows)
	}

	information("tables", "table_catalog, table_schema, table_name, table_type, is_insertable_into", func(e *MVCCExecutor) (rows [][]any) {
		db := e.databaseName()
		for _, t := range e.tables() {
			rows = append(rows, []any{db, infoSchema, t.Name, "BASE TABLE", "YES"})
		}
		for _, v := range e.mtm.Catalog().ListViews() {
			rows = append(rows, []any{db, infoSchema, v.Name, "VIEW", "NO"})
		}
		return rows
	})
	information("views", "table_catalog, table_schema, table_name, view_definition, check_option, is_updatable", func(e *MVCCExecutor) (rows [][]any) {
		for _, v := range e.mtm.Catalog().ListViews() {
			rows = append(rows, []any{e.databaseName(), infoSchema, v.Name, v.Query, "NONE", "NO"})
		}
		return rows
	})
	information("schemata", "catalog_name, schema_name, schema_owner", func(e *MVCCExecutor) [][]any {
		return [][]any{{e.databaseName(), infoSchema, e.userName()}}
	})
	information("columns", `table_catalog, table_schema, table_name, column_name, ordinal_position int, column_default, is_nullable, data_type,
		character_maximum_length int, character_octet_length int, numeric_precision int, numeric_precision_radix int, numeric_scale int,
		datetime_precision int, interval_type, interval_precision int, character_set_catalog, character_set_schema, character_set_name,
		collation_catalog, collation_schema, collation_name, domain_catalog, domain_schema, domain_name, udt_catalog, udt_schema, udt_name,
		scope_catalog, scope_schema, scope_name, maximum_cardinality int, dtd_identifier, is_self_referencing, is_identity, identity_generation,
		identity_start, identity_increment, identity_maximum, identity_minimum, identity_cycle, is_generated, generation_expression, is_updatable`, func(e *MVCCExecutor) (rows [][]any) {
		add := func(table string, i int, col catalog.Column) {
			var length, precision, radix, scale, datetime, identity any
			switch col.Type {
			case catalog.TypeInt32:
				precision, scale = 32, 0
				if col.Length == catalog.SmallInt {
					precision = 16
				}
			case catalog.TypeInt64:
				precision, scale = 64, 0
			case catalog.TypeFloat64:
				precision = 53
			case catalog.TypeDecimal:
				if p, s := col.Numeric(); p > 0 {
					precision, scale = p, s
				}
			case catalog.TypeTimestamp, catalog.TypeTimestampTZ:
				datetime = 6
			case catalog.TypeDate:
				datetime = 0
			}
			if col.Length > 0 && col.Type == catalog.TypeText {
				length = col.Length
			}
			if col.AutoIncrement {
				identity = "BY DEFAULT"
			}
			if precision != nil {
				radix = 2
				if col.Type == catalog.TypeDecimal {
					radix = 10
				}
			}
			udt := pgTypeName(col.Type)
			if length != nil {
				udt = "varchar"
			}
			rows = append(rows, []any{e.databaseName(), infoSchema, table, col.Name, i + 1, orNil(defaultSQL(col)), yesNo(!col.NotNull && !col.PrimaryKey), sqlTypeName(col),
				length, nil, precision, radix, scale, datetime, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, e.databaseName(), "pg_catalog", udt,
				nil, nil, nil, nil, strconv.Itoa(i + 1), "NO", yesNo(col.AutoIncrement), identity, nil, nil, nil, nil, "NO", "NEVER", nil, "YES"})
		}
		for _, t := range e.tables() {
			for i, col := range t.Columns {
				add(t.Name, i, col)
			}
		}
		for _, v := range e.mtm.Catalog().ListViews() {
			for i, col := range e.viewColumns(v.Name) {
				add(v.Name, i, catalog.Column{Name: col.Name, Type: col.Type, Length: col.Length})
			}
		}
		return rows
	})
	kinds := map[string]string{"p": "PRIMARY KEY", "u": "UNIQUE", "f": "FOREIGN KEY", "c": "CHECK"}
	each := func(e *MVCCExecutor, fn func(t *catalog.TableMeta, c constraint)) {
		for _, t := range e.tables() {
			for _, c := range e.constraints(t) {
				fn(t, c)
			}
		}
	}
	information("table_constraints", `constraint_catalog, constraint_schema, constraint_name, table_catalog, table_schema, table_name, constraint_type,
		is_deferrable, initially_deferred`, func(e *MVCCExecutor) (rows [][]any) {
		db := e.databaseName()
		each(e, func(t *catalog.TableMeta, c constraint) {
			rows = append(rows, []any{db, infoSchema, c.name, db, infoSchema, t.Name, kinds[c.kind], "NO", "NO"})
		})
		return rows
	})
	information("key_column_usage", `constraint_catalog, constraint_schema, constraint_name, table_catalog, table_schema, table_name, column_name,
		ordinal_position int, position_in_unique_constraint int`, func(e *MVCCExecutor) (rows [][]any) {
		db := e.databaseName()
		each(e, func(t *catalog.TableMeta, c constraint) {
			for i, column := range c.columns {
				var position any
				if c.kind == "f" {
					position = i + 1
				}
				if c.kind != "c" {
					rows = append(rows, []any{db, infoSchema, c.name, db, infoSchema, t.Name, t.Columns[column].Name, i + 1, position})
				}
			}
		})
		return rows
	})
	information("constraint_column_usage", "table_catalog, table_schema, table_name, column_name, constraint_catalog, constraint_schema, constraint_name", func(e *MVCCExecutor) (rows [][]any) {
		db := e.databaseName()
		each(e, func(t *catalog.TableMeta, c constraint) {
			table, columns := t, c.columns
			if c.kind == "f" {
				table, columns = c.parent, c.theirs
			}
			for _, column := range columns {
				rows = append(rows, []any{db, infoSchema, table.Name, table.Columns[column].Name, db, infoSchema, c.name})
			}
		})
		return rows
	})
	information("referential_constraints", `constraint_catalog, constraint_schema, constraint_name, unique_constraint_catalog, unique_constraint_schema,
		unique_constraint_name, match_option, update_rule, delete_rule`, func(e *MVCCExecutor) (rows [][]any) {
		db := e.databaseName()
		each(e, func(_ *catalog.TableMeta, c constraint) {
			if c.kind == "f" {
				rows = append(rows, []any{db, infoSchema, c.name, db, infoSchema, orNil(c.parentKey), "NONE", cmp.Or(c.onUpdate, "NO ACTION"), cmp.Or(c.onDelete, "NO ACTION")})
			}
		})
		return rows
	})
	information("check_constraints", "constraint_catalog, constraint_schema, constraint_name, check_clause", func(e *MVCCExecutor) (rows [][]any) {
		each(e, func(_ *catalog.TableMeta, c constraint) {
			if c.kind == "c" {
				rows = append(rows, []any{e.databaseName(), infoSchema, c.name, strings.TrimPrefix(c.definition, "CHECK ")})
			}
		})
		return rows
	})
	information("sequences", `sequence_catalog, sequence_schema, sequence_name, data_type, numeric_precision int, numeric_precision_radix int, numeric_scale int,
		start_value, minimum_value, maximum_value, increment, cycle_option`, func(e *MVCCExecutor) (rows [][]any) {
		for _, s := range e.mtm.Catalog().ListSequences() {
			precision := 64
			if s.Type == "integer" {
				precision = 32
			}
			rows = append(rows, []any{e.databaseName(), infoSchema, s.Name, s.Type, precision, 2, 0, strconv.FormatInt(s.Start, 10), strconv.FormatInt(s.Min, 10),
				strconv.FormatInt(s.Max, 10), strconv.FormatInt(s.Increment, 10), yesNo(s.Cycle)})
		}
		return rows
	})
	information("routines", "specific_catalog, specific_schema, specific_name, routine_catalog, routine_schema, routine_name, routine_type, data_type", nil)
	information("triggers", "trigger_catalog, trigger_schema, trigger_name, event_manipulation, event_object_schema, event_object_table, action_timing", nil)

	pg("pg_namespace", "oid oid, nspname, nspowner oid, nspacl", func(*MVCCExecutor) [][]any {
		return [][]any{{oidPgCatalog, "pg_catalog", oidOwner}, {oidPublic, infoSchema, oidDatabaseOwner, "{pg_database_owner=UC/pg_database_owner,=U/pg_database_owner}"}, {oidInfoSchema, "information_schema", oidOwner}}
	})
	pg("pg_class", `oid oid, relname, relnamespace oid, reltype oid, reloftype oid, relowner oid, relam oid, relfilenode oid, reltablespace oid,
		relpages int, reltuples float, relallvisible int, reltoastrelid oid, relhasindex bool, relisshared bool, relpersistence, relkind, relnatts int,
		relchecks int, relhasrules bool, relhastriggers bool, relhassubclass bool, relrowsecurity bool, relforcerowsecurity bool, relispopulated bool,
		relreplident, relispartition bool, relrewrite oid, relacl, reloptions, relpartbound, relfrozenxid int, relminmxid int, relallfrozen int`, func(e *MVCCExecutor) (rows [][]any) {
		add := func(oid int, name, kind string, owner, am, columns, checks int, indexed, rules bool, acl any, triggers bool) {
			rows = append(rows, []any{oid, name, oidPublic, 0, 0, owner, am, oid, 0, 0, -1.0, 0, 0, indexed, false, "p", kind, columns,
				checks, rules, triggers, false, false, false, true, "d", false, 0, acl, nil, nil, 0, 0, 0})
		}
		triggers := make(map[int]bool)
		e.eachTrigger(func(t *catalog.TableMeta, _ *catalog.TriggerMeta) { triggers[t.ID] = true })
		for _, t := range e.tables() {
			checks := 0
			for _, col := range t.Columns {
				checks += len(col.Checks)
			}
			indexes := e.tableIndexes(t)
			am := 2
			if t.StorageType == "column" {
				am = oidColumnStore
			}
			add(tableOID(t), t.Name, "r", e.userOID(t.Owner), am, len(t.Columns), checks, len(indexes) > 0, false, e.tableACL(t), triggers[t.ID])
			for _, idx := range e.textIndexes(t) {
				_, name := catalog.SplitQualified(idx.Name)
				add(textIndexOID(idx), name, "i", e.userOID(t.Owner), oidGIN, len(idx.Columns), 0, false, false, nil, false)
			}
			for _, idx := range indexes {
				_, name := catalog.SplitQualified(idx.Name)
				add(indexOID(idx), name, "i", e.userOID(t.Owner), 403, len(idx.Columns), 0, false, false, nil, false)
			}
		}
		for _, s := range e.sequences() {
			add(sequenceOID(e.mtm.Catalog().Database(), s), s.Name, "S", e.userOID(s.Owner), 0, 3, 0, false, false, nil, false)
		}
		for _, v := range e.mtm.Catalog().ListViews() {
			add(viewOID(v), v.Name, "v", e.userOID(v.Owner), 0, len(e.viewColumns(v.Name)), 0, false, true, nil, false)
		}
		return rows
	})
	pg("pg_attribute", `attrelid oid, attname, atttypid oid, attstattarget int, attlen int, attnum int, attndims int, atttypmod int, attnotnull bool,
		atthasdef bool, atthasmissing bool, attidentity, attgenerated, attisdropped bool, attislocal bool, attinhcount int, attcollation oid,
		attstorage, attcompression, attacl, attoptions, attfdwoptions, attmissingval, attalign`, func(e *MVCCExecutor) (rows [][]any) {
		add := func(table, i int, col catalog.Column) {
			oid, size := typeOID(col)
			mod, identity := -1, ""
			if col.Length > 0 && !isInteger(col.Type) {
				mod = col.Length + 4
			}
			if col.AutoIncrement {
				identity = "d"
			}
			rows = append(rows, []any{table, col.Name, oid, -1, size, i + 1, 0, mod, col.NotNull || col.PrimaryKey,
				defaultSQL(col) != "", false, identity, "", false, true, 0, 0, typeStorage(size), "", nil, nil, nil, nil, "i"})
		}
		for _, t := range e.tables() {
			for i, col := range t.Columns {
				add(tableOID(t), i, col)
			}
			for _, idx := range e.textIndexes(t) {
				for i, c := range positions(t, idx.Columns) {
					add(textIndexOID(idx), i, catalog.Column{Name: t.Columns[c].Name, Type: t.Columns[c].Type, Length: t.Columns[c].Length})
				}
			}
			for _, idx := range e.tableIndexes(t) {
				for i, c := range positions(t, idx.Columns) {
					add(indexOID(idx), i, catalog.Column{Name: t.Columns[c].Name, Type: t.Columns[c].Type, Length: t.Columns[c].Length})
				}
			}
		}
		for _, v := range e.mtm.Catalog().ListViews() {
			for i, col := range e.viewColumns(v.Name) {
				add(viewOID(v), i, catalog.Column{Name: col.Name, Type: col.Type, Length: col.Length})
			}
		}
		return rows
	})
	pg("pg_attrdef", "oid oid, adrelid oid, adnum int, adbin", func(e *MVCCExecutor) (rows [][]any) {
		for _, t := range e.tables() {
			for i, col := range t.Columns {
				if defaultSQL(col) != "" {
					rows = append(rows, []any{defaultOID(t, col), tableOID(t), i + 1, e.defaultDefinition(col)})
				}
			}
		}
		return rows
	})
	pg("pg_type", `oid oid, typname, typnamespace oid, typowner oid, typlen int, typbyval bool, typtype, typcategory, typispreferred bool, typisdefined bool,
		typdelim, typrelid oid, typelem oid, typarray oid, typinput, typoutput, typreceive, typsend, typnotnull bool, typbasetype oid, typtypmod int,
		typndims int, typcollation oid, typdefault, typsubscript, typstorage, typalign, typacl, typmodin, typmodout, typanalyze, typdefaultbin`, func(*MVCCExecutor) (rows [][]any) {
		add := func(oid int, name string, size int, category string, elem, array int) {
			in := name
			if elem != 0 {
				in = "array_"
			}
			kind := "b"
			if category == "P" {
				kind = "p"
			}
			rows = append(rows, []any{oid, name, oidPgCatalog, oidOwner, size, size > 0 && size <= 8, kind, category, false, true, ",", 0, elem, array,
				in + "in", in + "out", in + "recv", in + "send", false, 0, -1, 0, 0, nil, "-", typeStorage(size), "i", nil, "-", "-", "-"})
		}
		for _, t := range pgTypes {
			add(t.oid, t.name, t.size, t.category, 0, t.array)
			if t.array != 0 {
				add(t.array, "_"+t.name, -1, "A", t.oid, 0)
			}
		}
		return rows
	})
	pg("pg_index", `indexrelid oid, indrelid oid, indnatts int, indnkeyatts int, indisunique bool, indnullsnotdistinct bool, indisprimary bool,
		indisexclusion bool, indimmediate bool, indisclustered bool, indisvalid bool, indcheckxmin bool, indisready bool, indislive bool,
		indisreplident bool, indkey vector, indcollation vector, indclass vector, indoption vector, indexprs, indpred`, func(e *MVCCExecutor) (rows [][]any) {
		for _, t := range e.tables() {
			for _, idx := range e.tableIndexes(t) {
				columns := positions(t, idx.Columns)
				zeros := strings.TrimSuffix(strings.Repeat("0 ", len(columns)), " ")
				rows = append(rows, []any{indexOID(idx), tableOID(t), len(columns), len(columns), idx.Unique, false, idx.Constraint && sameSet(columns, primaryKey(t)),
					false, true, false, true, false, true, true, false, numbers(columns, "%s", " "), zeros, zeros, zeros})
			}
			for _, idx := range e.textIndexes(t) {
				columns := positions(t, idx.Columns)
				zeros := strings.TrimSuffix(strings.Repeat("0 ", len(columns)), " ")
				rows = append(rows, []any{textIndexOID(idx), tableOID(t), len(columns), len(columns), false, false, false,
					false, true, false, true, false, true, true, false, numbers(columns, "%s", " "), zeros, zeros, zeros})
			}
		}
		return rows
	})
	pg("pg_constraint", `oid oid, conname, connamespace oid, contype, condeferrable bool, condeferred bool, convalidated bool, conrelid oid, contypid oid,
		conindid oid, conparentid oid, confrelid oid, confupdtype, confdeltype, confmatchtype, conislocal bool, coninhcount int, connoinherit bool,
		conkey vector, confkey vector, conbin`, func(e *MVCCExecutor) (rows [][]any) {
		each(e, func(t *catalog.TableMeta, c constraint) {
			index, parent, update, onDelete, match := 0, 0, " ", " ", " "
			var theirs, check any
			for _, idx := range e.tableIndexes(t) {
				if _, name := catalog.SplitQualified(idx.Name); name == c.name {
					index = indexOID(idx)
				}
			}
			switch c.kind {
			case "f":
				actions := map[string]string{"": "a", "CASCADE": "c", "SET NULL": "n"}
				parent, match = tableOID(c.parent), "s"
				update, onDelete = actions[c.onUpdate], actions[c.onDelete]
				theirs = numbers(c.theirs, "{%s}", ",")
			case "c":
				check = strings.TrimPrefix(c.definition, "CHECK ")
			}
			rows = append(rows, []any{c.oid, c.name, oidPublic, c.kind, false, false, true, tableOID(t), 0, index, 0, parent, update, onDelete, match,
				true, 0, true, numbers(c.columns, "{%s}", ","), theirs, check})
		})
		return rows
	})
	pg("pg_database", `oid oid, datname, datdba oid, encoding int, datlocprovider, datcollate, datctype, daticulocale, datistemplate bool, datallowconn bool,
		datconnlimit int, dattablespace oid, datacl, datfrozenxid int, datminmxid int, datcollversion, daticurules`, func(e *MVCCExecutor) (rows [][]any) {
		for _, name := range e.databases() {
			owner := ""
			if e.session != nil && e.session.dbMgr != nil {
				if info, err := e.session.dbMgr.GetDatabase(name); err == nil {
					owner = info.Owner
				}
			}
			rows = append(rows, []any{objectOID("database", name), name, e.userOID(owner), 6, "c", "C", "C", nil, false, true, -1, 1663, nil, 0, 0})
		}
		return rows
	})
	roles := func(e *MVCCExecutor) (rows [][]any) {
		names, super := e.users()
		for _, name := range names {
			s := super(name)
			rows = append(rows, []any{e.userOID(name), name, s, true, s, s, true, false, -1, nil, false})
		}
		return rows
	}
	const roleColumns = `oid oid, rolname, rolsuper bool, rolinherit bool, rolcreaterole bool, rolcreatedb bool, rolcanlogin bool, rolreplication bool,
		rolconnlimit int, rolvaliduntil, rolbypassrls bool, rolconfig`
	pg("pg_roles", roleColumns, func(e *MVCCExecutor) [][]any {
		return append(roles(e), []any{oidDatabaseOwner, "pg_database_owner", false, true, false, false, false, false, -1, nil, false})
	})
	pg("pg_authid", roleColumns, roles)
	pg("pg_user", "usename, usesysid oid, usecreatedb bool, usesuper bool", func(e *MVCCExecutor) (rows [][]any) {
		names, super := e.users()
		for _, name := range names {
			rows = append(rows, []any{name, e.userOID(name), super(name), super(name)})
		}
		return rows
	})
	pg("pg_tables", "schemaname, tablename, tableowner, tablespace, hasindexes bool, hasrules bool, hastriggers bool, rowsecurity bool", func(e *MVCCExecutor) (rows [][]any) {
		for _, t := range e.tables() {
			rows = append(rows, []any{infoSchema, t.Name, e.ownerOf(t.Owner), nil, len(e.tableIndexes(t)) > 0, false, false, false})
		}
		return rows
	})
	pg("pg_views", "schemaname, viewname, viewowner, definition", func(e *MVCCExecutor) (rows [][]any) {
		for _, v := range e.mtm.Catalog().ListViews() {
			rows = append(rows, []any{infoSchema, v.Name, e.ownerOf(v.Owner), e.viewDefinition(v)})
		}
		return rows
	})
	pg("pg_indexes", "schemaname, tablename, indexname, tablespace, indexdef", func(e *MVCCExecutor) (rows [][]any) {
		for _, t := range e.tables() {
			for _, idx := range e.tableIndexes(t) {
				_, name := catalog.SplitQualified(idx.Name)
				rows = append(rows, []any{infoSchema, t.Name, name, nil, indexDDL(idx, t.Name)})
			}
			for _, idx := range e.textIndexes(t) {
				_, name := catalog.SplitQualified(idx.Name)
				rows = append(rows, []any{infoSchema, t.Name, name, nil, textIndexDDL(idx, t.Name)})
			}
		}
		return rows
	})
	pg("pg_settings", "name, setting, unit, category, short_desc, source", func(e *MVCCExecutor) (rows [][]any) {
		if e.session == nil {
			return nil
		}
		for _, name := range settingNames() {
			value, _ := e.session.Setting(name)
			rows = append(rows, []any{name, value, nil, "", "", "default"})
		}
		return rows
	})
	pg("pg_am", "oid oid, amname, amhandler, amtype", func(*MVCCExecutor) [][]any {
		return [][]any{{2, "heap", "heap_tableam_handler", "t"}, {oidColumnStore, "column", "-", "t"}, {oidGIN, "gin", "ginhandler", "i"}, {403, "btree", "bthandler", "i"}}
	})
	pg("pg_collation", "oid oid, collname, collnamespace oid, collprovider, collisdeterministic bool, collencoding int, collcollate, collctype, collowner oid, collversion", func(*MVCCExecutor) [][]any {
		return [][]any{{950, "C", oidPgCatalog, "c", true, -1, "C", "C", oidOwner}}
	})
	pg("pg_sequence", "seqrelid oid, seqtypid oid, seqstart oid, seqincrement oid, seqmax oid, seqmin oid, seqcache oid, seqcycle bool", func(e *MVCCExecutor) (rows [][]any) {
		for _, s := range e.sequences() {
			rows = append(rows, []any{sequenceOID(e.mtm.Catalog().Database(), s), int(findType(s.Type)), int(s.Start), int(s.Increment), int(s.Max), int(s.Min), 1, s.Cycle})
		}
		return rows
	})
	pg("pg_sequences", "schemaname, sequencename, sequenceowner, data_type, start_value oid, min_value oid, max_value oid, increment_by oid, cycle bool, cache_size oid, last_value oid", func(e *MVCCExecutor) (rows [][]any) {
		for _, s := range e.sequences() {
			var last any
			if row, ok, err := e.sequenceRow(s.Name); ok && err == nil && row[2].Bool {
				last = int(row[0].Int64)
			}
			rows = append(rows, []any{infoSchema, s.Name, e.ownerOf(s.Owner), s.Type, int(s.Start), int(s.Min), int(s.Max), int(s.Increment), s.Cycle, 1, last})
		}
		return rows
	})
	pg("pg_language", "oid oid, lanname, lanowner oid, lanispl bool, lanpltrusted bool, lanplcallfoid oid, laninline oid, lanvalidator oid, lanacl", func(*MVCCExecutor) [][]any {
		return [][]any{{oidSQL, "sql", oidOwner, false, true, 0, 0, 0}, {oidPLpgSQL, "plpgsql", oidOwner, true, true, 0, 0, 0}}
	})
	pg("pg_proc", `oid oid, proname, pronamespace oid, proowner oid, prolang oid, procost float, prorows float, provariadic oid, prosupport, prokind,
		prosecdef bool, proleakproof bool, proisstrict bool, proretset bool, provolatile, proparallel, pronargs int, pronargdefaults int, prorettype oid,
		proargtypes vector, proallargtypes, proargmodes, proargnames, proargdefaults, protrftypes, prosrc, probin, prosqlbody, proconfig, proacl`, (*MVCCExecutor).procRows)
	pg("pg_trigger", `oid oid, tgrelid oid, tgparentid oid, tgname, tgfoid oid, tgtype int, tgenabled, tgisinternal bool, tgconstrrelid oid, tgconstrindid oid,
		tgconstraint oid, tgdeferrable bool, tginitdeferred bool, tgnargs int, tgattr vector, tgargs, tgqual, tgoldtable, tgnewtable`, (*MVCCExecutor).triggerRows)
	pg("pg_rewrite", "oid oid, rulename, ev_class oid, ev_type, ev_enabled, is_instead bool, ev_qual, ev_action", func(e *MVCCExecutor) (rows [][]any) {
		for _, v := range e.mtm.Catalog().ListViews() {
			rows = append(rows, []any{ruleOID(v), "_RETURN", viewOID(v), "1", "O", true})
		}
		return rows
	})
	pg("pg_depend", "classid oid, objid oid, objsubid int, refclassid oid, refobjid oid, refobjsubid int, deptype", (*MVCCExecutor).dependencies)
	pg("pg_tablespace", "oid oid, spcname, spcowner oid, spcacl, spcoptions", func(*MVCCExecutor) [][]any {
		return [][]any{{1663, "pg_default", oidOwner}, {1664, "pg_global", oidOwner}}
	})
	pg("pg_description", "objoid oid, classoid oid, objsubid int, description", func(*MVCCExecutor) [][]any {
		return [][]any{{oidPublic, int(systemOIDs["pg_namespace"]), 0, "standard public schema"}} // pg_dump expects it
	})
	for _, t := range emptySystemTables {
		pg(t[0], t[1], nil)
	}
	// Things that there are none of, but that tools look for.
	pg("pg_matviews", "schemaname, matviewname, matviewowner, tablespace, hasindexes bool, ispopulated bool, definition", nil)
	pg("pg_locks", "locktype, database oid, relation oid, pid int, mode, granted bool", nil)
	for _, name := range []string{"pg_statio_all_tables", "pg_statio_user_tables", "pg_stat_all_tables", "pg_stat_user_tables"} {
		pg(name, "relid oid, schemaname, relname", func(e *MVCCExecutor) (rows [][]any) {
			for _, t := range e.tables() {
				rows = append(rows, []any{tableOID(t), infoSchema, t.Name})
			}
			return rows
		})
	}
	pg("pg_stat_activity", "datid oid, datname, pid int, usename, application_name, state, query", nil)
}
