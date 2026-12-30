package exec

import (
	"maps"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/auth"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/fts"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/parse"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
)

// The parts of pg_catalog from which pg_dump learns how to make sequences,
// functions, triggers, views and privileges again.

const (
	oidDatabaseOwner = 6171 // the role that owns the schema public
	oidSQL           = 14
	oidPLpgSQL       = 13684
	oidVoid          = 2278
	oidTrigger       = 2279
	oidColumnStore   = 3 // our access method for USING COLUMN
	oidGIN           = 2742
)

// sequences returns the sequences of the current database, including those of
// AUTO_INCREMENT columns, whose ID is 0.
func (e *MVCCExecutor) sequences() []catalog.Sequence {
	list := e.mtm.Catalog().ListSequences()
	for _, t := range e.tables() {
		for _, col := range t.Columns {
			if !col.AutoIncrement {
				continue
			}
			s := catalog.Sequence{Name: serialName(t, col), Owner: t.Owner, Type: "bigint", Start: 1, Increment: 1, Min: 1, TableID: t.ID, Column: col.Name}
			if col.Type == catalog.TypeInt32 {
				s.Type = "integer"
				if col.Length == catalog.SmallInt {
					s.Type = "smallint"
				}
			}
			_, s.Max = typeBounds(s.Type)
			list = append(list, s)
		}
	}
	return list
}

func sequenceOID(database string, s catalog.Sequence) int {
	if s.ID != 0 {
		return 16384 + s.ID
	}
	return objectOID("sequence", catalog.Qualify(database, s.Name))
}

// ownerOf returns the name of the owner of something. What belongs to nobody
// counts as the current user's, since tools expect an owner.
func (e *MVCCExecutor) ownerOf(name string) string {
	if name == "" || e.userCat != nil && !e.userCat.UserExists(name) {
		return e.userName()
	}
	return name
}

// roleName returns the name of the user with an OID.
func (e *MVCCExecutor) roleName(oid string) string {
	n, _ := strconv.Atoi(oid)
	if n == oidDatabaseOwner {
		return "pg_database_owner"
	}
	names, _ := e.users()
	for _, name := range names {
		if e.userOID(name) == n {
			return name
		}
	}
	return "unknown (OID=" + oid + ")"
}

func aclItem(grantee, rights, grantor string) string {
	quote := func(name string) string {
		if token.QuoteName(name) != name {
			return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
		}
		return name
	}
	item := quote(grantee) + "=" + rights + "/" + quote(grantor)
	if strings.ContainsAny(item, `"\,{} `) {
		return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(item) + `"`
	}
	return item
}

const allTableRights = "arwdDxt"

// tableACL returns the privileges on a table as PostgreSQL writes them, or nil if
// only the owner has any.
func (e *MVCCExecutor) tableACL(t *catalog.TableMeta) any {
	if e.userCat == nil {
		return nil
	}
	owner := e.ownerOf(t.Owner)
	items := []string{aclItem(owner, allTableRights, owner)}
	names, _ := e.users()
	for _, name := range names {
		user, err := e.userCat.GetUser(name)
		if err != nil || name == owner {
			continue
		}
		rights := ""
		for _, p := range []struct {
			priv   auth.Priv
			letter string
		}{{auth.PrivInsert, "a"}, {auth.PrivSelect, "r"}, {auth.PrivUpdate, "w"}, {auth.PrivDelete, "d"}} {
			if has := user.Privileges[t.QualifiedName()]; slices.Contains(has, p.priv) || slices.Contains(has, auth.PrivAll) {
				rights += p.letter
			}
		}
		if rights != "" {
			items = append(items, aclItem(name, rights, owner))
		}
	}
	if len(items) == 1 {
		return nil
	}
	return "{" + strings.Join(items, ",") + "}"
}

// defaultACL evaluates ACLDEFAULT: the privileges that there are if none were
// granted or revoked.
func (e *MVCCExecutor) defaultACL(kind, owner string) string {
	name := e.roleName(owner)
	all := map[string]string{"r": allTableRights, "s": "rwU", "f": "X", "n": "UC", "d": "CTc", "l": "U", "T": "U"}[kind]
	if all == "" {
		return "{}"
	}
	items := []string{aclItem(name, all, name)}
	if public := map[string]string{"f": "X", "d": "Tc", "l": "U", "T": "U"}[kind]; public != "" {
		items = append([]string{"=" + public + "/" + name}, items...)
	}
	return "{" + strings.Join(items, ",") + "}"
}

func (e *MVCCExecutor) routines() []*catalog.ProcedureMeta {
	if e.procCat == nil {
		return nil
	}
	list := append(e.procCat.ListFunctions(), e.procCat.ListProcedures()...)
	sort.SliceStable(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	return list
}

func routineOID(m *catalog.ProcedureMeta) int {
	return objectOID(m.Type.String(), catalog.Qualify(m.Database, m.Name))
}

func (e *MVCCExecutor) routineByOID(oid string) *catalog.ProcedureMeta {
	for _, m := range e.routines() {
		if strconv.Itoa(routineOID(m)) == oid {
			return m
		}
	}
	return nil
}

func typeNameOf(t catalog.DataType) string { return sqlTypeName(catalog.Column{Type: t}) }

// routineArguments returns the parameters of a function as SQL.
func (e *MVCCExecutor) routineArguments(m *catalog.ProcedureMeta, defaults bool) string {
	parts := make([]string, len(m.Params))
	for i, p := range m.Params {
		part := typeNameOf(p.Type)
		if p.Name != "" {
			part = token.QuoteName(p.Name) + " " + part
		}
		if p.Mode != catalog.ParamModeIn || m.Type == catalog.ProcTypeProcedure {
			part = p.Mode.String() + " " + part
		}
		if defaults && p.HasDefault {
			part += " DEFAULT " + e.withSchema(p.DefaultExpr)
		}
		parts[i] = part
	}
	return strings.Join(parts, ", ")
}

func resultName(m *catalog.ProcedureMeta) any {
	switch {
	case m.Type == catalog.ProcTypeProcedure:
		return nil
	case m.ReturnType == catalog.TypeTrigger:
		return "trigger"
	case m.Void:
		return "void"
	}
	return typeNameOf(m.ReturnType)
}

func (e *MVCCExecutor) procRows() (rows [][]any) {
	for _, m := range e.routines() {
		kind, returns, language := "f", oidVoid, oidPLpgSQL
		if m.Type == catalog.ProcTypeProcedure {
			kind = "p"
		} else if m.ReturnType == catalog.TypeTrigger {
			returns = oidTrigger
		} else if !m.Void {
			returns, _ = typeOID(catalog.Column{Type: m.ReturnType})
		}
		if m.Language == "sql" {
			language = oidSQL
		}
		var in, names, modes, all []string
		defaults, out := 0, false
		for _, p := range m.Params {
			oid, _ := typeOID(catalog.Column{Type: p.Type})
			all, names = append(all, strconv.Itoa(oid)), append(names, token.QuoteName(p.Name))
			modes = append(modes, map[catalog.ParamMode]string{catalog.ParamModeIn: "i", catalog.ParamModeOut: "o", catalog.ParamModeInOut: "b"}[p.Mode])
			if p.Mode != catalog.ParamModeOut || m.Type == catalog.ProcTypeProcedure {
				in = append(in, strconv.Itoa(oid))
			}
			out = out || p.Mode != catalog.ParamModeIn
			if p.HasDefault {
				defaults++
			}
		}
		array := func(items []string, given bool) any {
			if !given {
				return nil
			}
			return "{" + strings.Join(items, ",") + "}"
		}
		rows = append(rows, []any{routineOID(m), m.Name, oidPublic, e.userOID(m.Owner), language, 100.0, 0.0, 0, "-", kind, false, false, m.Strict, false,
			"v", "u", len(in), defaults, returns, strings.Join(in, " "), array(all, out), array(modes, out), array(names, len(names) > 0), nil, nil, m.Body})
	}
	return rows
}

func (e *MVCCExecutor) eachTrigger(fn func(t *catalog.TableMeta, trigger *catalog.TriggerMeta)) {
	if e.session == nil || e.session.triggerCat == nil {
		return
	}
	for _, t := range e.tables() {
		for _, trigger := range e.session.triggerCat.GetTriggersForTable(t.QualifiedName()) {
			fn(t, trigger)
		}
	}
}

func triggerOID(t *catalog.TriggerMeta) int { return objectOID("trigger", t.TableName+"."+t.Name) }

func (e *MVCCExecutor) triggerRows() (rows [][]any) {
	e.eachTrigger(func(t *catalog.TableMeta, trigger *catalog.TriggerMeta) {
		function := 0
		for _, m := range e.routines() {
			if m.Type == catalog.ProcTypeFunction && strings.EqualFold(m.Name, trigger.FunctionName) {
				function = routineOID(m)
			}
		}
		kind := 0 // see pg_trigger.h
		if trigger.ForEachRow {
			kind |= 1
		}
		switch trigger.Timing {
		case catalog.TriggerBefore:
			kind |= 2
		case catalog.TriggerInsteadOf:
			kind |= 64
		}
		for _, event := range triggerEvents(trigger) {
			kind |= map[catalog.TriggerEvent]int{catalog.TriggerInsert: 4, catalog.TriggerDelete: 8, catalog.TriggerUpdate: 16}[event]
		}
		enabled := "O"
		if !trigger.Enabled {
			enabled = "D"
		}
		rows = append(rows, []any{triggerOID(trigger), tableOID(t), 0, trigger.Name, function, kind, enabled, false, 0, 0, 0, false, false, 0, "", "", orNil(trigger.When)})
	})
	return rows
}

func triggerEvents(t *catalog.TriggerMeta) []catalog.TriggerEvent {
	if len(t.Events) == 0 {
		return []catalog.TriggerEvent{t.Event}
	}
	return t.Events
}

func (e *MVCCExecutor) triggerDefinition(oid string) (definition string) {
	e.eachTrigger(func(table *catalog.TableMeta, t *catalog.TriggerMeta) {
		if strconv.Itoa(triggerOID(t)) != oid {
			return
		}
		var events []string
		for _, event := range triggerEvents(t) {
			events = append(events, event.String())
		}
		each := "STATEMENT"
		if t.ForEachRow {
			each = "ROW"
		}
		when := ""
		if t.When != "" {
			row := strings.NewReplacer(`"NEW".`, "new.", `"OLD".`, "old.", `"new".`, "new.", `"old".`, "old.")
			when = "WHEN (" + row.Replace(e.withSchema(t.When)) + ") "
		}
		definition = "CREATE TRIGGER " + token.QuoteName(t.Name) + " " + t.Timing.String() + " " + strings.Join(events, " OR ") + " ON public." +
			token.QuoteName(table.Name) + " FOR EACH " + each + " " + when + "EXECUTE FUNCTION " + e.schemaPrefix() + token.QuoteName(t.FunctionName) + "()"
	})
	return definition
}

// schemaPrefix is what definitions have to put in front of names: nothing, unless
// the client has taken the schema public out of its search_path. pg_dump does
// that, and its output would otherwise not work with PostgreSQL.
func (e *MVCCExecutor) schemaPrefix() string {
	if e.session != nil {
		if path, err := e.session.Setting("search_path"); err == nil && !strings.Contains(strings.ToLower(path), infoSchema) {
			return infoSchema + "."
		}
	}
	return ""
}

// withSchema returns a query or expression with the schema in front of the names
// of tables and of our functions, if they need it.
func (e *MVCCExecutor) withSchema(sql string) string {
	prefix := e.schemaPrefix()
	if prefix == "" {
		return sql
	}
	names, err := parse.Names(sql)
	if err != nil {
		return sql
	}
	var b strings.Builder
	from := 0
	slices.SortFunc(names, func(a, b parse.Name) int { return a.Pos - b.Pos })
	for _, n := range names {
		if n.Pos < from || n.End > len(sql) {
			continue
		}
		name := sql[n.Pos:n.End]
		plain := strings.ReplaceAll(strings.Trim(name, `"`), `""`, `"`)
		if n.Function {
			if e.procCat == nil || !e.procCat.FunctionExists(plain) {
				continue
			}
		} else if _, system := virtualTable(plain); system {
			if _, err := e.mtm.Catalog().GetTable(plain); err != nil {
				continue
			}
		}
		b.WriteString(sql[from:n.Pos])
		b.WriteString(prefix)
		from = n.Pos
	}
	b.WriteString(sql[from:])
	return b.String()
}

func (e *MVCCExecutor) viewDefinition(v *catalog.View) string {
	query := e.withSchema(v.Query)
	if len(v.Columns) > 0 {
		query = "SELECT * FROM (" + query + ") AS " + token.QuoteName(v.Name) + "(" + quoteNames(v.Columns) + ")"
	}
	return query + ";"
}

func ruleOID(v *catalog.View) int { return objectOID("rule", catalog.Qualify(v.Database, v.Name)) }

// dependencies returns what pg_dump needs to know to write things in an order in
// which they can be made.
func (e *MVCCExecutor) dependencies() (rows [][]any) {
	class, rule, def := int(systemOIDs["pg_class"]), int(systemOIDs["pg_rewrite"]), int(systemOIDs["pg_attrdef"])
	tables, cat := e.tables(), e.mtm.Catalog()
	sequences := make(map[string]int)
	for _, s := range e.sequences() {
		oid := sequenceOID(cat.Database(), s)
		sequences[strings.ToLower(s.Name)] = oid
		for _, t := range tables {
			i := slices.IndexFunc(t.Columns, func(col catalog.Column) bool { return col.Name == s.Column })
			if t.ID != s.TableID || i < 0 {
				continue
			}
			kind := "a"
			if s.ID == 0 {
				kind = "i"
			}
			rows = append(rows, []any{class, oid, 0, class, tableOID(t), i + 1, kind})
		}
	}
	for _, t := range tables {
		for i, col := range t.Columns {
			if defaultSQL(col) == "" {
				continue
			}
			rows = append(rows, []any{def, defaultOID(t, col), 0, class, tableOID(t), i + 1, "a"})
			if name := e.sequenceOfDefault(col); sequences[strings.ToLower(name)] != 0 {
				rows = append(rows, []any{def, defaultOID(t, col), 0, class, sequences[strings.ToLower(name)], 0, "n"})
			}
		}
	}
	con, trig, proc := int(systemOIDs["pg_constraint"]), int(systemOIDs["pg_trigger"]), int(systemOIDs["pg_proc"])
	for _, t := range tables {
		indexes := make(map[string]int) // those that no constraint made
		for _, idx := range e.tableIndexes(t) {
			_, name := catalog.SplitQualified(idx.Name)
			indexes[name] = indexOID(idx)
		}
		for _, c := range e.constraints(t) {
			for _, i := range c.columns {
				rows = append(rows, []any{con, c.oid, 0, class, tableOID(t), i + 1, "a"})
			}
			if index := indexes[c.name]; index != 0 && c.kind != "f" {
				rows = append(rows, []any{class, index, 0, con, c.oid, 0, "i"})
				delete(indexes, c.name)
			}
			if c.kind != "f" {
				continue
			}
			for _, i := range c.theirs {
				rows = append(rows, []any{con, c.oid, 0, class, tableOID(c.parent), i + 1, "n"})
			}
			for _, idx := range e.tableIndexes(c.parent) {
				if _, name := catalog.SplitQualified(idx.Name); name == c.parentKey {
					rows = append(rows, []any{con, c.oid, 0, class, indexOID(idx), 0, "n"})
				}
			}
		}
		for _, name := range slices.Sorted(maps.Keys(indexes)) {
			rows = append(rows, []any{class, indexes[name], 0, class, tableOID(t), 0, "a"})
		}
		for _, idx := range e.textIndexes(t) {
			rows = append(rows, []any{class, textIndexOID(idx), 0, class, tableOID(t), 0, "a"})
		}
	}
	for _, row := range e.triggerRows() {
		rows = append(rows, []any{trig, row[0], 0, class, row[1], 0, "a"})
		if function := row[4]; function != 0 {
			rows = append(rows, []any{trig, row[0], 0, proc, function, 0, "n"})
		}
	}
	for _, v := range cat.ListViews() {
		rows = append(rows, []any{rule, ruleOID(v), 0, class, viewOID(v), 0, "i"})
		view := e.view(v.Name)
		if view == nil {
			continue
		}
		reads, ctes := make(map[string]bool), make(map[string]bool)
		collectReads(reflect.ValueOf(view.Query), reads, ctes)
		names := make([]string, 0, len(reads))
		for name := range reads {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			if t, err := cat.GetTable(name); err == nil {
				rows = append(rows, []any{rule, ruleOID(v), 0, class, tableOID(t), 0, "n"})
			} else if other := cat.GetView(name); other != nil {
				rows = append(rows, []any{rule, ruleOID(v), 0, class, viewOID(other), 0, "n"})
			}
		}
	}
	return rows
}

// defaultDefinition is the default of a column for pg_get_expr.
func (e *MVCCExecutor) defaultDefinition(col catalog.Column) string {
	def := defaultSQL(col)
	if name := e.sequenceOfDefault(col); name != "" {
		quoted := e.schemaPrefix() + token.QuoteName(name)
		return "nextval('" + strings.ReplaceAll(quoted, "'", "''") + "'::regclass)"
	}
	if col.DefaultExpr == "" { // a value
		return def
	}
	return e.withSchema(def)
}

func defaultOID(t *catalog.TableMeta, col catalog.Column) int {
	return objectOID("default", t.QualifiedName()+"."+col.Name)
}

// textIndexes returns the full-text indexes of a table.
func (e *MVCCExecutor) textIndexes(t *catalog.TableMeta) []fts.IndexMeta {
	if e.ftsMgr == nil {
		return nil
	}
	var list []fts.IndexMeta
	for _, idx := range e.ftsMgr.ListIndexes() {
		if idx.TableName == t.QualifiedName() {
			list = append(list, idx)
		}
	}
	slices.SortFunc(list, func(a, b fts.IndexMeta) int { return strings.Compare(a.Name, b.Name) })
	return list
}

func textIndexOID(idx fts.IndexMeta) int { return objectOID("index", idx.Name) }

func textIndexDDL(idx fts.IndexMeta, table string) string {
	_, name := catalog.SplitQualified(idx.Name)
	return "CREATE FULLTEXT INDEX " + token.QuoteName(name) + " ON public." + token.QuoteName(table) + " (" + quoteNames(idx.Columns) + ")"
}

// findTextIndex returns a full-text index of the current database, or nil.
func (e *MVCCExecutor) findTextIndex(name string) *fts.IndexMeta {
	if e.ftsMgr == nil {
		return nil
	}
	for _, idx := range e.ftsMgr.ListIndexes() {
		if idx.Name == e.ftsIndexName(name) {
			return &idx
		}
	}
	return nil
}
