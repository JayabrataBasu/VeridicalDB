package exec

import (
	"cmp"
	"errors"
	"math"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/btree"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/planner"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// Where the rows of a statement come from: a stored table, read through an index
// if possible, or a CTE, a view or a system table, whose rows are in memory.

// selectSource is one or more tables of a FROM clause.
type selectSource struct {
	schema *catalog.Schema
	meta   *catalog.TableMeta // of a stored table; then there are no rows here
	rows   [][]catalog.Value
	tagged bool // whether each row has its RID as an additional, last value
}

// newSource returns the rows of one table, whose columns are also known by the
// alias or, if it has none, by its name.
func newSource(table, alias string, schema *catalog.Schema, rows [][]catalog.Value) *selectSource {
	src := &selectSource{schema: &catalog.Schema{Columns: schema.Columns}, rows: rows}
	for i, col := range schema.Columns {
		src.schema.AddName(col.Name, i)
		if alias != "" {
			src.schema.AddName(alias+"."+col.Name, i)
			continue
		}
		src.schema.AddName(table+"."+col.Name, i)
		if _, base, ok := strings.Cut(table, "."); ok { // of a system table
			src.schema.AddName(base+"."+col.Name, i)
		}
	}
	return src
}

// maxSeries limits the rows of GENERATE_SERIES, which are kept in memory.
const maxSeries = 10_000_000

// tableFunction returns the rows of a function in a FROM clause.
func (e *MVCCExecutor) tableFunction(fn *ast.TableFunction, tx *txn.Transaction) (*selectSource, error) {
	schema := &catalog.Schema{Columns: e.newTyper(nil).functionColumns(fn, &catalog.Schema{})}
	rows, err := e.setRows(fn, nil, nil, tx)
	if err != nil {
		return nil, err
	}
	if fn.Ordinality {
		for i := range rows {
			rows[i] = append(rows[i], catalog.NewInt64(int64(i+1)))
		}
	}
	return &selectSource{schema: schema, rows: rows}, nil
}

// setRows evaluates a function that returns rows, whose arguments may use a row.
func (e *MVCCExecutor) setRows(fn *ast.TableFunction, outer *catalog.Schema, row []catalog.Value, tx *txn.Transaction) ([][]catalog.Value, error) {
	var rows [][]catalog.Value
	eval := func(x ast.Expression) (catalog.Value, error) { return e.evalExpr(x, outer, row, tx) }
	args := fn.Args
	if fn.Name == "PG_OPTIONS_TO_TABLE" {
		return nil, nil // nothing has any
	}
	if fn.Name == "GENERATE_SUBSCRIPTS" { // of an array: 1 to its length
		if len(args) != 2 {
			return nil, sqlstate.Errorf(sqlstate.UndefinedFunction, "generate_subscripts needs 2 arguments, not %d", len(args))
		}
		length := &ast.FunctionExpr{Name: "ARRAY_LENGTH", Args: args}
		args = []ast.Expression{&ast.LiteralExpr{Value: catalog.NewInt64(1)}, length}
	}
	if fn.Name != "UNNEST" {
		if len(args) != 2 && len(args) != 3 {
			return nil, sqlstate.Errorf(sqlstate.UndefinedFunction, "generate_series needs 2 or 3 arguments, not %d", len(args))
		}
		bounds := []int64{0, 0, 1} // from, to and step
		for i, arg := range args {
			v, err := eval(arg)
			if err != nil {
				return nil, err
			}
			if v.IsNull {
				return nil, nil
			}
			if bounds[i], err = intArgument(v); err != nil {
				return nil, err
			}
		}
		from, to, step := bounds[0], bounds[1], bounds[2]
		if step == 0 {
			return nil, badArgument("the step of generate_series cannot be 0")
		}
		for n := from; step > 0 && n <= to || step < 0 && n >= to; n += step {
			if len(rows) == maxSeries {
				return nil, sqlstate.Errorf("54000", "generate_series would return more than %d rows", maxSeries)
			}
			rows = append(rows, []catalog.Value{catalog.NewInt64(n)})
			if step > 0 && n > math.MaxInt64-step || step < 0 && n < math.MinInt64-step {
				break
			}
		}
		return rows, nil
	}

	if outer == nil {
		outer = &catalog.Schema{}
	}
	schema := &catalog.Schema{Columns: e.newTyper(nil).functionColumns(&ast.TableFunction{Name: fn.Name, Args: args}, outer)}
	for i, arg := range args { // UNNEST: one column for each array
		var items []catalog.Value
		if x, ok := arg.(*ast.FunctionExpr); ok && x.Name == "ARRAY" {
			for _, item := range x.Args {
				v, err := eval(item)
				if err != nil {
					return nil, err
				}
				items = append(items, v)
			}
		} else {
			v, err := eval(arg)
			if err != nil {
				return nil, err
			}
			if !v.IsNull {
				if items, err = parseArray(v.String()); err != nil {
					return nil, err
				}
			}
		}
		for n, item := range items {
			if n == len(rows) {
				row := make([]catalog.Value, len(args))
				for c, col := range schema.Columns {
					row[c] = catalog.Null(col.Type)
				}
				rows = append(rows, row)
			}
			v, err := coerceValueMVCC(item, schema.Columns[i].Type)
			if err != nil {
				return nil, err
			}
			rows[n][i] = v
		}
	}
	return rows, nil
}

// source finds what a name in a FROM clause means.
func (e *MVCCExecutor) source(name, alias string, tx *txn.Transaction) (*selectSource, error) {
	e.cteMu.RLock()
	cte, ok := e.cteData[name]
	e.cteMu.RUnlock()
	if ok {
		return newSource(name, alias, cteResultSchema(cte), cte.Rows), nil
	}
	if meta, ok := virtualTable(name); ok {
		rows, err := e.virtualRows(name)
		return newSource(name, alias, meta.Schema, rows), err
	}
	meta, err := e.mtm.Catalog().GetTable(name)
	if err == nil {
		src := newSource(meta.Name, alias, meta.Schema, nil)
		if name != meta.Name && alias == "" {
			for i, col := range meta.Schema.Columns {
				src.schema.AddName(name+"."+col.Name, i)
			}
		}
		src.meta = meta
		return src, nil
	}
	if view := e.view(name); view != nil {
		result, err := e.viewResult(view, tx)
		if err != nil {
			return nil, err
		}
		return newSource(name, alias, cteResultSchema(result), result.Rows), nil
	}
	if row, ok, err := e.sequenceRow(name); ok {
		return newSource(name, alias, &catalog.Schema{Columns: sequenceColumns}, [][]catalog.Value{row}), err
	}
	return nil, err
}

// scan calls fn for every row of a source for which where, if given, is true.
func (e *MVCCExecutor) scan(src *selectSource, where ast.Expression, tx *txn.Transaction, fn func(rid storage.RID, row []catalog.Value) (bool, error)) error {
	matching := func(rid storage.RID, row []catalog.Value) (bool, error) {
		if where != nil {
			if match, err := e.evalCondition(where, src.schema, row, tx); err != nil || !match {
				return true, err
			}
		}
		return fn(rid, row)
	}
	if src.meta == nil {
		for _, row := range src.rows {
			if cont, err := matching(storage.RID{}, row); err != nil || !cont {
				return err
			}
		}
		return nil
	}
	each := func(fn func(rid storage.RID, row []catalog.Value) (bool, error)) error {
		if lookup := e.findLookup(src.meta, src.schema, where, tx); lookup != nil {
			rids, err := e.runLookup(lookup)
			if err != nil {
				return err
			}
			return e.fetchRows(src, rids, tx, fn)
		}
		return e.mtm.Scan(src.meta.Name, tx, func(row *catalog.MVCCRow) (bool, error) {
			return fn(row.RID, src.tag(row.RID, row.Values))
		})
	}
	if !e.readFirst {
		return each(matching)
	}
	type item struct {
		rid storage.RID
		row []catalog.Value
	}
	var items []item
	err := each(func(rid storage.RID, row []catalog.Value) (bool, error) {
		items = append(items, item{rid, row})
		return true, nil
	})
	if err != nil {
		return err
	}
	for _, it := range items {
		if cont, err := matching(it.rid, it.row); err != nil || !cont {
			return err
		}
	}
	return nil
}

// fetchRows calls fn for those of the rows found in an index that tx can see.
func (e *MVCCExecutor) fetchRows(src *selectSource, rids []storage.RID, tx *txn.Transaction, fn func(rid storage.RID, row []catalog.Value) (bool, error)) error {
	for _, rid := range rids {
		row, err := e.fetchVersion(src.meta, rid)
		if err != nil {
			return err
		}
		if row == nil || !txn.IsVisible(row.Header, tx.Snapshot, e.mtm.TxnManager(), tx.ID) {
			continue
		}
		if cont, err := fn(row.RID, src.tag(row.RID, row.Values)); err != nil || !cont {
			return err
		}
	}
	return nil
}

// fetchVersion returns a row version that an index led to, or nil if VACUUM has
// removed it since.
func (e *MVCCExecutor) fetchVersion(meta *catalog.TableMeta, rid storage.RID) (*catalog.MVCCRow, error) {
	row, err := e.mtm.ForDatabase(meta.Database).FetchWithMVCC(meta.Name, rid)
	if errors.Is(err, storage.ErrEmptySlot) {
		return nil, nil
	}
	return row, err
}

// rowsOf returns the rows of a source for which where, if given, is true.
func (e *MVCCExecutor) rowsOf(src *selectSource, where ast.Expression, tx *txn.Transaction) ([][]catalog.Value, error) {
	if src.meta == nil && where == nil {
		return src.rows, nil
	}
	var rows [][]catalog.Value
	err := e.scan(src, where, tx, func(_ storage.RID, row []catalog.Value) (bool, error) {
		rows = append(rows, row)
		return true, nil
	})
	return rows, err
}

// indexLookup is a search in an index: for some keys, or for a range.
type indexLookup struct {
	index    string
	keys     [][]byte
	from, to []byte // both nil if keys are given
}

// splitAnd returns the conditions that all must be true for x to be.
func splitAnd(x ast.Expression) []ast.Expression {
	if x == nil {
		return nil
	}
	if b, ok := x.(*ast.BinaryExpr); ok && b.Op == token.TOKEN_AND {
		return append(splitAnd(b.Left), splitAnd(b.Right)...)
	}
	return []ast.Expression{x}
}

func joinAnd(list []ast.Expression) ast.Expression {
	var all ast.Expression
	for _, x := range list {
		if all == nil {
			all = x
		} else {
			all = &ast.BinaryExpr{Left: all, Op: token.TOKEN_AND, Right: x}
		}
	}
	return all
}

// constant returns the value of an expression that is the same for every row.
func (e *MVCCExecutor) constant(x ast.Expression, tx *txn.Transaction) (catalog.Value, bool) {
	if lit, ok := x.(*ast.LiteralExpr); ok {
		return lit.Value, true
	}
	ok := true
	visitExpr(x, func(x ast.Expression) {
		switch x := x.(type) {
		case *ast.LiteralExpr, *ast.BinaryExpr, *ast.CastExpr, *ast.CaseExpr, *ast.IsNullExpr, *ast.UnaryExpr:
		case *ast.FunctionExpr:
			ok = ok && !isAggregateName(x.Name) && !isVolatile(x.Name) && e.userFunction(x.Name) == nil
		case *ast.SubqueryExpr:
			ok = ok && !e.usesOuterColumns(x.Query)
		default:
			ok = false
		}
	})
	if !ok {
		return catalog.Value{}, false
	}
	v, err := e.evalExpr(x, nil, nil, tx)
	return v, err == nil // if not, the error is reported for the first row
}

// usesOuterColumns reports whether a subquery may refer to columns of the query
// around it.
func (e *MVCCExecutor) usesOuterColumns(query *ast.SelectStmt) bool {
	_, err := e.newTyper(nil).selectColumns(query)
	return err != nil
}

// flipped returns the operator for the operands in the other order.
func flipped(op token.TokenType) token.TokenType {
	switch op {
	case token.TOKEN_LT:
		return token.TOKEN_GT
	case token.TOKEN_GT:
		return token.TOKEN_LT
	case token.TOKEN_LE:
		return token.TOKEN_GE
	case token.TOKEN_GE:
		return token.TOKEN_LE
	}
	return op
}

const maxLookupKeys = 10000

// findLookup finds a search in an index that leads to every row for which where
// is true, and maybe others. It returns nil if there is none.
func (e *MVCCExecutor) findLookup(meta *catalog.TableMeta, schema *catalog.Schema, where ast.Expression, tx *txn.Transaction) *indexLookup {
	if e.indexMgr == nil || where == nil {
		return nil
	}
	indexes := e.indexMgr.ListIndexes(meta.QualifiedName())
	if len(indexes) == 0 {
		return nil
	}
	type bound struct {
		op    token.TokenType
		value catalog.Value
	}
	equal := make(map[int][]catalog.Value) // by column, the values it must have one of
	ranges := make(map[int][]bound)
	column := func(x ast.Expression) int {
		if ref, ok := x.(*ast.ColumnRef); ok {
			_, i := schema.ColumnByName(ref.Name)
			return i
		}
		return -1
	}
	add := func(i int, op token.TokenType, x ast.Expression) {
		v, ok := e.constant(x, tx)
		if i < 0 || !ok {
			return
		}
		if op != token.TOKEN_EQ {
			ranges[i] = append(ranges[i], bound{op, v})
		} else if _, ok := equal[i]; !ok || len(equal[i]) > 1 {
			equal[i] = []catalog.Value{v}
		}
	}
	for _, x := range splitAnd(where) {
		switch x := x.(type) {
		case *ast.BinaryExpr:
			switch x.Op {
			case token.TOKEN_EQ, token.TOKEN_LT, token.TOKEN_LE, token.TOKEN_GT, token.TOKEN_GE:
				if i := column(x.Left); i >= 0 {
					add(i, x.Op, x.Right)
				} else if i := column(x.Right); i >= 0 {
					add(i, flipped(x.Op), x.Left)
				}
			}
		case *ast.BetweenExpr:
			if i := column(x.Expr); i >= 0 && !x.Not {
				add(i, token.TOKEN_GE, x.Low)
				add(i, token.TOKEN_LE, x.High)
			}
		case *ast.InExpr:
			i := column(x.Left)
			if _, ok := equal[i]; i < 0 || ok || x.Not {
				continue
			}
			if values, ok := e.constantList(x, tx); ok && len(values) <= maxLookupKeys {
				equal[i] = values
			}
		}
	}
	if len(equal) == 0 && len(ranges) == 0 {
		return nil
	}

	position := func(name string) int {
		_, i := meta.Schema.ColumnByName(name)
		return i
	}
	var best *btree.IndexMeta
	for _, idx := range indexes {
		usable := true
		for _, name := range idx.Columns {
			values, ok := equal[position(name)]
			usable = usable && ok && (len(values) == 1 || len(idx.Columns) == 1)
		}
		if usable && (best == nil || idx.Unique && !best.Unique || idx.Unique == best.Unique && len(idx.Columns) > len(best.Columns)) {
			best = idx
		}
	}
	if best != nil {
		if keys, ok := lookupKeys(best, meta, func(i int) []catalog.Value { return equal[i] }); ok {
			return &indexLookup{index: best.Name, keys: keys}
		}
	}
	for _, idx := range indexes {
		if len(idx.Columns) != 1 {
			continue
		}
		col := meta.Schema.Columns[position(idx.Columns[0])]
		lookup := &indexLookup{index: idx.Name}
		for _, b := range ranges[position(idx.Columns[0])] {
			key, ok := encodeLookupKey(col, b.value)
			if !ok {
				continue
			}
			if b.op == token.TOKEN_GT || b.op == token.TOKEN_GE {
				lookup.from = key
			} else {
				lookup.to = key
			}
		}
		if lookup.from != nil || lookup.to != nil {
			return lookup
		}
	}
	return nil
}

// constantList returns the values that an IN condition allows.
func (e *MVCCExecutor) constantList(in *ast.InExpr, tx *txn.Transaction) ([]catalog.Value, bool) {
	if in.Subquery != nil {
		if tx == nil || e.usesOuterColumns(in.Subquery) {
			return nil, false
		}
		answer, err := e.subquery(in.Subquery, nil, nil, tx)
		if err != nil || len(answer.Columns) != 1 || len(answer.Rows) > maxLookupKeys {
			return nil, false
		}
		values := make([]catalog.Value, len(answer.Rows))
		for i, row := range answer.Rows {
			values[i] = row[0]
		}
		return values, true
	}
	if in.Array != nil {
		v, ok := e.constant(in.Array, tx)
		if !ok || v.IsNull {
			return nil, false
		}
		values, err := parseArray(v.String())
		return values, err == nil
	}
	values := make([]catalog.Value, len(in.Values))
	for i, x := range in.Values {
		var ok bool
		if values[i], ok = e.constant(x, tx); !ok {
			return nil, false
		}
	}
	return values, true
}

// lookupKeys encodes the keys to search an index for. A NULL is equal to
// nothing, so it needs no search.
func lookupKeys(idx *btree.IndexMeta, meta *catalog.TableMeta, values func(column int) []catalog.Value) ([][]byte, bool) {
	parts := make([][][]byte, len(idx.Columns))
	for i, name := range idx.Columns {
		col, position := meta.Schema.ColumnByName(name)
		if col == nil {
			return nil, false
		}
		for _, v := range values(position) {
			if v.IsNull {
				continue
			}
			key, ok := encodeLookupKey(*col, v)
			if !ok {
				return nil, false
			}
			parts[i] = append(parts[i], key)
		}
		if len(parts[i]) == 0 {
			return nil, true
		}
	}
	if len(parts) == 1 {
		seen := make(map[string]bool, len(parts[0]))
		var keys [][]byte
		for _, key := range parts[0] {
			if !seen[string(key)] {
				seen[string(key)] = true
				keys = append(keys, key)
			}
		}
		return keys, true
	}
	key := make([][]byte, len(parts))
	for i := range parts {
		key[i] = parts[i][0]
	}
	return [][]byte{btree.EncodeCompositeKey(key...)}, true
}

func encodeLookupKey(col catalog.Column, v catalog.Value) ([]byte, bool) {
	if v.Type == catalog.TypeText && col.Type != catalog.TypeText {
		var err error
		if v, err = ParseText(v.Text, col.Type); err != nil {
			return nil, false
		}
	}
	return planner.IndexKey(&catalog.Schema{Columns: []catalog.Column{col}}, col.Name, v)
}

func (e *MVCCExecutor) runLookup(lookup *indexLookup) ([]storage.RID, error) {
	var rids []storage.RID
	var err error
	if lookup.from != nil || lookup.to != nil {
		rids, err = e.indexMgr.SearchRange(lookup.index, lookup.from, lookup.to)
	}
	for _, key := range lookup.keys {
		var found []storage.RID
		if found, err = e.indexMgr.SearchAll(lookup.index, key); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
			break
		}
		err = nil
		rids = append(rids, found...)
	}
	if errors.Is(err, btree.ErrKeyNotFound) {
		err = nil
	}
	if err == nil && e.session != nil && e.session.activity != nil {
		e.session.activity.RecordIndexOp(len(rids) > 0)
	}
	return rids, err
}

// indexFor returns an index on exactly the given columns, in any order, or nil.
func (e *MVCCExecutor) indexFor(meta *catalog.TableMeta, columns []string) *btree.IndexMeta {
	if e.indexMgr == nil {
		return nil
	}
	for _, idx := range e.indexMgr.ListIndexes(meta.QualifiedName()) {
		if sameColumns(idx.Columns, columns) {
			return idx
		}
	}
	return nil
}

func sameColumns(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for _, name := range a {
		if !containsFold(b, name) {
			return false
		}
	}
	return true
}

// joiner finds the rows of the right side of a join for a row of the left side.
type joiner struct {
	e         *MVCCExecutor
	schema    *catalog.Schema // of both sides
	n         int             // columns of the left side
	right     *selectSource
	condition ast.Expression
	tx        *txn.Transaction

	// Equal parts of the condition: an expression for each side.
	leftKeys, rightKeys []ast.Expression
	hash                map[string][]int // positions in right.rows, if rightKeys is used

	index        *btree.IndexMeta // if used, on columns of the right side
	indexColumns map[int]int      // from its columns to positions in leftKeys
}

// Up to this many rows on the left, an index on the right is searched for each.
// For more, reading the whole right side once is faster.
const maxIndexJoin = 1000

// newJoiner prepares a join. If all is true, the rows of the right side must all
// be in right.rows afterwards.
func (e *MVCCExecutor) newJoiner(left *catalog.Schema, leftRows int, right *selectSource, condition ast.Expression, all bool, tx *txn.Transaction) (*joiner, error) {
	j := &joiner{e: e, schema: left.Join(right.schema), n: len(left.Columns), right: right, condition: condition, tx: tx}
	t := e.newTyper(nil)
	var onlyRight []ast.Expression
	for _, x := range splitAnd(condition) {
		usesLeft, usesRight, simple := j.sides(x)
		if simple && usesRight && !usesLeft && !all {
			onlyRight = append(onlyRight, j.forRight(x))
			continue
		}
		b, ok := x.(*ast.BinaryExpr)
		if !ok || b.Op != token.TOKEN_EQ || !simple {
			continue
		}
		l, r := b.Left, b.Right
		if _, inRight, _ := j.sides(l); inRight {
			l, r = r, l
		}
		if a, b, _ := j.sides(l); !a || b {
			continue
		}
		if a, b, _ := j.sides(r); a || !b {
			continue
		}
		lt, rt := t.expr(l, j.schema, catalog.TypeUnknown), t.expr(r, j.schema, catalog.TypeUnknown)
		if lt == rt && lt != catalog.TypeUnknown || isInteger(lt) && isInteger(rt) {
			j.leftKeys, j.rightKeys = append(j.leftKeys, l), append(j.rightKeys, r)
		}
	}
	if right.meta != nil && !all && leftRows <= maxIndexJoin && e.indexMgr != nil {
		for _, idx := range e.indexMgr.ListIndexes(right.meta.QualifiedName()) {
			columns := make(map[int]int)
			for _, name := range idx.Columns {
				_, want := right.meta.Schema.ColumnByName(name)
				for k, x := range j.rightKeys {
					if ref, ok := x.(*ast.ColumnRef); ok {
						if _, i := j.schema.ColumnByName(ref.Name); i == j.n+want {
							columns[want] = k
						}
					}
				}
			}
			if len(columns) == len(idx.Columns) && (j.index == nil || idx.Unique) {
				j.index, j.indexColumns = idx, columns
			}
		}
		if j.index != nil {
			return j, nil
		}
	}

	rows, err := e.rowsOf(right, joinAnd(onlyRight), tx)
	if err != nil {
		return nil, err
	}
	j.right = &selectSource{schema: right.schema, rows: rows}
	if len(j.rightKeys) > 0 {
		j.hash = make(map[string][]int, len(rows))
		both := make([]catalog.Value, len(j.schema.Columns))
		for i, row := range rows {
			copy(both[j.n:], row)
			key, ok, err := j.key(j.rightKeys, both)
			if err != nil {
				return nil, err
			}
			if ok {
				j.hash[key] = append(j.hash[key], i)
			}
		}
	}
	return j, nil
}

// sides reports which sides' columns an expression uses. If simple is false, it
// has parts that this cannot be told of.
func (j *joiner) sides(x ast.Expression) (left, right, simple bool) {
	simple = true
	visitExpr(x, func(x ast.Expression) {
		switch x := x.(type) {
		case *ast.ColumnRef:
			_, i := j.schema.ColumnByName(x.Name)
			simple = simple && i >= 0
			left = left || i >= 0 && i < j.n
			right = right || i >= j.n
		case *ast.SubqueryExpr, *ast.ExistsExpr, *ast.MatchAgainstExpr:
			simple = false
		case *ast.InExpr:
			simple = simple && x.Subquery == nil
		}
	})
	return
}

// forRight returns a condition on the right side in terms of its own schema.
func (j *joiner) forRight(x ast.Expression) ast.Expression {
	mapped, _ := mapExpr(x, func(x ast.Expression) (ast.Expression, error) {
		if ref, ok := x.(*ast.ColumnRef); ok {
			_, i := j.schema.ColumnByName(ref.Name)
			name := j.schema.Columns[i].Name
			if _, k := j.right.schema.ColumnByName(ref.Name); k != i-j.n {
				j.right.schema.AddName(name, i-j.n)
				return &ast.ColumnRef{Name: name}, nil
			}
		}
		return nil, nil
	})
	return mapped
}

// key evaluates expressions to a key of the hash table. It returns false if one
// of them is NULL, which is equal to nothing.
func (j *joiner) key(exprs []ast.Expression, both []catalog.Value) (string, bool, error) {
	values := make([]catalog.Value, len(exprs))
	for i, x := range exprs {
		v, err := j.e.evalExpr(x, j.schema, both, j.tx)
		if err != nil || v.IsNull {
			return "", false, err
		}
		values[i] = v
	}
	return rowKey(values), true, nil
}

// match calls fn for every row of the right side that matches the left side in
// both, after copying it there. Its position is that in right.rows.
func (j *joiner) match(both []catalog.Value, fn func(position int) (bool, error)) error {
	try := func(i int, row []catalog.Value) (bool, error) {
		copy(both[j.n:], row)
		if j.condition != nil {
			if match, err := j.e.evalCondition(j.condition, j.schema, both, j.tx); err != nil || !match {
				return true, err
			}
		}
		return fn(i)
	}
	if j.index != nil {
		values := make(map[int][]catalog.Value, len(j.indexColumns))
		for column, k := range j.indexColumns {
			v, err := j.e.evalExpr(j.leftKeys[k], j.schema, both, j.tx)
			if err != nil {
				return err
			}
			values[column] = []catalog.Value{v}
		}
		if keys, ok := lookupKeys(j.index, j.right.meta, func(i int) []catalog.Value { return values[i] }); ok {
			rids, err := j.e.runLookup(&indexLookup{index: j.index.Name, keys: keys})
			if err != nil {
				return err
			}
			return j.e.fetchRows(j.right, rids, j.tx, func(_ storage.RID, row []catalog.Value) (bool, error) {
				return try(-1, row)
			})
		}
		return j.e.scan(j.right, nil, j.tx, func(_ storage.RID, row []catalog.Value) (bool, error) { return try(-1, row) })
	}
	if j.hash != nil {
		key, ok, err := j.key(j.leftKeys, both)
		if err != nil || !ok {
			return err
		}
		for _, i := range j.hash[key] {
			if cont, err := try(i, j.right.rows[i]); err != nil || !cont {
				return err
			}
		}
		return nil
	}
	for i, row := range j.right.rows {
		if cont, err := try(i, row); err != nil || !cont {
			return err
		}
	}
	return nil
}

// joinUsing returns the condition of JOIN ... USING or NATURAL JOIN, and what
// merges the columns that it names in the joined schema. For other joins, the
// condition is the one given.
func joinUsing(join ast.JoinClause, left, right *catalog.Schema) (condition ast.Expression, merge func(joined *catalog.Schema), err error) {
	names := join.Using
	if join.Natural {
		for _, col := range right.Columns {
			if _, i := left.ColumnByName(col.Name); i >= 0 {
				names = append(names, col.Name)
			}
		}
	}
	if len(names) == 0 {
		return join.Condition, func(*catalog.Schema) {}, nil
	}
	if join.JoinType == "FULL" {
		return nil, nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "FULL JOIN ... USING is not supported: use ON and COALESCE")
	}
	var conditions []ast.Expression
	for _, name := range names {
		for _, side := range []*catalog.Schema{left, right} {
			if _, i := side.ColumnByName(name); i < 0 {
				return nil, nil, sqlstate.Errorf(sqlstate.UndefinedColumn, "column %q in USING does not exist on both sides of the join", name)
			}
		}
		conditions = append(conditions, &ast.BinaryExpr{Left: &ast.ColumnRef{Name: name}, Op: token.TOKEN_EQ,
			Right: &ast.ColumnRef{Name: cmp.Or(join.TableAlias, join.TableName) + "." + name}})
	}
	return joinAnd(conditions), func(joined *catalog.Schema) {
		for _, name := range names {
			_, keep := left.ColumnByName(name)
			_, hide := right.ColumnByName(name)
			hide += len(left.Columns)
			if join.JoinType == "RIGHT" { // whose rows are all there
				keep, hide = hide, keep
			}
			joined.Merge(name, keep, hide)
		}
	}, nil
}

// resolves reports whether an expression only uses columns of schema, so that it
// can be evaluated as soon as these are known.
func resolves(x ast.Expression, schema *catalog.Schema) bool {
	j := &joiner{schema: schema, n: len(schema.Columns)}
	_, _, simple := j.sides(x)
	return simple
}

// isSystemSchema reports whether a table name is one of the system's.
func isSystemSchema(name string) bool {
	lower := strings.ToLower(name)
	return strings.HasPrefix(lower, "information_schema.") || strings.HasPrefix(lower, "pg_catalog.")
}
