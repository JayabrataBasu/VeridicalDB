// Package ast defines the abstract syntax tree produced by the SQL parser and
// consumed by the planner and executors.
package ast

import (
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
)

// AST node types for SQL statements

// Statement is the interface for all SQL statements.
type Statement interface {
	statementNode()
}

// Expression is the interface for all SQL expressions.
type Expression interface {
	exprNode()
}

// CheckDef is a CHECK constraint.
type CheckDef struct {
	Name string // or nothing, for a name made from the table's
	Expr Expression
}

// ColumnDef represents a column definition in CREATE TABLE.
type ColumnDef struct {
	Name             string
	Type             catalog.DataType
	Length           int  // For VARCHAR(n): max length, 0 if unbounded
	Unique           bool // Column-level UNIQUE constraint
	NotNull          bool
	PrimaryKey       bool
	HasDefault       bool
	Default          Expression // literal value or NULL
	AutoIncrement    bool
	Checks           []CheckDef
	ReferencesTable  string // Referenced table for inline FK
	ReferencesColumn string // Referenced column for inline FK
	OnDelete         string // Of the inline FK; see ForeignKeyDef
	OnUpdate         string
}

// ForeignKeyDef represents a foreign key constraint.
type ForeignKeyDef struct {
	ConstraintName string   // Optional constraint name
	Columns        []string // Columns in the current table
	RefTable       string   // Referenced table name
	RefColumns     []string // Referenced columns in the other table; empty for its primary key
	OnDelete       string   // "CASCADE", "SET NULL" or, for an error, ""
	OnUpdate       string   // likewise, when the key that is referred to changes
}

// UniqueDef represents a table-level PRIMARY KEY or UNIQUE constraint.
type UniqueDef struct {
	Name    string // optional
	Columns []string
	Primary bool
}

// PartitionType represents the type of partitioning.
type PartitionType int

const (
	PartitionNone PartitionType = iota
	PartitionRange
	PartitionList
	PartitionHash
)

// PartitionBoundDef represents partition boundary definition.
type PartitionBoundDef struct {
	// For RANGE: less than value
	LessThan   Expression
	IsMaxValue bool
	// For LIST: list of values
	Values []Expression
}

// PartitionDef represents a partition definition.
type PartitionDef struct {
	Name  string
	Bound PartitionBoundDef
}

// PartitionSpec represents the partition specification in CREATE TABLE.
type PartitionSpec struct {
	Type       PartitionType
	Columns    []string
	Partitions []PartitionDef
	NumBuckets int // For HASH partitioning
}

// CreateTableStmt represents CREATE TABLE statement.
type CreateTableStmt struct {
	TableName     string
	Columns       []ColumnDef
	ForeignKeys   []ForeignKeyDef
	Uniques       []UniqueDef
	Checks        []CheckDef
	IfNotExists   bool
	StorageType   string         // "ROW" (default) or "COLUMN"
	PartitionSpec *PartitionSpec // Optional partition specification
}

func (s *CreateTableStmt) statementNode() {}

// DropTableStmt represents DROP TABLE statement.
type DropTableStmt struct {
	TableName string
	Others    []string // DROP TABLE a, b
	IfExists  bool
	Cascade   bool // also drop foreign keys that refer to it
}

func (s *DropTableStmt) statementNode() {}

// CreateIndexStmt represents CREATE [UNIQUE] INDEX statement.
type CreateIndexStmt struct {
	IndexName string
	TableName string
	Columns   []string
	Unique    bool

	IfNotExists bool
}

func (s *CreateIndexStmt) statementNode() {}

// DropIndexStmt represents DROP INDEX statement.
type DropIndexStmt struct {
	IndexName string
	IfExists  bool
}

func (s *DropIndexStmt) statementNode() {}

// InsertStmt represents INSERT INTO statement.
type InsertStmt struct {
	With       *WithClause
	TableName  string
	TableAlias string            // INSERT INTO t AS x
	Columns    []string          // optional column list
	ValuesList [][]Expression    // multiple rows: INSERT INTO t VALUES (...), (...), ...
	Select     *SelectStmt       // INSERT INTO t SELECT ...
	OnConflict *OnConflictClause // optional ON CONFLICT clause
	Returning  []SelectColumn    // optional RETURNING list
}

// SequenceOptions are what CREATE and ALTER SEQUENCE say.
type SequenceOptions struct {
	Type                       catalog.DataType // or TypeUnknown
	Small                      bool             // the type is SMALLINT
	Start, Increment, Min, Max *int64
	NoMin, NoMax               bool
	Cycle                      *bool
	Restart                    bool
	RestartWith                *int64 // otherwise with the start value
	Owned                      bool   // OWNED BY is given, with NONE if there are no names
	OwnerTable, OwnerColumn    string
}

// CreateSequenceStmt is CREATE SEQUENCE.
type CreateSequenceStmt struct {
	Name        string
	IfNotExists bool
	Options     SequenceOptions
}

func (s *CreateSequenceStmt) statementNode() {}

// AlterSequenceStmt is ALTER SEQUENCE.
type AlterSequenceStmt struct {
	Name     string
	IfExists bool
	Options  SequenceOptions
}

func (s *AlterSequenceStmt) statementNode() {}

// DropSequenceStmt is DROP SEQUENCE.
type DropSequenceStmt struct {
	Names    []string
	IfExists bool
}

func (s *DropSequenceStmt) statementNode() {}

// CopyStmt is COPY. Only a server that talks to the client can run it.
type CopyStmt struct {
	TableName string
	Columns   []string  // of the table; none means all
	Query     Statement // instead of a table
	From      bool      // FROM STDIN, otherwise TO STDOUT

	Format                         string  // text, csv or binary
	Delimiter, Null, Quote, Escape *string // the parser fills in the defaults
	Header, MatchHeader            bool
	QuoteAll                       bool // FORCE_QUOTE *
	QuoteColumns                   []string
}

func (s *CopyStmt) statementNode() {}

// DefaultExpr is DEFAULT in place of a value to store.
type DefaultExpr struct{}

func (e *DefaultExpr) exprNode() {}

// OnConflictClause represents ON CONFLICT ... DO UPDATE/NOTHING
type OnConflictClause struct {
	ConflictColumns []string     // columns that define the conflict (usually PK or unique)
	Constraint      string       // ON CONFLICT ON CONSTRAINT name
	DoNothing       bool         // ON CONFLICT DO NOTHING
	UpdateSet       []Assignment // ON CONFLICT DO UPDATE SET ...
	Where           Expression   // DO UPDATE ... WHERE
}

func (s *InsertStmt) statementNode() {}

// SelectStmt represents SELECT statement.
type SelectStmt struct {
	With         *WithClause // CTE definitions (WITH clause)
	Distinct     bool        // SELECT DISTINCT
	DistinctOn   []string    // SELECT DISTINCT ON (col1, col2) - PostgreSQL style
	Columns      []SelectColumn
	TableName    string
	TableAlias   string         // optional table alias (FROM table AS t)
	Function     *TableFunction // if not nil, what gives the rows instead of a table
	Joins        []JoinClause   // JOIN clauses
	Where        Expression
	GroupBy      []string      // column names for simple GROUP BY
	GroupExprs   []Expression  // if not nil, what is meant by each "" in GroupBy
	GroupingSets []GroupingSet // GROUPING SETS, CUBE, ROLLUP
	Having       Expression    // HAVING condition
	OrderBy      []OrderByClause
	Limit        *int64     // nil means no limit (static value)
	LimitExpr    Expression // LIMIT, if not a plain number
	Offset       *int64     // nil means no offset
	OffsetExpr   Expression // OFFSET, if not a plain number
	Lock         *RowLock   // FOR UPDATE and the like, or nil
}

// RowLock says that the rows found are to be locked until the transaction ends.
type RowLock struct {
	Of         []string // names or aliases of the tables meant; nil means all
	SkipLocked bool     // leave out rows that are locked, instead of waiting
	NoWait     bool     // fail if a row is locked
}

func (s *SelectStmt) statementNode() {}

// ReturnsSet reports whether a function returns rows instead of a value.
func ReturnsSet(function string) bool {
	switch function {
	case "UNNEST", "GENERATE_SERIES", "GENERATE_SUBSCRIPTS", "PG_OPTIONS_TO_TABLE":
		return true
	}
	return false
}

// TableFunction is a function that returns rows, in a FROM clause:
// GENERATE_SERIES, GENERATE_SUBSCRIPTS or UNNEST.
type TableFunction struct {
	Name    string
	Args    []Expression
	Columns []string // names of the columns, as far as they are given

	Ordinality bool // WITH ORDINALITY: with a column that numbers the rows
}

// GroupingSet represents a single grouping set (list of columns to group by together).
// For CUBE(a,b), this expands to: (), (a), (b), (a,b)
// For ROLLUP(a,b), this expands to: (a,b), (a), ()
type GroupingSet struct {
	Columns []string // columns in this grouping set (empty for grand total)
}

// GroupingSetType indicates how grouping sets are specified.
type GroupingSetType int

const (
	GroupingSetTypeSimple GroupingSetType = iota // Individual grouping set
	GroupingSetTypeCube                          // CUBE expansion
	GroupingSetTypeRollup                        // ROLLUP expansion
	GroupingSetTypeSets                          // GROUPING SETS explicit list
)

// JoinClause represents a JOIN clause in SELECT.
type JoinClause struct {
	JoinType   string      // "INNER", "LEFT", "RIGHT", "FULL", "CROSS"
	TableName  string      // table to join (for regular joins)
	TableAlias string      // optional table alias
	Condition  Expression  // ON condition (nil for CROSS JOIN)
	Using      []string    // USING (columns)
	Natural    bool        // USING all columns that both sides have
	Lateral    bool        // true for LATERAL joins
	Subquery   *SelectStmt // subquery for derived table joins (especially LATERAL)
}

// SelectColumn represents a column in SELECT.
type SelectColumn struct {
	Star       bool           // true if *
	Name       string         // column name; with Star, the t of t.* or nothing
	Aggregate  *AggregateFunc // aggregate function if present
	Expression Expression     // general expression (CASE, arithmetic, functions, etc.)
	Alias      string         // optional alias (AS name)
}

// AggregateFunc represents an aggregate function call like COUNT(*), SUM(col).
type AggregateFunc struct {
	Function string // COUNT, SUM, AVG, MIN, MAX
	Arg      string // column name or "*" for COUNT(*)
	Distinct bool   // count or add each value once
}

// OrderByClause represents an ORDER BY column with direction.
type OrderByClause struct {
	Column     string
	Expr       Expression // if not nil, what to order by instead of Column
	Desc       bool       // true for DESC, false for ASC (default)
	NullsFirst bool
}

// UpdateStmt represents UPDATE statement.
type UpdateStmt struct {
	With        *WithClause
	TableName   string
	TableAlias  string // optional alias for target table
	Assignments []Assignment
	From        *SelectStmt // FROM: a query without a list of columns, or nil
	Where       Expression
	Returning   []SelectColumn // optional RETURNING list
}

func (s *UpdateStmt) statementNode() {}

// Assignment represents SET column = value.
type Assignment struct {
	Column string
	Value  Expression
}

// DeleteStmt represents DELETE statement.
type DeleteStmt struct {
	With       *WithClause
	TableName  string
	TableAlias string      // optional alias for target table
	From       *SelectStmt // USING: a query without a list of columns, or nil
	Where      Expression
	Returning  []SelectColumn // optional RETURNING list
}

func (s *DeleteStmt) statementNode() {}

// Expressions

// LiteralExpr represents a literal value (int, string, bool, null).
type LiteralExpr struct {
	Value catalog.Value
	Elem  catalog.DataType // of the elements, if it is an array
}

func (e *LiteralExpr) exprNode() {}

// ColumnRef represents a column reference in an expression.
type ColumnRef struct {
	Name string
}

func (e *ColumnRef) exprNode() {}

// BinaryExpr represents a binary operation (e.g., a = b, a AND b).
type BinaryExpr struct {
	Left  Expression
	Op    token.TokenType
	Right Expression
}

func (e *BinaryExpr) exprNode() {}

// UnaryExpr represents a unary operation (e.g., NOT x).
type UnaryExpr struct {
	Op   token.TokenType
	Expr Expression
}

func (e *UnaryExpr) exprNode() {}

// InExpr represents an IN expression (e.g., col IN (1, 2, 3) or col IN (SELECT ...)).
type InExpr struct {
	Left     Expression   // column or expression being tested
	Values   []Expression // list of values to check against (if not subquery)
	Subquery *SelectStmt  // subquery to check against (if not values)
	Array    Expression   // array to check against, in the text form {1,2}: = ANY($1)
	Not      bool         // true for NOT IN
}

func (e *InExpr) exprNode() {}

// BetweenExpr represents a BETWEEN expression (e.g., col BETWEEN 1 AND 10).
type BetweenExpr struct {
	Expr Expression // expression being tested
	Low  Expression // lower bound
	High Expression // upper bound
	Not  bool       // true for NOT BETWEEN
}

func (e *BetweenExpr) exprNode() {}

// LikeExpr represents a LIKE/ILIKE expression (e.g., name LIKE 'A%').
type LikeExpr struct {
	Expr            Expression // expression being tested
	Pattern         Expression // pattern to match against
	CaseInsensitive bool       // true for ILIKE
	Not             bool       // true for NOT LIKE
}

func (e *LikeExpr) exprNode() {}

// FunctionExpr represents a function call (e.g., COALESCE(a, b), UPPER(name)).
type FunctionExpr struct {
	Name string       // function name (COALESCE, NULLIF, UPPER, etc.)
	Args []Expression // function arguments
}

func (e *FunctionExpr) exprNode() {}

// Names of the functions that stand for the ORDER BY inside the parentheses of
// an aggregate function, as further arguments.
const (
	AggregateOrder     = "ORDER BY"
	AggregateOrderDesc = "ORDER BY DESC"
)

// Transaction statements

// BeginStmt represents BEGIN statement.
type BeginStmt struct {
	ReadOnly  *bool  // nil if not given
	Isolation string // "read committed", "repeatable read" or, if not given, ""
}

func (s *BeginStmt) statementNode() {}

// CommitStmt represents COMMIT statement.
type CommitStmt struct{}

func (s *CommitStmt) statementNode() {}

// RollbackStmt represents ROLLBACK statement.
type RollbackStmt struct{}

func (s *RollbackStmt) statementNode() {}

// SavepointStmt represents SAVEPOINT, RELEASE and ROLLBACK TO.
type SavepointStmt struct {
	Action string // "SAVEPOINT", "RELEASE" or "ROLLBACK TO"
	Name   string
}

func (s *SavepointStmt) statementNode() {}

// SetStmt represents SET name = value, RESET name and DISCARD ALL.
type SetStmt struct {
	Name  string // lower case
	Value string // empty for the default
	Reset bool
	Also  *SetStmt // set by the same statement
}

func (s *SetStmt) statementNode() {}

// AlterTableStmt represents ALTER TABLE statement.
type AlterTableStmt struct {
	TableName   string
	TableExists bool // only if there is such a table: IF EXISTS in front of its name
	// Action is "ADD COLUMN", "DROP COLUMN", "RENAME TO", "RENAME COLUMN",
	// "ADD CONSTRAINT", "DROP CONSTRAINT", "SET NOT NULL", "DROP NOT NULL",
	// "SET DEFAULT", "DROP DEFAULT" or "SET TYPE".
	Action         string
	IfNotExists    bool             // for ADD COLUMN
	ColumnDef      *ColumnDef       // for ADD COLUMN
	ColumnName     string           // for DROP COLUMN or RENAME COLUMN (old name)
	NewName        string           // for RENAME TO or RENAME COLUMN (new name)
	ConstraintName string           // for ADD CONSTRAINT (e.g., constraint name)
	ConstraintType string           // for ADD CONSTRAINT (e.g., "UNIQUE")
	ConstraintCols []string         // for ADD CONSTRAINT (columns involved)
	Constraint     *CreateTableStmt // for ADD CONSTRAINT: a table with nothing else
	Default        Expression       // for SET DEFAULT
	NewType        ColumnDef        // for SET TYPE: only the type and length count
	Using          Expression       // for SET TYPE: the new value, if not the old one converted
	IfExists       bool             // for DROP COLUMN and DROP CONSTRAINT
	Cascade        bool             // for DROP COLUMN
	Then           *AlterTableStmt  // the next action, if there are several
}

func (s *AlterTableStmt) statementNode() {}

// TruncateTableStmt represents TRUNCATE TABLE statement.
type TruncateTableStmt struct {
	TableName string
}

func (s *TruncateTableStmt) statementNode() {}

// ShowStmt represents SHOW statements (SHOW TABLES, SHOW CREATE TABLE).
type ShowStmt struct {
	ShowType  string // "TABLES", "CREATE TABLE", ... or "SETTING", whose name is TableName
	TableName string // for SHOW CREATE TABLE
}

func (s *ShowStmt) statementNode() {}

// ExplainStmt represents EXPLAIN statement for query plan visualization.
type ExplainStmt struct {
	Analyze   bool      // EXPLAIN ANALYZE runs the query and shows actual stats
	Statement Statement // The statement to explain (usually SELECT)
}

func (s *ExplainStmt) statementNode() {}

// CaseExpr represents a CASE WHEN expression.
// Supports both simple CASE (CASE expr WHEN val1 THEN res1 ... END)
// and searched CASE (CASE WHEN cond1 THEN res1 ... END).
type CaseExpr struct {
	// Operand is the expression after CASE (nil for searched CASE).
	// For simple CASE: CASE operand WHEN val1 THEN res1 ...
	Operand Expression

	// Whens is the list of WHEN clauses.
	Whens []WhenClause

	// Else is the ELSE expression (nil if no ELSE clause).
	Else Expression
}

func (e *CaseExpr) exprNode() {}

// WhenClause represents a single WHEN ... THEN ... clause.
type WhenClause struct {
	// Condition is the WHEN expression.
	// For simple CASE, this is compared with the operand.
	// For searched CASE, this is evaluated as a boolean.
	Condition Expression

	// Result is the THEN expression.
	Result Expression
}

// IsNullExpr represents IS NULL or IS NOT NULL expression.
type IsNullExpr struct {
	Expr Expression
	Not  bool // true for IS NOT NULL
}

func (e *IsNullExpr) exprNode() {}

// CastExpr represents CAST(expr AS type) expression.
type CastExpr struct {
	Expr       Expression
	TargetType catalog.DataType
	Length     int              // of VARCHAR(n), or 0
	Elem       catalog.DataType // of an array's elements; TargetType is then TEXT
}

func (e *CastExpr) exprNode() {}

// JSONAccessExpr represents JSON field access operators (-> and ->>).
// Examples: data->'name', data->>'name'
type JSONAccessExpr struct {
	Object Expression // The JSON object/column
	Key    Expression // The key (string literal or expression)
	AsText bool       // true for ->> (returns text), false for -> (returns JSON)
}

func (e *JSONAccessExpr) exprNode() {}

// JSONPathExpr represents JSON path access operators (#> and #>>).
// Examples: data#>'{a,b}', data#>>'{a,b}'
type JSONPathExpr struct {
	Object Expression   // The JSON object/column
	Path   []Expression // Array of path elements
	AsText bool         // true for #>> (returns text), false for #> (returns JSON)
}

func (e *JSONPathExpr) exprNode() {}

// JSONContainsExpr represents JSON containment operators (@> and <@).
// Examples: data @> '{"a":1}', '{"a":1}' <@ data
type JSONContainsExpr struct {
	Left     Expression
	Right    Expression
	Contains bool // true for @> (left contains right), false for <@ (left contained by right)
}

func (e *JSONContainsExpr) exprNode() {}

// JSONExistsExpr represents JSON key existence operators (?, ?|, ?&).
// Examples: data ? 'key', data ?| array['a','b'], data ?& array['a','b']
type JSONExistsExpr struct {
	Object Expression
	Keys   []Expression
	Mode   string // "any" (?), "or" (?|), "and" (?&)
}

func (e *JSONExistsExpr) exprNode() {}

// UnionStmt represents UNION/INTERSECT/EXCEPT operations.
type UnionStmt struct {
	With    *WithClause // CTE definitions (WITH clause)
	Left    *SelectStmt // left SELECT
	Right   *SelectStmt // right SELECT
	Op      string      // "UNION", "INTERSECT", "EXCEPT"
	All     bool        // true for UNION ALL, etc.
	OrderBy []OrderByClause
	Limit   *int64
	Offset  *int64

	LimitExpr, OffsetExpr Expression // if not plain numbers
}

func (s *UnionStmt) statementNode() {}

// CreateExtensionStmt represents CREATE EXTENSION. What the extensions that are
// accepted provide is built in.
type CreateExtensionStmt struct {
	Name string
}

func (s *CreateExtensionStmt) statementNode() {}

// CreateViewStmt represents CREATE VIEW statement.
type CreateViewStmt struct {
	ViewName  string
	Columns   []string    // optional column aliases
	Query     *SelectStmt // the SELECT that defines the view
	OrReplace bool        // CREATE OR REPLACE VIEW
	Text      string      // the SELECT as written
}

func (s *CreateViewStmt) statementNode() {}

// DropViewStmt represents DROP VIEW statement.
type DropViewStmt struct {
	ViewName string
	IfExists bool
}

func (s *DropViewStmt) statementNode() {}

// SubqueryExpr represents a subquery in an expression context.
// Used for scalar subqueries: SELECT * FROM t WHERE x = (SELECT MAX(y) FROM t2)
// and subqueries in IN: SELECT * FROM t WHERE x IN (SELECT y FROM t2)
type SubqueryExpr struct {
	Query *SelectStmt
	Array bool // ARRAY(SELECT ...): all rows, as an array
}

func (e *SubqueryExpr) exprNode() {}

// ExistsExpr represents an EXISTS subquery.
// SELECT * FROM t WHERE EXISTS (SELECT 1 FROM t2 WHERE t2.id = t.id)
type ExistsExpr struct {
	Query *SelectStmt
	Not   bool // true for NOT EXISTS
}

func (e *ExistsExpr) exprNode() {}

// WindowSpec defines the OVER clause specification for window functions.
type WindowSpec struct {
	PartitionBy []string        // PARTITION BY columns
	OrderBy     []OrderByClause // ORDER BY within the window
	// Frame specification (optional)
	FrameType  string // "ROWS" or "RANGE" (empty if not specified)
	FrameStart string // "UNBOUNDED PRECEDING", "CURRENT ROW", "n PRECEDING", etc.
	FrameEnd   string // "UNBOUNDED FOLLOWING", "CURRENT ROW", "n FOLLOWING", etc. (empty for single-bound)
}

// WindowFuncExpr represents a window function call.
// Examples:
//   - ROW_NUMBER() OVER (PARTITION BY dept ORDER BY salary DESC)
//   - SUM(amount) OVER (PARTITION BY customer_id)
//   - LAG(value, 1) OVER (ORDER BY date)
type WindowFuncExpr struct {
	Function string       // ROW_NUMBER, RANK, DENSE_RANK, SUM, COUNT, AVG, etc.
	Args     []Expression // function arguments (e.g., column for SUM, offset for LAG)
	Over     *WindowSpec  // the OVER clause
}

func (e *WindowFuncExpr) exprNode() {}

// MergeStmt represents MERGE statement (SQL:2008).
// MERGE INTO target USING source ON condition
// WHEN MATCHED THEN UPDATE SET ...
// WHEN NOT MATCHED THEN INSERT (...) VALUES (...)
type MergeStmt struct {
	With        *WithClause
	TargetTable string            // target table to merge into
	TargetAlias string            // optional alias for target table
	SourceTable string            // source table name (mutually exclusive with SourceQuery)
	SourceQuery *SelectStmt       // source query (mutually exclusive with SourceTable)
	SourceAlias string            // alias for source table/query
	Condition   Expression        // ON condition for matching
	WhenClauses []MergeWhenClause // WHEN MATCHED/NOT MATCHED clauses
}

func (s *MergeStmt) statementNode() {}

// MergeWhenClause represents a WHEN clause in MERGE statement.
type MergeWhenClause struct {
	Matched   bool        // true for WHEN MATCHED, false for WHEN NOT MATCHED
	Condition Expression  // optional AND condition after MATCHED/NOT MATCHED
	Action    MergeAction // UPDATE, DELETE, or INSERT action
}

// MergeAction represents the action in a MERGE WHEN clause.
type MergeAction struct {
	ActionType  string       // "UPDATE", "DELETE", "INSERT", "DO NOTHING"
	Assignments []Assignment // SET assignments for UPDATE
	Columns     []string     // column names for INSERT
	Values      []Expression // values for INSERT
}

// CTE represents a Common Table Expression definition.
// WITH cte_name [(col1, col2, ...)] AS (SELECT ... [UNION ALL SELECT ...])
type CTE struct {
	Name       string      // CTE name
	Columns    []string    // optional column aliases
	Query      *SelectStmt // simple SELECT query (if not UNION)
	UnionQuery *UnionStmt  // UNION query (for recursive CTEs)
	Recursive  bool        // true for recursive CTE
	Change     Statement   // INSERT, UPDATE or DELETE instead of a query
}

// WithOf returns the WITH clause of a statement, or nil.
func WithOf(stmt Statement) *WithClause {
	switch s := stmt.(type) {
	case *SelectStmt:
		return s.With
	case *UnionStmt:
		return s.With
	case *InsertStmt:
		return s.With
	case *UpdateStmt:
		return s.With
	case *DeleteStmt:
		return s.With
	case *MergeStmt:
		return s.With
	}
	return nil
}

// WithClause represents the WITH clause containing one or more CTEs.
// WITH [RECURSIVE] cte1 AS (...), cte2 AS (...) SELECT ...
type WithClause struct {
	CTEs      []CTE // list of CTE definitions
	Recursive bool  // WITH RECURSIVE (applies to all CTEs)
}

// DeclareCursorStmt is DECLARE name CURSOR FOR query.
type DeclareCursorStmt struct {
	Name  string
	Hold  bool // it lives on after the transaction
	Query *SelectStmt
}

func (s *DeclareCursorStmt) statementNode() {}

// FetchStmt is FETCH: the next rows of a cursor.
type FetchStmt struct {
	Name  string
	Count int64 // or -1 for all
}

func (s *FetchStmt) statementNode() {}

// CloseCursorStmt is CLOSE.
type CloseCursorStmt struct{ Name string } // no name: all

func (s *CloseCursorStmt) statementNode() {}

// LockTableStmt is LOCK TABLE.
type LockTableStmt struct {
	Tables []string
	Mode   string // such as "ACCESS SHARE"
}

func (s *LockTableStmt) statementNode() {}

// AlterOwnerStmt is ALTER ... OWNER TO.
type AlterOwnerStmt struct {
	IfExists bool
	Kind     string // TABLE, for any relation, VIEW, SEQUENCE, FUNCTION, PROCEDURE or DATABASE
	Name     string
	Owner    string // or "" for the current user
}

func (s *AlterOwnerStmt) statementNode() {}

// PrepareStmt represents PREPARE statement.
type PrepareStmt struct {
	Types     []catalog.DataType // of the parameters, as far as given
	Name      string
	Statement Statement
}

func (s *PrepareStmt) statementNode() {}

// ExecuteStmt represents EXECUTE statement.
type ExecuteStmt struct {
	Name   string
	Params []Expression
}

func (s *ExecuteStmt) statementNode() {}

// DeallocateStmt represents DEALLOCATE statement.
type DeallocateStmt struct {
	Name string // empty for ALL
}

func (s *DeallocateStmt) statementNode() {}

// PlaceholderExpr represents a parameter placeholder (, , etc).
type PlaceholderExpr struct {
	Index int // 1-based index
}

func (e *PlaceholderExpr) exprNode() {}

// CreateUserStmt represents CREATE USER statement.
// CREATE USER username WITH PASSWORD 'password' [SUPERUSER]
type CreateUserStmt struct {
	Username  string
	Password  string
	Superuser bool
}

func (s *CreateUserStmt) statementNode() {}

// DropUserStmt represents DROP USER statement.
// DROP USER [IF EXISTS] username
type DropUserStmt struct {
	Username string
	IfExists bool
}

func (s *DropUserStmt) statementNode() {}

// AlterUserStmt represents ALTER USER statement.
// ALTER USER username WITH PASSWORD 'newpassword'
// ALTER USER username WITH SUPERUSER / NOSUPERUSER
type AlterUserStmt struct {
	Username       string
	NewPassword    string // empty if not changing password
	SetSuperuser   bool   // true if setting SUPERUSER
	UnsetSuperuser bool   // true if setting NOSUPERUSER
}

func (s *AlterUserStmt) statementNode() {}

// Privileges is what GRANT and REVOKE are about.
type Privileges struct {
	Names     []string // SELECT, INSERT, UPDATE, DELETE, or only ALL
	Tables    []string
	AllTables bool   // instead of Tables: all of the current database
	Other     string // instead: SCHEMA, DATABASE or SEQUENCE, which all users may use
	Users     []string
}

// GrantStmt is GRANT privilege, ... ON table, ... TO user, ...
type GrantStmt struct{ Privileges }

func (s *GrantStmt) statementNode() {}

// RevokeStmt is REVOKE privilege, ... ON table, ... FROM user, ...
type RevokeStmt struct{ Privileges }

func (s *RevokeStmt) statementNode() {}

// CreateDatabaseStmt represents CREATE DATABASE statement.
// CREATE DATABASE name [WITH OWNER = 'owner']
type CreateDatabaseStmt struct {
	Name        string
	Owner       string // optional
	IfNotExists bool
}

func (s *CreateDatabaseStmt) statementNode() {}

// DropDatabaseStmt represents DROP DATABASE statement.
// DROP DATABASE [IF EXISTS] name
type DropDatabaseStmt struct {
	Name     string
	IfExists bool
}

func (s *DropDatabaseStmt) statementNode() {}

// UseDatabaseStmt represents USE database statement.
// USE database_name
type UseDatabaseStmt struct {
	Name string
}

func (s *UseDatabaseStmt) statementNode() {}

// ShowDatabasesStmt represents SHOW DATABASES statement.
type ShowDatabasesStmt struct{}

func (s *ShowDatabasesStmt) statementNode() {}

// TriggerTiming specifies when a trigger fires.
type TriggerTiming int

const (
	TriggerBefore TriggerTiming = iota
	TriggerAfter
	TriggerInsteadOf
)

// TriggerEvent specifies the event that fires a trigger.
type TriggerEvent int

const (
	TriggerInsert TriggerEvent = iota
	TriggerUpdate
	TriggerDelete
)

// CreateTriggerStmt represents CREATE TRIGGER statement.
// CREATE TRIGGER name {BEFORE | AFTER | INSTEAD OF} {INSERT | UPDATE | DELETE}
// ON table [FOR EACH {ROW | STATEMENT}]
// EXECUTE FUNCTION function_name(args)
type CreateTriggerStmt struct {
	Name         string
	TableName    string
	Timing       TriggerTiming
	Event        TriggerEvent // the first of Events
	Events       []TriggerEvent
	When         Expression // or nil
	ForEachRow   bool       // true = FOR EACH ROW, false = FOR EACH STATEMENT
	FunctionName string     // The trigger function to execute
	FunctionArgs []Expression
	IfNotExists  bool
}

func (s *CreateTriggerStmt) statementNode() {}

// DropTriggerStmt represents DROP TRIGGER statement.
// DROP TRIGGER [IF EXISTS] name ON table
type DropTriggerStmt struct {
	Name      string
	TableName string
	IfExists  bool
}

func (s *DropTriggerStmt) statementNode() {}

// ShowTriggersStmt represents SHOW TRIGGERS statement.
// SHOW TRIGGERS [ON table]
type ShowTriggersStmt struct {
	TableName string // empty for all triggers
}

func (s *ShowTriggersStmt) statementNode() {}

// ==================== Full-Text Search AST Nodes ====================

// TSVectorExpr represents to_tsvector(config, text) or to_tsvector(text).
type TSVectorExpr struct {
	Config string     // Optional configuration (e.g., 'english')
	Text   Expression // The text to convert
}

func (e *TSVectorExpr) exprNode() {}

// TSQueryExpr represents to_tsquery(config, query) or to_tsquery(query).
type TSQueryExpr struct {
	Config    string     // Optional configuration (e.g., 'english')
	Query     Expression // The query text
	PlainText bool       // true for plainto_tsquery (space = AND)
	WebSearch bool       // true for websearch_to_tsquery
}

func (e *TSQueryExpr) exprNode() {}

// TSMatchExpr represents the @@ text search match operator.
// vector @@ query or text @@ query
type TSMatchExpr struct {
	Left  Expression // TSVector or text
	Right Expression // TSQuery or text
}

func (e *TSMatchExpr) exprNode() {}

// TSRankExpr represents ts_rank(vector, query) or ts_rank(vector, query, normalization).
type TSRankExpr struct {
	Vector        Expression // TSVector
	Query         Expression // TSQuery
	Normalization Expression // Optional normalization integer
}

func (e *TSRankExpr) exprNode() {}

// TSHeadlineExpr represents ts_headline(config, text, query, options).
type TSHeadlineExpr struct {
	Config  string     // Optional configuration
	Text    Expression // The document text
	Query   Expression // The search query
	Options Expression // Optional options string
}

func (e *TSHeadlineExpr) exprNode() {}

// CreateFTSIndexStmt represents CREATE FULLTEXT INDEX statement.
// CREATE FULLTEXT INDEX name ON table(columns)
type CreateFTSIndexStmt struct {
	IndexName   string
	TableName   string
	Columns     []string
	IfNotExists bool
}

func (s *CreateFTSIndexStmt) statementNode() {}

// DropFTSIndexStmt represents DROP FULLTEXT INDEX statement.
type DropFTSIndexStmt struct {
	IndexName string
	IfExists  bool
}

func (s *DropFTSIndexStmt) statementNode() {}

// MatchAgainstExpr represents MySQL-style MATCH ... AGAINST syntax.
// MATCH(col1, col2) AGAINST('search terms' IN NATURAL LANGUAGE MODE)
type MatchAgainstExpr struct {
	Columns       []string   // Columns to search
	Query         Expression // Search query
	InBoolMode    bool       // IN BOOLEAN MODE
	WithExpansion bool       // WITH QUERY EXPANSION
}

func (e *MatchAgainstExpr) exprNode() {}

// ================== Stored Procedures / PL/pgSQL AST Types ==================

// ParamMode represents the mode of a procedure/function parameter.
type ParamMode int

const (
	ParamModeIn    ParamMode = iota // IN (default, input only)
	ParamModeOut                    // OUT (output only)
	ParamModeInOut                  // INOUT (input and output)
)

// ProcParam represents a procedure/function parameter.
type ProcParam struct {
	Name    string
	Type    catalog.DataType
	Mode    ParamMode
	Default Expression // optional default value
}

// PLStatement is the interface for all PL/pgSQL statements within a procedure body.
type PLStatement interface {
	plStmtNode()
}

// PLBlock is [DECLARE ...] BEGIN ... [EXCEPTION ...] END.
type PLBlock struct {
	Label             string
	Declarations      []PLVarDecl
	Statements        []PLStatement
	ExceptionHandlers []PLExceptionHandler
}

// PLVarDecl declares a variable.
type PLVarDecl struct {
	Name     string
	Type     catalog.DataType
	Length   int
	Like     string // the column (table.column) that has its type, for %TYPE
	Record   bool   // a RECORD, or a row of a table for %ROWTYPE
	Constant bool
	NotNull  bool
	Default  Expression // or nil
}

// PLExceptionHandler is WHEN names THEN statements.
type PLExceptionHandler struct {
	Exceptions []string // names of errors in lower case, or their SQLSTATEs
	Statements []PLStatement
}

// PLAssign is variable := value.
type PLAssign struct {
	Variable string // or record.column
	Value    Expression
}

// PLIf is IF, or CASE.
type PLIf struct {
	Branches []PLBranch
	Else     []PLStatement
	NoElse   bool // whether it is an error if nothing matches: a CASE without ELSE
}

// PLBranch has the statements for one condition.
type PLBranch struct {
	Condition Expression
	Then      []PLStatement
}

// PLLoop is LOOP, WHILE or FOR.
type PLLoop struct {
	Label string
	Body  []PLStatement

	While Expression // or nil

	Variable     string     // of a FOR loop
	Lower, Upper Expression // of FOR i IN lower..upper
	By           Expression // or nil
	Reverse      bool
	Query        Statement // of FOR r IN query
}

// PLExit is EXIT or CONTINUE.
type PLExit struct {
	Continue  bool
	Label     string     // or nothing, for the innermost loop
	Condition Expression // or nil
}

// PLReturn is RETURN [value].
type PLReturn struct{ Value Expression }

// PLRaise is RAISE [level] 'format' [, args] [USING ERRCODE = code].
type PLRaise struct {
	Level   string // EXCEPTION, NOTICE and so on; nothing raises the handled error again
	Message string
	Args    []Expression
	Code    Expression // or nil
}

// PLSQL is an SQL statement, whose result may be put INTO variables.
type PLSQL struct {
	Statement Statement
	Dynamic   Expression   // for EXECUTE, instead of Statement
	Using     []Expression // the parameters of Dynamic
	Into      []string
	Strict    bool // INTO STRICT: there must be exactly one row
}

func (*PLBlock) plStmtNode()  {}
func (*PLAssign) plStmtNode() {}
func (*PLIf) plStmtNode()     {}
func (*PLLoop) plStmtNode()   {}
func (*PLExit) plStmtNode()   {}
func (*PLReturn) plStmtNode() {}
func (*PLRaise) plStmtNode()  {}
func (*PLSQL) plStmtNode()    {}

// Routine is the definition of a function or procedure.
type Routine struct {
	Name        string
	Params      []ProcParam
	Body        *PLBlock // of LANGUAGE plpgsql
	BodyText    string
	Language    string // plpgsql or sql
	IfNotExists bool
	OrReplace   bool
	Strict      bool // the result is NULL if an argument is
	Void        bool // a function that RETURNS void
}

// CreateProcedureStmt represents CREATE PROCEDURE statement.
type CreateProcedureStmt struct{ Routine }

func (s *CreateProcedureStmt) statementNode() {}

// CreateFunctionStmt represents CREATE FUNCTION statement.
type CreateFunctionStmt struct {
	Routine
	ReturnType catalog.DataType
}

func (s *CreateFunctionStmt) statementNode() {}

// DropProcedureStmt represents DROP PROCEDURE statement.
type DropProcedureStmt struct {
	Name     string
	IfExists bool
}

func (s *DropProcedureStmt) statementNode() {}

// DropFunctionStmt represents DROP FUNCTION statement.
type DropFunctionStmt struct {
	Name     string
	IfExists bool
}

func (s *DropFunctionStmt) statementNode() {}

// CallStmt represents CALL procedure_name(args...) statement.
type CallStmt struct {
	Name string
	Args []Expression
}

func (s *CallStmt) statementNode() {}

// ShowProceduresStmt represents SHOW PROCEDURES statement.
type ShowProceduresStmt struct{}

func (s *ShowProceduresStmt) statementNode() {}

// ShowFunctionsStmt represents SHOW FUNCTIONS statement.
type ShowFunctionsStmt struct{}

func (s *ShowFunctionsStmt) statementNode() {}

// AnalyzeStmt represents ANALYZE [table] statement for statistics collection.
// ANALYZE - analyzes all tables
// ANALYZE tablename - analyzes specific table
// ANALYZE tablename (col1, col2) - analyzes specific columns
type AnalyzeStmt struct {
	TableName string   // empty means all tables
	Columns   []string // empty means all columns
}

func (s *AnalyzeStmt) statementNode() {}

// VacuumStmt represents VACUUM [FULL] [table] statement for MVCC garbage
// collection. VACUUM reclaims space from dead tuples; VACUUM FULL performs
// more aggressive compaction. An empty TableName means all tables.
type VacuumStmt struct {
	TableName string
	Full      bool
}

func (s *VacuumStmt) statementNode() {}
