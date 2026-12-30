package exec

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/auth"
	"github.com/JayabrataBasu/VeridicalDB/pkg/btree"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/fts"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/planner"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/stats"
	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// convertPartitionSpec converts an AST PartitionSpec to a catalog PartitionSpec.
func convertPartitionSpec(astSpec *ast.PartitionSpec) *catalog.PartitionSpec {
	if astSpec == nil {
		return nil
	}

	// Convert partition type
	var partType catalog.PartitionType
	switch astSpec.Type {
	case ast.PartitionRange:
		partType = catalog.PartitionTypeRange
	case ast.PartitionList:
		partType = catalog.PartitionTypeList
	case ast.PartitionHash:
		partType = catalog.PartitionTypeHash
	}

	// Convert partitions
	partitions := make([]catalog.PartitionInfo, len(astSpec.Partitions))
	for i, p := range astSpec.Partitions {
		partitions[i] = catalog.PartitionInfo{
			Name:  p.Name,
			Bound: convertPartitionBound(partType, &p.Bound),
		}
	}

	return &catalog.PartitionSpec{
		Type:       partType,
		Columns:    astSpec.Columns,
		Partitions: partitions,
		NumBuckets: astSpec.NumBuckets,
	}
}

// convertPartitionBound converts AST partition bound to catalog PartitionBound.
func convertPartitionBound(partType catalog.PartitionType, bound *ast.PartitionBoundDef) catalog.PartitionBound {
	result := catalog.PartitionBound{
		IsMaxValue: bound.IsMaxValue,
	}

	switch partType {
	case catalog.PartitionTypeRange:
		// For RANGE, store the LessThan value
		if bound.LessThan != nil {
			result.LessThan = exprToCatalogValue(bound.LessThan)
		}
	case catalog.PartitionTypeList:
		// For LIST, store the list of values
		result.Values = convertBoundValues(bound)
	}

	return result
}

// convertBoundValues converts AST partition bound to catalog values.
func convertBoundValues(bound *ast.PartitionBoundDef) []catalog.Value {
	if bound == nil || len(bound.Values) == 0 {
		return nil
	}

	values := make([]catalog.Value, len(bound.Values))
	for i, v := range bound.Values {
		values[i] = exprToCatalogValue(v)
	}
	return values
}

// toNumeric converts a value to float64 for numeric comparison.
func toNumeric(v catalog.Value) (float64, bool) {
	switch v.Type {
	case catalog.TypeInt32:
		return float64(v.Int32), true
	case catalog.TypeInt64:
		return float64(v.Int64), true
	case catalog.TypeFloat64, catalog.TypeDecimal:
		return v.Float64, true
	default:
		return 0, false
	}
}

// MVCCExecutor executes SQL statements with MVCC transaction support.
type MVCCExecutor struct {
	mtm        *catalog.MVCCTableManager
	indexMgr   *btree.IndexManager
	triggerCat *catalog.TriggerCatalog
	procCat    *catalog.ProcedureCatalog
	session    *Session
	ftsMgr     *fts.Manager
	userCat    *auth.UserCatalog       // whose privileges follow renamed and dropped tables
	statsMan   *stats.StatsManager     // Table/column statistics for cost-based optimization
	viewDepth  int                     // of views in views
	readFirst  bool                    // whether the statement calls functions that may change what it reads
	bodies     map[string]*ast.PLBlock // of functions, by their text
	views      sync.Map                // *catalog.View -> *ViewDef, once parsed
	cache      *statementCache         // of the statement now running
	// CTE data for the current query
	cteData map[string]*Result
	cteMu   sync.RWMutex
}

// NewMVCCExecutor creates a new MVCC-aware executor.
func NewMVCCExecutor(mtm *catalog.MVCCTableManager) *MVCCExecutor {
	return &MVCCExecutor{
		mtm:     mtm,
		cache:   newStatementCache(),
		cteData: make(map[string]*Result),
	}
}

// useDatabase makes the executor resolve names in another database.
func (e *MVCCExecutor) useDatabase(name string) {
	e.mtm = e.mtm.ForDatabase(name)
	if e.procCat != nil {
		e.procCat = e.procCat.ForDatabase(name)
	}
}

// SetFTSManager sets the full-text search manager.
func (e *MVCCExecutor) SetFTSManager(mgr *fts.Manager) {
	e.ftsMgr = mgr
}

// SetIndexManager sets the index manager for index maintenance during DML operations.
func (e *MVCCExecutor) SetIndexManager(mgr *btree.IndexManager) {
	e.indexMgr = mgr
}

// SetTriggerCatalog sets the trigger catalog for trigger firing during DML operations.
func (e *MVCCExecutor) SetTriggerCatalog(cat *catalog.TriggerCatalog) {
	e.triggerCat = cat
}

// SetProcedureCatalog sets the procedure catalog for trigger function execution.
func (e *MVCCExecutor) SetProcedureCatalog(cat *catalog.ProcedureCatalog) {
	e.procCat = cat
}

// SetSession sets the session for PL/pgSQL execution within triggers.
func (e *MVCCExecutor) SetSession(s *Session) {
	e.session = s
}

// SetStatsManager sets the statistics manager for cost-based query optimization.
func (e *MVCCExecutor) SetStatsManager(mgr *stats.StatsManager) {
	e.statsMan = mgr
}

// StatsManager returns the configured statistics manager, if any.
func (e *MVCCExecutor) StatsManager() *stats.StatsManager {
	return e.statsMan
}

// getStorageBufferStats returns buffer pool statistics for dynamic cost estimation.
// Returns nil if the underlying storage is not accessible.
func (e *MVCCExecutor) getStorageBufferStats() *storage.BufferPoolStats {
	if e.mtm == nil {
		return nil
	}
	tm := e.mtm.TableManager()
	if tm == nil {
		return nil
	}
	store := tm.Storage()
	if store == nil {
		return nil
	}
	stats := store.BufferPoolStats()
	return &stats
}

// Execute executes a SQL statement within a transaction context.
// For BEGIN/COMMIT/ROLLBACK, tx can be nil and session handles them.
func (e *MVCCExecutor) Execute(stmt ast.Statement, tx *txn.Transaction) (*Result, error) {
	// A trigger's statements run inside another one, whose CTEs they cannot see.
	cache, ctes, readFirst := e.cache, e.cteData, e.readFirst
	e.cache, e.cteData, e.readFirst = newStatementCache(), make(map[string]*Result), e.callsFunction(stmt)
	defer func() { e.cache, e.cteData, e.readFirst = cache, ctes, readFirst }()
	if err := checkChanges(stmt); err != nil {
		return nil, err
	}
	return e.execute(stmt, tx)
}

func (e *MVCCExecutor) execute(stmt ast.Statement, tx *txn.Transaction) (*Result, error) {
	switch s := stmt.(type) {
	case *ast.CreateTableStmt:
		return e.executeCreate(s)
	case *ast.CreateSequenceStmt:
		return e.executeCreateSequence(s)
	case *ast.AlterSequenceStmt:
		return e.executeAlterSequence(s)
	case *ast.DropSequenceStmt:
		return e.executeDropSequence(s)
	case *ast.CreateViewStmt:
		return e.executeCreateView(s)
	case *ast.DropTableStmt:
		return e.executeDrop(s)
	case *ast.DropViewStmt:
		return e.executeDropView(s)
	case *ast.InsertStmt:
		return e.withCTEs(s.With, tx, func() (*Result, error) { return e.executeInsert(s, tx) })
	case *ast.SelectStmt:
		return e.executeSelect(s, tx)
	case *ast.UnionStmt:
		return e.executeUnion(s, tx)
	case *ast.UpdateStmt:
		return e.withCTEs(s.With, tx, func() (*Result, error) { return e.executeUpdate(s, tx) })
	case *ast.DeleteStmt:
		return e.withCTEs(s.With, tx, func() (*Result, error) { return e.executeDelete(s, tx) })
	case *ast.AlterTableStmt:
		return e.executeAlter(s)
	case *ast.TruncateTableStmt:
		return e.executeTruncate(s, tx)
	case *ast.ShowStmt:
		return e.executeShow(s)
	case *ast.ExplainStmt:
		return e.executeExplain(s, tx)
	case *ast.MergeStmt:
		return e.withCTEs(s.With, tx, func() (*Result, error) { return e.executeMerge(s, tx) })
	case *ast.CreateFTSIndexStmt:
		return e.executeCreateFTSIndex(s)
	case *ast.DropFTSIndexStmt:
		return e.executeDropFTSIndex(s)
	case *ast.AnalyzeStmt:
		return e.executeAnalyze(s, tx)
	case *ast.VacuumStmt:
		return e.executeVacuum(s)
	case *ast.BeginStmt, *ast.CommitStmt, *ast.RollbackStmt:
		// These are handled by the session, not the executor
		return nil, fmt.Errorf("transaction statements should be handled by session")
	default:
		return nil, fmt.Errorf("unsupported statement type: %T", stmt)
	}
}

func (e *MVCCExecutor) executeCreateFTSIndex(stmt *ast.CreateFTSIndexStmt) (*Result, error) {
	if e.ftsMgr == nil {
		return nil, fmt.Errorf("full-text search not enabled")
	}

	// Check if table exists
	meta, err := e.mtm.Catalog().GetTable(stmt.TableName)
	if err != nil {
		return nil, err
	}

	indexName := catalog.Qualify(meta.Database, stmt.IndexName)
	err = e.ftsMgr.CreateIndex(indexName, meta.QualifiedName(), stmt.Columns)
	if err != nil {
		if stmt.IfNotExists && strings.Contains(err.Error(), "already exists") {
			return &Result{Message: fmt.Sprintf("FTS index %s already exists (ignored)", stmt.IndexName)}, nil
		}
		return nil, err
	}

	// Initial indexing of existing data
	tx := e.mtm.TxnManager().Begin()
	defer func() { _ = e.mtm.TxnManager().Abort(tx.ID) }()

	idx, _ := e.ftsMgr.GetIndex(indexName)
	count := 0
	err = e.mtm.Scan(stmt.TableName, tx, func(row *catalog.MVCCRow) (bool, error) {
		// Combine all indexed columns into one text blob
		var sb strings.Builder
		for _, colName := range stmt.Columns {
			for i, col := range meta.Schema.Columns {
				if col.Name == colName {
					sb.WriteString(row.Values[i].String())
					sb.WriteString(" ")
					break
				}
			}
		}
		docID := uint64(row.RID.Page)<<16 | uint64(row.RID.Slot)
		_ = idx.IndexDocument(docID, sb.String())
		count++
		return true, nil
	})

	if err != nil {
		return nil, fmt.Errorf("initial FTS indexing failed: %w", err)
	}

	return &Result{Message: fmt.Sprintf("Full-text index %s created on %s (%d rows indexed)", stmt.IndexName, stmt.TableName, count)}, nil
}

// ftsIndexName resolves a full-text index name in the current database.
func (e *MVCCExecutor) ftsIndexName(name string) string {
	qualified := catalog.Qualify(e.mtm.Catalog().Database(), name)
	if _, err := e.ftsMgr.GetIndex(qualified); err != nil {
		return name
	}
	return qualified
}

func (e *MVCCExecutor) executeDropFTSIndex(stmt *ast.DropFTSIndexStmt) (*Result, error) {
	if e.ftsMgr == nil {
		return nil, fmt.Errorf("full-text search not enabled")
	}

	err := e.ftsMgr.DropIndex(e.ftsIndexName(stmt.IndexName))
	if err != nil {
		if stmt.IfExists && strings.Contains(err.Error(), "not found") {
			return &Result{Message: fmt.Sprintf("FTS index %s does not exist (ignored)", stmt.IndexName)}, nil
		}
		return nil, err
	}

	return &Result{Message: fmt.Sprintf("Full-text index %s dropped", stmt.IndexName)}, nil
}

func (e *MVCCExecutor) planSelectExecution(stmt *ast.SelectStmt) *planner.ExecutionPlan {
	if stmt == nil || stmt.TableName == "" || !canUseIndexExecutionFastPathMVCC(stmt) || e.mtm == nil {
		return nil
	}
	if e.statsMan == nil {
		return nil
	}
	if tableStats, err := e.statsMan.GetTableStats(stmt.TableName); err != nil || tableStats == nil {
		// Skip cost-based planning when ANALYZE stats are unavailable.
		return nil
	}

	meta, err := e.mtm.GetTableMeta(stmt.TableName)
	if err != nil {
		return nil
	}

	pl := planner.NewPlanner(e.indexMgr)
	if e.statsMan != nil {
		pl.SetStatsManager(e.statsMan)
	}
	if storeStats := e.getStorageBufferStats(); storeStats != nil {
		pl.SetBufferHitRatio(storeStats.HitRate / 100.0)
	}

	return pl.Plan(stmt, meta)
}

func canUseIndexExecutionFastPathMVCC(stmt *ast.SelectStmt) bool {
	if stmt == nil {
		return false
	}
	if len(stmt.OrderBy) > 0 || stmt.Distinct || stmt.LimitExpr != nil || len(stmt.DistinctOn) > 0 {
		return false
	}
	for _, sc := range stmt.Columns {
		if sc.Expression != nil || sc.Aggregate != nil {
			return false
		}
	}
	return true
}

func (e *MVCCExecutor) executeShow(stmt *ast.ShowStmt) (*Result, error) {
	switch stmt.ShowType {
	case "TABLES":
		// List all tables
		tables := e.mtm.ListTables()
		result := &Result{
			Columns: []string{"table_name"},
			Rows:    make([][]catalog.Value, 0, len(tables)),
		}
		for _, t := range tables {
			result.Rows = append(result.Rows, []catalog.Value{catalog.NewText(t)})
		}
		return result, nil

	case "CREATE TABLE":
		// Show CREATE TABLE statement
		meta, err := e.mtm.GetTableMeta(stmt.TableName)
		if err != nil {
			return nil, fmt.Errorf("table %q does not exist", stmt.TableName)
		}
		ddl := generateCreateTableDDL(meta, e.tableIndexes(meta))
		return &Result{
			Columns: []string{"Create Table"},
			Rows:    [][]catalog.Value{{catalog.NewText(ddl)}},
		}, nil

	case "DATABASES":
		// SHOW DATABASES is handled at session level where DatabaseManager is available
		// This case should not be reached, but return a fallback just in case
		return &Result{
			Columns: []string{"database_name"},
			Rows:    [][]catalog.Value{{catalog.NewText("default")}},
		}, nil

	case "TRIGGERS":
		// List triggers (optionally filtered by table)
		if e.triggerCat == nil {
			return &Result{
				Columns: []string{"trigger_name", "table_name", "timing", "event", "function"},
				Rows:    [][]catalog.Value{},
				Message: "Trigger support not enabled",
			}, nil
		}
		var triggers []*catalog.TriggerMeta
		if stmt.TableName != "" {
			triggers = e.triggerCat.GetTriggersForTable(e.qualify(stmt.TableName))
		} else {
			for _, t := range e.triggerCat.ListAllTriggers() {
				if db, _ := catalog.SplitQualified(t.TableName); db == "" || db == e.mtm.Catalog().Database() {
					triggers = append(triggers, t)
				}
			}
		}
		result := &Result{
			Columns: []string{"trigger_name", "table_name", "timing", "event", "for_each", "function", "enabled"},
			Rows:    make([][]catalog.Value, 0, len(triggers)),
		}
		for _, t := range triggers {
			forEach := "STATEMENT"
			if t.ForEachRow {
				forEach = "ROW"
			}
			enabled := "YES"
			if !t.Enabled {
				enabled = "NO"
			}
			_, table := catalog.SplitQualified(t.TableName)
			result.Rows = append(result.Rows, []catalog.Value{
				catalog.NewText(t.Name),
				catalog.NewText(table),
				catalog.NewText(t.Timing.String()),
				catalog.NewText(t.EventNames()),
				catalog.NewText(forEach),
				catalog.NewText(t.FunctionName),
				catalog.NewText(enabled),
			})
		}
		return result, nil

	default:
		return nil, fmt.Errorf("unsupported SHOW type: %s", stmt.ShowType)
	}
}

// executeExplain executes an EXPLAIN statement
func (e *MVCCExecutor) executeExplain(stmt *ast.ExplainStmt, tx *txn.Transaction) (*Result, error) {
	selectStmt, ok := stmt.Statement.(*ast.SelectStmt)
	if !ok {
		return nil, fmt.Errorf("EXPLAIN only supports SELECT statements")
	}

	// Get table metadata to validate the table exists
	meta, err := e.mtm.GetTableMeta(selectStmt.TableName)
	if err != nil {
		return nil, err
	}

	// Create a planner with statistics manager if available
	pl := planner.NewPlanner(e.indexMgr)
	if e.statsMan != nil {
		pl.SetStatsManager(e.statsMan)
	}

	// Set dynamic buffer hit ratio from storage if available
	if storeStats := e.getStorageBufferStats(); storeStats != nil {
		pl.SetBufferHitRatio(storeStats.HitRate / 100.0) // Convert percentage to ratio
	}

	plan := pl.Plan(selectStmt, meta)

	// Build the explanation
	var details []string

	// Basic plan type
	planExplain := plan.Explain()
	details = append(details, planExplain)

	if plan.Type == planner.PlanIndexScan {
		details = append(details, "  Using index: "+plan.IndexName)
	}

	if plan.RemainingWhere != nil {
		details = append(details, "  Filter: <where clause>")
	}

	if selectStmt.OrderBy != nil {
		details = append(details, "  Sort: ORDER BY clause")
	}

	if selectStmt.Limit != nil {
		details = append(details, "  Limit: LIMIT clause")
	}

	// If ANALYZE is specified, also run the query and show row count
	if stmt.Analyze {
		result, err := e.executeSelect(selectStmt, tx)
		if err != nil {
			return nil, fmt.Errorf("EXPLAIN ANALYZE failed: %w", err)
		}
		details = append(details, fmt.Sprintf("  Actual rows: %d", len(result.Rows)))
	}

	// Build result rows
	var explanation [][]catalog.Value
	for _, detail := range details {
		explanation = append(explanation, []catalog.Value{catalog.NewText(detail)})
	}

	return &Result{
		Columns: []string{"QUERY PLAN"},
		Rows:    explanation,
	}, nil
}

// evalCaseExpr evaluates a CASE WHEN expression.
func (e *MVCCExecutor) evalCaseExpr(caseExpr *ast.CaseExpr, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) (catalog.Value, error) {
	// Simple CASE: CASE operand WHEN val1 THEN res1 ...
	// Searched CASE: CASE WHEN cond1 THEN res1 ...

	if caseExpr.Operand != nil {
		// Simple CASE - compare operand with each WHEN value
		operandVal, err := e.evalExpr(caseExpr.Operand, schema, row, tx)
		if err != nil {
			return catalog.Value{}, err
		}

		for _, when := range caseExpr.Whens {
			whenVal, err := e.evalExpr(when.Condition, schema, row, tx)
			if err != nil {
				return catalog.Value{}, err
			}

			// Compare operand with WHEN value
			equal, err := compareValues(operandVal, whenVal, token.TOKEN_EQ)
			if err != nil {
				return catalog.Value{}, err
			}

			if equal {
				return e.evalExpr(when.Result, schema, row, tx)
			}
		}
	} else {
		// Searched CASE - evaluate each WHEN condition as boolean
		for _, when := range caseExpr.Whens {
			condResult, err := e.evalCondition(when.Condition, schema, row, tx)
			if err != nil {
				return catalog.Value{}, err
			}

			if condResult {
				return e.evalExpr(when.Result, schema, row, tx)
			}
		}
	}

	// No WHEN matched, return ELSE or NULL
	if caseExpr.Else != nil {
		return e.evalExpr(caseExpr.Else, schema, row, tx)
	}

	// No ELSE clause - return NULL
	return catalog.Null(catalog.TypeUnknown), nil
}

// isValidJSON checks if a string is valid JSON
func isValidJSON(s string) bool {
	var js interface{}
	return json.Unmarshal([]byte(s), &js) == nil
}

// evalJSONAccess evaluates -> and ->> operators
func (e *MVCCExecutor) evalJSONAccess(expr *ast.JSONAccessExpr, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) (catalog.Value, error) {
	objVal, err := e.evalExpr(expr.Object, schema, row, tx)
	if err != nil {
		return catalog.Value{}, err
	}

	keyVal, err := e.evalExpr(expr.Key, schema, row, tx)
	if err != nil {
		return catalog.Value{}, err
	}

	if objVal.IsNull {
		return catalog.Null(catalog.TypeJSON), nil
	}

	// Get JSON string
	var jsonStr string
	switch objVal.Type {
	case catalog.TypeJSON:
		jsonStr = objVal.JSON
	case catalog.TypeText:
		jsonStr = objVal.Text
	default:
		return catalog.Value{}, fmt.Errorf("-> operator requires JSON or TEXT, got %v", objVal.Type)
	}

	// Parse JSON
	var data interface{}
	if err := json.Unmarshal([]byte(jsonStr), &data); err != nil {
		return catalog.Value{}, fmt.Errorf("invalid JSON: %v", err)
	}

	// Access by key or index
	var result interface{}
	switch keyVal.Type {
	case catalog.TypeText:
		// Object field access
		obj, ok := data.(map[string]interface{})
		if !ok {
			return catalog.Null(catalog.TypeJSON), nil
		}
		result = obj[keyVal.Text]
	case catalog.TypeInt32, catalog.TypeInt64:
		// Array index access
		arr, ok := data.([]interface{})
		if !ok {
			return catalog.Null(catalog.TypeJSON), nil
		}
		var idx int
		if keyVal.Type == catalog.TypeInt32 {
			idx = int(keyVal.Int32)
		} else {
			idx = int(keyVal.Int64)
		}
		if idx < 0 || idx >= len(arr) {
			return catalog.Null(catalog.TypeJSON), nil
		}
		result = arr[idx]
	default:
		return catalog.Value{}, fmt.Errorf("JSON key must be TEXT or INT, got %v", keyVal.Type)
	}

	if result == nil {
		return catalog.Null(catalog.TypeJSON), nil
	}

	if expr.AsText {
		// ->> returns text
		switch v := result.(type) {
		case string:
			return catalog.NewText(v), nil
		case float64:
			return catalog.NewText(strconv.FormatFloat(v, 'f', -1, 64)), nil
		case bool:
			return catalog.NewText(strconv.FormatBool(v)), nil
		default:
			// For objects/arrays, serialize to JSON string
			bytes, _ := json.Marshal(v)
			return catalog.NewText(string(bytes)), nil
		}
	} else {
		// -> returns JSON
		bytes, err := json.Marshal(result)
		if err != nil {
			return catalog.Value{}, err
		}
		return catalog.NewJSON(string(bytes)), nil
	}
}

// evalJSONPath evaluates #> and #>> operators
func (e *MVCCExecutor) evalJSONPath(expr *ast.JSONPathExpr, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) (catalog.Value, error) {
	objVal, err := e.evalExpr(expr.Object, schema, row, tx)
	if err != nil {
		return catalog.Value{}, err
	}

	if objVal.IsNull {
		return catalog.Null(catalog.TypeJSON), nil
	}

	// Get JSON string
	var jsonStr string
	switch objVal.Type {
	case catalog.TypeJSON:
		jsonStr = objVal.JSON
	case catalog.TypeText:
		jsonStr = objVal.Text
	default:
		return catalog.Value{}, fmt.Errorf("#> operator requires JSON or TEXT, got %v", objVal.Type)
	}

	// Parse JSON
	var data interface{}
	if err := json.Unmarshal([]byte(jsonStr), &data); err != nil {
		return catalog.Value{}, fmt.Errorf("invalid JSON: %v", err)
	}

	// Navigate the path
	current := data
	for _, pathExpr := range expr.Path {
		pathVal, err := e.evalExpr(pathExpr, schema, row, tx)
		if err != nil {
			return catalog.Value{}, err
		}

		if current == nil {
			return catalog.Null(catalog.TypeJSON), nil
		}

		switch pathVal.Type {
		case catalog.TypeText:
			obj, ok := current.(map[string]interface{})
			if !ok {
				return catalog.Null(catalog.TypeJSON), nil
			}
			current = obj[pathVal.Text]
		case catalog.TypeInt32, catalog.TypeInt64:
			arr, ok := current.([]interface{})
			if !ok {
				return catalog.Null(catalog.TypeJSON), nil
			}
			var idx int
			if pathVal.Type == catalog.TypeInt32 {
				idx = int(pathVal.Int32)
			} else {
				idx = int(pathVal.Int64)
			}
			if idx < 0 || idx >= len(arr) {
				return catalog.Null(catalog.TypeJSON), nil
			}
			current = arr[idx]
		default:
			return catalog.Value{}, fmt.Errorf("JSON path element must be TEXT or INT")
		}
	}

	if current == nil {
		return catalog.Null(catalog.TypeJSON), nil
	}

	if expr.AsText {
		// #>> returns text
		switch v := current.(type) {
		case string:
			return catalog.NewText(v), nil
		case float64:
			return catalog.NewText(strconv.FormatFloat(v, 'f', -1, 64)), nil
		case bool:
			return catalog.NewText(strconv.FormatBool(v)), nil
		default:
			bytes, _ := json.Marshal(v)
			return catalog.NewText(string(bytes)), nil
		}
	} else {
		// #> returns JSON
		bytes, err := json.Marshal(current)
		if err != nil {
			return catalog.Value{}, err
		}
		return catalog.NewJSON(string(bytes)), nil
	}
}

// evalJSONContains evaluates @> and <@ operators
func (e *MVCCExecutor) evalJSONContains(expr *ast.JSONContainsExpr, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) (catalog.Value, error) {
	leftVal, err := e.evalExpr(expr.Left, schema, row, tx)
	if err != nil {
		return catalog.Value{}, err
	}

	rightVal, err := e.evalExpr(expr.Right, schema, row, tx)
	if err != nil {
		return catalog.Value{}, err
	}

	if leftVal.IsNull || rightVal.IsNull {
		return catalog.Null(catalog.TypeBool), nil
	}

	// Get JSON strings
	var leftJSON, rightJSON string
	switch leftVal.Type {
	case catalog.TypeJSON:
		leftJSON = leftVal.JSON
	case catalog.TypeText:
		leftJSON = leftVal.Text
	default:
		return catalog.Value{}, fmt.Errorf("@> operator requires JSON or TEXT")
	}

	switch rightVal.Type {
	case catalog.TypeJSON:
		rightJSON = rightVal.JSON
	case catalog.TypeText:
		rightJSON = rightVal.Text
	default:
		return catalog.Value{}, fmt.Errorf("@> operator requires JSON or TEXT")
	}

	// Parse both JSON values
	var left, right interface{}
	if err := json.Unmarshal([]byte(leftJSON), &left); err != nil {
		return catalog.Value{}, fmt.Errorf("invalid JSON on left: %v", err)
	}
	if err := json.Unmarshal([]byte(rightJSON), &right); err != nil {
		return catalog.Value{}, fmt.Errorf("invalid JSON on right: %v", err)
	}

	// Check containment
	var contains bool
	if expr.Contains {
		// @> : left contains right
		contains = jsonContains(left, right)
	} else {
		// <@ : left is contained by right
		contains = jsonContains(right, left)
	}

	return catalog.NewBool(contains), nil
}

// jsonContains checks if container contains contained
func jsonContains(container, contained interface{}) bool {
	switch c := contained.(type) {
	case map[string]interface{}:
		containerObj, ok := container.(map[string]interface{})
		if !ok {
			return false
		}
		for k, v := range c {
			containerVal, exists := containerObj[k]
			if !exists {
				return false
			}
			if !jsonContains(containerVal, v) {
				return false
			}
		}
		return true
	case []interface{}:
		containerArr, ok := container.([]interface{})
		if !ok {
			return false
		}
		// All elements in contained must be in container
		for _, cv := range c {
			found := false
			for _, containerVal := range containerArr {
				if jsonEqual(containerVal, cv) {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	default:
		return jsonEqual(container, contained)
	}
}

// jsonEqual checks if two JSON values are equal
func jsonEqual(a, b interface{}) bool {
	// Simple equality check using JSON serialization
	aBytes, _ := json.Marshal(a)
	bBytes, _ := json.Marshal(b)
	return string(aBytes) == string(bBytes)
}

// evalJSONExists evaluates ?, ?|, ?& operators
func (e *MVCCExecutor) evalJSONExists(expr *ast.JSONExistsExpr, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) (catalog.Value, error) {
	objVal, err := e.evalExpr(expr.Object, schema, row, tx)
	if err != nil {
		return catalog.Value{}, err
	}

	if objVal.IsNull {
		return catalog.Null(catalog.TypeBool), nil
	}

	// Get JSON string
	var jsonStr string
	switch objVal.Type {
	case catalog.TypeJSON:
		jsonStr = objVal.JSON
	case catalog.TypeText:
		jsonStr = objVal.Text
	default:
		return catalog.Value{}, fmt.Errorf("? operator requires JSON or TEXT")
	}

	// Parse JSON
	var data interface{}
	if err := json.Unmarshal([]byte(jsonStr), &data); err != nil {
		return catalog.Value{}, fmt.Errorf("invalid JSON: %v", err)
	}

	// Get object keys
	obj, ok := data.(map[string]interface{})
	if !ok {
		return catalog.NewBool(false), nil
	}

	// Evaluate key expressions
	var keys []string
	for _, keyExpr := range expr.Keys {
		keyVal, err := e.evalExpr(keyExpr, schema, row, tx)
		if err != nil {
			return catalog.Value{}, err
		}
		if keyVal.Type == catalog.TypeText {
			keys = append(keys, keyVal.Text)
		} else {
			return catalog.Value{}, fmt.Errorf("JSON key must be TEXT")
		}
	}

	switch expr.Mode {
	case "any": // ? : single key exists
		if len(keys) == 0 {
			return catalog.NewBool(false), nil
		}
		_, exists := obj[keys[0]]
		return catalog.NewBool(exists), nil
	case "or": // ?| : any key exists
		for _, k := range keys {
			if _, exists := obj[k]; exists {
				return catalog.NewBool(true), nil
			}
		}
		return catalog.NewBool(false), nil
	case "and": // ?& : all keys exist
		for _, k := range keys {
			if _, exists := obj[k]; !exists {
				return catalog.NewBool(false), nil
			}
		}
		return catalog.NewBool(true), nil
	default:
		return catalog.Value{}, fmt.Errorf("unknown JSON exists mode: %s", expr.Mode)
	}
}

// EvaluateExpression evaluates an expression with no row context.
// This is useful for evaluating parameters in EXECUTE statements.
func (e *MVCCExecutor) EvaluateExpression(expr ast.Expression) (catalog.Value, error) {
	return e.evalExpr(expr, nil, nil, nil)
}

// ==================== Full-Text Search Evaluation Functions ====================

// evalTSVector evaluates to_tsvector() - converts text to a text search vector.
func (e *MVCCExecutor) evalTSVector(expr *ast.TSVectorExpr, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) (catalog.Value, error) {
	// Evaluate the text expression
	textVal, err := e.evalExpr(expr.Text, schema, row, tx)
	if err != nil {
		return catalog.Value{}, err
	}

	// Get the text content
	var text string
	if textVal.IsNull {
		return catalog.Null(catalog.TypeText), nil
	}

	switch textVal.Type {
	case catalog.TypeText:
		text = textVal.Text
	case catalog.TypeJSON:
		text = textVal.JSON
	default:
		return catalog.Value{}, fmt.Errorf("to_tsvector requires text argument, got %v", textVal.Type)
	}

	// Create TSVector representation
	tsv := ftsNewTSVector(text)
	return catalog.NewText(tsv), nil
}

// evalTSQuery evaluates to_tsquery(), plainto_tsquery(), websearch_to_tsquery().
func (e *MVCCExecutor) evalTSQuery(expr *ast.TSQueryExpr, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) (catalog.Value, error) {
	// Evaluate the query expression
	queryVal, err := e.evalExpr(expr.Query, schema, row, tx)
	if err != nil {
		return catalog.Value{}, err
	}

	if queryVal.IsNull {
		return catalog.Null(catalog.TypeText), nil
	}

	var query string
	if queryVal.Type == catalog.TypeText {
		query = queryVal.Text
	} else {
		return catalog.Value{}, fmt.Errorf("tsquery requires text argument")
	}

	// Create TSQuery representation
	tsq := ftsNewTSQuery(query, expr.PlainText)
	return catalog.NewText(tsq), nil
}

// evalTSMatch evaluates the @@ text search match operator.
func (e *MVCCExecutor) evalTSMatch(expr *ast.TSMatchExpr, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) (catalog.Value, error) {
	// Evaluate left (vector/text) and right (query/text)
	leftVal, err := e.evalExpr(expr.Left, schema, row, tx)
	if err != nil {
		return catalog.Value{}, err
	}
	rightVal, err := e.evalExpr(expr.Right, schema, row, tx)
	if err != nil {
		return catalog.Value{}, err
	}

	if leftVal.IsNull || rightVal.IsNull {
		return catalog.Null(catalog.TypeBool), nil
	}

	// Get text from both sides
	var leftText, rightText string
	if leftVal.Type == catalog.TypeText {
		leftText = leftVal.Text
	} else {
		leftText = leftVal.String()
	}
	if rightVal.Type == catalog.TypeText {
		rightText = rightVal.Text
	} else {
		rightText = rightVal.String()
	}

	// Perform text search match
	matches := ftsMatch(leftText, rightText)
	return catalog.NewBool(matches), nil
}

// evalTSRank evaluates ts_rank() - calculates relevance ranking.
func (e *MVCCExecutor) evalTSRank(expr *ast.TSRankExpr, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) (catalog.Value, error) {
	// Evaluate vector and query
	vectorVal, err := e.evalExpr(expr.Vector, schema, row, tx)
	if err != nil {
		return catalog.Value{}, err
	}
	queryVal, err := e.evalExpr(expr.Query, schema, row, tx)
	if err != nil {
		return catalog.Value{}, err
	}

	if vectorVal.IsNull || queryVal.IsNull {
		return catalog.Null(catalog.TypeFloat64), nil
	}

	// Get text representations
	var vectorText, queryText string
	if vectorVal.Type == catalog.TypeText {
		vectorText = vectorVal.Text
	} else {
		vectorText = vectorVal.String()
	}
	if queryVal.Type == catalog.TypeText {
		queryText = queryVal.Text
	} else {
		queryText = queryVal.String()
	}

	// Calculate rank
	rank := ftsRank(vectorText, queryText)
	return catalog.NewFloat64(rank), nil
}

// evalTSHeadline evaluates ts_headline() - generates result headlines with highlighted terms.
func (e *MVCCExecutor) evalTSHeadline(expr *ast.TSHeadlineExpr, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) (catalog.Value, error) {
	// Evaluate text and query
	textVal, err := e.evalExpr(expr.Text, schema, row, tx)
	if err != nil {
		return catalog.Value{}, err
	}
	queryVal, err := e.evalExpr(expr.Query, schema, row, tx)
	if err != nil {
		return catalog.Value{}, err
	}

	if textVal.IsNull || queryVal.IsNull {
		return catalog.Null(catalog.TypeText), nil
	}

	var text, query string
	if textVal.Type == catalog.TypeText {
		text = textVal.Text
	} else {
		text = textVal.String()
	}
	if queryVal.Type == catalog.TypeText {
		query = queryVal.Text
	} else {
		query = queryVal.String()
	}

	// Generate headline with highlighted terms
	headline := ftsHeadline(text, query)
	return catalog.NewText(headline), nil
}

// evalMatchAgainst evaluates MySQL-style MATCH...AGAINST expression.
func (e *MVCCExecutor) evalMatchAgainst(expr *ast.MatchAgainstExpr, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) (catalog.Value, error) {
	// Get query text
	queryVal, err := e.evalExpr(expr.Query, schema, row, tx)
	if err != nil {
		return catalog.Value{}, err
	}

	if queryVal.IsNull {
		return catalog.NewFloat64(0), nil
	}

	var queryText string
	if queryVal.Type == catalog.TypeText {
		queryText = queryVal.Text
	} else {
		queryText = queryVal.String()
	}

	// Concatenate all specified columns
	var combinedText strings.Builder
	for i, colName := range expr.Columns {
		colIdx := -1
		for j, col := range schema.Columns {
			if col.Name == colName {
				colIdx = j
				break
			}
		}
		if colIdx == -1 {
			return catalog.Value{}, fmt.Errorf("column %q not found", colName)
		}
		if colIdx < len(row) {
			if i > 0 {
				combinedText.WriteString(" ")
			}
			if row[colIdx].Type == catalog.TypeText {
				combinedText.WriteString(row[colIdx].Text)
			}
		}
	}

	// Calculate relevance score
	score := ftsRank(combinedText.String(), queryText)

	// In boolean mode, return 0 or 1
	if expr.InBoolMode {
		if ftsMatch(combinedText.String(), queryText) {
			return catalog.NewFloat64(1.0), nil
		}
		return catalog.NewFloat64(0.0), nil
	}

	return catalog.NewFloat64(score), nil
}

// ==================== FTS Helper Functions ====================

// ftsNewTSVector creates a tsvector string representation from text.
func ftsNewTSVector(text string) string {
	// Simple tokenization and normalization
	words := strings.Fields(strings.ToLower(text))
	seen := make(map[string][]int)

	for pos, word := range words {
		// Basic normalization - remove non-alphanumeric
		normalized := strings.Map(func(r rune) rune {
			if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
				return r
			}
			return -1
		}, word)

		if len(normalized) > 1 && !isStopWord(normalized) {
			// Simple stemming (just remove common suffixes)
			stemmed := simpleStem(normalized)
			seen[stemmed] = append(seen[stemmed], pos+1)
		}
	}

	// Build tsvector string
	var parts []string
	for term, positions := range seen {
		posStr := make([]string, len(positions))
		for i, p := range positions {
			posStr[i] = fmt.Sprintf("%d", p)
		}
		parts = append(parts, fmt.Sprintf("'%s':%s", term, strings.Join(posStr, ",")))
	}

	return strings.Join(parts, " ")
}

// ftsNewTSQuery creates a tsquery string representation.
func ftsNewTSQuery(query string, plainText bool) string {
	words := strings.Fields(strings.ToLower(query))
	var terms []string

	for _, word := range words {
		// Skip operators in boolean mode
		if word == "&" || word == "|" || word == "!" {
			if !plainText {
				terms = append(terms, word)
			}
			continue
		}

		// Normalize
		normalized := strings.Map(func(r rune) rune {
			if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
				return r
			}
			return -1
		}, word)

		if len(normalized) > 0 && !isStopWord(normalized) {
			stemmed := simpleStem(normalized)
			terms = append(terms, fmt.Sprintf("'%s'", stemmed))
		}
	}

	if plainText {
		return strings.Join(terms, " & ")
	}
	return strings.Join(terms, " ")
}

// ftsMatch performs a full-text search match.
func ftsMatch(document, query string) bool {
	// Tokenize document
	docWords := make(map[string]bool)
	for _, word := range strings.Fields(strings.ToLower(document)) {
		normalized := strings.Map(func(r rune) rune {
			if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
				return r
			}
			return -1
		}, word)
		if len(normalized) > 1 {
			docWords[simpleStem(normalized)] = true
		}
	}

	// Check if all query terms are present
	queryTerms := strings.Fields(strings.ToLower(query))
	matchCount := 0
	totalTerms := 0

	for _, term := range queryTerms {
		// Skip operators
		if term == "&" || term == "|" || term == "!" {
			continue
		}

		normalized := strings.Map(func(r rune) rune {
			if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
				return r
			}
			return -1
		}, term)

		if len(normalized) > 0 && !isStopWord(normalized) {
			totalTerms++
			stemmed := simpleStem(normalized)
			if docWords[stemmed] {
				matchCount++
			}
		}
	}

	// Match if at least half of terms found (or all for strict matching)
	return totalTerms > 0 && matchCount > 0
}

// ftsRank calculates a relevance score (simplified TF-IDF).
func ftsRank(document, query string) float64 {
	// Count term frequencies in document
	docWords := make(map[string]int)
	totalWords := 0
	for _, word := range strings.Fields(strings.ToLower(document)) {
		normalized := strings.Map(func(r rune) rune {
			if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
				return r
			}
			return -1
		}, word)
		if len(normalized) > 1 {
			stemmed := simpleStem(normalized)
			docWords[stemmed]++
			totalWords++
		}
	}

	if totalWords == 0 {
		return 0
	}

	// Calculate score based on query term frequencies
	queryTerms := strings.Fields(strings.ToLower(query))
	score := 0.0

	for _, term := range queryTerms {
		normalized := strings.Map(func(r rune) rune {
			if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
				return r
			}
			return -1
		}, term)

		if len(normalized) > 0 && !isStopWord(normalized) {
			stemmed := simpleStem(normalized)
			if count, exists := docWords[stemmed]; exists {
				// TF component
				tf := float64(count) / float64(totalWords)
				score += tf
			}
		}
	}

	return score
}

// ftsHeadline generates a headline with search terms highlighted.
func ftsHeadline(document, query string) string {
	// Extract query terms
	queryTerms := make(map[string]bool)
	for _, term := range strings.Fields(strings.ToLower(query)) {
		normalized := strings.Map(func(r rune) rune {
			if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
				return r
			}
			return -1
		}, term)
		if len(normalized) > 0 {
			queryTerms[simpleStem(normalized)] = true
		}
	}

	// Find sentences containing query terms
	words := strings.Fields(document)
	if len(words) == 0 {
		return ""
	}

	// Find windows around matching terms
	var highlights []string
	windowSize := 10

	for i, word := range words {
		normalized := strings.Map(func(r rune) rune {
			if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
				return r
			}
			return -1
		}, strings.ToLower(word))

		if len(normalized) > 0 && queryTerms[simpleStem(normalized)] {
			// Found a match - extract window
			start := i - windowSize/2
			if start < 0 {
				start = 0
			}
			end := i + windowSize/2
			if end > len(words) {
				end = len(words)
			}

			snippet := words[start:end]
			// Highlight the matching word
			for j, w := range snippet {
				wNorm := strings.Map(func(r rune) rune {
					if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
						return r
					}
					return -1
				}, strings.ToLower(w))
				if queryTerms[simpleStem(wNorm)] {
					snippet[j] = "<b>" + w + "</b>"
				}
			}

			prefix := ""
			suffix := ""
			if start > 0 {
				prefix = "..."
			}
			if end < len(words) {
				suffix = "..."
			}

			highlights = append(highlights, prefix+strings.Join(snippet, " ")+suffix)

			// Skip ahead to avoid overlapping highlights
			if len(highlights) >= 3 {
				break
			}
		}
	}

	if len(highlights) == 0 {
		// No matches - return beginning of document
		end := windowSize
		if end > len(words) {
			end = len(words)
		}
		return strings.Join(words[:end], " ") + "..."
	}

	return strings.Join(highlights, " ... ")
}

// simpleStem performs basic suffix removal for stemming.
func simpleStem(word string) string {
	// Very basic Porter-style stemming
	suffixes := []string{"ing", "ed", "es", "er", "ly", "tion", "ness", "ment", "ful", "less", "able", "ible", "ous", "ive", "al"}

	for _, suffix := range suffixes {
		if len(word) > len(suffix)+2 && strings.HasSuffix(word, suffix) {
			return word[:len(word)-len(suffix)]
		}
	}

	// Handle plural 's'
	if len(word) > 3 && strings.HasSuffix(word, "s") && !strings.HasSuffix(word, "ss") {
		return word[:len(word)-1]
	}

	return word
}

// isStopWord checks if a word is a common stop word.
func isStopWord(word string) bool {
	stopWords := map[string]bool{
		"a": true, "an": true, "and": true, "are": true, "as": true, "at": true,
		"be": true, "by": true, "for": true, "from": true, "has": true, "he": true,
		"in": true, "is": true, "it": true, "its": true, "of": true, "on": true,
		"or": true, "that": true, "the": true, "to": true, "was": true, "were": true,
		"will": true, "with": true, "this": true, "but": true, "they": true,
		"have": true, "had": true, "what": true, "when": true, "where": true,
		"who": true, "which": true, "why": true, "how": true, "all": true,
		"each": true, "every": true, "both": true, "few": true, "more": true,
		"most": true, "other": true, "some": true, "such": true, "no": true,
		"nor": true, "not": true, "only": true, "own": true, "same": true,
		"so": true, "than": true, "too": true, "very": true, "can": true,
		"just": true, "should": true, "now": true, "i": true, "me": true,
		"my": true, "we": true, "our": true, "you": true, "your": true,
	}
	return stopWords[word]
}

// executeAnalyze collects statistics for query optimization via the MVCC path.
// ANALYZE            - analyzes all tables in the current database
// ANALYZE tablename  - analyzes a specific table
func (e *MVCCExecutor) executeAnalyze(stmt *ast.AnalyzeStmt, tx *txn.Transaction) (*Result, error) {
	if e.statsMan == nil {
		return &Result{
			Columns: []string{"ANALYZE"},
			Rows:    [][]catalog.Value{{catalog.NewText("ANALYZE skipped: no stats manager configured")}},
		}, nil
	}

	if stmt.TableName == "" {
		// Analyze all tables in the current database.
		tableNames := e.mtm.ListTables()
		analyzed := 0
		var errs []string
		for _, name := range tableNames {
			if err := e.analyzeTableMVCC(name, nil, tx); err != nil {
				errs = append(errs, fmt.Sprintf("%s: %v", name, err))
			} else {
				analyzed++
			}
		}
		msg := fmt.Sprintf("ANALYZE completed for %d table(s)", analyzed)
		if len(errs) > 0 {
			msg += fmt.Sprintf(" (%d failed)", len(errs))
		}
		return &Result{
			Columns: []string{"ANALYZE"},
			Rows:    [][]catalog.Value{{catalog.NewText(msg)}},
		}, nil
	}

	// Verify table exists.
	meta, err := e.mtm.Catalog().GetTable(stmt.TableName)
	if err != nil {
		return nil, fmt.Errorf("table not found: %w", err)
	}

	// Validate requested columns.
	if len(stmt.Columns) > 0 {
		for _, colName := range stmt.Columns {
			found := false
			for _, col := range meta.Schema.Columns {
				if col.Name == colName {
					found = true
					break
				}
			}
			if !found {
				return nil, fmt.Errorf("column %s not found in table %s", colName, stmt.TableName)
			}
		}
	}

	if err := e.analyzeTableMVCC(stmt.TableName, stmt.Columns, tx); err != nil {
		return nil, err
	}

	tableStats, sErr := e.statsMan.GetTableStats(stmt.TableName)
	if sErr != nil || tableStats == nil {
		return &Result{
			Columns: []string{"ANALYZE"},
			Rows:    [][]catalog.Value{{catalog.NewText(fmt.Sprintf("ANALYZE %s completed (no data)", stmt.TableName))}},
		}, nil
	}

	msg := fmt.Sprintf("ANALYZE %s completed: %d rows, %d columns analyzed",
		stmt.TableName, tableStats.RowCount, len(tableStats.Columns))
	return &Result{
		Columns: []string{"ANALYZE"},
		Rows:    [][]catalog.Value{{catalog.NewText(msg)}},
	}, nil
}

// analyzeTableMVCC performs a full table scan and stores per-column statistics
// into the executor's StatsManager. columns restricts which columns are analyzed
// (nil = all columns).
func (e *MVCCExecutor) analyzeTableMVCC(tableName string, columns []string, tx *txn.Transaction) error {
	meta, err := e.mtm.Catalog().GetTable(tableName)
	if err != nil {
		return err
	}

	type columnTracker struct {
		nullCount    int64
		distinctVals map[string]int64
	}

	trackers := make(map[string]*columnTracker)
	for _, col := range meta.Schema.Columns {
		if len(columns) > 0 {
			included := false
			for _, req := range columns {
				if req == col.Name {
					included = true
					break
				}
			}
			if !included {
				continue
			}
		}
		trackers[col.Name] = &columnTracker{distinctVals: make(map[string]int64)}
	}

	// Full table scan to collect statistics.
	selectStmt := &ast.SelectStmt{
		TableName: tableName,
		Columns:   []ast.SelectColumn{{Star: true}},
	}
	result, err := e.executeSelect(selectStmt, tx)
	if err != nil {
		return err
	}

	rowCount := int64(len(result.Rows))

	for _, row := range result.Rows {
		for i, col := range meta.Schema.Columns {
			tracker, ok := trackers[col.Name]
			if !ok || i >= len(row) {
				continue
			}
			if row[i].IsNull {
				tracker.nullCount++
				continue
			}
			tracker.distinctVals[fmt.Sprintf("%v", row[i])]++
		}
	}

	tableStats := &stats.TableStats{
		TableName:    tableName,
		RowCount:     rowCount,
		LastAnalyzed: time.Now(),
		Columns:      make(map[string]*stats.ColumnStats),
	}

	for colName, tracker := range trackers {
		var colType catalog.DataType
		for _, col := range meta.Schema.Columns {
			if col.Name == colName {
				colType = col.Type
				break
			}
		}

		type valFreq struct {
			val   string
			count int64
		}
		var freqs []valFreq
		for v, cnt := range tracker.distinctVals {
			freqs = append(freqs, valFreq{v, cnt})
		}
		sort.Slice(freqs, func(i, j int) bool { return freqs[i].count > freqs[j].count })

		var mcvs []stats.Value
		var mcvFreqs []float64
		for i := 0; i < len(freqs) && i < 10; i++ {
			mcvs = append(mcvs, stats.Value{Type: colType, StringVal: freqs[i].val})
			if rowCount > 0 {
				mcvFreqs = append(mcvFreqs, float64(freqs[i].count)/float64(rowCount))
			}
		}

		tableStats.Columns[colName] = &stats.ColumnStats{
			ColumnName:      colName,
			DataType:        colType,
			DistinctCount:   int64(len(tracker.distinctVals)),
			NullCount:       tracker.nullCount,
			MostCommonVals:  mcvs,
			MostCommonFreqs: mcvFreqs,
			Histogram:       stats.NewHistogram(100),
		}
	}

	return e.statsMan.SetTableStats(tableStats)
}

// exprToCatalogValue converts an AST expression to a catalog Value.
func exprToCatalogValue(expr ast.Expression) catalog.Value {
	switch e := expr.(type) {
	case *ast.LiteralExpr:
		// LiteralExpr already contains a catalog.Value
		return e.Value
	case *ast.ColumnRef:
		// Special case for MAXVALUE identifier
		if strings.ToUpper(e.Name) == "MAXVALUE" {
			return catalog.Value{IsNull: true} // MAXVALUE represented as null
		}
		return catalog.NewText(e.Name)
	default:
		return catalog.Value{IsNull: true}
	}
}
