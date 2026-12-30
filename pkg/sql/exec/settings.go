package exec

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// Savepoints and settings of a session.

type savepoint struct {
	name string
	mark int // how many writes the transaction had made
}

func (s *Session) handleSavepoint(stmt *ast.SavepointStmt) (*Result, error) {
	if s.currentTx == nil {
		return nil, sqlstate.Errorf(sqlstate.NoActiveTransaction, "%s can only be used in a transaction", stmt.Action)
	}
	done := &Result{Message: stmt.Action}
	if stmt.Action == "SAVEPOINT" {
		mark := len(s.currentTx.Writes)
		if len(s.savepoints) == 0 {
			// Like a statement that is still running, this keeps the writes.
			mark = s.mtm.BeginStatement(s.currentTx)
		}
		s.savepoints = append(s.savepoints, savepoint{stmt.Name, mark})
		return done, nil
	}
	i := len(s.savepoints) - 1
	for i >= 0 && s.savepoints[i].name != stmt.Name {
		i--
	}
	if i < 0 {
		return nil, sqlstate.Errorf(sqlstate.InvalidSavepoint, "savepoint %q does not exist", stmt.Name)
	}
	if stmt.Action == "ROLLBACK TO" {
		s.savepoints = s.savepoints[:i+1]
		s.mtm.BeginStatement(s.currentTx)
		return done, s.mtm.EndStatement(s.currentTx, s.savepoints[i].mark, true)
	}
	s.savepoints = s.savepoints[:i]
	if i == 0 {
		return done, s.mtm.EndStatement(s.currentTx, 0, false)
	}
	return done, nil
}

// writes reports whether a statement may change anything that lasts.
func writes(stmt ast.Statement) bool {
	if with := ast.WithOf(stmt); with != nil && slices.ContainsFunc(with.CTEs, func(c ast.CTE) bool { return c.Change != nil }) {
		return true
	}
	switch stmt := stmt.(type) {
	case *ast.SelectStmt:
		return stmt.Lock != nil
	case *ast.DeclareCursorStmt:
		return writes(stmt.Query)
	case *ast.FetchStmt, *ast.CloseCursorStmt, *ast.LockTableStmt,
		*ast.UnionStmt, *ast.ShowStmt, *ast.ShowProceduresStmt, *ast.ShowFunctionsStmt,
		*ast.PrepareStmt, *ast.ExecuteStmt, *ast.DeallocateStmt, *ast.UseDatabaseStmt:
		return false
	case *ast.ExplainStmt:
		return stmt.Analyze && writes(stmt.Statement)
	}
	return true
}

// setting is something that clients set or read, for which there is only one
// possible value here, or that has no effect.
type setting struct {
	initial string
	allowed []string // in lower case; if empty, any value is accepted
}

var knownSettings = map[string]setting{
	"application_name":                    {},
	"bytea_output":                        {initial: "hex", allowed: []string{"hex"}},
	"check_function_bodies":               {initial: "on"},
	"client_encoding":                     {initial: "UTF8", allowed: []string{"utf8", "utf-8", "unicode"}},
	"client_min_messages":                 {initial: "notice"},
	"datestyle":                           {initial: "ISO, MDY", allowed: []string{"iso", "iso, mdy", "iso, dmy", "iso, ymd"}},
	"default_transaction_isolation":       {initial: "read committed"},
	"default_transaction_read_only":       {initial: "off"},
	"default_table_access_method":         {initial: "heap"},
	"default_tablespace":                  {},
	"escape_string_warning":               {initial: "on"},
	"extra_float_digits":                  {initial: "1"},
	"idle_in_transaction_session_timeout": {initial: "0", allowed: []string{"0", "0ms"}},
	"integer_datetimes":                   {initial: "on", allowed: []string{"on"}},
	"intervalstyle":                       {initial: "postgres", allowed: []string{"postgres"}},
	"is_superuser":                        {initial: "off", allowed: []string{}},
	"jit":                                 {initial: "off"},
	"lc_collate":                          {initial: "C", allowed: []string{"c"}},
	"lc_ctype":                            {initial: "C", allowed: []string{"c"}},
	"lc_messages":                         {initial: "C"},
	"lock_timeout":                        {initial: "60s"},
	"max_identifier_length":               {initial: "128", allowed: []string{"128"}},
	"max_index_keys":                      {initial: "32", allowed: []string{"32"}},
	"row_security":                        {initial: "off", allowed: []string{"off"}},
	"search_path":                         {initial: `"$user", public`},
	"server_encoding":                     {initial: "UTF8", allowed: []string{"utf8"}},
	"server_version":                      {initial: ServerVersion, allowed: []string{ServerVersion}},
	"server_version_num":                  {initial: "150000", allowed: []string{"150000"}},
	"session_authorization":               {},
	"session_replication_role":            {initial: "origin", allowed: []string{"origin"}},
	"standard_conforming_strings":         {initial: "on", allowed: []string{"on", "true", "1", "yes"}},
	"statement_timeout":                   {initial: "0", allowed: []string{"0", "0ms", "0s"}},
	"synchronous_commit":                  {initial: "on"},
	"synchronize_seqscans":                {initial: "on"},
	"timezone":                            {initial: "UTC", allowed: []string{"utc", "gmt", "etc/utc", "0", "+00:00", "+00", "-00:00", "z", "zulu", "local"}},
	"transaction_isolation":               {},
	"transaction_timeout":                 {initial: "0", allowed: []string{"0", "0ms", "0s"}},
	"xmloption":                           {initial: "content"},
	"transaction_read_only":               {},
}

func settingNames() []string { return slices.Sorted(maps.Keys(knownSettings)) }

func (s *Session) handleSet(stmt *ast.SetStmt) (*Result, error) {
	if stmt.Name == "constraints" {
		return &Result{Message: "SET CONSTRAINTS"}, nil
	}
	if stmt.Name == "transaction_snapshot" {
		return s.importSnapshot(stmt.Value)
	}
	if stmt.Reset {
		if stmt.Name == "all" {
			s.settings = nil
			return &Result{Message: "RESET"}, nil
		}
		if _, ok := knownSettings[stmt.Name]; !ok {
			return nil, unknownSetting(stmt.Name)
		}
		delete(s.settings, stmt.Name)
		return &Result{Message: "RESET"}, nil
	}
	if err := s.set(stmt.Name, stmt.Value); err != nil {
		return nil, err
	}
	if stmt.Also != nil {
		return s.handleSet(stmt.Also)
	}
	return &Result{Message: "SET"}, nil
}

func isOn(value string) bool {
	return slices.Contains([]string{"on", "true", "1", "yes"}, strings.ToLower(value))
}

// lockTimeout returns how long to wait for another transaction.
func (s *Session) lockTimeout() time.Duration {
	value, _ := s.Setting("lock_timeout")
	d, _ := parseTimeout(value)
	if d == 0 {
		return math.MaxInt64 / 2 // as in PostgreSQL
	}
	return d
}

// parseTimeout reads a time such as 500 (in milliseconds), 10s or 2min.
func parseTimeout(value string) (time.Duration, error) {
	text := strings.ReplaceAll(strings.ReplaceAll(value, " ", ""), "min", "m")
	if _, err := strconv.Atoi(text); err == nil {
		text += "ms"
	}
	d, err := time.ParseDuration(text)
	if err != nil || d < 0 {
		return 0, sqlstate.Errorf("22023", "invalid timeout %q", value)
	}
	return d, nil
}

func unknownSetting(name string) error {
	return sqlstate.Errorf(sqlstate.UndefinedObject, "unknown setting %q", name)
}

// set sets a setting. A value that would need something else to happen than
// what does is an error, so that nobody relies on it.
func (s *Session) set(name, value string) error {
	lower := strings.ToLower(value)
	switch name {
	case "transaction_isolation", "default_transaction_isolation":
		if !slices.Contains([]string{"repeatable read", "read committed", "read uncommitted"}, lower) {
			return sqlstate.Errorf(sqlstate.FeatureNotSupported, "isolation level %q is not supported: the strictest is REPEATABLE READ", value)
		}
		if name == "transaction_isolation" {
			if s.currentTx != nil && !s.fresh && s.readCommitted != isReadCommitted(lower) {
				return sqlstate.Errorf(sqlstate.ActiveTransaction, "the isolation level must be set before any query")
			}
			if s.currentTx != nil {
				s.readCommitted = isReadCommitted(lower)
			}
			return nil
		}
		value = lower
	case "transaction_read_only":
		if s.currentTx != nil {
			s.readOnly = isOn(value)
		}
		return nil
	case "default_table_access_method":
		if lower != "heap" && lower != "column" {
			return sqlstate.Errorf(sqlstate.UndefinedObject, "access method %q does not exist: there are heap and column", value)
		}
		value = lower
	case "lock_timeout":
		if _, err := parseTimeout(value); err != nil {
			return err
		}
	}
	if name == "client_encoding" { // written in many ways, even with quotes
		lower = strings.Trim(lower, "'")
	}
	known, ok := knownSettings[name]
	if !ok {
		if strings.Contains(name, ".") { // of the application itself
			known = setting{}
		} else {
			return unknownSetting(name)
		}
	}
	if known.allowed != nil && !slices.Contains(known.allowed, lower) {
		return sqlstate.Errorf(sqlstate.FeatureNotSupported, "%s cannot be set to %q: only %s is supported", name, value, known.initial)
	}
	if known.allowed != nil {
		return nil // it means the same as the value there is
	}
	if s.settings == nil {
		s.settings = make(map[string]string)
	}
	s.settings[name] = value
	return nil
}

// SetSetting is SET name = value.
func (s *Session) SetSetting(name, value string) error { return s.set(strings.ToLower(name), value) }

// Setting returns the value of a setting.
func (s *Session) Setting(name string) (string, error) {
	switch name {
	case "transaction_read_only":
		if s.currentTx == nil {
			return s.Setting("default_transaction_read_only")
		}
		if s.readOnly {
			return "on", nil
		}
		return "off", nil
	case "transaction_isolation":
		if s.currentTx == nil {
			return s.Setting("default_transaction_isolation")
		}
		if s.readCommitted {
			return "read committed", nil
		}
		return "repeatable read", nil
	case "is_superuser":
		if s.userCat == nil {
			return "on", nil
		}
		if user, err := s.userCat.GetUser(s.currentUser); err == nil && user.Superuser {
			return "on", nil
		}
	case "session_authorization":
		return s.executor.userName(), nil
	}
	if value, ok := s.settings[name]; ok {
		return value, nil
	}
	known, ok := knownSettings[name]
	if !ok {
		return "", unknownSetting(name)
	}
	return known.initial, nil
}

func (s *Session) showSetting(name string) (*Result, error) {
	if name == "all" {
		result := &Result{Columns: []string{"name", "setting"}}
		for _, name := range settingNames() {
			value, _ := s.Setting(name)
			result.Rows = append(result.Rows, []catalog.Value{catalog.NewText(name), catalog.NewText(value)})
		}
		return result, nil
	}
	value, err := s.Setting(name)
	if err != nil {
		return nil, fmt.Errorf("SHOW: %w", err)
	}
	return &Result{Columns: []string{name}, Rows: [][]catalog.Value{{catalog.NewText(value)}}}, nil
}
