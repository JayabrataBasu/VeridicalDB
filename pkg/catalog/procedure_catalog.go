package catalog

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
)

// ProcedureType distinguishes procedures from functions.
type ProcedureType int

const (
	ProcTypeProcedure ProcedureType = iota
	ProcTypeFunction
)

// String returns the string representation of ProcedureType.
func (t ProcedureType) String() string {
	switch t {
	case ProcTypeProcedure:
		return "PROCEDURE"
	case ProcTypeFunction:
		return "FUNCTION"
	default:
		return "UNKNOWN"
	}
}

// ParamMode represents the mode of a parameter.
type ParamMode int

const (
	ParamModeIn    ParamMode = iota // IN (default, input only)
	ParamModeOut                    // OUT (output only)
	ParamModeInOut                  // INOUT (input and output)
)

// String returns the string representation of ParamMode.
func (m ParamMode) String() string {
	switch m {
	case ParamModeIn:
		return "IN"
	case ParamModeOut:
		return "OUT"
	case ParamModeInOut:
		return "INOUT"
	default:
		return "IN"
	}
}

// ProcParamMeta holds metadata for a procedure/function parameter.
type ProcParamMeta struct {
	Name        string    `json:"name"`
	Type        DataType  `json:"type"`
	Mode        ParamMode `json:"mode"`
	HasDefault  bool      `json:"has_default,omitempty"`
	DefaultExpr string    `json:"default_expr,omitempty"` // stored as text for simplicity
}

// ProcedureMeta holds metadata for a stored procedure or function.
type ProcedureMeta struct {
	Name       string          `json:"name"`
	Database   string          `json:"database,omitempty"` // empty: visible from every database
	Type       ProcedureType   `json:"type"`               // PROCEDURE or FUNCTION
	Params     []ProcParamMeta `json:"params"`
	ReturnType DataType        `json:"return_type,omitempty"` // only for functions
	Language   string          `json:"language"`              // e.g., "plpgsql", "sql"
	Body       string          `json:"body"`                  // original body text
	Owner      string          `json:"owner,omitempty"`
	Strict     bool            `json:"strict,omitempty"` // the result is NULL if an argument is
	Void       bool            `json:"void,omitempty"`   // a function without a result
	CreatedAt  int64           `json:"created_at"`
}

// ProcedureCatalog manages stored procedure and function metadata. Like Catalog,
// it resolves names in one database first, then among those that belong to none.
type ProcedureCatalog struct {
	*procedureState
	database string
}

type procedureState struct {
	mu         sync.RWMutex
	dataDir    string
	procedures map[string]*ProcedureMeta // qualified name -> procedure
	functions  map[string]*ProcedureMeta // qualified name -> function
}

// ForDatabase returns a view of the same catalog that resolves names in another
// database.
func (pc *ProcedureCatalog) ForDatabase(database string) *ProcedureCatalog {
	return &ProcedureCatalog{procedureState: pc.procedureState, database: database}
}

// DropDatabase removes the procedures and functions that belong to a database.
func (pc *ProcedureCatalog) DropDatabase(database string) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	inDatabase := func(_ string, p *ProcedureMeta) bool { return p.Database == database }
	maps.DeleteFunc(pc.procedures, inDatabase)
	maps.DeleteFunc(pc.functions, inDatabase)
	return pc.save()
}

// find resolves a name in procedures or functions. The caller holds the lock.
func (pc *ProcedureCatalog) find(in map[string]*ProcedureMeta, name string) (*ProcedureMeta, bool) {
	if p, ok := in[Qualify(pc.database, name)]; ok {
		return p, true
	}
	if p, ok := in[name]; ok && p.Database == "" {
		return p, true
	}
	for _, p := range in {
		if strings.EqualFold(p.Name, name) && (p.Database == "" || p.Database == pc.database) {
			return p, true
		}
	}
	return nil, false
}

// list returns the visible entries, ordered by name.
func (pc *ProcedureCatalog) list(in map[string]*ProcedureMeta) []*ProcedureMeta {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	result := make([]*ProcedureMeta, 0, len(in))
	for _, p := range in {
		if p.Database == "" || p.Database == pc.database {
			result = append(result, p)
		}
	}
	slices.SortFunc(result, func(a, b *ProcedureMeta) int { return strings.Compare(a.Name, b.Name) })
	return result
}

// NewProcedureCatalog creates or loads a procedure catalog from dataDir.
func NewProcedureCatalog(dataDir string) (*ProcedureCatalog, error) {
	pc := &ProcedureCatalog{procedureState: &procedureState{
		dataDir:    dataDir,
		procedures: make(map[string]*ProcedureMeta),
		functions:  make(map[string]*ProcedureMeta),
	}}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, err
	}
	if err := pc.load(); err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	return pc, nil
}

func (pc *ProcedureCatalog) catalogPath() string {
	return filepath.Join(pc.dataDir, "procedures.json")
}

// load reads procedure catalog from disk.
func (pc *ProcedureCatalog) load() error {
	data, err := os.ReadFile(pc.catalogPath())
	if err != nil {
		return err
	}
	var state struct {
		Procedures []*ProcedureMeta `json:"procedures"`
		Functions  []*ProcedureMeta `json:"functions"`
	}
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}
	for _, p := range state.Procedures {
		pc.procedures[Qualify(p.Database, p.Name)] = p
	}
	for _, f := range state.Functions {
		pc.functions[Qualify(f.Database, f.Name)] = f
	}
	return nil
}

// save writes procedure catalog to disk.
func (pc *ProcedureCatalog) save() error {
	var state struct {
		Procedures []*ProcedureMeta `json:"procedures"`
		Functions  []*ProcedureMeta `json:"functions"`
	}
	for _, p := range pc.procedures {
		state.Procedures = append(state.Procedures, p)
	}
	for _, f := range pc.functions {
		state.Functions = append(state.Functions, f)
	}
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	return storage.WriteFileAtomic(pc.catalogPath(), data, 0o644)
}

// CreateProcedure creates a new stored procedure.
func (pc *ProcedureCatalog) CreateProcedure(meta *ProcedureMeta) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()

	if _, exists := pc.find(pc.procedures, meta.Name); exists {
		return fmt.Errorf("procedure %q already exists", meta.Name)
	}

	meta.Type = ProcTypeProcedure
	meta.Database = pc.database
	pc.procedures[Qualify(meta.Database, meta.Name)] = meta
	return pc.save()
}

// CreateOrReplaceProcedure creates or replaces a stored procedure.
func (pc *ProcedureCatalog) CreateOrReplaceProcedure(meta *ProcedureMeta) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()

	meta.Type = ProcTypeProcedure
	meta.Database = pc.database
	pc.procedures[Qualify(meta.Database, meta.Name)] = meta
	return pc.save()
}

// CreateFunction creates a new stored function.
func (pc *ProcedureCatalog) CreateFunction(meta *ProcedureMeta) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()

	if _, exists := pc.find(pc.functions, meta.Name); exists {
		return fmt.Errorf("function %q already exists", meta.Name)
	}

	meta.Type = ProcTypeFunction
	meta.Database = pc.database
	pc.functions[Qualify(meta.Database, meta.Name)] = meta
	return pc.save()
}

// CreateOrReplaceFunction creates or replaces a stored function.
func (pc *ProcedureCatalog) CreateOrReplaceFunction(meta *ProcedureMeta) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()

	meta.Type = ProcTypeFunction
	meta.Database = pc.database
	pc.functions[Qualify(meta.Database, meta.Name)] = meta
	return pc.save()
}

// GetProcedure retrieves a stored procedure by name.
func (pc *ProcedureCatalog) GetProcedure(name string) (*ProcedureMeta, bool) {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	return pc.find(pc.procedures, name)
}

// GetFunction retrieves a stored function by name.
func (pc *ProcedureCatalog) GetFunction(name string) (*ProcedureMeta, bool) {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	return pc.find(pc.functions, name)
}

// DropProcedure removes a stored procedure.
func (pc *ProcedureCatalog) DropProcedure(name string, ifExists bool) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()

	p, exists := pc.find(pc.procedures, name)
	if !exists {
		if ifExists {
			return nil
		}
		return fmt.Errorf("procedure %q does not exist", name)
	}

	delete(pc.procedures, Qualify(p.Database, p.Name))
	return pc.save()
}

// DropFunction removes a stored function.
func (pc *ProcedureCatalog) DropFunction(name string, ifExists bool) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()

	p, exists := pc.find(pc.functions, name)
	if !exists {
		if ifExists {
			return nil
		}
		return fmt.Errorf("function %q does not exist", name)
	}

	delete(pc.functions, Qualify(p.Database, p.Name))
	return pc.save()
}

// ListProcedures returns all stored procedures.
func (pc *ProcedureCatalog) ListProcedures() []*ProcedureMeta {
	return pc.list(pc.procedures)
}

// ListFunctions returns all stored functions.
func (pc *ProcedureCatalog) ListFunctions() []*ProcedureMeta {
	return pc.list(pc.functions)
}

// ProcedureExists checks if a procedure exists.
func (pc *ProcedureCatalog) ProcedureExists(name string) bool {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	_, exists := pc.find(pc.procedures, name)
	return exists
}

// FunctionExists checks if a function exists.
func (pc *ProcedureCatalog) FunctionExists(name string) bool {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	_, exists := pc.find(pc.functions, name)
	return exists
}

// SetOwner changes the owner of a function or procedure.
func (pc *ProcedureCatalog) SetOwner(meta *ProcedureMeta, owner string) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	return pc.changeOwners(func(m *ProcedureMeta) bool { return m == meta }, owner)
}

// Disown clears a user's ownership in all databases.
func (pc *ProcedureCatalog) Disown(user string) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()
	return pc.changeOwners(func(m *ProcedureMeta) bool { return m.Owner == user }, "")
}

// changeOwners replaces the entries that match by copies with another owner,
// since others may be reading them. The caller holds the lock.
func (pc *ProcedureCatalog) changeOwners(match func(*ProcedureMeta) bool, owner string) error {
	old := make(map[*ProcedureMeta]*ProcedureMeta) // by copy
	for _, all := range []map[string]*ProcedureMeta{pc.procedures, pc.functions} {
		for key, m := range all {
			if match(m) {
				changed := *m
				changed.Owner = owner
				all[key] = &changed
				old[&changed] = m
			}
		}
	}
	if len(old) == 0 {
		return nil
	}
	err := pc.save()
	if err != nil {
		for _, all := range []map[string]*ProcedureMeta{pc.procedures, pc.functions} {
			for key, m := range all {
				if before := old[m]; before != nil {
					all[key] = before
				}
			}
		}
	}
	return err
}
