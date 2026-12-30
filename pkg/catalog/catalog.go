package catalog

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
)

// TableMeta holds metadata for a table. A TableMeta obtained from a Catalog is
// shared and must not be modified; use Catalog.AlterTable.
type TableMeta struct {
	ID   int    `json:"id"`
	Name string `json:"name"`

	// Database is the database the table belongs to. It is empty for tables
	// created before databases were isolated, or without a database manager;
	// those are visible from every database.
	Database string `json:"database,omitempty"`

	// File names the table's storage. It is unique and never reused, so a table
	// cannot pick up rows left by another of the same name. Empty means Name,
	// as for tables created before this field existed.
	File string `json:"file,omitempty"`

	// Owner is the user who created the table, if one was authenticated.
	Owner string `json:"owner,omitempty"`

	StorageType   string         `json:"storage_type"` // "row" or "column" (future)
	Schema        *Schema        `json:"-"`
	Columns       []Column       `json:"columns"`
	ForeignKeys   []ForeignKey   `json:"foreign_keys"`
	PartitionSpec *PartitionSpec `json:"partition_spec,omitempty"` // Optional partitioning

	// Layout lists the columns as stored in each row, including dropped ones.
	// The others correspond, in order, to Columns. Nil means the same as
	// Columns: no column has been dropped.
	Layout []LayoutColumn `json:"layout,omitempty"`

	physical *Schema // Layout, or Columns if there is none
}

// LayoutColumn is one column of a table's stored rows.
type LayoutColumn struct {
	Column
	Dropped bool `json:"dropped,omitempty"`
}

// QualifiedName identifies the table across databases. Indexes, triggers and
// privileges refer to tables by this name.
func (t *TableMeta) QualifiedName() string { return Qualify(t.Database, t.Name) }

// StorageName is the table's name in the storage layer, the WAL and RIDs.
func (t *TableMeta) StorageName() string {
	if t.File != "" {
		return t.File
	}
	return t.Name
}

// Qualify returns the name an object in a database is known by across
// databases. SQL identifiers cannot contain a dot, so it is unambiguous.
func Qualify(database, name string) string {
	if database == "" {
		return name
	}
	return database + "." + name
}

// SplitQualified undoes Qualify.
func SplitQualified(qualified string) (database, name string) {
	if db, name, ok := strings.Cut(qualified, "."); ok {
		return db, name
	}
	return "", qualified
}

// EncodeRow encodes a row for storage.
func (t *TableMeta) EncodeRow(values []Value) ([]byte, error) {
	if t.Layout == nil {
		return EncodeRow(t.Schema, values)
	}
	if err := t.Schema.Validate(values); err != nil {
		return nil, err
	}
	stored := make([]Value, 0, len(t.Layout))
	next := 0
	for _, col := range t.Layout {
		if col.Dropped {
			stored = append(stored, Null(col.Type))
			continue
		}
		stored = append(stored, values[next])
		next++
	}
	return EncodeRow(t.physical, stored)
}

// DecodeRow decodes a stored row.
func (t *TableMeta) DecodeRow(data []byte) ([]Value, error) {
	stored, err := DecodeRow(t.physical, data)
	if err != nil || t.Layout == nil {
		return stored, err
	}
	values := make([]Value, 0, len(t.Columns))
	for i, col := range t.Layout {
		if !col.Dropped {
			values = append(values, stored[i])
		}
	}
	return values, nil
}

// AddColumn appends a column. Existing rows read as its default, or NULL.
func (t *TableMeta) AddColumn(col Column) {
	col.Micros = true
	t.Columns = append(t.Columns, col)
	if t.Layout != nil {
		t.Layout = append(t.Layout, LayoutColumn{Column: col})
	}
}

// KeepLayout records how rows are stored now, apart from the columns, so that
// these can be changed without giving existing rows another meaning. That
// matters for the default of a column that was added to them.
func (t *TableMeta) KeepLayout() {
	if t.Layout == nil {
		for _, col := range t.Columns {
			t.Layout = append(t.Layout, LayoutColumn{Column: col})
		}
	}
}

// DropColumn removes the column at index i. Its values stay in existing rows
// and are skipped when they are read.
func (t *TableMeta) DropColumn(i int) {
	t.KeepLayout()
	live := 0
	for j := range t.Layout {
		if t.Layout[j].Dropped {
			continue
		}
		if live == i {
			t.Layout[j].Dropped = true
			t.Layout[j].NotNull = false
			break
		}
		live++
	}
	t.Columns = slices.Delete(t.Columns, i, i+1)
}

// RenameColumn renames the column at index i, and the uses of it in the table's
// own constraints and partitioning.
func (t *TableMeta) RenameColumn(i int, name string) {
	old := t.Columns[i].Name
	t.Columns[i].Name = name
	rename := func(cols []string) {
		for j := range cols {
			if strings.EqualFold(cols[j], old) {
				cols[j] = name
			}
		}
	}
	for _, fk := range t.ForeignKeys {
		rename(fk.Columns)
	}
	if t.PartitionSpec != nil {
		rename(t.PartitionSpec.Columns)
	}
	for j := range t.Columns {
		for k := range t.Columns[j].Checks {
			check := &t.Columns[j].Checks[k]
			check.Expr = renameIdentifier(check.Expr, old, name)
		}
	}
}

// identifierOrString matches a quoted string, so that its contents are skipped,
// or an identifier, which may be quoted too.
var identifierOrString = regexp.MustCompile(`'(?:[^']|'')*'|"(?:[^"]|"")*"|[A-Za-z_][A-Za-z0-9_]*`)

func isIdentifier(tok, name string) bool {
	if strings.HasPrefix(tok, `"`) {
		tok = strings.ReplaceAll(tok[1:len(tok)-1], `""`, `"`)
	}
	return strings.EqualFold(tok, name)
}

// MentionsColumn reports whether an expression, as text, uses a column.
func MentionsColumn(expr, column string) bool {
	return slices.ContainsFunc(identifierOrString.FindAllString(expr, -1), func(tok string) bool {
		return isIdentifier(tok, column)
	})
}

func renameIdentifier(expr, old, name string) string {
	return identifierOrString.ReplaceAllStringFunc(expr, func(tok string) string {
		if isIdentifier(tok, old) {
			return token.QuoteName(name)
		}
		return tok
	})
}

// clone returns a copy whose columns and keys can be changed.
func (t *TableMeta) clone() *TableMeta {
	c := *t
	c.Columns = slices.Clone(t.Columns)
	for i := range c.Columns {
		c.Columns[i].Checks = slices.Clone(c.Columns[i].Checks)
	}
	c.Layout = slices.Clone(t.Layout)
	c.ForeignKeys = slices.Clone(t.ForeignKeys)
	for i, fk := range c.ForeignKeys {
		c.ForeignKeys[i].Columns = slices.Clone(fk.Columns)
		c.ForeignKeys[i].RefColumns = slices.Clone(fk.RefColumns)
	}
	if t.PartitionSpec != nil {
		ps := *t.PartitionSpec
		ps.Columns = slices.Clone(ps.Columns)
		c.PartitionSpec = &ps
	}
	return &c
}

// finish derives the unexported and unsaved fields.
func (t *TableMeta) finish() {
	t.Schema = NewSchema(t.Columns)
	t.Schema.ForeignKeys = t.ForeignKeys
	t.physical = t.Schema
	if t.Layout != nil {
		cols := make([]Column, len(t.Layout))
		for i, col := range t.Layout {
			cols[i] = col.Column
			cols[i].NotNull = false // that is checked with Columns
		}
		t.physical = NewSchema(cols)
	}
}

// Catalog manages table metadata, persisted to a JSON file. Names are resolved
// in one database: its own tables first, then those that belong to none.
type Catalog struct {
	*catalogState
	database string
}

type catalogState struct {
	mu        sync.RWMutex
	dataDir   string
	tables    map[string]*TableMeta // by qualified name
	views     map[string]*View      // by qualified name
	sequences map[string]*Sequence  // by qualified name
	nextID    int
}

// NewCatalog creates or loads a catalog from dataDir.
func NewCatalog(dataDir string) (*Catalog, error) {
	c := &Catalog{catalogState: &catalogState{
		dataDir:   dataDir,
		tables:    make(map[string]*TableMeta),
		views:     make(map[string]*View),
		sequences: make(map[string]*Sequence),
		nextID:    1,
	}}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, err
	}
	if err := c.load(); err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	return c, nil
}

// ForDatabase returns a view of the same catalog that resolves names in another
// database.
func (c *Catalog) ForDatabase(database string) *Catalog {
	return &Catalog{catalogState: c.catalogState, database: database}
}

// Database returns the database names are resolved in.
func (c *Catalog) Database() string { return c.database }

func (c *catalogState) catalogPath() string {
	return filepath.Join(c.dataDir, "catalog.json")
}

// DataDir returns the data directory path for this catalog.
func (c *catalogState) DataDir() string {
	return c.dataDir
}

// load reads catalog from disk.
func (c *catalogState) load() error {
	data, err := os.ReadFile(c.catalogPath())
	if err != nil {
		return err
	}
	var state struct {
		Tables    []*TableMeta `json:"tables"`
		Views     []*View      `json:"views"`
		Sequences []*Sequence  `json:"sequences"`
		NextID    int          `json:"next_id"`
	}
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}
	c.nextID = state.NextID
	for _, t := range state.Tables {
		for i := range t.Columns {
			if col := &t.Columns[i]; col.CheckExpr != "" {
				col.Checks = append(col.Checks, Check{Name: t.Name + "_" + col.Name + "_check", Expr: col.CheckExpr})
				col.CheckExpr = ""
			}
		}
		t.finish()
		c.tables[t.QualifiedName()] = t
	}
	for _, v := range state.Views {
		c.views[Qualify(v.Database, v.Name)] = v
	}
	for _, s := range state.Sequences {
		s.set(s.Saved, s.Called)
		c.sequences[Qualify(s.Database, s.Name)] = s
	}
	return nil
}

// replace saves tables as the new contents of the catalog. If that fails the
// catalog is unchanged. The caller holds the lock.
func (c *catalogState) replace(tables map[string]*TableMeta) error {
	state := struct {
		Tables    []*TableMeta `json:"tables"`
		Views     []*View      `json:"views,omitempty"`
		Sequences []*Sequence  `json:"sequences,omitempty"`
		NextID    int          `json:"next_id"`
	}{
		Tables:    slices.SortedFunc(maps.Values(tables), func(a, b *TableMeta) int { return a.ID - b.ID }),
		Views:     slices.SortedFunc(maps.Values(c.views), func(a, b *View) int { return strings.Compare(a.Database+"."+a.Name, b.Database+"."+b.Name) }),
		Sequences: slices.SortedFunc(maps.Values(c.sequences), func(a, b *Sequence) int { return a.ID - b.ID }),
		NextID:    c.nextID,
	}
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	if err := storage.WriteFileAtomic(c.catalogPath(), data, 0o644); err != nil {
		return err
	}
	c.tables = tables
	return nil
}

// find resolves a table name. The caller holds the lock.
func (c *Catalog) find(name string) (*TableMeta, error) {
	if t, ok := c.tables[Qualify(c.database, name)]; ok {
		return t, nil
	}
	if t, ok := c.tables[name]; ok && t.Database == "" {
		return t, nil
	}
	// Names are not case-sensitive, but older versions allowed two tables whose
	// names differ only in that; those need their exact names.
	var found *TableMeta
	for _, t := range c.tables {
		if (t.Database == c.database || t.Database == "") && strings.EqualFold(t.Name, name) {
			if found != nil {
				return nil, sqlstate.Errorf(sqlstate.UndefinedTable, "table name %q is ambiguous: use the exact name", name)
			}
			found = t
		}
	}
	if found != nil {
		return found, nil
	}
	return nil, sqlstate.Errorf(sqlstate.UndefinedTable, "table %q does not exist", name)
}

// CreateTable registers a new table with the given schema.
func (c *Catalog) CreateTable(name string, cols []Column, foreignKeys []ForeignKey, storageType string) (*TableMeta, error) {
	return c.CreateTableWithPartition(name, cols, foreignKeys, storageType, nil)
}

// CreateTableWithPartition registers a new table with the given schema and optional partition spec.
func (c *Catalog) CreateTableWithPartition(name string, cols []Column, foreignKeys []ForeignKey, storageType string, partSpec *PartitionSpec) (*TableMeta, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if err := c.unused(name); err != nil {
		return nil, err
	}
	if storageType == "" {
		storageType = "row"
	}
	for i := range cols { // which may be those of a query
		cols[i].Elem, cols[i].SystemName, cols[i].Vector = TypeUnknown, false, false
	}
	cols = slices.Clone(cols)
	for i := range cols {
		cols[i].Micros = true
	}

	meta := &TableMeta{
		ID:            c.nextID,
		Name:          name,
		Database:      c.database,
		File:          fmt.Sprintf("%s.%d", storage.FileName(name), c.nextID),
		StorageType:   storageType,
		Columns:       cols,
		ForeignKeys:   foreignKeys,
		PartitionSpec: partSpec,
	}
	meta.finish()

	tables := maps.Clone(c.tables)
	tables[meta.QualifiedName()] = meta
	c.nextID++
	if err := c.replace(tables); err != nil {
		c.nextID--
		return nil, err
	}
	return meta, nil
}

// DropTable removes a table from the catalog.
func (c *Catalog) DropTable(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	meta, err := c.find(name)
	if err != nil {
		return err
	}
	tables := maps.Clone(c.tables)
	delete(tables, meta.QualifiedName())
	return c.replace(tables)
}

// GetTable returns metadata for a table.
func (c *Catalog) GetTable(name string) (*TableMeta, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.find(name)
}

// ListTables returns the names of the tables visible from this database.
func (c *Catalog) ListTables() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	names := make([]string, 0, len(c.tables))
	for _, t := range c.tables {
		if t.Database == c.database || t.Database == "" {
			names = append(names, t.Name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// AllTables returns the tables of every database, ordered by ID.
func (c *catalogState) AllTables() []*TableMeta {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return slices.SortedFunc(maps.Values(c.tables), func(a, b *TableMeta) int { return a.ID - b.ID })
}

// AlterTable changes a table's metadata: change edits a copy, which replaces
// the original once saved. It returns the new metadata.
func (c *Catalog) AlterTable(name string, change func(*TableMeta) error) (*TableMeta, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	old, err := c.find(name)
	if err != nil {
		return nil, err
	}
	meta := old.clone()
	if err := change(meta); err != nil {
		return nil, err
	}
	tables := maps.Clone(c.tables)
	if meta.Name != old.Name {
		if other, err := c.find(meta.Name); err == nil && other != old {
			return nil, sqlstate.Errorf(sqlstate.DuplicateTable, "table %q already exists", meta.Name)
		}
		if c.findView(meta.Name) != nil {
			return nil, sqlstate.Errorf(sqlstate.DuplicateTable, "view %q already exists", meta.Name)
		}
		if c.findSequence(meta.Name) != nil {
			return nil, sqlstate.Errorf(sqlstate.DuplicateTable, "sequence %q already exists", meta.Name)
		}
		if meta.File == "" {
			meta.File = old.Name // its data stays where it is
		}
		delete(tables, old.QualifiedName())
	}
	meta.finish()
	tables[meta.QualifiedName()] = meta

	// Sequences refer to their column by name, and foreign keys to tables and
	// columns, so they follow renames.
	before := c.sequences
	c.sequences = followColumns(before, old, meta)
	for key, t := range tables {
		if updated := t.followRename(old, meta); updated != nil {
			tables[key] = updated
		}
	}
	if err := c.replace(tables); err != nil {
		c.sequences = before
		return nil, err
	}
	return tables[meta.QualifiedName()], nil
}

// followRename returns a copy of t with foreign keys to old pointing at renamed
// instead, or nil if there is nothing to change.
func (t *TableMeta) followRename(old, renamed *TableMeta) *TableMeta {
	if t.Database != old.Database && old.Database != "" {
		return nil
	}
	newCol := make(map[string]string)
	if len(old.Columns) == len(renamed.Columns) {
		for i, col := range old.Columns {
			if col.Name != renamed.Columns[i].Name {
				newCol[strings.ToUpper(col.Name)] = renamed.Columns[i].Name
			}
		}
	}
	if old.Name == renamed.Name && len(newCol) == 0 {
		return nil
	}
	var updated *TableMeta
	for i, fk := range t.ForeignKeys {
		if !strings.EqualFold(fk.RefTable, old.Name) {
			continue
		}
		if updated == nil {
			updated = t.clone()
		}
		updated.ForeignKeys[i].RefTable = renamed.Name
		for j, col := range fk.RefColumns {
			if name, ok := newCol[strings.ToUpper(col)]; ok {
				updated.ForeignKeys[i].RefColumns[j] = name
			}
		}
	}
	if updated != nil {
		updated.finish()
	}
	return updated
}

// ErrTableNotFound is returned when a table doesn't exist.
var ErrTableNotFound = errors.New("table not found")
