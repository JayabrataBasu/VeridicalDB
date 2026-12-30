package catalog

import (
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// Sequence gives out numbers. Except for the last fields, a stored one must not
// be modified.
type Sequence struct {
	ID        int    `json:"id"`
	Name      string `json:"name"`
	Database  string `json:"database,omitempty"`
	Owner     string `json:"owner,omitempty"` // the user
	Type      string `json:"type"`            // smallint, integer or bigint
	Start     int64  `json:"start"`
	Increment int64  `json:"increment"`
	Min       int64  `json:"min"`
	Max       int64  `json:"max"`
	Cycle     bool   `json:"cycle,omitempty"`

	// The column it belongs to, if any: it is dropped with it.
	TableID int    `json:"table_id,omitempty"`
	Column  string `json:"column,omitempty"`

	// Saved is the last value that may have been given out or, if Called is
	// false, the next one. Saving the catalog for each value would be slow, so
	// several are reserved at a time. A crash loses those that are left.
	Saved  int64 `json:"last"`
	Called bool  `json:"called"`

	// The same in fact, and how many values are still reserved. They are guarded
	// by the lock of the catalog.
	last     int64
	called   bool
	reserved int

	raised bool // see MVCCTableManager.NextValue
}

const reserveValues = 32

// after returns the value that follows v.
func (s *Sequence) after(v int64) (int64, bool) {
	switch {
	case s.Increment > 0 && v > s.Max-s.Increment || s.Increment > 0 && s.Max < math.MinInt64+s.Increment:
		return s.Min, s.Cycle
	case s.Increment < 0 && v < s.Min-s.Increment || s.Increment < 0 && s.Min > math.MaxInt64+s.Increment:
		return s.Max, s.Cycle
	}
	return v + s.Increment, true
}

func (s *Sequence) set(v int64, called bool) {
	s.Saved, s.Called, s.last, s.called, s.reserved = v, called, v, called, 0
}

// findSequence returns a sequence of the current database, or nil. The caller
// holds the lock.
func (c *Catalog) findSequence(name string) *Sequence {
	if s, ok := c.sequences[Qualify(c.database, name)]; ok {
		return s
	}
	for _, s := range c.sequences {
		if s.Database == c.database && strings.EqualFold(s.Name, name) {
			return s
		}
	}
	return nil
}

func undefinedSequence(name string) error {
	return sqlstate.Errorf(sqlstate.UndefinedTable, "sequence %q does not exist", name)
}

// GetSequence returns a copy of a sequence of the current database, or nil.
func (c *Catalog) GetSequence(name string) *Sequence {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if s := c.findSequence(name); s != nil {
		found := *s
		return &found
	}
	return nil
}

// ListSequences returns copies of the sequences of the current database by name.
func (c *Catalog) ListSequences() []Sequence {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var list []Sequence
	for _, s := range c.sequences {
		if s.Database == c.database {
			list = append(list, *s)
		}
	}
	slices.SortFunc(list, func(a, b Sequence) int { return strings.Compare(a.Name, b.Name) })
	return list
}

// CreateSequence stores a new sequence in the current database.
func (c *Catalog) CreateSequence(s Sequence) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.unused(s.Name); err != nil {
		return err
	}
	s.ID, s.Database = c.nextID, c.database
	s.set(s.Start, false)
	c.nextID++
	return c.changeSequences(func(all map[string]*Sequence) { all[Qualify(s.Database, s.Name)] = &s })
}

// unused returns an error if a relation has the name. The caller holds the lock.
func (c *Catalog) unused(name string) error {
	if _, err := c.find(name); err == nil {
		return sqlstate.Errorf(sqlstate.DuplicateTable, "table %q already exists", name)
	}
	if c.findView(name) != nil {
		return sqlstate.Errorf(sqlstate.DuplicateTable, "view %q already exists", name)
	}
	if c.findSequence(name) != nil {
		return sqlstate.Errorf(sqlstate.DuplicateTable, "sequence %q already exists", name)
	}
	return nil
}

// AlterSequence replaces a sequence by a copy that change has edited. restart
// is where it goes on, or nil.
func (c *Catalog) AlterSequence(name string, restart *int64, change func(*Sequence) error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.findSequence(name)
	if old == nil {
		return undefinedSequence(name)
	}
	s := *old
	if err := change(&s); err != nil {
		return err
	}
	if restart != nil {
		s.set(*restart, false)
	} else {
		s.set(s.last, s.called)
	}
	return c.changeSequences(func(all map[string]*Sequence) { all[Qualify(s.Database, s.Name)] = &s })
}

// DropSequences removes the sequences that match.
func (c *catalogState) DropSequences(match func(*Sequence) bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	any := false
	for _, s := range c.sequences {
		any = any || match(s)
	}
	if !any {
		return nil
	}
	return c.changeSequences(func(all map[string]*Sequence) {
		maps.DeleteFunc(all, func(_ string, s *Sequence) bool { return match(s) })
	})
}

func (c *catalogState) changeSequences(change func(map[string]*Sequence)) error {
	old := c.sequences
	c.sequences = maps.Clone(old)
	change(c.sequences)
	if err := c.replace(c.tables); err != nil {
		c.sequences = old
		return err
	}
	return nil
}

// nextValue returns the next value of a sequence.
func (c *Catalog) nextValue(name string) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.findSequence(name)
	if s == nil {
		return 0, undefinedSequence(name)
	}
	value, ok := s.last, true
	if s.called {
		value, ok = s.after(s.last)
	}
	if !ok {
		return 0, sqlstate.Errorf("2200H", "nextval: reached the last value of sequence %q (%d)", s.Name, s.last)
	}
	if s.reserved == 0 {
		before := *s
		s.Saved, s.Called, s.reserved = value, true, 1
		for s.reserved < reserveValues {
			next, ok := s.after(s.Saved)
			if !ok {
				break
			}
			s.Saved = next
			s.reserved++
		}
		if err := c.replace(c.tables); err != nil {
			*s = before
			return 0, err
		}
	}
	s.last, s.called = value, true
	s.reserved--
	return value, nil
}

// SetValue sets the last value of a sequence or, if called is false, the next.
func (c *Catalog) SetValue(name string, value int64, called bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.findSequence(name)
	if s == nil {
		return undefinedSequence(name)
	}
	if value < s.Min || value > s.Max {
		return sqlstate.Errorf(sqlstate.NumericOutOfRange, "setval: value %d is out of bounds for sequence %q (%d..%d)", value, s.Name, s.Min, s.Max)
	}
	before := *s
	s.set(value, called)
	if err := c.replace(c.tables); err != nil {
		*s = before
		return err
	}
	return nil
}

// SaveSequences gives back the values that are reserved. No more must be
// taken after it.
func (c *catalogState) SaveSequences() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	any := false
	for _, s := range c.sequences {
		if s.reserved > 0 {
			any = true
			s.set(s.last, s.called)
		}
	}
	if !any {
		return nil
	}
	return c.replace(c.tables)
}

// NextValue returns the next value of a sequence. The first time after a start
// it looks for greater values in the column that the sequence belongs to: they
// are there if the database was restored to a time after its backup, since the
// log does not contain sequences.
func (m *MVCCTableManager) NextValue(name string) (int64, error) {
	c := m.Catalog()
	s := c.GetSequence(name)
	if s == nil {
		return 0, undefinedSequence(name)
	}
	if s.TableID != 0 && !s.raised && s.Increment > 0 {
		var greatest int64 = math.MinInt64
		for _, meta := range c.AllTables() {
			i := slices.IndexFunc(meta.Columns, func(col Column) bool { return col.Name == s.Column })
			if meta.ID != s.TableID || i < 0 {
				continue
			}
			err := m.ScanVersions(meta.Name, func(row *MVCCRow) (bool, error) {
				if v := row.Values[i]; !v.IsNull {
					greatest = max(greatest, v.integer())
				}
				return true, nil
			})
			if err != nil {
				return 0, err
			}
		}
		c.raise(name, greatest)
	}
	return c.nextValue(name)
}

func (c *Catalog) raise(name string, value int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.findSequence(name)
	if s == nil || s.raised {
		return
	}
	s.raised = true
	if value <= s.Max && (value > s.last || value == s.last && !s.called) {
		s.last, s.called, s.reserved = value, true, 0 // saved with the next value
	}
}

// followColumns returns the sequences after a change of a table: those of a
// renamed column belong to it under its new name, those of a dropped one are
// gone.
func followColumns(sequences map[string]*Sequence, old, changed *TableMeta) map[string]*Sequence {
	var updated map[string]*Sequence
	for key, s := range sequences {
		if s.TableID != old.ID || slices.ContainsFunc(changed.Columns, func(col Column) bool { return col.Name == s.Column }) {
			continue
		}
		if updated == nil {
			updated = maps.Clone(sequences)
		}
		delete(updated, key)
		if len(old.Columns) == len(changed.Columns) {
			i := slices.IndexFunc(old.Columns, func(col Column) bool { return col.Name == s.Column })
			renamed := *s
			renamed.Column = changed.Columns[i].Name
			updated[key] = &renamed
		}
	}
	if updated == nil {
		return sequences
	}
	return updated
}

// Last returns the last value or, if none was taken yet, the first and false.
func (s *Sequence) Last() (value int64, called bool) { return s.last, s.called }
