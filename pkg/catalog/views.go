package catalog

import (
	"maps"
	"slices"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// View is a stored query. It must not be modified.
type View struct {
	Name     string   `json:"name"`
	Database string   `json:"database,omitempty"`
	Columns  []string `json:"columns,omitempty"` // other names for those of the query
	Query    string   `json:"query"`
	Owner    string   `json:"owner,omitempty"`
}

// findView returns a view of the current database, or nil. The caller holds the
// lock.
func (c *Catalog) findView(name string) *View {
	if v, ok := c.views[Qualify(c.database, name)]; ok {
		return v
	}
	for _, v := range c.views {
		if v.Database == c.database && strings.EqualFold(v.Name, name) {
			return v
		}
	}
	return nil
}

// GetView returns a view of the current database, or nil.
func (c *Catalog) GetView(name string) *View {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.findView(name)
}

// ListViews returns the views of the current database by name.
func (c *Catalog) ListViews() []*View {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var views []*View
	for _, v := range c.views {
		if v.Database == c.database {
			views = append(views, v)
		}
	}
	slices.SortFunc(views, func(a, b *View) int { return strings.Compare(a.Name, b.Name) })
	return views
}

// CreateView stores a view in the current database. If replace is true, it may
// take the place of another view.
func (c *Catalog) CreateView(view View, replace bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	view.Database = c.database
	if _, err := c.find(view.Name); err == nil {
		return sqlstate.Errorf(sqlstate.DuplicateTable, "table %q already exists", view.Name)
	}
	if c.findSequence(view.Name) != nil {
		return sqlstate.Errorf(sqlstate.DuplicateTable, "sequence %q already exists", view.Name)
	}
	views := maps.Clone(c.views)
	if old := c.findView(view.Name); old != nil {
		if !replace {
			return sqlstate.Errorf(sqlstate.DuplicateTable, "view %q already exists", view.Name)
		}
		delete(views, Qualify(old.Database, old.Name))
	}
	views[Qualify(view.Database, view.Name)] = &view
	return c.replaceViews(views)
}

// DropView removes a view of the current database.
func (c *Catalog) DropView(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.findView(name)
	if old == nil {
		return sqlstate.Errorf(sqlstate.UndefinedTable, "view %q does not exist", name)
	}
	views := maps.Clone(c.views)
	delete(views, Qualify(old.Database, old.Name))
	return c.replaceViews(views)
}

// DropViews removes the views of a database.
func (c *Catalog) DropViews(database string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	views := maps.Clone(c.views)
	maps.DeleteFunc(views, func(_ string, v *View) bool { return v.Database == database })
	if len(views) == len(c.views) {
		return nil
	}
	return c.replaceViews(views)
}

func (c *catalogState) replaceViews(views map[string]*View) error {
	old := c.views
	c.views = views
	if err := c.replace(c.tables); err != nil {
		c.views = old
		return err
	}
	return nil
}

// Disown clears a user's ownership of views and sequences in all databases, so
// that a later user of the same name does not acquire it.
func (c *Catalog) Disown(user string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	views, sequences := maps.Clone(c.views), maps.Clone(c.sequences)
	changed := false
	for key, v := range views {
		if v.Owner == user {
			free := *v
			free.Owner, views[key], changed = "", &free, true
		}
	}
	for key, s := range sequences {
		if s.Owner == user {
			free := *s
			free.Owner, sequences[key], changed = "", &free, true
		}
	}
	if !changed {
		return nil
	}
	oldViews, oldSequences := c.views, c.sequences
	c.views, c.sequences = views, sequences
	if err := c.replace(c.tables); err != nil {
		c.views, c.sequences = oldViews, oldSequences
		return err
	}
	return nil
}
