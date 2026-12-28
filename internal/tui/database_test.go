package tui

import (
	"strings"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/engine"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/exec"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
)

func newTestApp(t *testing.T) (*Model, *exec.Session) {
	t.Helper()
	t.Setenv("VERIDICALDB_DEFAULT_ADMIN_PASSWORD", "pw")
	db, err := engine.Open(engine.Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	s := db.NewSession()
	m := New(s, nil)
	m.Update(tea.WindowSizeMsg{Width: 120, Height: 40})
	return m, s
}

func execSQL(t *testing.T, s *exec.Session, statements ...string) {
	t.Helper()
	for _, q := range statements {
		if _, err := s.ExecuteSQL(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

func TestBrowserShowsTheCurrentDatabase(t *testing.T) {
	m, s := newTestApp(t)
	execSQL(t, s, `CREATE DATABASE shop`, `CREATE DATABASE blog`,
		`USE blog`, `CREATE TABLE posts (title TEXT)`,
		`USE shop`, `CREATE TABLE items (sku TEXT)`)
	m.Update(ScreenChangeMsg{ScreenID: "browser"})
	view := m.View()
	for _, want := range []string{"shop", "items", "sku"} {
		if !strings.Contains(view, want) {
			t.Errorf("the browser does not show %q:\n%s", want, view)
		}
	}
	if strings.Contains(view, "posts") {
		t.Errorf("the browser shows another database's table:\n%s", view)
	}

	execSQL(t, s, `USE blog`)
	m.Update(ScreenChangeMsg{ScreenID: "browser"})
	if view := m.View(); !strings.Contains(view, "posts") || strings.Contains(view, "items") {
		t.Errorf("the browser did not follow USE:\n%s", view)
	}
}

func TestMetricsCountTablesOfAllDatabases(t *testing.T) {
	m, s := newTestApp(t)
	execSQL(t, s, `CREATE DATABASE shop`, `USE shop`, `CREATE TABLE items (sku TEXT)`,
		`CREATE DATABASE blog`, `USE blog`, `CREATE TABLE posts (title TEXT)`)
	if metrics := buildSystemCatalog(m).PrometheusMetrics(); !strings.Contains(metrics, "\nveridicaldb_tables_total 2") {
		t.Errorf("metrics do not count 2 tables:\n%s", metrics)
	}
}

func press(m *Model, keys ...string) tea.Cmd {
	var cmd tea.Cmd
	for _, k := range keys {
		_, cmd = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(k)})
	}
	return cmd
}

func TestQuestionMarkCanBeTypedInTheEditor(t *testing.T) {
	m, _ := newTestApp(t)
	m.Update(ScreenChangeMsg{ScreenID: "editor"})
	press(m, "a", "?", "b")
	if view := m.View(); !strings.Contains(view, "a?b") {
		t.Errorf("the editor does not contain a?b:\n%s", view)
	}
	m.Update(ScreenChangeMsg{ScreenID: "home"})
	press(m, "?")
	if !m.helpOverlay.IsVisible() {
		t.Error("? does not open the help elsewhere")
	}
}

func TestQuestionMarkCanBeTypedInTheUserForm(t *testing.T) {
	m, _ := newTestApp(t)
	m.Update(ScreenChangeMsg{ScreenID: "users"})
	press(m, "c", "a", "?", "b")
	if view := m.View(); !strings.Contains(view, "a?b") {
		t.Errorf("the form does not contain a?b:\n%s", view)
	}
}

func TestQuitFromHome(t *testing.T) {
	m, _ := newTestApp(t)
	cmd := press(m, "q")
	if cmd == nil {
		t.Fatal("q did nothing")
	}
	if _, ok := cmd().(tea.QuitMsg); !ok {
		t.Error("q did not quit")
	}
}

func TestFailedQueryIsNotShownAsOK(t *testing.T) {
	m, _ := newTestApp(t)
	m.Update(m.executeQuery("SELECT nope")())
	lines := strings.Split(m.View(), "\n")
	bar := lines[len(lines)-1]
	if strings.Contains(bar, "OK") || !strings.Contains(bar, "failed") {
		t.Errorf("status bar: %s", bar)
	}
}

func TestScreensFitTheWindow(t *testing.T) {
	m, _ := newTestApp(t)
	m.Update(tea.WindowSizeMsg{Width: 90, Height: 30})
	for id := range m.screens {
		m.Update(ScreenChangeMsg{ScreenID: id})
		if w, h := lipgloss.Size(m.View()); w > 90 || h > 30 {
			t.Errorf("%s is %dx%d in a 90x30 window", id, w, h)
		}
	}
}

func TestHelpFitsAndScrolls(t *testing.T) {
	for _, size := range []tea.WindowSizeMsg{{Width: 80, Height: 24}, {Width: 200, Height: 70}, {Width: 40, Height: 5}} {
		m, _ := newTestApp(t)
		m.Update(size)
		press(m, "?")
		first := m.View()
		if w, h := lipgloss.Size(first); size.Height >= 24 && (w > size.Width || h > size.Height) {
			t.Errorf("the help is %dx%d in a %dx%d window", w, h, size.Width, size.Height)
		}
		for _, key := range []tea.KeyType{tea.KeyPgDown, tea.KeyEnd, tea.KeyDown, tea.KeyRight, tea.KeyPgDown, tea.KeyRight, tea.KeyEnd, tea.KeyPgUp, tea.KeyUp} {
			m.Update(tea.KeyMsg{Type: key})
			if m.View() == "" {
				t.Error("empty help")
			}
		}
		if size.Height == 24 {
			press(m, "q", "?")
			m.Update(tea.KeyMsg{Type: tea.KeyPgDown})
			if m.View() == first {
				t.Error("PgDn does not scroll the help")
			}
		}
	}
}
