package tui

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/internal/tui/screens"
	tea "github.com/charmbracelet/bubbletea"
)

// deliver passes a message to the app, and what its commands return, as
// Bubble Tea does.
func deliver(m *Model, msg tea.Msg) {
	_, cmd := m.Update(msg)
	settle(m, cmd)
}

func settle(m *Model, cmd tea.Cmd) {
	if cmd == nil {
		return
	}
	switch msg := cmd().(type) {
	case nil:
	case tea.BatchMsg:
		for _, c := range msg {
			settle(m, c)
		}
	case screens.ExecuteQueryMsg, screens.QueryCompletedMsg, ScreenChangeMsg, StatusMsg:
		deliver(m, msg)
	}
}

func key(m *Model, types ...tea.KeyType) {
	for _, k := range types {
		deliver(m, tea.KeyMsg{Type: k})
	}
}

func typeText(m *Model, text string) {
	for i, line := range strings.Split(text, "\n") {
		if i > 0 {
			key(m, tea.KeyEnter)
		}
		if line != "" {
			m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(line)})
		}
	}
}

// run types a query in the editor and runs it, starting from any screen.
func run(m *Model, sql string) string {
	deliver(m, ScreenChangeMsg{ScreenID: "editor"})
	key(m, tea.KeyCtrlK)
	typeText(m, sql)
	key(m, tea.KeyCtrlR)
	return m.View()
}

func wantAll(t *testing.T, view string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(view, w) {
			t.Errorf("the screen does not show %q:\n%s", w, view)
		}
	}
}

func TestResultsShowEveryType(t *testing.T) {
	m, s := newTestApp(t)
	execSQL(t, s, `CREATE TABLE ty (n NUMERIC(10,2), d DATE, ts TIMESTAMP, tz TIMESTAMPTZ, u UUID, b BYTEA, j JSONB, bo BOOLEAN, x TEXT)`,
		`INSERT INTO ty VALUES (12.50, '2026-01-02', '2026-01-02 03:04:05', '2026-01-02 03:04:05+00', '00000000-0000-0000-0000-000000000001', '\x0102', '{"a": 1}', true, NULL)`)
	view := run(m, `SELECT n, d, ts, u FROM ty`)
	wantAll(t, view, "12.50", "2026-01-02 ", "2026-01-02 03:04:05 ", "00000000-0000-0000-0000-000000000001")
	view += run(m, `SELECT tz, b, j, bo, x FROM ty`)
	wantAll(t, view, "2026-01-02 03:04:05+00", `\x0102`, `"a"`, "true", "NULL")
	if strings.Contains(view, "nil") {
		t.Errorf("a value is missing:\n%s", view)
	}
}

func TestEveryRowOfAResultCanBeSeen(t *testing.T) {
	for _, next := range []tea.KeyMsg{{Type: tea.KeyPgDown}, {Type: tea.KeySpace, Runes: []rune(" ")}, {Type: tea.KeyDown}} {
		m, _ := newTestApp(t)
		view := run(m, `SELECT 'row' || g || '.' AS r FROM generate_series(1, 130) g`)
		seen := ""
		for range 130 {
			seen += view
			m.Update(next)
			view = m.View()
		}
		for i := 1; i <= 130; i++ {
			if !strings.Contains(seen, fmt.Sprintf("row%d.", i)) {
				t.Errorf("%s: row %d never appears", next, i)
			}
		}
		wantAll(t, view, "row130.", "esc", "130 of 130")
		key(m, tea.KeyHome)
		wantAll(t, m.View(), "row1.")
		key(m, tea.KeyEnd)
		wantAll(t, m.View(), "row130.")
		m.Update(tea.WindowSizeMsg{Width: 120, Height: 20}) // fewer fit from the same row on
		wantAll(t, m.View(), "row99.", "row110.", "99–110 of 130", "esc")
	}
}

func TestResultCells(t *testing.T) {
	m, _ := newTestApp(t)
	long := strings.Repeat("x", 70) + "END"
	view := run(m, "SELECT '日本' AS a, E'two\\nlines' AS b, '"+long+"' AS c, 5 AS d")
	wantAll(t, view, "日本 two", "lines", long)
	for _, line := range strings.Split(view, "\n") {
		if strings.Contains(line, "日本") && !strings.Contains(line, "lines") {
			t.Errorf("a value with a line break breaks the table:\n%s", view)
		}
	}
}

func TestSeveralStatementsAtOnce(t *testing.T) {
	m, s := newTestApp(t)
	wantAll(t, run(m, "CREATE TABLE t (id INT PRIMARY KEY, x TEXT);\nINSERT INTO t VALUES (1, 'a;b'), (2, 'c');\nSELECT x FROM t ORDER BY id;"), "a;b", "c")
	view := run(m, `INSERT INTO t VALUES (3, 'd'); INSERT INTO t VALUES (3, 'e'); INSERT INTO t VALUES (4, 'f')`)
	wantAll(t, view, "SQL Editor", "statement 2 of 3")
	if got, _ := s.ExecuteSQL(`SELECT MAX(id) FROM t`); got.Rows[0][0].String() != "3" {
		t.Errorf("MAX(id) is %s: what follows the failed statement must not run", got.Rows[0][0])
	}
}

func TestPasswordsAreNotKeptInTheHistory(t *testing.T) {
	m, s := newTestApp(t)
	deliver(m, ScreenChangeMsg{ScreenID: "users"})
	typeText(m, "c")
	typeText(m, "bob")
	key(m, tea.KeyEnter)
	typeText(m, "hunter2")
	key(m, tea.KeyEnter)
	run(m, `ALTER USER bob WITH PASSWORD E'hunt\'er2'; SELECT 1`)
	run(m, `SELECT 'password' AS kept`)
	path := filepath.Join(s.DataDir(), "tui_metadata.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "hunt") || strings.Contains(string(data), "er2") {
		t.Errorf("a password is in %s:\n%s", path, data)
	}
	wantAll(t, string(data), "CREATE USER bob", "AS kept")
	if info, _ := os.Stat(path); info.Mode().Perm() != 0o600 {
		t.Errorf("mode %v", info.Mode())
	}
}

func editorText(m *Model) string {
	return m.screens["editor"].(*screens.EditorScreen).Text()
}

func TestEditorKeysChangeTheLineWithTheCursor(t *testing.T) {
	altShift := func(k tea.KeyType) tea.KeyMsg { return tea.KeyMsg{Type: k, Alt: true} }
	for _, c := range []struct {
		name string
		keys []tea.KeyMsg
		want string
	}{
		{"indent", []tea.KeyMsg{{Type: tea.KeyTab}}, "aaa\n    bXbb\nccc"},
		{"dedent", []tea.KeyMsg{{Type: tea.KeyTab}, {Type: tea.KeyShiftTab}}, "aaa\nbXbb\nccc"},
		{"duplicate", []tea.KeyMsg{{Type: tea.KeyCtrlD}}, "aaa\nbXbb\nbbb\nccc"},
		{"delete", []tea.KeyMsg{{Type: tea.KeyCtrlX}}, "aaa\ncXcc"},
		{"up", []tea.KeyMsg{altShift(tea.KeyShiftUp)}, "bXbb\naaa\nccc"},
		{"down", []tea.KeyMsg{altShift(tea.KeyShiftDown)}, "aaa\nccc\nbXbb"},
	} {
		m, _ := newTestApp(t)
		deliver(m, ScreenChangeMsg{ScreenID: "editor"})
		typeText(m, "aaa\nbbb\nccc")
		key(m, tea.KeyUp, tea.KeyLeft, tea.KeyLeft)
		for _, k := range c.keys {
			deliver(m, k)
		}
		typeText(m, "X")
		if got := editorText(m); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

func TestAutocomplete(t *testing.T) {
	m, _ := newTestApp(t)
	deliver(m, ScreenChangeMsg{ScreenID: "editor"})
	typeText(m, "-- é\nsel 1")
	key(m, tea.KeyLeft, tea.KeyLeft, tea.KeyCtrlAt)
	wantAll(t, m.View(), "Suggestions", "SELECT", "esc")
	key(m, tea.KeyTab)
	typeText(m, "X")
	if got := editorText(m); got != "-- é\nSELECTX 1" {
		t.Errorf("%q", got)
	}
}

// A query that ends after its screen was left must not block the editor.
func TestLeavingTheEditorWhileAQueryRuns(t *testing.T) {
	m, _ := newTestApp(t)
	deliver(m, ScreenChangeMsg{ScreenID: "editor"})
	typeText(m, "SELECT 1 AS slow")
	_, cmd := m.Update(tea.KeyMsg{Type: tea.KeyCtrlR})
	_, query := m.Update(cmd())
	key(m, tea.KeyEsc)
	settle(m, query)
	if m.screenID != "home" {
		t.Errorf("the end of the query opened %s", m.screenID)
	}
	wantAll(t, run(m, "SELECT 2 AS again"), "again", "Results")
}

func TestLongErrorsCanBeRead(t *testing.T) {
	m, _ := newTestApp(t)
	wantAll(t, strings.ReplaceAll(run(m, `SELECT * FROM `+strings.Repeat("n", 250)+`end`), "\n ", ""), "end\" does not exist", "esc")
}

func TestErrorsAreNotShownOnOtherScreens(t *testing.T) {
	m, _ := newTestApp(t)
	run(m, `SELECT * FROM nope`)
	deliver(m, ScreenChangeMsg{ScreenID: "browser"})
	if view := m.View(); strings.Contains(view, "nope") {
		t.Errorf("the browser shows the editor's error:\n%s", view)
	}
}

func TestBrowserClaimsNothingFalse(t *testing.T) {
	m, s := newTestApp(t)
	execSQL(t, s, `CREATE TABLE t (v VARCHAR(5), n NUMERIC(10,2))`, `INSERT INTO t VALUES ('a', 1)`)
	deliver(m, ScreenChangeMsg{ScreenID: "browser"})
	view := m.View()
	wantAll(t, view, "VARCHAR(5)", "NUMERIC(10,2)")
	m.Update(tea.WindowSizeMsg{Width: 80, Height: 24})
	wantAll(t, m.View(), "n: NUMERIC(10,2")
	if strings.Contains(view, "(0") || strings.Contains(view, "0 B") {
		t.Errorf("a table with a row is shown as empty:\n%s", view)
	}
}

func TestHelpNamesKeysThatWork(t *testing.T) {
	m, _ := newTestApp(t)
	view := run(m, "SELECT 1")
	deliver(m, ScreenChangeMsg{ScreenID: "editor"})
	view += m.View()
	for _, wrong := range []string{"Enter run", "Ctrl+Enter", "export"} { // terminals send Enter for Ctrl+Enter
		if strings.Contains(view, wrong) {
			t.Errorf("shows %q:\n%s", wrong, view)
		}
	}
}
