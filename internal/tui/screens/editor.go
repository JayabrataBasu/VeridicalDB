package screens

import (
	"fmt"
	"slices"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/internal/tui/components"
	"github.com/JayabrataBasu/VeridicalDB/internal/tui/styles"
	"github.com/JayabrataBasu/VeridicalDB/internal/tui/syntax"
	"github.com/JayabrataBasu/VeridicalDB/internal/tui/theme"
	"github.com/JayabrataBasu/VeridicalDB/internal/tui/types"
	"github.com/charmbracelet/bubbles/textarea"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
)

// just a few of the available ones
var keywordSuggestions = []string{
	"SELECT", "INSERT", "UPDATE", "DELETE",
	"CREATE", "CREATE TABLE", "CREATE INDEX",
	"DROP", "DROP TABLE", "DROP INDEX",
	"BEGIN", "COMMIT", "ROLLBACK",
	"HELP", "EXIT", "QUIT",
	"\\dt", "\\di", "\\d", "\\status", "\\config", "\\clear", "\\help", "\\q",
}

// EditorScreen is the primary SQL editor interface
type EditorScreen struct {
	app         types.StyleProvider
	textarea    textarea.Model
	status      string
	executing   bool
	history     []string // Query history
	historyIdx  int
	highlighter *syntax.Highlighter    // Syntax highlighter for full coverage
	lineOps     *syntax.LineOperations // Line operations handler

	// Autocomplete
	autocomplete *components.AutocompleteManager
	showHelp     bool
	showPreview  bool // syntax-highlighted preview pane (Ctrl+P)
	width        int
	height       int
}

// NewEditorScreen creates a new SQL editor screen
func NewEditorScreen(app types.StyleProvider) *EditorScreen {
	SyncScreenIcons()
	ta := textarea.New()
	ta.Placeholder = "Type a SQL statement, then press Ctrl+R to run."
	ta.Focus()
	ta.CharLimit = 0 // No limit
	ta.SetWidth(100)
	ta.SetHeight(15)
	ta.ShowLineNumbers = true
	ta.KeyMap.InsertNewline.SetEnabled(true)

	return &EditorScreen{
		app:          app,
		textarea:     ta,
		status:       "Ready",
		history:      make([]string, 0),
		historyIdx:   -1,
		highlighter:  syntax.NewHighlighter(),
		lineOps:      syntax.NewLineOperations(""),
		autocomplete: initializeAutocomplete(),
		showHelp:     false,
		width:        120,
		height:       40,
	}
}

// initializeAutocomplete creates and configures the autocomplete manager with custom keywords, does not seem very functional
func initializeAutocomplete() *components.AutocompleteManager {
	am := components.NewAutocompleteManager()

	// Add editor-specific keyword suggestions to enhance autocomplete
	for _, keyword := range keywordSuggestions {
		am.AddKeyword(keyword)
	}

	return am
}

// CapturesText reports that typed characters are text here.
func (e *EditorScreen) CapturesText() bool { return true }

// Text returns what is in the editor.
func (e *EditorScreen) Text() string { return e.textarea.Value() }

// cursor returns the lines of the text, and the position of the cursor.
func (e *EditorScreen) cursor() (lines [][]rune, row, col int) {
	for _, line := range strings.Split(e.textarea.Value(), "\n") {
		lines = append(lines, []rune(line))
	}
	row = min(e.textarea.Line(), len(lines)-1)
	info := e.textarea.LineInfo()
	return lines, row, min(info.StartColumn+info.ColumnOffset, len(lines[row]))
}

// setText replaces the text and places the cursor.
func (e *EditorScreen) setText(lines [][]rune, row, col int) {
	text := make([]string, len(lines))
	for i, line := range lines {
		text[i] = string(line)
	}
	e.textarea.SetValue(strings.Join(text, "\n"))
	for e.textarea.Line() > row {
		e.textarea.CursorUp()
	}
	e.textarea.SetCursor(max(col, 0))
}

// editLine changes the line with the cursor, and moves the cursor by shift.
func (e *EditorScreen) editLine(shift int, change func(*syntax.LineOperations)) {
	_, row, col := e.cursor()
	e.lineOps.SetContent(e.textarea.Value())
	e.lineOps.SetCursor(row)
	change(e.lineOps)
	var lines [][]rune
	for _, line := range strings.Split(e.lineOps.GetContent(), "\n") {
		lines = append(lines, []rune(line))
	}
	e.setText(lines, min(e.lineOps.GetCursor(), len(lines)-1), col+shift)
}

// wordStart returns where the word that ends at col starts.
func wordStart(line []rune, col int) int {
	for col > 0 && (isWordChar(line[col-1]) || line[col-1] == '_') {
		col--
	}
	return col
}

// Init initializes the editor screen
func (e *EditorScreen) Init() tea.Cmd {
	return textarea.Blink
}

// Update handles messages for the editor screen
func (e *EditorScreen) Update(msg tea.Msg) (Screen, tea.Cmd) {
	var cmds []tea.Cmd
	var cmd tea.Cmd

	switch msg := msg.(type) {
	case tea.KeyMsg:
		// Handle autocomplete when visible
		if e.autocomplete.IsVisible() {
			switch msg.String() {
			case "up":
				e.autocomplete.SelectPrev()
				return e, nil
			case "down":
				e.autocomplete.SelectNext()
				return e, nil
			case "enter", "tab":
				if selected := e.autocomplete.GetSelected(); selected != "" {
					lines, row, col := e.cursor()
					line := lines[row]
					start := wordStart(line, col)
					lines[row] = append(append(slices.Clone(line[:start]), []rune(selected)...), line[col:]...)
					e.setText(lines, row, start+len([]rune(selected)))
				}
				e.autocomplete.Hide()
				return e, nil
			case "esc":
				e.autocomplete.Hide()
				return e, nil
			}
			e.autocomplete.Hide()
		}

		// Global key handlers
		switch msg.String() {
		case "f1":
			e.showHelp = !e.showHelp
			return e, nil

		case "ctrl+p":
			e.showPreview = !e.showPreview
			if e.showPreview {
				e.status = "Syntax preview on"
			} else {
				e.status = "Syntax preview off"
			}
			return e, nil

		case "ctrl+@", "ctrl+space": // what terminals send for it is the former
			lines, row, col := e.cursor()
			if start := wordStart(lines[row], col); start < col {
				e.autocomplete.GetSuggestions(string(lines[row][start:col]))
			}
			if !e.autocomplete.IsVisible() {
				e.status = "No suggestions"
			}
			return e, nil

		case "ctrl+c":
			// Return to home screen
			return e, func() tea.Msg {
				return ScreenChangeMsg{ScreenID: "home"}
			}

		case "esc":
			// Return to home screen
			return e, func() tea.Msg {
				return ScreenChangeMsg{ScreenID: "home"}
			}

		// Terminals send the same for Ctrl+Enter as for Enter.
		case "ctrl+r":
			sql := strings.TrimSpace(e.textarea.Value())
			if sql != "" && !e.executing {
				e.executing = true
				e.status = "Executing query..."
				e.history = append(e.history, sql)
				e.historyIdx = len(e.history)
				return e, func() tea.Msg {
					return ExecuteQueryMsg{SQL: sql}
				}
			}
			return e, nil

		case "ctrl+x":
			e.editLine(0, func(l *syntax.LineOperations) { l.DeleteLine() })
			e.status = "Line deleted"
			return e, nil

		case "alt+shift+down":
			e.editLine(0, func(l *syntax.LineOperations) { l.MoveLine(1) })
			e.status = "Line moved down"
			return e, nil

		case "alt+shift+up":
			e.editLine(0, func(l *syntax.LineOperations) { l.MoveLine(-1) })
			e.status = "Line moved up"
			return e, nil

		case "ctrl+d":
			e.editLine(0, (*syntax.LineOperations).DuplicateLine)
			e.status = "Line duplicated"
			return e, nil

		case "tab":
			e.editLine(4, func(l *syntax.LineOperations) { l.IndentLine(4) })
			return e, nil

		case "shift+tab":
			lines, row, _ := e.cursor()
			spaces := 0
			for spaces < 4 && spaces < len(lines[row]) && lines[row][spaces] == ' ' {
				spaces++
			}
			e.editLine(-spaces, func(l *syntax.LineOperations) { l.DedentLine(4) })
			return e, nil

		case "ctrl+k":
			// Clear editor
			e.textarea.Reset()
			e.status = "Editor cleared"
			return e, nil

		case "ctrl+up":
			// Navigate history backwards
			if len(e.history) > 0 && e.historyIdx > 0 {
				e.historyIdx--
				e.textarea.SetValue(e.history[e.historyIdx])
				e.status = fmt.Sprintf("History: %d/%d", e.historyIdx+1, len(e.history))
			}
			return e, nil

		case "ctrl+down":
			// Navigate history forwards
			if len(e.history) > 0 && e.historyIdx < len(e.history)-1 {
				e.historyIdx++
				e.textarea.SetValue(e.history[e.historyIdx])
				e.status = fmt.Sprintf("History: %d/%d", e.historyIdx+1, len(e.history))
			} else if e.historyIdx == len(e.history)-1 {
				e.historyIdx = len(e.history)
				e.textarea.Reset()
				e.status = "Ready"
			}
			return e, nil
		}

	case QueryCompletedMsg:
		// Query execution completed
		e.executing = false
		if msg.Error != nil {
			e.status = "Error: " + msg.Error.Error()
		} else {
			e.status = "Query executed successfully"
			// Navigate to results screen
			return e, func() tea.Msg {
				return ScreenChangeMsg{ScreenID: "results"}
			}
		}
		return e, nil

	case tea.WindowSizeMsg:
		e.width = msg.Width
		e.height = msg.Height
		e.resizeTextarea()
	}

	// Update textarea
	e.textarea, cmd = e.textarea.Update(msg)
	cmds = append(cmds, cmd)

	return e, tea.Batch(cmds...)
}

// editorColors resolves the theme-aware palette for the editor.
func (e *EditorScreen) editorColors() (accent, warn, ok, bad, muted, border string) {
	accent, warn, ok, bad, muted, border = "#00D9FF", "#FFB86C", "#55FF55", "#FF5555", "#8A93A5", "#4A4E5A"
	if tp, is := e.app.(interface{ GetThemeManager() *theme.Manager }); is {
		if tm := tp.GetThemeManager(); tm != nil {
			t := tm.Current()
			accent, warn, ok, bad, muted, border = t.BrandAccent, t.BrandWarning, t.BrandSuccess, t.BrandDanger, t.Muted, t.Border
		}
	}
	return
}

func (e *EditorScreen) resizeTextarea() {
	w, h := e.width, e.height
	if w <= 0 {
		w = 120
	}
	if h <= 0 {
		h = 40
	}
	taW := w - 4                                // frame padding
	taH := h - 3 - lipgloss.Height(e.footer(w)) // header + rule
	if popup := e.autocomplete.RenderSuggestions(); popup != "" {
		taH -= lipgloss.Height(popup)
	}
	if e.showPreview {
		taH = (taH * 3) / 5
	}
	if taW < 30 {
		taW = 30
	}
	if taH < 4 {
		taH = 4
	}
	e.textarea.SetWidth(taW)
	e.textarea.SetHeight(taH)
}

// View renders a full-width SQL editor with a single-line status footer.
func (e *EditorScreen) View() string {
	e.resizeTextarea()
	width := e.width
	if width <= 0 {
		width = 120
	}
	accent, _, ok, _, muted, border := e.editorColors()

	var b strings.Builder

	// Title row: name on the left, a clear run affordance on the right.
	run := styles.FromHexBold(" "+types.Icons.Execute+" Run ", ok) + styles.FromHex("Ctrl+R", muted)
	title := " " + styles.FromHexBold("SQL Editor", accent)
	gap := width - lipgloss.Width(title) - lipgloss.Width(run) - 1
	if gap < 1 {
		gap = 1
	}
	b.WriteString(title + strings.Repeat(" ", gap) + run + "\n")
	b.WriteString(styles.FromHex(strings.Repeat("─", width), border) + "\n")

	// Editor body.
	b.WriteString(indentLines(e.textarea.View(), 1))

	// Optional syntax preview.
	if e.showPreview {
		b.WriteString("\n" + styles.FromHex(strings.Repeat("╌", width), border) + "\n")
		b.WriteString(" " + styles.FromHexBold("Preview", accent) + "\n")
		prevH := e.height/3 - 1
		if prevH < 3 {
			prevH = 3
		}
		h := components.NewHighlightedTextView(e.textarea.Value(), e.highlighter)
		h.SetDimensions(width-2, prevH)
		h.SetLineNumbers(true)
		b.WriteString(indentLines(h.Render(), 1))
	}

	// Autocomplete popup.
	if e.autocomplete.IsVisible() {
		if s := e.autocomplete.RenderSuggestions(); s != "" {
			b.WriteString("\n" + indentLines(s, 1))
		}
	}

	b.WriteString("\n" + e.footer(width))

	return b.String()
}

// footer returns the live status and key hints.
func (e *EditorScreen) footer(width int) string {
	accent, warn, ok, bad, muted, _ := e.editorColors()
	var b strings.Builder
	statusColor := muted
	statusText := e.status
	switch {
	case e.executing:
		statusColor, statusText = warn, "running…"
	case strings.HasPrefix(e.status, "Error"):
		// On lines of its own, so that it can be read to the end.
		b.WriteString(lipgloss.NewStyle().Foreground(lipgloss.Color(bad)).Width(width-2).MarginLeft(1).Render(e.status) + "\n")
		statusText = "Failed"
		statusColor = bad
	case strings.Contains(strings.ToLower(e.status), "success"):
		statusColor = ok
	}
	lc := len(strings.Split(e.textarea.Value(), "\n"))
	meta := styles.FromHex(fmt.Sprintf("%d line", lc), muted)
	if lc != 1 {
		meta = styles.FromHex(fmt.Sprintf("%d lines", lc), muted)
	}
	if len(e.history) > 0 {
		meta += styles.FromHex(fmt.Sprintf("  ·  %d in history", len(e.history)), muted)
	}
	left := " " + styles.FromHex(statusText, statusColor) + "   " + meta
	hints := strings.Join([]string{
		styles.FromHexBold("^R", accent) + styles.FromHex(" run", muted),
		styles.FromHexBold("^P", accent) + styles.FromHex(" preview", muted),
		styles.FromHexBold("^K", accent) + styles.FromHex(" clear", muted),
		styles.FromHexBold("esc", accent) + styles.FromHex(" back", muted),
	}, styles.FromHex("  ", muted))
	fg := width - lipgloss.Width(left) - lipgloss.Width(hints) - 1
	if fg < 1 {
		fg = 1
	}
	b.WriteString(left + strings.Repeat(" ", fg) + hints)

	return b.String()
}

// indentLines prefixes each line of s with n spaces (ANSI-safe).
func indentLines(s string, n int) string {
	pad := strings.Repeat(" ", n)
	return pad + strings.ReplaceAll(s, "\n", "\n"+pad)
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// isWordChar checks if a character can be part of a word for autocomplete, how nice, the entire modern keyboard
func isWordChar(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')
}
