package screens

import (
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/JayabrataBasu/VeridicalDB/internal/tui/styles"
	"github.com/JayabrataBasu/VeridicalDB/internal/tui/theme"
	"github.com/JayabrataBasu/VeridicalDB/internal/tui/types"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
)

// ResultsScreen displays query results, as many rows as fit at a time.
type ResultsScreen struct {
	app         types.StyleProvider
	result      *QueryResult
	top         int // the first row shown
	colOffset   int
	displayCols int // Number of columns to display at once
	elapsed     time.Duration
	width       int
	height      int
}

// NewResultsScreen creates a new results viewer screen
func NewResultsScreen(app types.StyleProvider) *ResultsScreen {
	SyncScreenIcons()
	return &ResultsScreen{app: app, displayCols: 10, width: 120, height: 40}
}

// SetResult updates the results to display.
func (r *ResultsScreen) SetResult(result *QueryResult) {
	r.result = result
	r.top = 0
	r.colOffset = 0
}

// pageSize returns how many rows fit: the screen also has a summary, a rule,
// two lines of table header, and a footer.
func (r *ResultsScreen) pageSize() int { return max(r.height-5, 1) }

// scrollTo shows the rows from top on, or the last page if there are fewer.
func (r *ResultsScreen) scrollTo(top int) {
	rows := 0
	if r.result != nil {
		rows = len(r.result.Rows)
	}
	r.top = max(min(top, rows-r.pageSize()), 0)
}

// SetElapsed records how long the query took, shown in the results header.
func (r *ResultsScreen) SetElapsed(d time.Duration) { r.elapsed = d }

// Init initializes the results screen
func (r *ResultsScreen) Init() tea.Cmd {
	return nil
}

// Update handles messages for the results screen
func (r *ResultsScreen) Update(msg tea.Msg) (Screen, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch msg.String() {
		case "ctrl+c", "esc", "q":
			// Return to editor
			return r, func() tea.Msg {
				return ScreenChangeMsg{ScreenID: "editor"}
			}

		case "pgdown", " ":
			r.scrollTo(r.top + r.pageSize())

		case "pgup":
			r.scrollTo(r.top - r.pageSize())

		case "down", "j":
			r.scrollTo(r.top + 1)

		case "up", "k":
			r.scrollTo(r.top - 1)

		case "right", "l":
			// Scroll columns right
			if r.result != nil && r.colOffset+r.displayCols < len(r.result.Columns) {
				r.colOffset++
			}

		case "left", "h":
			// Scroll columns left
			if r.colOffset > 0 {
				r.colOffset--
			}

		case "home":
			r.scrollTo(0)

		case "end":
			r.scrollTo(len(r.rows()))
		}

	case tea.WindowSizeMsg:
		r.width = msg.Width
		r.height = msg.Height
		// Adjust display columns based on window width
		r.displayCols = (msg.Width - 10) / 15 // Rough estimate
		if r.displayCols < 1 {
			r.displayCols = 1
		}
		r.scrollTo(r.top)
	}

	return r, nil
}

func (r *ResultsScreen) rows() [][]interface{} {
	if r.result == nil {
		return nil
	}
	return r.result.Rows
}

// View renders the results screen: a summary line, a full-width table, a footer.
func (r *ResultsScreen) View() string {
	width := r.width

	accent, warn, ok, muted, border, text := "#00D9FF", "#FFB86C", "#55FF55", "#8A93A5", "#4A4E5A", "#E0E0E0"
	if tp, is := r.app.(interface{ GetThemeManager() *theme.Manager }); is {
		if tm := tp.GetThemeManager(); tm != nil {
			t := tm.Current()
			accent, warn, ok, muted, border, text = t.BrandAccent, t.BrandWarning, t.BrandSuccess, t.Muted, t.Border, t.Foreground
		}
	}

	var b strings.Builder

	// ---- summary line ----
	summary := r.summaryLine(accent, ok, warn, muted)
	b.WriteString(" " + summary + "\n")
	b.WriteString(styles.FromHex(strings.Repeat("─", width), border) + "\n")

	// ---- body ----
	switch {
	case r.result == nil:
		b.WriteString(indentLines(r.emptyState(muted, accent), 1))
	case len(r.result.Rows) == 0:
		msg := r.result.Message
		if msg == "" {
			msg = "Statement completed. No rows returned."
		}
		b.WriteString("  " + styles.FromHex(types.Icons.Success+" ", ok) + styles.FromHex(msg, text))
	default:
		b.WriteString(indentLines(r.renderCompactTable(width-2, accent, muted, text), 1))
	}

	// ---- footer ----
	b.WriteString("\n")
	hints := strings.Join([]string{
		styles.FromHexBold("↑↓ PgUp/Dn", accent) + styles.FromHex(" rows", muted),
		styles.FromHexBold("←→", accent) + styles.FromHex(" columns", muted),
		styles.FromHexBold("esc", accent) + styles.FromHex(" editor", muted),
	}, styles.FromHex("  ", muted))
	b.WriteString(" " + hints)

	return b.String()
}

// summaryLine builds "N rows · P columns · 1–35 of N · 8.2ms".
func (r *ResultsScreen) summaryLine(accent, ok, warn, muted string) string {
	if r.result == nil {
		return styles.FromHex("No query has been run yet", muted)
	}
	var seg []string
	if len(r.result.Rows) > 0 {
		rows, columns := len(r.result.Rows), len(r.result.Columns)
		seg = append(seg, styles.FromHexBold(plural(rows, "row"), ok))
		seg = append(seg, styles.FromHex(plural(columns, "column"), muted))
		if rows > r.pageSize() {
			last := min(r.top+r.pageSize(), rows)
			seg = append(seg, styles.FromHex(fmt.Sprintf("%d–%d of %d", r.top+1, last, rows), muted))
		}
	} else {
		seg = append(seg, styles.FromHexBold("OK", ok))
	}
	if r.elapsed > 0 {
		c := muted
		if r.elapsed > 500*time.Millisecond {
			c = warn
		}
		seg = append(seg, styles.FromHex(fmtDuration(r.elapsed), c))
	}
	return strings.Join(seg, styles.FromHex("  ·  ", muted))
}

func (r *ResultsScreen) emptyState(muted, accent string) string {
	return styles.FromHex("Run a statement in the ", muted) +
		styles.FromHexBold("Editor", accent) +
		styles.FromHex(" (Ctrl+R) and its results appear here.", muted)
}

func plural(n int, unit string) string {
	if n != 1 {
		unit += "s"
	}
	return fmt.Sprintf("%d %s", n, unit)
}

func fmtDuration(d time.Duration) string {
	if d < time.Millisecond {
		return fmt.Sprintf("%dµs", d.Microseconds())
	}
	if d < time.Second {
		return fmt.Sprintf("%.1fms", float64(d.Microseconds())/1000)
	}
	return fmt.Sprintf("%.2fs", d.Seconds())
}

func (r *ResultsScreen) renderCompactTable(width int, accent, muted, text string) string {
	if r.result == nil || len(r.result.Rows) == 0 {
		return ""
	}
	if width < 12 {
		width = 12
	}
	if len(r.result.Columns) == 0 {
		return styles.FromHex(types.Icons.Info+" No columns", muted)
	}

	startCol := r.colOffset
	endCol := min(startCol+r.displayCols, len(r.result.Columns))
	if endCol <= startCol {
		endCol = startCol + 1
	}
	visibleCols := r.result.Columns[startCol:endCol]
	if len(visibleCols) == 0 {
		return styles.FromHex(types.Icons.Info+" No visible columns", muted)
	}

	rows := r.result.Rows[r.top:min(r.top+r.pageSize(), len(r.result.Rows))]
	cells := make([][]string, len(rows))
	for i, row := range rows {
		cells[i] = make([]string, len(visibleCols))
		for c := range visibleCols {
			if startCol+c < len(row) {
				cells[i][c] = cellText(row[startCol+c])
			}
		}
	}

	// Size each column to its widest value, then clamp so the whole table fits
	// the available width.
	colWidths := make([]int, len(visibleCols))
	for i, col := range visibleCols {
		w := lipgloss.Width(col)
		for _, row := range cells {
			w = max(w, lipgloss.Width(row[i]))
		}
		colWidths[i] = clampInt(w, 3, width)
	}
	// Shrink proportionally if we overflow.
	total := len(visibleCols) - 1
	for _, w := range colWidths {
		total += w
	}
	for total > width && total > len(visibleCols) {
		widest := 0
		for i := range colWidths {
			if colWidths[i] > colWidths[widest] {
				widest = i
			}
		}
		if colWidths[widest] <= 3 {
			break
		}
		colWidths[widest]--
		total--
	}

	headerStyle := lipgloss.NewStyle().
		Bold(true).
		Foreground(lipgloss.Color(accent))

	cellStyle := lipgloss.NewStyle().
		Foreground(lipgloss.Color(text))

	altStyle := lipgloss.NewStyle().
		Foreground(lipgloss.Color(muted))

	var b strings.Builder

	// Header
	for i, col := range visibleCols {
		if i > 0 {
			b.WriteString(" ")
		}
		col = truncateCell(col, colWidths[i])
		b.WriteString(headerStyle.Render(padRight(col, colWidths[i])))
	}
	b.WriteString("\n")

	sepWidth := 0
	for _, w := range colWidths {
		sepWidth += w
	}
	sepWidth += max(0, len(visibleCols)-1)
	if sepWidth > width {
		sepWidth = width
	}
	b.WriteString(strings.Repeat("─", sepWidth))

	// Rows
	for i, row := range cells {
		b.WriteString("\n")
		style := cellStyle
		if (r.top+i)%2 == 1 {
			style = altStyle
		}
		for c, text := range row {
			if c > 0 {
				b.WriteString(" ")
			}
			b.WriteString(style.Render(padRight(truncateCell(text, colWidths[c]), colWidths[c])))
		}
	}

	return b.String()
}

// Helper functions

// cellText returns a value as one line of text.
func cellText(v interface{}) string {
	if v == nil {
		return "NULL"
	}
	return strings.Map(func(c rune) rune {
		switch {
		case c == '\n':
			return '↵'
		case unicode.IsControl(c):
			return ' '
		}
		return c
	}, fmt.Sprint(v))
}

func padRight(s string, width int) string {
	return s + strings.Repeat(" ", max(width-lipgloss.Width(s), 0))
}

func truncateCell(s string, width int) string {
	if lipgloss.Width(s) <= width {
		return s
	}
	used := 0
	for i, c := range s {
		used += lipgloss.Width(string(c))
		if used >= width { // leave room for the ellipsis
			return s[:i] + "…"
		}
	}
	return s
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
