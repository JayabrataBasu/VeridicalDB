package screens

import (
	"strings"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
)

// HelpOverlay displays keyboard shortcuts and help
type HelpOverlay struct {
	visible    bool
	width      int
	height     int
	scrollPos  int
	pageIndex  int
	totalPages int
}

// NewHelpOverlay creates a new help overlay
func NewHelpOverlay() *HelpOverlay {
	return &HelpOverlay{
		visible:    false,
		scrollPos:  0,
		pageIndex:  0,
		totalPages: 3,
	}
}

// Show displays the help overlay
func (h *HelpOverlay) Show() {
	h.visible = true
	h.scrollPos = 0
	h.pageIndex = 0
}

// Hide hides the help overlay
func (h *HelpOverlay) Hide() {
	h.visible = false
}

// IsVisible returns whether help is visible
func (h *HelpOverlay) IsVisible() bool {
	return h.visible
}

// Update handles help overlay input
func (h *HelpOverlay) Update(msg tea.Msg) tea.Cmd {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg: // also while hidden
		h.width = msg.Width
		h.height = msg.Height
	case tea.KeyMsg:
		if !h.visible {
			return nil
		}
		switch msg.String() {
		case "q", "esc":
			h.Hide()
			return nil
		case "up":
			h.scrollPos--
		case "down":
			h.scrollPos++
		case "home":
			h.scrollPos = 0
		case "end":
			h.scrollPos = h.contentHeight()
		case "pgup":
			h.scrollPos -= h.visibleLines()
		case "pgdown", " ":
			h.scrollPos += h.visibleLines()
		case "right", "n":
			if h.pageIndex < h.totalPages-1 {
				h.pageIndex++
				h.scrollPos = 0
			}
		case "left", "p":
			if h.pageIndex > 0 {
				h.pageIndex--
				h.scrollPos = 0
			}
		}
	}
	h.scrollPos = max(0, min(h.scrollPos, h.contentHeight()-h.visibleLines()))
	return nil
}

// visibleLines is how many lines of content fit between the border, padding,
// header and footer.
func (h *HelpOverlay) visibleLines() int {
	return max(1, h.height-8)
}

// View renders the help overlay
func (h *HelpOverlay) View() string {
	if !h.visible {
		return ""
	}

	content := h.getPageContent()
	headerStyle := lipgloss.NewStyle().
		Bold(true).
		Foreground(lipgloss.Color("33")).
		MarginBottom(1)

	footerStyle := lipgloss.NewStyle().
		Foreground(lipgloss.Color("240")).
		MarginTop(1)

	header := headerStyle.Render("Keyboard Reference")
	footer := footerStyle.Render(
		"[↑↓/PgUp/PgDn] Scroll • [←/→] Pages • [q] Quit • Page " +
			lipgloss.NewStyle().Bold(true).Render(string(rune('1'+h.pageIndex))) +
			" of " + lipgloss.NewStyle().Bold(true).Render(string(rune('0'+h.totalPages))))

	// Create scrollable viewport
	contentLines := strings.Split(content, "\n")
	contentLines = contentLines[min(h.scrollPos, len(contentLines)):]
	contentLines = contentLines[:min(h.visibleLines(), len(contentLines))]

	body := strings.Join(contentLines, "\n")

	// Modal background
	bgStyle := lipgloss.NewStyle().
		Border(lipgloss.RoundedBorder()).
		BorderForeground(lipgloss.Color("33")).
		Background(lipgloss.Color("235")).
		Foreground(lipgloss.Color("252")).
		Padding(1, 2).
		Width(max(1, h.width-4)).
		Height(max(1, h.height-2))

	return bgStyle.Render(
		lipgloss.JoinVertical(
			lipgloss.Top,
			header,
			body,
			footer,
		),
	)
}

// getPageContent returns content for current page
func (h *HelpOverlay) getPageContent() string {
	switch h.pageIndex {
	case 0:
		return helpPageNavigation()
	case 1:
		return helpPageEditor()
	case 2:
		return helpPageGlobal()
	default:
		return ""
	}
}

// contentHeight calculates total content height
func (h *HelpOverlay) contentHeight() int {
	return strings.Count(h.getPageContent(), "\n") + 1
}

func helpPageNavigation() string {
	return `NAVIGATION & SCREENS
═══════════════════════════════════════════════════════════════

Home Menu:
  ↑ / ↓ or k / j ........... Move selection
  Enter .................... Open selected screen
  q ........................ Quit
  Esc / q .................. Back to Home from most screens

Database Browser (Tab/Shift+Tab between panels):
  ↑ / ↓ .................... Navigate within panel
  ← / → .................... Switch between panels
  Home / End ............... Jump to start/end of list

Results Panel:
  ↑ / ↓ or PgUp/PgDn/Space . Navigate / page through rows
  ← / → or h / l ........... Navigate columns
  Home / End ............... Jump to first/last row
  Esc / q .................. Back to Home

Users / Backup / History screens:
  ↑ / ↓ or k / j ........... Navigate list
  PgUp / PgDn, Home / End .. Scroll / jump
  r ........................ Refresh
  Esc / q .................. Back to Home

Note: there is no global Tab/Shift+Tab screen cycling or Alt+1-4 jump
yet — each screen is reached from the Home menu.`
}

func helpPageEditor() string {
	return `EDITOR OPERATIONS
═══════════════════════════════════════════════════════════════

Query Execution:
  Ctrl+Enter / Ctrl+R ...... Execute query
  Ctrl+Up / Ctrl+Down ...... Previous / next query in history

Editing:
  Tab / Shift+Tab .......... Indent / dedent line
  Ctrl+K or Ctrl+L .......... Clear editor
  Ctrl+D .................... Duplicate line
  Ctrl+Shift+K .............. Delete line
  Alt+Shift+Up/Down ......... Move line up / down
  Ctrl+P .................... Toggle syntax preview pane

Autocomplete:
  Ctrl+Space ............... Show suggestions
  ↑ / ↓ .................... Navigate suggestions
  Enter / Tab .............. Accept suggestion
  Esc ...................... Close autocomplete

Other:
  F1 ........................ Show this help
  Esc ....................... Back to Home

Not yet implemented: undo/redo, cut/copy/paste, find/find-replace,
line comment toggles, "execute with plan"/"execute and time" shortcuts.`
}

func helpPageGlobal() string {
	return `GLOBAL COMMANDS & HELP
═══════════════════════════════════════════════════════════════

Application Control:
  Ctrl+C / Ctrl+Q ........... Quit application
  F1 ........................ Show this help overlay
  ? / Ctrl+H ................ The same, except while typing text
  Ctrl+T ..................... Cycle color theme
  Ctrl+L ..................... Clear/redraw screen

Export (Results Panel):
  Ctrl+E ..................... Export results (CSV/JSON — coming soon)

Tips:
  • Press F1 in any screen for this help overlay
  • Esc or q returns to the Home menu from almost anywhere
  • Keybinding customization (a config file, vim-mode presets, a
    ":" command mode) is a planned feature, not yet implemented —
    see KEYBOARD_PHILOSOPHY.md for the design.`
}
