// Package tui provides the Bubble Tea Terminal User Interface for VeridicalDB.
package tui

import (
	"fmt"
	"sync"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/internal/tui/screens"
	"github.com/JayabrataBasu/VeridicalDB/internal/tui/theme"
	"github.com/JayabrataBasu/VeridicalDB/internal/tui/types"
	"github.com/JayabrataBasu/VeridicalDB/pkg/backup"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/exec"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/parse"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
)

// Model represents the main TUI application state.
type Model struct {
	// Current screen and its registry id
	screen   Screen
	screenID string

	// Shared session for database operations
	session Session
	queries sync.Mutex // held while the session runs a query

	// Optional backup manager for the Backup screen (nil disables backup
	// actions there). Not part of Session: backups aren't SQL-session state.
	backupMgr *backup.Manager

	// Theme configuration (legacy, for compatibility)
	theme *Theme

	// Theme manager for advanced theming
	themeManager *theme.Manager

	// Screen registry
	screens map[string]Screen

	// Message channel for async operations
	msgChan chan tea.Msg

	// Application quit flag
	quitting bool

	// Last error message
	lastError string

	// Status message
	statusMessage string

	// Layout manager for 3-pane layout
	layout *Layout

	// Status bar
	statusBar *StatusBar

	// Global help overlay
	helpOverlay *screens.HelpOverlay

	// Window dimensions
	width  int
	height int

	// Stats from the most recent query, surfaced in the status bar.
	lastQueryRows     int
	lastQueryDuration time.Duration
	lastQueryOK       bool

	// Available theme names for cycling
	themeNames []string
	themeIndex int
}

// New creates a new TUI Model. backupMgr is optional (nil disables the
// Backup screen's create/delete actions, which then show as unavailable).
func New(session Session, backupMgr *backup.Manager) *Model {
	// Initialize icons based on environment
	InitIcons()

	// Initialize theme manager
	themeManager := theme.NewManager()
	themeNames := themeManager.ListThemes()

	// Legacy theme for backward compatibility
	legacyTheme := NewTheme("dark")

	// Configure compact sidebar layout
	layoutConfig := &LayoutConfig{
		SidebarWidth:       20, // Compact sidebar
		AuxiliaryWidth:     40,
		SidebarCollapsed:   false,
		AuxiliaryCollapsed: true,
		MinSidebarWidth:    14,
		MinAuxiliaryWidth:  30,
		MinMainWidth:       50,
	}

	// Create pane styles using theme colors - NO backgrounds
	t := themeManager.Current()
	paneStyles := &PaneStyles{
		ActiveBorder: lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(lipgloss.Color(t.BorderFocused)),
		InactiveBorder: lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(lipgloss.Color(t.Border)),
		ActiveTitle: lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color(t.Primary)).
			Padding(0, 1),
		InactiveTitle: lipgloss.NewStyle().
			Foreground(lipgloss.Color(t.Muted)).
			Padding(0, 1),
		ActiveBackground:   lipgloss.NewStyle(),
		InactiveBackground: lipgloss.NewStyle(),
	}

	// Create status bar
	statusBar := NewStatusBar(themeManager)

	m := &Model{
		session:      session,
		backupMgr:    backupMgr,
		screenID:     "home",
		theme:        legacyTheme,
		themeManager: themeManager,
		screens:      make(map[string]Screen),
		msgChan:      make(chan tea.Msg, 100),
		quitting:     false,
		layout:       NewLayout(layoutConfig, paneStyles),
		statusBar:    statusBar,
		width:        120,
		height:       40,
		themeNames:   themeNames,
		themeIndex:   0,
		helpOverlay:  screens.NewHelpOverlay(),
	}

	// Prime overlay dimensions with initial viewport.
	if m.helpOverlay != nil {
		_ = m.helpOverlay.Update(tea.WindowSizeMsg{Width: m.width, Height: m.height})
	}

	// Initialize screens
	homeScreen := NewHomeScreen(m)
	editorScreen := screens.NewEditorScreen(m)
	resultsScreen := screens.NewResultsScreen(m)
	historyScreen := screens.NewQueryHistoryScreen(m)
	if session != nil {
		historyScreen.SetDataDir(session.DataDir())
	}

	m.screens["home"] = homeScreen
	m.screens["editor"] = editorScreen
	m.screens["results"] = resultsScreen
	m.screens["history"] = historyScreen

	// Initialize real feature screens with adapters
	m.screens["browser"] = NewDatabaseBrowserAdapter(m, 120, 40)
	m.screens["monitoring"] = NewDashboardAdapter(m)

	// Feature screens
	usersScreen := screens.NewUsersScreen(m)
	if session != nil {
		usersScreen.SetUserCatalog(session.Users())
	}
	m.screens["users"] = usersScreen

	backupScreen := screens.NewBackupScreen(m)
	backupScreen.SetBackupManager(backupMgr)
	m.screens["backup"] = backupScreen

	m.screens["settings"] = NewSettingsScreen(m)
	m.screens["about"] = NewAboutScreen(m)

	m.screen = homeScreen

	return m
}

// Init initializes the model and returns an initial command.
func (m *Model) Init() tea.Cmd {
	return nil
}

// Update handles messages and updates the model.
func (m *Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		// Update dimensions for proper layout
		m.width = msg.Width
		m.height = msg.Height
		m.layout.SetDimensions(msg.Width, msg.Height)
		m.statusBar.SetWidth(msg.Width)
		if m.helpOverlay != nil {
			_ = m.helpOverlay.Update(msg)
		}
		// Screens get the full width; the shell reserves 2 lines for the top bar
		// (header + hairline) and 1 for the status bar.
		screenMsg := tea.WindowSizeMsg{
			Width:  msg.Width,
			Height: msg.Height - 3,
		}
		if m.screen != nil {
			newScreen, cmd := m.screen.Update(screenMsg)
			m.screen = newScreen
			return m, cmd
		}
		return m, nil

	case tea.KeyMsg:
		if m.helpOverlay != nil && m.helpOverlay.IsVisible() {
			cmd := m.helpOverlay.Update(msg)
			return m, cmd
		}

		switch msg.String() {
		case "ctrl+c", "ctrl+q":
			m.quitting = true
			return m, tea.Quit

		case "ctrl+t":
			// Cycle through themes
			themeName := m.CycleTheme()
			m.statusMessage = "Theme: " + themeName
			return m, nil

		case "ctrl+l":
			// Clear screen
			return m, tea.ClearScreen

		case "f1", "ctrl+h", "?":
			// These two are text (or backspace, on some terminals) to an input.
			if t, ok := m.screen.(textEntry); ok && t.CapturesText() && msg.String() != "f1" {
				break
			}
			if m.helpOverlay != nil {
				m.helpOverlay.Show()
				m.statusMessage = ""
			}
			return m, nil
		}

	case ScreenChangeMsg:
		// Switch to new screen
		if screen, ok := m.screens[msg.ScreenID]; ok {
			m.screen = screen
			m.screenID = msg.ScreenID
			if m.screenID != "editor" && m.screenID != "results" { // what they say about a query
				m.lastError, m.statusMessage, m.lastQueryOK = "", "", false
			}
			// Only the current screen is told about new window sizes.
			var resize tea.Cmd
			m.screen, resize = screen.Update(tea.WindowSizeMsg{Width: m.width, Height: m.height - 3})
			return m, tea.Batch(resize, m.screen.Init())
		}
		m.lastError = "Screen not found: " + msg.ScreenID
		return m, nil

	case screens.ExecuteQueryMsg:
		// Execute query asynchronously
		m.statusMessage = "Running query…"
		run, origin := m.executeQuery(msg.SQL), m.screenID
		return m, func() tea.Msg {
			done := run()
			if completed, ok := done.(screens.QueryCompletedMsg); ok {
				completed.Origin = origin
				return completed
			}
			return done
		}

	case screens.QueryCompletedMsg:
		// Record stats and update the results screen.
		m.lastQueryDuration = msg.Duration
		if msg.Error != nil {
			m.lastError = msg.Error.Error()
			m.lastQueryOK = false
			m.lastQueryRows = 0
			m.statusMessage = "Query failed"
		} else {
			m.lastError = ""
			m.lastQueryOK = true
			if msg.Result != nil {
				m.lastQueryRows = max(len(msg.Result.Rows), msg.Result.RowsAffected)
			}
			resultsScreen, ok := m.screens["results"].(*screens.ResultsScreen)
			if ok && (msg.Origin == "" || msg.Origin == "editor") {
				resultsScreen.SetResult(msg.Result)
				resultsScreen.SetElapsed(msg.Duration)
			}
			m.statusMessage = msg.Summary()
		}
		// The screen that ran it may have been left meanwhile. It must still know
		// that the query is over, but not take the user elsewhere.
		if origin, ok := m.screens[msg.Origin]; ok && msg.Origin != m.screenID {
			m.screens[msg.Origin], _ = origin.Update(msg)
			return m, nil
		}
		if m.screen != nil {
			newScreen, cmd := m.screen.Update(msg)
			m.screen = newScreen
			return m, cmd
		}
		return m, nil

	case ErrorMsg:
		m.lastError = msg.Error
		return m, nil

	case StatusMsg:
		m.statusMessage = msg.Message
		return m, nil
	}

	// Delegate to current screen
	if m.screen != nil {
		newScreen, cmd := m.screen.Update(msg)
		m.screen = newScreen
		return m, cmd
	}

	return m, nil
}

// textEntry is implemented by screens that have a text input.
type textEntry interface {
	CapturesText() bool // whether typed characters go to the input now
}

// View renders the TUI.
func (m *Model) View() string {
	if m.quitting {
		return ""
	}

	if m.helpOverlay != nil && m.helpOverlay.IsVisible() {
		return m.helpOverlay.View()
	}

	if m.screen == nil {
		return "No screen active"
	}

	width := m.width
	if width < 40 {
		width = 40
	}

	topBar := m.renderTopBar(width)

	// The screen renders itself at the width/height it was handed via
	// WindowSizeMsg. Do NOT re-wrap it (that corrupts embedded ANSI codes).
	mainContent := m.screen.View()
	if m.width > 0 && m.height > 3 {
		// Cutting off the end of a screen that is too large keeps the bars in view.
		mainContent = lipgloss.NewStyle().MaxWidth(m.width).MaxHeight(m.height - 3).Render(mainContent)
	}

	// Status bar state.
	m.statusBar.SetDatabase(m.currentDBName(), m.session != nil)
	if m.lastQueryOK || m.lastError != "" {
		m.statusBar.SetQueryStats(m.lastQueryRows, m.lastQueryDuration, m.lastError == "")
	} else {
		m.statusBar.ClearQueryStats()
	}
	if m.lastError != "" {
		m.statusBar.SetInfo(m.lastError)
	} else {
		m.statusBar.SetInfo(m.statusMessage)
	}

	return lipgloss.JoinVertical(lipgloss.Left, topBar, mainContent, m.statusBar.View())
}

// RegisterScreen registers a screen in the TUI.
func (m *Model) RegisterScreen(id string, screen Screen) {
	m.screens[id] = screen
}

// GetSession returns the shared database session.
func (m *Model) GetSession() Session {
	return m.session
}

// GetTheme returns the current theme (legacy compatibility).
func (m *Model) GetTheme() *Theme {
	return m.theme
}

// GetThemeManager returns the theme manager.
func (m *Model) GetThemeManager() *theme.Manager {
	return m.themeManager
}

// CycleTheme advances to the next available theme and returns its name.
func (m *Model) CycleTheme() string {
	if len(m.themeNames) == 0 {
		return ""
	}
	m.themeIndex = (m.themeIndex + 1) % len(m.themeNames)
	themeName := m.themeNames[m.themeIndex]
	m.themeManager.SetTheme(themeName)
	return themeName
}

// GetStyles returns the shared style palette for screens.
func (m *Model) GetStyles() *types.StylePalette {
	if m.theme == nil {
		return nil
	}
	return m.theme.Palette()
}

// SetTheme updates the theme (legacy compatibility).
func (m *Model) SetTheme(t *Theme) {
	m.theme = t
}

// ShowError displays an error message.
func (m *Model) ShowError(err string) {
	m.lastError = err
}

// GetLastError returns the last error message.
func (m *Model) GetLastError() string {
	return m.lastError
}

// ClearError clears the last error message.
func (m *Model) ClearError() {
	m.lastError = ""
}

// SetStatus updates the status message.
func (m *Model) SetStatus(msg string) {
	m.statusMessage = msg
}

// GetStatus returns the current status message.
func (m *Model) GetStatus() string {
	return m.statusMessage
}

// executeQuery executes a SQL query asynchronously, timing the round trip,
// and records it to the TUI's persistent query history (best-effort: a
// history-write failure never fails the query itself).
func (m *Model) executeQuery(sqlQuery string) tea.Cmd {
	session := m.session
	return func() tea.Msg {
		if session == nil {
			return screens.QueryCompletedMsg{Error: fmt.Errorf("no database session")}
		}
		// A session runs one statement at a time.
		m.queries.Lock()
		defer m.queries.Unlock()
		start := time.Now()
		result, err := executeAll(session, sqlQuery)
		elapsed := time.Since(start)

		if err != nil {
			m.recordQueryHistory(sqlQuery, elapsed, "error", err.Error(), 0)
			return screens.QueryCompletedMsg{Error: err, Duration: elapsed}
		}
		rowsAffected := int64(result.RowsAffected)
		if rowsAffected == 0 {
			rowsAffected = int64(len(result.Rows))
		}
		m.recordQueryHistory(sqlQuery, elapsed, "success", "", rowsAffected)
		return screens.QueryCompletedMsg{
			Result: &screens.QueryResult{
				Columns: result.Columns,
				Rows:    convertRows(result.Rows),
				Message: result.Message,

				RowsAffected: result.RowsAffected,
			},
			Duration: elapsed,
		}
	}
}

// executeAll runs statements separated by semicolons up to the first that
// fails, and returns the result of the last one.
func executeAll(session Session, sql string) (result *exec.Result, err error) {
	statements := parse.Split(sql)
	if len(statements) < 2 {
		return session.ExecuteSQL(sql)
	}
	for i, statement := range statements {
		if result, err = session.ExecuteSQL(statement); err != nil {
			return nil, fmt.Errorf("statement %d of %d: %w", i+1, len(statements), err)
		}
	}
	return result, nil
}

// recordQueryHistory appends one entry to the on-disk TUI query history so
// the History screen reflects queries actually run, not a permanently empty
// log. dataDir comes from the live session, not a hardcoded path.
func (m *Model) recordQueryHistory(sqlQuery string, elapsed time.Duration, status, errMsg string, rowsAffected int64) {
	if m.session == nil {
		return
	}
	dataDir := m.session.DataDir()
	if dataDir == "" {
		return
	}
	p, err := catalog.NewTUIPersistence(dataDir)
	if err != nil {
		return
	}
	if err := p.AddQueryToHistory(sqlQuery, elapsed.Milliseconds(), status, errMsg, rowsAffected, m.session.CurrentDatabase()); err != nil {
		return
	}
	// AddQueryToHistory only marks the in-memory record dirty; it must be
	// flushed explicitly, and each call here opens a fresh TUIPersistence
	// (nothing keeps one open across the TUI's lifetime), so an unflushed
	// write would otherwise be silently lost the moment this function returns.
	_ = p.Save()
}

// convertRows turns values into what the results screen shows; NULL is nil.
func convertRows(catalogRows [][]catalog.Value) [][]interface{} {
	rows := make([][]interface{}, len(catalogRows))
	for i, catalogRow := range catalogRows {
		rows[i] = make([]interface{}, len(catalogRow))
		for j, val := range catalogRow {
			if !val.IsNull {
				rows[i][j] = val.String()
			}
		}
	}
	return rows
}

// GetWidth returns the current terminal width
func (m *Model) GetWidth() int {
	return m.width
}
