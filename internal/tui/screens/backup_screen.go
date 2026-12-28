package screens

import (
	"fmt"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/internal/tui/theme"
	"github.com/JayabrataBasu/VeridicalDB/internal/tui/types"
	"github.com/JayabrataBasu/VeridicalDB/pkg/backup"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
)

type backupsLoadedMsg struct {
	backups []*backup.BackupMetadata
	err     error
}

// backupActionMsg reports the outcome of a create/delete action triggered
// from this screen.
type backupActionMsg struct {
	summary string
	err     error
}

type backupConfirm struct {
	label string
	id    string
}

// BackupScreen manages base backups: list, create, and delete. Restore/PITR
// is deliberately not exposed here — Manager.Restore extracts into a
// separate target directory (it is not "restore the live, open database in
// place"), so triggering it from inside a running TUI session against its
// own data directory would be confusing at best and unsafe at worst. Use
// `veridicaldb restore` for that, with the server stopped, per OPERATIONS.md.
type BackupScreen struct {
	app       types.StyleProvider
	backupMgr *backup.Manager
	backups   []*backup.BackupMetadata
	selected  int
	width     int
	height    int
	err       string
	status    string
	loading   bool
	working   bool

	confirm *backupConfirm
}

// NewBackupScreen creates a new backup screen.
func NewBackupScreen(app types.StyleProvider) *BackupScreen {
	return &BackupScreen{
		app:     app,
		backups: make([]*backup.BackupMetadata, 0),
		width:   80,
		height:  24,
		loading: true,
	}
}

// SetBackupManager injects the live backup manager this screen operates on.
func (b *BackupScreen) SetBackupManager(mgr *backup.Manager) {
	b.backupMgr = mgr
}

func (b *BackupScreen) Init() tea.Cmd {
	return b.loadCmd()
}

func (b *BackupScreen) Update(msg tea.Msg) (Screen, tea.Cmd) {
	switch msg := msg.(type) {
	case backupsLoadedMsg:
		b.loading = false
		if msg.err != nil {
			b.err = msg.err.Error()
			b.backups = nil
			return b, nil
		}
		b.backups = msg.backups
		if b.selected >= len(b.backups) {
			b.selected = len(b.backups) - 1
		}
		if b.selected < 0 {
			b.selected = 0
		}
		b.err = ""
		return b, nil

	case backupActionMsg:
		b.working = false
		if msg.err != nil {
			b.err = msg.err.Error()
			b.status = ""
		} else {
			b.err = ""
			b.status = msg.summary
		}
		return b, b.loadCmd()

	case tea.KeyMsg:
		if b.confirm != nil {
			return b.updateConfirm(msg)
		}
		return b.updateList(msg)

	case tea.WindowSizeMsg:
		b.width = msg.Width
		b.height = msg.Height
	}

	return b, nil
}

func (b *BackupScreen) updateConfirm(msg tea.KeyMsg) (Screen, tea.Cmd) {
	switch msg.String() {
	case "y", "Y":
		id := b.confirm.id
		b.confirm = nil
		b.working = true
		return b, b.deleteCmd(id)
	default:
		b.confirm = nil
		return b, nil
	}
}

func (b *BackupScreen) updateList(msg tea.KeyMsg) (Screen, tea.Cmd) {
	switch msg.String() {
	case "esc", "q":
		return b, func() tea.Msg { return ScreenChangeMsg{ScreenID: "home"} }
	case "r":
		b.loading = true
		return b, b.loadCmd()
	case "up", "k":
		if b.selected > 0 {
			b.selected--
		}
	case "down", "j":
		if b.selected < len(b.backups)-1 {
			b.selected++
		}
	case "home":
		b.selected = 0
	case "end":
		if len(b.backups) > 0 {
			b.selected = len(b.backups) - 1
		}
	case "c":
		if b.working {
			return b, nil
		}
		b.working = true
		b.status = "Creating base backup…"
		return b, b.createCmd()
	case "d":
		if meta := b.selectedBackup(); meta != nil {
			b.confirm = &backupConfirm{
				label: fmt.Sprintf("Delete backup %q? (y/n)", meta.ID),
				id:    meta.ID,
			}
		}
	}
	return b, nil
}

func (b *BackupScreen) selectedBackup() *backup.BackupMetadata {
	if b.selected < 0 || b.selected >= len(b.backups) {
		return nil
	}
	return b.backups[b.selected]
}

func (b *BackupScreen) loadCmd() tea.Cmd {
	mgr := b.backupMgr
	return func() tea.Msg {
		if mgr == nil {
			return backupsLoadedMsg{err: fmt.Errorf("backup manager unavailable")}
		}
		backups, err := mgr.ListBackups()
		if err != nil {
			return backupsLoadedMsg{err: err}
		}
		return backupsLoadedMsg{backups: backups}
	}
}

func (b *BackupScreen) createCmd() tea.Cmd {
	mgr := b.backupMgr
	return func() tea.Msg {
		if mgr == nil {
			return backupActionMsg{err: fmt.Errorf("backup manager unavailable")}
		}
		meta, err := mgr.CreateBaseBackup("")
		if err != nil {
			return backupActionMsg{err: err}
		}
		return backupActionMsg{summary: fmt.Sprintf("Created backup %s (%s)", meta.ID, formatBytesSimple(meta.Size))}
	}
}

func (b *BackupScreen) deleteCmd(id string) tea.Cmd {
	mgr := b.backupMgr
	return func() tea.Msg {
		if mgr == nil {
			return backupActionMsg{err: fmt.Errorf("backup manager unavailable")}
		}
		if err := mgr.DeleteBackup(id); err != nil {
			return backupActionMsg{err: err}
		}
		return backupActionMsg{summary: fmt.Sprintf("Deleted backup %s", id)}
	}
}

func (b *BackupScreen) palette() (accent, highlight, muted, text string) {
	accent = "#00D9FF"
	highlight = "#FFB86C"
	muted = "#44475A"
	text = "#FFFFFF"
	if tp, ok := b.app.(interface{ GetThemeManager() *theme.Manager }); ok {
		if tm := tp.GetThemeManager(); tm != nil {
			t := tm.Current()
			accent = t.BrandAccent
			highlight = t.BrandWarning
			muted = t.BrandMuted
			text = t.Foreground
		}
	}
	return
}

func (b *BackupScreen) View() string {
	accent, highlight, muted, text := b.palette()

	headerStyle := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color(accent)).Padding(0, 2).MarginBottom(1)
	containerStyle := lipgloss.NewStyle().Padding(1, 2)
	mutedStyle := lipgloss.NewStyle().Foreground(lipgloss.Color(muted))
	rowStyle := lipgloss.NewStyle().Foreground(lipgloss.Color(text))
	selectedStyle := lipgloss.NewStyle().Foreground(lipgloss.Color(accent)).Bold(true)
	errStyle := lipgloss.NewStyle().Foreground(lipgloss.Color(highlight)).Bold(true)

	var out strings.Builder
	out.WriteString(headerStyle.Render(types.Icons.Backup + "  Backups"))
	out.WriteString("\n")
	out.WriteString(mutedStyle.Render(types.Icons.Pointer + " Home › Backups"))
	out.WriteString("\n\n")

	if b.confirm != nil {
		out.WriteString(containerStyle.Render(errStyle.Render(b.confirm.label)))
		return out.String()
	}

	if b.loading {
		out.WriteString(containerStyle.Render(mutedStyle.Render("Loading backups...")))
		return out.String()
	}

	if b.err != "" {
		out.WriteString(containerStyle.Render(errStyle.Render("Error: ") + mutedStyle.Render(b.err)))
		out.WriteString("\n\n")
	}

	if len(b.backups) == 0 && b.err == "" {
		out.WriteString(containerStyle.Render(mutedStyle.Render("No backups found. Press c to create one.")))
		out.WriteString("\n\n")
	} else {
		header := fmt.Sprintf("%-20s  %-20s  %-10s  %-10s  %s", "ID", "Started", "Size", "Compressed", "LSN range")
		out.WriteString(containerStyle.Render(lipgloss.NewStyle().Foreground(lipgloss.Color(accent)).Bold(true).Render(header)))
		out.WriteString("\n")

		for i, meta := range b.backups {
			line := formatBackupLine(meta)
			if i == b.selected {
				out.WriteString(selectedStyle.Render("▶ " + line))
			} else {
				out.WriteString(rowStyle.Render("  " + line))
			}
			out.WriteString("\n")
		}
		out.WriteString("\n")
	}

	if b.status != "" {
		out.WriteString(mutedStyle.Render(b.status))
		out.WriteString("\n")
	}

	helpLine := "↑/↓ Navigate  c Create  d Delete  r Refresh  Esc Back"
	if b.working {
		helpLine = "Working…"
	}
	out.WriteString(mutedStyle.Render(helpLine))
	out.WriteString("\n")
	out.WriteString(mutedStyle.Render("Restore/PITR: use `veridicaldb restore` from the CLI (see OPERATIONS.md), not from a live TUI session."))

	return out.String()
}

func formatBackupLine(meta *backup.BackupMetadata) string {
	started := meta.StartTime.Local().Format("2006-01-02 15:04:05")
	compressed := "no"
	if meta.Compressed {
		compressed = "yes"
	}
	lsn := fmt.Sprintf("%d-%d", meta.StartLSN, meta.EndLSN)
	return fmt.Sprintf("%-20s  %-20s  %-10s  %-10s  %s", meta.ID, started, formatBytesSimple(meta.Size), compressed, lsn)
}

func formatBytesSimple(bytes int64) string {
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%d B", bytes)
	}
	div, exp := int64(unit), 0
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(bytes)/float64(div), "KMGTPE"[exp])
}
