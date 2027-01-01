package screens

import (
	"fmt"
	"sort"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/internal/tui/theme"
	"github.com/JayabrataBasu/VeridicalDB/internal/tui/types"
	"github.com/JayabrataBasu/VeridicalDB/pkg/auth"
	"github.com/charmbracelet/bubbles/textinput"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
)

// usersLoadedMsg carries a freshly-loaded user list.
type usersLoadedMsg struct {
	users []*auth.User
	err   error
}

// userPromptField describes one step of a multi-field prompt.
type userPromptField struct {
	label  string
	masked bool
}

// userPrompt drives a sequential, multi-field text-input flow (e.g. "create
// user" asks for a username, then a password).
type userPrompt struct {
	title  string
	fields []userPromptField
	values []string
	step   int
	input  textinput.Model
	// build turns the collected field values into the SQL to run.
	build func(values []string) string
}

func newUserPrompt(title string, fields []userPromptField, build func([]string) string) *userPrompt {
	p := &userPrompt{title: title, fields: fields, build: build, values: make([]string, len(fields))}
	p.input = textinput.New()
	p.input.Placeholder = fields[0].label
	if fields[0].masked {
		p.input.EchoMode = textinput.EchoPassword
		p.input.EchoCharacter = '*'
	}
	p.input.Focus()
	return p
}

// advance records the current input value and moves to the next field, or
// returns the completed SQL once every field has been collected.
func (p *userPrompt) advance() (sql string, done bool) {
	p.values[p.step] = p.input.Value()
	p.step++
	if p.step >= len(p.fields) {
		return p.build(p.values), true
	}
	p.input = textinput.New()
	p.input.Placeholder = p.fields[p.step].label
	if p.fields[p.step].masked {
		p.input.EchoMode = textinput.EchoPassword
		p.input.EchoCharacter = '*'
	}
	p.input.Focus()
	return "", false
}

// userConfirm is a pending yes/no confirmation for a destructive or
// state-changing action (delete user, toggle superuser, grant/revoke).
type userConfirm struct {
	label string
	sql   string
}

// UsersScreen manages database users: list, create, delete, grant/revoke
// privileges, and toggle superuser. Mutations run as SQL (CREATE/ALTER/DROP
// USER, GRANT, REVOKE) through the normal session round-trip, so privilege
// checks and behavior match the SQL interface exactly; this screen never
// talks to pkg/auth directly for writes, only for listing via Users().
type UsersScreen struct {
	app      types.StyleProvider
	userCat  *auth.UserCatalog
	users    []*auth.User
	selected int
	width    int
	height   int
	err      string
	status   string
	loading  bool

	prompt  *userPrompt
	confirm *userConfirm
}

// NewUsersScreen creates a new users screen.
func NewUsersScreen(app types.StyleProvider) *UsersScreen {
	return &UsersScreen{
		app:     app,
		users:   make([]*auth.User, 0),
		width:   80,
		height:  24,
		loading: true,
	}
}

// SetUserCatalog injects the live user catalog this screen reads from.
func (u *UsersScreen) SetUserCatalog(cat *auth.UserCatalog) {
	u.userCat = cat
}

// CapturesText reports whether typed characters go to a form.
func (u *UsersScreen) CapturesText() bool { return u.prompt != nil }

func (u *UsersScreen) Init() tea.Cmd {
	return u.loadCmd()
}

func (u *UsersScreen) Update(msg tea.Msg) (Screen, tea.Cmd) {
	switch msg := msg.(type) {
	case usersLoadedMsg:
		u.loading = false
		if msg.err != nil {
			u.err = msg.err.Error()
			u.users = nil
			return u, nil
		}
		u.users = msg.users
		if u.selected >= len(u.users) {
			u.selected = len(u.users) - 1
		}
		if u.selected < 0 {
			u.selected = 0
		}
		u.err = ""
		return u, nil

	case QueryCompletedMsg:
		if msg.Error != nil {
			u.status = ""
			u.err = msg.Error.Error()
		} else {
			u.err = ""
			u.status = "Done"
		}
		return u, u.loadCmd()

	case tea.KeyMsg:
		if u.prompt != nil {
			return u.updatePrompt(msg)
		}
		if u.confirm != nil {
			return u.updateConfirm(msg)
		}
		return u.updateList(msg)

	case tea.WindowSizeMsg:
		u.width = msg.Width
		u.height = msg.Height
	}

	return u, nil
}

func (u *UsersScreen) updatePrompt(msg tea.KeyMsg) (Screen, tea.Cmd) {
	switch msg.String() {
	case "esc":
		u.prompt = nil
		return u, nil
	case "enter":
		sql, done := u.prompt.advance()
		if !done {
			return u, nil
		}
		u.prompt = nil
		u.status = ""
		u.err = ""
		return u, func() tea.Msg { return ExecuteQueryMsg{SQL: sql} }
	}
	var cmd tea.Cmd
	u.prompt.input, cmd = u.prompt.input.Update(msg)
	return u, cmd
}

func (u *UsersScreen) updateConfirm(msg tea.KeyMsg) (Screen, tea.Cmd) {
	switch msg.String() {
	case "y", "Y":
		sql := u.confirm.sql
		u.confirm = nil
		return u, func() tea.Msg { return ExecuteQueryMsg{SQL: sql} }
	default:
		u.confirm = nil
		return u, nil
	}
}

func (u *UsersScreen) updateList(msg tea.KeyMsg) (Screen, tea.Cmd) {
	switch msg.String() {
	case "esc", "q":
		return u, func() tea.Msg { return ScreenChangeMsg{ScreenID: "home"} }
	case "r":
		u.loading = true
		return u, u.loadCmd()
	case "up", "k":
		if u.selected > 0 {
			u.selected--
		}
	case "down", "j":
		if u.selected < len(u.users)-1 {
			u.selected++
		}
	case "home":
		u.selected = 0
	case "end":
		if len(u.users) > 0 {
			u.selected = len(u.users) - 1
		}
	case "c":
		u.prompt = newUserPrompt("Create user", []userPromptField{
			{label: "username"},
			{label: "password", masked: true},
		}, func(v []string) string {
			return fmt.Sprintf("CREATE USER %s WITH PASSWORD '%s';", sqlIdent(v[0]), sqlLiteral(v[1]))
		})
	case "d":
		if target := u.selectedUser(); target != "" {
			u.confirm = &userConfirm{
				label: fmt.Sprintf("Delete user %q? (y/n)", target),
				sql:   fmt.Sprintf("DROP USER %s;", sqlIdent(target)),
			}
		}
	case "s":
		if user := u.selectedUserRecord(); user != nil {
			verb := "SUPERUSER"
			if user.Superuser {
				verb = "NOSUPERUSER"
			}
			u.confirm = &userConfirm{
				label: fmt.Sprintf("Toggle superuser for %q to %s? (y/n)", user.Username, verb),
				sql:   fmt.Sprintf("ALTER USER %s %s;", sqlIdent(user.Username), verb),
			}
		}
	case "g":
		if target := u.selectedUser(); target != "" {
			u.prompt = newUserPrompt("Grant privilege", []userPromptField{
				{label: "table name"},
				{label: "privilege (SELECT/INSERT/UPDATE/DELETE/ALL)"},
			}, func(v []string) string {
				return fmt.Sprintf("GRANT %s ON %s TO %s;", sqlIdent(v[1]), sqlIdent(v[0]), sqlIdent(target))
			})
		}
	case "v":
		if target := u.selectedUser(); target != "" {
			u.prompt = newUserPrompt("Revoke privilege", []userPromptField{
				{label: "table name"},
				{label: "privilege (SELECT/INSERT/UPDATE/DELETE/ALL)"},
			}, func(v []string) string {
				return fmt.Sprintf("REVOKE %s ON %s FROM %s;", sqlIdent(v[1]), sqlIdent(v[0]), sqlIdent(target))
			})
		}
	}
	return u, nil
}

func (u *UsersScreen) selectedUser() string {
	if r := u.selectedUserRecord(); r != nil {
		return r.Username
	}
	return ""
}

func (u *UsersScreen) selectedUserRecord() *auth.User {
	if u.selected < 0 || u.selected >= len(u.users) {
		return nil
	}
	return u.users[u.selected]
}

// sqlIdent does minimal quoting for an identifier typed into a prompt: it
// strips characters that would let input break out of the statement rather
// than attempting full SQL escaping, since these values also have to be
// valid usernames/table/privilege names.
func sqlIdent(s string) string {
	s = strings.Map(func(r rune) rune {
		switch r {
		case ';', '\'', '"', '\n', '\r':
			return -1
		}
		return r
	}, s)
	return strings.TrimSpace(s)
}

// sqlLiteral escapes a value for use inside a single-quoted SQL string literal.
func sqlLiteral(s string) string {
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\r", " ")
	return strings.ReplaceAll(s, "'", "''")
}

func (u *UsersScreen) loadCmd() tea.Cmd {
	return func() tea.Msg {
		if u.userCat == nil {
			return usersLoadedMsg{err: fmt.Errorf("authentication is disabled for this session")}
		}
		names := u.userCat.ListUsers()
		sort.Strings(names)
		users := make([]*auth.User, 0, len(names))
		for _, name := range names {
			if user, err := u.userCat.GetUser(name); err == nil {
				users = append(users, user)
			}
		}
		return usersLoadedMsg{users: users}
	}
}

func (u *UsersScreen) palette() (accent, highlight, muted, text string) {
	accent = "#00D9FF"
	highlight = "#FF006E"
	muted = "#44475A"
	text = "#FFFFFF"
	if tp, ok := u.app.(interface{ GetThemeManager() *theme.Manager }); ok {
		if tm := tp.GetThemeManager(); tm != nil {
			t := tm.Current()
			accent = t.BrandAccent
			highlight = t.BrandHighlight
			muted = t.BrandMuted
			text = t.Foreground
		}
	}
	return
}

func (u *UsersScreen) View() string {
	accent, highlight, muted, text := u.palette()

	headerStyle := lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color(accent)).Padding(0, 2).MarginBottom(1)
	containerStyle := lipgloss.NewStyle().Padding(1, 2)
	mutedStyle := lipgloss.NewStyle().Foreground(lipgloss.Color(muted))
	rowStyle := lipgloss.NewStyle().Foreground(lipgloss.Color(text))
	selectedStyle := lipgloss.NewStyle().Foreground(lipgloss.Color(accent)).Bold(true)
	errStyle := lipgloss.NewStyle().Foreground(lipgloss.Color(highlight)).Bold(true)

	var out strings.Builder
	out.WriteString(headerStyle.Render(types.Icons.Users + "  User Management"))
	out.WriteString("\n")
	out.WriteString(mutedStyle.Render(types.Icons.Pointer + " Home › Users"))
	out.WriteString("\n\n")

	if u.prompt != nil {
		out.WriteString(containerStyle.Render(
			lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color(accent)).Render(u.prompt.title) + "\n\n" +
				mutedStyle.Render(u.prompt.fields[u.prompt.step].label+": ") + u.prompt.input.View() + "\n\n" +
				mutedStyle.Render(fmt.Sprintf("Step %d/%d · Enter to continue · Esc to cancel", u.prompt.step+1, len(u.prompt.fields))),
		))
		return out.String()
	}

	if u.confirm != nil {
		out.WriteString(containerStyle.Render(errStyle.Render(u.confirm.label)))
		return out.String()
	}

	if u.loading {
		out.WriteString(containerStyle.Render(mutedStyle.Render("Loading users...")))
		return out.String()
	}

	if u.err != "" {
		out.WriteString(containerStyle.Render(errStyle.Render("Error: ") + mutedStyle.Render(u.err)))
		out.WriteString("\n\n")
	}

	if len(u.users) == 0 && u.err == "" {
		out.WriteString(containerStyle.Render(mutedStyle.Render("No users found.")))
		out.WriteString("\n\n")
	} else {
		header := fmt.Sprintf("%-20s  %-10s  %s", "Username", "Superuser", "Privileges")
		out.WriteString(containerStyle.Render(lipgloss.NewStyle().Foreground(lipgloss.Color(accent)).Bold(true).Render(header)))
		out.WriteString("\n")

		for i, user := range u.users {
			line := formatUserLine(user)
			if i == u.selected {
				out.WriteString(selectedStyle.Render("▶ " + line))
			} else {
				out.WriteString(rowStyle.Render("  " + line))
			}
			out.WriteString("\n")
		}
		out.WriteString("\n")
	}

	if u.status != "" {
		out.WriteString(mutedStyle.Render(u.status))
		out.WriteString("\n")
	}

	out.WriteString(mutedStyle.Width(u.width).Render("↑/↓ Navigate  c Create  d Delete  s Toggle superuser  g Grant  v Revoke  r Refresh  Esc Back"))

	return out.String()
}

func formatUserLine(user *auth.User) string {
	super := "no"
	if user.Superuser {
		super = "yes"
	}
	privCount := 0
	for _, privs := range user.Privileges {
		privCount += len(privs)
	}
	privSummary := fmt.Sprintf("%d grant(s)", privCount)
	return fmt.Sprintf("%-20s  %-10s  %s", user.Username, super, privSummary)
}
