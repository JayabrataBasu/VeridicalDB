# Testing the VeridicalDB TUI

## Quick Start

The Terminal User Interface (TUI) is built with Bubble Tea and provides an interactive SQL editor with results viewer.

### Prerequisites

Make sure the database is initialized:

```bash
./build/veridicaldb init
```

This creates the `./data` directory and default configuration.

### Launch the TUI

```bash
# Using the built binary
./build/veridicaldb --tui

# Or build and run in one step
go build -o build/veridicaldb ./cmd/veridicaldb && ./build/veridicaldb --tui
```

### Keyboard Navigation

**Home Screen (Menu):**

- `j` / `down` - Navigate down
- `k` / `up` - Navigate up
- `enter` - Select option
- `q` / `exit` - Quit

**SQL Editor Screen:**

- `Ctrl+R` - Run the statements in the editor. They may be several, separated by `;`: the result of the last one is shown, and the first that fails stops the rest
- `Ctrl+K` - Clear editor
- `F1` - Help
- `Tab` / `Shift+Tab` - Indent / dedent the line, `Ctrl+D` duplicates it, `Ctrl+X` deletes it, `Alt+Shift+↑` / `↓` moves it
- `Ctrl+Space` - Suggest keywords for the word before the cursor
- `Ctrl+P` - Preview with colours
- `Ctrl+↑` / `Ctrl+↓` - Navigate query history
- `Esc` - Return to menu

**Results Screen:**

- `↑` / `↓` - Scroll by a row, `PgUp` / `PgDn` (or `Space`) by a page
- `←` / `→` (or `h` / `l`) - Scroll columns
- `Home` / `End` - Jump to the first/last rows
- `Esc` / `q` - Return to editor

**Users Screen** (list/manage database users):

- `↑/↓` or `k/j` - Navigate the user list
- `c` - Create a user (prompts for username, then a masked password; runs `CREATE USER`)
- `d` - Delete the selected user, after a `y`/`n` confirmation (`DROP USER`)
- `s` - Toggle superuser on the selected user, after confirmation (`ALTER USER ... SUPERUSER`/`NOSUPERUSER`)
- `g` - Grant a privilege to the selected user (prompts for table name, then privilege; runs `GRANT`)
- `v` - Revoke a privilege from the selected user (same prompt shape; runs `REVOKE`)
- `r` - Refresh the list
- `Esc` / `q` - Return to menu

All mutations run as real SQL through the session, the same as typing them in the editor — this screen is a shortcut, not a separate privilege path.

**Backup Screen** (list/create/delete base backups):

- `↑/↓` or `k/j` - Navigate the backup list
- `c` - Create a new base backup
- `d` - Delete the selected backup, after confirmation
- `r` - Refresh the list
- `Esc` / `q` - Return to menu

Restore/PITR is intentionally **not** available here — `veridicaldb restore` extracts into a separate target directory and is meant to run with the server stopped; see `OPERATIONS.md`.

**Query History Screen:**

- `↑/↓` or `k/j` - Navigate recorded queries
- `PgUp` / `PgDn`, `Home` / `End` - Scroll / jump
- `r` - Refresh
- `Esc` / `q` - Return to menu

Shows every query actually run through the TUI (editor executions and the Users/Backup screens' SQL actions), persisted under the database's data directory. Passwords are left out.

### Features

✓ SQL Query Editor with line numbers
✓ Query History: real, persisted record of queries run through the TUI
✓ Results viewer with pagination
✓ Column scrolling for wide result sets
✓ Error display with suggestions
✓ Dark/Light/High-contrast themes (via configuration)
✓ Session management with transaction support
✓ User management: list, create, delete, grant/revoke, toggle superuser
✓ Backup management: list, create, delete (restore stays CLI-only, by design)

### Example Workflow

1. Launch: `./build/veridicaldb --tui`
2. Select "New Query" from menu
3. Type a SQL query:

   ```sql
   SELECT 1 as test;
   ```
  
4. Press `Ctrl+R` to execute
5. Navigate results with arrow keys
6. Press `Esc` to return to editor for next query

### Troubleshooting

- **"No database selected"**: Create a database first:

  ```sql
  CREATE DATABASE mydb;
  USE mydb;
  ```

- **Terminal display issues**: Ensure your terminal supports 256 colors and Unicode
  
- **Clipboard not working**: `Ctrl+V` may not work; copy/paste depends on terminal support

### Development

To rebuild after changes:

```bash
go build -o build/veridicaldb ./cmd/veridicaldb
```

Run tests:

```bash
go test ./internal/tui/...
```

See the implementation:

- Entry point: [cmd/veridicaldb/main.go](cmd/veridicaldb/main.go)
- TUI core: [internal/tui/app.go](internal/tui/app.go)
- Screens: [internal/tui/screens/](internal/tui/screens/)
