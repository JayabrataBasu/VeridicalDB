Fixes the terminal UI, `veridicaldb --tui`. **Use this instead of v3.0.0 if you use the terminal UI.** The server, the shell, `psql` and drivers were not affected, and the data was always stored correctly.

## Fixed in the terminal UI

- `NUMERIC`, `DATE`, `TIMESTAMPTZ`, `UUID` and `BYTEA` values were shown as `<nil>`.
- Some rows of long results could not be reached.
- **Passwords of users created in the terminal UI were kept in its query history**, `tui_metadata.json` in the data directory. They are left out now, and old ones are removed the next time you run a query there. Change those passwords if others could read that file or a backup of it.
- The editor runs several statements at once, separated by `;`, and shows the result of the last one.
- Tab, Ctrl+D and moving a line change the line with the cursor, not the first one. Ctrl+Space suggests keywords, and Ctrl+X deletes a line.
- Leaving the editor while a query runs no longer blocks it.
- Queries run with Ctrl+R. The editor used to name Ctrl+Enter, which most terminals cannot tell from Enter.
- The browser showed every table as having 0 rows. It shows no number now.

## Upgrading

From v3.0.0, replace the program; nothing else changes. **From v2.0.0 or older, which lose data, read [Before you upgrade](https://github.com/JayabrataBasu/VeridicalDB/releases/tag/v3.0.0) first** and back up the data directory.

[USAGE.md](https://github.com/JayabrataBasu/VeridicalDB/blob/v3.0.1/USAGE.md) explains how to install a package, and [CHANGELOG.md](https://github.com/JayabrataBasu/VeridicalDB/blob/v3.0.1/CHANGELOG.md) lists every change.
