# Using a release package

A package contains one program, `veridicaldb`, which needs nothing else installed. To
build it yourself, or to use Docker, see the
[README](https://github.com/JayabrataBasu/VeridicalDB#start).

## 1. Download

Take the file for your system from the
[releases page](https://github.com/JayabrataBasu/VeridicalDB/releases). VERSION stands
for the version, such as `v3.0.0`. Do not use v2.0.0 or older: they have bugs that lose
data.

| System | File |
| --- | --- |
| Linux, Intel or AMD | `veridicaldb-VERSION-linux-amd64.tar.gz` |
| Linux, ARM | `veridicaldb-VERSION-linux-arm64.tar.gz` |
| Mac, Apple Silicon | `veridicaldb-VERSION-darwin-arm64.tar.gz` |
| Mac, Intel | `veridicaldb-VERSION-darwin-amd64.tar.gz` |
| Windows, Intel or AMD | `veridicaldb-VERSION-windows-amd64.zip` |
| Windows, ARM | `veridicaldb-VERSION-windows-arm64.zip` |

To check the download, get `SHA256SUMS` into the same directory:

```bash
sha256sum --check --ignore-missing SHA256SUMS     # on a Mac: shasum -a 256 --check --ignore-missing
```

On Windows, compare it with the output of `Get-FileHash FILE -Algorithm SHA256`.

## 2. Create a database

On Linux and Mac:

```bash
tar -xzf veridicaldb-VERSION-linux-amd64.tar.gz
cd veridicaldb-VERSION-linux-amd64
./veridicaldb init
```

On Windows, extract the zip file, then in PowerShell:

```powershell
cd veridicaldb-VERSION-windows-amd64
.\veridicaldb.exe init
```

This creates the directory `data` and the configuration file `veridicaldb.yaml`, and
shows the password of the user `admin`. Keep it. The later steps have to be run in the
same directory, since that is where the two are looked for.

The programs are not signed, so the system may refuse to start them. If you trust the
download:

- Mac: `xattr -d com.apple.quarantine veridicaldb`
- Windows: click "More info", then "Run anyway"

## 3. Use it

**As a server**, for applications and tools:

```bash
./veridicaldb --serve
psql -h localhost -U admin -d default       # in another terminal
```

`psql` comes with PostgreSQL; any other PostgreSQL client will do. The
[README](https://github.com/JayabrataBasu/VeridicalDB#connect-from-your-language) shows
how to connect from Python, Node.js, Go and Java.

**As a shell**, without a server or password:

```bash
./veridicaldb
```

```sql
CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, active BOOLEAN DEFAULT true);
INSERT INTO users (id, name) VALUES (1, 'Alice'), (2, 'Bob');
UPDATE users SET active = false WHERE name = 'Bob';
CREATE VIEW active_users AS SELECT id, name FROM users WHERE active;
SELECT * FROM active_users;
```

Type `\?` for help and `\q` to leave.

**In the terminal UI**: `./veridicaldb --tui`

Only one of these can use a data directory at a time.

## Next

[OPERATIONS.md](OPERATIONS.md) explains how to run it as a service, add users, allow
connections from other machines, and make backups.

## Problems

| Message | What to do |
| --- | --- |
| `Permission denied` | `chmod +x veridicaldb` |
| `data directory is in use by another process` | Stop the server, shell or UI that is still running, or connect to the server |
| `Connection refused` from another machine | Set `server.host` to `0.0.0.0` in `veridicaldb.yaml`, and [turn on TLS](OPERATIONS.md#tls) |
| The window closes at once (Windows) | Start it from PowerShell to see the message |
| Forgotten password | See [OPERATIONS.md](OPERATIONS.md#users) |

Please report bugs at <https://github.com/JayabrataBasu/VeridicalDB/issues>.
