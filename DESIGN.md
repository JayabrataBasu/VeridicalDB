# VeridicalDB Design Document

**Version:** v3.0.0 (Harmony)  
**Last Updated:** January 2027  
**Author:** Jayabrata Basu  
**Repository:** https://github.com/JayabrataBasu/VeridicalDB

---

## Table of Contents

1. [Project Overview](#project-overview)
2. [Architecture](#architecture)
3. [Completed Features](#completed-features)
4. [Package Reference](#package-reference)
5. [How to Build & Run](#how-to-build--run)
6. [Feature Roadmap](#feature-roadmap)
7. [Implementation Guidelines](#implementation-guidelines)
8. [Testing](#testing)
9. [Known Issues & Technical Debt](#known-issues--technical-debt)

---

## Project Overview

VeridicalDB is a modern, embeddable database engine written in Go. It aims to provide:

- **Row-based and columnar storage** for different workloads
- **MVCC (Multi-Version Concurrency Control)** for snapshot isolation
- **SQL query support** with a hand-written parser and executor
- **B-tree indexes** for efficient lookups
- **Write-Ahead Logging (WAL)** for durability
- **Interactive REPL** for direct SQL execution

### Tech Stack

- **Language:** Go 1.24+ (CI matrix: 1.24 / 1.25 / 1.26)
- **Dependencies:**
  - `github.com/chzyer/readline` - REPL line editing
  - `github.com/spf13/cobra` - CLI framework
  - `github.com/charmbracelet/bubbletea` - TUI
- **Codebase Size:** ~58,000 lines of non-test Go, ~31,000 lines of tests
- **Test Coverage:** all test packages pass; `go vet`, `gofmt`, and `-race` clean

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        CLI / REPL                                │
│                   (cmd/veridicaldb, internal/cli)                │
└─────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                      SQL Layer (pkg/sql)                         │
│  ┌─────────┐  ┌─────────┐  ┌──────────┐  ┌─────────────────┐   │
│  │  Lexer  │→ │ Parser  │→ │ Planner  │→ │ Executor/MVCC   │   │
│  └─────────┘  └─────────┘  └──────────┘  └─────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
                                │
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                   Catalog & Schema (pkg/catalog)                 │
│         TableManager │ MVCCTableManager │ Schema │ Types         │
└─────────────────────────────────────────────────────────────────┘
                                │
                ┌───────────────┼───────────────┐
                ▼               ▼               ▼
┌───────────────────┐ ┌─────────────────┐ ┌─────────────────┐
│  Storage Layer    │ │   Index Layer   │ │  Transaction    │
│   (pkg/storage)   │ │   (pkg/btree)   │ │   (pkg/txn)     │
│  Row │ Columnar   │ │  B-tree Index   │ │  MVCC Manager   │
└───────────────────┘ └─────────────────┘ └─────────────────┘
        │                                         │
        ▼                                         ▼
┌───────────────────┐                   ┌─────────────────┐
│   WAL (pkg/wal)   │                   │ Lock (pkg/lock) │
│  Write-Ahead Log  │                   │  Lock Manager   │
└───────────────────┘                   └─────────────────┘
```

### Data Flow

1. **Input:** SQL string enters via the REPL, the TUI, or the PostgreSQL wire
   protocol (`pkg/pgwire`)
2. **Lexer:** Tokenizes SQL into tokens (keywords, identifiers, literals)
3. **Parser:** Builds AST (Abstract Syntax Tree) from tokens
4. **Planner:** (Optional) Optimizes query, chooses indexes
5. **Executor:** Executes AST against storage via TableManager

### Known issues

6. **`storage.wal_dir` is ignored** - The WAL is always `<data_dir>/wal.log`.
   The backup and WAL commands use the same location, so they agree with the
   engine, but the setting itself has no effect; a warning says so at startup.
7. **Misspelt config keys are ignored silently** - Only values are validated.
   `buffer_pool_mb`, `wal_buffer_kb` and `checkpoint_sec` are applied.
8. **The WAL is one file, truncated at checkpoints** - A checkpoint flushes
   pages, saves the transaction statuses in `txn_status`, and drops the log
   before it. A long transaction does not hold this back. Once `wal archive` has
   been run, the log is kept until archived: if archiving stops, it grows. Delete
   `wal_archive.json` to give up archiving. Columnar tables are not WAL-logged.
9. **Sharding is half-wired** - `internal/cli.SetupShardCoordinator` (wired
   into `--serve` and `--tui`) dials out to shard-node addresses via
   `shard.NewShardClient`, but the server side, `pkg/shard.ShardNode` (a
   real TCP listener implementing the protocol `ShardClient` expects), has
   zero callers outside its own test file — nothing in `cmd/veridicaldb`
   ever starts one. Setting `sharding.enabled: true` today configures a
   coordinator that can never successfully connect to anything.
10. **Privileges** - Every table a statement reads needs SELECT, including those
    in joins, subqueries, CTEs, `UPDATE ... FROM` and MERGE; so does the target of
    a change if its columns are used, as in `WHERE`; every table
    it writes needs the matching privilege. ALTER/DROP TABLE, indexes, VACUUM
    and ANALYZE need the table's owner or a superuser. Tables created before
    owners were recorded have none, so only a superuser can alter them.
11. **Background backup/WAL jobs swallow all errors silently** -
    `backup.Archiver`'s `archiveLoop` and `wal.Checkpointer`'s background
    loop both discard the error from their periodic operation
    (`_ = a.ArchiveCurrentWAL()`, `_ = c.Checkpoint() // Ignore errors in
    background`) with no logger and no metrics hook. If archiving starts
    failing (disk full, bad `archive_command`), PITR silently breaks with
    zero observability.
12. **Backup retention is manual-only** - `backup.RetentionManager` (a
    background loop with `Start`/`Stop`) has zero callers in production;
    only the one-shot `veridicaldb backup prune` CLI command is wired up.
    `backup.retention_days` in config reads as if the server self-prunes;
    it does not, unless an operator crons the CLI command themselves. The
    Prometheus backup metrics documented in `OPERATIONS.md`
    (`veridicaldb_backup_last_timestamp_seconds` etc., from
    `pkg/backup/metrics.go`) are likewise never fed into the live
    `/metrics` endpoint — nothing calls `SystemCatalog.AddMetricsProvider`
    with a `backup.Metrics` instance.
13. **Dead/unreachable code left over from prior work** - the fully
    implemented `backup.S3Archiver` has no config fields to enable it from
    `veridicaldb.yaml` (programmatic Go use only, see `OPERATIONS.md`);
    `vacuum.NewCatalogAdapter` (consults real catalog stats) is unused —
    every real call site uses `NewSimpleCatalogAdapter` (rescans storage)
    instead; `SystemCatalog.GetIndexes()` always returns `nil` by design
    ("placeholder returns empty until IndexManager integration is added"),
    sitting next to working `GetTables`/`GetColumns`; and a `NULLS
    FIRST/LAST` branch in `pkg/sql/parse/parser.go` checks a token
    condition that can never be true (no `TOKEN_NULLS` exists), so it reads
    as partial support that was never real.

### Limits found in the 2026-12 review

- The README lists what SQL and which tools are not supported.
- Changes of the schema are not part of a transaction: ROLLBACK does not undo them.
- A change to a logged table stays in memory until the page is needed, 4096 pages have
  changed, or a checkpoint. The log is always written before the page. Pages carry no
  checksums, so one that was half written when the power failed is not detected.
- Values of sequences are not in the log. They are reserved in `catalog.json`, 32 at a
  time, so a crash skips some. One that belongs to a column is also compared with the
  column's values after a start, which is what makes it right after point-in-time recovery.
- Indexes are rebuilt from the tables after an unclean stop.
- TIMESTAMP columns created by older versions, and those of columnar tables, only hold the
  years 1678 to 2262.
- Cancelling a query closes its connection.
- Point-in-time recovery cannot cross a CREATE/DROP/ALTER TABLE; take a backup
  after changing the schema. Views, users, indexes and procedures come from the
  base backup.
- An online backup is retried while tables change, and gives up after 5 attempts.
- After a failed write to the log (a full disk, say) nothing more is written until
  a restart, which recovers what had been committed.
- Data directories from before transactions were logged do not tell which rows
  were committed. The first start treats all of them as committed.

### Structural Debt & Remediation Plan

The known structural problems and the phased plan to address them are tracked
separately (the "VeridicalDB Atlas" document). In brief:

| Phase | Scope |
|-------|-------|
| P0 | Guardrails: lint config, version consolidation, wire feature-matrix test, this doc — **done** |
| P1 | `pkg/engine` — `Open`/`NewSession`/`Close` assemble the graph once; all five call sites migrated; the wire protocol now has indexes, FTS, triggers, procedures, and multi-database — **done** |
| P2 | **Done.** Collapsed the two SQL executors into one: brought the MVCC/`Session` path to full behavioural parity, then deleted `executor.go` (~5.1k LOC after the shared-helper relocation). Every `pkg/sql` test runs on `Session`; `TestSessionSQLBattery` (27 cases, formerly the dual-path parity gate) remains as a regression battery. |
| P2.0 | Parity harness: `sqlExec` interface + `newParitySession` helper + `TestSessionSQLBattery`. **Done.** |
| P2.1 | Constraint enforcement on the MVCC path — PK/UNIQUE/FK/VARCHAR on INSERT+UPDATE, FK-RESTRICT on DELETE, `ON CONFLICT`, plus the catalog `UNIQUE`/`Length` and DATE-coercion fixes it exposed. **Done.** `foreign_key_test.go` + `date_varchar_unique_test.go` migrated to `Session`. |
| P2.6a | Column DEFAULTs, `AUTO_INCREMENT`, `ON CONFLICT` row count, `AVG`-returns-float on the MVCC path. **Done.** 60 of 74 `sql_test.go` tests migrated to `Session`. |
| P2.2 | **Done.** Shared executor helpers relocated to `exec_*.go`; `information_schema.*` works on the MVCC/`Session` path via parsed SQL (schema-qualified `FROM` name now parses), receiver-free functions, and the virtual-table set expanded to 7 (added `schemata`, `views`, `key_column_usage`, `referential_constraints`). `information_schema_test.go` migrated to `Session`. |
| P2.3 | **Done.** Fixed MVCC LATERAL-join correlation (was reusing the first left row's subquery result for all rows); `… ON TRUE` join conditions now evaluate. `TestLateralJoinWithLeftJoin` migrated to `Session`. |
| P2.4 | **Done.** CTE-select supports aggregates / GROUP BY / HAVING / ORDER BY (shared `exec_cte.go`); `joinInput` makes a CTE (incl. a recursive CTE's partial result) resolvable by a JOIN; joined-projection columns are unqualified so recursive-term `UNION ALL` lines up. `TestCTEBasic` / `TestRecursiveCTE` migrated. All `sql_test.go` tests now on `Session`. |
| P2.5 | **Done.** `UPDATE … FROM` / `DELETE … USING` on the MVCC path via new `exec_combined.go` (shared `combinedSchema`, combined-row evaluators, `applyMVCCUpdates` / `applyMVCCDeletes` so constraints + triggers + indexes still run). `TestUpdateWithFrom` / `TestDeleteWithUsing` migrated to `Session`. |
| P2.6b | **Done.** DISTINCT ON; GROUPING SETS / CUBE / ROLLUP + `GROUPING()` (`exec_grouping_sets.go`); window frames + full window-function set (`exec_window.go`); `MERGE` value coercion + function-call args. |
| P2.7 | **Done.** `git rm pkg/sql/executor.go`; parity harness collapsed to a single-path battery (`TestSessionSQLBattery`); `integration_test.go`'s two `*Executor`-internals tests removed/rewritten against `Session`. |
| P3 | One config package (`pkg/config`, viper dropped), one logger (`pkg/log`, `internal/logger` removed). **Done.** |
| P4 | **Done.** `pkg/sql` split into sub-packages: `token`, `lex`, `ast`, `parse`, `planner`, and `exec` (executor + `Session` + PL/pgSQL + the `exec_*.go` operators). No top-level `pkg/sql` package remains. `exec` and `session` were kept as one package — their coupling (`MVCCExecutor` ↔ `Session` via trigger PL execution) is a true cycle, and an interface seam there is ceremony for a 3-line dependency. |
| P5 | **Done.** Atomic metadata writes via `storage.WriteFileAtomic` (catalog / databases / per-db meta / index / trigger / procedure / columnar-segment metadata). TUI decoupled from `pkg/sql/exec`: `internal/tui` now depends on a narrow `tui.Session` interface it owns (`ExecuteSQL` / `Catalog` / `GetDatabaseManager` / `ShardMetricsProvider`); `app.go` no longer imports the SQL engine. |

---

## Contact & Resources

- **Repository:** https://github.com/JayabrataBasu/VeridicalDB
- **Issues:** https://github.com/JayabrataBasu/VeridicalDB/issues
- **Original Author:** Jayabrata Basu

### Useful References

- [SQLite Architecture](https://www.sqlite.org/arch.html)
- [PostgreSQL Internals](https://www.interdb.jp/pg/)
- [CMU Database Systems Course](https://15445.courses.cs.cmu.edu/)
- [Let's Build a Simple Database](https://cstack.github.io/db_tutorial/)

---

*This document should be updated as features are added or architecture changes.*

## Multi-Database Support (Namespaces)

### Goals

- Provide first-class support for multiple logical databases (namespaces) within a VeridicalDB instance.
- Allow users to `CREATE DATABASE`, `DROP DATABASE`, and `USE <name>` to switch the current working database.
- Ensure tables, indexes, WAL segments and catalog metadata are scoped by database.
- Keep cross-database operations explicit and safe (no implicit cross-db FK references).

### High-level concepts

- Database (namespace): a logical container for tables, indexes, and other schema objects. Each database has independent schema and storage files.
- System catalog: adds a `pg_database`-like table recording known databases and metadata (owner, encoding, creation time, location).
- Current database (session-level): each `Session` tracks the active database used to resolve unqualified table names.
- Qualified names: allow `db.schema.table` or `db.table` notation in SQL (initially `db.table`).

### File and storage layout

Use a simple directory-per-database layout under the engine's `data` directory (configurable):

- `data/` (engine root)
   - `pg_catalog/` (system catalog files shared across instance)
   - `db1/` (database `db1` data directory)
      - `tables/` (table data files)
      - `indexes/` (index files)
      - `wal/` (per-database WAL segments or instance-wide WAL with DB-scoped records)
      - `meta.json` (database metadata)
   - `db2/`

Notes:
- Using directory-per-db keeps backups and file-per-table simple.
- WAL can be per-database (simpler) or instance-wide with a DB field in records. Start with per-database WAL for simplicity.

### System catalog additions

Add a database-level system catalog table, e.g., `pg_database`, stored under `pg_catalog/`:

Columns:
- `datname` (TEXT) — database name (unique)
- `datdba` (TEXT) — owner
- `datpath` (TEXT) — filesystem path (relative to data root)
- `datencoding` (TEXT) — encoding (UTF-8 default)
- `datcreated` (TIMESTAMP)
- `datconfig` (JSON) — optional DB-level config

`pg_database` is read at engine start to populate known databases and to validate `CREATE/DROP` operations.

### Parser & grammar

Add statements to the SQL grammar and parser:

- `CREATE DATABASE name [WITH OWNER = ident]` — create a new database directory and register in `pg_database`.
- `DROP DATABASE name` — remove an empty database (or require `IF EXISTS` and an explicit `FORCE` flag later).
- `USE name` — change session current database (alternative: `SET DATABASE = name`).

Parser AST nodes:

```go
type CreateDatabaseStmt struct {
      Name  string
      Owner string // optional
}

type DropDatabaseStmt struct {
      Name string
      IfExists bool
}

type UseDatabaseStmt struct {
      Name string
}
```

Add parse methods in `pkg/sql/parse/parser.go` and hook into the main Parse() dispatch.

### Executor semantics

- `CREATE DATABASE`:
   - Validate name and that a directory with that name does not already exist.
   - Create a new directory `data/<name>/` with the required subfolders (`tables`, `indexes`, `wal`) and write `meta.json`.
   - Insert a row into `pg_catalog.pg_database` (persisted to `pg_catalog/` storage).
   - Return success.

- `DROP DATABASE`:
   - Ensure database is not the current database for any active session (reject if in use).
   - Optionally require directory to be empty or `FORCE` to remove files — start by refusing to drop non-empty DBs.
   - Remove entry from `pg_database` and optionally delete files (configurable safety).

- `USE` / `SET DATABASE`:
   - Validate the database exists in `pg_database`.
   - Update `Session.CurrentDatabase` to the target.
   - Future unqualified table lookups resolve against `Session.CurrentDatabase`.

Name resolution rules:
- Unqualified name `table` resolves to `current_db.table`.
- Qualified name `db.table` resolves to the named database regardless of session.

Cross-database operations & constraints:
- Do not allow foreign keys that reference tables in another database in the first implementation.
- Disallow `CREATE INDEX` or DDL that mixes databases unless fully qualified and explicitly supported later.

### Catalog API changes (suggested)

Extend `pkg/catalog` with database-aware APIs. Example additions:

```go
// Catalog is the instance-level catalog for the engine
type Catalog struct {
      RootPath string // data root
      SysPath  string // pg_catalog path
      // ... existing fields
}

// DatabaseInfo describes a database
type DatabaseInfo struct {
      Name     string
      Owner    string
      Path     string
      Encoding string
      Created  time.Time
}

func (c *Catalog) CreateDatabase(ctx context.Context, name, owner string) (*DatabaseInfo, error)
func (c *Catalog) DropDatabase(ctx context.Context, name string, force bool) error
func (c *Catalog) ListDatabases(ctx context.Context) ([]DatabaseInfo, error)
func (c *Catalog) GetDatabase(ctx context.Context, name string) (*DatabaseInfo, error)
```

Table managers remain per-database: `catalog.NewTableManager(dbPath)` so the session will create/use table managers for `Session.CurrentDatabase`.

### Session changes

Extend `pkg/sql/exec/session.go`:

- Add `CurrentDatabase string` to `Session` struct (persisted only in-memory).
- When a session is created, set `CurrentDatabase` to a configured default (e.g., `default` or `postgres`), or `""` meaning no DB selected — REPL should call `CREATE DATABASE`/`USE` as needed.
- Table resolution in executor should use `session.ResolveTable(name)` that returns the appropriate `TableManager` for the session's current DB.

### REPL & CLI UX

- Add backslash and SQL commands:
   - SQL: `CREATE DATABASE testdb;` `USE testdb;` `DROP DATABASE testdb;`
   - REPL: `\c testdb` as alias for `USE testdb`
- Display current database in REPL prompt, e.g., `veridicaldb(testdb)=>`

### WAL & MVCC considerations

- Start with per-database WAL directories to avoid adding DB field to existing WAL record format.
- Each database's WAL is replayed when that DB is opened.
- Ensure `CreateDatabase` initializes WAL and any checkpoint files.

### Concurrency & safety

- Ensure `CreateDatabase` and `DropDatabase` take an instance-wide catalog lock (serialize catalog changes).
- Prevent dropping a database while sessions are connected to it.

### Backups & restore

- With directory-per-db, backups can simply copy `data/<db>/` for a physical backup.
- Document recommended steps to snapshot a DB safely (flush WAL, checkpoint, copy files).

### Testing

- Unit tests for parser: `TestParseCreateDatabase`, `TestParseUseDatabase`, `TestParseDropDatabase`.
- Integration tests:
   - `TestCreateUseDropDatabaseLifecycle` — create DB, use it, create table, insert rows, drop DB (fail while in use), drop after closing sessions.
   - `TestNamespaceIsolation` — create same table name in two DBs and ensure they don't interfere.

### Security / Privileges (future)

- Database ownership and privileges: record owner in `pg_database` and check `CREATE/DROP` privileges as future work.

### Migration & backward compatibility

- Existing single-data-directory setups should be migrated to the new layout on first engine start: move existing tables into `data/default/` and register `default` in `pg_database`.
- Provide a migration utility or automatic one-time migration step guarded by a flag.

### Example SQL

```sql
CREATE DATABASE demo WITH OWNER = 'alice';
USE demo;
CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
INSERT INTO users VALUES (1, 'alice');
SELECT * FROM users;
\c otherdb  -- REPL alias to switch
```

### Implementation plan & estimate

1. **Design & docs** (this section) — done (1-2 hours to review).  
2. **Parser & AST** — add statements and tests (2-4 hours).  
3. **Catalog API & syscatalog** — implement `pg_database`, filesystem layout, migration (4-8 hours).  
4. **Executor support** — implement handlers for `CREATE/DROP/USE` (2-4 hours).  
5. **Session & TableManager wiring** — ensure per-session table resolution (3-6 hours).  
6. **REPL UX** — prompt and `\c` support (1-2 hours).  
7. **Tests & integration** — add unit and integration tests (3-6 hours).  
8. **Migration tests & docs** — manual/automated migration steps (2-4 hours).

Total rough estimate: 2–4 days of focused work to implement and test a solid per-database namespace feature.

### Open questions / choices (for you to decide)

- WAL strategy: per-database WAL (simpler) vs instance-wide WAL with DB-scoped records (more complex but centralizes recovery). Recommendation: start per-database.
- Default database name: create `default` or `postgres` automatically during migration/startup. Recommendation: create `default` to minimize surprises.
- Force drop: implement a `DROP DATABASE name FORCE` later to remove files forcibly; initially refuse to drop non-empty DBs.

---

*End of multi-database design additions.*
