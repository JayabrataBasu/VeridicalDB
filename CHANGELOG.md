# Changelog

All notable changes to this project will be documented in this file.

## v3.0.1 - 2027-01-01

Fixes the terminal UI (`veridicaldb --tui`). The server, the shell and drivers were not
affected, and the data was stored correctly.

- Results: NUMERIC, DATE, TIMESTAMPTZ, UUID and BYTEA values were shown as
  `<nil>`, and some rows of long results could not be reached. Long values and
  errors can be read.
- Editor: runs several statements at once; Tab, Ctrl+D and moving a line change
  the line with the cursor; Ctrl+Space suggests keywords; Ctrl+X deletes a line.
  Leaving it while a query runs no longer blocks it. Run queries with Ctrl+R.
- **The TUI kept passwords of new users in its query history.** It leaves them out,
  and removes those in the history when it next writes it.
- Browser: tables are no longer shown as having 0 rows, and types have their length.

## v3.0.0 - 2027-01-01

Harmony: no more lost data, and it works with PostgreSQL drivers, ORMs and tools.
The licence is Apache-2.0 now; before, all rights were reserved.

### Fixed (2026-12 review)

Durability and recovery
- Recovery, rollback and VACUUM no longer lose or resurrect rows; a statement
  that fails inside a transaction is undone as a whole; indexes follow rollbacks
  and are rebuilt after an unclean shutdown.
- The WAL is truncated at checkpoints, with commit statuses kept in `txn_status`.
- `backup basebackup` and `wal archive` work, also on a running server, and
  `restore` implements `--target-time` and `--target-lsn`. `backup prune` keeps
  the WAL segments that the remaining backups need.
- A second process can no longer open a data directory that is in use.

SQL
- TRUNCATE, RENAME TO, RENAME/DROP COLUMN on indexed tables, and re-creating a
  dropped table work. Databases are isolated from each other.
- Decimal literals and arithmetic, in ROUND, FLOOR, CEIL, ABS, SQRT, POWER and
  MOD too. Text can be stored in JSON columns, and is validated.
- Any word can be an alias after AS. ORDER BY in a query with window functions
  accepts output columns, and `SELECT *, <window function>` returns all columns.

Server and tools
- pgwire: a panic ends only its own connection; a dropped connection rolls back
  its transaction; `max_connections`, the timeouts and `server.host` are applied;
  the startup packet's database is selected if it exists.
- REPL: `\di` lists indexes; `\dt`, `\d` and `\status` show the current database.
- TUI: opening the help no longer crashes; `?` can be typed; `q` quits from Home;
  the browser shows the current database; screens fit the window.

Data loss and wrong results
- **Rows with a DATE value could not be read back and were silently missing from
  results.** The rows are readable again, but the dates were never stored: they
  show as NULL and have to be entered again.
- **Text left over after a statement was ignored**, so `DELETE FROM t WHER id = 1`
  deleted every row. It is a syntax error now.
- Directories written before transactions were logged opened with their rows
  hidden; rows then reappeared as unrelated statements used up the same
  transaction IDs. All of them are visible from the first start.
- `''` in a string is a quote and `\` an ordinary character, as clients that
  escape values expect. The old rules allowed SQL injection.
- GROUP BY with ORDER BY, LIMIT, DISTINCT or HAVING; views with WHERE, ORDER BY,
  LIMIT or aggregates; joins of several tables or with aggregates; NOT with NULL;
  and grouping by values that contain `|` returned wrong results.
- An explicit NULL is stored as NULL, not as the column's default.
- UNIQUE holds between concurrent transactions, and `ADD CONSTRAINT UNIQUE (a, b)`
  applies to the pair. VACUUM removes rows whose INSERT was rolled back.
- A CHECK constraint that could not be saved correctly broke every later insert.
- After a failed write to the log nothing more is written, so that the log is not
  damaged further. Restart to recover.

Security
- **Anyone who could connect to the port could end the whole server**, without a
  password, by asking for encryption again and again.
- **`MERGE` let users find out what is in tables that they may not read.** It needs
  `SELECT` on its target now. So do `UPDATE`, `DELETE` and `ON CONFLICT DO UPDATE` if they
  use columns of the table, for instance in `WHERE`, as in PostgreSQL: some users may need
  another `GRANT`.
- SMALLINT columns refuse numbers that do not fit. Columns made before this still take
  any INT; change them with `ALTER TABLE ... ALTER COLUMN ... TYPE SMALLINT`.

### Added: use with PostgreSQL drivers, ORMs and tools

- psycopg, psycopg2, asyncpg, pg8000, node-postgres, pgx, lib/pq and JDBC work, and with
  them SQLAlchemy, Alembic, Django, pandas, Sequelize, TypeORM, Knex and GORM. psql's `\d`
  commands too. `scripts/client_test` tests this.
- The wire protocol reports the types of results and parameters, the state of the
  transaction and SQLSTATE codes, supports binary values, and runs the statements of one
  message in one transaction.
- `COPY ... FROM STDIN` and `TO STDOUT` as text, CSV and binary.
- What `pg_dump` writes for a PostgreSQL database can be loaded.
- `pg_dump` and `pg_restore` work with VeridicalDB. For this there are also cursors
  (`DECLARE`, `FETCH`, `CLOSE`), `LOCK TABLE ... IN ACCESS SHARE MODE`, `ALTER ... OWNER TO`,
  `ALTER TABLE IF EXISTS`, exported snapshots, and more system tables.
- `DROP INDEX` drops full-text indexes, which could not be dropped at all.
- Escapes with a number in strings, as in `E'\u00e9'`.
- `TRIM(TRAILING ... FROM ...)`, `json_build_object`, and `WITH ORDINALITY` for every function.
- NUMERIC (exact), SMALLINT, UUID, BYTEA, JSONB and TIMESTAMPTZ columns.
- Sequences: CREATE, ALTER and DROP SEQUENCE, nextval, currval, lastval and setval.
- READ COMMITTED, now the default; REPEATABLE READ, READ ONLY transactions, savepoints,
  `FOR UPDATE` with NOWAIT and SKIP LOCKED, and `lock_timeout`.
- RETURNING, WITH in front of changes, multi-column and named constraints, ON UPDATE,
  ALTER COLUMN TYPE, JOIN USING, NATURAL JOIN, and joins in parentheses.
- PL/pgSQL: functions, procedures and triggers that read and change tables, row- and
  statement-level triggers.
- Views are stored.
- GRANT and REVOKE take several privileges, tables and users, and ALL TABLES IN SCHEMA; the
  owner of a table may grant too. `CREATE ROLE app LOGIN PASSWORD '...'` works.
- `pgwire.tls.required` refuses clients without TLS.
- `veridicaldb --serve --init` creates the database if there is none; a systemd unit; a
  Docker image that does not run as root; packages for six platforms.

### Fixed: use with PostgreSQL drivers, ORMs and tools

- **REVOKE did not take away a privilege that was granted in another way**: REVOKE ALL left
  a granted SELECT, and REVOKE SELECT did nothing after GRANT ALL. Check who can read what
  after upgrading. Privileges, tables and users that do not exist were accepted.
- **If `users.json` was damaged, the server started without authentication.** It does not
  start now, nor with damaged indexes, triggers or functions.
- **`client_auth: require` could be avoided by connecting without TLS.**
- Log records that were written while a checkpoint truncated the log could be lost.
- Timestamps outside the years 1678 to 2262 were stored as other ones.
- A veridicaldb.yaml in the current directory was ignored without `--config`.

### Changed: check these when upgrading

- Changed pages are written at checkpoints instead of at once, and commits of several
  connections share one sync of the log: both are much faster. What was committed is on
  disk as before.
- A session starts in the database `default`; before, a new shell had none.
- A new data directory is only accessible to its owner.
- The default isolation level is READ COMMITTED; it was REPEATABLE READ.
- `init` never overwrites a configuration file.

### Added (2026-12 review)

- FLOAT columns (also REAL and DOUBLE PRECISION), and indexes on FLOAT, DATE and
  TIMESTAMP. Columnar tables store FLOAT, DATE, TIMESTAMP and JSON.
- COUNT(DISTINCT x), expressions over aggregates, scalar subqueries in the select
  list, and several statements in one pgwire message.
- `buffer_pool_mb`, `wal_buffer_kb` and `checkpoint_sec` are applied.
- `/metrics` and the Monitoring screen count queries, transactions and rows.

### Changed (check these when upgrading)

- **The server listens on 127.0.0.1 unless `server.host` says otherwise**; it used
  to ignore the setting and listen on all interfaces. The Docker image sets
  `VERIDICAL_SERVER_HOST=0.0.0.0`.
- The first checkpoint converts `wal.log` to a new format that older versions
  cannot read. Back up the data directory before upgrading.
- Privileges are enforced on every table a statement touches, and DDL, VACUUM and
  ANALYZE need the owner or a superuser. Procedures and functions can only be
  created or dropped by a superuser.
- DROP DATABASE drops the database's tables. Tables from before databases were
  isolated stay visible in all of them. Some database names are reserved.
- DROP COLUMN is refused where another object depends on the column.
- AVG returns decimals. `SELECT a, COUNT(*) FROM t` without GROUP BY is an error.
  Timestamps are shown in UTC. A row that cannot be decoded is an error.
- SERIALIZABLE is refused instead of being ignored.
- A `--config` file that does not exist is an error.
- The buffer pool uses the configured size, 128 MB by default.

### Fixed (pgwire never authenticated anyone; GRANT/REVOKE were never enforced — critical)

- A follow-up codebase audit found that `pkg/pgwire/server.go`'s startup
  handshake sent `AuthenticationOK` to **every** connecting client
  unconditionally — no password was ever checked. `Session.Authenticate` had
  zero production callers, so `Session.currentUser` was always empty, which
  silently skipped the already-written superuser checks guarding
  `CREATE USER`/`DROP USER`/`ALTER USER`/`GRANT`/`REVOKE` (they're gated on
  `currentUser != ""`). Separately, `auth.HasPrivilege`/`CheckAccess` had zero
  callers anywhere in the SQL executor, so even a correctly-`GRANT`ed,
  authenticated user had no enforcement on ordinary
  `SELECT`/`INSERT`/`UPDATE`/`DELETE`. A database that appeared to have full
  auth/RBAC in fact enforced none of it on any network entry point.
- Fixed: `Conn.processStartup` (`pkg/pgwire/server.go`) now performs a real
  PostgreSQL cleartext-password handshake
  (`AuthenticationCleartextPassword` → client `PasswordMessage` →
  `Session.Authenticate`) whenever the session has a user catalog attached,
  rejecting with `FATAL 28P01` and closing the connection on failure.
  `Session.Execute` (`pkg/sql/exec/session.go`) gained a `checkPrivilege`
  helper, now called for `SELECT`/`INSERT`/`UPDATE`/`DELETE`/`TRUNCATE`
  against the statement's named table whenever an authenticated,
  non-superuser identity is attached.
- Verified against the real `--serve` binary via `psql`: wrong password
  rejected with `FATAL`; correct password connects; a freshly created
  non-superuser is denied `SELECT`/`INSERT` on a table with no grants;
  `GRANT SELECT` immediately allows `SELECT` while `INSERT` stays denied;
  `REVOKE` immediately re-denies. Added `pkg/sql/exec/privilege_test.go` as a
  regression test. `pkg/pgwire/feature_matrix_test.go` (which uses a real
  `engine.DB`-backed session) now authenticates with a fixed
  `VERIDICALDB_DEFAULT_ADMIN_PASSWORD` to complete the real handshake.
- Deliberately unchanged: the local REPL and TUI never call
  `Authenticate`/`SetCurrentUser`, so they remain unauthenticated by design —
  local filesystem access to the data directory is already that entry
  point's real trust boundary, consistent with the TUI admin-screen decision
  above. Only the network-facing pgwire listener needed the fix.
- Not yet covered (see `DESIGN.md` Known Issue #10): privilege checks only
  look at a statement's primary table, not joined tables, views, or
  `UPDATE ... FROM` / `DELETE ... USING` secondary tables; DDL
  (`CREATE TABLE`/`ALTER TABLE`/`CREATE INDEX`) still has no privilege gate
  for authenticated non-superusers.

### Documented (follow-up audit: config knobs, WAL rotation, sharding, dead code)

- A broader sweep alongside the auth fix found several more "parsed/claimed
  but not actually wired up" gaps, documented (not yet fixed, except where
  noted) in `DESIGN.md` Known Issues #7–13 and `2026roadmap.md` items 21–25:
  `storage.buffer_pool_mb`/`wal_buffer_kb`/`checkpoint_sec` and
  `server.max_connections`/`read_timeout_sec`/`write_timeout_sec`/`host` are
  all parsed and validated but never applied; WAL segments never rotate or
  truncate (`wal.WAL.Truncate` is a documented no-op with zero callers); the
  sharding coordinator/client side is wired in but the server side
  (`pkg/shard.ShardNode`) is unreachable from any binary; background
  archive/checkpoint loops silently swallow all errors; backup retention and
  backup Prometheus metrics are CLI/code-only, never running automatically or
  reaching the live `/metrics` endpoint; and a handful of fully dead code
  paths (`backup.S3Archiver` with no config field to enable it,
  `vacuum.NewCatalogAdapter`, `SystemCatalog.GetIndexes()`'s always-nil stub,
  an unreachable `NULLS FIRST/LAST` parser branch) remain from prior work.
  `OPERATIONS.md` and `config.example.yaml` were annotated with the specific
  caveats so operators don't assume these knobs take effect.

### Added (TUI: real Users/Backup/History, durability fix)

- The TUI's Users, Backup, and Query History screens were previously
  **permanently empty in any real deployment**: all three read from a
  `TUIPersistence` JSON log hardcoded to path `"data"` (not the configured
  data directory), and nothing in production code ever called the
  corresponding writers (`LogUserAction`, `LogBackup`, `AddQueryToHistory`
  had zero callers outside their own file). They are now wired to real data:
  - **Users** (`internal/tui/screens/users_screen.go`): lists real users via
    a new `Session.Users() *auth.UserCatalog` / `tui.Session.Users()`
    accessor; create/delete/grant/revoke/toggle-superuser all run as real SQL
    (`CREATE USER`, `DROP USER`, `GRANT`, `REVOKE`, `ALTER USER ... SUPERUSER`)
    through the normal session round-trip, so privilege checks stay
    centralized in the SQL layer rather than duplicated in the TUI.
  - **Backup** (`internal/tui/screens/backup_screen.go`): lists/creates/
    deletes real backups via an injected `*backup.Manager`
    (`ListBackups`/`CreateBaseBackup`/`DeleteBackup`), sharing the engine's
    live WAL handle (new `engine.DB.WAL()`/`Checkpoint()` accessors) rather
    than opening a second one on the same files. Restore/PITR is
    deliberately **not** exposed here — `Manager.Restore` extracts into a
    separate target directory, so triggering it against a live session's own
    data directory would be confusing or unsafe; use `veridicaldb restore`
    (server stopped) per `OPERATIONS.md` instead.
  - **Query History** (`internal/tui/screens/query_history.go`): now records
    every query actually run through the TUI (`Model.recordQueryHistory` in
    `internal/tui/app.go`) using the session's real data directory
    (`Session.DataDir()`), instead of a hardcoded `"data"` that read a log
    nothing wrote to. Also fixed a latent bug in the write path itself:
    `TUIPersistence.AddQueryToHistory` only marked the record dirty — it
    never persisted — so the fix calls `.Save()` explicitly after each write.
  - `pkg/sql/exec.Session` gained `Users()` and `DataDir()`; `tui.New()` now
    takes an optional `*backup.Manager` second argument.
- **Durability fix**: the REPL (`internal/cli/repl.go`) and TUI
  (`cmd/veridicaldb`'s `runTUI`) were opening the engine **without**
  `Durable: true`, meaning the two primary interactive entry points had no
  WAL and no crash recovery, contradicting `Readme.md`'s WAL/crash-recovery
  claims. Both now pass `Durable: true`, matching the new `--serve` mode.
- Added panic recovery around the TUI's Bubble Tea program run
  (`cmd/veridicaldb`'s `runTUI`), so a bug in a screen's `Update`/`View`
  can't crash the process and leave the terminal stuck in alt-screen/raw
  mode.
- Fixed the TUI help overlay (`internal/tui/screens/help_overlay.go`)
  advertising an entire feature set that was never implemented — command
  mode (`:help`/`:set`/`:status`), a `~/.veridicaldb/keybindings.yaml`
  remapping file, vim-mode, Excel export, `Alt+1-4` screen jumps, undo/redo —
  with help text that now describes the keys the TUI actually handles.

### Added (SQL `VACUUM`)

- `VACUUM [FULL] [table]` is now a real SQL statement (`pkg/sql/ast.VacuumStmt`,
  `pkg/sql/parse.parseVacuum`, `pkg/sql/exec.executeVacuum`), not just the
  `veridicaldb vacuum run` CLI command. It runs against the session's live
  `MVCCTableManager` and `txn.Manager`, so dead-tuple visibility reflects
  actually in-flight transactions — unlike the CLI command, which opens a
  second, throwaway `TableManager`/`txn.Manager` pair against the same data
  directory. `pkg/observability.SystemCatalog` gained `AddMetricsProvider`
  as part of this work (see below) but vacuum metrics aren't wired into it
  yet, since `VACUUM` still runs synchronously per-statement rather than as
  a server-resident daemon.

### Added (observability / server convergence)

- `cmd/veridicaldb --serve` starts the pgwire network server together with
  an observability HTTP server (`/metrics`, `/health`, `/ready`, `/live`,
  `/debug/pprof/*`) on `server.observability_port` (default 8081). This
  converges the previously separate, diverged `cmd/server` binary — which
  had working pgwire/metrics/pprof but was never built by `make build` or
  the Dockerfile, and wasn't documented in `Readme.md` — into the one CLI
  binary everything else already uses. `cmd/server` and the now-dead
  `cli.RunInteractive` compatibility shim it alone called have been
  removed. `pkg/observability.SystemCatalog` gained `AddMetricsProvider` so
  additional Prometheus-text sources can be composed into `/metrics`
  alongside the existing shard-coordinator provider.
- Also fixed: the TUI's help overlay (`internal/tui/screens/help_overlay.go`)
  was advertising an entire command-mode/remappable-keybindings/export
  feature set (`:help`/`:set`/`:status`, `~/.veridicaldb/keybindings.yaml`,
  Excel export, Alt+1-4 screen jumps, undo/redo, etc.) that was never
  implemented. It now documents the keys the TUI actually handles.

### Changed (TUI polish)

- Reworked the Bubble Tea TUI shell. The redundant floating right-hand info
  panel is gone; screens now use the full terminal width. A new full-width top
  bar shows the brand, current screen, and database/connection/version in one
  place, and the bottom status bar is right-aligned and reports the last query's
  row count and elapsed time (`7 rows · 8.2ms`) instead of a dev-machine git
  branch. The SQL editor is a single full-width pane with a clear
  `▶ Run  Ctrl+Enter` affordance and a live footer (line count, history depth);
  the syntax preview is now a toggle (`Ctrl+P`) rather than an always-empty box.
  The results screen leads with a `N rows · P columns · page · time` summary and
  sizes table columns to their content. Icons were reduced to one restrained,
  single-width family (no emoji), and the muted-text / border colours in the
  dark themes were lifted for legibility.

### Changed (P5 — crash-safe metadata, TUI decoupling)

- Catalog / schema metadata is now written atomically. `catalog.json`,
  `databases.json`, each database's `meta.json`, `indexes.json`, the trigger and
  procedure catalogs, and columnar-segment metadata went from bare
  `os.WriteFile` to `storage.WriteFileAtomic` — temp file, fsync, rename, then a
  best-effort directory fsync. A crash mid-`CREATE`/`DROP`/`ALTER` can no longer
  leave a truncated catalog file that fails to parse on restart.
- The Bubble Tea TUI no longer imports the SQL engine. `internal/tui` depends on
  a small `tui.Session` interface it defines (`ExecuteSQL`, `Catalog`,
  `GetDatabaseManager`, `ShardMetricsProvider`); `*exec.Session` satisfies it and
  is injected by `cmd/veridicaldb`. `app.go` dropped its `pkg/sql/exec` import;
  the dependency is confined to one boundary file and TUI logic is now testable
  with a stub session. `exec`'s `metricsProvider` interface was exported as
  `exec.MetricsProvider` for the interface signature.

### Changed (P2 — one SQL executor)

- **Removed the pre-MVCC `pkg/sql/executor.go`.** `Session` over `MVCCExecutor`
  is now the only SQL engine. `executor.go` had been dead at runtime for a while
  but was the reference oracle for a set of tests exercising features the MVCC
  path implemented partially or not at all; those gaps (below) were closed first,
  every `pkg/sql` test moved to `Session`, and the dual-path parity harness
  collapsed to a single-path regression battery (`TestSessionSQLBattery`).
  Reusable pieces of the old executor were relocated into `exec_*.go` files
  (`exec_result.go`, `exec_values.go`, `exec_functions.go`, `exec_window.go`,
  `exec_grouping_sets.go`, `exec_cte.go`, `exec_combined.go`, …), which also sets
  up P4's `exec` package. Two `*Executor`-internals tests in `integration_test.go`
  were removed (redundant with the `Session` query-cache tests) / rewritten.
- CTE parity on the MVCC path. `SELECT` against a `WITH` CTE now supports
  aggregates / `GROUP BY` / `HAVING` / `ORDER BY` / `OFFSET` (previously WHERE +
  bare-column projection + LIMIT only — `SELECT SUM(x) FROM cte` errored with
  "unknown column in CTE"). A CTE — including a recursive CTE's growing partial
  result — is now visible to a `JOIN` (`… FROM t JOIN cte …`), which makes
  `WITH RECURSIVE` with a self-join in the recursive term work. The rich
  CTE-select logic moved to a shared `pkg/sql/exec_cte.go`; joined-projection
  column names are now unqualified so `UNION` and recursive terms line up.
- `MERGE` now matches the pre-MVCC executor. The MVCC path failed
  `WHEN MATCHED THEN UPDATE SET c = a + b` with "column expects INT, got BIGINT" —
  computed values weren't coerced to the target column type. Coercion added on
  every `MERGE` UPDATE/INSERT assignment, and `evalMergeExprMVCC` now handles
  scalar function calls.
- Window functions on the MVCC path gained frame support (`ROWS BETWEEN …`) and
  the full function set — `MIN` / `MAX` / `FIRST_VALUE` / `LAST_VALUE` /
  `NTH_VALUE` / `LAG` / `LEAD` / `NTILE` (previously only `ROW_NUMBER` / `RANK` /
  `DENSE_RANK` / `SUM` / `COUNT` / `AVG`, all frame-blind). `computeWindowFunction`
  and its frame helpers are now a shared `pkg/sql/exec_window.go`; both executors
  call it with a scalar-argument evaluator callback.
- `GROUP BY GROUPING SETS` / `CUBE` / `ROLLUP` and the `GROUPING()` function now
  work on the MVCC path (it previously emitted only a single grand-total row).
  The ~250-line multi-set aggregator moved to a shared `pkg/sql/exec_grouping_sets.go`
  (`computeGroupingSets`) that both executors call after their own scan + WHERE.
- `SELECT DISTINCT ON (cols)` now deduplicates on the MVCC path (it was accepted
  but silently deduplicated on all columns, i.e. behaved like plain `DISTINCT`).
  It keeps the first row of each distinct-key group in `ORDER BY` / scan order,
  via the relocated `deduplicateRowsOn`.
- **`UPDATE … FROM` and `DELETE … USING` now work on the MVCC path.** The
  PostgreSQL multi-table forms were silently ignored (the `FROM` / `USING` clause
  dropped, qualified columns like `orders.customer_id` unresolved). New
  `pkg/sql/exec_combined.go` holds a shared `combinedSchema` (moved out of
  `executor.go`), MVCC combined-row evaluators, and the two new execution paths.
  The write-back reuses the normal MVCC apply loop (extracted as
  `applyMVCCUpdates` / `applyMVCCDeletes`), so PK/UNIQUE/FK/VARCHAR checks,
  triggers, and index maintenance all still run — verified by a parity case that
  an FK-violating `UPDATE … FROM` is rejected.
- **LATERAL-join correlation fixed on the MVCC path.** A `CROSS`/`LEFT JOIN
  LATERAL (…)` subquery was re-using the *first* left row's result for every
  row — `substituteExpressionValuesMVCC` also replaced the subquery's own
  unqualified columns (e.g. the inner `dept_id` in `WHERE dept_id = d.dept_id`)
  with outer values, collapsing the correlation. It now uses the inner-schema-aware
  `substituteExpressionValuesCorrelated`, and `evalJoinConditionMVCC` accepts a
  bare boolean literal (`… ON TRUE`). `TestLateralJoin` / `TestLateralJoinWithLeftJoin`
  now assert the correlated values, not just the row count.
- `information_schema` now works on the shipping MVCC/`Session` path (previously
  it existed only on the dead pre-MVCC executor and was reachable only via
  hand-built AST). `SELECT … FROM information_schema.tables` and friends parse and
  execute as ordinary SQL — the parser now accepts a schema-qualified table name
  in `FROM`. The virtual-table set grew from 3 (`tables`, `columns`,
  `table_constraints`) to 7, adding `schemata`, `views`, `key_column_usage`, and
  `referential_constraints` for psql / ORM introspection. `information_schema.go`
  is now receiver-free free functions shared by both paths.
- Shared helpers that the shipping MVCC engine (`mvcc_executor.go` / `session.go`)
  depended on were moved out of the dead pre-MVCC `executor.go` into eight
  self-contained `pkg/sql/exec_*.go` files: `Result` / `ViewDef` (`exec_result.go`),
  the value kernel `compareValues` / `coerceValue` / `evalArithmetic` / `matchLikePattern`
  (`exec_values.go`), the ~660-line scalar-function library `evalFunction`
  (`exec_functions.go`), row helpers (`exec_rows.go`), `generateCreateTableDDL`
  (`exec_ddl.go`), `exprToString` (`exec_strings.go`), `splitQualifiedName`
  (`exec_names.go`), and the aggregate-state structs (`exec_aggregate.go`). No
  behaviour change — this is the prerequisite step of P2, which brings the MVCC
  path to full parity and then deletes `executor.go` (~7.9k LOC). The `exec_*.go`
  names are chosen so P4 can later `git mv` them into an `exec` package.

### Changed (P4 — splitting `pkg/sql`)

- **`pkg/sql` is fully decomposed.** The last piece: the executor, `Session`,
  PL/pgSQL interpreter, constraint checks, query cache, `information_schema`, and
  every `exec_*.go` operator moved from the bare `pkg/sql` package into
  `pkg/sql/exec` (`git mv pkg/sql/*.go pkg/sql/exec/`). There is no longer a
  top-level `pkg/sql` package — `pkg/sql/` is a namespace directory holding
  `token`, `lex`, `ast`, `parse`, `planner`, and `exec`. External code uses
  `exec.Session` / `exec.NewSession` / `exec.Result` (was `sql.*`). `exec` and
  `session` were kept as one package: `MVCCExecutor` and `Session` reference each
  other (trigger bodies run through the session's `Execute`), and an interface
  seam for that 3-line cycle is not worth a package boundary.
- The SQL lexer moved out of the monolithic `pkg/sql` package. `pkg/sql/lexer.go`
  is now two leaf packages: `pkg/sql/token` (the `TokenType` enum, the keyword
  table, `LookupKeyword`, and the `Token` struct) and `pkg/sql/lex` (the `Lexer`).
  `pkg/sql` and `pkg/shard` reference them through `token.` / `lex.` qualifiers.
- The SQL abstract syntax tree moved to `pkg/sql/ast` (`pkg/sql/ast.go` →
  `pkg/sql/ast/ast.go`). Every AST node type, the `Statement` / `Expression` /
  `PLStatement` interfaces, and the partition / grouping-set / trigger / parameter
  enums now live there; the parser, planner, executors, session, `pkg/pgwire`, and
  `pkg/shard` reference them through `ast.` qualifiers.
- The recursive-descent parser moved to `pkg/sql/parse` (`pkg/sql/parser.go` →
  `pkg/sql/parse/parser.go`). `parseExpression` and `parsePLBlock` are now exported
  (`ParseExpression`, `ParsePLBlock`) because the executors call them. Callers use
  `parse.NewParser`.
- The cost-based planner moved to `pkg/sql/planner` (`pkg/sql/planner.go` +
  `planner_test.go` / `planner_cost_test.go` / `planner_bench_test.go` →
  `pkg/sql/planner/`). The index-key encoder `encodeValueForIndex` moved here too
  as `planner.EncodeValueForIndex` (it was in `session.go` but shared with the
  planner). Callers use `planner.NewPlanner`, `planner.ExecutionPlan`, etc. The
  package is named `planner`, not `plan`, because `plan` is a pervasive local
  variable name in the executors.
- No behavior change throughout — token values, lexer output, AST shape, parser
  output, plan selection, and execution results are all identical.

### Changed (P3 — config & logging consolidation)

- One config package. `internal/config` (which used viper) was merged into
  `pkg/config`; the **viper dependency was dropped**. `pkg/config.Config` is now
  the single schema for the server, CLI, and TUI, with `server`, `storage`,
  `logging`, `pgwire`, `backup`, and `sharding` sections, layered as
  defaults → file (YAML/JSON) → `VERIDICAL_*` environment overrides. Data-dir
  init/validation (`InitDataDir`, `ValidateDataDir`, `CreateDefaultConfig`) moved
  here too. `config.example.yaml` is the annotated reference.
- One logger. `internal/logger` (a zap wrapper) was removed; everything uses
  `pkg/log`, which gained `NewNop()` and a no-op `Sync()`. The **zap dependency
  was dropped**.
- **Behavior note:** the CLI's default client port is now 5432 (was 5433); the
  default log output is `stderr`. Set them explicitly in the config if you
  relied on the old values.

### Removed

- Vendored `tools/golangci-lint` (39 MB), the checked-in `server` binary,
  `nohup.out`, a stray `:memory:/` directory, the tracked `test_data/` fixtures,
  and five packages that were unreachable from either binary: `pkg/cli`,
  `pkg/display`, `pkg/net`, `pkg/partition`, `pkg/replication`. **`pkg/replication`
  was never wired into a running binary** despite earlier notes describing it as
  production-ready; treat replication as unshipped.

### Changed

- Single source of truth for the version string in `internal/build`, injected at
  link time by the `Makefile` and `scripts/release.sh` (previously the ldflags
  targeted a symbol nothing read).
- `.golangci.yml` migrated to the v2 schema (`run.skip-dirs` was a no-op under
  `version: "2"`).

### Added

- `pkg/engine` — `Open(Config)` assembles the WAL/txn/catalog/session object
  graph once, `DB.NewSession()` returns a session with every optional capability
  wired in, and `DB.Close()` owns the checkpointer/WAL lifecycle. The five call
  sites that each hand-assembled the graph (`cmd/server`, `cmd/veridicaldb`'s TUI
  path, `internal/cli` twice, `pkg/shard`) now go through it.
- `pgwire.ServerConfig.NewSession` — a session factory; the server uses it
  instead of building a bare `sql.NewSession`.
- `TestWireProtocolFeatureMatrix` in `pkg/pgwire` — exercises the SQL feature
  surface over a real socket.

### Fixed

- The PostgreSQL wire protocol now has secondary indexes, full-text search,
  triggers, stored procedures, and multi-database support — previously these
  worked only in the REPL/TUI because pgwire built an unwired session
  (plan phase P1). Note: a wire client must now `CREATE DATABASE` / `USE`
  before DDL, matching the REPL.
- Committed transactions now survive a restart in durable mode. `Session`
  committed and aborted through the raw `txn.Manager`, so no COMMIT/ABORT
  records reached the WAL and crash recovery undid every transaction as a
  "loser". Commits and aborts now route through `wal.TxnLogger` (via new
  `MVCCTableManager.CommitTxn` / `AbortTxn`), which fsyncs a COMMIT record
  before returning. Read-only transactions still skip the WAL entirely, so
  `SELECT` stays off the fsync path.

- Constraint enforcement on the shipping (MVCC / `Session`) path, which
  previously accepted violations the pre-MVCC executor rejected (plan phase
  P2.1):
  - duplicate **PRIMARY KEY** / **UNIQUE** values, on `INSERT` and `UPDATE`
  - **FOREIGN KEY** referential integrity, on `INSERT`/`UPDATE`, plus RESTRICT
    on `DELETE` of a referenced row
  - **VARCHAR(n)** length
  - `INSERT ... ON CONFLICT DO NOTHING` / `DO UPDATE` — previously ignored, so a
    conflicting insert silently created a duplicate-key row
  - `CREATE TABLE` / `ALTER TABLE ADD COLUMN` now record a column's `UNIQUE` flag
    and `VARCHAR` length (the MVCC catalog path had been dropping both)
  - `ALTER TABLE ... ADD CONSTRAINT ... UNIQUE`, and `TEXT` → `DATE` / `TIMESTAMP`
    coercion on insert, are now handled on the MVCC path
- More MVCC-path insert fixes (plan phase P2.6):
  - column **DEFAULT** values are now applied before the NOT NULL check
  - **AUTO_INCREMENT** columns are now filled (they were left NULL, so an
    `AUTO_INCREMENT` primary key rejected every insert)
  - `INSERT ... ON CONFLICT DO UPDATE` now reports `RowsAffected: 1`
  - `AVG()` of an integer column now returns a float; the pre-MVCC executor did
    integer division (`AVG(80,90,101)` returned `90`, not `90.33`)

### Removed

- The unreachable `sql.NewExecutor` fallback path in the REPL (`internal/cli`).

### Internal

- `sqlExec` test interface + `TestExecutorSessionParity` — the P2 consolidation
  harness that runs the same SQL against both executors. `foreign_key_test.go`
  and `date_varchar_unique_test.go` now run against `Session`.

## v2.0.0 - 2026-02-01

Halcyon — A major release with a production-ready TUI foundation, Backup & PITR completion, MVCC improvements, preliminary driver support for Python and Java and several polish and maintenance updates.

### Highlights

- TUI: new `--tui` entry point, theme engine with 8 themes, styled sidebar and refined palettes, main layout composition, and Bubble Tea foundation.
- TUI components: interactive table sorting, smart pagination, detail view, and home dashboard with real-time metrics.
- Backup & PITR: basebackup, WAL archiver, restore CLI, and related documentation.
- MVCC: auto vacuum support.
- Refactor: extracted display for formatting and reuse across CLI/TUI.
- Preliminary support for Java and Python.

### Files

- See `build/release/` after running `./scripts/release.sh v2.0.0` for release artifacts and `SHA256SUMS`.

## v1.0.0 - 2025-12-16

Initial stable release (v1.0.0).

### Highlights

- Production-ready replication: Primary/Replica streaming WAL, failover and promotion support.
- Comprehensive MVCC and SQL features with a full test-suite.
- Linter cleanups and improved code quality (fixed numerous gopls/staticcheck warnings).
- Packaging support: cross-platform release script (Linux/Windows/macOS) producing archives and checksums.

### Files

- See `build/release/` after running `./scripts/release.sh v1.0.0` for release artifacts and `SHA256SUMS`.

