# VeridicalDB — 2026 Roadmap

This roadmap captures high-value items to bring VeridicalDB closer to PostgreSQL-like feature parity and production readiness. Items are ranked by priority and annotated with difficulty, short rationale, suggested start points in the codebase, and acceptance criteria.

---

## How to read this document

- Priority: High / Medium / Low (higher means do sooner)
- Difficulty: Small / Medium / Large (rough implementation effort)
- Start points: suggested files or packages to begin work

---

## Ranked roadmap (top-level overview) ✅

| Rank | Feature | Priority | Difficulty | Suggested start points | Status |
|------|---------|----------|------------|-------------------------|--------|
| 1 | Strong authentication (bcrypt/Argon2) + remove default admin (`admin/admin`) | High | Small | `pkg/auth/auth.go`, `pkg/cli/repl.go` | ✅ Completed — password hashing + a random generated default-admin password since the original pass; network-level *enforcement* (pgwire actually checking the password, GRANT/REVOKE actually gating DML) was a separate, critical gap closed in item 20 below |
| 2 | CI + tests + lint + coverage automation | High | Small | Add `.github/workflows/*` to run `go test`, `go vet`, `golangci-lint` | ✅ Completed |
| 3 | TLS support for `pgwire` (client TLS) | High | Medium | `pkg/pgwire/server.go`, `pkg/pgwire/protocol.go` | ✅ Completed |
| 4 | Backup & PITR (logical basebackup + WAL retention & restore docs) | High | Large | `pkg/wal/*`, `cmd/veridicaldb` | ✅ Completed |
| 5 | pgwire extended protocol completion (parameter substitution, CancelRequest, portal row-limits) | High | Medium | `pkg/pgwire/server.go` | ✅ Completed |
| 6 | Autovacuum / MVCC GC & compaction | High | Medium | `pkg/txn`, `pkg/catalog/mvcc_table_manager.go` | ✅ Completed — background daemon, CLI (`veridicaldb vacuum run`), and SQL `VACUUM [FULL] [table]` all work |
| 7 | Observability: Prometheus metrics + EXPLAIN ANALYZE + pprof | Medium | Small | `pkg/observability/*`, add metrics in hot paths (`pkg/sql`, `pkg/wal`) | ✅ Completed — see item 7 detail below (vacuum/backup metrics composition is a small follow-up) |
| 8 | Query optimizer improvements: stats, ANALYZE, histograms | Medium | Large | `pkg/sql/planner.go`, statistics storage in `pkg/catalog` | ✅ Completed |
| 9 | Logical replication (pub/sub, logical decoding) | Medium | Large | `pkg/replication`, `pkg/wal` | ❌ Not started |
| 10 | Advanced index types: GIN (for JSON/FTS), GiST | Medium | Large | `pkg/btree` (new packages) and `pkg/fts` | ❌ Not started |
| 11 | Materialized views + refresh support | Medium | Medium | `pkg/sql` (planner/executor), `pkg/catalog` | ❌ Not started |
| 12 | Extension system (pluggable modules/FDW) | Low | Large | `pkg/extensions` (new) | ❌ Not started |
| 13 | Prepared transactions (two-phase commit) | Low | Medium | `pkg/txn`, `pkg/wal` | ❌ Not started |
| 14 | Parallel query / vectorized execution | Low | Large | `pkg/sql` (executor) | ❌ Not started |
| 15 | Rich types (arrays, ranges, geo) & JSON enhancements | Low | Medium | `pkg/sql/ast.go`, `pkg/catalog/types.go` | 🟡 Partial — JSON path/arrow operators (`->`, `->>`, `#>`) are implemented; arrays/ranges/geo types are not |
| 16 | Physical replication & partitioning rebuild | — | Large | `pkg/wal` (streaming), `pkg/catalog` | ⚠️ Previously implemented, then **removed as unreachable dead code** (never wired into a binary) during the P2 structural cleanup — see `CHANGELOG.md`'s "Unreleased" entry. Not currently planned; do not rebuild without a concrete consumer that keeps it wired in. |
| 20 | pgwire never actually authenticated anyone; GRANT/REVOKE were never enforced | Critical | Medium | `pkg/pgwire/server.go`, `pkg/sql/exec/session.go`, `pkg/auth/auth.go` | ✅ Completed — see detail below |
| 21 | WAL segments never rotate or truncate | Medium | Medium | `pkg/wal/wal.go`, `pkg/wal/checkpoint.go` | ✅ Completed — truncated at checkpoints |
| 22 | Sharding server side (`pkg/shard.ShardNode`) is unreachable | Medium | Small | `pkg/shard/node.go`, `cmd/veridicaldb/main.go` | ❌ Not started — coordinator/client side is wired into `--serve`/`--tui`; nothing starts the listener side, so `sharding.enabled: true` can never connect |
| 23 | Dead `storage`/`server` config knobs (buffer pool size, WAL buffer size, checkpoint interval, max connections, read/write timeouts, bind host) | Medium | Medium | `pkg/config/config.go`, `pkg/storage/storage.go`, `pkg/wal/checkpoint.go`, `pkg/pgwire/server.go`, `cmd/veridicaldb/main.go` | ✅ Completed — all applied |
| 24 | Background archive/checkpoint loops swallow errors; automated backup retention + backup Prometheus metrics are unwired | Medium | Small | `pkg/backup/archiver.go`, `pkg/wal/checkpoint.go`, `pkg/backup/retention.go`, `pkg/backup/metrics.go` | ❌ Not started — see `DESIGN.md` Known Issues #11–12 |
| 25 | Misc. dead code: unreachable `S3Archiver` (no config fields), unused `vacuum.NewCatalogAdapter`, `SystemCatalog.GetIndexes()` always-nil stub, unreachable `NULLS FIRST/LAST` parser branch | Low | Small | `pkg/backup/s3.go`, `pkg/vacuum/adapter.go`, `pkg/observability/system_catalog.go`, `pkg/sql/parse/parser.go` | ❌ Not started — see `DESIGN.md` Known Issue #13; harmless but should either be wired up or removed |

---

## Top 6 items — details, acceptance criteria & first steps 🔧

### 1) Strong authentication & remove default admin (Rank 1 — High / Small) ✅ (Completed)

- Why: SHA-256 with salt is insufficient for password storage; having `admin/admin` on init is insecure.
- Status: **Completed** — passwords are now stored using bcrypt; legacy SHA-256 passwords are migrated on successful authentication. Initial admin user is created with a secure random password (printed once on init) or can be set via `VERIDICALDB_DEFAULT_ADMIN_PASSWORD` env var.
- Acceptance criteria (met):
  - Passwords stored using bcrypt with tests and migration path for existing `users.json` (see `pkg/auth/auth_test.go`).
  - On first `init`, a secure admin password is generated and printed if not provided via env var.
  - Tests updated to reflect new behavior.
- Next steps:
  - Optionally add interactive prompt flag for `init` to allow setting admin password during initialization.
- First steps taken:
  - Replaced legacy hashing with bcrypt, implemented migration logic for legacy SHA-256 + salt hashes.
  - Added secure default admin generation and updated documentation.
- Suggested files: `pkg/auth/auth.go`, tests in `pkg/auth/auth_test.go`, `pkg/cli/repl.go`.

### 2) CI pipeline (Rank 2 — High / Small) ✅

- Why: Ensure regressions are caught early and provide badge/status for contributors.
- Acceptance criteria:
  - GitHub Actions workflow that runs `go test ./... -coverprofile`, `go vet`, `golangci-lint` with configured linters.
  - Coverage artifact uploaded and displayed/recorded.
- First steps:
  - Add `.github/workflows/ci.yml` with matrix Go versions (1.21–1.23), cache `GOMODCACHE`.

### 3) TLS for `pgwire` (Rank 3 — High / Medium) ✅ (Completed)

- Why: Required for secure client connections in production.
- Status: **Completed** — server-side TLS for `pgwire` implemented with optional mTLS support, tests and docs added.
- Acceptance criteria (met):
  - `pgwire` server accepts TLS connections when configured (cert and key paths in config).
  - Optional client certificate authentication (mTLS) is supported and validated against a CA when configured.
  - Unit and integration tests include end-to-end TLS connect (self-signed cert), SSLRequest behavior, and mTLS negative/positive cases.
  - Documentation updated with examples (psql usage, certificate generation) and `config.example.yaml` and `veridicaldb.yaml` updated.
- First steps taken / Implementation notes:
  - Added TLS config options to `veridicaldb.yaml` and `pkg/config` (`PgWire.TLS`), including `enabled`, `cert_file`, `key_file`, `ca_file`, `client_auth`, and TLS version settings.
  - Implemented TLS handling in `pkg/pgwire/server.go`: responds to `SSLRequest` with `S`/`N`, performs a per-connection TLS handshake, and wraps the connection for encrypted communication (preserving plaintext fallback).
  - Added unit tests for TLS config and integration tests in `pkg/pgwire` that exercise TLS handshake, query flow over TLS, and mTLS requirements.
  - Updated docs (`USAGE.md`, `Readme.md`) with TLS usage, psql examples, and security guidance.
- Next steps / follow-ups:
  - Add an automated e2e smoke test to CI (optional) that runs a short TLS client connect (psql or Go client) in the integration suite.
  - Consider certificate hot-reload and ACME/Let's Encrypt support in future iterations.

### 4) Backup & PITR (Rank 4 — High / Large) ✅ (Completed)

- Why: Operational safety — backups + point-in-time recovery are essential.
- Status: **Completed** — core features implemented, tested, and documented:
  - `veridicaldb backup --basebackup` produces consistent snapshot with LSN markers
  - WAL archiving via configurable `archive_command` and built-in S3 Archiver (AWS CLI-based)
  - `veridicaldb restore --pitr` supports PITR with automated WAL replay to target time/LSN
  - End-to-end tests covering backup → archive → PITR (4 E2E tests)
  - Prometheus-style metrics for backups/archiving and verification (exposition + tests)
  - Automated retention/pruning (daemon + `veridicaldb backup prune` CLI) and docs
  - CI: added `backup-e2e` job and unit tests for backup package
  - Operations docs updated (`OPERATIONS.md`) with S3 examples, pruning, metrics, and alerting recommendations
- Acceptance criteria (met):
  - `veridicaldb backup --basebackup` and `veridicaldb restore --pitr` work end-to-end
  - Tests include base backup, PITR to LSN/time, multiple archives restore, verification
  - Documentation and examples present in `OPERATIONS.md` and `USAGE.md`
- Remaining follow-ups (non-blocking):
  - S3 integration tests are skipped by default unless `AWS_TEST_BUCKET` and credentials are provided — consider enabling an integration runner with secrets for full S3 verification in CI if desired.
  - (Optional) Configure production alerting using the suggested Prometheus rules in `OPERATIONS.md` and add a short monitoring playbook.
  - (Optional) Add a minimal containerized e2e smoke job in CI for fast regression checks.
- Next steps: Close outstanding tickets referencing "Backup & PITR caveats" and mark this item as done in project tracking.
- Suggested files: `cmd/veridicaldb/*`, `pkg/wal/*`, `pkg/backup/*`

### 5) pgwire extended protocol completion (Rank 5 — High / Medium) ✅ (Completed)

- Why: Compatibility with `psql` and client drivers depends on correct extended flow.
- Status: **Completed** — real parameter substitution via `exec.SubstituteParams`, wired into `handleExecute` (`pkg/pgwire/server.go`); `CancelRequest` fully handled with pid/secret lookup (`cancelConnection`); portal row-limits implemented with `MsgPortalSuspended`.
- Acceptance criteria (met):
  - `Parse`/`Bind`/`Execute` properly bind parameters (`$1` etc.) to prepared statements and `Execute` respects portal row limits.
  - `CancelRequest` implementation cancels a running query and is tested.

### 6) Autovacuum & MVCC GC (Rank 6 — High / Medium) ✅ (Completed)

- Why: Without background vacuum/compaction, MVCC leads to table bloat and poor performance.
- Status: **Completed** — core vacuum functionality implemented:
  - `pkg/vacuum` package with `Manager`, `Worker`, `Config`, and `Metrics`
  - Background daemon that runs periodically and checks thresholds
  - Dead tuple detection using MVCC visibility rules (`isTupleDead`)
  - Page scanning and compaction to reclaim space
  - Cost-based throttling to avoid impacting foreground workloads
  - Prometheus-style metrics (runs, tuples removed, bytes reclaimed, errors)
  - Storage and catalog adapters for integration
  - CLI commands: `veridicaldb vacuum run [--table t] [--full]` and `veridicaldb vacuum status`
- Acceptance criteria (met):
  - Background daemon identifies dead tuples and reclaims space with tunable thresholds
  - Metrics track vacuum runs, reclaimed bytes, removed tuples, and errors
  - Unit tests cover visibility logic, config, metrics, start/stop, and dead tuple detection
- Files added:
  - `pkg/vacuum/vacuum.go` — Manager, Config, Metrics, TableStats, VacuumResult
  - `pkg/vacuum/worker.go` — Worker with page scanning and dead tuple detection
  - `pkg/vacuum/adapter.go` — StorageAdapter and CatalogAdapter for integration
  - `pkg/vacuum/vacuum_test.go` — Comprehensive unit tests (11 tests)
- Next steps / follow-ups:
  - ~~Wire vacuum into the running database session for SQL `VACUUM` command~~ **Done** — `VACUUM [FULL] [table]` now parses (`pkg/sql/ast.VacuumStmt`) and executes against the session's live `MVCCTableManager`/`txn.Manager` (`pkg/sql/exec.executeVacuum`), not a second throwaway instance like the CLI path uses.
  - Add integration tests that create bloat and verify space reclamation
  - Consider adding freeze/anti-wraparound logic for long-running systems

### 7) Observability: Prometheus metrics + EXPLAIN ANALYZE + pprof (Rank 7 — Medium / Small) ✅ (Completed — converged)

- Status: **Completed.** `cmd/veridicaldb --serve` now starts the pgwire server plus an observability HTTP server (`/metrics`, `/health`, `/ready`, `/live`, `/debug/pprof/*`) on `server.observability_port` (default 8081). This converges the formerly separate, diverged `cmd/server` binary (which had this working but wasn't built by `make build`/the Dockerfile and wasn't documented) into the one binary everything else uses — `cmd/server` has been deleted. `pkg/observability.SystemCatalog` gained `AddMetricsProvider` so additional Prometheus-text sources can compose into `/metrics` alongside the existing shard-coordinator provider.
- Remaining follow-up (small): `pkg/vacuum`/`pkg/backup` still generate their own Prometheus text but aren't wired into the live `/metrics` output — they run as one-off CLI commands (`veridicaldb vacuum run`, `veridicaldb backup ...`), not daemons resident in the `--serve` process, so there's no live instance to pull metrics from yet. `EXPLAIN ANALYZE` genuinely re-executes the query and reports real row counts, but still has no per-node timing or buffer stats.

### 8) Query optimizer improvements: stats, ANALYZE, histograms (Rank 8 — Medium / Large) ✅ (Completed)

- Status: **Completed** — real `StatsManager`/`Histogram` with buckets, frequencies, and distinct counts (`pkg/stats`); the planner wires it via `SetStatsManager`/`estimateCost` with a no-stats fallback (`pkg/sql/planner`); `ANALYZE` is parsed and executed for real, computing and storing per-table/column stats (`pkg/sql/exec`).

### 9–15) Logical replication, GIN/GiST, materialized views, extensions, 2PC, parallel query, rich types — ❌ Not started

- Confirmed via repo-wide search: none of these exist in `pkg/` or `internal/` beyond doc text. Arrays/ranges/geo types are the one partial exception under item 15 — JSON path/arrow operators (`->`, `->>`, `#>`) are fully implemented end-to-end, but no array/range/geo `DataType` exists in `pkg/catalog/types.go`.
- No change in priority ranking; listed here only to confirm the roadmap table's lack of a "✅" was accurate, not an oversight.

### 16) Physical replication & partitioning rebuild — ⚠️ previously shipped, then removed as dead code

- Both `pkg/replication` (primary-replica streaming WAL + failover) and `pkg/partition` (range/hash/list partitioning) were implemented and at one point documented as "✅ Complete" in `Readme.md`.
- During the P2 structural cleanup, both were deleted as **unreachable from either binary** — see `CHANGELOG.md`'s "Unreleased" entry, which explicitly says "treat replication as unshipped."
- Decision: **not currently planned.** Rebuilding without a concrete consumer (something in `cmd/veridicaldb` that actually depends on it) risks the same fate. If a real multi-node deployment need emerges, scope this as a fresh Large item with the consumer wired in from day one, not as a revival of the deleted code.

### 17) TUI: Users/Backup/History screens were permanently empty dead UI ✅ (Completed)

- Status: **Completed.** All three screens read from a `TUIPersistence` JSON log hardcoded to path `"data"` (not the real configured data directory), and the corresponding writers (`LogUserAction`, `LogBackup`, `AddQueryToHistory`) had zero callers in production code — meaning these screens showed permanent emptiness in any real deployment, not just "read-only."
- Fixed: Users and Backup now show live state (real user catalog, real on-disk backups) via injected `*auth.UserCatalog` / `*backup.Manager` instead of the dead persistence log; both support real mutating actions (create/delete/grant/revoke/toggle-superuser for Users; create/delete for Backup). Query History now records every query actually run via the TUI, using the session's real `DataDir()`. Also fixed: `TUIPersistence.AddQueryToHistory` never called `.Save()`, so even a correctly-pathed write would have been silently lost.
- See `CHANGELOG.md`'s "Unreleased" entry for full detail and file list.

### 18) `cmd/veridicaldb --tui` and the default REPL ran without WAL durability ✅ (Completed)

- Status: **Completed.** Both `internal/cli/repl.go` (`Initialize`) and `cmd/veridicaldb`'s `runTUI` called `engine.Open` without `Durable: true`, so the two most-used entry points had no WAL and no crash recovery — silently contradicting `Readme.md`'s WAL/crash-recovery claims. Both now set `Durable: true`, matching `--serve`.
- This was also a hard prerequisite for wiring a real backup manager into the TUI (item 17): `backup.Manager.CreateBaseBackup` dereferences `walMgr` unconditionally and would have panicked against a non-durable (nil-WAL) session.

### 19) `storage.wal_dir` is config-schema-only, not honored by the engine — ❌ Not started

- The setting is ignored everywhere: the engine and the backup/WAL commands all use `<data_dir>/wal.log`. They used to disagree, which broke backups; what remains is supporting a separate directory. See `DESIGN.md` Known Issue #6.

### 20) pgwire never authenticated anyone; GRANT/REVOKE were never enforced ✅ (Completed)

- Status: **Completed — the most serious finding of this audit.** `pkg/pgwire/server.go`'s `processStartup` sent `AuthenticationOK` to every connecting client unconditionally — no password check, ever. `Session.Authenticate` had zero production callers, so `Session.currentUser` was always empty, which meant the (already-written) superuser checks guarding `CREATE USER`/`DROP USER`/`ALTER USER`/`GRANT`/`REVOKE` were always skipped (they're gated on `currentUser != ""`). Separately, `auth.HasPrivilege`/`CheckAccess` had zero callers anywhere — even an authenticated, correctly-GRANTed user had no enforcement on ordinary `SELECT`/`INSERT`/`UPDATE`/`DELETE`.
- Fixed: `Conn.processStartup` now performs a real cleartext-password handshake (`AuthenticationCleartextPassword` → `PasswordMessage` → `Session.Authenticate`) whenever the session has a user catalog attached, closing the connection with `FATAL 28P01` on failure — exactly like a real PostgreSQL server. `Session.Execute` now calls a new `checkPrivilege` helper for `SELECT`/`INSERT`/`UPDATE`/`DELETE`/`TRUNCATE` against the statement's named table, enforcing `auth.UserCatalog.CheckAccess` for authenticated non-superusers.
- Verified end-to-end against the real `--serve` binary via `psql`: wrong password rejected with `FATAL`; correct password connects; a non-superuser denied `SELECT`/`INSERT` on a table with no grants; `GRANT SELECT` immediately allows `SELECT` but still denies `INSERT`; `REVOKE` immediately re-denies. Also added `pkg/sql/exec/privilege_test.go` as a regression test, and fixed `pkg/pgwire/feature_matrix_test.go` (which exercises a real `engine.DB`-backed session, so it now needs to actually authenticate) to use a fixed `VERIDICALDB_DEFAULT_ADMIN_PASSWORD` for the handshake.
- Deliberately unchanged: the local REPL and TUI never call `Authenticate`/`SetCurrentUser`, so `currentUser` stays empty there and `checkPrivilege`/the superuser checks are no-ops — this preserves the existing trust model (local filesystem access to the data directory is already the real privilege boundary for those two entry points), matching the decision already made for the TUI admin screens. Only the network-facing pgwire listener needed the fix.
- Still not covered (see `DESIGN.md` Known Issue #10): privilege checks only look at the statement's primary table, not joined tables, views, or `UPDATE ... FROM` / `DELETE ... USING` secondary tables; DDL (`CREATE TABLE`, `ALTER TABLE`, `CREATE INDEX`) still has no privilege gate at all for authenticated non-superusers.

---

## Implementation notes & rough estimates ⚖️

- Small: ~1–2 weeks of focused work + tests
- Medium: ~3–8 weeks, may require multiple PRs and design iterations
- Large: multi-month effort, often phased (MVP → improvements)

- Add labels: `security`, `high-priority`, `release-blocker`, `good-first-issue`.

---
