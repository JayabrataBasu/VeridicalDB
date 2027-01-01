**Everyone who uses v2.0.0 or older should upgrade: those versions lose data.** This release fixes that, makes VeridicalDB work with common PostgreSQL drivers, ORMs and tools, and is the first under an open source licence, Apache-2.0.

## Highlights

- **Your data stays.** Recovery after a crash, rollback and `VACUUM` no longer lose rows or bring deleted ones back. Backups and point-in-time recovery work, also while the server runs.
- **Your tools work.** psycopg, asyncpg, node-postgres, pgx and JDBC connect, and with them SQLAlchemy, Django, Sequelize, TypeORM, GORM and others. So do `psql`, `pg_dump` and `pg_restore`.
- **Much more SQL.** Exact `NUMERIC`, `UUID`, `BYTEA`, `JSONB` and `TIMESTAMPTZ`, sequences, savepoints, `READ COMMITTED`, `RETURNING`, `COPY`, cursors, and functions, procedures and triggers in PL/pgSQL.
- **Correct results.** `GROUP BY`, views, joins, `DISTINCT` and `NOT` with `NULL` returned wrong rows in some queries. Text left over after a statement is an error now: `DELETE FROM t WHER id = 1` used to delete every row.
- **Packages** for Linux, macOS and Windows, on Intel/AMD and ARM.

## Security

- Anyone who could reach the port could stop the server, without a password.
- `MERGE`, `UPDATE`, `DELETE` and upserts could reveal what is in tables that the user may not read.
- `REVOKE` left some privileges in place. Check who can read what after upgrading.
- A damaged `users.json` made the server start without authentication.
- String literals follow the SQL standard, which closes an SQL injection.

## Before you upgrade

1. **Back up the data directory.** The first checkpoint changes the format of `wal.log`, and older versions cannot read it afterwards.
2. **Check `DATE` columns.** Older versions never stored the dates. The rows are back, but these values are `NULL` and have to be entered again.
3. The server only listens on `127.0.0.1` unless `server.host` says otherwise.
4. The default isolation level is `READ COMMITTED`; it was `REPEATABLE READ`.
5. Some users may need `GRANT SELECT` for an `UPDATE`, `DELETE`, `MERGE` or upsert that uses columns of the table.

## Known limits

There is no replication or failover, and there has been no external security audit. The README lists [what is missing](https://github.com/JayabrataBasu/VeridicalDB/blob/v3.0.0/Readme.md#what-is-missing).

[USAGE.md](https://github.com/JayabrataBasu/VeridicalDB/blob/v3.0.0/USAGE.md) explains how to install a package, and [CHANGELOG.md](https://github.com/JayabrataBasu/VeridicalDB/blob/v3.0.0/CHANGELOG.md) lists every change.
