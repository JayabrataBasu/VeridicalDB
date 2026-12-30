# VeridicalDB

[![CI](https://github.com/JayabrataBasu/VeridicalDB/actions/workflows/ci.yml/badge.svg)](https://github.com/JayabrataBasu/VeridicalDB/actions/workflows/ci.yml)

> *Veridical: truthful, corresponding to facts*

A relational database written from scratch in Go. It is one executable without
dependencies, and it speaks the PostgreSQL wire protocol: `psql` and the usual
PostgreSQL drivers and ORMs connect to it.

- **Transactions**: MVCC, READ COMMITTED and REPEATABLE READ, savepoints, row locks,
  deadlock detection.
- **Durable**: a commit is on disk before it is confirmed. After a crash the
  write-ahead log is replayed. Online backups and point-in-time recovery.
- **SQL**: joins, subqueries, CTEs, window functions, `RETURNING`, upserts, `MERGE`,
  views, foreign keys, triggers, PL/pgSQL functions, JSON, full-text search.
- **Server or local**: a network server, a shell and a terminal UI in one program.

## Is it for you?

It is a young database with one author, and it has had no external audit. It is
tested by killing it under load and by running real drivers against it, but it has
nothing like the years of use behind PostgreSQL or SQLite.

It fits side projects, internal tools, learning and tests. **Do not make it the only
copy of data that you cannot afford to lose**: take [backups](OPERATIONS.md), as with
any database. There is no replication or failover, and it is not PostgreSQL: read
[what is missing](#what-is-missing) first.

## Start

Build it with Go 1.24 or later:

```bash
git clone https://github.com/JayabrataBasu/VeridicalDB.git
cd VeridicalDB
make build          # or: go build -o build/veridicaldb ./cmd/veridicaldb
```

[Release packages](https://github.com/JayabrataBasu/VeridicalDB/releases) for Linux,
macOS and Windows are explained in [USAGE.md](USAGE.md). Do not use v2.0.0 or older:
they have bugs that lose data.

Create a database and start the server:

```bash
./build/veridicaldb init       # creates ./data and ./veridicaldb.yaml
./build/veridicaldb --serve
```

`init` prints the password of the user `admin` once. Connect with it from another
terminal:

```bash
psql -h localhost -p 5432 -U admin -d default
```

Then give your application its own database and user:

```sql
CREATE DATABASE shop;
\c shop
CREATE TABLE items (id SERIAL PRIMARY KEY, name TEXT NOT NULL, price NUMERIC(10,2));
CREATE USER app WITH PASSWORD 'change-me';
GRANT SELECT, INSERT, UPDATE, DELETE ON items TO app;
```

Without `psql`, use the built-in shell (`./build/veridicaldb`) or terminal UI
(`./build/veridicaldb --tui`). They open the data directory themselves, so stop the
server first, and they do not ask for a password.

### Docker

There is no published image. Build it, then run it:

```bash
docker build -t veridicaldb .
docker run -d --name veridicaldb -p 127.0.0.1:5432:5432 -v veridicaldb:/data veridicaldb
docker logs veridicaldb        # shows the password of the user admin
```

To choose the password, add `-e VERIDICALDB_DEFAULT_ADMIN_PASSWORD=...` to the first
`docker run`. For a systemd service see [OPERATIONS.md](OPERATIONS.md).

## Connect from your language

Use the standard PostgreSQL driver.

**Python**, with [psycopg](https://www.psycopg.org/) (`pip install "psycopg[binary]"`):

```python
import psycopg

with psycopg.connect("host=localhost dbname=shop user=app password=change-me") as conn:
    conn.execute("INSERT INTO items (name, price) VALUES (%s, %s)", ("tea", "2.50"))
    for row in conn.execute("SELECT id, name, price FROM items"):
        print(row)
```

**Node.js**, with [pg](https://node-postgres.com/) (`npm install pg`):

```js
const { Client } = require('pg')

async function main() {
  const client = new Client('postgres://app:change-me@localhost:5432/shop')
  await client.connect()
  const { rows } = await client.query('SELECT * FROM items WHERE price < $1', [10])
  console.log(rows)
  await client.end()
}
main()
```

**Go**, with [pgx](https://github.com/jackc/pgx):

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/jackc/pgx/v5"
)

func main() {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, "postgres://app:change-me@localhost:5432/shop")
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close(ctx)
	var name string
	if err := conn.QueryRow(ctx, "SELECT name FROM items WHERE id = $1", 1).Scan(&name); err != nil {
		log.Fatal(err)
	}
	fmt.Println(name)
}
```

**Java**, with the [PostgreSQL JDBC driver](https://jdbc.postgresql.org/):
`jdbc:postgresql://localhost:5432/shop`.

These are tested with this version:

| Language | Drivers | ORMs and tools |
| --- | --- | --- |
| Python | psycopg 3, psycopg2, asyncpg, pg8000 | SQLAlchemy, Alembic, Django, pandas |
| Node.js | pg | Sequelize, TypeORM, Knex |
| Go | pgx, lib/pq | GORM |
| Java | PostgreSQL JDBC | |

`scripts/client_test/run.sh` repeats the tests for Python and Node.js. Other clients
may use a system table or a function that is missing; please report it.

## What works

**Types**: `SMALLINT`, `INT`, `BIGINT`, `SERIAL`, `NUMERIC(p,s)` (exact), `FLOAT`,
`BOOLEAN`, `TEXT`, `VARCHAR(n)`, `DATE`, `TIMESTAMP`, `TIMESTAMPTZ`, `UUID`, `BYTEA`,
`JSON`, `JSONB`.

**Tables**: primary and foreign keys (`ON DELETE` and `ON UPDATE` with `CASCADE`,
`SET NULL`, `RESTRICT`), `UNIQUE`, `CHECK`, `NOT NULL`, `DEFAULT`, sequences, B-tree and
full-text indexes, `ALTER TABLE`, views. `CREATE TABLE ... USING COLUMN` stores a table by
columns, for analytical queries.

**Queries**: `INNER`, `LEFT`, `RIGHT`, `FULL` and `LATERAL` joins, subqueries, recursive
CTEs, `UNION`, `INTERSECT`, `EXCEPT`, `GROUPING SETS`, `CUBE`, `ROLLUP`, window
functions, `DISTINCT ON`, `FOR UPDATE [SKIP LOCKED | NOWAIT]`, `EXPLAIN [ANALYZE]`.

**Changes**: `INSERT`, `UPDATE ... FROM`, `DELETE ... USING`, `ON CONFLICT`, `MERGE`,
`RETURNING`, `TRUNCATE`, and `COPY ... FROM STDIN` and `TO STDOUT` as text, CSV or
binary (`\copy` in psql).

**Programs**: functions, procedures and triggers in PL/pgSQL.

**Administration**: users with passwords, `GRANT` and `REVOKE` on tables, TLS with
optional client certificates, backups, Prometheus metrics and health checks.

## What is missing

- **`pg_dump` and `pg_restore` do not work.** Use `veridicaldb backup` for backups and
  `COPY` to get data out. The other direction works: what `pg_dump` writes for a
  PostgreSQL database can be [loaded](OPERATIONS.md#loading-and-moving-data), if it only
  uses what is listed above.
- Replication, failover, partitioning, sharding, and more than one server process on a
  data directory.
- `SERIALIZABLE`.
- Array columns, `TIME`, `INTERVAL` columns, enums, user-defined types, extensions,
  materialized views, generated columns, and schemas other than `public`.
- `CREATE TABLE AS`, temporary tables, cursors, `COMMENT ON`, `NaN` and infinity, and
  indexes on expressions or part of a table.
- `CREATE TABLE` and other changes of the schema cannot be rolled back.
- `HAVING` without `GROUP BY`, `FULL JOIN ... USING`, `ON DELETE SET DEFAULT`, and
  window functions inside expressions or together with `GROUP BY`.
- PL/pgSQL: functions that return sets or records, `EXECUTE` in `FOR` loops,
  `SECURITY DEFINER`, trigger arguments.
- The session time zone is always UTC, and text sorts by bytes (the "C" collation).
- Passwords are sent as they are: use TLS on any network that you do not trust.
- Cancelling a query closes its connection.
- A page that was half written when the power failed is not detected.

What is missing gives an error, with three exceptions that are accepted without effect:
`DEFERRABLE` (constraints are always checked at once), `DESC` in an index, and
definitions of partitions.

## Configuration

`veridicaldb` reads `veridicaldb.yaml` in the current directory, or the file given with
`--config`. [config.example.yaml](config.example.yaml) explains every setting.
Environment variables override the file:

| Variable | Default |
| --- | --- |
| `VERIDICAL_SERVER_HOST` | `127.0.0.1`: only this machine can connect |
| `VERIDICAL_SERVER_PORT` | `5432` |
| `VERIDICAL_STORAGE_DATA_DIR` | `./data` |
| `VERIDICAL_LOG_LEVEL` | `info` |

Check the spelling of settings in the file: unknown ones are ignored.

## Documentation

- [USAGE.md](USAGE.md): installing a release package on Linux, macOS and Windows
- [OPERATIONS.md](OPERATIONS.md): service, users, TLS, backups, recovery, monitoring
- [CHANGELOG.md](CHANGELOG.md): what changed; read it before upgrading
- [DESIGN.md](DESIGN.md): how it works inside, and known limits
- [TUI_GUIDE.md](TUI_GUIDE.md): the terminal UI
- [2026roadmap.md](2026roadmap.md): plans

## Development

```bash
make test                        # unit tests
./scripts/smoke_test.sh          # SQL through the shell
make test-clients                # Python and Node.js drivers and ORMs
```

See [CONTRIBUTING.md](CONTRIBUTING.md). Contributions need a signed Contributor License
Agreement, see [CLA.md](CLA.md): by submitting a pull request you agree to it (please
include "I agree to the CLA" in its description).

## License

All Rights Reserved - see the [LICENSE](LICENSE) file for details.
