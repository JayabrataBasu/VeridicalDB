# VeridicalDB

[![CI](https://github.com/JayabrataBasu/VeridicalDB/actions/workflows/ci.yml/badge.svg)](https://github.com/JayabrataBasu/VeridicalDB/actions/workflows/ci.yml)

> *Veridical: truthful, corresponding to facts*

A modern, embeddable database engine built from scratch in Go.

VeridicalDB supports both row-based (heap) and columnar storage, MVCC transactions, SQL queries, and is designed for both embedded and client-server use cases.

## Current Status

VeridicalDB has evolved significantly beyond the initial roadmap and supports a comprehensive set of SQL features and storage engines (see below for what's implemented vs. planned). It has not had a formal production audit and two previously-shipped subsystems (replication, partitioning) were since removed as dead code — see the Roadmap table and `2026roadmap.md` for current, honest status.

## Features

### 🗄️ Storage Engines

- **Row-based Storage**: Traditional heap storage with page-based organization
- **Columnar Storage**: Efficient analytical queries with column-oriented data layout
- **Hybrid Storage**: Automatic storage selection based on workload patterns

### 🔄 Transactions & Concurrency

- **MVCC (Multi-Version Concurrency Control)**: Non-blocking reads, snapshot isolation
- **ACID Compliance**: Atomicity, Consistency, Isolation, Durability
- **Lock Manager**: Row-level locking with deadlock detection
- **Transaction Isolation Levels**: every transaction reads from one snapshot (Repeatable Read); Serializable is not supported

### 📊 SQL Support

#### Data Definition Language (DDL) Commands

- `CREATE DATABASE`, `DROP DATABASE`
- `CREATE TABLE`, `ALTER TABLE`, `DROP TABLE`
- `CREATE INDEX`, `DROP INDEX`
- `CREATE VIEW`, `DROP VIEW`
- `CREATE USER`, `ALTER USER`, `DROP USER`
- `GRANT`, `REVOKE` permissions

#### Data Manipulation Language (DML) Commands

- `INSERT`, `UPDATE`, `DELETE`
- `UPSERT` (ON CONFLICT DO UPDATE)
- `MERGE` statements
- `TRUNCATE TABLE`

#### Data Query Language (DQL) Commands

- `SELECT` with complex expressions
- `WHERE`, `ORDER BY`, `LIMIT`, `OFFSET`
- `GROUP BY`, `HAVING`
- `DISTINCT`
- Subqueries (scalar, correlated, EXISTS)
- Common Table Expressions (CTEs) with `WITH` clause

#### Advanced SQL Features

- **JOINs**: `INNER JOIN`, `LEFT JOIN`, `RIGHT JOIN`, `FULL JOIN`
- **Set Operations**: `UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT`
- **Window Functions**: `ROW_NUMBER()`, `RANK()`, `DENSE_RANK()`, aggregate functions over windows
- **Prepared Statements**: `PREPARE`, `EXECUTE`, `DEALLOCATE`
- **Stored Procedures & Functions**: `CREATE PROCEDURE`, `CREATE FUNCTION`, `CALL`
- **Triggers**: `CREATE TRIGGER`, `DROP TRIGGER` with BEFORE/AFTER timing

### 📋 Data Types

- **Numeric**: `INT`, `BIGINT`, `FLOAT` (also `REAL`, `DOUBLE`); no exact `DECIMAL`
- **Text**: `TEXT`, `VARCHAR`
- **Boolean**: `BOOL`
- **Date/Time**: `TIMESTAMP`, `DATE`
- **JSON**: Native JSON support with operators
- **Arrays**: Array types (planned)

### 🔧 Functions & Operators

#### Aggregate Functions

- `COUNT()`, `SUM()`, `AVG()`, `MIN()`, `MAX()`
- Statistical functions (planned)

#### String Functions

- `UPPER()`, `LOWER()`, `LENGTH()`, `CONCAT()`
- `SUBSTRING()`, `TRIM()`, `REPLACE()`

#### Mathematical Functions

- `ABS()`, `ROUND()`, `FLOOR()`, `CEIL()`
- `SQRT()`, `POWER()`, `MOD()`; `LOG()` (planned)

#### Date/Time Functions

- `NOW()`, `CURRENT_TIMESTAMP`, `CURRENT_DATE`
- `EXTRACT()`, `DATE_ADD()`, `DATE_SUB()`
- `YEAR()`, `MONTH()`, `DAY()`, `HOUR()`, `MINUTE()`, `SECOND()`

#### Type Conversion

- `CAST(expression AS type)`
- Implicit type coercion

#### JSON Operators

- JSON column storage and querying
- `->`, `->>`, `#>`

### 🏗️ Indexing & Performance

- **B+ Tree Indexes**: Primary keys, unique constraints, secondary indexes
- **Full-Text Search (FTS)**: `CREATE FULLTEXT INDEX`, `@@` operator
- **Index Types**: B-Tree, Hash (planned), Bitmap (planned)
- **Query Optimizer**: Cost-based optimization with EXPLAIN plans
- **Statistics**: Automatic statistics collection for query planning

### 🔒 Security & Access Control

- **User Management**: Create, alter, drop users with password authentication
- **Role-Based Access Control**: GRANT/REVOKE permissions on tables, enforced on `SELECT`/`INSERT`/`UPDATE`/`DELETE`/`TRUNCATE` on every table a statement touches
- **Authentication**: pgwire performs a real password handshake against the user catalog for every connection (added after this was found unenforced in an internal audit — see `CHANGELOG.md`). The local REPL/TUI remain unauthenticated by design, same trust boundary as local filesystem access to the data directory.
- **TLS/SSL Encryption**: Secure client connections with TLS 1.2/1.3 support
- **Mutual TLS (mTLS)**: Optional client certificate authentication
- **Authorization**: Table-level only; column-level permissions are planned, not implemented

### 📈 Observability & Monitoring

- **System Catalog**: `information_schema` tables for metadata queries
- **Prometheus-format metrics**: `veridicaldb --serve` exposes `/metrics` on the observability port (8081 by default, `server.observability_port` in config), composed from `pkg/observability`'s own stats plus the shard coordinator's metrics when sharding is enabled. `pkg/vacuum`/`pkg/backup` generate Prometheus text too, but aren't wired into the live `/metrics` output yet — they're one-off CLI commands, not running daemons in the server process.
- **pprof**: integrated — `/debug/pprof/*` on the same observability port under `--serve`.
- **Health checks**: `/health`, `/ready`, `/live` on the observability port under `--serve`.
- **EXPLAIN ANALYZE**: re-executes the query and reports real row counts; no per-node timing/buffers yet.
- **Logging**: Structured logging with configurable levels
- **Health Checks**: Database connectivity and performance monitoring

### 🔄 Replication & High Availability

- **WAL (Write-Ahead Logging)**: Crash recovery and point-in-time recovery
- **Backup & Restore**: Physical basebackup + WAL-archive PITR (see `OPERATIONS.md`); logical backups with `pg_dump` compatibility (planned)
- **Primary-Replica Replication**: *Not shipped.* An earlier `pkg/replication` implementation was removed as dead code (never wired into a running binary) during the P2 structural cleanup — see `CHANGELOG.md`'s "Unreleased" entry. Treat replication/failover as unimplemented until a concrete rebuild is scoped.

### 🛠️ Developer Experience

- **Interactive CLI**: Rich command-line interface with auto-completion
- **SQL Shell**: Interactive SQL execution with history
- **Configuration**: YAML/JSON/TOML configuration files
- **Embedded Mode**: Library usage for Go applications
- **Client Libraries**: PostgreSQL wire protocol compatibility (`pgwire`)
- **Docker Support**: Containerized deployment

### 📚 Advanced Features

- **Partitioning**: *Not shipped.* An earlier `pkg/partition` implementation was removed as dead code during the P2 structural cleanup (see `CHANGELOG.md`) and is not currently planned.
- **Foreign Keys**: Referential integrity with CASCADE/RESTRICT actions
- **Check Constraints**: Column and table-level constraints
- **Sequences**: Auto-incrementing sequences
- **Views**: Virtual tables with updatable views (planned)
- **Materialized Views** (planned)
- **Extensions**: Pluggable extensions system (planned)

## Quick Start

### Prerequisites

- Go 1.21 or later
- Make (optional, but recommended)

### Build

```bash
# Clone the repository
git clone https://github.com/JayabrataBasu/VeridicalDB.git
cd VeridicalDB

# Download dependencies
go mod download

# Build
make build
# Or without make:
go build -o build/veridicaldb ./cmd/veridicaldb
```

### Initialize a Database

```bash
# Create a new database directory
./build/veridicaldb init ./data

# This creates:
#   ./data/           - Main data directory
#   ./data/wal/       - Write-ahead log
#   ./data/tables/    - Table storage
#   ./data/indexes/   - Index storage
#   ./veridicaldb.yaml - Configuration file

> **Security note:** On first initialization a default `admin` user is created with a secure, randomly-generated password. The generated password is printed once to stdout. To override the default, set the `VERIDICALDB_DEFAULT_ADMIN_PASSWORD` environment variable before running `init`.
```

### Run

```bash
# Start the interactive shell
./build/veridicaldb --config veridicaldb.yaml

# Or start the Terminal UI
./build/veridicaldb --tui --config veridicaldb.yaml

# Or start the PostgreSQL wire-protocol network server, with
# /metrics, /health, /ready, /live, and pprof on the observability
# port (8081 by default, server.observability_port in config)
./build/veridicaldb --serve --config veridicaldb.yaml
```

You'll see:

```cool
 __      __        _     _ _           _ ____  ____  
 \ \    / /       (_)   | (_)         | |  _ \|  _ \ 
  \ \  / /__ _ __  _  __| |_  ___ __ _| | | | | |_) |
   \ \/ / _ \ '__|| |/ _' | |/ __/ _' | | | | |  _ < 
    \  /  __/ |   | | (_| | | (_| (_| | | |_| | |_) |
     \/ \___|_|   |_|\__,_|_|\___\__,_|_|____/|____/ 

    Version 2.0.0 (Halcyon)
    Type HELP; or \? for available commands

veridicaldb> 
```

### Basic SQL Usage

```sql
-- Create a database and table
CREATE DATABASE myapp;
USE myapp;

CREATE TABLE users (
    id INT PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT,
    age INT,
    active BOOLEAN DEFAULT true
);

-- Insert data
INSERT INTO users (id, name, email, age) VALUES 
(1, 'Alice', 'alice@example.com', 30),
(2, 'Bob', 'bob@example.com', 25);

-- Query data
SELECT * FROM users WHERE active = true;
SELECT name, age FROM users ORDER BY age DESC LIMIT 5;

-- Advanced queries
SELECT 
    category, 
    COUNT(*) as count, 
    AVG(price) as avg_price 
FROM products 
GROUP BY category 
HAVING COUNT(*) > 5;

-- JOINs
SELECT u.name, o.product, o.quantity
FROM users u
INNER JOIN orders o ON u.id = o.user_id
WHERE o.status = 'completed';

-- Views
CREATE VIEW active_users AS 
SELECT id, name, email FROM users WHERE active = true;

SELECT * FROM active_users WHERE name LIKE 'A%';
CREATE OR REPLACE VIEW user_summary AS 
SELECT name, COUNT(*) as order_count 
FROM users u LEFT JOIN orders o ON u.id = o.user_id 
GROUP BY u.id, u.name;

-- CTEs and window functions
WITH user_stats AS (
    SELECT 
        name,
        age,
        ROW_NUMBER() OVER (ORDER BY age DESC) as age_rank
    FROM users
)
SELECT * FROM user_stats WHERE age_rank <= 3;
```

## Available Commands

VeridicalDB supports a comprehensive set of SQL commands across all major categories:

### Data Definition Language (DDL)

- **CREATE DATABASE** - Create new databases
- **DROP DATABASE** - Remove databases
- **USE** - Switch between databases
- **CREATE TABLE** - Define table schemas with constraints
- **ALTER TABLE** - Modify table structure (ADD/DROP/RENAME columns)
- **DROP TABLE** - Remove tables
- **CREATE INDEX** - Create B+ tree indexes for performance
- **DROP INDEX** - Remove indexes
- **CREATE VIEW** - Define virtual tables
- **DROP VIEW** - Remove views

### Data Manipulation Language (DML)

- **INSERT** - Add single or multiple rows
- **UPDATE** - Modify existing data with WHERE conditions
- **DELETE** - Remove data with WHERE conditions
- **TRUNCATE** - Quickly empty tables

### Data Query Language (DQL)

- **SELECT** - Query data with complex expressions
  - Column selection and aliases
  - WHERE clauses with complex conditions
  - ORDER BY with ASC/DESC and NULLS FIRST/LAST
  - LIMIT and OFFSET for pagination
  - DISTINCT for unique results
- **JOIN** operations: INNER, LEFT, RIGHT, FULL OUTER
- **Subqueries** - Nested SELECT statements
- **Common Table Expressions (CTEs)** with WITH clause
- **Window Functions** - ROW_NUMBER, RANK, DENSE_RANK, etc.

### Views & Virtual Tables

- **CREATE VIEW** - Define virtual tables based on SELECT queries
  - `CREATE VIEW view_name AS SELECT ...`
  - `CREATE VIEW view_name (col1, col2) AS SELECT ...`
  - `CREATE OR REPLACE VIEW view_name AS SELECT ...`
- **DROP VIEW** - Remove views
  - `DROP VIEW view_name`
  - `DROP VIEW IF EXISTS view_name`
- **Query Views** - Views can be queried like regular tables with full SQL support
  - `SELECT * FROM view_name WHERE ... ORDER BY ... LIMIT ...`
  - Views support WHERE, ORDER BY, LIMIT, JOINs, and all DQL operations
- **Information Schema** - Views appear in `information_schema.tables` with type "VIEW"

### Data Control Language (DCL)

- **CREATE USER** - Create database users
- **ALTER USER** - Modify user properties
- **DROP USER** - Remove users
- **GRANT** - Assign permissions
- **REVOKE** - Remove permissions

### Transaction Control Language (TCL)

- **BEGIN** - Start transactions
- **COMMIT** - Save transaction changes
- **ROLLBACK** - Undo transaction changes
- **SAVEPOINT** - Not supported

### Procedural Language (PL/SQL)

- **CREATE PROCEDURE** - Define stored procedures
- **DROP PROCEDURE** - Remove procedures
- **CREATE FUNCTION** - Define user-defined functions
- **DROP FUNCTION** - Remove functions
- **CREATE TRIGGER** - Define automatic triggers
- **DROP TRIGGER** - Remove triggers

### Advanced SQL Features List

- **Set Operations**: UNION, INTERSECT, EXCEPT, each with ALL
- **Aggregate Functions**: COUNT, SUM, AVG, MIN, MAX
- **Grouping**: GROUP BY with HAVING clauses
- **Conditional Logic**: CASE WHEN expressions
- **NULL Handling**: COALESCE, NULLIF, IS NULL/IS NOT NULL
- **Pattern Matching**: LIKE, ILIKE with wildcards
- **Range Queries**: BETWEEN, IN, NOT IN
- **Type Casting**: CAST
- **String Functions**: CONCAT, SUBSTR, UPPER, LOWER, LENGTH
- **Math Functions**: ABS, ROUND, CEIL, FLOOR, POWER
- **Date/Time Functions**: NOW, CURRENT_DATE, EXTRACT
- **JSON Operations**: JSON operators (->, ->>, #>)
- **Full-Text Search**: `@@` operator

### System Commands

- **SHOW DATABASES** - List all databases
- **SHOW TABLES** - List tables in current database
- **SHOW CREATE TABLE** - Display table DDL
- **\d table** - Show table structure (REPL)
- **EXPLAIN** - Show query execution plans
- **HELP** or **\?** - Display help information

## Configuration

VeridicalDB can be configured via:

1. **Config file** (YAML, JSON, or TOML):

   ```yaml
   server:
     host: localhost
     port: 5433
   storage:
     data_dir: ./data
     page_size: 8192
     buffer_pool_mb: 128
   logging:
     level: info
     format: text
   ```

2. **Environment variables** (prefix: `VERIDICAL_`):

   ```bash
   export VERIDICAL_SERVER_PORT=5433
   export VERIDICAL_STORAGE_DATA_DIR=/var/lib/veridicaldb
   export VERIDICAL_LOG_LEVEL=debug
   ```

## Testing

VeridicalDB includes comprehensive testing suites:

### Smoke Tests

```bash
# Run the full smoke test suite (130+ tests)
./scripts/smoke_test.sh
```

The smoke test covers:

- All SQL DDL/DML/DQL operations
- Advanced features like JOINs, CTEs, window functions
- Transactions, indexes, and constraints
- Stored procedures and triggers
- JSON support and full-text search

### Stress Tests

```bash
# Quick stress test (~500 rows, ~50 queries)
./scripts/stress_test.sh --quick

# Default stress test (~2000 rows, ~100 queries)
./scripts/stress_test.sh

# Full stress test (~5000 rows, ~200 queries)
./scripts/stress_test.sh --full
```

The stress test measures:

- Bulk insert performance (rows/sec)
- Query throughput (operations/sec)
- Transaction handling
- Index creation and lookup
- Data integrity under load

### Unit Tests

```bash
# Run all unit tests
make test

# Run tests with coverage
make test-coverage
```

## Project Structure

```go
VeridicalDB/
├── cmd/
│   └── veridicaldb/      # Single CLI binary: REPL (default), TUI (--tui), network
│                          #   server (--serve: pgwire + /metrics, /health, /ready,
│                          #   /live, pprof), plus backup/vacuum utilities. This is
│                          #   what `make build` and the Dockerfile ship.
├── internal/
│   ├── cli/              # REPL and command handling
│   └── tui/              # Bubble Tea terminal UI
├── pkg/
│   ├── auth/             # Authentication & authorization (bcrypt)
│   ├── backup/           # Basebackup, WAL archiving, PITR restore
│   ├── btree/            # B+ tree implementation
│   ├── catalog/          # Metadata management & schema
│   ├── config/           # Configuration parsing
│   ├── engine/           # Open/NewSession/Close — single assembly point
│   ├── fts/              # Full-text search
│   ├── lock/             # Lock manager
│   ├── log/              # Structured logging
│   ├── observability/    # System-catalog queries, metrics generators
│   ├── pgwire/           # PostgreSQL wire protocol (+ TLS/mTLS)
│   ├── shard/            # Sharding support
│   ├── sql/              # SQL parser (token/lex/ast/parse), planner, exec
│   ├── stats/            # Table/column statistics for the query planner
│   ├── storage/          # Storage engines (heap + columnar)
│   ├── txn/              # Transaction manager (MVCC)
│   ├── vacuum/           # Autovacuum daemon
│   └── wal/              # WAL implementation
├── scripts/
│   ├── smoke_test.sh     # Comprehensive test suite
│   └── release.sh        # Release automation
├── Makefile
├── 2026roadmap.md
└── README.md
```

**Note:** `pkg/cli`, `pkg/display`, `pkg/net`, `pkg/partition`, and `pkg/replication` existed previously but were removed as unreachable dead code (never wired into a binary) during the P2 structural cleanup — see `CHANGELOG.md`'s "Unreleased" entry. They are not present in the current tree.

## Roadmap

| Stage | Description | Status |
| ------- | ------------- | -------- |
| 0 | Foundation (CLI, Config, Logging) | ✅ Complete |
| 1 | Heap Storage Engine | ✅ Complete |
| 2 | Catalog & Schema | ✅ Complete |
| 3 | SQL Parser & Executor | ✅ Complete |
| 4 | MVCC Transactions | ✅ Complete |
| 5 | Concurrency & Locking | ✅ Complete |
| 6 | B+ Tree Indexes | ✅ Complete |
| 7 | WAL & Recovery | ✅ Complete |
| 8 | Columnar Storage | ✅ Complete |
| 9 | Advanced SQL Features (JOINs, CTEs, Window Functions) | ✅ Complete |
| 10 | Replication & High Availability | ❌ Not shipped (removed as dead code; see `CHANGELOG.md`) |
| 11 | Full-Text Search & JSON Support | ✅ Complete |
| 12 | Stored Procedures & Triggers | ✅ Complete |
| 13 | Observability & Monitoring | 🟡 Partial — `/metrics`, `/health`, `/ready`, `/live`, and pprof are live under `veridicaldb --serve`; `EXPLAIN ANALYZE` re-executes and reports row counts but has no per-node timing; vacuum/backup metrics aren't yet composed into the live `/metrics` output |
| 14 | Enterprise Features (Partitioning, Security) | 🟡 Partial — Security (auth/TLS/RBAC) complete; Partitioning not shipped (removed as dead code) |
| 15 | Polish & Production Readiness | 🟡 Ongoing — see `2026roadmap.md` for the current, maintained gap list |

**Note**: The project has exceeded the *original* roadmap scope in SQL feature coverage, but not every stage above is fully delivered — see `2026roadmap.md` for the actively-maintained list of what's done vs. outstanding (logical replication, GIN/GiST indexes, materialized views, extensions, 2PC, and parallel query are all still unimplemented).

## License

All Rights Reserved - see LICENSE file for details.

## Contributing

Contributions are welcome! Please read the roadmap first to understand the project direction.

**Important:** All contributions require a signed Contributor License Agreement (CLA). See `CLA.md` for the terms; by submitting a pull request you agree to the CLA (please include "I agree to the CLA" in your PR description or attach a signed CLA file).
