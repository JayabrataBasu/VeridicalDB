# VeridicalDB — Operations & Administration Guide

How to run VeridicalDB as a server: as a service, with users and TLS, with backups, and
what to do when something goes wrong. Settings are explained in `config.example.yaml`.

- [Running it as a service](#running-it-as-a-service)
- [Users](#users)
- [TLS](#tls)
- [Upgrading](#upgrading)
- [Loading and moving data](#loading-and-moving-data)
- [Backup and point-in-time recovery](#-backup-and-point-in-time-recovery-pitr)
- [Monitoring](#monitoring-and-metrics)
- [Troubleshooting](#-troubleshooting--maintenance)

---

## Running it as a service

**Linux with systemd**: `scripts/veridicaldb.service`, which the Linux packages contain
too, runs the server as a user of its own with the data in `/var/lib/veridicaldb`:

```bash
sudo install -m 755 veridicaldb /usr/local/bin/
sudo install -m 644 veridicaldb.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now veridicaldb
sudo journalctl -u veridicaldb | grep password     # of the user admin
```

Settings go in `/etc/veridicaldb/veridicaldb.yaml`.

**Docker**: see the README. The container runs as user 65532; a directory of the host
that you mount at `/data` must belong to it. Port 8081 serves metrics and also
`/debug/pprof`: do not publish it. Give the server time to stop, for example with
`docker stop -t 120`.

**Anything else**: run `veridicaldb --serve --init`. `--init` creates the database if
the data directory is missing or empty, and does nothing otherwise. The server stops
cleanly on SIGTERM or Ctrl+C. If it is killed instead, nothing that was committed is
lost, but the next start takes longer, as it replays the log and rebuilds the indexes.

The password of `admin` is shown once, when the database is created, so it can end up in
the log of the service. Change it afterwards. `VERIDICALDB_DEFAULT_ADMIN_PASSWORD` sets
it in advance.

The data directory must be on a local disk, and is only readable by the user that runs
the server. Only one process can use it.

---

## Users

`admin` is a superuser. Give each application its own user, which may only do what it was
granted or what concerns its own tables:

```sql
CREATE USER app WITH PASSWORD 'change-me';
GRANT SELECT, INSERT, UPDATE, DELETE ON items, orders TO app;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO app;   -- those that exist now
REVOKE ALL ON orders FROM app;
ALTER USER app WITH PASSWORD 'a-new-one';
DROP USER app;
```

- `UPDATE`, `DELETE` and `MERGE` also need `SELECT` if they use columns of the table, for
  instance in `WHERE`.
- Privileges are per table: `SELECT`, `INSERT`, `UPDATE` and `DELETE`. `GRANT` names
  tables of the current database.
- `setval` and `ALTER SEQUENCE` need the owner of the sequence or a superuser; everyone can
  take values from it.
- Every user can connect to every database, see the names of its tables, and create
  tables. Creating databases, users, functions and procedures needs a superuser.
- To read a view one needs `SELECT` on the tables behind it.
- Who can read the data directory can read everything: the shell and the terminal UI ask
  for no password.

**A forgotten password**: stop the server, and set a new one in the shell, in the
directory with `veridicaldb.yaml` and as the user that runs the server:

```bash
echo "ALTER USER admin WITH PASSWORD 'a-new-one';" | veridicaldb
```

---

## TLS

Passwords are sent to the server as they are. Before you let other machines connect
(`server.host: 0.0.0.0`), turn on TLS and require it.

Create a certificate authority and a certificate for the server. Replace
`db.example.com` with the name that clients connect to; drivers check it against
`subjectAltName`:

```bash
openssl req -x509 -newkey rsa:4096 -nodes -keyout ca.key -out ca.crt -days 3650 \
  -subj "/CN=My database CA"
openssl req -newkey rsa:2048 -nodes -keyout server.key -out server.csr \
  -subj "/CN=db.example.com"
printf "subjectAltName=DNS:db.example.com" > san.txt
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
  -out server.crt -days 365 -extfile san.txt
chmod 600 ca.key server.key
```

Keep `ca.key` away from the server. In `veridicaldb.yaml`:

```yaml
pgwire:
  tls:
    enabled: true
    required: true
    cert_file: /etc/veridicaldb/server.crt
    key_file: /etc/veridicaldb/server.key
```

Without `required: true` clients may still connect without TLS, and send their password
in the clear. The server reads the files when it starts, so restart it after renewing the
certificate.

Give `ca.crt` to the clients, so that they can tell your server from another one:

```bash
psql "host=db.example.com user=app dbname=shop sslmode=verify-full sslrootcert=ca.crt"
```

`sslmode=require` encrypts too, but accepts any server.

**Client certificates** can be asked for in addition to the password. Set
`ca_file: ca.crt` and `client_auth`:

| `client_auth` | Meaning |
| --- | --- |
| `none` | Do not ask for one (default) |
| `request` | Ask, but accept clients without one |
| `require` | Refuse clients without one, but do not check who signed it |
| `verify` | Check it if there is one |
| `require_and_verify` | Refuse clients without one that the CA in `ca_file` has signed |

`require` and `require_and_verify` imply `required: true`. The name in a client
certificate is not compared with the user name.

---

## Upgrading

1. Read `CHANGELOG.md`.
2. Stop the server.
3. Copy the data directory, or make a backup.
4. Replace the program and start the server.

Older versions may not be able to read a data directory that a newer one has opened: to
go back, use the copy.

---

## Loading and moving data

From a CSV file, in `psql`:

```sql
\copy items (name, price) FROM 'items.csv' WITH (FORMAT csv, HEADER)
\copy items TO 'items.csv' WITH (FORMAT csv, HEADER)
```

`COPY` is much faster than single `INSERT`s, and loads all rows or none. It cannot read
files of the server.

From PostgreSQL: write the database as SQL and load it into a new one.

```bash
pg_dump --no-owner --no-privileges --no-comments olddb > dump.sql
psql -h localhost -U admin -d shop -v ON_ERROR_STOP=1 -f dump.sql
```

It stops at the first thing that VeridicalDB does not have, see "What is missing" in the
README; change the file or leave that table out. Then drop the database and start again,
since tables that were created stay.

The other way, `pg_dump` and `pg_restore` work with VeridicalDB as with PostgreSQL,
including the custom and directory formats and `-j`:

```bash
pg_dump -h localhost -U admin shop > shop.sql
pg_dump -h localhost -U admin -Fc -f shop.dump shop
pg_restore -h localhost -U admin -d shop2 shop.dump
```

A dump shows the database as it was at one moment, also while others write to it. It can
be loaded into VeridicalDB or PostgreSQL. This has been tested with version 18 of the
tools. What to know:

- The user needs `SELECT` on every table that is dumped.
- Users are not part of a dump, and `pg_dumpall` does not work. Create the users first, or
  use `--no-owner --no-privileges`.
- Partitioned tables come out as ordinary ones, with all their rows.
- `CHAR(n)` comes out as `VARCHAR(n)`, and parameters of functions without their length.
- PostgreSQL has no columnar tables or `CREATE FULLTEXT INDEX`: it reports an error for
  these statements, and makes ordinary tables of columnar ones. So do not use
  `ON_ERROR_STOP` if you have any.

A dump holds only what was there when it was made. The backups below can go back to any
point in time.

---

## 💾 Backup and Point-in-Time Recovery (PITR)

This section provides operational details for backups, WAL archiving, and point-in-time recovery.

### Overview

- Base backups capture a consistent copy of the data directory and record the starting WAL LSN.
- WAL archiving stores WAL segments so you can replay transactions after a base backup to reach a specific time/LSN.
- PITR combines a base backup and subsequent WAL segments to restore the database to any point between the base backup start and the latest archived WAL.

### Creating Base Backups

A base backup is a complete copy of your database at a specific point in time.

```bash
# Create backup with default settings (compressed, stored in data/backups/)
veridicaldb backup basebackup

# Create backup to a specific location
veridicaldb backup basebackup --output /backups/mydb_backup
```

Notes:

- Backups include a metadata file (`*.meta.json`) which records `start_lsn`, `end_lsn`, timestamps, file checksums and a backup ID.
- Consider scheduling regular full backups (daily/weekly) and retaining them as per your retention policy.

### WAL Archiving

WAL (Write-Ahead Log) archiving preserves transaction logs for PITR.

Manual archiving:

```bash
veridicaldb wal archive
```

Notes:

- `wal archive` archives what was logged since the last run. It works while the
  database is running, or stopped. Run it regularly, e.g. every 15 minutes.
- **Run it once before the first base backup.** Until the first run the WAL is
  truncated at checkpoints, and a gap between a backup and the archive makes
  point-in-time recovery from that backup impossible.
- After the first run the WAL is kept until archived, so it grows if you stop.
  To give up archiving, stop the server and delete `wal_archive.json` in the data
  directory.

Automated/remote archiving:

- Configure `backup.archive_command` in `veridicaldb.yaml` to call `aws s3 cp %p s3://bucket/wal/%f` or similar.
- Ensure the archive command returns non-zero on failures so the archiver can retry/report.

### Restoring and PITR

Restore the database as it was when the backup was taken:

```bash
veridicaldb restore /backups/backup_YYYYMMDD_HHMMSS.tar.gz /data/restored
```

Restore to a point in time, or to the latest archived state by giving the current time:

```bash
veridicaldb restore /backups/backup_YYYYMMDD_HHMMSS.tar.gz /data/restored \
  --target-time "2026-01-06T15:30:00Z"
# or
veridicaldb restore /backups/backup_YYYYMMDD_HHMMSS.tar.gz /data/restored \
  --target-lsn 12345
```

Restoring from remote archives:

```bash
# Use a restore command to fetch missing WAL from remote storage (placeholders: %f filename, %p destination)
veridicaldb restore /backups/backup_YYYYMMDD_HHMMSS.tar.gz /data/restored \
  --restore-command "aws s3 cp s3://my-bucket/wal/%f %p"
```

- You can also set `backup.restore_command` in `veridicaldb.yaml` to avoid passing the flag.
- Pair this with `backup.archive_command` (e.g., `aws s3 cp %p s3://bucket/wal/%f`) to enable remote WAL archiving.

Restore refuses, rather than producing a wrong database, if the target is before
the end of the backup or an LSN beyond the archive, if part of the archive is
missing, or if a table was created, dropped or altered on the way. **Take a new
backup after changing the schema.** Sequences that belong to no column continue from where
they were at the time of the backup. Archive a restored database to a different
`backup.archive_dir`: its history is no longer that of the original.

Operational tips:

- Verify backups after creation: `veridicaldb backup verify /path/to/backup`
- Ensure WAL archives are continuous and verified (missing segments block PITR beyond missing point)
- Use retention policies to prune old backups and archived WAL segments to control storage costs

### Retention and Pruning

Retention is **manual/cron-driven only**: `backup.retention_days` in config is read by the CLI `prune` command, but nothing in the running server prunes on its own (`pkg/backup.RetentionManager`, a background loop, exists in code but has no caller in any binary). Schedule the CLI command yourself — see below.

**Manual pruning:**

```bash
# Dry run to see what would be deleted
veridicaldb backup prune --dry-run

# Delete old backups keeping 7 most recent and 30 days of history
veridicaldb backup prune --keep-backups 7 --keep-days 30

# More aggressive: keep only 3 backups
veridicaldb backup prune --keep-backups 3 --keep-days 7
```

**Configuration-based retention:**

```yaml
backup:
  retention_days: 30          # days to keep backups
```

**Scheduling automated pruning:**

- Use cron or systemd timers to run `veridicaldb backup prune` daily/weekly
- Example cron entry: `0 3 * * * /usr/local/bin/veridicaldb backup prune --keep-backups 7 --keep-days 30`

### S3/Remote Archiving

For production deployments, archive WAL segments and backups to remote storage.

**Configure in `veridicaldb.yaml`:**

```yaml
backup:
  archive_command: "aws s3 cp %p s3://my-bucket/wal/%f"
  restore_command: "aws s3 cp s3://my-bucket/wal/%f %p"
```

**Using MinIO or S3-compatible storage:**

```yaml
backup:
  archive_command: "aws s3 cp %p s3://my-bucket/wal/%f --endpoint-url http://minio:9000"
  restore_command: "aws s3 cp s3://my-bucket/wal/%f %p --endpoint-url http://minio:9000"
```

**Built-in S3 archiver (programmatic use only — not reachable from `veridicaldb.yaml` or the CLI):**

`backup.S3Archiver` is fully implemented but there is no config field anywhere to enable it from a config file, and no CLI command constructs one. The only way to use it today is to write Go code against the package directly, as below. For config-driven S3 archiving, use `archive_command`/`restore_command` shelling out to the `aws` CLI, as shown above.

```go
import "github.com/JayabrataBasu/VeridicalDB/pkg/backup"

archiver, _ := backup.NewS3Archiver(&backup.S3Config{
    Bucket:   "my-bucket",
    Prefix:   "wal/",
    Region:   "us-west-2",
    Endpoint: "http://minio:9000", // optional for S3-compatible
})

// Upload WAL segment
archiver.ArchiveWALSegment(ctx, "/path/to/wal.log")

// Generate commands for config
fmt.Println(archiver.GenerateArchiveCommand())
fmt.Println(archiver.GenerateRestoreCommand())
```

---

## Monitoring and Metrics

The server answers HTTP on `server.observability_port`, 8081 by default, at the address
`server.host`. There is no password, and `/debug/pprof` shows internals: keep the port
from other machines with a firewall.

| Path | |
| --- | --- |
| `/health`, `/live`, `/ready` | For load balancers and orchestrators |
| `/metrics` | Queries, transactions, rows and more, for Prometheus |
| `/debug/pprof/` | Profiles of the Go runtime |

Backups and vacuum are not in the metrics: check the exit status of the commands that you
schedule.

---

## 🧰 Troubleshooting & Maintenance

- "data directory is in use by another process" — only one process can open a data directory; connect to the running server instead. `backup basebackup` and `wal archive` do work alongside it.
- `txn_status` is missing — never delete it: once the WAL has been truncated it is the only record of which transactions committed. Restore from a backup.
- Clients cannot connect from another machine — set `server.host` to `0.0.0.0` and require [TLS](#tls). This also exposes the observability port, including pprof.
- "Target directory is not empty" — make sure the restore target is empty or pick a fresh directory.
- "No archived WAL segments found" — verify `backup.archive_dir` and archive process is active.
- "Checksum mismatch" — backup may be corrupted; re-run and verify; check transfer integrity.

---

## 📋 Operational Playbook (Summary)

1. Schedule regular base backups
2. Enable WAL archiving and verify uploads
3. Monitor archive verification and retention
4. Practice restores periodically to validate procedures

---

For developer-level details (formats, metadata fields, and implementation notes), see the repository documentation and the `pkg/backup` package sources.
