# Strand

English · [Tiếng Việt](README.md)

Updated: 2026-11-29, matches `main` (commit d681703).

Strand replicates data **one way** from a source database to a target database using CDC: it reads the binlog (MySQL, MariaDB), logical replication (PostgreSQL) or change streams (MongoDB). Once the target has caught up, `strand promote` cuts the application over to it. The application keeps writing to the source the whole time; writes stop only during the promote.

Besides CDC pipelines, Strand has a Web UI to manage pipelines and a central backup system (scheduled backups, S3 storage, PITR, test restores).

## Support

| Source → Target | Supported | Versions run in e2e tests |
| --- | --- | --- |
| MySQL → MySQL | Yes | Source 5.5, 5.6, 5.7, 8.4; target 8.4 |
| MySQL → PostgreSQL | Yes | Source MySQL 5.7, 8.4; target PG 16, 17, 18 |
| MariaDB → MySQL | Yes (source 10.3 or later) | Source 10.6, 11.4 (default suite); 10.3, 10.4, 10.5, 10.11 (run with `STRAND_E2E_MDB_IMAGE`); target MySQL 8.4 |
| PostgreSQL → PostgreSQL | Yes | PG 16, 17, 18 (a logical snapshot needs a PG 14+ source) |
| MongoDB → MongoDB | Yes | 4.4, 5.0, 6.0, 7.0, 8.0 (replica set) |
| PostgreSQL → MySQL | **No** | `sync` refuses it |
| MariaDB → PostgreSQL | **No** | `sync` refuses it |

The code accepts MySQL 8.0 as a target, but it has no e2e test. Features per pair: [docs/USAGE.md §1](docs/USAGE.md#1-tổng-quan-và-ma-trận-hỗ-trợ) (Vietnamese).

## Main features

- **No loss and no duplicates after a stop or kill -9.** The checkpoint lives in the target database and is written in the same transaction as the data. A restart resumes exactly where it stopped.
- **Two ways to load the initial data:** a logical snapshot running alongside the stream (a governor throttles it so it does not overload the source), or a seed from a backup (xtrabackup, clone, mydumper, mysqldump, pgBackRest, WAL-G, `strand export`).
- **Source commit order** (strict mode) with parallel apply workers.
- **DDL:** additive changes are applied to the target automatically; destructive changes, `TRUNCATE`, and `DROP`/`RENAME` of a pipeline table stop with exit 10 until an operator acts.
- **Data checks:** `verify` in three modes (sample, delta, full); `--repair fix` repairs mismatched rows.
- **Cutover:** `promote` fences the source, proves the target applied everything, syncs sequences, then opens the target for writes.
- **Tables without a primary key:** `tables.keyless: full_row` (with `bootstrap.auto_seed` for MySQL).
- **Object migration:** `strand objects` copies views, procedures, functions, triggers, events, users and grants (MySQL/MariaDB → MySQL).
- **Connection security:** TLS for MySQL and PostgreSQL connections, SSH tunnels checked against `known_hosts`. Passwords come only from environment variables or env files, never from argv.
- **Monitoring:** Prometheus metrics (including Go runtime and process metrics), `strand top`, `strand doctor` (lists every problem with its fix), and a fixed exit code per kind of failure.
- **Web UI:** pipeline wizard, start/stop/pause, lag, logs, errors and audit log; REST API `/api/v1` with tokens.
- **Central backups:** mysqldump, mydumper, pg_dump, pg_basebackup, mongodump; S3 storage (Object Lock, client-side encryption), retention, PITR, test restores, notifications.

## Build

Requires Go 1.26 or later.

```bash
git clone https://github.com/hieunyit/strand.git && cd strand
CGO_ENABLED=0 go build -trimpath -o strand ./cmd/strand
./strand version
sudo install -m 0755 strand /usr/local/bin/strand
```

`.deb` / `.rpm` packages and a tarball: `VERSION=1.0.0 scripts/package.sh` (output in `dist/`). Container image with the Web UI and backup tools: `docker compose up -d --build`, see [docs/INSTALL.md §10](docs/INSTALL.md).

## Quick start

```bash
strand config init --from mysql --to mysql -o pipeline.yaml   # --from mysql|mariadb|postgres, --to mysql|postgres
export SRC_PW=... DST_PW=...        # passwords from the environment, never in the YAML
strand doctor   -c pipeline.yaml    # every problem with the source, target and config
strand plan     -c pipeline.yaml    # snapshot time estimate
strand sync     -c pipeline.yaml    # snapshot + stream (long-running; Ctrl-C stops safely)
strand top      -c pipeline.yaml    # lag, throughput, progress
strand verify   -c pipeline.yaml --mode full --table app.t
export STRAND_PROMOTE_FENCE_DSN=... STRAND_PROMOTE_TARGET_DSN=...   # source DSN to fence and target DSN
strand promote  -c pipeline.yaml    # cutover: fence the source, wait for the target, open it for writes
```

MongoDB uses the `strand mongodb` commands, see [docs/mongodb-cdc.md](docs/mongodb-cdc.md).

## Documentation

Most guides are in Vietnamese; the MongoDB, backup and Web UI guides are in English.

| Document | Content |
| --- | --- |
| [docs/INSTALL.md](docs/INSTALL.md) | Install and run the CLI and Web UI on a new Linux host, docker compose (Vietnamese) |
| [docs/USAGE.md](docs/USAGE.md) | Full reference: configuration, commands, metrics, exit codes, troubleshooting (Vietnamese) |
| [docs/MYSQL-5X-MIGRATION.md](docs/MYSQL-5X-MIGRATION.md) | MySQL 5.5/5.6/5.7 to MySQL 8.x or PostgreSQL, step by step (Vietnamese) |
| [docs/MARIADB-MIGRATION.md](docs/MARIADB-MIGRATION.md) | MariaDB 10.3–11.4 to MySQL 8.x, step by step (Vietnamese) |
| [docs/mongodb-cdc.md](docs/mongodb-cdc.md) | MongoDB → MongoDB pipelines |
| [docs/CENTRAL-BACKUPS.md](docs/CENTRAL-BACKUPS.md) | Central backups, S3, PITR, test restores |
| [docs/API-V2.md](docs/API-V2.md) | REST API v2 (standard), API tokens, Swagger UI at `/api/docs` (Vietnamese) |
| [docs/WEB-API.md](docs/WEB-API.md) | Legacy REST API v1 |
| [docs/WEB-UI-GUIDE.md](docs/WEB-UI-GUIDE.md) | Web UI architecture and screens |

Also: `strand --help`, `strand <command> --help`.
