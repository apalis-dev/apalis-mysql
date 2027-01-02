# Changelog

## [Unreleased]

- *deps(deps)*: bump thiserror from 2.0.24 to 2.0.27 ([#143](https://github.com/apalis-dev/apalis-mysql/pull/143))
## [1.7.0](https://github.com/apalis-dev/apalis-mysql/releases/tag/v1.7.0)

- *deps(deps)*: bump thiserror from 2.0.21 to 2.0.22 ([#140](https://github.com/apalis-dev/apalis-mysql/pull/140))
## [1.6.0](https://github.com/apalis-dev/apalis-mysql/releases/tag/v1.6.0)

- *ci(deps)*: bump cargo-bins/cargo-binstall from 1.29.0 to 1.30.0 ([#137](https://github.com/apalis-dev/apalis-mysql/pull/137))
## [1.5.0](https://github.com/apalis-dev/apalis-mysql/releases/tag/v1.5.0)

- *deps(deps)*: bump serde_json from 1.0.154 to 1.0.157 ([#133](https://github.com/apalis-dev/apalis-mysql/pull/133))
## [1.4.0](https://github.com/apalis-dev/apalis-mysql/releases/tag/v1.4.0)

- *ci(deps)*: bump cargo-bins/cargo-binstall from 1.28.0 to 1.29.0 ([#131](https://github.com/apalis-dev/apalis-mysql/pull/131))
## [1.3.0](https://github.com/apalis-dev/apalis-mysql/releases/tag/v1.3.0)

- *ci(deps)*: bump cargo-bins/cargo-binstall from 1.27.0 to 1.28.0 ([#129](https://github.com/apalis-dev/apalis-mysql/pull/129))
## [1.2.0](https://github.com/apalis-dev/apalis-mysql/releases/tag/v1.2.0)

- *ci(deps)*: bump cargo-bins/cargo-binstall from 1.26.2 to 1.27.0 ([#125](https://github.com/apalis-dev/apalis-mysql/pull/125))
## [1.1.1](https://github.com/apalis-dev/apalis-mysql/releases/tag/v1.1.1)

- _fix_: MariaDB compatibility for the task-id `JSON_TABLE` queries (claim, lock, re-enqueue), which failed with "Illegal mix of collations" (1267), by declaring the `JSON_TABLE` column as `utf8mb4_0900_ai_ci` like the `jobs` table ([#117](https://github.com/apalis-dev/apalis-mysql/pull/117))
- _fix_: MariaDB compatibility for the metrics queries (`overview.sql`, `overview_by_queue.sql`), which failed with a syntax error (1064), by casting to `DOUBLE` instead of `REAL` ([#117](https://github.com/apalis-dev/apalis-mysql/pull/117))
- _fix_: MariaDB compatibility for `list_queues`, which failed with "Unknown column 'jt.job_type'" (1054), by computing the 7-day activity in a joined CTE instead of a derived table that referenced the outer query ([#117](https://github.com/apalis-dev/apalis-mysql/pull/117))
- _fix_: `reenqueue_orphaned` now re-enqueues a dead worker's tasks: it compared `UNIX_TIMESTAMP()` with the `TIMESTAMP` column `workers.last_seen` read as a number, so it never matched ([#121](https://github.com/apalis-dev/apalis-mysql/pull/121))
- _fix_: time-based statistics (`overview`, `overview_by_queue`, `list_queues`) compared the `TIMESTAMP` columns `run_at` / `done_at` with unix seconds, so windows, durations, daily activity and timestamps were wrong; compare them as times and report timestamps as unix seconds ([#123](https://github.com/apalis-dev/apalis-mysql/pull/123))

## [1.1.0](https://github.com/apalis-dev/apalis-mysql/releases/tag/v1.1.0)

- fix: remove time and chrono dependencies for sqlx ([#114](https://github.com/apalis-dev/apalis-mysql/pull/114))

## [1.0.0](https://github.com/apalis-dev/apalis-mysql/releases/tag/v1.0.0)

- chore: add auto-release and auto-changelog scripts ([#107](https://github.com/apalis-dev/apalis-mysql/pull/107))
- _breaking_: port the backend to the `apalis-core 1.0.0` backend traits: ([#101](https://github.com/apalis-dev/apalis-mysql/pull/101))
- _fix_: `reenqueue_abandoned` now returns `Error::ReenqueueMismatch` instead of logging a warning and committing a partial re-enqueue during graceful shutdown, matching the sqlite and postgres backends. ([#107](https://github.com/apalis-dev/apalis-mysql/pull/107))
- _fix_: stop double-encoding the task id list in `reenqueue_abandoned`, which made the shutdown re-enqueue match zero rows. ([#70](https://github.com/apalis-dev/apalis-mysql/pull/70))
- _fix_: MariaDB compatibility for `wait_for` and `check_status` by replacing `CAST(? AS JSON)` with `JSON_EXTRACT(?, '$')` ([#70](https://github.com/apalis-dev/apalis-mysql/pull/70))

## [1.0.0-rc.8] - 2026-05-08

- _feat_: idempotency for tasks (#56)

## [1.0.0-rc.7] - 2026-04-11

- _bump_: introducing apalis-mysql v1.0.0-rc.7

## [1.0.0-rc.6] - 2026-03-18

- _bump_: introducing apalis-mysql v1.0.0-rc.6

## [1.0.0-rc.4] - 2026-02-21

- _bump_: introducing apalis-mysql v1.0.0-rc.4

## [1.0.0-rc.3] - 2026-02-02

- _bump_: introducing apalis-mysql v1.0.0-rc.3

## [1.0.0-rc.2] - 2026-01-10

- _bump_: introducing apalis-mysql v1.0.0-rc.2
- feat: use DateTime abstraction from apalis-sql
- bump: update apalis deps to rc.2
- _bump_: introducing apalis-mysql v1.0.0-rc.1 (#12)

## [1.0.0-beta.1] - 2025-12-06

- _chore_: introducing apalis-mysql v1 (#6)

## [0.7.0] - 2025-03-17

### 🐛 Bug Fixes

- Reenqueue orphaned before starting streaming (#507)

### 💼 Other

- Generic retry persist check (#498)
- Add associated types to the `Backend` trait (#516)

## [0.6.4] - 2024-12-03

### 🐛 Bug Fixes

- Allow polling only when worker is ready (#472)

## [0.4.9] - 2024-01-03

### 🚀 Features

- Configurable worker set as dead (#220)

## [0.4.7] - 2023-11-15

### 🐛 Bug Fixes

- Allow cargo build --all-features (#204)

## [0.4.5] - 2023-10-05

### 💼 Other

- Api to get migrations

## [0.4.4] - 2023-07-31

### 🐛 Bug Fixes

- Change approach for mysql
- Typo in mysql query
- Typo in mysql query

### 💼 Other

- Sqlx to v0.7

## [0.3.0] - 2022-06-05
