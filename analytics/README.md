# DieselDB

> **Production-grade Java database engine with ARIES recovery, WAL, page-based storage, online schema changes, SSI concurrency control, a cost-based optimizer, JSONB/full-text search, RLS + TDE security, sharding with 2PC, and vectorized/parallel execution**

A modern, embeddable and client-server database engine written in Java 21 (LTS) featuring crash recovery with ARIES, write-ahead logging with group commit, page-based storage with MVCC, online schema changes, RBAC + Row-Level Security + TDE, sharding with two-phase commit, and full PostgreSQL wire protocol compatibility.

DieselDB focuses on modern DB-engineering practices: ARIES crash recovery, segmented WAL with group commit, page-based storage with BufferPool (LRU eviction), MVCC with SSI for SERIALIZABLE, online `ALTER TABLE` (DEFAULT/COPY/INPLACE + LOCK), RBAC + RLS + column masking + TDE at rest + TLS/mTLS/SNI multi-tenancy, async audit log — plus a full SQL layer: CTE (including recursive), window functions, set operations, views, materialized views, triggers, constraints, table partitioning, UPSERT/RETURNING, JSONB, full-text search with BM25, SQL stored functions, sequences, and sharding with a distributed query planner and 2PC.

[![CI](https://github.com/Reider85/dieseldb/actions/workflows/ci.yml/badge.svg)](https://github.com/Reider85/dieseldb/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/Reider85/dieseldb)](https://github.com/Reider85/dieseldb/releases)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](https://github.com/Reider85/dieseldb/blob/main/LICENSE)
[![Stars](https://img.shields.io/github/stars/Reider85/dieseldb?style=social)](https://github.com/Reider85/dieseldb/stargazers)
[![Java](https://img.shields.io/badge/Java-21%20LTS-orange.svg)](https://openjdk.org/projects/jdk/21/)
[![codecov](https://codecov.io/gh/Reider85/dieseldb/branch/main/graph/badge.svg)](https://codecov.io/gh/Reider85/dieseldb)
[![PRs Welcome](https://img.shields.io/badge/PRs-welcome-brightgreen.svg)](https://github.com/Reider85/dieseldb/pulls)
[![Maven](https://img.shields.io/badge/Maven-3.9%2B-blue.svg)](https://maven.apache.org/)
[![Last commit](https://img.shields.io/github/last-commit/Reider85/dieseldb)](https://github.com/Reider85/dieseldb/commits/main)

> 🚀 **Status:** Production-like. Current version `3.6.54` — the full prompt4 roadmap (159 implementation prompts) is complete; see [§ Releases](#releases) and [§ Roadmap](#roadmap).

---

## Table of Contents

- [Overview](#overview)
- [Key Features](#key-features)
- [Architecture](#architecture)
- [Quick Start](#quick-start)
- [SQL Reference](#sql-reference)
- [Storage Backends](#storage-backends)
- [Transactions & MVCC](#transactions--mvcc)
- [Indexes](#indexes)
- [Online Schema Changes](#online-schema-changes)
- [WAL & ARIES Recovery](#wal--aries-recovery)
- [Network Protocol](#network-protocol)
- [Replication & HA](#replication--ha)
- [Security: RBAC, TLS, Audit](#security-rbac-tls-audit)
- [Backup & Restore](#backup--restore)
- [Observability & Health](#observability--health)
- [Configuration](#configuration)
- [Build & Test](#build--test)
- [Project Structure](#project-structure)
- [Development Status](#development-status)
- [Roadmap](#roadmap)
- [Contributing](#contributing)
- [Releases](#releases)
- [License](#license)
- [Acknowledgments](#acknowledgments)

---

## Overview

DieselDB is a production-grade embeddable and client-server DBMS written in Java 21 (LTS). It implements a modern production database architecture with an emphasis on reliability, performance and security:

- **ARIES recovery** (Analysis → Redo → Undo) with 25+ test classes covering crash scenarios
- **Segmented WAL** with CRC32C checksums, group commit (5 ms / 64 batch), async writer with 4 fsync policies
- **Page-based storage** with BufferPool (LRU eviction, pin/unpin), slotted page layout, tombstone reuse, defrag, O_DIRECT support
- **5 storage backends**: in-memory, CSV, TSV, JSONL (streaming + block manager + delta compaction), AVRO (a 58-class subsystem)
- **MVCC** with tuple-level versioning (`xmin`/`xmax`/`commandId`), SSI `ConflictDetector` for SERIALIZABLE
- **Granular LockManager** with 5 modes (IS/IX/S/X/SIX) + `WaitForGraph` deadlock detector (daemon thread + cycle detection + victim selection)
- **Online `ALTER TABLE`** (DEFAULT/COPY/INPLACE + LOCK=NONE/SHARED/EXCLUSIVE + `DualWriteCoordinator`)
- **10 index types**: BTree, BTreeClustered, CompositeBTree, CoveringBTree (index-only scans + `INCLUDE`), Hash, Unique, Bitmap (WAH compression), GIN (JSONB/ARRAY), FTS (inverted), BloomFilter
- **Cost-based query optimizer** (`diesel.optimizer`, 27 classes): `StatisticsCollector` + `ANALYZE TABLE`, `CostEstimator`, join order enumeration, predicate push-down, subquery unnesting, LRU `PlanCache`, access-path selection (SeqScan / IndexScan / BitmapScan / IndexOnly), CTE materialization planning, `AdaptiveJoinExecutor`, `RuntimeStatisticsCollector` + `PlanFeedback`, `ParallelCostModel`, `BitmapScanCostModel`
- **Full SQL layer**: CTE with `WITH RECURSIVE` + `MATERIALIZED`/`NOT MATERIALIZED` hints, window functions (ranking, navigation, aggregates with frames), `UNION`/`INTERSECT`/`EXCEPT`, `FULL OUTER JOIN`, `LATERAL JOIN`, `CROSS APPLY`/`OUTER APPLY`, `ON CONFLICT` upsert, `RETURNING`, foreign keys with CASCADE, CHECK/NOT NULL/DEFAULT constraints, updatable views with `WITH CHECK OPTION`, materialized views with refresh policies and CBO query rewrite, BEFORE/AFTER row and statement triggers, `PARTITION BY RANGE/LIST/HASH` with partition pruning, `EXCHANGE PARTITION` and subpartitioning
- **RBAC** with 8 actions (SELECT/INSERT/UPDATE/DELETE/CREATE/DROP/ALTER/ADMIN), users, roles, tenants
- **TLS 1.3/1.2 AEAD-only** + mTLS + SNI multi-tenant (cipher allow-list, not deny-list — SSL Labs A+ compliant)
- **Async audit log** with bounded queue + retention + gzip archive
- **Binary wire protocol v2** with 21 message types, CRC32 footer, ZSTD/GZIP compression
- **libpq wire protocol** (port 5432) with SCRAM-SHA-256 auth and psql meta-commands
- **5 official drivers**: JDBC (Hibernate-compatible `diesel-jdbc`), Python (`diesel-python`, psycopg2-compatible), Node.js (`diesel-node`, pg-compatible), Go (`diesel-go`, `database/sql`, lib/pq-style), Rust (`diesel-rs`, tokio-postgres-style)
- **Physical streaming replication** (WalSender/WalReceiver, port 5433) + replication slots + synchronous standby ACK + **Raft consensus** (`diesel.replication.raft`, 16 classes) + logical replication (CDC) via Publication/Subscription
- **PITR** (Point-in-Time Recovery) via commit-timestamped WAL replay
- **Incremental physical backup** + `BackupScheduler` with 5-field cron
- **CRC32C checksummed pages** + background `PageScrubber` + `CheckpointStrategy` (sharp/fuzzy)
- **9 JMX MBeans** for monitoring (BufferPool, BufferPoolFlusher, CheckpointManager, RecoveryManager, QueryProfiler, WALWriter, AsyncWALWriter, GroupCommitCoordinator, VacuumManager)
- **Prometheus `/metrics`** + `/health`/`/health/live`/`/health/ready` endpoints + `MetricsRegistry` (lock-free counters, p50/p95/p99 latency histograms)
- **SIMD-vectorized aggregates** (COUNT/MIN/MAX/AVG/SUM via `jdk.incubator.vector`)
- **Adaptive Query Optimizer** with plan cache (LRU) and fingerprint normalization, integrated with the CBO
- **Full-text search** (`diesel.fts`, 13 classes): `Tokenizer`, Snowball-style stemmers (Porter2 EN + Snowball RU), stop-word lists (en/ru), `TsVector`/`TsQuery`, inverted index (`FullTextIndex`), `CREATE FTS INDEX`, `MATCH`/`AGAINST` with boolean and phrase queries, Okapi BM25 relevance scoring, `ORDER BY relevance` and the `snippet()` highlight function
- **JSONB column type** (`diesel.jsonb` + `diesel.types`): `->`/`->>`/`@>`/`?` operators, `jsonb_set`, GIN index over JSONB documents
- **Extended types**: UUID v4/v7 (`gen_random_uuid()`/`uuidv7()`), SQL `ARRAY` with `&&`/`@>`/`<@`/`||` operators + GIN index, `ENUM` with `CREATE TYPE` persistence, `INTERVAL` literals/arithmetic, `INET`/`CIDR` (subnet operators) and `BIT`/`BIT VARYING` (bitwise operators)
- **SQL stored functions** (`diesel.function`): `CREATE FUNCTION`/`DROP FUNCTION` with overloads, volatility classes (IMMUTABLE/STABLE/VOLATILE) with parse-time inlining, TABLE-returning functions in `FROM`, named and default arguments, `generate_series`
- **Sharding + 2PC** (`diesel.sharding` + `diesel.tx`): `CREATE SHARDED TABLE` + `ShardMap` with remote-node routing, distributed query planner (WHERE push-down, fan-out merge, distributed aggregates/joins), two-phase commit coordinator (PREPARE/COMMIT/ROLLBACK PREPARED, persistent coordinator log, startup recovery, per-phase timeouts + exponential-backoff retries + heuristic DBA resolution)
- **Row-Level Security** (`diesel.security.rls` + `diesel.security.column`): `CREATE POLICY`/`DROP POLICY`, `ENABLE ROW LEVEL SECURITY`, PERMISSIVE (OR) / RESTRICTIVE (AND) policy combination, `BYPASSRLS` role attribute, `current_tenant()`, column-level `GRANT`/`REVOKE` + data-masking policies
- **TDE at rest** (`diesel.security.tde`): AES-256-GCM page cipher with sidecar IV/tag, file/KMS/Vault master-key providers, background key rotation with journal, per-tablespace encryption policies, AES-GCM-encrypted WAL segments
- **Vectorized execution** (`diesel.executor`): columnar `Batch` container + typed columns, SIMD filter/project/expressions/aggregate/group-by via `jdk.incubator.vector` (`executor.mode = row|vectorized`, batch size 1024)
- **Parallel query execution** (`diesel.executor.parallel`): opt-in parallel scan (`RangeSplitter`/`ParallelScanExecutor`/`GatherNode`), fused parallel aggregation (`PartialAggregate`/`AggregateMerger`), adaptive/partition-aware splitting + CBO parallel cost model, `SET max_parallel_workers`
- **Bitmap indexes** (`diesel.index.bitmap`): in-house WAH (Word-Aligned Hybrid) compression, `CREATE BITMAP INDEX` with a dedicated NULL bitmap, bitwise AND/OR/NOT for combined WHERE, `BitmapScanExecutor` + CBO bitmap cost model with combined bitmap+B-tree plans
- **Adaptive runtime feedback** (`diesel.optimizer`): `AdaptiveJoinExecutor` (runtime hash ↔ nested-loop switching), `RuntimeStatisticsCollector` (EXPLAIN ANALYZE actual vs estimated cardinality, >10x divergence triggers auto-ANALYZE, `DIESEL_STATS_HISTORY`), persistent `PlanFeedback` (90-day decay, CBO estimate correction)
- **Index-only scans + MVCC VisibilityMap**: `INCLUDE (...)` covering indexes, standalone `IndexOnlyScanExecutor` (zero heap reads), per-table visibility map fast path
- **SELECT result cache** (`diesel.cache`): TTL + LRU with per-table DML invalidation, `EXPLAIN` cache counters, `FLUSH CACHE`
- **Sequences**: standalone `CREATE SEQUENCE`/`DROP SEQUENCE` with `NEXTVAL`/`CURRVAL`, cache blocks, `CYCLE`/`MAXVALUE`/`MINVALUE`
- **Bulk loading**: `BULK INSERT FROM CSV/TSV/JSONL/AVRO` (streaming readers, atomic rollback, deferred index maintenance), PostgreSQL `COPY FROM`/`COPY TO` + psql `\copy` over libpq, `WITH (BATCH SIZE n, ON ERROR = stop|continue, PROGRESS)` options + `BULK STATUS`
- **Deadlock prevention policies** (`diesel.concurrency`): `lock.prevention.policy = detection | wait_die | wound_wait | no_wait` with client retry on `no_wait`
- **Virtual Threads** (Java 21): client handlers on `concurrency.mode = platform | virtual | hybrid` (10,000-connection acceptance tests)
- **DDL completion**: `TRUNCATE TABLE` (O(1) bulk clear + sequence reset + minimal WAL), `DROP INDEX` (transactional, dependency-checked), `ALTER TABLE ADD COLUMN DEFAULT` with existing-row backfill, `ALTER TABLE DROP COLUMN ... CASCADE/RESTRICT`
- **Benchmarks** (`diesel.benchmarks`): TPC-C workload (10 warehouses, 5 transaction types, ACID + kill-9 durability checks, tpmC), TPC-H (22 canonical queries at SF=1 with reference verification), weekly CI benchmark run with a >10% regression gate and cross-engine comparison against PostgreSQL/MySQL/ClickHouse
- **Web admin UI** (`admin-ui/`, Next.js): dashboard, schema viewer, SQL editor with EXPLAIN visualizer + query history, user/backup/replication management, trace viewer — served via the JSON Admin API on the metrics port (`admin-ui.enabled`)
- **O(1) BufferPool eviction** (unpinned-page queue), O(1) catalog lookup (LinkedHashMap name index), O(1) dirty-page index (LinkedHashSet), inverse position-to-rowId maps in CSV/TSV/JSONL index managers

### Why DieselDB?

DieselDB is a **production-grade database engine** implementing:

- Page-based storage engine with BufferPool LRU (like InnoDB / Postgres shared_buffers)
- ARIES recovery with a complete three-phase implementation (Analysis → Redo → Undo)
- MVCC with SSI conflict detection (like Postgres Serializable Snapshot Isolation)
- Online schema changes with a dual-write coordinator (like MySQL 8.0+)
- Multi-tenant TLS with SNI-based keystore routing (like modern enterprise API gateways)
- A cost-based optimizer with statistics, histograms and access-path selection (like the Postgres planner)

The project is under active development (current version `3.6.54`), moving toward a v4.0.0 stable release. The entire prompt4 production-readiness roadmap (159 prompts) is implemented: the core subsystems (storage, WAL, recovery, concurrency, security, network, replication, observability), the full SQL layer (CTE, windows, set ops, views, triggers, JSONB, FTS, stored functions, sharding/2PC, RLS, TDE), and the performance layer (CBO, vectorized + parallel execution, bitmap indexes) are production-implemented and covered by a test suite of **743 test classes**. A small number of high-level features (geo types, BLOB/TEXT types, logical auto-failover, connection pooling) are on the roadmap — see [§ Roadmap](#roadmap).

---

## Key Features

### ✅ Production-Implemented

| Category | Implementation in code |
|---|---|
| **SQL DDL** | `CREATE TABLE` (incl. `CREATE PARTITIONED TABLE`, `CREATE SHARDED TABLE`), `DROP TABLE` (with CASCADE), `ALTER TABLE ADD/DROP COLUMN` (DEFAULT backfill, CASCADE/RESTRICT), `CREATE INDEX` (6 types + `BITMAP`, `GIN`, `FTS`), `DROP INDEX`, `CREATE SEQUENCE`/`DROP SEQUENCE`, `TRUNCATE TABLE`, `CREATE VIEW` / `DROP VIEW`, `CREATE MATERIALIZED VIEW`, `CREATE/DROP TRIGGER`, `CREATE/DROP FUNCTION`, `CREATE TYPE` (ENUM), `CREATE POLICY`, `CREATE USER`, `CREATE ROLE`, `CREATE TENANT`, `GRANT`, `REVOKE`, `ALTER USER`, `CREATE PUBLICATION`/`CREATE SUBSCRIPTION` |
| **SQL DML** | `INSERT INTO ... VALUES`, `INSERT INTO ... SELECT`, `INSERT ... ON CONFLICT` (upsert), `UPDATE`, `DELETE`, `RETURNING` for INSERT/UPDATE/DELETE, `TRUNCATE TABLE`, `BULK INSERT FROM CSV/TSV/JSONL/AVRO` (batching, ON ERROR, progress), `COPY FROM`/`COPY TO` (+ psql `\copy`) |
| **SQL DQL** | `SELECT` with `WHERE` (11 operators), 7+ JOIN types incl. `FULL OUTER JOIN`, `LATERAL JOIN`, `CROSS APPLY`/`OUTER APPLY`, `GROUP BY`, `HAVING` (aggregates), `ORDER BY`, `LIMIT`/`OFFSET`, `DISTINCT`, `AS`, scalar + IN-list subqueries, derived tables, CTE (`WITH`, `WITH RECURSIVE`, `MATERIALIZED` hints), window functions (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`, aggregates `OVER` with `ROWS`/`RANGE` frames), set operations (`UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT` with precedence), full-text `MATCH`/`AGAINST` with BM25 scoring, JSONB operators, sequence functions (`NEXTVAL`/`CURRVAL`) |
| **Constraints** | `FOREIGN KEY` (+ `CASCADE` / `SET NULL` / `RESTRICT`, multi-level), `CHECK` (incl. named, composite), `NOT NULL`, `DEFAULT` expressions, `ADD CONSTRAINT NOT VALID` + background validation, `DROP CONSTRAINT` with dependency check |
| **Views** | `CREATE VIEW` / `OR REPLACE`, updatable views (INSERT/UPDATE/DELETE rewrite), `WITH CHECK OPTION`, `DROP TABLE ... CASCADE` dependency handling |
| **Materialized views** | `CREATE MATERIALIZED VIEW`, `REFRESH` (MANUAL / ON COMMIT / EVERY cron), `CONCURRENTLY` (shadow swap), incremental delta journal, CBO query rewrite with freshness gate, `EXPLAIN` shows MV scans |
| **Triggers** | `BEFORE`/`AFTER` row triggers (`NEW`/`OLD` access, NEW modification), `FOR EACH STATEMENT`, priority ordering, catalog persistence, `DROP TRIGGER` |
| **Partitioning** | `PARTITION BY RANGE/LIST/HASH`, partition pruning in the optimizer, `EXCHANGE PARTITION`, subpartitioning |
| **Transactions** | `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `RELEASE SAVEPOINT`, `ROLLBACK TO SAVEPOINT`, `SET AUTOCOMMIT`, `SET TRANSACTION ISOLATION LEVEL`, `BEGIN BATCH` / `END BATCH` |
| **Isolation levels** | `READ_UNCOMMITTED` (default), `READ_COMMITTED`, `REPEATABLE_READ`, `SERIALIZABLE` — see [Development Status](#development-status) for semantics notes |
| **Indexes** | 10 types: `BTREE`, `UNIQUE`, `HASH`, `UNIQUE CLUSTERED`, `COMPOSITE`, `COVERING`/`INCLUDE` (+ `AVRO` for Avro storage), `BITMAP` (WAH compression), `GIN` (JSONB/ARRAY), `FTS` (inverted), + MVCC `VisibilityMap` fast path for index-only scans |
| **Meta** | `SHOW TABLES`, `SHOW CREATE TABLE`, `SHOW CREATE INDEXES`, `BULK STATUS` |
| **Admin** | `EXPLAIN [ANALYZE] [VERBOSE]` (CBO access paths + MV rewrite + runtime stats), `ANALYZE TABLE` (statistics), `VACUUM`, `VACUUM TABLE`, `ALTER STATUS`, `FLUSH CACHE`, `SET max_parallel_workers`, `/* MAX_ROWS=N */` hint |
| **Prepared statements** | Server-side (`?`-placeholders, LRU plan cache) |
| **Server-side cursors** | `OPEN_CURSOR`, `FETCH_CURSOR`, `CLOSE_CURSOR` |
| **Storage backends** | `in_memory` (default), `csv`, `tsv`, `jsonl` (streaming + block + delta), `avro` (58-class subsystem) |
| **Compression codecs** | `zstd`, `lz4`, `snappy` (CSV/TSV/JSONL); `BZip2`, `Deflate`, `Snappy optimized`, `ZStandard` (AVRO) |
| **Crash recovery** | ARIES (Analysis → Redo → Undo), segmented WAL, group commit, async writer, 4 fsync policies, WAL archiver, checkpoint manager |
| **Concurrency** | MVCC (tuple-level), SSI `ConflictDetector`, `LockManager` (5 modes IS/IX/S/X/SIX), `WaitForGraph` deadlock detector (daemon), `LockTimeoutManager`, `SavepointManager` + nested stack |
| **Online ALTER** | `ALGORITHM=DEFAULT/COPY/INPLACE` + `LOCK=NONE/SHARED/EXCLUSIVE`, `DualWriteCoordinator`, `ALTER STATUS` monitoring, `Database.cancelAlter()` |
| **Security** | RBAC (8 actions, users, roles, tenants), `Authenticator` + `PasswordHasher` (constant-time), `Session`/`SessionToken`, async `AuditLogger` (bounded queue + 90-day retention + gzip archive), Row-Level Security (`CREATE POLICY`, PERMISSIVE/RESTRICTIVE, `BYPASSRLS`, `current_tenant()`), column-level privileges + masking policies, TDE (AES-256-GCM pages, KMS/Vault keys, rotation) |
| **TLS** | TLS 1.3/1.2 AEAD-only, mTLS (`none`/`request`/`require`), SNI multi-tenant (per-hostname keystore) |
| **Network** | Binary protocol v2 (DSEL magic, CRC32, 21 message types), ZSTD/GZIP wire compression, legacy v1 protocol on port 5440 (deprecated, scheduled for removal); libpq protocol (port 5432) with SCRAM-SHA-256 for psql/JDBC/Python/Node/Go/Rust clients |
| **Backup** | `PhysicalBackup` + `PhysicalRestore` (with `BackupManifest` JSON + checksums), `IncrementalBackup` (page-level CRC delta + parent-linked manifest), `BackupScheduler` (5-field cron, default daily 02:00), `AvroBackupManager` + `AvroRestoreManager` |
| **Monitoring** | 9 JMX MBeans (`diesel:type=...`), `QueryProfiler` with per-phase breakdown (parse/plan/execute/sort), slow query log; `MetricsRegistry` (lock-free `LongAdder` counters, bucketed p50/p95/p99 histograms), `PrometheusExporter` + `MetricsHttpServer` on `/metrics` (port 9090), `HealthCheck`/`LivenessCheck`/`ReadinessCheck` on `/health`/`/health/live`/`/health/ready` |
| **Query optimizer** | Adaptive (`QueryOptimizer`) with LRU plan cache + fingerprint normalization + replan threshold, **plus a full cost-based optimizer** (`diesel.optimizer`, 27 classes): `StatisticsCollector`, `ColumnStatistics` + `Histogram`, `CostEstimator`, `JoinCostModel`, `JoinOrderEnumerator`, `PredicatePushDown`, `SubqueryUnnester`, `SeqScanPath`/`IndexScanPath`/`BitmapScanPath`, `CteMaterializationPlanner`, `PlanCache`, `AdaptiveJoinExecutor` (runtime hash ↔ nested-loop switching), `RuntimeStatisticsCollector` (actual vs estimated + auto-ANALYZE), `PlanFeedback` (persistent cardinality corrections), `ParallelCostModel` |
| **Vectorized execution** | Columnar `Batch` + SIMD filter/project/expressions/aggregate/group-by via `jdk.incubator.vector` (`executor.mode = row|vectorized`); opt-in parallel scan + parallel aggregation + adaptive/partition-aware parallelism (`parallel_scan.enabled`, `max_parallel_workers`) |
| **Aggregates** | `COUNT`, `MIN`, `MAX`, `AVG`, `SUM` — SIMD-vectorized via `jdk.incubator.vector` |
| **Schema versioning** | `SchemaVersion` (immutable), `SchemaVersionRegistry` (bounded history + pin-based protection), `AlterAlgorithm` enum, `AlterLockMode` enum |
| **CLI** | `CliRepl` interactive REPL with `HELP`, `DUMP`, `BACKUP`, `PHYSICAL-RESTORE`, `RESTORE` meta-commands; interactive login/password prompt via `System.console().readPassword()` (no echo), piped-stdin fallback |
| **Replication** | Physical streaming (WalSender/WalReceiver on `replication.port` 5433, PostgreSQL standby convention), replication slots (`ReplicationSlotRegistry`), synchronous standby ACK (`replication.role = standby` + `WITH (sync=true)`), logical CDC via `LogicalDecoder` + `CREATE PUBLICATION`/`CREATE SUBSCRIPTION`, **Raft consensus** (`RaftNode`, `RaftLog`, `RaftState`, `RaftNetwork`, leader election, quorum) |
| **PITR** | `PitrManager` + `PointInTimeRecovery` — recovery via commit-timestamped WAL replay (RECOVERY_TARGET_TIME) |
| **Checksummed pages** | `CRC32C` (hardware-accelerated), `ChecksummedPage` with corruption detection, `PageValidator`, background `PageScrubber` + `CheckpointStrategy` (sharp/fuzzy) |
| **Full-text search** | `diesel.fts` (13 classes): `Tokenizer`, Snowball-style stemmers (Porter2 EN + Snowball RU), stop-word lists (en/ru), `TsVector`/`TsQuery`, inverted `FullTextIndex`, `CREATE FTS INDEX`, `MATCH`/`AGAINST` (boolean + phrase), Okapi BM25 scoring, `ORDER BY relevance`, `snippet()` highlighter |
| **JSONB** | `JSONB` column type, `->`/`->>`/`@>`/`?` operators, `jsonb_set`, GIN index |
| **Extended types** | `UUID` v4/v7 (`gen_random_uuid()`, `uuidv7()`), `ARRAY` (`&&`/`@>`/`<@`/`||` + GIN), `ENUM` (`CREATE TYPE` + persistence), `INTERVAL` literals/arithmetic, `INET`/`CIDR` (containment + subnet ops), `BIT`/`BIT VARYING` (bitwise ops) |
| **Stored functions** | `CREATE FUNCTION`/`DROP FUNCTION`, overloads, IMMUTABLE/STABLE/VOLATILE with parse-time inlining, expression indexes on function results, TABLE-returning functions in `FROM`, named/default args, `generate_series` |
| **Sharding & 2PC** | `CREATE SHARDED TABLE` + `ShardMap`, distributed query planner (push-down, fan-out merge, distributed aggregates/joins), 2PC coordinator (persistent log, startup recovery, timeouts, retries, heuristic resolution) |
| **Row-Level Security** | `CREATE POLICY`/`DROP POLICY`, `ENABLE ROW LEVEL SECURITY`, PERMISSIVE/RESTRICTIVE, `BYPASSRLS`, `current_tenant()`, `SET ROLE`; column-level `GRANT`/`REVOKE` + masking policies |
| **TDE** | AES-256-GCM page cipher + sidecar IV/tag, file/KMS/Vault master-key providers, background key rotation, per-tablespace encryption, AES-GCM WAL segments |
| **Drivers** | JDBC (`diesel-jdbc`, Hibernate-compatible `DatabaseMetaData`), Python (`diesel-python`, psycopg2-compatible asyncio + sync), Node.js (`diesel-node`, pg-compatible Promise/async), Go (`diesel-go`, `database/sql` + lib/pq-style), Rust (`diesel-rs`, tokio-postgres-style) |
| **BufferPool O(1)** | `LruEvictionPolicy` with unpinned-page queue (O(1) eviction under pinned-head), `CatalogTable` with LinkedHashMap name index (O(1) getTableSchema/dropTableSchema), `BufferPool` LinkedHashSet dirty-page index (O(1) getDirtyPageCount/flushDirtyMatching), inverse position-to-rowId maps in `DelimitedIndexManager`/`JsonlIndexManager` (O(1) instead of O(R) entry-set scan) |

### 🚧 In Active Development (planned for v4.0.0)

- Geo / spatial types (PostGIS-equivalent)
- BLOB / CLOB / BINARY / TEXT / VARCHAR / DECIMAL(p,s) / NUMERIC / TIMESTAMP / TIME / MAP column types (`JSONB`, `ARRAY`, `ENUM`, `UUID`, `INTERVAL`, `INET`, `BIT` are already implemented)
- `EXISTS` / `ANY` / `ALL` / `SOME` subqueries, `BETWEEN`, `CASE` expression, `CAST`, regex operators (`~`, `REGEXP`), `STDDEV`/`VARIANCE`/`GROUP_CONCAT`, `COUNT(DISTINCT x)`
- Logical replication auto-failover (Patroni-equivalent) — physical streaming + sync standby + slots + Raft consensus are already implemented
- Connection pooling (server-side PgBouncer-equivalent)
- Parallel single-query execution beyond scan/aggregation (parallel joins, work-stealing)
- `LogicalDump` / `LogicalRestore` (currently stubs), `TablespaceRegistry` multi-tablespace
- `TupleVisibility` proper RC vs RR vs SERIALIZABLE semantics; default isolation switch to `READ_COMMITTED`

See [§ Roadmap](#roadmap) for the full list of planned features.

---
## Architecture

```mermaid
flowchart TB
    subgraph Client["Client layer"]
        Cli["CliRepl (REPL)"]
        DbClient["DatabaseClient<br/>binary v2 wire protocol"]
    end

    subgraph Server["Server layer"]
        DbServer["DatabaseServer<br/>port 3306, pool 100"]
        Legacy["LegacyProtocolAdapter<br/>port 5440 (DEPRECATED)"]
        Libpq["LibpqServer<br/>port 5432 (SCRAM-SHA-256)"]
        Auth["Authenticator + RBAC"]
        Audit["AuditLogger (async)"]
    end

    subgraph Drivers["Drivers (separate modules)"]
        JDBC["diesel-jdbc<br/>(Hibernate-compatible)"]
        Py["diesel-python (psycopg2)"]
        Node["diesel-node (pg)"]
        Go["diesel-go (database/sql)"]
        Rust["diesel-rs (tokio-postgres)"]
    end

    subgraph SQLLayer["SQL Layer"]
        Cte["CTE engine<br/>CteRegistry, RecursiveCteIterator,<br/>MaterializationHint"]
        Window["Window functions<br/>ROW_NUMBER / RANK / LAG / LEAD,<br/>frames + AggregateOver"]
        SetOp["Set operations<br/>UNION / INTERSECT / EXCEPT<br/>+ precedence"]
        Views["Views + Materialized Views<br/>ViewExpander, DML rewrite,<br/>CheckOption, Refresh policies"]
        Triggers["Triggers<br/>BEFORE/AFTER row,<br/>FOR EACH STATEMENT"]
        Constraints["Constraints<br/>FK + CASCADE, CHECK,<br/>NOT NULL, DEFAULT"]
        Partition["Partitioning<br/>Range / List / Hash,<br/>Pruner, Exchange, Subpartition"]
        FTS["Full-text search<br/>InvertedIndex, MATCH/AGAINST,<br/>BM25, snippet(), GIN"]
    end

    subgraph Optimizer["Query Optimizer"]
        Adaptive["QueryOptimizer (adaptive)<br/>+ QueryCache (AST)"]
        CBO["Cost-Based Optimizer<br/>CostEstimator, JoinCostModel,<br/>JoinOrderEnumerator, PredicatePushDown,<br/>SubqueryUnnester"]
        Stats["StatisticsCollector<br/>+ Histograms (ANALYZE TABLE)"]
        Runtime["RuntimeStats + PlanFeedback<br/>(auto-ANALYZE, cardinality<br/>corrections, ParallelCostModel)"]
        PlanCache["PlanCache (LRU)"]
        Profiler["QueryProfiler (JMX)"]
    end

    subgraph Executor["Executor"]
        Select["SelectQuery executor<br/>(joins, subqueries, window<br/>+ set-operation plumbing)"]
        JoinExec["Join executors<br/>FullOuterJoin, LateralJoin,<br/>CrossApply, OuterApply,<br/>AdaptiveJoin (hash/loop switch)"]
        AvroExec["AvroQueryExecutor"]
        Agg["AggregateFunctions (SIMD)"]
        VecExec["Vectorized executor<br/>Batch + SIMD filter/project/<br/>aggregate/group-by"]
        ParExec["Parallel executor<br/>RangeSplitter, ParallelScanExecutor,<br/>GatherNode, parallel aggregation"]
        BitmapExec["BitmapScanExecutor<br/>+ IndexOnlyScanExecutor"]
    end

    subgraph Storage["Storage"]
        Factory["StorageFactory"]
        Backends["5 backends:<br/>InMemory / CSV / TSV / JSONL / AVRO"]
        Page["Page-based layer:<br/>Page + BufferPool (LRU, O_DIRECT)<br/>+ SlottedPageLayout + Defrag<br/>+ PageManager + CheckpointManager"]
        Catalog["CatalogTable (multi-page, page 0)"]
    end

    subgraph Tx["Transaction"]
        Transaction["Transaction + UndoLog"]
        TxTracker["TxStatusTracker"]
        TupleVis["TupleVisibility (MVCC)"]
        Conflict["ConflictDetector (SSI)"]
    end

    subgraph Concurrency["Concurrency"]
        LockMgr["LockManager (IS/IX/S/X/SIX)"]
        Deadlock["DeadlockDetector + WaitForGraph"]
        Savepoint["SavepointManager"]
    end

    subgraph WAL["WAL + ARIES"]
        WALMgr["WALManager (segmented)"]
        AsyncWriter["AsyncWALWriter + GroupCommitCoordinator"]
        ARIES["ARIESAlgorithm<br/>(Analysis → Redo → Undo)"]
    end

    subgraph Replication["Replication & HA"]
        WalSender["WalSender (master :5433)"]
        WalReceiver["WalReceiver (standby)"]
        Slots["ReplicationSlotRegistry"]
        Sync["Sync standby ACK"]
        Logical["LogicalDecoder + Publication/Subscription"]
        Raft["Raft consensus<br/>RaftNode / RaftLog / RaftState<br/>leader election + quorum"]
        Sharding["Sharding + 2PC<br/>ShardMap, DistributedQueryPlanner,<br/>TwoPhaseCommitCoordinator"]
        Pitr["PitrManager (PITR)"]
    end

    subgraph Checksum["Checksum"]
        CRC32C["CRC32C (hw-accelerated)"]
        CkPage["ChecksummedPage + PageValidator"]
        Scrubber["PageScrubber (background)"]
        CkStrategy["CheckpointStrategy (sharp/fuzzy)"]
    end

    subgraph Observability["Observability"]
        Metrics["MetricsRegistry<br/>(LongAdder + p50/p95/p99 histograms)"]
        Prom["PrometheusExporter<br/>/metrics on :9090"]
        Health["HealthCheck<br/>/health /live /ready"]
    end

    subgraph Security["Security"]
        RBAC["Privilege (8 actions)<br/>+ column-level GRANT/REVOKE + masking"]
        Rls["Row-Level Security<br/>CREATE POLICY, BYPASSRLS,<br/>current_tenant()"]
        Users["User + Role + TenantStore"]
        TLS["TLS 1.3/1.2 + mTLS + SNI"]
        TDE["TDE at rest<br/>AES-256-GCM pages + WAL segments,<br/>file/KMS/Vault keys, rotation"]
    end

    Client --> Server
    Drivers --> Libpq
    Server --> SQLLayer
    SQLLayer --> Optimizer
    Optimizer --> Executor
    Executor --> Storage
    Executor --> Tx
    Storage --> Page
    Storage --> Catalog
    Tx --> Concurrency
    Tx --> WAL
    Server --> Security
    Server --> Observability
    WAL --> Replication
    WAL --> Checksum
    Replication --> Pitr
    Checksum --> Page
```

### Main packages

| Package | .java files | Role |
|---|---|---|
| `diesel` (root) | 178 | Engine core: `Database`, `QueryParser`, `SelectQuery`, index classes, `Table`, `LibpqServer`, `DatabaseServer`, `DatabaseClient`, `CliRepl`, `VacuumManager`, query objects (`TruncateTableQuery`, `BulkInsertQuery`, `CopyQuery`, `CreateSequenceQuery`, `CreateFtsIndexQuery`, `CreateBitmapIndexQuery`, `CreateGinIndexQuery`, `CreateShardedTableQuery`, ...) |
| `diesel.optimizer` | 27 | Cost-based optimizer: `StatisticsCollector`, `CostEstimator`, `JoinCostModel`, `JoinOrderEnumerator`, `PredicatePushDown`, `SubqueryUnnester`, access paths, `PlanCache`, `AdaptiveJoinExecutor`, `RuntimeStatisticsCollector` + `PlanFeedback`, `ParallelCostModel`, `BitmapScanCostModel` |
| `diesel.executor` | 23 | Vectorized + parallel execution: columnar `Batch` + typed columns, `SimdAccelerator`, `VectorizedScan`/`Filter`/`Project`/`Expression`/`Aggregate`/`GroupBy`, `RowBatchAdapter`, `RangeSplitter`/`ParallelScanExecutor`/`GatherNode`, `ParallelAggregationExecutor`/`PartialAggregate`/`AggregateMerger`, `AdaptiveParallelismDecider`, `PartitionAwareParallelScan` |
| `diesel.cte` | 5 | CTE engine: `CommonTableExpression`, `CteRegistry`, `RecursiveCteIterator`, `RecursiveCteTerminator`, `MaterializationHint` |
| `diesel.window` | 15 | Window functions: ranking (`RowNumber`, `Rank`, `DenseRank`, `Ntile`), navigation (`Lag`, `Lead`, `FirstValue`, `LastValue`, `NthValue`), `AggregateOverFunction`, frame evaluation |
| `diesel.setop` | 10 | `UNION`/`INTERSECT`/`EXCEPT`: query objects, streaming `SetOperationExecutor`, precedence, parser |
| `diesel.join` | 4 | `FullOuterJoinExecutor`, `LateralJoinExecutor`, `CrossApplyExecutor`, `OuterApplyExecutor` |
| `diesel.constraint` | 22 | `ForeignKeyConstraint`, `CheckConstraint`, `NotNullConstraint`, `CascadeExecutor`, `ValidateConstraintQuery`, `DropConstraintQuery`, `DependencyChecker` |
| `diesel.view` | 14 | `CreateViewQuery`, `ViewRegistry`, `ViewExpander`, `ViewDmlRewriter`, `UpdatableViewChecker`, `CheckOptionValidator`, `ViewDependencyChecker` |
| `diesel.materializedview` | 10 | `CreateMaterializedViewQuery`, `MaterializedViewManager`/`Refresher`/`RefreshScheduler`/`DeltaJournal`, CBO `QueryRewriter`, `RefreshPolicy` |
| `diesel.trigger` | 8 | `Trigger`, `TriggerManager`, `TriggerExecutor` (BEFORE/AFTER row + statement), `CreateTriggerQuery`, `DropTriggerQuery` |
| `diesel.partition` | 8 | `PartitionManager`, `RangePartition`, `ListPartition`, `HashPartition`, `PartitionPruner`, `PartitionExchange`, subpartitioning |
| `diesel.fts` | 13 | Full-text search: `Tokenizer`, `Stemmer` (Porter2 EN / Snowball RU), `StopWords`, `TsVector`/`TsQuery`/`TsQueryParser`, `InvertedIndex`, `FullTextIndex`, `Bm25Calculator`/`RelevanceScorer`, `Highlighter`, `FtsPredicate` |
| `diesel.jsonb` | 5 | JSONB: `JsonbSql` (operator evaluation), `JsonbPredicate`, `JsonbProjection`, `JsonbGinIndex`, `JsonbSetExpression` |
| `diesel.types` | 11 | Extended types: `JsonbType`/`JsonbValue`, `ArrayType`, `EnumType`, `IntervalType`, `UuidType`, `InetType`/`CidrType`, `BitType`/`BitVaryingType`, `TypeOperatorSql` |
| `diesel.function` | 15 | Stored functions: `FunctionRegistry` (overloads), `CreateFunctionQuery`/`DropFunctionQuery`, `FunctionVolatility`, `FunctionInliningRewriter`, `TableReturningFunction`, named/default args |
| `diesel.expression` | 15 | Expression engine: `FunctionExpression` (incl. `NEXTVAL`), `ExpressionParser`, `EXCLUDED.col` references, evaluators |
| `diesel.index` | 7 | Index contracts + bitmap scan: `CoveringIndex`, `IndexOnlyScanExecutor`, `BitmapIndex`, `BitmapOperations`, `BitmapScanExecutor`, `CompressedBitmap`, `WahCompressor` |
| `diesel.mvcc` | 1 | `VisibilityMap` — per-table committed-page fast path for MVCC visibility |
| `diesel.sequence` | 3 | Standalone sequences: `Sequence`, `SequenceCache`, `SequenceFunctionSelectQuery` |
| `diesel.sharding` | 14 | Sharding: `ShardMap`/`ShardRouter`/`ShardPlacement`, `DistributedQueryPlanner`/`DistributedJoinPlanner`/`DistributedAggregate`, `BroadcastJoinExecutor`, `ColocatedJoinChecker`, `ResultMerger` |
| `diesel.tx` | 10 | Two-phase commit: `TwoPhaseCommitCoordinator`, `CoordinatorLog`/`CoordinatorState`, `ParticipantVote`/`TransactionParticipant`, `TwoPcTimeoutManager`, heuristic resolution |
| `diesel.bulk` | 13 | Bulk loading: `BulkLoader`/`BulkInsertQuery`/`BulkStatusQuery`, `BulkBatchCommitter`/`BulkErrorHandler`/`BulkProgressReporter`, CSV/JSONL/AVRO readers, `CopyFromExecutor`/`CopyToExecutor`/`CopyOptions` |
| `diesel.cache` | 4 | SELECT result cache: `QueryResultCache`, `CacheKey`, `CachedResult`, `CacheInvalidator` |
| `diesel.array` | 2 | SQL `ARRAY`: `ArraySql` (operators), `ArrayGinIndex` |
| `diesel.benchmarks` | 16 | TPC benchmarks: TPC-C (`TpcCWorkload`, ACID checker, tpmC), TPC-H (22 queries, SF=1 streaming generator, reference verifier), `BenchmarkMetrics`/`BenchmarkReportGenerator` |
| `diesel.storage` | 143 | `StorageFactory`, `RowStorage` interface, all 5 backends, `CompressionFactory` |
| `diesel.storage.avro` | 58 | AVRO subsystem: `AvroRowStorage`, `AvroBackupManager`, `AvroRecoveryManager`, `AvroBloomFilter`, `SchemaEvolutionManager`, `AvroTypeMapper` (UUID/ARRAY/ENUM/MAP), etc. |
| `diesel.storage.page` | 32 | Page-based: `Page`, `BufferPool`, `PageManager`, `SlottedPageLayout`, `CatalogTable` (multi-page), `PageScrubber`, `AdaptiveFlushStrategy`, `AtomicFileWriter`, `O_DIRECT_BufferPool`, JMX MBeans |
| `diesel.storage.json` | 15 | Streaming JSON (library-neutral): `JsonStreamParser`, Jackson/Gson adapters |
| `diesel.storage.tablespace` | 3 | `Tablespace` + `TablespaceFile` + `TablespaceRegistry` (in development) |
| `diesel.net` | 53 | `WireProtocol`, `MessageType`, TLS handlers, compression handshake — `net.messages` 37 (wire v2 message+codec pairs, 21 message types), `net.libpq` 4 (libpq protocol, `ScramSha256`) |
| `diesel.security` | 57 | RBAC (`Privilege`, `User`, `Role`, `TenantStore`), `Authenticator`, `AuditLogger`; `security.rls` 8 (policies, `RlsApplier`, `BypassRlsChecker`), `security.column` 8 (column grants, masking policies), `security.tde` 17 (`TdeCipher`, KMS/Vault providers, `KeyRotationManager`, `WalCipher`) |
| `diesel.wal` | 20 | `WALManager`, `WALSegment`, `AsyncWALWriter`, `GroupCommitCoordinator`, `WALArchiver` |
| `diesel.recovery` | 20 | ARIES: `ARIESAlgorithm`, `AnalysisPhase`, `RedoPhase`, `UndoPhase`, `SharpCheckpoint`/`FuzzyCheckpoint`, `CheckpointStrategy`, `PointInTimeRecovery`/`PitrManager` |
| `diesel.concurrency` | 22 | `LockManager`, `DeadlockDetector`, `WaitForGraph`, `ConflictDetector`, `SavepointManager`, deadlock-prevention policies (wait-die / wound-wait / no-wait) |
| `diesel.backup` | 14 | `DieselBackup`, `PhysicalBackup`, `IncrementalBackup`, `BackupScheduler` (cron), `LogicalDump` (in development), `BackupManifest` |
| `diesel.replication` | 32 | `WalSender`/`WalReceiver`, `ReplicationSlot`/`ReplicationSlotRegistry`, `HotStandbyHandler`, `LogicalDecoder`/`Publication`/`Subscription`/`StreamingApplier` + **`replication.raft` 16 classes** (`RaftNode`, `RaftLog`, `RaftState`, `RaftNetwork`, election, messages) |
| `diesel.observability` | 15 | `MetricsRegistry` (lock-free `Counter`/`Gauge`/`Histogram`), `PrometheusExporter`, `MetricsHttpServer`, `HealthCheck`/`LivenessCheck`/`ReadinessCheck`, `HealthJson`, `AdminApi`/`AdminApiHandler` (web admin UI JSON API), `PlanNode` (EXPLAIN tree), `TraceStore` |
| `diesel.checksum` | 3 | `CRC32C` (hardware-accelerated), `ChecksummedPage`, `PageValidator` |
| `diesel.schema` | 5 | `SchemaVersion`, `SchemaVersionRegistry`, `AlterAlgorithm`, `AlterLockMode` |
| `diesel.logging` | 5 | Structured logging support |

**Totals: 842 main classes + 743 test classes ≈ 276,000 lines of code** (≈160K main + ≈116K test). Additionally: 5 separate driver modules in `drivers/` (JDBC, Python, Node.js, Go, Rust) and a Next.js admin UI in `admin-ui/`.

---
## Quick Start

### Requirements

- JDK 21+ (verified with JDK 21 LTS)
- Maven 3.9+ (or use Maven bundled with IntelliJ IDEA)

### Build from source

```bash
git clone https://github.com/Reider85/dieseldb.git
cd dieseldb

# Quick test (fast profile: smoke, query, index)
mvn -Pfast test

# Aggregated test suite (all tag groups)
mvn -Pall test

# Build JAR
mvn package

# Install to local Maven repository
mvn install
```

### Start server

```bash
# Linux/macOS
./start-server.sh

# Windows
start-server.bat
```

Default port: **3306** (binary protocol v2), legacy port: **5440** (deprecated Java Object Serialization — disable in production). The libpq endpoint starts on **5432**, metrics on **9090**.

### Connect via CLI client

```bash
# Linux/macOS
./start-client.sh

# Windows
start-client.bat
```

Interactive REPL prompt: `diesel> `

### Demo

A short terminal demo — connect with the CLI client, create a table, run DML, a window-function query and `EXPLAIN` (all output below is from a real session):

![DieselDB CLI demo](../assets/demo.gif)

### Embedded mode (in-process)

```java
import diesel.Database;
import diesel.DieselDatabase;

// Create in-memory database (default)
Database db = new Database();

// Or with persistent storage
Database db = new Database("/path/to/data/dir");

// Execute SQL
Object result = db.executeQuery("SELECT * FROM users WHERE age > 18", null);

// With explicit transaction
UUID txId = db.beginTransaction(IsolationLevel.READ_COMMITTED);
db.executeQuery("INSERT INTO users (name, age) VALUES ('Alice', 30)", txId);
db.executeQuery("UPDATE users SET age = 31 WHERE name = 'Alice'", txId);
db.executeQuery("COMMIT", txId);

db.close();
```

### Network mode (client-server)

```java
import diesel.DatabaseClient;

DatabaseClient client = new DatabaseClient("localhost", 3306, "admin", "password");
client.connect();

Object result = client.executeQuery("SELECT name, age FROM users WHERE active = TRUE");

// Prepared statement
String stmtId = client.prepareStatement("SELECT * FROM users WHERE age > ? AND name LIKE ?");
Object rs = client.executePrepared(stmtId, 18, "Al%");

// Server-side cursor
String cursorId = client.openCursor("SELECT * FROM large_table", 1000);
List<Map<String,Object>> batch = client.fetchCursor(cursorId);
client.closeCursor(cursorId);

client.disconnect();
```

---

## SQL Reference

### Supported data types

Core types (14) plus the extended type system:

```sql
CREATE TABLE users (
  id           INTEGER PRIMARY KEY,
  name         STRING,
  email        STRING,
  age          INTEGER,
  score        BIGDECIMAL,
  balance      BIGDECIMAL,
  active       BOOLEAN,
  user_code    STRING,
  created      DATETIME,
  created_ms   DATETIME_MS,
  uuid         UUID,           -- UUID v4/v7 + gen_random_uuid()/uuidv7()
  level        SHORT,
  byte_val     BYTE,
  long_val     LONG,
  float_val    FLOAT,
  double_val   DOUBLE,
  char_val     CHAR,
  seq_val      INTEGER SEQUENCE(seq1 1 1),

  -- extended types
  doc          JSONB,          -- ->, ->>, @>, ? operators + GIN index
  tags         ARRAY,          -- &&, @>, <@, || operators + GIN index
  status       ENUM('new','active','archived'),  -- CREATE TYPE persistence
  span         INTERVAL,       -- interval literals + arithmetic
  ip           INET,           -- INET/CIDR subnet operators
  flags        BIT,            -- BIT/BIT VARYING bitwise operators
  by           BIGDECIMAL DEFAULT 0 CHECK (by >= 0)
);
```

> 🚧 **Still planned for v4.0.0**: `VARCHAR`, `NVARCHAR`, `DECIMAL(p,s)`, `NUMERIC`, `TEXT`, `BLOB`, `CLOB`, `TIMESTAMP`, `TIMESTAMPTZ`, `TIME`, `MAP`, `GEOMETRY`. See [Roadmap](#roadmap).

### DDL

```sql
CREATE TABLE users (id INTEGER PRIMARY KEY, name STRING, age INTEGER);
DROP TABLE users;

-- Partitioned table (RANGE / LIST / HASH)
CREATE TABLE orders (
  id LONG PRIMARY KEY, created STRING, total LONG
) PARTITION BY RANGE (total);

-- Online ALTER TABLE with algorithm + lock specification
ALTER TABLE users ADD COLUMN email STRING ALGORITHM=INPLACE LOCK=NONE;
ALTER TABLE users DROP COLUMN age ALGORITHM=COPY LOCK=SHARED;
ALTER STATUS;  -- show running/finished COPY operations

-- Constraints
ALTER TABLE orders ADD CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users (id);
ALTER TABLE users ADD CHECK (age >= 0) NOT VALID;   -- then VALIDATE CONSTRAINT
ALTER TABLE users DROP CONSTRAINT fk_user;

-- Indexes (6 types)
CREATE INDEX idx_name ON users (name);
CREATE UNIQUE INDEX idx_email ON users (email);
CREATE HASH INDEX h_code ON users (user_code);
CREATE UNIQUE CLUSTERED INDEX pk_id ON users (id);
CREATE COMPOSITE INDEX idx_age_name ON users (age, name);
CREATE COVERING INDEX idx_cover ON users (age) COVERING (name, email);

-- Views
CREATE VIEW v_active AS SELECT id, name FROM users WHERE active = TRUE;
CREATE OR REPLACE VIEW v_active AS SELECT id, name, age FROM users WHERE active = TRUE;
DROP VIEW v_active;

-- Materialized views
CREATE MATERIALIZED VIEW mv_sales AS
  SELECT dept, SUM(amount) AS total FROM ts_agg GROUP BY dept;
REFRESH MATERIALIZED VIEW mv_sales;
REFRESH MATERIALIZED VIEW mv_sales CONCURRENTLY;

-- Triggers
CREATE TRIGGER t_audit AFTER INSERT ON users
  FOR EACH ROW EXECUTE INSERT INTO audit_log (msg) VALUES ('new user');
DROP TRIGGER t_audit;

-- RBAC
CREATE USER alice PASSWORD 'secret' MUST CHANGE;
CREATE ROLE reader;
CREATE TENANT tenant1 SNI 'tenant1.example.com' KEYSTORE '/path/keystore.p12';
DROP TENANT tenant1;
GRANT SELECT, INSERT ON users TO reader;
GRANT ROLE reader TO alice;
REVOKE INSERT ON users FROM reader;
ALTER USER alice PASSWORD 'newsecret';

-- Sequences
CREATE SEQUENCE seq_order_id START 1000 CACHE 50;
SELECT NEXTVAL('seq_order_id'), CURRVAL('seq_order_id');
DROP SEQUENCE seq_order_id;

-- TRUNCATE / DROP INDEX
TRUNCATE TABLE orders;                 -- O(1) bulk clear, sequence reset, minimal WAL
DROP INDEX idx_name;                   -- transactional, dependency-checked

-- Stored functions (SQL-only bodies)
CREATE FUNCTION add_tax(amount BIGDECIMAL) RETURNS BIGDECIMAL
  LANGUAGE SQL IMMUTABLE AS 'amount * 1.2';
SELECT add_tax(price) FROM products;

-- Full-text search
CREATE FTS INDEX ON documents (body);
SELECT id, SNIPPET(body, 'diesel', 40) FROM documents
WHERE MATCH(body) AGAINST('diesel & recovery')
ORDER BY relevance DESC;

-- Row-Level Security
ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON orders
  USING (tenant_id = current_tenant());
CREATE POLICY recent_orders ON orders
  FOR SELECT RESTRICTIVE USING (created > '2026-01-01');

-- Sharding + 2PC
CREATE SHARDED TABLE events (id LONG PRIMARY KEY, region STRING)
  WITH (sharding_key = region, shard_count = 4, nodes = 'localhost:3306');
-- the distributed planner pushes WHERE down, merges results and
-- distributes JOINs/aggregates; multi-shard writes go through 2PC

-- JSONB operators
SELECT doc->'address'->>'city' AS city FROM users WHERE doc @> '{"role": "admin"}';
UPDATE users SET doc = jsonb_set(doc, '{age}', '31') WHERE id = 1;
```

### DML

```sql
INSERT INTO users (id, name, age) VALUES (1, 'Alice', 30);
INSERT INTO users (id, name, age) VALUES (2, 'Bob', 25), (3, 'Carol', 28);
INSERT INTO archive SELECT * FROM users WHERE active = FALSE;

-- Upsert (ON CONFLICT)
INSERT INTO users (id, name, age) VALUES (1, 'Alice', 31)
  ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, age = EXCLUDED.age;
INSERT INTO users (id, name) VALUES (4, 'Dave') ON CONFLICT DO NOTHING;

-- RETURNING
INSERT INTO users (id, name, age) VALUES (5, 'Eve', 40) RETURNING id, name;
UPDATE users SET age = 41 WHERE id = 5 RETURNING id, age;
DELETE FROM users WHERE id = 5 RETURNING id;

UPDATE users SET age = 31 WHERE name = 'Alice';
DELETE FROM users WHERE id = 2;

-- Bulk loading
TRUNCATE TABLE staging;
BULK INSERT INTO staging FROM 'data/import.csv'
  WITH (BATCH SIZE 5000, ON ERROR = continue, INDEXES = deferred);
BULK STATUS;   -- progress of running/last bulk load

-- PostgreSQL COPY (psql \copy works over libpq)
COPY users TO 'data/users.csv' WITH (FORMAT csv, HEADER true);
COPY staging FROM 'data/staging.tsv' WITH (FORMAT tsv);
```

### DQL

```sql
-- WHERE with 11 operators
SELECT name, age FROM users
WHERE age >= 18
  AND name LIKE 'Al%'
  AND user_code IN ('A1', 'A2', 'A3')
  AND email IS NOT NULL
ORDER BY age DESC, name ASC
LIMIT 50 OFFSET 10;

-- JOIN types: INNER, LEFT/RIGHT/FULL OUTER, CROSS, plus LATERAL and APPLY
SELECT u.name, o.id
FROM users u
INNER JOIN orders o ON o.user_id = u.id
LEFT OUTER JOIN payments p ON p.order_id = o.id
WHERE u.age > 18;

-- LATERAL JOIN (correlated subquery in FROM)
SELECT u.name, top_o.total
FROM users u,
LATERAL (SELECT total FROM orders WHERE user_id = u.id ORDER BY total DESC LIMIT 1) top_o;

-- Aggregates
SELECT name, COUNT(*) AS order_count, SUM(o.total) AS total
FROM users u
INNER JOIN orders o ON o.user_id = u.id
GROUP BY u.name
HAVING COUNT(*) > 5
ORDER BY total DESC;

-- CTE (non-recursive)
WITH big AS (SELECT * FROM orders WHERE total > 1000)
SELECT u.name, b.total FROM users u INNER JOIN big b ON b.user_id = u.id;

-- Recursive CTE
WITH RECURSIVE tree AS (
  SELECT id, parent_id FROM nodes WHERE parent_id IS NULL
  UNION ALL
  SELECT n.id, n.parent_id FROM nodes n INNER JOIN tree t ON n.parent_id = t.id
)
SELECT * FROM tree;

-- Window functions
SELECT name, dept, amount,
       ROW_NUMBER() OVER (PARTITION BY dept ORDER BY amount DESC) AS rn,
       RANK() OVER (ORDER BY amount DESC) AS rnk,
       LAG(amount) OVER (ORDER BY id) AS prev_amount,
       SUM(amount) OVER (PARTITION BY dept
                         ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running
FROM orders;

-- Set operations
SELECT name FROM users WHERE age > 30
UNION
SELECT name FROM users WHERE active = TRUE
ORDER BY name;

-- Subqueries (scalar + IN-list)
SELECT name FROM users
WHERE id IN (SELECT user_id FROM orders WHERE total > 100);

-- Derived tables
SELECT t.name, t.cnt
FROM (
  SELECT name, COUNT(*) AS cnt
  FROM users
  GROUP BY name
) t
WHERE t.cnt > 1;
```

### Transactions

```sql
BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE;
INSERT INTO accounts (id, balance) VALUES (1, 100);
UPDATE accounts SET balance = balance - 50 WHERE id = 1;

-- Savepoints
SAVEPOINT before_critical;
UPDATE accounts SET balance = balance + 50 WHERE id = 1;
ROLLBACK TO SAVEPOINT before_critical;
RELEASE SAVEPOINT before_critical;

COMMIT;

-- Auto-commit toggle
SET AUTOCOMMIT = OFF;

-- Batch mode
BEGIN BATCH;
INSERT INTO logs (msg) VALUES ('msg1');
INSERT INTO logs (msg) VALUES ('msg2');
INSERT INTO logs (msg) VALUES ('msg3');
END BATCH;
```

### Meta & Admin

```sql
SHOW TABLES;
SHOW CREATE TABLE users;
SHOW CREATE INDEXES FROM users;

EXPLAIN ANALYZE SELECT * FROM users WHERE age > 18;
ANALYZE TABLE users;   -- collect column statistics for the CBO
VACUUM TABLE users;

-- Hint to override max result rows (default 1M)
SELECT /* MAX_ROWS=5000000 */ * FROM huge_table;
```

### Prepared statements & cursors (via wire protocol)

```java
// Server-side prepared statement (?-placeholders + LRU plan cache)
String stmtId = client.prepareStatement(
  "SELECT name, age FROM users WHERE age > ? AND name LIKE ?"
);
Object rs = client.executePrepared(stmtId, 18, "Al%");
client.closePrepared(stmtId);

// Server-side cursor (fetch in batches)
String cursorId = client.openCursor("SELECT * FROM huge_table", 1000);
List<Map<String,Object>> batch = client.fetchCursor(cursorId);
client.closeCursor(cursorId);
```

---
## Storage Backends

DieselDB supports 5 storage backends. The backend is a **global setting** via the `diesel.storage.type` system property or `storage.type` in `config.properties`:

| Backend | Description | Compression codecs |
|---|---|---|
| `in_memory` (default) | In-memory, List&lt;Map&gt;. Lost on JVM exit. | — |
| `csv` | CSV files + `.table` metadata. Per-table `.csv` + index files. | `none`, `zstd`, `lz4`, `snappy` |
| `tsv` | Tab-Separated Values, same structure as CSV. | Same as CSV |
| `jsonl` | Streaming JSONL with block manager + delta compaction + parallel loader (1310 LoC `JsonlRowStorage` + 1161 LoC `JsonlRowReader` + 1011 LoC `JsonlIndexManager` + 721 LoC `JsonlSchemaManager`). | Same + library-neutral JSON (Jackson/Gson adapters) |
| `avro` | AVRO storage with a full ecosystem: 58 classes including `AvroPrimaryKeyIndex`, `AvroBackupManager`, `AvroBloomFilter`, `AvroIntegrityChecker`, `SchemaEvolutionManager`, `SchemaConflictResolver`, `SchemaCompatibilityChecker`, `AvroTypeMapper`/`AvroArrayHandler`/`AvroEnumHandler` (UUID/ARRAY/ENUM at storage level). | `BZip2`, `Deflate`, `Snappy optimized`, `ZStandard` |

```properties
# config.properties
storage.type = jsonl
jsonl.compression.codec = zstd
jsonl.compression.level = 3
compression.threshold.bytes = 4096
```

### Page-based storage layer

For all backends, page-based storage is available via `diesel.storage.page`:

- `Page` (8K / 16K / 64K configurable)
- `PageHeader` (24/32-byte header + slot directory + free-slot stack for tombstone reuse)
- `SlottedPageLayout` (insert/delete/defrag)
- `BufferPool` (fixed-capacity, LRU eviction, pin/unpin)
- `LruEvictionPolicy` (O(1) eviction — stores only unpinned frames)
- `O_DIRECT_BufferPool` + `O_DIRECT_IO` (kernel-bypass I/O via `src/main/native`)
- `PageManager` (manages pages, owns BufferPool)
- `BufferPoolFlusher` (background flushing)
- `CheckpointManager` (background checkpoints)
- `CatalogTable` + `CatalogSchema` (multi-page production catalog, JSON-serialized)

---

## Transactions & MVCC

### Isolation levels

| Level | DieselDB semantics | Notes |
|---|---|---|
| `READ_UNCOMMITTED` | Dirty reads allowed | **Default** in `Database.java` |
| `READ_COMMITTED` | Snapshot isolation | 🚧 In `TupleVisibility`: semantics polishing planned (currently treated same as REPEATABLE_READ) |
| `REPEATABLE_READ` | Snapshot isolation | Implemented via `MvccReadContext` |
| `SERIALIZABLE` | Snapshot + SSI | SSI via `ConflictDetector`, semantics polishing planned |

### MVCC implementation

- `Transaction` — UUID + `snapshotTxid` + `snapshotCsn` + `modifiedTables` (CoW on first DML) + `UndoLog` (with spill-to-disk)
- `TxStatusTracker` — `ACTIVE`/`COMMITTED`/`ABORTED` + commit CSN (monotonic)
- `RowVersionMeta` — `xmin` (creator txid), `xmax` (deleter txid), `commandId`, `committedValues` (pre-image)
- `TupleVisibility` — MVCC visibility logic per isolation level
- `MvccReadContext` — ThreadLocal reader context (auto-commit reader / explicit tx / batch tx)
- `VacuumManager` — dead-row GC (auto-vacuum background run, JMX MBean)

### Concurrency primitives

- `LockManager` — 5 modes (`IS`, `IX`, `S`, `X`, `SIX`), `LockCompatibility` bit-mask checking, resources as strings (`"table:USERS"`, `"row:USERS#42"`)
- `DeadlockDetector` — daemon thread `"diesel-deadlock-detector"`, periodic wait-for graph scan, cycle detection, victim selection (least work loses)
- `WaitForGraph` — `Map<Long, Set<Long>>` adjacency, DFS cycle detection
- `LockTimeoutManager` — timeout-based abort (`lock.timeout.ms`)
- `ConflictDetector` — SSI for SERIALIZABLE: read/write sets per tx, victim = writer committing last, throws `SerializationFailureException`
- `SavepointManager` + `NestedSavepointStack` — partial rollback (`SAVEPOINT` / `ROLLBACK TO SAVEPOINT` / `RELEASE SAVEPOINT`, prompt4 #26)
- `UndoLog` with spill-to-disk — `InsertUndo`, `UpdateUndo`, `DeleteUndo`

---

## Indexes

10 index types (core classes in the root package `diesel`, bitmap/FTS/GIN executors in `diesel.index`, `diesel.fts`, `diesel.jsonb`):

| Type | Class | Usage |
|---|---|---|
| **BTree** | `BTreeIndex` (820 LoC) | Secondary B-tree index, parallel scan via `ForkJoinPool` |
| **BTreeClustered** | `BTreeClusteredIndex` | Unique clustered B-tree over PK, physical row order follows key order |
| **CompositeBTree** | `CompositeBTreeIndex` | Multi-column B-tree, exact lookup + prefix lookup for leading columns |
| **CoveringBTree** | `CoveringBTreeIndex` | Index-only scans (if SELECT-columns ⊂ covering set); `COVERING (...)` and SQL-standard `INCLUDE (...)` are equivalent syntaxes |
| **Hash** | `HashIndex` | `ConcurrentHashMap<Object, Set<Integer>>`, O(1) exact lookup, no range |
| **Unique** | `UniqueIndex` | `Map<Object, Integer>`, 1:1 mapping, duplicates throw `IllegalStateException` |
| **Bitmap** | `diesel.index.BitmapIndex` | In-house WAH (Word-Aligned Hybrid) compression, per-value bitsets + dedicated NULL bitmap, `CREATE BITMAP INDEX`; `BitmapScanExecutor` combines predicates with bitwise AND/OR/NOT; the CBO (`BitmapScanCostModel` + cardinality gate) selects bitmap vs B-tree and builds combined plans |
| **GIN** | `diesel.jsonb.JsonbGinIndex`, `diesel.array.ArrayGinIndex` | Inverted index over JSONB documents and ARRAY columns |
| **FTS** | `diesel.fts.FullTextIndex` | Inverted full-text index (`CREATE FTS INDEX`), boolean/phrase `MATCH`/`AGAINST`, BM25 scoring, `snippet()` |
| **BloomFilter** | `BloomFilter` | Bloom filter optimization (used by `AvroBloomFilter` for storage) |

For AVRO storage: `AvroPrimaryKeyIndex` (860 LoC) + `AvroSecondaryIndexManager`.

The CBO chooses between `SeqScanPath`, `IndexScanPath` and `BitmapScanPath` using collected statistics; `IndexOnlyScanExecutor` materializes covered values with zero heap reads, backed by a per-table MVCC `VisibilityMap` fast path (`visibility.map.enabled`).

---

## Online Schema Changes

DieselDB implements fully online `ALTER TABLE` via a 3-step roadmap (Prompts #37–39):

### Algorithms

```sql
-- DEFAULT: metadata-only, instant (for ADD COLUMN)
ALTER TABLE users ADD COLUMN email STRING ALGORITHM=DEFAULT;

-- COPY: background rewrite + atomic swap (for any structural change)
ALTER TABLE users ADD COLUMN age INTEGER ALGORITHM=COPY;

-- INPLACE: metadata-only for ADD, tombstone for DROP
ALTER TABLE users DROP COLUMN age ALGORITHM=INPLACE;
```

### Lock modes

```sql
-- NONE: no extra blocking (default)
ALTER TABLE users ADD COLUMN x STRING LOCK=NONE;

-- SHARED: writers blocked during ALTER window
ALTER TABLE users ADD COLUMN x STRING LOCK=SHARED;

-- EXCLUSIVE: readers + writers blocked during ALTER window
ALTER TABLE users ADD COLUMN x STRING LOCK=EXCLUSIVE;
```

### Implementation classes

| Class | Role |
|---|---|
| `diesel.schema.AlterAlgorithm` enum | `DEFAULT`, `COPY`, `INPLACE` |
| `diesel.schema.AlterLockMode` enum | `NONE`, `SHARED`, `EXCLUSIVE` |
| `diesel.AlterTableCopyAlgorithm` (Runnable) | Background copy process: Start → Background copy → Finalize → Rollback |
| `diesel.DualWriteCoordinator` | Write journal for online ALTER COPY: `RECORDING → SEALED → RECORDING → SEALED → DONE/ROLLED_BACK` |
| `diesel.AlterTableAddColumnQuery`, `AlterTableDropColumnQuery`, `AlterStatusQuery` | Query objects |
| `diesel.schema.SchemaVersionRegistry` | Bounded history + pinned versions, timeout-based killing |
| `diesel.schema.SchemaVersion` | Immutable point-in-time snapshot (columns + types + description) |
| `diesel.schema.PinnedSchema` | `AutoCloseable` pin handle |
| `Database.cancelAlter(String tableName)` | Cancel running COPY (rollback if before finalize) |

### Monitoring

```sql
ALTER STATUS;
-- Returns: TABLE_NAME, STATE, PROGRESS_PERCENT, ROWS_COPIED/ROWS_TOTAL, BARRIER_WAIT_MS, MESSAGE
```

> 🚧 Known limitation: `ALGORITHM=INPLACE` for `DROP COLUMN` with an index falls back to COPY.

---

## WAL & ARIES Recovery

### WAL subsystem (`diesel.wal`, 20 classes)

- `WALManager` (899 LoC) — segment files `wal-NNNN.log` (4-digit zero-padded, 1-based), monotonic LSN allocator + checkpoint persistence
- `WALSegment` (741 LoC) — single segment, header 24 bytes (v1) / 32 bytes (v2) + entries, CRC32C checksums
- `WALWriter` — single-writer thread with bounded queue + backpressure
- `AsyncWALWriter` — policy-aware with `FsyncPolicy` enum: `ALWAYS`, `GROUP`, `EVERYSEC`, `NONE`
- `GroupCommitCoordinator` — group commits up to 5 ms timeout or 64 group size (default)
- `WALArchiver` — local archive of old segments (gzip)
- `WALSegmentRotator`, `WALQueue`, `WALWriteRequest`, `WALEntry`, `WALFormat`, `WALConfig`

### WAL opcodes (`WALOpcode` enum)

```
BEGIN(0), INSERT(1), UPDATE(2), DELETE(3), COMMIT(4), ABORT(5),
TRUNCATE(6), CHECKPOINT(7), PAGE_IMAGE(8), SAVEPOINT(9), RELEASE_SAVEPOINT(10)
```

> 🚧 The `TRUNCATE` WAL opcode exists, but the SQL `TRUNCATE TABLE` statement is planned for addition (see [Roadmap](#roadmap)).

### ARIES Recovery (`diesel.recovery`, 20 classes)

Full ARIES implementation with three phases in canonical order:

1. **AnalysisPhase** — scans WAL from last checkpoint to end-of-log, rebuilds committed + active transaction sets
2. **RedoPhase** — replays each WAL record with `checkpoint.lastLSN < lsn <= lastLSN`. PAGE_IMAGE records (WALOpcode=8) restore after-image on page. COMMIT records are delivered to `MvccRedoSink`.
3. **UndoPhase** — reverses logical DML records of each still-active transaction (no COMMIT seen). Scans WAL segments in **reverse LSN order** (newest first).

| Class | Role |
|---|---|
| `diesel.recovery.ARIESAlgorithm` (public final) | Orchestrator: `static RecoveryResult recover(WALManager, PageManager, MvccRedoSink, MvccUndoSink)` |
| `diesel.recovery.AnalysisPhase` | Phase 1 |
| `diesel.recovery.RedoPhase` | Phase 2 |
| `diesel.recovery.UndoPhase` | Phase 3 (reverse LSN order) |
| `diesel.recovery.MvccRedoSink` + `MvccUndoSink` (interfaces) | MVCC integration (impl: `diesel.DatabaseRecoverySink`) |
| `diesel.recovery.CheckpointRecord` + `CheckpointPointerFile` | Checkpoint persistence (separate pointer file) |
| `diesel.recovery.SharpCheckpoint` + `FuzzyCheckpoint` + `CheckpointStrategy` + `CheckpointMode` | Checkpoint modes — quiescent (sharp) vs. concurrent (fuzzy), R3-014 |
| `diesel.recovery.PointInTimeRecovery` + `PitrManager` + `PitrResult` + `PitrSink` | PITR — commit-timestamped WAL replay to RECOVERY_TARGET_TIME (Prompt4 #43) |
| `diesel.recovery.RecoveryResult`, `AnalysisResult`, `RedoResult`, `UndoResult` | Immutable result objects |

Entry point: `diesel.RecoveryManager` (public final, JMX MBean `diesel:type=RecoveryManager`). Runs from `DatabaseServer.start()` strictly before accepting client connections. `Database.runRecovery()` is a public wrapper.

### Test coverage (25+ test classes)

`RecoveryIntegrationTest`, `RecoveryManagerTest`, `RecoveryWithLongTransactionTest`, `RecoveryPerformanceTest`, `RecoverySinglePassIOTest`, `AnalysisTest`, `AnalysisPerformanceTest`, `AnalysisCheckpointIsLinearTest`, `RedoTest`, `RedoPerformanceTest`, `UndoPhaseTest`, `UndoPhaseDescendingIterationTest`, `IdempotencyTest`, `CheckpointIntegrationTest`, `CheckpointPointerFileTest`, `CheckpointRecordTest`, `WALCrashRecoveryTest`, `WALManagerTest`, `WALWriterTest`, `WALWriterThroughputTest`, `WALBackpressureTest`, `WALEntryTest`, `WALFindSegmentIsLogNTest`, `WALReadByLsnIsOLogNTest`, `WALReadAllIsAlreadySortedTest`, `WALReadRangeOnlyRelevantSegmentsTest`, `WALReadRangeSkipNonOverlappingTest`, `WALReopenIndexAndLastLsnTest`, `SegmentRotationTest`, `AsyncWALWriterTest`, `GroupCommitCoordinatorTest`, `GroupCommitThroughputTest`, `DmlPayloadTest`, `RecoveryCacheLRUEvictionTest`.

---
## Network Protocol

### Binary protocol v2 (`diesel.net.WireProtocol`)

- Magic bytes: `"DSEL"` (ASCII)
- Version: 2
- `COMPRESSED_FLAG` for compressed frames
- Frame: `magic + header + payload + CRC32 footer`
- Unknown magic byte → `InvalidMessageException`
- Wrong version → reject

### 21 message types (`diesel/net/MessageType.java`)

```
QUERY(1), QUERY_RESULT(2),
PREPARE(3), EXECUTE_PREPARED(4), BATCH_QUERY(5), CLOSE_PREPARED(6),
OPEN_CURSOR(7), FETCH_CURSOR(8), CLOSE_CURSOR(9),
HEALTH_CHECK(10), HEALTH_CHECK_RESPONSE(11),
COMPRESSION_HANDSHAKE(12), COMPRESSION_HANDSHAKE_RESPONSE(13),
ERROR(14),
PREPARE_RESPONSE(15), CLOSE_PREPARED_RESPONSE(16),
OPEN_CURSOR_RESPONSE(17), FETCH_CURSOR_RESPONSE(18), CLOSE_CURSOR_RESPONSE(19),
AUTH(20), AUTH_RESPONSE(21)
```

37 message+codec classes in `diesel/net/messages/` (a Message+Codec pair per type).

### TLS hardening

| Class | Role |
|---|---|
| `diesel.net.TlsHandshakeHandler` | Per-connection TLS wrapping (lazy handshake — after accept, on first read in worker thread) |
| `diesel.net.SslContextFactory` | Keystore loading (PKCS12 / JKS) |
| `diesel.net.MutualTlsHandler` | Client-cert policy: `none` / `request` / `require` via `tls.client.auth` |
| `diesel.net.SniSelector` | SNI hostname → tenant keystore mapping (via `X509ExtendedKeyManager`) |
| `diesel.net.CipherSuiteWhitelist` | Allow-list: TLS 1.3 suites + ECDHE/DHE AES-GCM + CHACHA20-POLY1305. Disabled: SSLv3, TLS 1.0/1.1, static RSA/ECDH, CBC, RC4, 3DES, NULL/EXPORT |

### Wire compression

`diesel.net.CompressionHandshakeHandler` + messages `CompressionHandshakeMessage` / `CompressionHandshakeResponseMessage`:
- Algorithms: `ZSTD`, `GZIP` (client preference: ZSTD first, level 6, threshold 4096 bytes)

### Legacy protocol v1 (`diesel.LegacyProtocolAdapter`)

> 🚧 **DEPRECATED — scheduled for removal in Phase 2**

- Plain Java Object Serialization over socket
- Default port: **5440** (configurable via `legacy.port`, `0` = disabled)
- Frame format: `[marker: 0x00|0x01][length: i32][bytes]` (0x01 = GZIP-compressed Java-serialized objects)
- Disable in production: `legacy.port = 0`

### libpq protocol (`diesel.net.libpq` + `diesel.LibpqServer`)

Implemented at the v3 wire protocol level (PostgreSQL-compatible), allowing any standard PostgreSQL client to connect (`psql`, JDBC, psycopg2, pg, lib/pq, tokio-postgres). Prompt4 #54 + #55.

| Class | Role |
|---|---|
| `diesel.LibpqServer` | TCP listener (default port `5432`), `libpq.port = 0` disables it |
| `diesel.net.libpq.LibpqProtocol` | v3 wire framing: `Q` (SimpleQuery), `P`/`B` (Parse + Bind), `E` (Execute), `X` (Terminate), `S` (Sync), `T`/`D` (RowDescription + DataRow), `Z` (ReadyForQuery) |
| `diesel.net.libpq.LibpqMessage` + `LibpqMessageDecoder` | Message codecs (frontend + backend messages) |
| `diesel.net.libpq.ScramSha256` | SCRAM-SHA-256 authentication (RFC 7677): client-first → server-first (nonce + salt) → client-final → server-final |

```properties
# config.properties
libpq.port = 5432                 # 0 = disabled
libpq.auth.method = scram-sha-256 # only secure method supported
```

Supported psql meta-commands (Prompt4 #54): `\d`, `\dt`, `\l`, `\du`, `\dn`, `\di`, `\df`, `\dx`, `\conninfo`, `\q`. SELECT projection columns resolved server-side (Prompt4 #55 fix).

---

## Replication & HA

DieselDB implements a PostgreSQL-style replication stack (`diesel.replication`, 32 classes including Raft). Prompt4 #58, #61, #62, #43; R3-016.

### Roles

```properties
# Master (primary)
replication.role = master
replication.port = 5433           # PostgreSQL standby convention

# Standby (replica)
replication.role = standby
replication.upstream.host = primary.example.com
replication.upstream.port = 5433
```

### Physical streaming replication

- `WalSender` (master) — streams WAL records to subscribed standbys over `replication.port` (5433)
- `WalReceiver` (standby) — bootstraps from upstream master, applies WAL in read-only mode
- `WalSource` + `WalApplier` — WAL plumbing on the standby side
- `HotStandbyHandler` — read-only query dispatch on standby during catch-up

### Replication slots

- `ReplicationSlot` + `ReplicationSlotRegistry` — durable, named WAL retention per consumer (master does not drop WAL until standby ACKs)
- `ReplicationWire` — wire framing for slot create/drop/advance
- Survives master restart: slots persisted to disk

```sql
-- Logical replication (CDC) via Publication/Subscription
CREATE PUBLICATION my_pub FOR TABLE users, orders;
CREATE SUBSCRIPTION my_sub TO PUBLICATION my_pub
  CONNECTION 'localhost:5432' WITH (conflict_resolution = replace);
```

### Synchronous replication

- `replication.role = standby` + `WITH (sync = true)` — master waits for sync standby ACK before COMMIT returns
- 3 ACK modes: `off` (async), `request` (no wait), `require` (block on ack)
- `StreamingApplier` + `ReplicationApplyPipeline` — ordered apply on standby

### Logical replication (CDC)

- `Publication` (collection of tables + filter + ConflictResolutionStrategy)
- `Subscription` + `LogicalDecoder` — emit `LogicalChangeRecord` per row change
- `ReplicationRegistry` — top-level coordinator

### Raft consensus

`diesel.replication.raft` (16 classes, Prompt4 #62) provides the consensus layer for multi-node deployments and future failover automation:

- `RaftNode` — per-node state machine driver
- `RaftLog` — replicated log with term/index bookkeeping
- `RaftState` — follower / candidate / leader transitions
- `RaftNetwork` — node-to-node message transport
- `election/` — leader election with randomized timeouts; `messages/` — `RequestVote` / `AppendEntries` message types
- Quorum verified by tests: `RaftQuorumTest`, `RaftElectionTest`

> 🚧 Auto-failover wired on top of Raft (Patroni-equivalent) is on the roadmap.

### Sharding & distributed transactions

`diesel.sharding` (14 classes) + `diesel.tx` (10 classes):

- `CREATE SHARDED TABLE ... SHARD BY HASH (col) INTO N SHARDS` + `ShardMap`/`ShardRouter`/`ShardPlacement` — deterministic routing to remote nodes
- `DistributedQueryPlanner` — WHERE push-down to shards, fan-out merge (`ResultMerger`), distributed aggregates (`SUM`/`COUNT`/`MIN`/`MAX`/`AVG`/`GROUP BY`), distributed/broadcast joins with co-location checks
- `TwoPhaseCommitCoordinator` — `PREPARE`/`COMMIT PREPARED`/`ROLLBACK PREPARED` across shards with atomic all-or-nothing resolution, a persistent coordinator log (`CoordinatorLog`), startup recovery of in-doubt transactions, per-phase timeouts (`2pc.prepare.timeout.ms`/`2pc.commit.timeout.ms`), exponential-backoff retries and DBA heuristic resolution after `2pc.heuristic.after.ms`

### Point-in-time recovery (PITR)

- `PointInTimeRecovery` + `PitrManager` + `PitrSink` + `PitrResult` (in `diesel.recovery`)
- Recovery by `RECOVERY_TARGET_TIME` — replays commit-timestamped WAL until target timestamp
- Prompt4 #43

---

## Security: RBAC, TLS, Audit

### RBAC (`diesel.security`, 57 classes incl. RLS/column/TDE subpackages)

| Entity | Class | Description |
|---|---|---|
| Privilege | `Privilege` (immutable) | UUID id + roleName + `Action` enum + tableName (empty = database-wide) |
| Action enum | `Action` | 8 actions: `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `CREATE`, `DROP`, `ALTER`, `ADMIN` |
| User | `User` | User entity |
| Role | `Role` | Role entity |
| User storage | `UserStore` + `UserStoreBackend` | User storage with pluggable backend |
| Tenant storage | `TenantStore` + `TenantStoreBackend` | Multi-tenant (SNI-based) |
| Privilege cache | `PrivilegeCache` | Per-session cache |
| Exceptions | `RoleExistsException`, `RoleNotFoundException`, `UserExistsException`, `UserNotFoundException`, `AccessDeniedException`, `AuthException` | RBAC exceptions |

### Auth

| Class | Role |
|---|---|
| `Authenticator` (public final) | Verifies credentials via `PasswordHasher` (constant-time), opens `Session` with `SessionToken` (UUID) |
| `PasswordHasher` | Constant-time password verification |
| `Session` (public final) | userId, userName, token, mustChangePassword flag, sourceIp (default `"embedded"`) |
| `SessionToken` | UUID-based token |

Sessions stored in `ConcurrentHashMap<UUID, Session>`. The bootstrap `admin` account is created on first start and demands a password change at first login (Prompt4 #31, `CliRepl --reset-admin` resets it locally).

Wire messages: `AuthMessage` (type 20), `AuthResponseMessage` (type 21).

### Audit log

| Class | Role |
|---|---|
| `AuditLogger` (public final, async) | Bounded queue + single daemon thread. Producers hand records via non-blocking `offer`; a full queue drops the record + increments `droppedCount` (main query never blocks). Retention: rows older than `audit.retention.days` (default 90) archived to a gzip cold archive, then deleted |
| `AuditRecord` (immutable) | id, eventTime, userName, sourceIp, query, status (OK/ERROR), durationMs |
| `AuditBackend` (interface) | Pluggable backend |
| `AvroAuditLogger` (in `diesel.storage.avro`) | Structured audit for AVRO storage operations (pipe-delimited, AuditLevel, AuditCategory) |

Config: `audit.enabled` (default **false** — dev workloads pay nothing), `audit.retention.days` (90), `audit.queue.capacity` (10000), `audit.retention.interval.ms` (86400000), `audit.archive.dir` (`data/audit-archive`).

> `DIESEL_AUDIT_LOG` is protected from DROP (guard in `Database.dropTable` — all `diesel_*` system tables are protected).

### TLS

See [Network Protocol](#network-protocol). All production deployments should set:

```properties
tls.enabled = true
tls.keystore.path = /path/to/keystore.p12
tls.keystore.password = changeit
tls.keystore.type = PKCS12
tls.client.auth = require
tls.ca.path = /path/to/truststore.p12
```

Generate test keystore:
```bash
keytool -genkeypair -alias dieseldb -keyalg RSA -keysize 2048 \
  -storetype PKCS12 -keystore data/diesel-keystore.p12 -storepass changeit \
  -dname "CN=localhost" -ext "SAN=dns:localhost,ip:127.0.0.1"
```

### Row-Level Security (`diesel.security.rls`, 8 classes)

```sql
ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON orders USING (tenant_id = current_tenant());
CREATE POLICY readonly_archive ON orders FOR SELECT RESTRICTIVE USING (archived = FALSE);
DROP POLICY readonly_archive ON orders;
```

- Multiple policies per table: `PERMISSIVE` (OR-combined) + `RESTRICTIVE` (AND-combined), `FOR ALL` scope
- `RlsApplier` rewrites the query pipeline; `RlsRowValidator` re-checks visibility on DML
- `BYPASSRLS` role attribute, `current_tenant()` session function, `SET ROLE`

### Column-level privileges + masking (`diesel.security.column`, 8 classes)

```sql
GRANT SELECT (id, name) ON users TO analyst;
REVOKE SELECT (balance) ON users FROM analyst;
CREATE MASKING POLICY hide_salary ON employees COLUMN salary
  USING (case when current_user() = 'admin' then salary else '***' end);
```

`ColumnAccessChecker` enforces column grants in the query pipeline; `MaskingApplier` transparently masks values in result rows for non-privileged readers.

### TDE at rest (`diesel.security.tde`, 17 classes)

```properties
tde.enabled = true
tde.key.provider = file            # file | kms | vault
tde.key.file = data/master.key
tde.key.rotation.enabled = true    # background master-key rotation (90 days)
```

- AES-256-GCM page cipher with a sidecar IV/tag per page (`PageCipher`), buffer-pool cipher caching
- Master-key providers: `FileMasterKeyProvider` (passphrase-protected key file), `KmsMasterKeyProvider` (AWS-KMS-compatible endpoint), `VaultMasterKeyProvider` (HashiCorp Vault KV v2)
- `KeyRotationManager` + `RotatingTdeCipher` — background re-encryption with a `RotationJournal`
- Per-tablespace encryption policies (`tablespace.default.encryption`, `CREATE TABLESPACE ... ENCRYPTION`)
- `WalCipher` — AES-GCM-encrypted WAL segments (same master key)

---

## Backup & Restore

### `diesel.backup` (14 classes)

| Class | Status | Description |
|---|---|---|
| `DieselBackup` + `DieselRestore` | ✅ | CLI tools (`main(String[] args)`), commands: `backup`, `restore`, `--help`, `--version` |
| `PhysicalBackup` | ✅ Implemented | Triggers checkpoint, copies data pages (`.table`, `.csv`, `.tsv`, `.jsonl`, `.avro`), copies WAL segments (`.log`, `.wal`), creates `backup_manifest.json` with checksums. 🚧 `triggerCheckpoint()` is currently simplified (placeholder LSN) — full integration planned |
| `PhysicalRestore` | ✅ Implemented | Copies backup files to target dir, replays WAL segments, validates. Methods: `restore()`, `displayBackupInfo()`, `isTargetSafe()`, `static validateBackupDirectory(Path)` |
| `IncrementalBackup` | ✅ Implemented (Prompt4 #42) | Page-level CRC delta of `pages.db` + changed-file delta with parent-linked manifest + cumulative `backup_state.idx` chain |
| `BackupScheduler` | ✅ Implemented | 5-field cron parser (`backup.schedule`, default `0 2 * * *` = daily 02:00), `backup.enabled = true` to enable. Run-via-operator pattern — scheduler does not start by itself |
| `BackupManifest` | ✅ Implemented | JSON-serialized via Jackson `ObjectMapper`. `BackupInfo` + `List<FileEntry>` + `Map<String,String> metadata`. Has checksums for integrity verification |
| `DumpFormat` enum | ✅ | `SQL`, `CSV`, `JSONL`, `AVRO` |
| `DumpTool` + `RestoreTool` | 🚧 In development | CLI tools using `LogicalDump`/`LogicalRestore` (currently stubs) |
| `LogicalDump` | 🚧 In development | Currently writes only a placeholder header — full implementation planned |
| `LogicalRestore` | 🚧 In development | Currently does basic file reading — full implementation planned |

### PITR (Point-in-Time Recovery)

`PitrManager` (in `diesel.recovery`, Prompt4 #43) — commit-timestamped WAL replay to `RECOVERY_TARGET_TIME`. See [§ Replication & HA → PITR](#point-in-time-recovery-pitr).

### Avro-specific backup

For AVRO storage there is a separate full-featured backup infrastructure (`diesel.storage.avro`):

- `AvroBackupManager` (public final, 647 LoC):
  - `backupFull(File)` — full backup
  - `backupIncremental(File)` — incremental backup
  - `pruneOldBackups()` — retention policy
  - `readLatestManifest()` — metadata
- `AvroRestoreManager` — restore from backup

### CLI usage

```bash
# Physical backup
java -jar diesel-backup.jar backup --type physical --output /backup/path

# Physical restore
java -jar diesel-backup.jar restore --input /backup/path --target /data/dir

# Or via CliRepl
diesel> BACKUP /path/to/backup
diesel> PHYSICAL-RESTORE /path/to/backup
diesel> DUMP /path/to/dump.sql    # 🚧 in development (currently writes only header)
```

---

## Observability & Health

DieselDB ships a full observability stack based on `diesel.observability` (11 classes). Prompt4 #44 + #46.

### MetricsRegistry (`diesel.observability.MetricsRegistry`)

- `Counter` (lock-free `LongAdder`)
- `Gauge` (supplier-backed)
- `Histogram` — bucketed latency (1µs–100s), `p50`/`p95`/`p99` percentiles
- Wired into the `Database` query path (parse/plan/execute/sort/total), BufferPool, WAL writer, recovery

### Prometheus exporter (`diesel.observability.PrometheusExporter` + `MetricsHttpServer`)

```properties
metrics.enabled = true
metrics.port = 9090
metrics.host = 0.0.0.0
```

- JDK `httpserver`, non-fatal bind (does not crash the JVM if port busy)
- Endpoint: `/metrics` (text exposition: `# HELP`/`# TYPE`, cumulative histogram buckets `+Inf`, label escaping)
- Optional Avro-specific metrics: `avro.metrics.enabled`, `avro.metrics.prometheus.enabled`, `avro.metrics.prometheus.path = /metrics`

### Health endpoint (`diesel.observability.HealthCheck`)

- `GET /health` — combined JSON (`HealthJson`) of liveness + readiness
- `GET /health/live` — `LivenessCheck`: dead WAL writer, OOM-imminent
- `GET /health/ready` — `ReadinessCheck`: recovery in progress, cold buffer pool

Returns `200 OK` if healthy, `503 Service Unavailable` if not. Designed for K8s liveness/readiness probes — see `k8s/dieseldb-probes.yaml`.

### Web admin UI (`admin-ui/` Next.js + `diesel.observability.AdminApi`)

Opt-in JSON API on the metrics port (`admin-ui.enabled = true`; requires `metrics.enabled`):

- `/api/metrics` (public: qps, p50/p99, active connections), `/api/login`/`/api/logout` (Bearer token), `/api/tables`, `/api/schema?table=...`, `/api/query`, `/api/explain`, `/api/history`, `/api/users`, `/api/backups`, `/api/replication`, `/api/bulk/status`
- Next.js frontend: dashboard, schema viewer, SQL editor with keyword highlighting + autocomplete, EXPLAIN visualizer (`PlanNode` JSON tree), query history, user/backup/replication management, lightweight trace viewer (`TraceStore`)
- Authenticated routes require a Bearer token and SELECT/ADMIN privileges, enforced by the engine (`AdminUiSupport`)

### JMX MBeans

9 MBeans are available: `diesel:type=BufferPool`, `BufferPoolFlusher`, `CheckpointManager`, `RecoveryManager`, `QueryProfiler`, `WALWriter`, `AsyncWALWriter`, `GroupCommitCoordinator`, `VacuumManager` (plus Avro storage metrics).

A Grafana dashboard template is provided in `dashboards/dieseldb.json`.

### Benchmarks & performance tracking (`diesel.benchmarks`, 16 classes)

- **TPC-C** (`diesel.benchmarks.tpcc`): 10 warehouses, the 5 standard transaction types, ACID anomaly checks + kill-9 durability test, tpmC metric
- **TPC-H** (`diesel.benchmarks.tpch`): 22 canonical queries at SF=1 (streaming generator), results verified against an engine-independent Java oracle
- **Weekly CI benchmark** (`.github/workflows/perf.yml`): persistent `analytics/perf_history.csv` metrics, a >10% regression gate (`scripts/check-perf-regression.sh`) with a deduplicated GitHub issue alert, and opt-in cross-engine comparison against PostgreSQL 16 / MySQL 8.0 / ClickHouse 24.3 (`-Ddiesel.runExternalBenchmarks=true`) writing `analytics/tpch-comparison.json` + public reports in `docs/benchmarks/`

---

## Configuration

Main config: `config.properties` in the working directory. All keys can be overridden via system properties (`-Dkey=value`).

### Storage

```properties
storage.type = in_memory              # in_memory | csv | tsv | jsonl | avro
csv.compression.codec = zstd         # none | zstd | lz4 | snappy
tsv.compression.codec = zstd
jsonl.compression.codec = zstd
jsonl.compression.level = 3         # 1-22 (ZSTD), ignored for lz4/snappy
jsonl.type.coercion = LENIENT        # STRICT | LENIENT
compression.threshold.bytes = 4096
```

### Memory limits

```properties
max.result.rows = 1000000            # max rows per query result (use /* MAX_ROWS=N */ hint to override)
max.inmemory.rows = 10000            # streaming/spill threshold
max.hash_table.size.mb = 512         # hash-join budget (exceeds → partition + spill)
```

### Query execution (vectorized, parallel, cache)

```properties
# SELECT result cache (default on)
cache.enabled = true
cache.size = 256                     # LRU entries
cache.ttl.seconds = 60

# Vectorized batch execution (opt-in)
executor.batch.size = 1024
executor.vectorized.enabled = false  # simple SELECT filter/project path
executor.mode = row                  # row | vectorized

# Parallel scan/aggregation (opt-in)
parallel_scan.enabled = false
parallel_aggregation.enabled = false
max_parallel_workers = 4             # SET max_parallel_workers = N at runtime
parallel.adaptive.cardinality.threshold = 100000  # never parallelize smaller tables
parallel_setup_cost = 1000.0         # CBO parallel cost model
parallel_tuple_cost = 0.001

# Adaptive runtime feedback
adaptive.join.hash.threshold = 10000 # hash join -> nested loop at runtime
runtime_stats.divergence.factor = 10 # actual/estimated >10x triggers auto-ANALYZE
runtime_stats.auto_analyze.enabled = true
plan_feedback.enabled = true         # persistent cardinality corrections (90-day decay)

# Bitmap scan CBO integration
bitmap.cardinality.threshold = 100
bitmap.decode.cost = 0.01
visibility.map.enabled = true        # MVCC fast path for index-only scans

# Deadlock prevention: detection (default) | wait_die | wound_wait | no_wait
lock.prevention.policy = detection
```

### Bulk loading

```properties
bulk.batch.size = 1000               # rows per autocommit commit batch
bulk.on.error = stop                 # stop | continue
bulk.disable.indexes = true          # one index rebuild after the load
bulk.progress.enabled = false        # BULK STATUS + GET /api/bulk/status
```

### Client handler concurrency

```properties
concurrency.mode = platform          # platform | virtual | hybrid (Java 21 virtual threads)
concurrency.max.virtual.threads = 100  # bounded cap for hybrid mode
```

### Sharding / 2PC

```properties
2pc.prepare.timeout.ms = 30000
2pc.commit.timeout.ms = 30000
2pc.max.retries = 3
2pc.heuristic.after.ms = 3600000     # DBA resolution of in-doubt transactions
```

### Web admin UI

```properties
admin-ui.enabled = false             # opt-in JSON API on the metrics port
backup.dir = data/backups            # backups started from the admin UI
```

### Transactions

```properties
transaction.isolation.level = SERIALIZABLE  # default isolation level
                                          # Note: defaultIsolationLevel = READ_UNCOMMITTED in Database.java
                                          # Override via config or BEGIN ... ISOLATION LEVEL ...
```

### Server

```properties
server.pool.size = 100               # thread pool size
server.queue.capacity = 100          # work queue capacity
server.backlog = 512                 # TCP backlog
server.socket.timeout = 30000       # idle client timeout (ms)
legacy.port = 5440                  # legacy v1 protocol port (0 = disabled in production)
libpq.port = 5432                   # libpq wire protocol (0 = disabled)
libpq.auth.method = scram-sha-256   # only secure method supported

# Replication (Prompt4 #58, R3-016)
replication.role = off              # off | master | standby
replication.port = 5433             # master: WalSender listens here
replication.upstream.host = localhost  # standby: upstream master host
replication.upstream.port = 5433    # standby: upstream master replication port

# Backup scheduler (Prompt4 #42)
backup.enabled = false              # set true to start the BackupScheduler
backup.schedule = 0 2 * * *         # 5-field cron (default daily 02:00)

# Metrics & health (Prompt4 #44 + #46)
metrics.enabled = true
metrics.port = 9090
metrics.host = 0.0.0.0

# String-literal case-insensitivity (R3-013)
compat.uppercase.string.literals = false
```

### WAL

```properties
wal.enabled = true                   # enable WAL (disables recovery too)
wal.fsync.policy = GROUP             # ALWAYS | GROUP | EVERYSEC | NONE
wal.group.commit.timeout.ms = 5
wal.group.commit.size = 64
```

### Security

```properties
security.auth.required = true        # require auth on all connections
security.auth.bootstrap-admin = true # bootstrap admin user on first start

audit.enabled = false                 # 🚧 enable for production (compliance)
audit.retention.days = 90
audit.queue.capacity = 10000
audit.retention.interval.ms = 86400000
audit.archive.dir = data/audit-archive

tls.enabled = false                   # 🚧 enable for production
tls.keystore.path = data/diesel-keystore.p12
tls.keystore.password = changeit
tls.keystore.type = PKCS12
tls.client.auth = none                # none | request | require
tls.ca.path =                        # server truststore for mTLS
tls.truststore.type = AUTO

# SNI multi-tenant (per-hostname keystore)
# tls.sni.<hostname>.keystore.path = ...
# tls.sni.<hostname>.keystore.password = ...
# tls.sni.<hostname>.keystore.type = PKCS12

# TDE at rest (AES-256-GCM pages + WAL segments)
tde.enabled = false
tde.key.provider = file              # file | kms | vault
tde.key.file = data/master.key
tde.key.rotation.enabled = false     # background master-key rotation
tde.key.rotation.interval.days = 90
# AWS-KMS-compatible endpoint
tde.kms.endpoint = https://kms.us-east-1.amazonaws.com
tde.kms.region = us-east-1
# HashiCorp Vault KV v2
tde.vault.addr = http://127.0.0.1:8200
tde.vault.path = secret/data/diesel/master-key
```

### Schema versioning

```properties
schema.old.version.timeout.min = 10  # old schema version lifetime (minutes)
```

### Online ALTER

```properties
alter.copy.batch.size = 2048         # batch size for background copy
alter.copy.batch.sleep.ms = 0        # sleep between batches (test pacing)
alter.copy.gate.timeout.ms = 10000   # barrier timeout (writers/readers block window)
alter.inplace.hold.ms = 0            # test hook: hold INPLACE gate
```

### Profiling

```properties
diesel.profile.slow.threshold.ms = 1000  # slow query threshold (0 = disable)
```

---
## Build & Test

### Build requirements

- JDK 21+ (LTS)
- Maven 3.9+

### Build commands

```bash
mvn clean                # clean target/
mvn compile              # compile main code
mvn -Pfast test          # run the fast test group (smoke, query, index)
mvn -Pall test           # run the aggregated test suite (all tag groups)
mvn package              # build JAR
mvn install              # install to local Maven repository
```

### Test profiles (14 Surefire profiles)

| Profile | Memory | Threads | Groups |
|---|---|---|---|
| `fast` (default) | 1g | 4 | smoke, query, index |
| `core` | 2g | 4 | query-full, storage |
| `concurrency` | 1g | 1 | concurrency |
| `network` | 1g | 1 | network |
| `perf` | 2g | 1 | perf |
| `large` | 4g | 1 | large |
| `all` | 1g | 2 | smoke, query, index, query-full, storage, concurrency, network |
| `flaky` | — | — | flaky |
| `flaky-jsonl` | — | — | flaky-jsonl |
| `timing-quick` | — | — | timing-quick |
| `storage-csv` | 1g | 2 | storage-csv |
| `storage-tsv` | 1g | 2 | storage-tsv |
| `storage-jsonl` | 1g | 2 | storage-jsonl |
| `storage-avro` | 1g | 2 | storage-avro |

Default `excludedGroups = large,flaky`.

Examples:

```bash
mvn -Pcore test                  # core tests only
mvn -Pconcurrency test          # concurrency tests
mvn -Plarge -Dtest=RecoveryIntegrationTest test  # single large test
mvn -Pstorage-jsonl test        # JSONL storage tests
```

### Test coverage

743 test classes covering:
- SQL layer: CTE (NonRecursiveCteTest, RecursiveCteTest, CteInSubqueryTest, NotMaterializedTest), window functions (AggregateOverTest and friends), set operations (UnionTest, UnionAllTest, SetOperationOrderByTest), joins (LateralJoinTest, CrossApplyTest, OuterApplyTest, MultipleLateralTest), upsert/returning (UpsertBasicTest, InsertReturningTest, UpdateReturningTest, DeleteReturningTest, ReturningWireTest), constraints (FkBasicTest, CheckConstraintTest, CheckDdlTest, CompositeCheckTest), views (ViewSelectTest, UpdatableViewTest, DropViewTest), materialized views (CreateMvTest, ExplainShowsMvTest, MvWithIndexTest), triggers (BeforeInsertTriggerTest, AfterDmlTriggerTest, StatementTriggerTest, MultipleTriggersTest), savepoints (SavepointManagerTest)
- Extended types + functions: JSONB (JsonbContainmentTest, JsonbExtractTest, JsonbIndexTest, JsonbSetTest), ARRAY/ENUM/UUID/INTERVAL (UuidV7Test, EnumTest, IntervalArithmeticTest, ...), INET/BIT (InetTest, BitTest), stored functions (CreateFunctionTest, DropFunctionTest, CallFunctionTest, IndexOnFunctionTest)
- Full-text search: TokenizerTest, StemmerTest, FtsIndexTest (1M documents), FtsDdlTest, MatchQueryTest, Bm25Test, HighlightTest
- Sharding + 2PC: ShardCreateTest, ShardRoutingTest, DistributedSelectTest, DistributedSelectLargeTest, DistributedTxTest, TwoPcCommitTest, TwoPcAbortTest, TwoPcTimeoutTest, CoordinatorRecoveryTest
- Security: RLS (RlsBasicTest, RlsPerCommandTest, RlsPersistenceTest, BypassRlsTest, CombinedWithRlsTest), column privileges + masking (ColumnGrantTest, MaskingTest), TDE (TdeTest, TdePerformanceTest, KmsProviderTest, VaultProviderTest)
- Vectorized + parallel execution: VectorizedSelectTest, VectorizedAggregateTest, VectorizedGroupByTest, SimdTest, RangeSplitTest, ParallelScanTest, ParallelSumTest/CountTest/AvgTest/GroupByTest, AdaptiveTest, PartitionAwareTest, CostModelTest
- Bitmap indexes + visibility map: BitmapCreateTest, WahCompressionTest, NullBitmapTest, BitwiseAndTest/OrTest, BitmapScanExecutorTest, CboBitmapChoiceTest, CombinedIndexTest, IncludeColumnsTest, VisibilityMapTest, VisibilityMapUpdateTest
- Bulk load + COPY: BulkInsertTest, BulkInsertSqlTest, BulkFormatSupportTest, BulkLoadEquivalenceTest, CopyFromTest, CopyToTest, PsqlCopyTest
- DDL: TruncateTableTest, DropIndexTest, CreateSequenceTest, DropSequenceTest, SequenceExpressionTest, AddColumnDefaultBackfillTest, DropColumnCascadeTest, CacheTest, CacheInvalidationTest
- Deadlock prevention: WaitDieTest, WoundWaitTest, NoWaitTest, PolicyBenchmarkTest
- Optimizer & partitioning: 25+ optimizer test classes (incl. AdaptiveJoinExecutorTest, RuntimeStatsTest, PlanFeedbackTest) + 7 partition test classes
- Replication + Raft: 16 test classes (WalSender, WalReceiver, ReplicationSlot, StreamingReplTest, RaftQuorumTest, RaftElectionTest, ...)
- Recovery (ARIES + PITR): 13 classes (RecoveryIntegration, RecoveryManager, RecoveryPerformance, Analysis, Redo, UndoPhase, Idempotency, PointInTimeRecovery, ...)
- AVRO storage: 33 classes (AvroBackupManager, AvroBatchOperator, AvroBlockManager, AvroBloomFilter, AvroCompression, AvroIntegrityChecker, AvroPrimaryKeyIndex, AvroQueryExecutor, ...)
- JSONL storage: 18 classes (JsonlAppendMode, JsonlBlock, JsonlCompression, JsonlIndex, JsonlLazyLoad, JsonlNested, JsonlNullSemantics, JsonlParallelLoad, ...)
- WAL: 9 classes (WALManager, WALWriter, WALWriterThroughput, WALBackpressure, WALEntry, WALFindSegmentIsLogN, ...)
- Lock/Deadlock: LockCompatibility, LockManager, LockRelease, LockTimeout, ChainDeadlock, DeadlockOverhead, WaitForGraph
- MVCC: MvccDelete, MvccUpdate, CompactWithLargeRowVersions, TupleVisibility, TxStatusTracker, IsolationSemantics, CopyOnWriteIsolation, SerializationConflict, ConcurrentConflict, ConflictDetectorCartesianBenchmark
- Online ALTER: AlterDualWrite, AlterLock, AlterProgress, AlterRollback, OnlineAlter, CopyAlgorithm, InplaceTest
- Audit: 4 classes (Audit, AuditAsync, AuditRetention, AvroAuditLogger)
- Page/Buffer: Page, PageManager, PageManagerCrash, PageManagerThroughput, EvictionUnderPinnedHead, BufferPool, BufferPoolFlusher, BufferPoolHitRate, BufferPoolStress, DirtyPageTrackingIsOD, CatalogLookupIsO1
- Observability: 11 classes (MetricsRegistry, PrometheusExporter, MetricsHttpServer, HealthCheck, LivenessCheck, ReadinessCheck, AdminApi/Dashboard/SchemaViewer, SqlEditor, ExplainVisualizer)
- Network/security: TlsConnection, Mtls, Sni, SniSelector, CipherAudit, SocketTimeout, ServerConnectionLimit, GracefulShutdown, LibpqHandshake, ScramSha256, Auth, Rbac, Grant, TenantDdl, VirtualThreadConcurrencyTest, VirtualThreadMemoryTest
- Benchmarks: TpcCTest, AcidIsolationTest, DurabilityTest, TpcHCorrectnessTest, TpcHLatencyTest, DataGenTest (+ opt-in TpcExternalComparisonTest)
- Checksum: 6 classes; Logging: 8 classes; Backup: 4 classes (PhysicalBackupRestore, IncrementalBackup, BackupScheduler, PitrManager)
- Drivers: cross-driver integration tests (JdbcTest, HibernateTest, NodeTest, PythonTest, GoTest, RustTest, LibpqTestServer)

---

## Project Structure

```
dieseldb/
├── diesel/                          # Main source root (842 classes)
│   ├── Database.java                # 3545 LoC — engine entry point
│   ├── DieselDatabase.java          # public facade
│   ├── DatabaseServer.java          # TCP server (port 3306)
│   ├── DatabaseClient.java          # binary v2 client
│   ├── CliRepl.java                 # interactive REPL
│   ├── QueryParser.java             # SQL parser (30+ strategies, incl. CTE/windows/setops/ON CONFLICT/RETURNING/MATCH/JSONB)
│   ├── SqlLexer.java                # tokenizer
│   ├── SqlKeywords.java             # keyword set
│   ├── SelectQuery.java             # SELECT executor
│   ├── SubqueryParser.java          # subquery parser
│   ├── QueryOptimizer.java          # adaptive optimizer
│   ├── QueryCache.java              # AST cache
│   ├── QueryProfiler.java           # JMX MBean, slow log
│   ├── AggregateFunctions.java      # SIMD-vectorized
│   ├── Transaction.java             # MVCC + UndoLog
│   ├── TupleVisibility.java         # MVCC visibility per isolation
│   ├── RowVersionMeta.java          # xmin/xmax/commandId
│   ├── BTreeIndex.java              # 820 LoC
│   ├── BTreeClusteredIndex.java
│   ├── CompositeBTreeIndex.java
│   ├── CoveringBTreeIndex.java
│   ├── HashIndex.java
│   ├── UniqueIndex.java
│   ├── BloomFilter.java
│   ├── BitmapIndexAdapter.java      # bitmap index bridge
│   ├── CreateBitmapIndexQuery.java  # CREATE BITMAP INDEX
│   ├── CreateFtsIndexQuery.java     # CREATE FTS INDEX
│   ├── CreateGinIndexQuery.java     # GIN (JSONB/ARRAY)
│   ├── TruncateTableQuery.java      # TRUNCATE TABLE
│   ├── BulkInsertQuery.java / BulkLoader.java  # BULK INSERT FROM
│   ├── CopyQuery.java               # COPY FROM/TO
│   ├── CreateSequenceQuery.java / SequenceManager.java  # sequences
│   ├── AlterTableCopyAlgorithm.java # online ALTER
│   ├── DualWriteCoordinator.java    # write journal
│   ├── LegacyProtocolAdapter.java   # deprecated port 5440
│   ├── LibpqServer.java             # libpq v3 wire protocol (port 5432)
│   ├── CreateSubscriptionQuery.java # CREATE SUBSCRIPTION (logical CDC)
│   ├── RecoveryManager.java         # ARIES entry point
│   ├── VacuumManager.java           # dead-row GC (JMX)
│   ├── optimizer/                   # 27 files — cost-based optimizer + adaptive feedback
│   ├── executor/                    # 23 files — vectorized Batch/SIMD + parallel scan/aggregation
│   ├── cte/                         # 5 files — CTE engine
│   ├── window/                      # 15 files — window functions
│   ├── setop/                       # 10 files — UNION/INTERSECT/EXCEPT
│   ├── join/                        # 4 files — FULL OUTER / LATERAL / APPLY executors
│   ├── constraint/                  # 22 files — FK / CHECK / NOT NULL / DEFAULT
│   ├── view/                        # 14 files — views
│   ├── materializedview/            # 10 files — materialized views
│   ├── trigger/                     # 8 files — triggers
│   ├── partition/                   # 8 files — partitioning
│   ├── fts/                         # 13 files — full-text search (inverted index, BM25, snippet)
│   ├── jsonb/                       # 5 files — JSONB operators + GIN
│   ├── types/                       # 11 files — JSONB/ARRAY/ENUM/UUID/INTERVAL/INET/BIT
│   ├── function/                    # 15 files — SQL stored functions
│   ├── expression/                  # 15 files — expression engine
│   ├── index/                       # 7 files — index contracts, bitmap executors, IndexOnlyScanExecutor
│   ├── mvcc/                        # 1 file — VisibilityMap
│   ├── sequence/                    # 3 files — sequences
│   ├── sharding/                    # 14 files — ShardMap, distributed planner, distributed joins
│   ├── tx/                          # 10 files — two-phase commit coordinator + recovery
│   ├── bulk/                        # 13 files — BULK INSERT / COPY readers and executors
│   ├── cache/                       # 4 files — SELECT result cache
│   ├── array/                       # 2 files — SQL ARRAY operators + GIN
│   ├── benchmarks/                  # 16 files — TPC-C + TPC-H + metrics/reports
│   ├── storage/                     # 143 files
│   │   ├── RowStorage.java          # interface
│   │   ├── StorageFactory.java      # switch by type
│   │   ├── avro/                    # 58 files (AvroPrimaryKeyIndex 860 LoC, AvroBackupManager 647 LoC, ...)
│   │   ├── page/                    # 32 files (Page, BufferPool, PageManager, SlottedPageLayout, CatalogTable, PageScrubber, O_DIRECT_*, JMX MBeans)
│   │   ├── json/                    # 15 files (library-neutral streaming + Jackson/Gson adapters)
│   │   └── tablespace/              # 3 files (TablespaceRegistry in development)
│   ├── net/                         # 12 + messages/ 37 + libpq/ 4
│   ├── security/                    # 57 files (RBAC, Auth, Audit, Tenant; rls/ 8, column/ 8, tde/ 17)
│   ├── wal/                         # 20 files
│   ├── recovery/                    # 20 files (ARIES + checkpoints + PITR)
│   ├── concurrency/                 # 22 files (incl. deadlock-prevention policies)
│   ├── replication/                 # 32 files (incl. raft/ 16 files — Raft consensus)
│   ├── backup/                      # 14 files
│   ├── observability/               # 15 files (incl. AdminApi/AdminApiHandler/PlanNode/TraceStore)
│   ├── checksum/                    # 3 files (CRC32C, ChecksummedPage, PageValidator)
│   ├── schema/                      # 5 files
│   └── logging/                     # 5 files
├── admin-ui/                        # Next.js web admin UI (dashboard, SQL editor, EXPLAIN visualizer)
├── drivers/                         # external driver modules (separate Maven/Cargo/npm/PyPI packages)
│   ├── jdbc/diesel-jdbc/            # JDBC driver (Hibernate-compatible DatabaseMetaData, libpq wire client)
│   ├── python/diesel-python/        # psycopg2-compatible (asyncio + sync)
│   ├── nodejs/diesel-node/          # pg-compatible (Promise/async)
│   ├── go/diesel-go/                # database/sql, lib/pq-style
│   └── rust/diesel-rs/              # tokio-postgres-style
├── k8s/
│   └── dieseldb-probes.yaml         # K8s liveness/readiness probes (/health/live, /health/ready)
├── dashboards/
│   └── dieseldb.json                # Grafana dashboard template
├── assets/
│   └── demo.gif                     # terminal demo (CLI client + SQL session)
├── src/
│   ├── main/
│   │   ├── avro/                    # AVRO schema source dir (output → diesel/storage/avro/generated)
│   │   ├── native/                  # native sources for O_DIRECT I/O
│   │   ├── resources/               # logback.xml, stopwords_en.txt, stopwords_ru.txt
│   └── test/java/diesel/            # 743 test-classes
├── pom.xml                          # Maven build config (Java 21)
├── config.properties                # default config
├── Makefile                         # make wrappers
├── start-server.sh / .bat           # server launch scripts
├── start-client.sh / .bat           # client launch scripts
├── KNOWN_LIMITATIONS.md             # known limitations and workarounds
├── Changelog.md                     # changelog
├── AGENTS.md / AGENTS2.md           # AI-agent process docs
├── PERSISTENCE_README.md            # persistence layer docs
├── PROMPT_STATUS.md                 # AI prompt status
├── analytics/                       # project analytics, roadmap docs and this README
├── doc/                             # design docs (mvcc, storage, wal)
└── examples/
    └── avro-examples.sql            # examples (some planned SQL features not yet parsed)
```

---

## Development Status

DieselDB is in active development toward a v4.0.0 stable release. The prompt4 production-readiness roadmap (159 prompts, R3-001..R3-045) is **fully implemented**: the core engine subsystems, the extended SQL layer (JSONB, FTS, stored functions, sharding/2PC, RLS, TDE) and the performance layer (vectorized/parallel execution, bitmap indexes, TPC benchmarks) are implemented and tested. Remaining work is concentrated on the remaining SQL-standard gaps (EXISTS/CASE/CAST parsing), additional data types and distributed-operations polish.

### ✅ Production-Implemented Subsystems

| Subsystem | Status | Test Coverage |
|---|---|---|
| **Page-based storage** (`diesel.storage.page`, 32 classes) | ✅ Implemented | PageTest, PageManagerTest, PageManagerCrashTest, PageManagerThroughputTest, BufferPoolTest, BufferPoolFlusherTest, BufferPoolHitRateTest, BufferPoolStressTest, DefragTest, EvictionUnderPinnedHeadTest, DirtyPageTrackingIsODTest, CatalogLookupIsO1Test |
| **WAL** (`diesel.wal`, 20 classes) | ✅ Implemented | 9+ test classes including throughput, backpressure, segment rotation, async writer, group commit, DML payload |
| **ARIES Recovery + PITR** (`diesel.recovery`, 20 classes) | ✅ Implemented | RecoveryIntegrationTest, RecoveryManagerTest, RecoveryWithLongTransactionTest, RecoveryPerformanceTest, AnalysisTest, RedoTest, UndoPhaseTest, IdempotencyTest, CheckpointIntegrationTest, WALCrashRecoveryTest, PointInTimeRecoveryTest, PitrManagerTest |
| **Concurrency** (`diesel.concurrency`, 22 classes) | ✅ Implemented | LockCompatibilityTest, LockManagerTest, LockReleaseTest, LockTimeoutTest, ChainDeadlockTest, DeadlockOverheadTest, WaitForGraphTest, SerializationConflictTest, SavepointManagerTest, WaitDieTest, WoundWaitTest, NoWaitTest |
| **Online ALTER** (`AlterTableCopyAlgorithm`, `DualWriteCoordinator`) | ✅ Implemented | AlterDualWriteTest, AlterLockTest, AlterProgressTest, AlterRollbackTest, OnlineAlterTest, CopyAlgorithmTest, InplaceTest |
| **Network protocol v2 + libpq** (`diesel.net`, 53 classes) | ✅ Implemented | TlsConnectionTest, MtlsTest, SniTest, SniSelectorTest, CipherAuditTest, SocketTimeoutTest, ServerConnectionLimitTest, GracefulShutdownTest, LibpqHandshakeTest, ScramSha256Test |
| **RBAC + Auth** (`diesel.security`, 57 classes incl. rls/column/tde) | ✅ Implemented | AuthTest, DefaultAdminTest, ResetAdminTest, UserStoreTest, RbacTest, RbacDdlTest, GrantTest, TenantDdlTest, PasswordHasherTest, AuthHandshakeTest, RlsPolicyTest, ColumnGrantTest, MaskingTest, TdeCipherTest |
| **Audit log** (`diesel.security.AuditLogger`) | ✅ Implemented | AuditTest, AuditAsyncTest, AuditRetentionTest, AvroAuditLoggerTest |
| **Schema versioning** (`diesel.schema`, 5 classes) | ✅ Implemented | SchemaVersionTest, SchemaEvolutionTest, SchemaConflictResolverTest |
| **Adaptive + Cost-based optimizer** (`diesel.optimizer`, 27 classes) | ✅ Implemented | 25+ test classes (CostEstimator, JoinCostModel, StatisticsCollector, PlanCache, PartitionPruner, AdaptiveJoinExecutorTest, RuntimeStatsTest, PlanFeedbackTest, ...) |
| **Vectorized execution** (`diesel.executor`) | ✅ Implemented | VectorizedSelectTest, VectorizedAggregateTest, VectorizedGroupByTest, RowBatchAdapterTest, ModeSwitchTest, SimdTest |
| **Parallel query execution** (`diesel.executor.parallel`) | ✅ Implemented | RangeSplitTest, GatherNodeTest, ParallelScanTest, ParallelSumTest, ParallelCountTest, ParallelAvgTest, ParallelGroupByTest, AdaptiveTest, PartitionAwareTest, CostModelTest |
| **Bitmap indexes** (`diesel.index.bitmap` + CBO) | ✅ Implemented | BitmapCreateTest, WahCompressionTest, NullBitmapTest, BitwiseAndTest, BitwiseOrTest, BitmapScanExecutorTest, CboBitmapChoiceTest, CboBtreeChoiceTest, CombinedIndexTest |
| **Full-text search** (`diesel.fts`, 13 classes) | ✅ Implemented (SQL integrated) | TokenizerTest, StemmerTest, StopWordsTest, TsVectorTest, FtsIndexTest (1M docs), FtsDdlTest, MatchQueryTest, Bm25Test, HighlightTest |
| **JSONB** (`diesel.jsonb` + `diesel.types`) | ✅ Implemented | JsonbOperatorsTest, JsonbGinTest, JsonbSetTest |
| **Extended types** (`diesel.types`, `diesel.array`) | ✅ Implemented | UuidV7Test, EnumTypeTest, IntervalTest, InetTest, BitTest, ArraySqlTest |
| **Stored functions** (`diesel.function`) | ✅ Implemented | CreateFunctionTest, DropFunctionTest, CallFunctionTest, IndexOnFunctionTest, FunctionPersistenceTest |
| **Sharding + 2PC** (`diesel.sharding` + `diesel.tx`) | ✅ Implemented | ShardCreateTest, ShardRoutingTest, DistributedSelectTest, DistributedTxTest, TwoPcCommitTest, TwoPcTimeoutTest, CoordinatorRecoveryTest |
| **Row-Level Security + column privileges** (`diesel.security.rls`, `diesel.security.column`) | ✅ Implemented | RlsBasicTest, RlsPerCommandTest, RlsPersistenceTest, BypassRlsTest, ColumnGrantTest, MaskingTest |
| **TDE at rest** (`diesel.security.tde`) | ✅ Implemented | TdeTest, TdePerformanceTest, KmsProviderTest, VaultProviderTest |
| **Bulk load + COPY** (`diesel.bulk`) | ✅ Implemented | BulkInsertTest, BulkFormatSupportTest, BulkLoadEquivalenceTest, CopyFromTest, CopyToTest, PsqlCopyTest |
| **Sequences** (`diesel.sequence`) | ✅ Implemented | CreateSequenceTest, DropSequenceTest, SequenceExpressionTest |
| **Result cache** (`diesel.cache`) | ✅ Implemented | CacheTest, CacheInvalidationTest, ExplainShowsCacheTest |
| **CTE** (`diesel.cte`) | ✅ Implemented | NonRecursiveCteTest, RecursiveCteTest, CteInSubqueryTest, NotMaterializedTest |
| **Window functions** (`diesel.window`) | ✅ Implemented | AggregateOverTest, navigation/frame tests |
| **Set operations** (`diesel.setop`) | ✅ Implemented | UnionTest, UnionAllTest, SetOperationOrderByTest |
| **Advanced joins** (`diesel.join`) | ✅ Implemented | LateralJoinTest, CrossApplyTest, OuterApplyTest, MultipleLateralTest |
| **Constraints** (`diesel.constraint`) | ✅ Implemented | FkBasicTest, CheckConstraintTest, CheckDdlTest, CompositeCheckTest |
| **Views** (`diesel.view`) | ✅ Implemented | ViewSelectTest, UpdatableViewTest, CheckOptionTest, DropViewTest |
| **Materialized views** (`diesel.materializedview`) | ✅ Implemented | CreateMvTest, ExplainShowsMvTest, MvWithIndexTest |
| **Triggers** (`diesel.trigger`) | ✅ Implemented | BeforeInsertTriggerTest, AfterDmlTriggerTest, StatementTriggerTest, MultipleTriggersTest |
| **Partitioning** (`diesel.partition`) | ✅ Implemented | 7 test classes (pruning, exchange, subpartition) |
| **10 index types** | ✅ Implemented | BTreeClusteredIndexBulkLoadTest, BTreeIndexBulkLoadTest, CompositeIndexTest, CoveringIndexTest, ParallelIndexScanTest, IncludeColumnsTest, VisibilityMapTest, BitmapCreateTest, WahCompressionTest |
| **MVCC** (`Transaction`, `TxStatusTracker`, `TupleVisibility`) | ✅ Implemented | MvccDeleteTest, MvccUpdateTest, TupleVisibilityTest, TxStatusTrackerTest, IsolationSemanticsTest, CopyOnWriteIsolationTest, SerializationConflictTest |
| **Avro storage subsystem** (58 classes) | ✅ Implemented | 33 Avro-specific test classes |
| **JSONL storage** (streaming + block + delta) | ✅ Implemented | 18 JSONL-specific test classes |
| **Replication & HA** (`diesel.replication`, 32 classes incl. Raft) | ✅ Implemented | WalSenderTest, WalReceiverTest, ReplicationSlotTest, ReplicationSlotRegistryTest, HotStandbyHandlerTest, SyncReplicationTest, LogicalDecoderTest, StreamingApplierTest, RaftQuorumTest, RaftElectionTest |
| **PITR** (`PitrManager`, `PointInTimeRecovery`) | ✅ Implemented | PointInTimeRecoveryTest, PitrManagerTest |
| **Incremental backup + scheduler** | ✅ Implemented | IncrementalBackupTest, BackupSchedulerTest |
| **Checksummed pages** (`diesel.checksum`) | ✅ Implemented | ChecksummedPageTest, Crc32cTest, PageValidatorTest |
| **Observability** (`diesel.observability`, 15 classes) | ✅ Implemented | MetricsRegistryTest, PrometheusExporterTest, MetricsHttpServerTest, HealthCheckTest, LivenessCheckTest, ReadinessCheckTest, DashboardTest, SqlEditorTest |
| **Full-text search foundation** (`diesel.fts`) | ✅ Implemented (SQL integrated — see FTS row above) | TokenizerTest, StemmerTest, StopWordsTest, TsVectorTest |
| **Drivers** (5 modules in `drivers/`) | ✅ Implemented | JdbcTest, HibernateTest, NodeTest, PythonTest, GoTest, RustTest, LibpqTestServer |
| **9 JMX MBeans** | ✅ Implemented | production-grade observability |

### 🚧 In Active Development (planned for v4.0.0)

| Area | Current State | Roadmap |
|---|---|---|
| **`LogicalDump` / `LogicalRestore`** | Currently stubs (write only header / read file) | [Phase 1](#roadmap) |
| **`TablespaceRegistry` multi-tablespace** | Currently stub | [Phase 1](#roadmap) |
| **`PhysicalBackup.triggerCheckpoint()`** | Currently simplified (placeholder LSN) | [Phase 1](#roadmap) |
| **`TupleVisibility` proper semantics** | RC/RR/S currently treated the same — polishing planned | [Phase 1](#roadmap) |
| **Default isolation level** | Currently `READ_UNCOMMITTED` — change to `READ_COMMITTED` planned | [Phase 1](#roadmap) |
| **`executeBatch` race condition** | Documented bug for parallel INSERTs to same table | [Phase 1](#roadmap) |
| **`LegacyProtocolAdapter` (port 5440)** | Deprecated, scheduled for removal | [Phase 1](#roadmap) |
| **`--password` in process list** | CLI password visible via `ps`; interactive prompt via `System.console().readPassword()` (no echo) is supported, but env/file/stdin inputs are not | [Phase 1](#roadmap) |
| **Logical replication auto-failover** | Physical streaming + sync standby + slots + logical decoder + Raft consensus + sharding/2PC implemented; Patroni-equivalent auto-failover tool not yet wired | [Phase 4](#roadmap) |
| **Connection pooling** | Not implemented (server-side PgBouncer-equivalent) | [Phase 6](#roadmap) |
| **Parallel single-query execution beyond scan/aggregation** | Parallel scan/aggregation + adaptive/partition-aware parallelism shipped; parallel joins and work-stealing not yet | [Phase 6](#roadmap) |
| **BLOB / CLOB / BINARY / TEXT / VARCHAR / DECIMAL(p,s) / NUMERIC / TIMESTAMP / TIME / MAP / geo column types** | Not in `resolveColumnJavaType` switch (AVRO storage maps UUID/ARRAY/ENUM at storage level; JSONB/ARRAY/ENUM/UUID/INTERVAL/INET/BIT are SQL-level implemented) | [Phase 3](#roadmap) |
| **`EXISTS` / `ANY` / `ALL` / `SOME` / `BETWEEN` / `CASE` / `CAST` / regex operators / `STDDEV` / `VARIANCE` / `GROUP_CONCAT` / `COUNT(DISTINCT x)`** | Not parsed (verified against the live server) | [Phase 2](#roadmap) |

For a comprehensive list with workarounds for current limitations, see [`KNOWN_LIMITATIONS.md`](../KNOWN_LIMITATIONS.md).

### Documentation note

The `examples/avro-examples.sql` file demonstrates SQL features planned for future versions. Some statements (e.g., `VARCHAR(100)`, `DECIMAL(10,2)`, `TIMESTAMP`, `MAP(STRING, STRING)`, `STORED AS AVRO`) are not yet parsed by the current SQL parser and will be added in Phase 2 (SQL Standard) and Phase 3 (Data Types).

---

## Roadmap

### Phase 0: Legal & Governance (1 month)

- [x] Add OSI-compatible LICENSE file (Apache-2.0 — [LICENSE](../LICENSE))
- [x] Add [`CONTRIBUTING.md`](../CONTRIBUTING.md)
- [ ] Add `CODE_OF_CONDUCT.md`, `SECURITY.md`
- [ ] Publish v0.1.0 with SemVer promise
- [x] Maven Central publication pipeline for `diesel-jdbc` (Prompt4 #55) — engine artifact still unpublished
- [x] PyPI publication for `diesel-python` (Prompt4 #56)
- [x] npm publication for `diesel-node` (Prompt4 #56)
- [x] pkg.go.dev publication for `diesel-go` (Prompt4 #57)
- [x] crates.io publication for `diesel-rs` (Prompt4 #57)
- [ ] Create `dieseldb.org` website with quickstart, API docs, FAQ
- [ ] Recruit additional core maintainers

### Phase 1: Polish existing subsystems (2 months)

- [ ] Implement `LogicalDump.execute()` — full SQL-level dump
- [ ] Implement `LogicalRestore.execute()` — restore from dump
- [ ] Implement `PhysicalBackup.triggerCheckpoint()` — real interaction with CheckpointManager
- [ ] Implement `TablespaceRegistry` — multi-tablespace
- [ ] Fix `executeBatch` race condition (`QueryExecutor`)
- [ ] Implement `TupleVisibility` with proper RC vs RR vs S semantics
- [ ] Change default isolation to `READ_COMMITTED`
- [ ] Remove `LegacyProtocolAdapter` (port 5440)
- [ ] Implement secret file / env var / stdin password input

### Phase 2: SQL Standard (4 months)

- [x] FOREIGN KEY constraints (CASCADE, SET NULL, RESTRICT) — `diesel.constraint` (3.5.x)
- [x] CHECK constraints — named + composite (3.5.x)
- [x] NOT NULL + DEFAULT in column definition (3.5.x)
- [x] CTE / WITH clause (recursive + non-recursive + MATERIALIZED hints) — `diesel.cte` (3.5.x)
- [x] Window functions (OVER, PARTITION BY, ROW_NUMBER, RANK, DENSE_RANK, NTILE, LAG, LEAD, FIRST_VALUE, LAST_VALUE, NTH_VALUE, frames) — `diesel.window` (3.5.x)
- [x] UNION / INTERSECT / EXCEPT — `diesel.setop` (3.5.x)
- [x] FULL OUTER JOIN / LATERAL JOIN / CROSS APPLY / OUTER APPLY — `diesel.join` (3.5.x)
- [x] CREATE VIEW / DROP VIEW (+ updatable views, CHECK OPTION) — `diesel.view` (3.5.67–3.5.69)
- [x] RETURNING clause (INSERT/UPDATE/DELETE) (3.5.x)
- [x] UPSERT (ON CONFLICT DO UPDATE / DO NOTHING) (3.5.x)
- [x] Triggers (BEFORE/AFTER INSERT/UPDATE/DELETE, row + statement) — `diesel.trigger` (3.5.63–3.5.66)
- [x] ADD CONSTRAINT NOT VALID + online validation (3.5.x)
- [x] TRUNCATE TABLE (3.6.33), DROP INDEX (3.6.32), CREATE/DROP SEQUENCE (3.6.35–3.6.36)
- [x] Stored functions (SQL-only bodies, volatility, TABLE-returning, named/default args) (3.5.79–3.5.82)
- [x] ALTER TABLE ADD COLUMN DEFAULT backfill (3.6.29), DROP COLUMN CASCADE/RESTRICT (3.6.30)
- [ ] HAVING with DISTINCT (COUNT(DISTINCT x))
- [ ] STDDEV, VARIANCE, GROUP_CONCAT
- [ ] EXISTS / ANY / ALL / SOME subqueries
- [ ] BETWEEN
- [ ] Regex operators (`~`, `REGEXP`)
- [ ] CASE expression, CAST
- [ ] RENAME TABLE / MODIFY COLUMN
- [ ] ALTER TABLE ALGORITHM=INSTANT (instant ADD COLUMN)
- [ ] NIST SQL Test Suite compliance

### Phase 3: Data Types (2 months)

- [x] JSON column type — `JSONB` with `->`/`->>`/`@>`/`?` operators, GIN index, `jsonb_set` (3.5.74)
- [x] Full-text search: `FullTextIndex` (inverted index) + `MATCH`/`AGAINST` (3.5.71) + BM25 scoring + `snippet()` highlighter (3.5.73)
- [x] UUID v4/v7 + ARRAY type with GIN index (3.5.76)
- [x] ENUM type with CREATE TYPE persistence + INTERVAL literals/arithmetic (3.5.77)
- [x] INET/CIDR + BIT types (3.5.78)
- [ ] BLOB / CLOB / BINARY / VARBINARY / TEXT types
- [ ] VARCHAR / NVARCHAR / DECIMAL(p,s) / NUMERIC
- [ ] TIMESTAMP / TIMESTAMPTZ / TIME
- [ ] MAP column type (SQL-level; AVRO storage-level support exists)
- [ ] Composite/custom types
- [ ] Geo / spatial (PostGIS-equivalent)
- [x] Vectorized batch execution engine (columnar Batch + SIMD scan/filter/project/aggregate, 3.5.99–3.6.3)

### Phase 4: Replication & HA (6 months)

- [x] WALStreamingReplicator (master → standby, physical) — `WalSender`/`WalReceiver` (Prompt4 #58)
- [x] Sync standby support — `replication.role = standby` + sync ACK (3.3.96)
- [x] LogicalReplicator (CDC, pub/sub) — `LogicalDecoder`/`Publication`/`Subscription` (3.3.95)
- [x] Raft consensus layer — `diesel.replication.raft` (leader election, quorum, replicated log)
- [x] PITR via SQL (RECOVERY_TARGET_TIME) — `PitrManager`/`PointInTimeRecovery` (Prompt4 #43)
- [x] Replication slot / lag monitoring — `ReplicationSlotRegistry` (3.3.95)
- [x] Sharding — `CREATE SHARDED TABLE` + `ShardMap` (3.5.83), distributed query planner (3.5.85)
- [x] 2PC — coordinator + persistent log + startup recovery (3.5.86–3.5.87), timeouts/retries/heuristics (3.5.89)
- [ ] Auto-failover tool on top of Raft (Patroni-equivalent)
- [ ] Read replicas (read-only scale-out pool)

### Phase 5: JDBC & Ecosystem (2 months)

- [x] JDBC driver (`java.sql.Driver` implementation) — `drivers/jdbc/diesel-jdbc` (Prompt4 #55, Hibernate-compatible `DatabaseMetaData`)
- [x] Hibernate dialect — verified via `HibernateTest` (Prompt4 #55)
- [ ] jOOQ support
- [ ] Flyway/Liquibase support
- [ ] GUI client (like pgAdmin / H2 web console)
- [ ] Docker image
- [x] K8s liveness/readiness probes — `k8s/dieseldb-probes.yaml` + `/health/live` + `/health/ready` (Prompt4 #46)
- [ ] Documentation: API docs (Javadoc), quickstart, tutorials

### Phase 6: Performance (3 months)

- [x] Cost-based optimizer — `diesel.optimizer`: StatisticsCollector, CostEstimator, join cost model, access paths, PlanCache (3.5.x)
- [x] Materialized views with CBO query rewrite (3.5.57–3.5.62)
- [x] Bitmap indexes + combined bitmap/B-tree CBO plans (3.6.14–3.6.16)
- [x] INCLUDE covering indexes + index-only scans + MVCC VisibilityMap (3.6.17)
- [x] Adaptive runtime optimization: AdaptiveJoinExecutor, RuntimeStatisticsCollector + auto-ANALYZE, persistent PlanFeedback (3.6.5–3.6.7)
- [x] Parallel single-query execution: parallel scan + parallel aggregation + adaptive/partition-aware parallelism with a CBO cost model (3.6.9–3.6.13)
- [x] TPC-C + TPC-H benchmarks with weekly CI regression gate and cross-engine comparison (3.6.19–3.6.21)
- [x] Web admin UI: Next.js dashboard, SQL editor + EXPLAIN visualizer, user/backup/replication admin (3.6.22–3.6.24)
- [x] Row-Level Security (3.5.90–3.5.93), column-level privileges + masking (3.5.95), TDE at rest (3.5.96–3.5.98)
- [ ] Parallel joins / work-stealing beyond scan + aggregation
- [ ] Columnar storage option
- [ ] Connection pooling (PgBouncer-equivalent protocol)

The development plan followed `analytics/prompt4.md` (159 numbered implementation prompts, R3-001..R3-045) — **all prompts are complete**; per-prompt history is tracked in `PROMPT_STATUS.md`.

---

## Contributing

> 📄 Full contribution guide: [`CONTRIBUTING.md`](../CONTRIBUTING.md) — dev setup, test gates, commit format, PR process.

### How to contribute

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/my-feature`)
3. Make changes, add tests in `src/test/java/diesel/`
4. Run tests: `make test` (see [Test gates](../CONTRIBUTING.md) by change type)
5. Run SonarQube analysis: `mvn sonar:sonar`
6. Commit changes following the existing commit message format (e.g., `3.x.y Prompt N: description`)
7. Open a Pull Request

### Code style

- Java 21 (LTS) — uses modern features (records, sealed classes, pattern matching where applicable)
- SLF4J + Logback for logging
- JUnit Jupiter 5.10.0 for tests
- Awaitility 4.2.0 for async test conditions
- JSR-305 annotations for null-safety
- SonarQube analysis via `sonar-maven-plugin`

### Priority areas for contribution

- **Critical**: complete stub implementations (LogicalDump, LogicalRestore, TablespaceRegistry, PhysicalBackup.triggerCheckpoint)
- **High**: `EXISTS`/`ANY`/`ALL`/`BETWEEN`/`CASE`/`CAST` parsing, remaining data types (BLOB/TEXT/VARCHAR/DECIMAL/TIMESTAMP), polish `TupleVisibility` semantics
- **Medium**: geo/spatial types, stored-function improvements, RENAME TABLE / MODIFY COLUMN, regex operators
- **Performance**: parallel joins + work-stealing, connection pooling, columnar storage
- **Ecosystem**: jOOQ support, Docker image, K8s operator (probes + admin UI already shipped), GUI client, auto-failover tooling on top of Raft

### Sponsors

If DieselDB helps your production workloads, consider sponsoring:
- [GitHub Sponsors](https://github.com/sponsors/Reider85) — main developer (Vasiliy Zhila)

---

## Releases

> 🚧 First tagged stable release (v4.0.0) is planned after Phase 1–2 completion. Current line is `3.6.x`.

DieselDB is in active development (current version `3.6.54` in `pom.xml`). There are:
- Driver publish pipelines shipped for `diesel-jdbc` (Maven Central), `diesel-python` (PyPI), `diesel-node` (npm), `diesel-go` (pkg.go.dev), `diesel-rs` (crates.io) — the engine artifact itself is not yet published
- 1300+ commits on `main` branch (current: `3.6.54 Fix Release on Push tag creation via Git Data API; pass vector module option to javadoc via additionalOptions`)
- The prompt4 plan (159 prompts) is fully complete; historical per-prompt status is in `PROMPT_STATUS.md`

Recent release highlights (3.5.70 → 3.6.54):
- **3.6.41–3.6.42** — Virtual Threads for client handlers (`platform`/`virtual`/`hybrid`), record/pattern-matching code modernization
- **3.6.37–3.6.40** — SELECT result cache (TTL/LRU + `FLUSH CACHE`), `BULK INSERT FROM` + `COPY FROM/TO` + psql `\copy`, batched/error-tolerant bulk loading with `BULK STATUS`
- **3.6.29–3.6.36** — `ALTER TABLE ADD COLUMN DEFAULT` backfill, `DROP COLUMN CASCADE/RESTRICT`, `DROP INDEX`, `TRUNCATE TABLE`, `CREATE/DROP SEQUENCE`
- **3.6.26–3.6.28** — Deadlock prevention policies: wait-die, wound-wait, no-wait + client retry, config-driven switch
- **3.6.22–3.6.24** — Web admin UI: Next.js dashboard, SQL editor + EXPLAIN visualizer + query history, user/backup/replication admin + trace viewer
- **3.6.19–3.6.21** — TPC-C workload (tpmC), TPC-H 22 queries at SF=1, weekly CI benchmark with regression gate + cross-engine comparison (PostgreSQL/MySQL/ClickHouse)
- **3.6.14–3.6.18** — Bitmap indexes (WAH compression, `CREATE BITMAP INDEX`), bitwise AND/OR/NOT + `BitmapScanExecutor`, bitmap CBO cost model, `INCLUDE` covering indexes + index-only scans + MVCC `VisibilityMap`
- **3.6.9–3.6.13** — Parallel query execution: parallel scan, parallel aggregation, adaptive/partition-aware parallelism + CBO parallel cost model (`SET max_parallel_workers`)
- **3.6.5–3.6.8** — Adaptive join executor (hash ↔ nested-loop), `RuntimeStatisticsCollector` (actual vs estimated + auto-ANALYZE), persistent `PlanFeedback` with CBO correction
- **3.5.99–3.6.4** — Vectorized execution: columnar `Batch`, SIMD filter/project/expressions, vectorized aggregate/group-by (`executor.mode`)
- **3.5.90–3.5.98** — Security hardening: Row-Level Security (policies, `BYPASSRLS`, `current_tenant()`), column-level privileges + masking, TDE (AES-256-GCM pages, KMS/Vault keys, rotation, encrypted WAL segments)
- **3.5.83–3.5.89** — Sharding: `CREATE SHARDED TABLE` + `ShardMap`, distributed query planner, 2PC coordinator with persistent log, recovery and heuristic resolution
- **3.5.79–3.5.82** — Stored functions: `CREATE/DROP FUNCTION`, volatility + inlining, TABLE-returning functions, named/default arguments, `generate_series`
- **3.5.74–3.5.78** — Data types: `JSONB` (operators + GIN + `jsonb_set`), UUID v4/v7 + `ARRAY` (+ GIN), `ENUM` + `INTERVAL`, `INET`/`CIDR` + `BIT`
- **3.5.71–3.5.73** — Full-text search: inverted `FullTextIndex` + `CREATE FTS INDEX` + `MATCH`/`AGAINST`, BM25 scoring, `snippet()` highlighter
- **3.5.67–3.5.69** — Views: `CREATE VIEW` / `OR REPLACE`, updatable views with DML rewrite, `WITH CHECK OPTION`, `DROP TABLE ... CASCADE` dependencies
- **3.5.63–3.5.66** — Triggers: BEFORE/AFTER row triggers, statement-level triggers, priority ordering, `DROP TRIGGER`
- **3.5.57–3.5.62** — Materialized views: `CREATE MATERIALIZED VIEW`, REFRESH (manual / ON COMMIT / EVERY + CONCURRENTLY), incremental delta journal, CBO query rewrite with `EXPLAIN` MV scan
- **3.5.4x–3.5.5x** — CTE (recursive + materialization hints), window functions (15 classes), UNION/INTERSECT/EXCEPT, LATERAL/APPLY joins, FK/CHECK/NOT NULL/DEFAULT constraints, partitioning (RANGE/LIST/HASH + pruning + EXCHANGE), UPSERT (`ON CONFLICT`) + `RETURNING`
- **3.5.3x–3.5.4x** — Cost-based optimizer: statistics collector, histograms, cost estimator, join order enumeration, predicate push-down, subquery unnesting, plan cache; partition pruning integrated
- **3.5.2x–3.5.3x** — Raft consensus (`diesel.replication.raft`), savepoints (`SAVEPOINT` / `ROLLBACK TO` / `RELEASE`), multi-page production catalog
- **3.3.99** — O(1) LRU eviction policy with unpinned-page queue
- **3.3.96 / 3.3.95 / 3.3.93** — Replication: sync standby ACK, replication slots, physical WAL streaming
- **3.3.85 / 3.3.84** — libpq v3 wire protocol + SCRAM-SHA-256 auth + psql meta-commands
- **3.3.87 / 3.3.86** — Drivers: Go, Rust, Python, Node.js, JDBC (Hibernate-compatible)
- **3.3.83 / 3.3.82 / 3.3.81** — CRC32C hardware-accelerated checksums, `ChecksummedPage`, background `PageScrubber` + `CheckpointStrategy`
- **3.3.74 / 3.3.69 / 3.3.68** — Health endpoints, Prometheus `/metrics`, `MetricsRegistry`
- **3.3.66** — PITR (Point-in-Time Recovery) via commit-timestamped WAL replay
- **3.3.63 / 3.3.44** — Incremental physical backup + `BackupScheduler` (5-field cron)

For installation today, use `mvn install` from source:

```bash
git clone https://github.com/Reider85/dieseldb.git
cd dieseldb
mvn install -DskipTests
```

Then in your `pom.xml` (local Maven repo only):

```xml
<dependency>
  <groupId>com.dieseldb</groupId>
  <artifactId>dieseldb</artifactId>
  <version>3.6.54</version>
</dependency>
```

Drivers (published to package registries):

```xml
<!-- JDBC driver (Maven Central) -->
<dependency>
  <groupId>com.dieseldb</groupId>
  <artifactId>diesel-jdbc</artifactId>
  <version>0.1.0</version>
</dependency>
```

```bash
# Python (PyPI)
pip install diesel-python

# Node.js (npm)
npm install diesel-node

# Go (pkg.go.dev)
go get github.com/Reider85/dieseldb/drivers/go/diesel-go

# Rust (crates.io)
cargo add diesel-rs
```

---

## License

DieselDB is licensed under the **Apache License, Version 2.0** — see [LICENSE](../LICENSE) for the full text.

```
Copyright 2026 Reider85 (Vasiliy Zhila)

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
```

Contributions are submitted under the same license — see [CONTRIBUTING.md](../CONTRIBUTING.md).

---

## Acknowledgments

DieselDB is developed by:

- **Reider85 (Vasiliy Zhila)** — main developer
- **qwen-intl** — AI agent (Qwen International)
- **openhands-agent** — AI agent (OpenHands)

The project follows an **AI-driven development workflow** — each commit corresponds to a specific "prompt" given to an AI agent, visible in commit messages (e.g., `3.6.42 Prompt4 #159: record/record-pattern refactoring, pattern matching switch, code style guide`).

### Architectural inspiration

DieselDB implements patterns from:
- **PostgreSQL** — ARIES recovery, MVCC, SSI (Serializable Snapshot Isolation)
- **InnoDB (MySQL)** — Buffer pool LRU, page-based storage, slotted page layout
- **DB2 / Oracle** — ARIES (Algorithm for Recovery and Isolation Exploiting Semantics)
- **MySQL 8.0+** — Online `ALTER TABLE` algorithms (DEFAULT/COPY/INPLACE)
- **Raft (etcd/Consul)** — consensus and leader election

### Dependencies

| Library | Version | Purpose |
|---|---|---|
| `org.junit.jupiter:junit-jupiter` | 5.10.0 | Test framework |
| `org.slf4j:slf4j-api` | 2.0.12 | Logging facade |
| `ch.qos.logback:logback-classic` | 1.5.6 | Logging implementation |
| `org.awaitility:awaitility` | 4.2.0 | Async test conditions |
| `com.github.luben:zstd-jni` | 1.5.6-6 | ZSTD compression |
| `org.lz4:lz4-java` | 1.8.0 | LZ4 compression |
| `org.xerial.snappy:snappy-java` | 1.1.10.5 | Snappy compression |
| `com.fasterxml.jackson.core:jackson-core` | 2.17.2 | JSON (wrapped via streaming adapters) |
| `com.google.code.gson:gson` | 2.8.9 | JSON (alternative adapter) |
| `org.apache.avro:avro` | 1.12.0 | AVRO serialization |
| `com.google.code.findbugs:jsr305` | 3.0.2 | `@Nullable` / `@Nonnull` annotations |

---

## Contact

- **Repository**: [https://github.com/Reider85/dieseldb](https://github.com/Reider85/dieseldb)
- **Issues**: [https://github.com/Reider85/dieseldb/issues](https://github.com/Reider85/dieseldb/issues) — for bug reports and feature requests
- **Author**: Reider85 (Vasiliy Zhila)

---

*DieselDB — production-grade Java database engine with ARIES recovery, WAL, page-based storage, online schema changes, SSI concurrency control, a cost-based optimizer, JSONB/full-text search/stored functions, Row-Level Security and TDE, sharding with 2PC, physical streaming replication with Raft consensus, vectorized + parallel execution, and Prometheus-based observability. Under active development toward v4.0.0 stable release.*
