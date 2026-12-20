<div align="center">

# DieselDB

**Production-grade database engine in pure Java 21 — ARIES recovery, MVCC/SSI, WAL, cost-based optimizer, JSONB + full-text search, stored functions, RLS + TDE, sharding with 2PC, vectorized + parallel execution, Raft replication. No JVM bloat excuses: this is a real DBMS, built like PostgreSQL, in Java.**

[![CI](https://github.com/Reider85/dieseldb/actions/workflows/ci.yml/badge.svg)](https://github.com/Reider85/dieseldb/actions/workflows/ci.yml)
[![Website](https://img.shields.io/website?url=https%3A%2F%2Freider85.github.io%2Fdieseldb%2F&label=website)](https://reider85.github.io/dieseldb/)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Java](https://img.shields.io/badge/Java-21%20LTS-orange.svg)](https://openjdk.org/projects/jdk/21/)
[![Stars](https://img.shields.io/github/stars/Reider85/dieseldb?style=social)](https://github.com/Reider85/dieseldb/stargazers)
[![PRs Welcome](https://img.shields.io/badge/PRs-welcome-brightgreen.svg)](https://github.com/Reider85/dieseldb/pulls)

▶️ **30-second demo — real CLI client, real server:**

<img src="assets/demo.gif" alt="DieselDB CLI demo: connect, create table, insert, select, window function, explain" width="880"/>

</div>

---

## What you get

| | |
|---|---|
| 🗄 **Storage engine** | Page-based storage with BufferPool (LRU, O(1) eviction, O_DIRECT), slotted pages, CRC32C checksums, background scrubber |
| 🛡 **Durability** | ARIES crash recovery (Analysis → Redo → Undo), segmented WAL with group commit, PITR, physical + incremental backups |
| ⚡ **Concurrency** | MVCC with SSI for SERIALIZABLE, granular lock manager, deadlock detection + prevention policies (wait-die/wound-wait/no-wait), savepoints, online `ALTER TABLE` |
| 🧠 **Optimizer** | Cost-based planner: statistics + histograms, join order enumeration, predicate push-down, access paths (Seq/Index/Bitmap/Index-only), plan cache, runtime cardinality feedback + auto-ANALYZE, adaptive join switching |
| 🚀 **Execution** | SIMD-vectorized batch execution (`jdk.incubator.vector`), opt-in parallel scan/aggregation with a CBO cost model, TPC-C/TPC-H verified with weekly CI regression gate |
| 📝 **SQL** | CTE + recursive CTE, window functions, UNION/INTERSECT/EXCEPT, LATERAL/OUTER APPLY, ON CONFLICT upsert, RETURNING, FK/CHECK constraints, views, materialized views, triggers, partitioning, JSONB (GIN), full-text search (BM25 + snippet), stored functions, sequences, TRUNCATE, BULK INSERT + COPY |
| 🔌 **Protocols** | Native binary protocol v2 (ZSTD compression) + **libpq wire protocol with SCRAM-SHA-256** — connect `psql` directly, `\copy` included |
| 🌍 **Drivers** | JDBC, Python, Node.js, Go, Rust + Next.js web admin UI |
| 📡 **HA** | Physical streaming replication + slots + sync standby, logical CDC (publications/subscriptions), Raft consensus, sharding with distributed planner + 2PC |
| 🔍 **Observability** | Prometheus `/metrics`, `/health` liveness/readiness probes, 9 JMX MBeans, slow query log, Grafana dashboard, web admin UI with EXPLAIN visualizer |
| 🔐 **Security** | RBAC (8 actions + column-level grants + masking), Row-Level Security policies, TLS 1.3/mTLS/SNI multi-tenant, TDE at rest (AES-256-GCM, KMS/Vault), async audit log |

**842 source classes · 743 test classes · ~276K lines of Java** — built with an AI-driven prompt-by-prompt workflow (159-prompt production roadmap complete), each step verified by tests.

## Quick start

```bash
git clone https://github.com/Reider85/dieseldb.git
cd dieseldb

mvn package                # build
./start-server.sh          # server on :3306 (+ libpq :5432, metrics :9090)
./start-client.sh          # SQL REPL: diesel>
```

```sql
diesel> CREATE TABLE products (id LONG PRIMARY KEY, name STRING, price LONG);
diesel> SELECT name, RANK() OVER (ORDER BY price DESC) AS rnk FROM products;
```

Embedded mode is one line: `Database db = new Database("/path/to/data");`

## 🌐 Website

A landing page with benchmarks, feature overview and quick-start guide: **[reider85.github.io/dieseldb](https://reider85.github.io/dieseldb/)**

## 📚 Full documentation

Everything — architecture diagram, SQL reference, storage engines, replication, configuration, roadmap — lives in the **[extended README](analytics/README.md)**.

## Contributing

PRs are welcome! Good first areas: `EXISTS`/`ANY`/`ALL`/`CASE`/`CAST` parsing, remaining data types (TEXT/VARCHAR/DECIMAL/TIMESTAMP), logical auto-failover on top of Raft. See [CONTRIBUTING.md](CONTRIBUTING.md).

---

<div align="center">

If DieselDB looks interesting — **give it a ⭐** to follow the roadmap to v4.0.0.

Apache-2.0 · © Reider85 (Vasiliy Zhila)

</div>
