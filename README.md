<div align="center">

# DieselDB

**Production-grade database engine in pure Java 21 — ARIES recovery, MVCC/SSI, WAL, cost-based optimizer, Raft replication. No JVM bloat excuses: this is a real DBMS, built like PostgreSQL, in Java.**

[![CI](https://github.com/Reider85/dieseldb/actions/workflows/ci.yml/badge.svg)](https://github.com/Reider85/dieseldb/actions/workflows/ci.yml)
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
| ⚡ **Concurrency** | MVCC with SSI for SERIALIZABLE, granular lock manager, deadlock detection, savepoints, online `ALTER TABLE` |
| 🧠 **Optimizer** | Cost-based planner: statistics + histograms, join order enumeration, predicate push-down, access paths, plan cache |
| 📝 **SQL** | CTE + recursive CTE, window functions, UNION/INTERSECT/EXCEPT, LATERAL/OUTER APPLY, ON CONFLICT upsert, RETURNING, FK/CHECK constraints, views, materialized views, triggers, partitioning |
| 🔌 **Protocols** | Native binary protocol v2 (ZSTD compression) + **libpq wire protocol with SCRAM-SHA-256** — connect `psql` directly |
| 🌍 **Drivers** | JDBC, Python, Node.js, Go, Rust |
| 📡 **HA** | Physical streaming replication + slots + sync standby, logical CDC (publications/subscriptions), Raft consensus |
| 🔍 **Observability** | Prometheus `/metrics`, `/health` liveness/readiness probes, 9 JMX MBeans, slow query log, Grafana dashboard |
| 🔐 **Security** | RBAC (8 actions), TLS 1.3/mTLS/SNI multi-tenant, async audit log |

**609 source classes · 521 test classes · ~247K lines of Java** — built with an AI-driven prompt-by-prompt workflow, each step verified by tests.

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

## 📚 Full documentation

Everything — architecture diagram, SQL reference, storage engines, replication, configuration, roadmap — lives in the **[extended README](analytics/README.md)**.

## Contributing

PRs are welcome! Good first areas: full-text search SQL integration, JSON column type, EXISTS/BETWEEN parsing. See [CONTRIBUTING.md](CONTRIBUTING.md).

---

<div align="center">

If DieselDB looks interesting — **give it a ⭐** to follow the roadmap to v3.5.70.

Apache-2.0 · © Reider85 (Vasiliy Zhila)

</div>
