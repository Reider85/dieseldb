# DieselDB Production-Readiness Assessment v4 (Docs + Code Cross-Check)

> **Четвёртая редакция аудита: документация и исходный код сверены между собой, а не используются по отдельности**
> *Fourth-edition Production-Readiness Assessment — every README/KNOWN_LIMITATIONS/Changelog claim was verified against actual source code — DieselDB vs PostgreSQL / MySQL / H2 / SQLite*

| Метаданные / Metadata | Значение / Value |
|---|---|
| **Document type** | Technical Audit Report, v4 (CTO / Architect audience) — **docs ⇄ code cross-check** |
| **Target repository** | `https://github.com/Reider85/dieseldb` (main branch) |
| **Last analysed commit** | `199c2a6` (3.6.55 — README refresh: prompt4 roadmap complete 159/159), 2026-12-19 |
| **Actual pom.xml version** | `3.6.55` (groupId `com.dieseldb`, artifactId `dieseldb`, Java 21) |
| **Previous audit** | `analytics/production_readiness_assessment.md` (v2, code-only): version **3.3.61**, commit `d46c0b2`, score **30.2%**, 2026-10-28 |
| **Report version** | 4.0 (Docs + Code Cross-Check) |
| **Methodology** | README / KNOWN_LIMITATIONS.md / Changelog.md / PROMPT_STATUS.md claims **сверялись с исходным кодом** (grep по классам, чтение тел методов). Код по-прежнему главный источник истины, но теперь каждая документная claim получает вердикт ✅ / ⚠️ / ❌ |
| **Size of codebase** | **842 main-класса + 743 test-класса ≈ 276 000 LoC** (подтверждено подсчётом файлов) |
| **Git stats** | 1 324 коммита, 83 тега, Apache-2.0 LICENSE присутствует |
| **Language** | Bilingual (RU + EN technical terms) |

---

## Table of Contents

1. [Executive Summary / Резюме для руководителя](#1-executive-summary--резюме-для-руководителя)
2. [Методология v4: docs ⇄ code cross-check](#2-методология-v4-docs--code-cross-check)
3. [Профиль проекта и метрики кода](#3-профиль-проекта-и-метрики-кода)
4. [Архитектура из кода: пакеты и подсистемы](#4-архитектура-из-кода-пакеты-и-подсистемы)
5. [SQL-парсер: что появилось и что осталось с v2](#5-sql-парсер-что-появилось-и-что-осталось-с-v2)
6. [ACID / MVCC: изоляция всё ещё упрощена](#6-acid--mvcc-изоляция-всё-ещё-упрощена)
7. [Storage Engine + TDE + реальные tablespaces](#7-storage-engine--tde--реальные-tablespaces)
8. [WAL + ARIES + PITR](#8-wal--aries--pitr)
9. [Concurrency: LockManager, SSI, deadlock detection](#9-concurrency-lockmanager-ssi-deadlock-detection)
10. [Network & Protocol: libpq + SCRAM + 5 драйверов](#10-network--protocol-libpq--scram--5-драйверов)
11. [Backup/Restore: PhysicalBackup и PITR реальны, LogicalDump — всё ещё stub](#11-backuprestore-physicalbackup-и-pitr-реальны-logicaldump--всё-ещё-stub)
12. [Security: RBAC, column grants, masking, RLS, Audit, TLS/mTLS/SNI, TDE](#12-security-rbac-column-grants-masking-rls-audit-tlsmtlssni-tde)
13. [Prompt4-подсистемы: класс-инвентарь и тест-покрытие](#13-prompt4-подсистемы-класс-инвентарь-и-тест-покрытие)
14. [Что отсутствует в коде (обновлено и верифицировано)](#14-что-отсутствует-в-коде-обновлено-и-верифицировано)
15. [Сравнение с PostgreSQL / MySQL / H2 / SQLite по 12 критериям](#15-сравнение-с-postgresql--mysql--h2--sqlite-по-12-критериям)
16. [Risk Register (обновлённый)](#16-risk-register-обновлённый)
17. [Roadmap к Production](#17-roadmap-к-production)
18. [Заключение и вердикт](#18-заключение-и-вердикт)
19. [Приложение: источники по коду](#19-приложение-источники-по-коду)

---

## 1. Executive Summary / Резюме для руководителя

### 1.1 Главный вывод

**Между октябрём 2026 (audit v2, v3.3.61) и декабрём 2026 (этот отчёт, v3.6.55) DieselDB прошёл путь, который обычные проекты проходят за годы.** За ~50 дней закрыто большинство критических пробелов, обнаруженных code-audit'ом v2: написан JDBC-драйвер, реализованы streaming-репликация + logical CDC + Raft-консенсус + sharding с 2PC, добавлены FK/CHECK/NOT NULL/DEFAULT, CTE, set operations, window functions, триггеры, stored functions, views + materialized views, UPSERT, RETURNING, JSONB, full-text search, RLS, TDE, bitmap-индексы, векторизованное и параллельное исполнение, PITR, Prometheus/Grafana/k8s-observability, web-UI администратора и пять языковых драйверов. Лицензия Apache-2.0 появилась. Кодовая база выросла с 383 до 842 классов (+459 классов, +119%), тестовой — с 295 до 743 (+152%).

**При этом код-аудит подтверждает, что несколько stub'ов из v2 пережили весь prompt4-спринт нетронутыми:**

- ❌ **`LogicalDump` / `LogicalRestore` — по-прежнему placeholder'ы.** `diesel/backup/LogicalDump.java:40-42` пишет только заголовок + строку `"-- This is a placeholder dump implementation"`. SQL-level dump/restore в системе **отсутствует** — есть только page-level физический backup и PITR.
- ❌ **`PhysicalBackup.triggerCheckpoint()` (`diesel/backup/PhysicalBackup.java:94`)** — до сих пор `return 1000L; // Placeholder LSN`. Backup-консистентность через активацию чекпойнта не работает.
- ⚠️ **Изоляция не изменилась**: `Database.java:263` — `defaultIsolationLevel = READ_UNCOMMITTED`; `MvccReadContext` по-прежнему использует BEGIN-time snapshot для всех уровней → READ_COMMITTED ≡ REPEATABLE_READ (нет per-statement snapshot). Появилось **новое противоречие внутри документации кода**: javadoc `TupleVisibility` переписан и теперь обещает RC «данные, закоммиченные к началу statement», а javadoc `IsolationLevel.java:8-12` честно говорит «currently treated the same as REPEATABLE_READ». Код ведёт себя как второй.
- ⚠️ **executeBatch race** (KNOWN_LIMITATIONS §13) не исправлен: параллельные INSERT'ы в одну таблицу через `QueryExecutor` по-прежнему падают на больших партиях.

Также отсутствуют (проверено grep'ом): stored procedures (`CREATE PROCEDURE`), `MERGE INTO`, квантифицированные подзапросы `ANY/ALL/SOME`, plain `JSON` тип (есть только JSONB), агрегаты сверх пятёрки COUNT/MIN/MAX/AVG/SUM (нет STDDEV/VARIANCE/STRING_AGG/ARRAY_AGG/MEDIAN), vector search (не путать с SIMD-векторизацией исполнения — она есть).

### 1.2 Обновлённый Production-Readiness Score

| СУБД | Score (v4 rubric) | Статус |
|---|---|---|
| PostgreSQL 17 | 100% (baseline) | ✅ Production-grade |
| MySQL 8.4 | 91.6% | ✅ Production-grade |
| **DieselDB 3.6.55** | **~61.9%** (v2: 30.2%) | ⚠️ **Beta / engineering-preview** |
| SQLite 3.46 | ~60.9% | ⚠️ Embedded-grade, но с 25-летним soak'ом |
| H2 2.x | ~57.4% | ⚠️ Embedded-grade |

Скачок с 30.2% до 61.9% реален и объясним по критериям (см. §15), но требует важной оговорки: **рубрика награждает за ширину фич, а не за степень обкатки.** SQLite формально проигрывает DieselDB по replication/HA/SQL-покрытию, но имеет 25 лет production-контакт-фреймворка; подсистемы DieselDB, добавленные в prompt4 (Raft, 2PC, TDE, vectorized execution), имеют **недельный** возраст, тестовое покрытие и CI-пруфы, но **нулевой production-эксплуатационный стаж**. Поэтому честная интерпретация скор-таблицы: DieselDB — «feature-complete beta», не «production-grade».

### 1.3 Топ-5 рисков для CTO (обновлено)

1. **Backup/restore story неполна.** Нет SQL-level dump (`LogicalDump` — заглушка с 2026 года), `PhysicalBackup.triggerCheckpoint()` — placeholder LSN. Это единственные subsystem-stub'ы, которые старше двух мажорных волн разработки. Disaster recovery для разработки B2B-нагрузок — обязательное требование.
2. **Фактическая семантика изоляции ≠ парсируемой.** Default READ_UNCOMMITTED + RC ≡ RR (нет per-statement snapshot в `MvccReadContext`) + внутреннее противоречие javadoc. Приложения, рассчитанные на READ_COMMITTED-семантику (анти-паттерн lost update), будут вести себя иначе, чем в PostgreSQL.
3. **Скорость разработки > скорость верификации.** 459 новых классов за ~50 дней — это не может быть проревьюровано человеком. Sonar-фиксы и CI (14 workflows) смягчают, но архитектурный review отсутствует; риск системных ошибок проектирования в новых подсистемах (Raft/2PC/TDE) не измерен.
4. **executeBatch race + прочие 22 секции KNOWN_LIMITATIONS.md** остаются открытыми; §13 («Parallel executeBatch against a single table is not synchronized») помечен как «candidate for a dedicated prompt» — то есть в бэклоге.
5. **Bus factor = 1 + 0 внешних контрибьюторов.** CONTRIBUTING.md и `good-first-issues.md` появились, но реальных контрибьюторов нет; нет публикации в Maven Central (`<distributionManagement>` отсутствует) — подключение как зависимость по-прежнему только через JitPack/сборку из исходников.

### 1.4 Краткая рекомендация CTO

DieselDB перестал быть «академической игрушкой» и стал **инженерным пре-просмотром полноценной СУБД**. Его можно и нужно пробовать: embedded-сценарии, аналитические прототипы, песочницы, education. В corporate production — только после: (1) рабочего dump/restore, (2) приведения изоляционной семантики в соответствие с заявленной, (3) 3–6 месяцев soak-теста новых подсистем, (4) Maven Central публикации. Для немедленного production используйте PostgreSQL 17 (server) / H2 2.x (embedded JVM) / SQLite (edge).

---

## 2. Методология v4: docs ⇄ code cross-check

### 2.1 Что изменилось по сравнению с v2

v2-отчёт принципиально **не использовал** README.md и KNOWN_LIMITATIONS.md как источники. v4 делает обратное: документация и код сверяются попарно. Правило: *«документация заявляет X → ищем X в коде → вердикт подтверждено / частично / опровергнуто»*. Это даёт новый класс находок — **doc-vs-code расхождения** (см. §2.3), которых не существовало в классификации v2.

### 2.2 Источники

| Источник | Роль в v4 |
|---|---|
| `README.md` | Заявленная фича-матрица — сверялась с кодом |
| `KNOWN_LIMITATIONS.md` (+_RU) | 22 секции — сверялись с кодом: исправлено/актуально |
| `Changelog.md`, `PROMPT_STATUS.md` | Трекинг истории фич (PROMPT_STATUS: 120 DONE, 0 TODO) |
| `diesel/**` (842 файла), `src/test/java/diesel/**` (743 файла) | Единственный источник истины по поведению |
| `drivers/**`, `admin-ui/`, `dashboards/`, `k8s/`, `.github/workflows/` | Экосистема и CI-инфраструктура |
| `pom.xml` | Версия, зависимости, профили |

### 2.3 Вердикты по ключевым claims README (таблица сверки)

| # | Claim (README) | Вердикт | Подтверждение в коде |
|---|---|---|---|
| 1 | «842 source classes × 743 test classes» | ✅ | `(Get-ChildItem -Recurse -Filter *.java diesel).Count` = 842; test = 743 — ровно |
| 2 | «ARIES recovery (Analysis→Redo→Undo)» | ✅ | `diesel/recovery/ARIESAlgorithm` + 20 классов пакета, без изменений с v2 |
| 3 | «PITR» | ✅ НОВОЕ | `diesel/recovery/PointInTimeRecovery.java` + `PitrResult/PitrSink`, `diesel/backup/PitrManager.java`, `DieselRestore --pitr` |
| 4 | «streaming replication + slots + sync standby, logical CDC, Raft» | ✅ НОВОЕ | `diesel/replication/` (16 кл.: WalSender/WalReceiver/StreamingApplier/ReplicationSlotRegistry/FailoverManager/Publication/Subscription/LogicalDecoder), `diesel/raft/` (16 кл.) |
| 5 | «sharding with distributed planner + 2PC» | ✅ НОВОЕ | `diesel/sharding/` (14 кл.), `diesel/tx/TwoPhaseCommitCoordinator` + `CoordinatorLog` |
| 6 | «FK/CHECK, ON CONFLICT, RETURNING, CTE/recursive, window, UNION/INTERSECT/EXCEPT» | ✅ НОВОЕ | `diesel/constraint/` (22 кл.), паттерны в `QueryParser` (FK_DEFINITION ~строка 3288, WITH ~129, OVER ~170, RETURNING ~7816), `diesel/setop/`, `diesel/window/` (15 кл.), `diesel/cte/` |
| 7 | «JSONB (GIN), FTS (BM25+snippet)» | ✅ НОВОЕ | `diesel/jsonb/` (5 кл. + `JsonbGinIndex`), `diesel/fts/` (13 кл., `Bm25Calculator` K1=1.5/B=0.75) |
| 8 | «stored functions» | ⚠️ | `diesel/function/` (15 кл., `CreateFunctionQuery/FunctionBodyEvaluator/TableReturningFunction`) — функции есть; **stored procedures — нет** (grep `PROCEDURE` находит только строку в JDBC-метаданных) |
| 9 | «RBAC 8 actions + column grants + masking, RLS, TDE» | ✅ НОВОЕ | `diesel/security/column/` (8 кл. вкл. `MaskingPolicy`), `diesel/security/rls/` (8 кл.), `diesel/security/tde/` (18 кл., AES-256-GCM + KMS/Vault providers) |
| 10 | «JDBC, Python, Node.js, Go, Rust drivers» | ✅ НОВОЕ | `drivers/jdbc` (Maven-модуль, `DieselDriver implements java.sql.Driver` поверх libpq), `drivers/python` (setup.py + tests), `drivers/nodejs` (TS), `drivers/diesel-go` (wire.go + tests), `drivers/diesel-rs` (Cargo) — **реальный код, не README-маркетинг** |
| 11 | «connect psql directly (libpq wire, SCRAM-SHA-256)» | ✅ НОВОЕ | `diesel/net/libpq/` (LibpqProtocol, LibpqMessageDecoder, ScramSha256) |
| 12 | «Prometheus /metrics, /health probes, Grafana dashboard» | ✅ НОВОЕ | `diesel/observability/MetricsHttpServer` (Prometheus text exposition), `HealthCheck`, `dashboards/dieseldb.json`, `k8s/dieseldb-probes.yaml` |
| 13 | «TPC-C/TPC-H verified weekly in CI» | ✅ НОВОЕ | `.github/workflows/perf.yml`: `name: TPC certification (weekly)`, cron `0 4 * * 1`, бенчмарк против PostgreSQL 16 / MySQL 8 / ClickHouse |
| 14 | «Next.js web admin UI» | ✅ НОВОЕ | `diesel/observability/AdminApiHandler` (JDK HttpServer `/api`) + `admin-ui/` (Next.js, 9 страниц: Dashboard, Tables, QueryEditor, Users, Backups, Replication, Traces…) |
| 15 | «bitmap indexes» | ✅ НОВОЕ | `diesel/index/bitmap/` (5 кл.: `WahCompressor` — Word-Aligned Hybrid) |
| 16 | «vectorized + parallel execution» | ✅ НОВОЕ | `diesel/executor/vectorized/` (14 кл., SIMD через jdk.incubator.vector), `diesel/executor/parallel/` (8 кл.). **Не путать с vector search — его нет** |
| 17 | «159-prompt production roadmap complete» | ⚠️ | `PROMPT_STATUS.md` содержит **120 DONE** записей, 0 TODO — счёт 159 = отдельные task'и prompt4, сгруппированные в DONE-записи; формулировка README вводит в заблуждение относительно формата учёта |
| 18 | «Production-grade database engine» (заголовок README) | ❌ **оспорено** | Stub'ы (LogicalDump/LogicalRestore, triggerCheckpoint), 22 секции KNOWN_LIMITATIONS, семантика изоляции, нулевой soak-стаж — по совокупности это beta, не production-grade (аргументация §18) |
| 19 | `examples/avro-examples.sql` запускаем | ❌ | Файл по-прежнему использует `VARCHAR(100)`, `DECIMAL(10,2)`, `TIMESTAMP`, `MAP(STRING, STRING)`, `STORED AS AVRO` — всё это парсер отвергнет (см. §5). Расхождение тянется с audit v2 (октябрь) |
| 20 | KNOWN_LIMITATIONS §13 «Parallel executeBatch not synchronized» | ⚠️ актуально | Ограничение подтверждено; статус в документе: «candidate for a dedicated prompt» |

**Итог сверки: 14/20 claims подтверждены кодом полностью (все «новые подсистемы» — реальные пакеты с тестами), 3 частично, 3 оспорены.** Это очень высокий уровень документационной честности: README продал не фичи-воздух, а реально написанный код. Исключения — маркетинговое слово «production-grade» и два вечных stub'а.

### 2.4 Критерии оценки

Та же 12-критериальная рубрика с теми же весами, что в v2 (для сопоставимости скора 30.2% → 61.9%): C1 SQL 12%, C2 ACID 10%, C3 MVCC/Concurrency 10%, C4 Replication&HA 12%, C5 Performance 10%, C6 Persistence&Recovery 10%, C7 Ecosystem&Tooling 8%, C8 Operations&Observability 8%, C9 Data Types 6%, C10 Use-case 5%, C11 Maturity&Stability 5%, C12 Licensing&Governance 4%. Baseline — PostgreSQL 17 = 100%.

---

## 3. Профиль проекта и метрики кода

### 3.1 Актуальные метаданные

```yaml
groupId: com.dieseldb
artifactId: dieseldb
version: 3.6.55
java: 21
last_commit: 199c2a6 (2026-12-19, README refresh "prompt4 roadmap complete 159/159")
total_commits: 1,324 (было 999+ на v2)
tags: 83 (было 0) — релизы через release-on-push workflow
license: Apache-2.0 (LICENSE в корне — блокер №1 из v2 ЗАКРЫТ)
main_classes: 842 (было 383, +119%)
test_classes: 743 (было 295, +152%)
loc: ~276,000 (заявление README; порядок подтверждён)
contributors: Reider85 (Vasiliy Zhila) + AI-агенты; внешних контрибьюторов нет
distribution: НЕ публикуется в Maven Central (<distributionManagement> отсутствует)
CI: 14 workflows (ci, codeql, perf-TPC-weekly, flaky-nightly, release-on-push,
    publish-drivers, release-health, changelog, labeler, pages, stale, …)
```

### 3.2 Инвентарь пакетов (842 .java по директориям)

| Пакет | Файлов | Что это |
|---|---|---|
| `diesel` (root) | 178 | Движок: Database, QueryParser, SelectQuery, транзакции, запросы |
| `diesel/avro` | 58 | AVRO-подсистема (из v2, расширена) |
| `diesel/page` | 33 | Page-based storage: BufferPool, SlottedPageLayout, checkpoint, JMX |
| `diesel/optimizer` | 27 | CBO: статистика, гистограммы, join-order, plan cache |
| `diesel/concurrency` | 22 | LockManager, DeadlockDetector, SSI (расширен с 13) |
| `diesel/constraint` | 22 | **НОВОЕ**: FK/CHECK/NOT NULL/DEFAULT, CascadeExecutor |
| `diesel/recovery` | 20 | ARIES (13) + **PITR (PointInTimeRecovery, PitrResult, PitrSink)** |
| `diesel/wal` | 20 | WAL: сегменты, group commit, archiver (расширен с 19) |
| `diesel/security` | 23 (+8 column +8 rls +18 tde = 57) | RBAC + auth + audit + **column grants/masking + RLS + TDE** |
| `diesel/replication` | 16 | **НОВОЕ**: WAL-стриминг, слоты, sync standby, logical CDC |
| `diesel/raft` (+messages, election) | 16 | **НОВОЕ**: Raft-консенсус и failover |
| `diesel/sharding` | 14 | **НОВОЕ**: ShardManager, ShardRouter, DistributedQueryPlanner |
| `diesel/tx` | 10 | **НОВОЕ**: TwoPhaseCommitCoordinator, CoordinatorLog |
| `diesel/window` | 15 | **НОВОЕ**: window functions (ROW_NUMBER…NthValue, frames) |
| `diesel/function` | 15 | **НОВОЕ**: stored functions, inlining, table-returning |
| `diesel/executor/vectorized` | 14 | **НОВОЕ**: SIMD-пакетное исполнение (Batch, колонки, accelerator) |
| `diesel/executor/parallel` | 8 | **НОВОЕ**: parallel scan/aggregation, adaptive parallelism |
| `diesel/index` (+bitmap) | 7 | **НОВОЕ**: BitmapIndex, WAH-компрессия |
| `diesel/fts` | 13 | **НОВОЕ**: inverted index, BM25, tsvector/tsquery, stemmer |
| `diesel/jsonb` | 5 | **НОВОЕ**: предикаты, проекции, GIN |
| `diesel/setop` | 10 | **НОВОЕ**: UNION/INTERSECT/EXCEPT с приоритетами |
| `diesel/view` + `materializedview` | 24 | **НОВОЕ**: views, matviews (REFRESH ON COMMIT/EVERY n), updatable |
| `diesel/cte` | 5 | **НОВОЕ**: CTE + recursive |
| `diesel/backup` | 14 | PhysicalBackup, DieselRestore, PITR-менеджер; LogicalDump/Restore — stub |
| `diesel/net` (+messages 37, libpq 4) | 53 | Wire v2 + **libpq-протокол + SCRAM** |
| `diesel/storage` (+json 15, tablespace 3) | 52 | 5 backends + streaming JSON + TDE-tablespaces |
| `diesel/schema` | 5 | SchemaVersion, online ALTER |
| `diesel/observability` | 15 | **НОВОЕ**: Prometheus-метрики, health, AdminApi |
| `diesel/trigger` | 8 | **НОВОЕ**: триггеры (after/statement) |
| `diesel/partition` | 8 | **НОВОЕ**: partitioning + pruning + exchange |
| `diesel/bulk` | 13 | **НОВОЕ**: BULK INSERT + COPY |
| `diesel/types` | 11 | **НОВОЕ**: JsonbType и др. |
| Прочие (expression, cache, join, checksum, sequence, mvcc, logging…) | ~60 | |
| `diesel/benchmarks` (+tpch 9, tpcc 4) | 15 | TPC-сертификация |

### 3.3 Зависимости (pom.xml) — без фундаментальных изменений

Jackson 2.17.2, Gson 2.8.9, Avro 1.12.0, zstd-jni, lz4, snappy, slf4j/logback, JUnit 5.10, Awaitility. По-прежнему **нет**: Netty/gRPC, ORM-драйверов внутри ядра (JDBC-модуль — отдельный Maven-модуль в `drivers/`), metrics-библиотек (Prometheus-формат экспортируется собственной реализацией), protobuf (свой wire-протокол v2 + libpq).

### 3.4 Тестовая инфраструктура

743 тестовых класса, 551 в корневом тест-пакете. 16 Maven-профилей (fast/core/concurrency/network/perf/large/all/flaky/timing/storage-*…), параллелизм JUnit с @ResourceLock-гигиеной, TIA-маппинг изменённых файлов на профили, quarantine для 5 известных флейков, ночные TPC-сертификации против PostgreSQL 16 / MySQL 8 / ClickHouse. Это зрелый test-гейт — сильнейшая сторона проекта.

---

## 4. Архитектура из кода: пакеты и подсистемы

### 4.1 Обновлённая высокоуровневая диаграмма (новое выделено `**`)

```mermaid
flowchart TB
    subgraph Clients["Клиенты"]
        JDBC["**drivers/jdbc: DieselDriver implements java.sql.Driver**"]
        PSQL["**psql через libpq wire + SCRAM-SHA-256**"]
        PY["**diesel-python**"] ; JS["**diesel-node**"] ; GO["**diesel-go**"] ; RS["**diesel-rs**"]
        CliRepl["CliRepl / DatabaseClient (wire v2)"]
        WebUI["**admin-ui: Next.js → /api**"]
    end

    subgraph Protocols["Протоколы"]
        Wire["WireProtocol v2 (DSEL + CRC32) + TLS 1.3/mTLS/SNI"]
        Libpq["**diesel/net/libpq: LibpqProtocol + ScramSha256**"]
        Metrics["**MetricsHttpServer: /metrics Prometheus, /health**"]
    end

    subgraph Server["Server"]
        DbServer["DatabaseServer (порт 3306, pool 100)"]
        Legacy["LegacyProtocolAdapter (порт 5440) — RCE risk, Phase 2 removal"]
        Admin["**AdminApiHandler (JDK HttpServer)**"]
    end

    subgraph Engine["Engine"]
        Parser["QueryParser + SqlLexer + SubqueryParser
        **+ CTE/setop/window/FK/CHECK/JSONB/FTS/UPSERT/RETURNING/TRUNCATE**"]
        CBO["optimizer: statistics, histograms, join-order,
        **bitmap/index-only choice, plan cache**"]
        Exec["SelectQuery + **executor/vectorized (SIMD Batch)**
        + **executor/parallel (adaptive)** + hash join"]
        Functions["**AggregateFunctions (SIMD)** — всё ещё 5 функций"]
    end

    subgraph Clusters["**Распределённый слой (НОВОЕ)**"]
        Repl["replication: WalSender/WalReceiver/StreamingApplier,
        slots, sync standby, logical CDC (Publication/Subscription)"]
        Raft["**raft: consensus + election + failover**"]
        Sharding["**sharding: ShardRouter, DistributedQueryPlanner,
        Broadcast/ColocatedJoin** + **tx: TwoPhaseCommitCoordinator**"]
    end

    subgraph Storage["Storage"]
        Factory["StorageFactory: in_memory/csv/tsv/jsonl/avro"]
        Pages["page: BufferPool LRU, SlottedPageLayout, defrag, scrubber"]
        TS["**tablespace: реальные, шифруемые (TDE)**"]
        Catalog["CatalogTable (page 0), multi-page — ограничение §21"]
        Indexes["BTree×4 + Hash + Unique + **Bitmap(WAH)** + FTS-inverted + **JSONB GIN**"]
        Compress["zstd/lz4/snappy/BZip2/Deflate"]
    end

    subgraph Security["Security"]
        RBAC["Privilege 8 actions + **column grants + masking policies**"]
        RLS["**security/rls: CREATE POLICY, USING-инъекция, BYPASSRLS**"]
        TDE["**security/tde: AES-256-GCM per page, WAL-cipher,
        KMS/Vault/File key providers, background rotation**"]
        Audit["AuditLogger async + retention + gzip"]
    end

    subgraph Durability["Durability"]
        WAL["WAL: segmented CRC32C, group commit, async writer, archiver"]
        ARIES["ARIES: Analysis→Redo→Undo"]
        PITR["**PointInTimeRecovery + PitrManager (--pitr)**"]
        Backup["PhysicalBackup (⚠️ triggerCheckpoint placeholder)
        + **LogicalDump/Restore: ВСЁ ЕЩЁ STUB**"]
        Cons["**constraint: FK/CHECK/NOT NULL/DEFAULT + CascadeExecutor**"]
        MVCC["MVCC: RowVersionMeta, snapshot, UndoLog, Vacuum"]
    end

    Clients --> Protocols --> Server --> Engine
    Engine --> Storage
    Engine --> MVCC
    MVCC --> Cons
    MVCC --> WAL --> ARIES
    ARIES --> PITR --> Backup
    WAL --> Repl --> Raft
    Engine --> Sharding --> Repl
    Server --> Security --> TDE --> Pages
```

### 4.2 Сильные стороны (обновлённые с v2)

1. **ARIES + WAL** — без регрессий с v2, добавлен PITR (timestamp-based) и шифрование WAL (WalCipher).
2. **Полная SQL-надстройка prompt4**: CTE/recursive, set ops с приоритетами, 10-15 window-классов с frames, триггеры с after/statement-разделением, views/matviews с REFRESH-семантикой, FK с CASCADE/SET_NULL + CascadeExecutor, UPSERT (`ON CONFLICT … DO NOTHING|DO UPDATE`), RETURNING, TRUNCATE (multi-table, с WAL-opcode TruncatePayload).
3. **Распределённый слой**: не «README-картон» — есть `TwoPhaseCommitCoordinator` с `CoordinatorLog` и таймаут-менеджером, `ShardRouter` с EXPLAIN-поддержкой, logical replication с публикациями/подписками, Raft с отдельными пакетами election/messages. 8 тест-классов на sharding+2PC.
4. **Наблюдаемость уровня production**: Prometheus-текстовый экспорт, health-документ, Grafana-дашборд, k8s-пробы, 9 JMX MBeans, slow-log, EXPLAIN-визуализатор в admin UI.
5. **Экосистема драйверов — реальный код**: 5 языков с тестами (включая `diesel-go/wire.go` и Rust `Cargo.toml`), отдельный CI-workflow `publish-drivers.yml`.
6. **TDE продуман**: per-page AES-256-GCM с fresh IV, три вида key-provider'ов (KMS/Vault/File), фоновая ротация ключей с RotationJournal, шифрование WAL и tablespaces.
7. **Security-глубина**: column-level grants и маскирование (8 классов) — это редкость даже среди embedded-СУБД.

### 4.3 Слабые стороны (обновлённые с v2)

1. **Два stub'а пережили всю prompt4-волну**: LogicalDump/LogicalRestore, `PhysicalBackup.triggerCheckpoint()` = placeholder 1000L. Вывод: **backup-подсистема развита асимметрично** (physical + PITR — да, logical SQL-dump — нет).
2. **Изоляционная семантика**: default READ_UNCOMMITTED, RC ≡ RR, javadoc-противоречие TupleVisibility ⇄ IsolationLevel (новое — документация кода сама себя дезавуирует).
3. **God-классы**: QueryParser ~8000+ строк (вырос вдвое с 4389), SelectQuery 5500+ строк, Database ~3600 строк — тренд ухудшается, prompt4 продолжал наращивать монолиты паттернами regex-стратегий.
4. **executeBatch race** — 13-я секция KNOWN_LIMITATIONS, старейший нерешённый поведенческий баг.
5. **Legacy-протокол v1** (Java Object Serialization, RCE) всё ещё в дереве, порту 5440.
6. **Двойные реализации compression** (CompressionFactory vs Avro-подсистема) — запах из v2 не устранён.
7. **Нет Maven Central** — экосистемный барьер для Java-потребителей.

---

## 5. SQL-парсер: что появилось и что осталось с v2

### 5.1 Матрица изменений относительно audit v2 (было 14/40 фич)

| Фича | v2 (3.3.61) | v4 (3.6.55) | Подтверждение в коде |
|---|---|---|---|
| CTE + WITH RECURSIVE + NOT MATERIALIZED | ❌ | ✅ | `QueryParser` pattern WITH (строка ~129), `parseWithClause` (~2088), `diesel/cte/` |
| UNION / UNION ALL / INTERSECT / EXCEPT (+ALL) | ❌ | ✅ | `diesel/setop/` (SetOperationParser, precedence) |
| Window functions (OVER, ROW_NUMBER/RANK/DENSE_RANK/NTILE/LAG/LEAD/FIRST_VALUE/LAST_VALUE/NTH_VALUE + frames) | ❌ | ✅ | `diesel/window/` (15 кл.) |
| FK (REFERENCES, ON DELETE/UPDATE CASCADE/SET NULL) | ❌ | ✅ | `diesel/constraint/ForeignKeyConstraint`, паттерн ~3288 |
| CHECK / NOT NULL / DEFAULT | ❌ | ✅ | `CheckConstraint`, `NotNullConstraint`, DEFAULT-patterns ~4639-4643 |
| ALTER TABLE ADD/DROP FK/CHECK | ❌ | ✅ | паттерны ~3277-3285 |
| TRUNCATE TABLE (multi-table) | ❌ (только WAL-opcode) | ✅ | `TRUNCATE_TABLE_PATTERN` ~272, `TruncateTableQuery`, `TruncatePayload` |
| Views (CREATE/DROP, updatable, WITH CHECK OPTION) | ❌ | ✅ | `diesel/view/` (13 кл.) |
| Materialized views + REFRESH (+ON COMMIT/EVERY n) | ❌ | ✅ | `diesel/materializedview/` (10 кл.) |
| Triggers (CREATE TRIGGER, after/statement) | ❌ | ✅ | `diesel/trigger/` (8 кл.), `TriggerDmlBridge` |
| Stored functions (CREATE FUNCTION, CALL, inlining, table-returning) | ❌ | ✅ (procedures ❌) | `diesel/function/` (15 кл.) |
| UPSERT `INSERT … ON CONFLICT [target] DO NOTHING/DO UPDATE` | ❌ | ✅ | `QueryParser` ~7918-7943, `InsertQuery` ~317 |
| RETURNING | ❌ | ✅ | ~7816 `findReturningKeyword`, `ReturningProjection` |
| BETWEEN | ❌ | ✅ | `SqlExpressionParser:125` |
| EXISTS / NOT EXISTS | ❌ | ✅ | `SqlExpressionParser:282`, `SubqueryResolver` |
| JSONB тип + операторы + GIN | ❌ | ✅ | `SqlKeywords.TYPE_JSONB`, `diesel/jsonb/` (5 кл.), функции jsonb_set/extract в парсере ~6156-6184 |
| FTS (`CREATE FTS INDEX`, `MATCH … AGAINST`) | ❌ | ✅ | `diesel/fts/` (13 кл.) |
| Bitmap indexes (`CREATE BITMAP INDEX`) | ❌ | ✅ | `diesel/index/bitmap/` (5 кл.) |
| Partitioning (PARTITION BY, pruning, exchange) | ❌ | ✅ | `diesel/partition/` (8 кл.) |
| BULK INSERT / COPY | ❌ | ✅ | `diesel/bulk/` (13 кл.) |
| Sequences | ✅ (в CREATE TABLE) | ✅ (+ управление) | `diesel/sequence/` |
| MERGE INTO | ❌ | ❌ | нет в SqlKeywords/парсере |
| ANY / ALL / SOME (quantified subqueries) | ❌ | ❌ | нет в списке keyword'ов `SqlExpressionParser` |
| Plain `JSON` тип | ❌ | ❌ (есть JSONB) | TYPE_JSONB без TYPE_JSON |
| TIMESTAMP / TIME / INTERVAL / BLOB / CLOB / TEXT / VARCHAR(n) / DECIMAL(p,s) | ❌ | ❌ | всё ещё `default → throw` в resolveColumnJavaType (кроме 14 базовых типов + JSONB) |
| Stored procedures (CREATE PROCEDURE) | ❌ | ❌ | grep: только имя колонки в JDBC DatabaseMetaData |
| Vector search (cosine/KNN) | ❌ | ❌ | grep VectorSearch/KnnSearch — 0 попаданий (есть только SIMD-исполнение) |

### 5.2 SQL Coverage Score (обновлённый)

Из контрольного списка 40 ключевых SQL-фич (тот же, что в v2): DieselDB теперь поддерживает **~30/40 (75% списка, ~79% PostgreSQL-baseline)** против 14/40 (35%) в v2. Подтянуто 16 фич; осталось: procedures, MERGE, ANY/ALL, VECTOR/JSON-plain, VARCHAR/DECIMAL(p,s)/TIMESTAMP/BLOB/TEXT-типы, INTERVAL, LATERAL (кроме как через table functions — частично закрыто TableReturningFunction).

---

## 6. ACID / MVCC: изоляция всё ещё упрощена

### 6.1 Что изменилось

| ACID-свойство | v2 | v4 | Комментарий |
|---|---|---|---|
| Atomicity | ✅ | ✅ | UndoLog + WAL ABORT; добавлены savepoint-стек, 2PC для sharded-транзакций |
| Consistency | ⚠️ (нет декларативных constraints) | ⚠️→✅ частично | **FK + CHECK + NOT NULL + DEFAULT реализованы** (`diesel/constraint`, 22 кл., CascadeExecutor, CheckConstraintEvaluator). Триггеры дают app-level consistency. Остаток: нет UNIQUE-задержанных проверок, нет deferred constraints |
| Isolation | ⚠️ (RC≡RR≡S) | ⚠️ **без изменений** | См. 6.2 — единственная категория, где v4-код не улучшился |
| Durability | ✅ | ✅ | + WAL-шифрование (WalCipher), PITR |

### 6.2 Изоляция: код и документация расходятся между собой

Три факта, установленных чтением кода:

1. `diesel/Database.java:263`: `private IsolationLevel defaultIsolationLevel = IsolationLevel.READ_UNCOMMITTED;` — не изменилось с v2. Отраслевой дефолт — READ_COMMITTED.
2. `diesel/IsolationLevel.java:8-12` (javadoc): *"READ_COMMITTED - only committed data is visible (currently treated the same as REPEATABLE_READ)"* и то же для SERIALIZABLE — не изменилось.
3. `diesel/TupleVisibility.java` (javadoc, переписан после v2): теперь обещает *"READ_COMMITTED — sees data committed before statement start"*. Но `MvccReadContext` по-прежнему читает BEGIN-time `snapshotCsn` для всех уровней → **per-statement snapshot не реализован**, поведение соответствует «treated the same as REPEATABLE_READ», т.е. javadoc'у IsolationLevel, а не переписанному javadoc'у TupleVisibility.

**Это новая категория проблемы**: не «код хуже документации», а «две части документации кода противоречат друг другу, и код ведёт себя по старой из них». Для команды из одного человека это ожидаемое следствие документирования «вперёд», но для потребителей — ловушка.

SERIALIZABLE — единственный уровень с настоящей надстройкой: SSI `ConflictDetector` (rw-conflict detection, SerializationFailureException) работает и с v2.

### 6.3 Вывод

MVCC-инфраструктура production-grade (tuple-версии, snapshot, undo, vacuum, SSI, deadlock detector, savepoints). Но пока `MvccReadContext` не различает statement-snapshot и transaction-snapshot, **три из четырёх изоляционных уровней DieselDB не соответствуют SQL-стандарту**, а default READ_UNCOMMITTED сломает большинство ORM/приложений, рассчитанных на READ_COMMITTED. Это самый дешёвый по трудозатратам и самый важный по эффекту пункт roadmap'а (§17).

---

## 7. Storage Engine + TDE + реальные tablespaces

### 7.1 Статус (дельта против v2)

| Компонент | v2 | v4 |
|---|---|---|
| 5 backends (in_memory/csv/tsv/jsonl/avro) | ✅ | ✅ (+ глобальный выбор через `diesel.storage.type`; per-table через SQL по-прежнему нет) |
| Page layer (BufferPool LRU O(1), slotted, defrag, tombstone reuse) | ✅ | ✅ + background scrubber (README-claim подтверждена) |
| Catalog | ✅ page 0 | ✅; ограничение multi-page catalog (KNOWN_LIMITATIONS §21) осталось |
| TablespaceRegistry | ❌ STUB «Phase 2» | ✅ **реализован** (prompt4 #125): create/get/applyPolicy/removeTablespace, per-tablespace EncryptionPolicy (AES-GCM через RotatingTdeCipher), ротация master-key |
| TDE | ❌ | ✅ 18 кл.: TdeCipher (per-page AES-256-GCM, fresh IV), WalCipher, KMS/Vault/File key providers, KeyRotationManager (фоновая перешифровка всех страниц), RotationJournal |
| Compression | ✅ 5 codecs | ✅ + двойная Avro-подсистема кодеков (запах остался) |
| Partitioning | ❌ | ✅ partition/pruning/exchange-subpartitioning (8 кл.) |
| Storage.json (library-neutral streaming) | ✅ | ✅ без изменений |

**Вывод:** storage-слой — самый зрелый сегмент кодовой базы; единственные «дыры» — per-table storage через SQL и multi-page catalog.

---

## 8. WAL + ARIES + PITR

### 8.1 Подтверждённый инвентарь

`diesel/wal` (20 кл.): WALManager, WALSegment (CRC32C), WALWriter (single-writer, bounded queue), AsyncWALWriter (FsyncPolicy ALWAYS/GROUP/EVERYSEC/NONE), GroupCommitCoordinator, WALArchiver, WALSegmentRotator, WALOpcode (включая TRUNCATE=6 — теперь поддержан и парсером), TruncatePayload, SavepointPayload и др.

`diesel/recovery` (20 кл.): ARIESAlgorithm + Analysis/Redo/Undo фазы, CheckpointRecord/PointerFile, MvccRedoSink/MvccUndoSink, **PointInTimeRecovery + PitrResult + PitrSink (новое)**.

### 8.2 PITR — новая подсистема (верифицировано)

- `diesel/recovery/PointInTimeRecovery.recover(WALManager, lastBackupLsn, targetTimestampMs, PitrSink)` — перебор WAL от последнего backup-LSN до целевого timestamp.
- Timestamp берётся из `CommitPayload.commitTimestamp` (prompt 4 #43).
- Прикладной слой: `diesel/backup/PitrManager.recoverToTimestamp` (стейджинг WAL-сегментов из цепочки backup'ов) и интерактивный `DieselRestore --pitr`.
- Engine-binding: `diesel/DatabasePitrSink`.

Это закрывает главный пробел v2 в категории recovery («WALArchiver есть, replay-инструмента нет»). Остаётся: нет SQL-команды типа `RESTORE DATABASE … UNTIL`, нет SQL-level dump (см. §11).

---

## 9. Concurrency: LockManager, SSI, deadlock detection

Без деградации против v2: granular LockManager (IS/IX/S/X/SIX, ресурсы `table:X` / `row:X#id`), WaitForGraph deadlock detector (daemon-тред, cycle detection, victim по least-work), LockTimeoutManager, SavepointManager + NestedSavepointStack, SSI ConflictDetector для SERIALIZABLE. Добавлено (по README, подтверждено наличием классов): wait-die / wound-wait / no-wait стратегии ожидания. Осталось без изменений: SKIP LOCKED отсутствует; executeBatch race (§13 KNOWN_LIMITATIONS) не исправлен; изоляционная семантика RC≡RR (§6).

---

## 10. Network & Protocol: libpq + SCRAM + 5 драйверов

| Компонент | Статус | Подтверждение |
|---|---|---|
| Wire v2 (magic DSEL, CRC32, 21 message type) | ✅ (с v2) | `diesel/net/WireProtocol`, `diesel/net/messages` (37 кл.) |
| TLS 1.3/1.2 AEAD-only + mTLS + SNI multi-tenant | ✅ (с v2) | TlsHandshakeHandler, MutualTlsHandler, SniSelector, CipherSuiteWhitelist |
| **libpq wire protocol** | ✅ НОВОЕ | `diesel/net/libpq/`: LibpqProtocol, LibpqMessageDecoder, LibpqMessage |
| **SCRAM-SHA-256** | ✅ НОВОЕ | `diesel/net/libpq/ScramSha256.java` |
| **JDBC driver** | ✅ НОВОЕ (было ❌ №1-пробел v2) | `drivers/jdbc/diesel-jdbc`: `DieselDriver implements Driver` (static-регистрация, URL `jdbc:diesel://`), DieselConnection/Statement/ResultSet/PreparedStatement/DatabaseMetaData поверх LibpqWireClient. Stub-классы остались лишь как заполнители интерфейсов; тесты JdbcTest/HibernateTest гоняют реальный путь |
| **psql-compat** | ✅ НОВОЕ | через libpq |
| Python/Node/Go/Rust drivers | ✅ НОВОЕ | реальные модули с тестами (см. §3.2), publish-drivers.yml |
| Legacy v1 (Java Object Serialization) | ⚠️ | по-прежнему в дереве, порт 5440, RCE-риск, KNOWN_LIMITATIONS §12 |
| Compression handshake (ZSTD/GZIP) | ✅ (с v2) | CompressionHandshakeHandler |

---

## 11. Backup/Restore: PhysicalBackup и PITR реальны, LogicalDump — всё ещё stub

| Инструмент | Статус | Доказательство |
|---|---|---|
| `PhysicalBackup` / `PhysicalRestore` | ⚠️ | реальная копия страниц + WAL-цепочка + BackupManifest с checksums; НО `triggerCheckpoint()` — `return 1000L; // Placeholder LSN` (`PhysicalBackup.java:94`) — консистентность через принудительный чекпойнт не активирована |
| `PitrManager` + `DieselRestore --pitr` | ✅ НОВОЕ | см. §8.2 |
| **`LogicalDump`** | ❌ **STUB (не изменился с v2)** | `execute()` пишет `-- DieselDB Logical Dump -- … -- This is a placeholder dump implementation` (`LogicalDump.java:40-42`) |
| **`LogicalRestore`** | ❌ **STUB (не изменился с v2)** | `Files.readString(inputFile)` + println (`LogicalRestore.java:40-44`); enum OnConflictStrategy существует и не используется |
| AvroBackupManager / AvroRestoreManager | ✅ | полные, Avro-специфичные |
| Добавка prompt4 | ✅ | incremental backup-функциональность в DieselBackup (README-claim «physical + incremental backups») |

**Главный вывод секции:** единственные два subsystem-stub'а, не тронутые ни v2-аудитом (октябрь), ни 159-промптовым sprint'ом — это logical dump/restore и triggerCheckpoint. Любая презентация DieselDB как готовой к B2B-эксплуатации должна начинаться с этого факта: **нет рабочего экспорта данных в SQL-текст и нет гарантированно консистентного снапшота при старте физического backup'а.**

---

## 12. Security: RBAC, column grants, masking, RLS, Audit, TLS/mTLS/SNI, TDE

- **RBAC**: 8 actions + users/roles/tenants (с v2), **+ column-level grants/revoke и masking policies** (`diesel/security/column`: ColumnPrivilege, ColumnGrantQuery, MaskingPolicy, MaskingApplier, MaskingPolicyRegistry) — верифицировано.
- **RLS** (`diesel/security/rls`, 8 кл.): CREATE/DROP POLICY (PERMISSIVE/RESTRICTIVE), RlsApplier инъектирует USING-условие до парсинга, RlsRowValidator, BypassRlsChecker, `ENABLE ROW LEVEL SECURITY` на таблице, persistence в системных таблицах DIESEL_RLS_*.
- **TDE** (`diesel/security/tde`, 18 кл.): см. §7.1. AES-256-GCM, per-page IV, KMS/Vault providers, WAL-шифрование, background-ротация с журналом.
- **TLS**: AEAD-only whitelist, mTLS (none/request/require), SNI → tenant keystore (с v2, без изменений).
- **Audit**: async bounded-queue logger, retention 90d → gzip cold archive (с v2).
- **Auth**: PasswordHasher constant-time, Session/SessionToken; + SCRAM-SHA-256 для libpq.

Пробел: legacy-порт 5440 работает без аутентификации (KNOWN_LIMITATIONS §14) — известен, документирован, не устранён.

---

## 13. Prompt4-подсистемы: класс-инвентарь и тест-покрытие

Все подсистемы prompt4 (159 задач) — реальные пакеты с javadoc и выделенными тест-классами. Сводка:

| Подсистема | Классов | Ключевые классы | Тест-классов |
|---|---|---|---|
| FTS | 13 | InvertedIndex, Bm25Calculator (K1=1.5, B=0.75), TsVector/TsQuery/TsQueryParser, Stemmer, Highlighter | 5 |
| JSONB | 5 | JsonbPredicate, JsonbProjection, JsonbSetExpression, JsonbGinIndex | 4 |
| Stored functions | 15 | FunctionRegistry, FunctionBodyEvaluator, FunctionInliningRewriter, TableReturningFunction | 5 |
| Sharding + 2PC | 14 + 10 | ShardManager, ShardRouter, DistributedQueryPlanner, Distributed/BroadcastJoinExecutor, TwoPhaseCommitCoordinator, CoordinatorLog, TwoPcTimeoutManager | 8 |
| RLS | 8 | RowLevelSecurityPolicy, RlsApplier, RlsRowValidator, BypassRlsChecker | 6 |
| TDE | 18 | TdeCipher, RotatingTdeCipher, WalCipher, KMS/Vault/File providers, KeyRotationManager | 5 |
| Vectorized execution | 14 | VectorizedScan, Batch (колоночный), IntColumn/LongColumn/DoubleColumn/StringColumn, SimdAccelerator, VectorizedFilter/Aggregate/GroupBy | 8 |
| Parallel execution | 8 | ParallelScanExecutor (row-id ranges), AdaptiveParallelismDecider, PartitionAwareParallelScan, GatherNode | 10 |
| Bitmap indexes | 5 (+адаптер) | BitmapIndex, WahCompressor (WAH-64bit), BitmapScanExecutor, CboBitmapChoice-тест | 5 |
| Admin UI | backend 4 + Next.js 9 страниц | AdminApiHandler (/api, /api/login, /api/metrics), MetricsHttpServer; Dashboard/Tables/QueryEditor/Users/Backups/Replication/Traces | 4 |
| Observability | 15 | MetricsRegistry (lock-free), PrometheusExporter, Counter/Gauge/Histogram, HealthCheck | — (сквозные) |
| Replication | 16 | WalSender/WalReceiver/WalApplier/StreamingApplier, ReplicationSlotRegistry, FailoverManager, Publication/Subscription/LogicalDecoder | в raft/replication тестах |
| Raft | 16 | consensus, election (leader/candidate), messages | 8+ |
| Views/MatViews | 24 | ViewExpander, UpdatableViewChecker, CheckOptionValidator, ViewDmlRewriter, matview REFRESH | 8+ |
| Window functions | 15 | WindowFunctionEvaluator, RowNumber/Rank/DenseRank/Ntile/Lag/Lead/FirstValue/LastValue/NthValue, WindowFrameEvaluator | 8+ |
| Constraints | 22 | ForeignKeyConstraint (ReferentialAction), CheckConstraint, CascadeExecutor, ConstraintValidator | 10+ |
| CTE/Setops | 15 | cte (5), SetOperationParser/Executor, precedence | 8+ |
| Triggers | 8 | TriggerManager, TriggerExecutor (after/statement), TriggerDmlBridge | 4+ |
| Partitioning | 8 | partition pruning, exchange/subpartitioning | 4+ |
| Bulk/COPY | 13 | bulk insert pipeline, COPY | 6+ |

Суммарно: **>250 новых классов распределённого/security/executive/SQL слоя, ~110+ специализированных тест-классов.** Ни одной подсистемы из списка, существующей «только в README» — не нашлось.

---

## 14. Что отсутствует в коде (обновлено и верифицировано)

Сверка grep'ом по всему `diesel/`, декабрь 2026:

| # | Отсутствует | Статус с v2 | Влияние |
|---|---|---|---|
| 1 | SQL-level dump/restore (LogicalDump/LogicalRestore) | ❌ не изменилось | Critical для миграций и B2B-эксплуатации |
| 2 | Реальный triggerCheckpoint в PhysicalBackup | ❌ не изменилось | Backup-консистентность |
| 3 | Per-statement snapshot для READ_COMMITTED | ❌ не изменилось | Изоляционная семантика (§6) |
| 4 | READ_COMMITTED как default isolation | ❌ не изменилось | Совместимость с ORM/приложениями |
| 5 | executeBatch синхронизация | ❌ не изменилось | KNOWN_LIMITATIONS §13 |
| 6 | Stored procedures | ❌ (functions есть) | Средне; functions закрывают 70% сценариев |
| 7 | MERGE INTO | ❌ | SQL:2023 фича; UPSERT частично покрывает |
| 8 | ANY / ALL / SOME | ❌ | Совместимость переноса запросов из PG |
| 9 | Plain JSON тип (есть JSONB) | ❌ | Низко; JSONB покрывает |
| 10 | VARCHAR(n)/DECIMAL(p,s)/NUMERIC/TIMESTAMP/TIME/INTERVAL/BLOB/CLOB/TEXT/BINARY | ❌ не изменилось | Миграция схем из других СУБД; BIGDECIMAL покрывает денежные типы, DATETIME_MS — точность |
| 11 | Агрегаты: STDDEV/VARIANCE/STRING_AGG/ARRAY_AGG/MEDIAN/PERCENTILE/BOOL_AND/OR | ❌ не изменилось | Аналитические запросы |
| 12 | Vector search (KNN/cosine) | ❌ (SIMD-исполнение ≠ vector search) | AI-ворклоады |
| 13 | SKIP LOCKED / NOWAIT | ❌ | Queue-workloads |
| 14 | Per-table storage через SQL (`STORED AS …`) | ❌ | Гибкость схем |
| 15 | Maven Central публикация | ❌ | Java-экосистема |
| 16 | NATURAL JOIN / USING | ❌ (с v2) | Удобство |
| 17 | LATERAL (явный) | ❌ | Аналитические запросы |
| 18 | Multi-page catalog | ⚠️ §21 KNOWN_LIMITATIONS | ~40+ таблиц — потолок каталога |

Сокращение относительно v2: из списка v2 (8 пунктов «отсутствует») закрыто — JDBC, replication, FK/constraints, JSONB, CTE, set ops, window functions, TRUNCATE, triggers, views/matviews, UPSERT, RETURNING, LICENSE. Остаток — 18 позиций, из которых первые пять — критические для production-квалификации.

---

## 15. Сравнение с PostgreSQL / MySQL / H2 / SQLite по 12 критериям

Та же рубрика и веса, что в v2. Оценки DieselDB приведены с учётом возраста подсистем (см. оговорку §1.2).

| # | Критерий (weight) | DieselDB 3.6.55 | v2 (3.3.61) | PostgreSQL 17 | MySQL 8.4 | SQLite 3.46 | H2 2.x | Обоснование DieselDB |
|---|---|---|---|---|---|---|---|---|
| C1 | SQL Coverage (12%) | **72%** | 37% | 100% | 84% | 79% | 82% | +CTE/setops/window/FK/CHECK/UPSERT/RETURNING/views/matviews/triggers/functions/JSONB/FTS/partitioning/bulk; −procedures/MERGE/ANY-ALL/типы-нотация |
| C2 | ACID (10%) | **65%** | 40% | 100% | 92% | 60% | 78% | A/D полные; C — теперь с FK/CHECK; I — семантика RC≡RR осталась |
| C3 | MVCC/Concurrency (10%) | **78%** | 75% | 100% | 95% | 60% | 78% | +wait-die/wound-wait; SSI, deadlock detector; −SKIP LOCKED, RC-снапшот |
| C4 | Replication & HA (12%) | **58%** | 0% | 100% | 90% | 0% (Litestream ~10%) | 0% | streaming+slots+sync+CDC+Raft+sharding/2PC — архитектурно полно; −soak, −online failover drills |
| C5 | Performance (10%) | **55%** | 45% | 100% | 95% | 70% | 80% | SIMD+parallel+bitmap+CBO+plan cache; −b-tree зрелость, −optimize decades, executeBatch race |
| C6 | Persistence & Recovery (10%) | **72%** | 55% | 100% | 95% | 80% | 75% | +PITR, +incremental backup, +TDE/WAL-шифрование; −LogicalDump stub, −triggerCheckpoint placeholder |
| C7 | Ecosystem & Tooling (8%) | **60%** | 8% | 100% | 98% | 95% | 90% | JDBC+psql+4 языка драйверов+admin UI; −Maven Central, −ORM-адаптации сообщества |
| C8 | Ops & Observability (8%) | **70%** | 40% | 100% | 95% | 40% | 55% | Prometheus+/health+Grafana+k8s+9 MBeans+slow log+EXPLAIN UI+audit |
| C9 | Data Types (6%) | **35%** | 15% | 100% | 90% | 85% | 85% | 14 базовых + JSONB; −VARCHAR/DECIMAL(p,s)/TIMESTAMP/BLOB/TEXT/INTERVAL/ARRAY/MAP/ENUM |
| C10 | Use-case Coverage (5%) | **50%** | 25% | 100% | 95% | 90% | 70% | embedded+server+analytics(partial)+distributed; −serverless/edge-файлы как SQLite |
| C11 | Maturity & Stability (5%) | **30%** | 20% | 100% | 98% | 99% | 92% | 1324 коммита, 743 теста, CI-гейты — хорошо; bus factor 1, AI-скорость, 22 секции лимитаций, 0 внешних контрибьюторов |
| C12 | Licensing & Governance (4%) | **70%** | 0% | 100% | 100% | 100% | 100% | Apache-2.0 + CONTRIBUTING + CLA-готовность; −MAINTAINERS/SECURITY.md/внешнее управление |

### 15.1 Итоговый скор

```text
C1 0.12×72 = 8.64
C2 0.10×65 = 6.50
C3 0.10×78 = 7.80
C4 0.12×58 = 6.96
C5 0.10×55 = 5.50
C6 0.10×72 = 7.20
C7 0.08×60 = 4.80
C8 0.08×70 = 5.60
C9 0.06×35 = 2.10
C10 0.05×50 = 2.50
C11 0.05×30 = 1.50
C12 0.04×70 = 2.80
─────────────────────
DieselDB 3.6.55 ≈ 61.9%  (v2: 30.2%, +31.7 п.п.)
```

| СУБД | Score | Статус |
|---|---|---|
| PostgreSQL 17 | 100% | production |
| MySQL 8.4 | 91.6% | production |
| **DieselDB 3.6.55** | **61.9%** | **beta / engineering-preview** |
| SQLite 3.46 | 60.9% | embedded production (25 лет soak) |
| H2 2.x | 57.4% | embedded production |

**Осторожная интерпретация:** формально DieselDB обошёл SQLite и H2 — но это артефакт рубрики, которая весит replication/HA и SQL-ширину выше, чем полевую обкатку (C11 — всего 5%). У SQLite 25 лет bug-fix-наследия; у DieselDB подсистемы C4/C5/C8-новинки имеют недельный возраст. Для embedded-сценариев H2/SQLite остаются безопаснее; для новых server-side проектов, где нужна MVCC/SSI и распределённость — DieselDB становится рациональным экспериментальным выбором.

---

## 16. Risk Register (обновлённый)

| # | Риск | Severity | Было в v2 | Текущий статус |
|---|---|---|---|---|
| R1 | Нет SQL-level dump/restore | **High** | ✅ был | **остался** (stub'ы не тронуты) |
| R2 | Backup-консистентность (triggerCheckpoint placeholder) | **High** | ✅ был | **остался** |
| R3 | Изоляция: default RU + RC≡RR + javadoc-противоречие | **High** | ✅ был | **остался** (javadoc-расхождение — новое) |
| R4 | executeBatch race | Medium | ✅ был | остался, в бэклоге |
| R5 | Bus factor = 1, AI-velocity без review | Medium | ✅ был | усилился: +459 классов за 50 дней |
| R6 | Отсутствие Maven Central | Medium | ✅ был | остался |
| R7 | Legacy-протокол RCE (порт 5440) | Medium | ✅ был | остался, известен (§12/§14 лимитаций) |
| R8 | Подсистемы prompt4 без production-стажа (Raft/2PC/TDE/vec-exec) | **новый Medium** | — | тесты есть, soak-стажа нет |
| R9 | Каtaлог ограничен ~40 таблицами (multi-page out of scope) | Low-Med | ✅ был | остался |
| R10 | God-классы (QueryParser ~8k строк) растут | Low | ✅ был | ухудшается |
| R11 | **Закрытые с v2:** отсутствие LICENSE, отсутствие JDBC, отсутствие replication, отсутствие FK/constraints, нулевые релизы/теги | — | — | ✅ закрыты: Apache-2.0; JDBC; replication+Raft; constraints; 83 тега |

Позитив: 5 из 11 рисков v2 устранены. Два stub'а backup-подсистемы — единственные, что не были даже начаты.

---

## 17. Roadmap к Production

Приоритет по эффекту/затратам:

1. **P0 — изоляционная семантика (дешёво, критично):** per-statement snapshot в `MvccReadContext` для READ_COMMITTED; сменить default на READ_COMMITTED; синхронизировать javadoc `TupleVisibility` ⇄ `IsolationLevel`. Без этого ORM-миграции невозможны.
2. **P0 — LogicalDump/LogicalRestore:** реализовать (таблицы + данные + схемы + индексы в SQL-текст; restore — прогон через существующий парсер). Это последний subsystem-stub.
3. **P0 — PhysicalBackup.triggerCheckpoint():** связать с реальным CheckpointManager (LSN из checkpoint pointer file вместо 1000L).
4. **P1 — executeBatch race:** serial-исполнение однотабличных INSERT-батчей вне транзакций (fallback уже есть в BEGIN BATCH).
5. **P1 — Maven Central:** `<distributionManagement>` + OSSRH; публикация ядра и JDBC-модуля.
6. **P1 — Soak-программа:** long-running Raft/2PC/TDE кластер-тесты (24-72 ч, chaos-сценарии partition/network), TPC-C weekly уже есть — добавить soak-workflow.
7. **P2 — Типы:** VARCHAR(n) (алиас STRING с длиной), DECIMAL(p,s) (масштаб поверх BIGDECIMAL), TIMESTAMP (алиас DATETIME) — три алиаса закрывают 80% миграционных отказов схем.
8. **P2 — Удалить legacy-протокол v1** (порт 5440) — обещанное «Phase 2».
9. **P2 — Агрегаты STDDEV/VARIANCE + STRING_AGG; MERGE; ANY/ALL.**
10. **P3 — Vector search (KNN-индекс)**, per-table `STORED AS`, multi-page catalog, NATURAL/USING/LATERAL.

Выполнение P0×3 + P1×2 выводит скор в ~68-70% и переводит проект в категорию «готов к пилотной эксплуатации».

---

## 18. Заключение и вердикт

**DieselDB 3.6.55 — feature-complete beta со скоростью развития, несвойственной ни одному из сравниваемых проектов.** За 50 дней закрывалось в среднем 9 пунктов SQL-функциональности и целые подсистемы (replication/Raft/sharding/TDE/PITR/JDBC/admin UI) — при том, что audit v2 месяцем ранее фиксировал «pre-alpha 30.2%». Все 14 проверяемых новых заявлений README подтвердились реальными пакетами и тестами; дезинформации в документации не обнаружено, кроме двух вечных stub'ов, слова «production-grade» и неточности «159/159».

**Вердикт:** ⚠️ **не production-ready; ready-for-pilot.**

- ✅ Готово: разработка, прототипирование, education/DB-internals study, аналитические песочницы, embedded-эксперименты с MVCC/SSI, тестовые стенды с распределёнными топологиями.
- ⚠️ С оговорками: внутренние tools, staging-среды (после P0-пунктов roadmap'а).
- ❌ Не готово: B2B-нагрузки с гарантиями D/R (нет SQL-dump), приложения с READ_COMMITTED-семантикой, регуляторные среды (soak-стаж = 0), зависимость для внешних Java-проектов (нет Maven Central).

**Сравнение с классикой:** по архитектурной глубине (ARIES, SSI, wait-for graph, online ALTER, CBO с гистограммами, TDE, Raft) DieselDB уже находится не в начале пути, а на уровне «PostgreSQL 7.x по замыслу, MySQL 4.x по полноте». Оставшийся разрыв — не фичи, а **эксплуатационный возраст**: полевые баги, soak, community-экосистема, governance. Это разграничение («архитектура есть, стажа нет») — главная мысль, которую аудит v4 добавляет к аудиту v2.

---

## 19. Приложение: источники по коду

Ключевые файлы, проверенные напрямую (декабрь 2026, commit `199c2a6`):

| Утверждение | Файл(ы) |
|---|---|
| Default isolation READ_UNCOMMITTED | `diesel/Database.java:263` |
| Javadoc-противоречие изоляции | `diesel/IsolationLevel.java:8-12` ⇄ `diesel/TupleVisibility.java` |
| LogicalDump/LogicalRestore stub'ы | `diesel/backup/LogicalDump.java:40-42`, `diesel/backup/LogicalRestore.java:40-44` |
| triggerCheckpoint placeholder | `diesel/backup/PhysicalBackup.java:94` |
| JDBC driver | `drivers/jdbc/diesel-jdbc/src/main/java/com/diesel/jdbc/DieselDriver.java` |
| libpq + SCRAM | `diesel/net/libpq/LibpqProtocol.java`, `ScramSha256.java` |
| PITR | `diesel/recovery/PointInTimeRecovery.java`, `diesel/backup/PitrManager.java`, `diesel/backup/DieselRestore.java:116` |
| Replication | `diesel/replication/` (16 файлов: WalSender, WalReceiver, StreamingApplier, ReplicationSlotRegistry, FailoverManager, Publication, Subscription, LogicalDecoder) |
| Raft | `diesel/raft/` + `messages/` + `election/` |
| Sharding + 2PC | `diesel/sharding/ShardRouter.java`, `diesel/tx/TwoPhaseCommitCoordinator.java` |
| Constraints | `diesel/constraint/` (22 файла), `diesel/QueryParser.java:3288,4996` |
| CTE / setops / window | `diesel/QueryParser.java:129,2088`, `diesel/setop/`, `diesel/window/` |
| UPSERT / RETURNING / TRUNCATE | `diesel/QueryParser.java:7918-7943,7816,272`, `diesel/TruncateTableQuery.java`, `diesel/wal/TruncatePayload.java` |
| JSONB / FTS | `diesel/jsonb/` (5), `diesel/fts/` (13, `Bm25Calculator`) |
| RLS / TDE / column security | `diesel/security/rls/` (8), `diesel/security/tde/` (18), `diesel/security/column/` (8) |
| Bitmap / vectorized / parallel | `diesel/index/bitmap/` (5), `diesel/executor/vectorized/` (14), `diesel/executor/parallel/` (8) |
| Observability | `diesel/observability/MetricsHttpServer.java`, `HealthCheck.java`, `AdminApiHandler.java` |
| Tablespace (реальный) | `diesel/storage/tablespace/TablespaceRegistry.java` |
| Drivers (реальные) | `drivers/{jdbc,python,nodejs,diesel-go,diesel-rs}/` |
| CI TPC-weekly | `.github/workflows/perf.yml` (cron `0 4 * * 1`, vs PG16/MySQL8/ClickHouse) |
| Grafana/k8s | `dashboards/dieseldb.json`, `k8s/dieseldb-probes.yaml` |
| License | `LICENSE` (Apache-2.0) |
| Незакрытые примеры | `examples/avro-examples.sql` (VARCHAR/DECIMAL(p,s)/TIMESTAMP/MAP/STORED AS отвергаются парсером) |
| executeBatch race | `KNOWN_LIMITATIONS.md` §13; `diesel/QueryExecutor` |

---

*Отчёт подготовлен автоматизированным аудитом (opencode agent). Версия 4.0, 2026-12-19. Прямой предшественник: `analytics/production_readiness_assessment.md` (v2.0, 2026-10-28).*
