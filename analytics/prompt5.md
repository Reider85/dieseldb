# prompt5.md — DieselDB Production-Gaps, Arrow Storage, Parquet Storage, Distribution & Ecosystem Prompts

> **Документ:** prompt5.md
> **Версия:** 1.4
> **Дата:** 2026-12-22 (v1.4: добавлены промпты P5-104..P5-130 — Этапы 14–17, спринты 19–22: семантика оптимизатора, SQL-surface, security/DR в глубину, reliability-инженерия; v1.3: серия production-readiness перенесена перед Parquet-серией и перенумерована в единый namespace P5-001..103; восстановлены P5-102/P5-103 — закрытие Roadmap_Parquet_Stage1.md)
> **Цель:** закрыть подтверждённые production-гэпы движка (DR/backup, изоляция, декларативные констрейнты, locking), добавить production-readiness/надежность/скорость (P5-065..090, Sprint 13–18), Apache Arrow как пятое хранилище и Apache Parquet как шестое (серия P5-091..100, Sprint 12) + закрытие непокрытых пунктов `Roadmap_Parquet_Stage1.md` (P5-101..103), довести дистрибуцию до production (Maven Central/Docker/Linux/GraalVM/Spring Boot), добавить AI-интеграцию (MCP/ACP), драйверы, промышленные бенчмарки и хаос-тестирование. v1.4 закрывает остаточные гэпы продуктивной готовности (`KNOWN_LIMITATIONS.md` §2/§5/§15/§18/§20/§23/§24/§26/§27, `TYPES.md`, `PROMPT_STATUS.md`) серией P5-104..130: семантика оптимизатора, SQL-surface, security/DR в глубину, reliability-инженерия.
> **Источники:**
> - `KNOWN_LIMITATIONS.md` (§1–§27, verified 3.6.58) + аудит 2026-12-20 (legacy-порт RCE, failover wiring, outer-join spill, PageHeader checksum, лог-редакция, метрика длительности, secrets, k8s).
> - Список фич от пользователя (2026-12-20): дистрибуция, TPC-C/TPC-H multi-dataset, MCP/ACP, Arrow, YCSB/sysbench/pgbench/LinkBench/DBT2, Jepsen/Chaos Mesh/линейность/soak, драйверы C++/C#/TS/Elixir/Hibernate/PHP, LogicalDump/Restore, PhysicalBackup LSN, executeBatch ре-аудит, READ_COMMITTED дефолт, декларативные констрейнты, statement-vs-transaction snapshot, SKIP LOCKED/NOWAIT, per-table storage через SQL.
> - v1.4-дополнение (2026-12-22): `KNOWN_LIMITATIONS.md` §2/§5/§15/§18/§20/§23/§24/§26/§27 (verified 3.6.58), `TYPES.md` (P2+ алиасы и открытые вопросы §5), `PROMPT_STATUS.md` (архитектура на 2026-12-20: Raft-репликация + FailoverManager, TDE/KMS/Vault, libpq-wire, COPY/BULK, CBO, result cache, virtual threads).
> **Организация:** сквозная нумерация 1..130 (единый ID-неймспейс `P5-xxx`). Один промпт = один PR/коммит. Внутри серий Arrow/Parquet каждый следующий промпт зависит от предыдущего.
> - `Roadmap_Parquet_Stage1.md` (Варианты 1–5 + миграционный план): непокрытые пункты закрыты P5-101..103 (пакетная миграция, bitmap-индексы на Parquet-пути, result cache на Parquet-сканах).
> - История flaky-инцидентов CI 3.6.50/3.6.53/3.6.56/3.6.62 — источник P5-090.
> **Связь с AGENTS.md:** приоритет решения — по порядку документа/спринтов (серия production-readiness P5-065..090 идёт перед Parquet-серией P5-091..100); для каждого промпта действует стандартный гейт (`make compile` → `make test`/`test-incr` → acceptance по таблице из AGENTS.md → `make release`).

---

## 0. Сводная таблица промптов по этапам и спринтам

| # | ID | Промпт | Спринт | Приоритет | 80/20 |
|---|-----|--------|--------|-----------|-------|
| 1 | P5-001 | LogicalDump: реальный SQL-дамп (схема + данные) | 1 | CRITICAL | S |
| 2 | P5-002 | LogicalRestore: транзакционный импорт дампа | 1 | CRITICAL | S |
| 3 | P5-003 | PhysicalBackup.triggerCheckpoint: реальный checkpoint LSN | 1 | CRITICAL | S |
| 4 | P5-004 | Legacy-порт 5440: RCE-харднинг (дефолт off + auth) | 1 | CRITICAL | S |
| 5 | P5-005 | READ_COMMITTED как дефолт изоляции (все три источника) | 2 | HIGH | S |
| 6 | P5-006 | MvccReadContext: statement- vs transaction-snapshot | 2 | HIGH | S |
| 7 | P5-007 | Декларативные констрейнты: именованные в CREATE TABLE | 2 | HIGH | — |
| 8 | P5-008 | ALTER TABLE ADD/DROP CONSTRAINT (общая форма) | 2 | HIGH | — |
| 9 | P5-009 | DEFERRABLE + SET CONSTRAINTS | 2 | HIGH | — |
| 10 | P5-010 | EXCLUDE-констрейнт | 2 | MEDIUM | — |
| 11 | P5-011 | SELECT FOR UPDATE + SKIP LOCKED / NOWAIT | 2 | HIGH | S |
| 12 | P5-012 | OUTER JOIN spill (partitioned hash join) | 3 | HIGH | S/B |
| 13 | P5-013 | PageHeader CRC32C-чекчум | 3 | HIGH | S |
| 14 | P5-014 | Реализация DieselRedaction/SamplingTurboFilter | 3 | HIGH | — |
| 15 | P5-015 | Метрика длительности запроса (DatabaseServer TODO) | 3 | HIGH | B |
| 16 | P5-016 | executeBatch: полный ре-аудит конкурентности | 3 | HIGH | S |
| 17 | P5-017 | Per-table storage через SQL | 3 | HIGH | — |
| 18 | P5-018 | Replication failover wiring | 3 | HIGH | S |
| 19 | P5-019 | Секреты + SHOW-индексы + честный O_DIRECT | 3 | MEDIUM | — |
| 20 | P5-020 | Arrow storage: фундамент (зависимость + skeleton + gating) | 4 | HIGH | — |
| 21 | P5-021 | Arrow: маппинг SQL-типов → Arrow Schema | 4 | HIGH | — |
| 22 | P5-022 | Arrow: полная запись/загрузка IPC-файла (atomic write) | 4 | HIGH | B |
| 23 | P5-023 | Arrow: дельта-записи (ArrowDeltaManager) | 4 | HIGH | B |
| 24 | P5-024 | Arrow: ArrowIndexManager (inverse map + posting lists) | 4 | HIGH | — |
| 25 | P5-025 | Arrow: pushdown + проекция + интероп vectorized | 5 | HIGH | B |
| 26 | P5-026 | Arrow: компрессия (zstd/lz4/snappy) + замеры | 5 | HIGH | B |
| 27 | P5-027 | Arrow: ArrowBulkReader для BULK INSERT / COPY | 5 | HIGH | — |
| 28 | P5-028 | Arrow: StatisticsCollector + интеграция CBO | 5 | HIGH | B |
| 29 | P5-029 | Arrow: storage-профили + кросс-формат конверсия | 5 | HIGH | — |
| 30 | P5-030 | Maven Central: публикация артефактов | 6 | HIGH | — |
| 31 | P5-031 | One-file инсталлятор | 6 | HIGH | — |
| 32 | P5-032 | Linux-инсталлятор (deb/rpm + systemd) | 6 | HIGH | — |
| 33 | P5-033 | Официальный Docker-образ + Docker Hub | 6 | HIGH | — |
| 34 | P5-034 | Gradle: публикация + потребительская проверка | 6 | MEDIUM | — |
| 35 | P5-035 | Spring Boot starter | 6 | HIGH | — |
| 36 | P5-036 | GraalVM native image | 6 | HIGH | — |
| 37 | P5-037 | MCP-сервер (Model Context Protocol) | 7 | HIGH | — |
| 38 | P5-038 | ACP-сервер (Agent Communication Protocol) | 7 | MEDIUM | — |
| 39 | P5-039 | Драйвер TypeScript | 7 | MEDIUM | — |
| 40 | P5-040 | Драйвер C# | 8 | MEDIUM | — |
| 41 | P5-041 | Драйвер C++ | 8 | MEDIUM | — |
| 42 | P5-042 | Драйвер PHP | 8 | MEDIUM | — |
| 43 | P5-043 | Драйвер Elixir | 8 | MEDIUM | — |
| 44 | P5-044 | Hibernate dialect | 8 | HIGH | — |
| 45 | P5-045 | TPC-C multi-dataset (масштабная матрица) | 9 | HIGH | — |
| 46 | P5-046 | TPC-H multi-dataset (SF-варианты) | 9 | HIGH | B |
| 47 | P5-047 | YCSB (workloads A–F) | 9 | HIGH | B |
| 48 | P5-048 | pgbench | 9 | MEDIUM | — |
| 49 | P5-049 | sysbench (Lua + PostgreSQL-драйвер) | 9 | MEDIUM | — |
| 50 | P5-050 | LinkBench | 9 | MEDIUM | — |
| 51 | P5-051 | DBT2 | 9 | MEDIUM | — |
| 52 | P5-052 | Jepsen-обёртка (Clojure-клиент + nemesis) | 10 | HIGH | — |
| 53 | P5-053 | Линейность (Porcupine/Knossos-подход) | 10 | HIGH | S |
| 54 | P5-054 | Chaos Mesh / LitmusChaos сценарии | 10 | HIGH | — |
| 55 | P5-055 | Long-run soak / aging test | 10 | HIGH | S |
| 56 | P5-056 | k8s production-манифесты (StatefulSet/алерты) | 10 | HIGH | — |
| 57 | P5-057 | SQL-алиасы типов в CREATE TABLE (SMALLINT, TINYINT, NUMERIC, …) | 11 | HIGH | — |
| 58 | P5-058 | VARCHAR(n)/CHAR(n): валидация длины | 11 | HIGH | — |
| 59 | P5-059 | DECIMAL(p,s): enforce precision/scale | 11 | HIGH | — |
| 60 | P5-060 | SERIAL/BIGSERIAL (сахар над SEQUENCE-колонками) | 11 | MEDIUM | — |
| 61 | P5-061 | TIME / TIME(6) | 11 | HIGH | — |
| 62 | P5-062 | TIMESTAMP WITH TIME ZONE | 11 | HIGH | — |
| 63 | P5-063 | TIMESTAMP(6): дробная точность (мкс) | 11 | MEDIUM | — |
| 64 | P5-064 | BINARY/VARBINARY/BYTEA/BLOB (SQL-имя для byte[]) | 11 | HIGH | — |
| 65 | P5-065 | Disk-spill framework: sort, hash-агрегация, GROUP BY | 13 | HIGH | S/B |
| 66 | P5-066 | OFFSET без LIMIT: потоковая пагинация + keyset | 13 | HIGH | S/B |
| 67 | P5-067 | Серверные курсоры и chunked fetch больших результатов | 13 | HIGH | S |
| 68 | P5-068 | Менеджер idle-сессий: keepalive, eviction, лимиты | 13 | HIGH | S |
| 69 | P5-069 | Fail-fast валидация конфигурации на старте | 13 | HIGH | S |
| 70 | P5-070 | Graceful shutdown: drain + checkpoint + fsync | 13 | HIGH | S |
| 71 | P5-071 | Автовакуум-демон (bloat control) | 14 | HIGH | S/B |
| 72 | P5-072 | Валидация WAL-сегментов при recovery | 14 | HIGH | S |
| 73 | P5-073 | Автоматический checkpoint по объему WAL/времени | 14 | HIGH | S |
| 74 | P5-074 | Автоматический restore-drill (проверка бэкапов) | 14 | HIGH | S |
| 75 | P5-075 | Statement/transaction timeout enforcement | 14 | HIGH | S |
| 76 | P5-076 | Отмена запросов по протоколу (Cancel API) | 14 | HIGH | S |
| 77 | P5-077 | Наблюдаемость блокировок: SHOW LOCKS / diesel_locks | 15 | HIGH | S |
| 78 | P5-078 | Memory pressure guard: adaptive eviction, отказ вместо OOM | 15 | HIGH | S |
| 79 | P5-079 | Health-проверки глубины: disk, WAL backlog, replication lag | 15 | HIGH | S |
| 80 | P5-080 | OpenTelemetry-трейсинг запросов | 15 | HIGH | — |
| 81 | P5-081 | Slow-query log v2: план, бинды, redaction, ring buffer | 15 | HIGH | S |
| 82 | P5-082 | Полнота Prometheus-метрик: p50/p95/p99, кэши, WAL | 15 | HIGH | S |
| 83 | P5-083 | Brute-force protection и жизненный цикл сессий | 16 | HIGH | S |
| 84 | P5-084 | Audit log durability: async + rotation + hash-chain | 16 | HIGH | S |
| 85 | P5-085 | Онлайн-ALTER hardening: progress, lock timeout, cancel | 16 | HIGH | S |
| 86 | P5-086 | Multi-page catalog | 16 | HIGH | S |
| 87 | P5-087 | Parallel sort / top-N ORDER BY + LIMIT pushdown в индекс | 17 | HIGH | B |
| 88 | P5-088 | Stats-aware plan cache: invalidation + feedback loop | 17 | HIGH | B |
| 89 | P5-089 | Parse-cache prepared statements + protocol batching | 17 | HIGH | B |
| 90 | P5-090 | Детерминизация CI: virtual clock, flake-quarantine | 18 | HIGH | S |
| 91 | P5-091 | Parquet storage: фундамент (зависимость + skeleton + gating) | 12 | HIGH | — |
| 92 | P5-092 | Parquet: маппинг SQL-типов → Parquet Schema | 12 | HIGH | — |
| 93 | P5-093 | Parquet: полная запись/чтение row groups (atomic write) | 12 | HIGH | — |
| 94 | P5-094 | Parquet: дельта-записи (ParquetDeltaManager) | 12 | HIGH | — |
| 95 | P5-095 | Parquet: ParquetIndexManager (inverse map + posting lists) | 12 | HIGH | — |
| 96 | P5-096 | Parquet: row-group pruning + projection pushdown | 12 | HIGH | — |
| 97 | P5-097 | Parquet: компрессия + dictionary encoding + замеры | 12 | HIGH | — |
| 98 | P5-098 | Parquet: ParquetBulkReader для BULK INSERT / COPY | 12 | HIGH | — |
| 99 | P5-099 | Parquet: Statistics + интеграция CBO | 12 | HIGH | — |
| 100 | P5-100 | Parquet: storage-профили + кросс-формат конверсия | 12 | HIGH | — |
| 101 | P5-101 | ParquetMigrationTool: пакетная миграция CSV/JSONL → Parquet | 12 | HIGH | S |
| 102 | P5-102 | Bitmap-индексы на Parquet-пути (low-cardinality AND/OR) | 12 | HIGH | B |
| 103 | P5-103 | SELECT result cache на Parquet-сканах (дельты/компакции) | 12 | HIGH | B |
| 104 | P5-104 | OR-join: декомпозиция non-equality OR (union-rewrite) + гигиена WARN | 19 | HIGH | B |
| 105 | P5-105 | Auto-join-index: переиспользование вместо rebuild на каждый запрос | 19 | MEDIUM | B |
| 106 | P5-106 | COLLATE CASE_INSENSITIVE: полная семантика (ORDER BY/LIKE/GROUP BY) + CI-индексы | 19 | HIGH | — |
| 107 | P5-107 | LEFT/RIGHT LATERAL-синтаксис (паритет CROSS/INNER LATERAL) | 19 | LOW | — |
| 108 | P5-108 | Recursive CTE: spill/streaming в исполнитель + cycle-защита | 19 | MEDIUM | S |
| 109 | P5-109 | Агрегаты: STDDEV/VARIANCE/MEDIAN/STRING_AGG/ARRAY_AGG/GROUP_CONCAT + FILTER (WHERE) | 20 | HIGH | B |
| 110 | P5-110 | Quantified subqueries: ANY/ALL/SOME + row-value сравнения | 20 | MEDIUM | — |
| 111 | P5-111 | MERGE INTO | 20 | MEDIUM | — |
| 112 | P5-112 | CREATE PROCEDURE + CALL (транзакционная семантика) | 20 | MEDIUM | — |
| 113 | P5-113 | Текстовый JSON-тип (text-preserving поверх JSONB-хранилища) | 20 | LOW | — |
| 114 | P5-114 | Generated columns: GENERATED ALWAYS AS (expr) STORED/VIRTUAL | 20 | MEDIUM | — |
| 115 | P5-115 | FTS SQL-surface: TSVECTOR/TSQUERY типы, @@ оператор, ранкинг | 20 | MEDIUM | B |
| 116 | P5-116 | Network ACL (pg_hba-style: ip/user/db allowlist, SSL-обязательность) + аудит-атрибуция legacy-порта | 21 | HIGH | S |
| 117 | P5-117 | Гигиена credentials: env/file-based пароли, исключение `--password` из process list | 21 | MEDIUM | S |
| 118 | P5-118 | TLS hot-reload (ротация keystore/SNI-сертификатов без рестарта) + метрики истечения | 21 | MEDIUM | — |
| 119 | P5-119 | Шифрование бэкапов (envelope, KMS-wrapped DEK) + BackupTarget: S3/GCS/Azure | 21 | HIGH | S |
| 120 | P5-120 | Инкрементальный физический бэкап (changed-page tracking по LSN) | 21 | HIGH | S |
| 121 | P5-121 | Deadlock-детектор (wait-for graph, жертва) + lock_wait_timeout | 22 | HIGH | S |
| 122 | P5-122 | Background scrubber: фоновая проверка CRC страниц + карантин | 22 | MEDIUM | S |
| 123 | P5-123 | CHECKDB: кросс-валидация catalog ↔ data ↔ index, repair-отчёт | 22 | HIGH | S |
| 124 | P5-124 | SQL-фаззинг + дифференциальное тестирование против PostgreSQL (nightly) | 22 | HIGH | S |
| 125 | P5-125 | Supply-chain: CodeQL/SpotBugs/OWASP dependency-check + SBOM в релизах | 22 | MEDIUM | S |
| 126 | P5-126 | Logical replication slots / CDC (logical decoding WAL, row-level stream) | 22 | HIGH | — |
| 127 | P5-127 | Per-principal governance: квоты памяти/конкурентности/стоимости на пользователя | 22 | MEDIUM | S |
| 128 | P5-128 | Static data masking: профили маскирования для дампов (non-prod clones) | 22 | MEDIUM | — |
| 129 | P5-129 | Result cache: инвалидация по mtime/epoch для внешних изменений файлов | 22 | LOW | — |
| 130 | P5-130 | removeRow: харднинг физической конкурентности (известный lack of locks, §18) | 22 | HIGH | S |

---

## 0а. 80/20 приоритизация (правило исполнения)

> Pareto-отбор: 13 промптов (~20% бэклога) дают ~80% эффекта стабильности, 9 промптов — ~80% эффекта скорости. Колонка `80/20` таблицы: `S` = стабильность, `B` = скорость, `S/B` = двойное вхождение, `—` = вне списков.

**Правило исполнения:** список **«Стабильность»** выполняется первым (в порядке возрастания ID; P5-015 — вместе с группой P5-053/055 как минимальный анлок метрик soak), после него список **«Скорость»**, затем остальное — по порядку таблицы (серия P5-065..090 идёт перед Parquet-серией P5-091..100, как в документе). Нумерация промптов не меняется; правило только переупорядочивает исполнение.

### Стабильность (13 промптов)

| ID | Вклад в стабильность |
|---|---|
| P5-001, 002, 003 | Работающий логический дамп/restore + честный backup LSN — сегодня SQL-level DR — заглушки, DR-цепочка с дырой в WAL |
| P5-004 | RCE-харднинг порта 5440 — де-факто открытая дыра в дефолте (deserialization без аутентификации) |
| P5-005, 006 | Единый READ_COMMITTED + statement/transaction-снапшоты — 3 из 4 уровней изоляции сейчас не по стандарту |
| P5-011 | FOR UPDATE + SKIP LOCKED / NOWAIT — конкурентные паттерны без гонок |
| P5-012 | OUTER JOIN spill — устранение OOM на больших LEFT/RIGHT/FULL JOIN (главный источник падений под нагрузкой) |
| P5-013 | PageHeader CRC32C — детект тихого повреждения страниц вместо мусора на чтении |
| P5-016 | executeBatch ре-аудит — §13, гонки на этом пути уже фиксировались |
| P5-018 | Failover wiring — сценарий «primary умер» перестаёт быть мёртвым кодом |
| P5-053, 055 | Линейность-чекер + long soak — детекторы семантической и временно́й деградации, которых нет |

Следующие по важности (сверх 20%): P5-058, P5-059 — целостность данных на границе записи (VARCHAR(n)/DECIMAL(p,s)).

### Скорость (9 промптов)

| ID | Вклад в скорость |
|---|---|
| P5-022 | Полная Arrow IPC запись/чтение — фундамент любого speed-выигрыша колоночного пути |
| P5-023 | Дельта-записи — убирает O(N) rewrite базового файла на каждый INSERT |
| P5-025 | Projection+predicate pushdown + zero-copy интероп с vectorized — главный рычаг (SELECT 3 из 42 колонок ≥2×) |
| P5-026 | zstd — меньше I/O на сканах |
| P5-028 | Статистика + CBO — правильный план (scan vs index по селективности) |
| P5-012 | Двойное вхождение: без spill большой outer join не «медленный», а падающий |
| P5-015 | Метрика длительности запроса — p99≠0; без неё регрессии скорости невидимы |
| P5-046, 047 | TPC-H SF-матрица + YCSB — доказательство эффекта и регресс-гейт скорости |

Parquet-серия (P5-091..100) сознательно не входит в 80/20-списки: это новая формат-серия после Arrow (Sprint 12); переоценка возможна после замеров P5-096/097.

Production-readiness серия (P5-065..090, спринты 13–18) и Parquet-roadmap (P5-101..103) также вне списков §0а — у production-серии собственный 80/20-сплит (см. вводную Этапа 12).

### Дополнение v1.4 — новые кандидаты 80/20

> Pareto-дополнение к §0а из v1.4: исходные списки выше не пересчитываются; новые кандидаты учитываются при исполнении спринтов 19–22.

| Список | ID | Вклад |
|---|---|---|
| Стабильность | P5-121 | Deadlock-детектор — без него P5-011 создаёт риск взаимных блокировок в production |
| Стабильность | P5-123 | CHECKDB — кросс-валидация catalog ↔ data ↔ index, repair-отчёт |
| Стабильность | P5-124 | SQL-фаззинг — детектор крашей семантики парсера/исполнителя |
| Стабильность | P5-119, 120 | DR-глубина: шифрование бэкапов + инкрементальные бэкапы |
| Стабильность | P5-116 | Network ACL (pg_hba-style) + аудит-атрибуция legacy-порта |
| Скорость | P5-104 | OR-join декомпозиция non-equality OR (union-rewrite) |
| Скорость | P5-109 | Расширенные агрегаты + FILTER (WHERE) |
| Скорость | P5-115 | FTS SQL-surface: TSVECTOR/TSQUERY, @@, ранкинг |

Остальные промпты P5-104..P5-130 — по порядку спринтов 19–22 после существующих серий.

---

## Этап 1 — Дыры движка: DR/backup + security (Sprint 1, CRITICAL)

### 1. LogicalDump: реальный SQL-дамп (схема + данные)

**ID:** P5-001
**Категория:** A. Backup / DR
**Приоритет:** CRITICAL
**Спринт:** 1
**Зависимости:** — (базовый)
**Источники:** KNOWN_LIMITATIONS.md §25; `diesel/backup/LogicalDump.java:27-44` (заглушка: пишет только комментарий `-- This is a placeholder dump implementation`).

**Проблема.** Единственный «логический» бэкап в системе не работает: `LogicalDump.execute()` выводит заголовок и всё. `DumpFormat` (SQL/CSV/JSONL/AVRO) принимается, но игнорируется. Любая стратегия восстановления через SQL-дамп даёт пустой результат; users вынуждены использовать COPY TO вручную.

**Задачи.**
1. Реализовать `LogicalDump.execute()` потоково (не материализуя всю таблицу): по `Database.getDataDir()`/`Database.getTables()` собрать (а) DDL каждой таблицы — обратная реконструкция `CREATE TABLE` (столбцы, типы, PK, NOT NULL, DEFAULT, CHECK, FK, индексы, последовательности), (б) данные — `SELECT *` стримом, строки как `INSERT INTO ... VALUES (...);` с корректным квотированием/escaping, NULL, даты/числа в каноничном формате.
2. Форматы: `SQL` (DDL+INSERT), `CSV`/`JSONL`/`AVRO` (DDL в SQL-файле `schema.sql` + данные в файле формата через существующие writers). Заголовок дампа: версия движка, timestamp, LSN (`checkpoint.ptr` + текущий WAL LSN), имена таблиц.
3. Инкрементальность не требуется; обязательна стабильность порядка (таблицы в топологическом порядке FK-зависимостей, чтобы дамп разворачивался без нарушений FK).
4. Wire через Admin API (`/api/backup`) и CLI (`DieselDump --format sql --out dump.sql`).
5. Тесты: круглый трип `dump → drop all → restore` для каждого из 4 форматов; типы (NULL, строки с кавычками/переводами строк, числа, даты, UUID, JSONB); таблицы с FK; последовательности (value сохраняется).

**Файловые изменения.**
- `diesel/backup/LogicalDump.java` (реализация), `diesel/backup/DumpFormat.java` (если нужно), `diesel/backup/DumpTool.java` (убрать заглушку), CLI-обёртка, `AdminApi`/`AdminApiHandler` (экспорт дампа), тесты `src/test/java/diesel/backup/`.

**Критерии готовности.**
- [ ] `LogicalDump` не содержит ни строки «placeholder»; дамп SQL-формата исполняется `Database.executeQuery` построчно без ошибок.
- [ ] Round-trip тест: 0 потерь строк по каждому формату (сравнение multiset).
- [ ] Стриминг: дамп таблицы 100k строк не растёт по heap сверх буфера (без `getRows()` полного списка).

---

### 2. LogicalRestore: транзакционный импорт дампа

**ID:** P5-002
**Категория:** A. Backup / DR
**Приоритет:** CRITICAL
**Спринт:** 1
**Зависимости:** Часть 2 (нужен P5-001)
**Источники:** KNOWN_LIMITATIONS.md §25; `diesel/backup/LogicalRestore` / `RestoreTool.java:31` (заглушки).

**Проблема.** SQL-level restore отсутствует: `DieselRestore` умеет только PITR по WAL, `RestoreTool` создаёт «placeholder database». Без импорта дампа дамп из P5-001 бесполезен.

**Задачи.**
1. `LogicalRestore` читает дамп (SQL/CSV/JSONL/AVRO), разбирает структуру (стейтменты SQL парсером движка; данные — существующими bulk-ридерами P5-001) и исполняет внутри ОДНОЙ транзакции (BEGIN → DDL → INSERT → COMMIT), чтобы restore был атомарным: сбой на середине не оставляет полутаблицы.
2. Режимы: `create` (таблицы не должны существовать), `overwrite` (DROP IF EXISTS перед созданием; запрет для `diesel_*` системных таблиц), `truncate` (TRUNCATE TABLE + INSERT).
3. Восстановление последовательностей: `ALTER SEQUENCE ... RESTART WITH` (или установка high-water через `SequenceManager`) по сохранённому значению.
4. Отчёт: `{tables, rows, errors, durationMs}`; CLI `DieselRestore --logical dump.sql` + Admin API `/api/backup/restore`.
5. Тесты: round-trip с P5-001 (4 формата × 3 режима), обрыв в середине файла (rollback полон), восстановление FK/sequence/индексов.

**Файловые изменения.**
- `diesel/backup/LogicalRestore.java`, `diesel/backup/RestoreTool.java`, CLI, Admin API, тесты.

**Критерии готовности.**
- [ ] Round-trip «dump → drop → restore» идентичен по данным (по каждому формату).
- [ ] Restore атомарен: прерванный restore не виден конкурентным читателям.
- [ ] Системные таблицы защищены (попытка перезаписать `diesel_*` → ошибка).

---

### 3. PhysicalBackup.triggerCheckpoint: реальный checkpoint LSN

**ID:** P5-003
**Категория:** A. Backup / DR
**Приоритет:** CRITICAL
**Спринт:** 1
**Зависимости:** — (базовый, параллельно P5-001/002)
**Источники:** KNOWN_LIMITATIONS.md §25; `diesel/backup/PhysicalBackup.java:84-94` (`return 1000L; // Placeholder LSN`).

**Проблема.** `triggerCheckpoint()` не запускает чекпойнт: требует уже существующий `checkpoint.json` и возвращает хардкод LSN 1000L. Координаты физического бэкапа (какие WAL-сегменты нужны для восстановления) — приблизительные, реальная DR-цепочка «backup + PITR» может восстановиться с дырой.

**Задачи.**
1. Переписать `triggerCheckpoint()`: вызвать реальный checkpoint через `CheckpointManager` (fuzzy или полный — по параметру `quiesce`), дождаться записи `checkpoint.ptr` и вернуть фактический LSN из checkpoint-записи (не из файла-заглушки).
2. `PhysicalBackup.backup(...)` после чекпойнта фиксирует в манифесте: checkpoint LSN, список WAL-сегментов `>= checkpointLSN`, manifest checksum (уже есть) — восстановление может явно проверить полноту цепочки WAL.
3. `DatabaseRecoverySink`/restore-путь: при restore из физического бэкапа сверять checkpoint LSN манифеста с `checkpoint.ptr` в данных; несовпадение → явная ошибка «backup WAL chain incomplete» вместо тихого восстановления.
4. Тесты: backup → write N rows → kill → restore + PITR; проверка, что все коммиты после backup видны; LSN в манифесте = фактическому.

**Файловые изменения.**
- `diesel/backup/PhysicalBackup.java`, `diesel/recovery/*` (restore-валидация), `diesel/backup/BackupJob.java` (этап чекпойнта), тесты `src/test/java/diesel/backup/`.

**Критерии готовности.**
- [ ] `triggerCheckpoint()` возвращает фактический LSN, совпадающий с `checkpoint.ptr`.
- [ ] «Backup → mutation → crash → restore» без потери коммитов (3 итерации, green).
- [ ] Полное WAL-окно в манифесте проверяется restore-ом; неполное окно = ошибка restore, а не тихий partial recovery.

---

### 4. Legacy-порт 5440: RCE-харднинг (дефолт off + auth)

**ID:** P5-004
**Категория:** B. Security
**Приоритет:** CRITICAL
**Спринт:** 1
**Зависимости:** — (базовый)
**Источники:** Аудит 2026-12-20: `config.properties:9` (`legacy.port = 5440` включён), `DatabaseServer.java:455-457` (plain ServerSocket, без TLS), `LegacyProtocolAdapter.java:110-118` (сырой `ObjectInputStream.readObject()`, ноль аутентификации); KNOWN_LIMITATIONS §12, §14.

**Проблема.** Порт 5440 с Java Object Serialization открыт по умолчанию: неаутентифицированный deserialization = удалённое выполнение кода; TLS на порту отсутствует. Известный workaround (`legacy.port = 0`) не является дефолтом.

**Задачи.**
1. Изменить дефолт `legacy.port` на `0` (код + `config.properties`); при явном включении порта — обязательный WARN при старте («legacy protocol is insecure: no TLS, deserialization RCE risk») и запрет комбинации `legacy.port > 0 && security.auth.required = false` (fail-fast, как TLS-кеистор).
2. Аутентификация на legacy-порте: опциональный pre-auth handshake в v1-протоколе (`security.legacy.auth.required = true` по умолчанию при включённом порте; отключение = осознанный выбор, логируется WARN). До аутентификации `readObject()` не вызывается (гейт).
3. Ограничение десериализации: `ObjectInputFilter` allow-list по пакетам `diesel.**` + java.base (шаблон-защита от gadget-цепочек даже для «доверенных» старых клиентов).
4. Изоляция port: не передавать legacy-соединениям сессии основного порта; привязка к `legacy.bind.address` (по умолчанию `127.0.0.1`).
5. Тесты: старт с дефолтом — порт закрыт; включённый порт без auth-флага — fail-fast; `ObjectInputFilter` отклоняет посторонний класс; auth-gate проверяется до readObject.

**Файловые изменения.**
- `diesel/DatabaseServer.java`, `diesel/legacy/LegacyProtocolAdapter.java` (или текущий путь файла), `config.properties`, `ConfigLoader`, тесты.

**Критерии готовности.**
- [ ] Свежий инсталл: 5440 закрыт; включение порта требует явного действия + пишет WARN.
- [ ] `ObjectInputFilter` блокирует чужой класс (регресс-тест с фиктивным gadget-классом).
- [ ] `make test` green; `make timing-quick`/`check-profile` пропущены (сетевой харднинг, не SELECT/JOIN-путь).

---

## Этап 1 (продолжение) — Семантика SQL: изоляция, констрейнты, locking (Sprint 2, HIGH)

### 5. READ_COMMITTED как дефолт изоляции (все три источника)

**ID:** P5-005
**Категория:** C. Transactions / MVCC
**Приоритет:** HIGH
**Спринт:** 2
**Зависимости:** — (независим от P5-001..004)
**Источники:** KNOWN_LIMITATIONS.md §7; аудит 2026-12-20: `Database.java:263` (`defaultIsolationLevel = READ_UNCOMMITTED`), `DatabaseServer.java:242` / `DieselDatabase.java:31` (фолбэк `"READ_UNCOMMITTED"`), `config.properties:1` (ships SERIALIZABLE).

**Проблема.** Три источника конфигурации расходятся: без `config.properties` embedded-режим молча работает на READ_UNCOMMITTED (dirty reads), сервер — на SERIALIZABLE из файла. Пользователь не может предсказать поведение; dirty reads в production — прямой риск корректности.

**Задачи.**
1. Единый дефолт `READ_COMMITTED` во всех трёх местах (`Database.defaultIsolationLevel`, фолбэк в `DatabaseServer`/`DieselDatabase`, комментарий-пример в `config.properties`). Shipping-файл остаётся SERIALIZABLE только если это осознанное решение — в противном случае сменить и его на READ_COMMITTED, а SERIALIZABLE задокументировать как opt-in.
2. Лог при старте: одно INFO-сообщение с фактическим уровнем и источником (sysprop > config > default).
3. Обновить `KNOWN_LIMITATIONS.md` §7 и docs; добавить тест-документацию «какой уровень где применяется».
4. Тесты: embedded без config-файла = READ_COMMITTED (не dirty read); сервер с дефолтом = READ_COMMITTED; явный config побеждает; предупреждение при READ_UNCOMMITTED-фолбэке исчезает.

**Файловые изменения.**
- `diesel/Database.java`, `diesel/DatabaseServer.java`, `diesel/DieselDatabase.java`, `config.properties`, `KNOWN_LIMITATIONS.md`, docs, тесты.

**Критерии готовности.**
- [ ] Любой запуск без config даёт READ_COMMITTED (регресс-тест dirty-read невозможен).
- [ ] Единая точка резолва дефолта (одна константа, не три).
- [ ] `make test` green.

---

### 6. MvccReadContext: statement- vs transaction-snapshot

**ID:** P5-006
**Категория:** C. Transactions / MVCC
**Приоритет:** HIGH
**Спринт:** 2
**Зависимости:** Часть 2 от P5-005 (дефолт-фикс без семантики); независим от P5-007..011
**Источники:** KNOWN_LIMITATIONS.md §7 (`TupleVisibility` трактует READ_COMMITTED/SERIALIZABLE как REPEATABLE_READ; три из четырёх уровней не соответствуют стандарту); `diesel/TupleVisibility.java` (javadoc подтверждает).

**Проблема.** `MvccReadContext` не различает statement-snapshot и transaction-snapshot: READ_COMMITTED ведёт себя как REPEATABLE_READ (statement внутри транзакции не видит чужих коммитов), SERIALIZABLE не реализует per-snapshot аномалии отдельно. Из четырёх уровней три не соответствуют SQL-стандарту — фатально для совместимости с JDBC-клиентами, проверяющими изоляцию.

**Задачи.**
1. Ввести два вида снапшота в `MvccReadContext`: `transactionSnapshot` (fixed на BEGIN) и `statementSnapshot` (refresh на каждый statement). `TupleVisibility.visible(row, ctx)` выбирает снапшот по уровню: READ_COMMITTED → statement; REPEATABLE_READ/SERIALIZABLE → transaction.
2. READ_COMMITTED: новая версия строки, закоммиченная между statement-ами, видна в следующем statement (lost-update/отсутствие фантомов — на совести уровня). Обновление «write-skew внутри statement» — недопустимо: проверка `xmax` внутри statement-снапшота сохраняется.
3. SERIALIZABLE: сохранить существующий conflict detection (SSI-lite) поверх transaction-снапшота; документировать, какие аномалии детектируются (write-write, write-read), а какие нет (фантомы через range-предикаты — как «known gap»).
4. JDBC/protocol-уровень: `SET TRANSACTION ISOLATION LEVEL` действует от следующего statement (проверить текущее поведение, зафиксировать тестом).
5. Тесты (нумерация по чек-листу SQL-стандарта): READ_COMMITTED видит чужой коммит между statement-ами и НЕ видит незакоммиченные; REPEATABLE_READ не видит чужой коммит до конца транзакции; SERIALIZABLE конфликтует с параллельным write-write (SerializationFailureException); rollback/savepoint сбрасывают statement-снапшот корректно.

**Файловые изменения.**
- `diesel/MvccReadContext.java`, `diesel/TupleVisibility.java`, `diesel/Transaction.java` (жизненный цикл снапшотов), `diesel/SelectQuery.java`/DML (точка свапа снапшота), тесты `MvccSnapshotSemanticsTest` и др.

**Критерии готовности.**
- [ ] Матрица 4 уровней × (insert/update/delete чужих данных между statement-ами) соответствует таблице SQL-стандарта (24 кейса green).
- [ ] Существующие MVCC-тесты green (test-concurrency 100%).
- [ ] `KNOWN_LIMITATIONS.md` §7 переписан: стандартное поведение, остающийся gap — только SSI-фантомы через range-предикаты.

---

### 7. Декларативные констрейнты: именованные CHECK/FK/UNIQUE в CREATE TABLE

**ID:** P5-007
**Категория:** D. SQL surface / constraints
**Приоритет:** HIGH
**Спринт:** 2
**Зависимости:** — (параллельно P5-005/006; базовый для P5-008..010)
**Источники:** Список пользователя «нет декларативных констрейнтов» (выбран «полный набор»); существующие реализации — prompt4 #88–93 (FK, CHECK, NOT NULL/DEFAULT через отдельные предложения и по одному).

**Проблема.** Констрейнты существуют, но без общей декларативной формы: нельзя в одном `CREATE TABLE` объявить `CONSTRAINT имя CHECK (...)`, `CONSTRAINT имя FOREIGN KEY ... REFERENCES ...`, `CONSTRAINT имя UNIQUE (...)` и ссылаться на эти имена в `ON CONFLICT`/`DROP CONSTRAINT`/каталоге единообразно.

**Задачи.**
1. Парсер: в `CREATE TABLE` поддержать `CONSTRAINT <имя> { CHECK (<expr>) | UNIQUE [(cols)] | PRIMARY KEY [(cols)] | FOREIGN KEY (cols) REFERENCES t (cols) [ON DELETE/UPDATE actions] | NOT NULL (col) }` — повторяемые, в любом порядке после определения столбцов.
2. Дедупликация внутренней модели: именованные формы складываются в те же структуры, что и безымянные (генерация имени `diesel_<table>_<seq>` при отсутствии); имена уникальны в пределах таблицы (ошибка `duplicate constraint name`).
3. Каталог: `DIESEL_CONSTRAINTS`-подобная видимость через `SHOW CREATE TABLE` и information-запросы (имена + тип + выражение/столбцы).
4. Тесты: полный CREATE TABLE с 5 типами именованных констрейнтов; нарушение каждого — с текстом ошибки, содержащим имя; restart — имена восстанавливаются из `.table`-файла (расширение формата v11→v12 по образцу v10 alias-блока); интеграция с `ON CONFLICT` target по имени.

**Файловые изменения.**
- `diesel/QueryParser.java` (разбор), `diesel/Table.java` (модель + сериализация v12), `diesel/NamedConstraint` (если отдельный DTO), тесты `NamedConstraintsTest`.

**Критерии готовности.**
- [ ] Полный `CREATE TABLE` с именованными констрейтами принимается и переживает restart (имена сохраняются).
- [ ] Ошибки нарушения содержат имя констрейнта.
- [ ] Формат `.table` v12: старые файлы читаются (обратная совместимость, образец v10).

---

### 8. ALTER TABLE ADD/DROP CONSTRAINT (общая форма)

**ID:** P5-008
**Категория:** D. SQL surface / constraints
**Приоритет:** HIGH
**Спринт:** 2
**Зависимости:** Часть 2 от P5-007 (нужна модель именованных констрейнтов)
**Источники:** «Полный декларативный набор»; частично существует `ADD CONSTRAINT NOT VALID` (#90) — обобщить.

**Проблема.** ADD CONSTRAINT реализован точечно (NOT VALID-валидация FK), DROP CONSTRAINT — только для CHECK (#93). Нет общего `ALTER TABLE t ADD CONSTRAINT <имя> <def>` / `DROP CONSTRAINT <имя>` для UNIQUE/PK/FK/CHECK единообразно.

**Задачи.**
1. `ALTER TABLE ... ADD CONSTRAINT <имя> {CHECK|UNIQUE|PRIMARY KEY|FOREIGN KEY}` — валидация существующих данных (кроме `NOT VALID` для FK/CHECK), построение индексов для UNIQUE/PK, transactional undo (по образцу DropIndexUndo).
2. `ALTER TABLE ... DROP CONSTRAINT <имя> [CASCADE|RESTRICT]` — удаление любого типа; RESTRICT блокирует при зависимостях (FK, `ON CONFLICT`-targets, зависимые CHECK); CASCADE снимает зависимости (по образцу ColumnDependencyChecker).
3. `SET CONSTRAINT` внутри DEFERRABLE-модели — зарезервировано для P5-009 (здесь только добавление DEFERRABLE-флага в определение).
4. Тесты: add/drop каждого типа; NOT VALID → VALIDATE CONSTRAINT; undo при ROLLBACK TO SAVEPOINT; рестарт; каскады.

**Файловые изменения.**
- `diesel/QueryParser.java`, `diesel/Database.java` (executeAlterConstraint), `diesel/constraint/*` (проверки/валидация), `diesel/UndoLog.java` (ConstraintUndo), тесты.

**Критерии готовности.**
- [ ] Add/Drop для 5 типов констрейнтов, включая NOT VALID → VALIDATE.
- [ ] Полный undo: ROLLBACK восстанавливает состояние (данные + индексы + каталог).
- [ ] Ошибки зависимостей с перечислением и подсказкой CASCADE.

---

### 9. DEFERRABLE + SET CONSTRAINTS

**ID:** P5-009
**Категория:** D. SQL surface / constraints
**Приоритет:** HIGH
**Спринт:** 2
**Зависимости:** Часть 3 от P5-007/008
**Источники:** «Полный декларативный набор» (DEFERRABLE INITIALLY DEFERRED/IMMEDIATE).

**Проблема.** Все констрейнты проверяются построчно; нет отложенной проверки — невозможно переставить строки в FK-цикле внутри одной транзакции, нельзя сделать `SET CONSTRAINTS ALL DEFERRED`.

**Задачи.**
1. Определение: `... CONSTRAINT имя FOREIGN KEY ... [NOT] DEFERRABLE [INITIALLY DEFERRED|IMMEDIATE]` (и для CHECK/UNIQUE); флаг хранится в модели констрейнта (v12-сериализация из P5-007).
2. Исполнение: отложенные проверки собираются в очередь транзакции (row-set per constraint) и выполняются на COMMIT (или на `SET CONSTRAINTS ... IMMEDIATE`); нарушение → SerializationFailure-style ошибка с именем констрейнта; ROLLBACK TO SAVEPOINT сбрасывает очередь до savepoint-маркера.
3. `SET CONSTRAINTS { ALL | имя[, ...] } { DEFERRED | IMMEDIATE }` — на лету; IMMEDIATE форсирует немедленную проверку накопленной очереди.
4. Взаимодействие с batch/undo: очередь отложенных проверок — часть undo-логики транзакции (rollback отменяет очередь).
5. Тесты: FK-цикл A→B→B при DEFERRABLE INITIALLY DEFERRED коммитится; нарушение на COMMIT с внятной ошибкой; SET CONSTRAINTS IMMEDIATE форсирует проверку; savepoint-rollback; restart — DEFERRABLE-флаги сохраняются.

**Файловые изменения.**
- `diesel/constraint/DeferredConstraintQueue.java` (новый), `diesel/Transaction.java`, `diesel/InsertQuery`/`UpdateQuery`/`DeleteQuery` (проверка → постановка в очередь), `QueryParser`, тесты.

**Критерии готовности.**
- [ ] FK-цикл в одной транзакции работает при DEFERRED и не работает при IMMEDIATE (матрица тестов).
- [ ] Очередь учитывается в undo/savepoint; утечек очередей нет (регресс-тест на счётчик транзакций).
- [ ] `make test` + `test-concurrency` green.

---

### 10. EXCLUDE-констрейнт

**ID:** P5-010
**Категория:** D. SQL surface / constraints
**Приоритет:** MEDIUM
**Спринт:** 2
**Зависимости:** Часть 4 от P5-007..009
**Источники:** «Полный декларативный набор» (EXCLUDE включён по выбору пользователя).

**Проблема.** Нет `EXCLUDE USING <method> (col WITH <op>, ...)` — обобщённого ограничения непересечения (диапазоны, геометрия, «уникальность по одному из столбцов»).

**Задачи.**
1. Минимальный PG-совместимый синтаксис: `EXCLUDE USING BTREE|HASH (col WITH =, col2 WITH =) WHERE (predicate)`. Методы = существующие BTREE/HASH; операторы `=` (плюс `<@`/`&&` для INTERVAL/диапазонов, если типы позволяют — иначе parser-ошибка с понятным текстом).
2. Исполнение: новая строка проверяется против существующих через индекс по указанным столбцам; нарушение → ошибка с именем констрейнта; отложенная проверка — через очередь P5-009 (EXCLUDE DEFERRABLE).
3. Хранение/каталог: определение в v12-модели, `SHOW CREATE TABLE`, DependencyChecker для DROP COLUMN.
4. Тесты: `EXCLUDE (room WITH =, during WITH &&)` для интервалов-броней; пересечение отклоняется; WHERE-опция; deferred-вариант; restart.

**Файловые изменения.**
- `diesel/QueryParser.java`, `diesel/constraint/ExcludeConstraint.java` (новый), `diesel/Table.java`, `diesel/InsertQuery`/`UpdateQuery` (проверка), тесты.

**Критерии готовности.**
- [ ] Бронь-пример (пересечение интервалов) работает end-to-end.
- [ ] Поддержка типов для `&&`/`<@` документирована; остальные — внятная ошибка парсера.
- [ ] Restart сохраняет определение.

---

### 11. SELECT FOR UPDATE + SKIP LOCKED / NOWAIT

**ID:** P5-011
**Категория:** D. SQL surface / locking
**Приоритет:** HIGH
**Спринт:** 2
**Зависимости:** Часть 5 (независим от констрейнтов; использует LockManager)
**Источники:** Список пользователя «SKIP LOCKED / NOWAIT».

**Проблема.** Нет блокирующего чтения: очереди задач («забрать работу и не давать другим») нереализуемы на SQL; SKIP LOCKED/NOWAIT отсутствуют как модификаторы.

**Задачи.**
1. Фундамент `SELECT ... FOR UPDATE [OF t[, ...]]` (если `FOR UPDATE` отсутствует — проверить; добавить): блокировка строк результата X-блокировками LockManager (row-locks уровня Table.rowLocks) до конца транзакции; FOR SHARE — S-блокировки.
2. Модификаторы: `FOR UPDATE SKIP LOCKED` (строки, занятые другой транзакцией, пропускаются из результата), `FOR UPDATE NOWAIT` (ошибка `could not obtain lock` немедленно, вместо ожидания).
3. Взаимодействие: с MVCC-visibility (блокируются только видимые строки), с deadlock-prevention политиками (#145–147 — SKIP LOCKED обходит ожидание, NOWAIT тоже), с write-write conflict detection (UPDATE той же строки другой транзакцией → serialization failure, не потеря блокировки).
4. Тесты: классический паттерн очереди (2 транзакции × SKIP LOCKED — строки не дублируются); NOWAIT мгновенно ошибается; FOR UPDATE + UPDATE в той же транзакции — без конфликтов; rollback снимает блокировки; restart — блокировки не переживают (by design, документировать).

**Файловые изменения.**
- `diesel/SelectQuery.java` (разбор + acquire), `diesel/LockManager.java` (try-acquire для SKIP/NOWAIT), `diesel/Transaction.java` (учёт удержаний), тесты `ForUpdateTest`, `SkipLockedTest`, `NowaitTest`.

**Критерии готовности.**
- [ ] Паттерн «очередь задач» на SKIP LOCKED корректен при 4 конкурентных воркерах (строки не теряются и не дублируются).
- [ ] NOWAIT не блокирует вызывающего поток (регресс-тест по времени <100ms).
- [ ] `make test` + `test-concurrency` green.

---

## Этап 1 (окончание) — Исполнитель, storage, ops (Sprint 3, HIGH/MEDIUM)

### 12. OUTER JOIN spill (partitioned hash join)

**ID:** P5-012
**Категория:** E. Execution / joins
**Приоритет:** HIGH
**Спринт:** 3
**Зависимости:** — (независим; параллельно Sprint 2)
**Источники:** Аудит 2026-12-20: `SelectQuery.java:2069-2075` (outer joins обходят hash-join ветку), `diesel/join/FullOuterJoinExecutor.java:23-76` (полный in-heap HashMap, без partitioning); KNOWN_LIMITATIONS §22.

**Проблема.** Partitioned (grace) hash join со spill покрывает только inner equi-join. LEFT/RIGHT/FULL OUTER JOIN всегда материализуют обе стороны в heap без size-check — large outer join (1M×1M) OOM-ит там, где inner join отработал бы.

**Задачи.**
1. Расширить partitioned hash join на outer-семантику: build-сторона разбивается на партиции как сейчас; unmatched-row tracking ведётся per-partition (bit-set/флаги соответствий вместо identity-HashMap, если возможно — rowId вместо объекта).
2. RIGHT JOIN = зеркальный LEFT (свап сторон); FULL = left-pass + right-pass по одной партиционной схеме (двухфазная выдача).
3. Размер-гейт: при превышении `max.hash.table.size.mb`/`max.inmemory.rows` — партиционирование и spill (как у inner); стриминг результата выдаётся итератором, без полной материализации.
4. Совместимость: не-эквиджойны в outer-условии остаются на nested-loop (документировать); OR-equality-условия в outer — использовать существующий specialized path, где применим.
5. Тесты: outer join 500k×500k с ограниченным `max.hash.table.size.mb=16` (завершается, не OOM; результаты идентичны in-memory-пути на малых данных); все типы outer (LEFT/RIGHT/FULL) — parity-тест против текущего исполнителя на 10k строк; EXPLAIN показывает partitioned-план.

**Файловые изменения.**
- `diesel/SelectQuery.java` (планирование/гейт), `diesel/join/FullOuterJoinExecutor.java` или новый `PartitionedOuterJoinExecutor.java`, тесты + `@Tag("timing")`-сценарий в timing-базлайн.

**Критерии готовности.**
- [ ] 500k×500k FULL OUTER JOIN проходит при `-Xmx2g` и `max.hash.table.size.mb=16`.
- [ ] Parity с текущим исполнителем (multiset-equal результаты, 10k×10k).
- [ ] `make timing-quick` green; при red — по Timing Policy (изолированный тест, затем коммит с note при машинном шуме).

---

### 13. PageHeader CRC32C-чекчум

**ID:** P5-013
**Категория:** F. Storage / page
**Приоритет:** HIGH
**Спринт:** 3
**Зависимости:** — (не SELECT/JOIN путь → timing skip)
**Источники:** Аудит 2026-12-20: `diesel/storage/page/PageHeader.java:22` (checksum = «placeholder, for prompt 52»); CRC32C уже есть в каталоге (`CatalogTable`) и WAL.

**Проблема.** Страничный чекчум отсутствует: тишиновое повреждение страницы (bit rot, недописка при crash) не детектится — чтение вернёт мусор или упадёт глубже в недетерминированном месте.

**Задачи.**
1. Реализовать CRC32C в `PageHeader` (использовать существующую CRC32C-утилиту каталога/WAL; layout: checksum поле фиксированной позиции, не входящее в покрытие — сами данные покрываются полностью).
2. Запись: checksum обновляется при каждой записи страницы (write path BufferPool/PageManager); чтение: валидация при чтении из файла в BufferPool (не на каждый hit из пула); несовпадение → `CorruptPageException` с pageId, файлом, ожидаемым/фактическим CRC.
3. Политика: по умолчанию `page.checksum = enabled` (off переключатель для бенчмарок — измерить overhead в test-perf: целевой бюджет <5% на write-heavy).
4. Тесты: побайтовое повреждение файла страницы → восстановление/ошибка (не мусор); crash-симуляция недописанной страницы; overhead-замер (микробенчмарк, min-of-3); регресс: `RotationTest`-семейство не сломалось (checksum не мешает re-encryption-пути — порядок «шифрование → checksum» зафиксировать тестом).

**Файловые изменения.**
- `diesel/storage/page/PageHeader.java`, `PageManager.java`/`BufferPool.java` (точки валидации), `config.properties` (ключ), тесты `PageChecksumTest`.

**Критерии готовности.**
- [ ] Повреждение страницы детектится с внятной ошибкой (регресс-тест).
- [ ] Overhead <5% на write-heavy микробенчмарке (или документирован trade-off при отключении).
- [ ] `make test` green; `make timing-quick`/`check-profile` skip (page-внутренности).

---

### 14. Реализация DieselRedaction/SamplingTurboFilter

**ID:** P5-014
**Категория:** G. Observability / logging
**Приоритет:** HIGH
**Спринт:** 3
**Зависимости:** —
**Источники:** Аудит 2026-12-20: `diesel/logging/DieselRedactionTurboFilter.java:57` («TODO: Implement full filtering logic»), `DieselSamplingTurboFilter.java:116` (логика не реализована).

**Проблема.** Фильтры логирования — no-op: «нет» редактирования секретов/PII (пароли из CREATE USER/ALTER USER, кейстор-пароли, токены) в логах и «нет» сэмплирования (лог-шторм при нагрузке).

**Задачи.**
1. Redaction: паттерны `PASSWORD '<x>'`, `password=<x>` (k=v), `Authorization: Bearer <x>`, keystore-пароли, `SECRET/KEY/TOKEN` в значении → `***`; применяется к message/throwable (не к MDC). Конфиг: `log.redaction.patterns` (дополнительно к встроенным), `log.redaction.enabled=true` по умолчанию.
2. Sampling: `log.sampling.rate` (например 0.1), `log.sampling.burst` (первые N не режем), класс сообщений — по logger-имени (`diesel.sql` — сэмплируем, `diesel.security` — никогда).
3. Тесты: юнит-тесты на паттерны (SQL-стейтмент с паролем → redacted; многострочный throwable); интеграционный: INSERT с секретной строкой в данных НЕ редактируется (редакция только синтаксических секретов), CREATE USER — да; perf-эффект negligible (текст-фильтр <10µs/сообщение, микробенчмарк).

**Файловые изменения.**
- `diesel/logging/DieselRedactionTurboFilter.java`, `DieselSamplingTurboFilter.java`, `DieselLogConfig.java` (включение по конфигу), `config.properties`, тесты.

**Критерии готовности.**
- [ ] Ни один «TODO: Implement» не остаётся в обоих фильтрах.
- [ ] E2E: CREATE USER ... PASSWORD в лог-файле отсутвует (grep-тест), обычные данные присутствуют.
- [ ] `make test` green.

---

### 15. Метрика длительности запроса (DatabaseServer TODO)

**ID:** P5-015
**Категория:** G. Observability / metrics
**Приоритет:** HIGH
**Спринт:** 3
**Зависимости:** —
**Источники:** Аудит 2026-12-20: `diesel/DatabaseServer.java:1026` (`long duration = 0; // TODO`); следствие — p50/p99 в `/api/metrics` и `MetricsRegistry` фактически нулевые.

**Проблема.** Метрика длительности запроса всегда 0 → гистограммы латентности, p99 и алерты на них бесполезны; SLA-мониторинг по /metrics невозможен.

**Задачи.**
1. Найти все места «duration» на пути запроса (network handler, AdminApi, libpq) и замерять реальную длительность end-to-end (от прочтения запроса до записи ответа; для AdminApi — включая executeQuery).
2. Единая утилита `diesel/observability/QueryTimer` (nanotime, close()-паттерн), интегрированная в MetricsRegistry (существующие гистограммы), Prometheus `/metrics` и `/api/metrics`.
3. Названия метрик оставить (совместимость дашбордов); добавить `latency.p50Ms/p99Ms` корректность-тест: под нагрузкой 100 запросов p99 > p50 и оба > 0.
4. Тесты: DashboardTest расширен (p99 != 0), регресс-тест «метрика не нулевая после N запросов».

**Файловые изменения.**
- `diesel/DatabaseServer.java`, `diesel/observability/*`, admin-ui (если читает p99 — без изменений API), тесты.

**Критерии готовности.**
- [ ] `// TODO` удалён; p99/p50 в /api/metrics ненулевые под нагрузкой.
- [ ] Метрика покрывает основной порт, libpq и admin-путь.
- [ ] `make test-network` green.

---

### 16. executeBatch: полный ре-аудит конкурентности

**ID:** P5-016
**Категория:** E. Execution / batch
**Приоритет:** HIGH
**Спринт:** 3
**Зависимости:** — (аудит поверх фикса 3.5.84)
**Источники:** Выбор пользователя «полный ре-аудит»; KNOWN_LIMITATIONS §13 (фикс: волны строго последовательные по зависимостям, `Database.java:8219-8238`).

**Проблема.** Гонка executeBatch исправлена в 3.5.84 (волны по зависимостям таблиц), но аудит полноты не проводился: параллельность внутри волны остаётся узким местом по корректности (mixed DDL+DML, MVCC-взаимодействия, fail-политики волны).

**Задачи.**
1. Аудит-матрица (документ `docs/concurrency/batch-audit.md`): (а) mixed INSERT/UPDATE/DELETE по одной таблице в одной волне — невозможно по текущему построению графа, проверить инвариант; (б) DDL в батче (CREATE/ALTER/DROP) — должен сепаратизировать волну (DDL-запросы всегда в собственной последовательной волне); (в) батч внутри явной транзакции — сейчас sequential fallback, проверить отсутствие скрытых параллельных путей; (г) savepoint/rollback во время волны; (д) последовательность ошибок: первая ошибка в волне не должна менять порядок зависимых волн (уже фиксируется `QuerySyntaxException` после завершения волны — оставить, добавить тест).
2. Инвариант-тесты: property-based мини-тест (100 рандомизированных батчей, комбинаторика таблиц/операций) — результат строго эквивалентен последовательному исполнению (multiset + порядок для self-зависимых).
3. Close-on-failure: ресурсы волн (исполнители, соединения) освобождаются при ошибке (ResourceRelease-паттерн).
4. Документировать известные гэпы в KNOWN_LIMITATIONS §13 (обновить) — что гарантировано, что нет.

**Файловые изменения.**
- `diesel/Database.java` (executeBatch-семейство), `docs/concurrency/batch-audit.md`, `KNOWN_LIMITATIONS.md` §13, тесты `ExecuteBatchAuditTest`.

**Критерии готовности.**
- [ ] Аудит-документ с вердиктом по каждому пункту матрицы (подтверждено кодом/тестом или gap → фикс/issue).
- [ ] Property-based тест 100 рандомизированных батчей green 3 прогона подряд.
- [ ] `make test` green.

---

### 17. Per-table storage через SQL

**ID:** P5-017
**Категория:** F. Storage / DDL
**Приоритет:** HIGH
**Спринт:** 3
**Зависимости:** — (базовый для P5-029 Arrow-конверсии)
**Источники:** Список пользователя; прототип — `Roadmap_Parquet_Stage1.md` Вариант 3 (`WITH (storage_format='PARQUET')`).

**Проблема.** Storage type выбирается глобально (`storage.type` в config); нельзя смешивать форматы таблиц в одной БД и менять формат таблицы через SQL без ручной пересборки.

**Задачи.**
1. `CREATE TABLE ... WITH (STORAGE_FORMAT = 'csv'|'tsv'|'jsonl'|'avro'|'arrow'|'in_memory')` — таблица получает переопределение формата (глобальный дефолт — fallback); парсер: quote-aware option-splitter по образцу COPY-options (#156).
2. `ALTER TABLE t SET STORAGE_FORMAT '<fmt>'` — онлайн-конверсия: по образцу ALTER COPY (#38) — shadow-файл в новом формате, барьер на запись, атомарный swap, откат через cancelAlter; прогресс через `ALTER STATUS`.
3. Каталог/расширения: формат таблицы хранится в `.table`-метаданных (v12-сериализация — согласовать с P5-007: единый блок расширений v12, чтобы не плодить версии); `SHOW TABLES`/`SHOW CREATE TABLE` показывают формат.
4. `@StorageType`-гейтинг тестов не меняется (тест-классы по-прежнему гейтятся глобальным типом); добавить `@StorageTypeAny`-помощник для кросс-формата тестов конверсии.
5. Тесты: mixed-БД (csv-таблица + jsonl-таблица + avro-таблица) — DML/SELECT/JOIN/restart; конверсия 10k строк csv→jsonl→arrow→csv без потерь; ALTER во время конверсии; cancelAlter откатывает.

**Файловые изменения.**
- `diesel/QueryParser.java` (WITH/SET STORAGE_FORMAT), `diesel/Table.java` (формат в метаданных + load/save выбор), `diesel/Database.java` (executeAlterStorageFormat), `StorageTypeCondition`/тест-хелперы, тесты `PerTableStorageTest`.

**Критерии готовности.**
- [ ] Три таблицы в трёх форматах в одной БД работают end-to-end и переживают restart.
- [ ] ALTER SET STORAGE_FORMAT конвертирует 10k строк без потерь, cancel откатывает.
- [ ] `make test` green; Arrow-конверсия закрыта в P5-029 (после P5-020..028).

---

### 18. Replication failover wiring

**ID:** P5-018
**Категория:** H. Replication / HA
**Приоритет:** HIGH
**Спринт:** 3
**Зависимости:** — (параллельно Sprint 2)
**Источники:** Аудит 2026-12-20: `FailoverManager` и `RaftNode` не инстанцируются нигде вне `diesel/replication/raft`; `RaftLog.java:285` placeholder; `FailoverManager.java:175-182` («promotion would normally be handled by RaftNode»); `config.properties:517` (`replication.role = off`).

**Проблема.** Streaming-репликация работает, но автоматический failover — мёртвый код: промоция только ручная, консенсус-компоненты не подключены. DR-история «primary умер → БД продолжает работу» отсутствует.

**Задачи.**
1. Решение по архитектуре (задокументировать в `docs/replication/failover.md`): **минимальный путь** — wiring FailoverManager без RaftNode: health-check standby→primary (TCP/heartbeat), тайм-аут, управляемая промоция (условия кворума через список known-standbys, split-brain guard: промоция только при недостижимости primary И положительном ответе >половины known-standbys или при явном `replication.failover.mode = manual|automatic`).
2. Ручная промоция по CLI/API: `PROMOTE STANDBY` (SQL) + `/api/replication/promote` (admin) — с записью события в аудит.
3. RaftNode/RaftLog: либо довести до рабочего состояния (placeholder RaftLog → реальная персистентность log-записей с CRC), либо исключить мёртвый код из сборки (не тащить нереализованный consensus как «фичу»).
4. Тесты: 3-узловой лок-кластер в тесте (in-memory dataDir per node); kill primary (поток), standby промоутится (automatic при кворуме), клиенты переподключаются к новому primary; split-brain-сценарий: сетевой разделитель, промоция не происходит при недостижении кворума.

**Файловые изменения.**
- `diesel/DatabaseServer.java` (wiring), `diesel/replication/FailoverManager.java`, `diesel/replication/raft/*` (wiring или удаление), `diesel/replication/WalSender.java:145` (placeholder standby-name → real), `config.properties` (ключи failover), docs, тесты `FailoverClusterTest`.

**Критерии готовности.**
- [ ] В репозитории нет мёртвого consensus-кода (либо рабочий, либо удалён; решение задокументировано).
- [ ] E2E: kill primary → automatic promotion при кворуме; ручная промоция работает по SQL и API.
- [ ] Split-brain guard тест green (промоция без кворума невозможна).

---

### 19. Секреты + SHOW-индексы + честный O_DIRECT

**ID:** P5-019
**Категория:** B. Security + I. UX/ops (сборный hardening)
**Приоритет:** MEDIUM
**Спринт:** 3
**Зависимости:** — ; P5-014 (redaction) усиливает, не обязателен
**Источники:** Аудит 2026-12-20: `config.properties:706` (`tls.keystore.password = changeit` plaintext), `AdminUiSupport.java:317` (CREATE USER пароль plaintext в SQL), `diesel/Database.java:1110,1235` (индексы не видны в SHOW/DESCRIBE), `diesel/storage/page/O_DIRECT_IO.java:83` (O_DIRECT «not implemented», тихий фолбэк).

**Проблема.** Секреты хранятся в plaintext-конфиге и летят открытым SQL; интроспекция не показывает индексы (UX-гэп против pgAdmin/psql-ожиданий); O_DIRECT молча не работает (обман в документации).

**Задачи.**
1. Секреты: `password.provider = config|env|file` (env: `DIESEL_TLS_KEYSTORE_PASSWORD`, file: отдельный файл с правами 0600, поддержать `${ENV_VAR}`-интерполяцию в config.properties); в Admin UI CREATE USER пароль передавать через параметризованный канал (не в SQL-строке) — channel-binding через `AdminUiSupport` (прямой `UserStore.createUser` с массивом байт) или TLS-only предупреждение.
2. SHOW-индексы: `SHOW CREATE TABLE` — индексы в DDL; `DESCRIBE TABLE` — колонка «Indexes»; `SHOW INDEX FROM t` — PG/MySQL-совместимый вывод (name, columns, unique, type); убрать `// TODO` в `Database.java:1110,1235`.
3. O_DIRECT: честное поведение — `storage.direct.io = auto|on|off`; при `on` и неподдерживаемой ОС/ФС — fail-fast с внятной ошибкой (не тихий фолбэк); при `auto` — фолбэк + WARN с причиной.
4. Тесты: env-провайдер подхватывает секрет (интеграционный тест с мок-переменной); SHOW INDEX вывод соответствует созданным индексам; `storage.direct.io=on` на unsupported-платформе падает с понятной ошибкой.

**Файловые изменения.**
- `ConfigLoader.java`, `diesel/DatabaseServer.java` (TLS bootstrap), `diesel/UserStore.java`/`AdminUiSupport.java`, `diesel/Database.java` (SHOW/DESCRIBE), `diesel/storage/page/O_DIRECT_IO.java`, `config.properties`, тесты.

**Критерии готовности.**
- [ ] Секрет TLS-кеистора можно задать без config.properties (env/file); plaintext-вариант остаётся для dev и помечен как небезопасный.
- [ ] SHOW INDEX/DESCRIBE показывают индексы; TODO удалены.
- [ ] O_DIRECT: ни одного тихого фолбэка (behavior matrix задокументирована в `config.properties`).

---

## Этап 2 — Apache Arrow storage (Sprint 4–5, HIGH; серия из 10 промптов по образцу внедрения AVRO/JSONL)

> Конвенции серии: новый `storage.type = arrow`; расширение `.arrow` (IPC file format, `data/arrow/<NAME>.arrow` + sidecar-файлы по образцу AVRO); гейт тестов через `@StorageType("arrow")`/`StorageTypeCondition`; профиль `make test-storage-arrow`; каждый промпт серии не ломает другие форматы (все существующие storage-тесты green).

### 20. Arrow storage: фундамент (зависимость + skeleton + gating)

**ID:** P5-020
**Категория:** J. Arrow storage
**Приоритет:** HIGH
**Спринт:** 4
**Зависимости:** — (базовый серии)
**Источники:** Список пользователя «Arrow — новое хранилище»; образец внедрения: AVRO (Prompt 95+, `diesel/storage/avro/`), JSONL (`diesel/storage/jsonl/`).

**Проблема.** Пятый формат хранения (колоночный Apache Arrow) отсутствует; векторизованный исполнитель (`diesel/executor/vectorized`) не имеет native-колоночного storage-партнёра и платит конверсию RowBatch↔rows.

**Задачи.**
1. Зависимости Maven (test/main scope — по решению; искл. из production-jar, если heavy): `org.apache.arrow:arrow-vector`, `arrow-memory-netty` (или `-unsafe`), версии — актуальная стабильная; memory-модуль включён через `ArrowAllocator` (bounded allocator, лимит памяти через конфиг).
2. Skeleton по образцу AVRO: `diesel/storage/arrow/{ArrowRowStorage, ArrowSchemaManager, ArrowQueryExecutor}.java`; `storage.type = arrow` принимается в `ConfigLoader`/`StorageTypeCondition`; файлы `data/arrow/<NAME>.arrow` + `data/arrow/<NAME>.schema.json` (метаданные каталога-формат по образцу AVRO-сайдкаров).
3. Gating: `@StorageType("arrow")` на новых тест-классах; `StorageTypeCondition` принимает "arrow"; `diesel.storage.type=arrow` в maven-профиле.
4. Минимальный lifecycle: create table (arrow) → insert 10 строк → restart → select — на in-memory ArrowRecordBatch (заглушка persist в P5-022; здесь — путь кода + registry).
5. Тесты: `ArrowStorageSmokeTest` (@StorageType("arrow")) — lifecycle выше; негатив: неизвестный `storage.type` → внятная ошибка.

**Файловые изменения.**
- `pom.xml`, `diesel/storage/arrow/*` (новые), `ConfigLoader.java`, `diesel/StorageType.java`/`StorageTypeCondition.java`, `diesel/Table.java` (routing), тесты `ArrowStorageSmokeTest`.

**Критерии готовности.**
- [ ] `-Ddiesel.storage.type=arrow` поднимает движок; smoke-тест 10 строк round-trip.
- [ ] Другие 4 формата не затронуты (`make test` fast green).
- [ ] Arrow-аллокатор ограничен (лимит в конфиге), нет прямых `new NettyAllocator`-расхождений.

---

### 21. Arrow: маппинг SQL-типов → Arrow Schema

**ID:** P5-021
**Категория:** J. Arrow storage
**Приоритет:** HIGH
**Спринт:** 4
**Зависимости:** Часть 2 от P5-020
**Источники:** Образец: `AvroSchemaTest`, AVRO-маппинг типов.

**Проблема.** Без формальной схемы-маппинга каждый следующий промпт серии изобретает свои конверсии; типы NULL-способности, словари (dictionary encoding) и вложенные типы надо зафиксировать сразу.

**Задачи.**
1. Матрица маппинга SQL→Arrow Field: VARCHAR→Utf8, BOOLEAN→Bit, INT/SMALLINT→Int(32/16), BIGINT→Int(64), FLOAT/DOUBLE→FloatingPoint, DECIMAL→Decimal, DATE/TIMESTAMP→Date/Timestamp(ms, UTC), UUID→FixedSizeBinary(16) (или Utf8 — задокументировать выбор), JSONB→Utf8 (текст; dictionary — P5-025), NULL-способность = NOT NULL-флаг столбца.
2. Не-маппируемые типы: внятная ошибка на CREATE TABLE с arrow-форматом (перечень в `docs/storage/arrow-types.md`); вектора nullable-столбцов — Arrow validity bitmap (не null-placeholder).
3. Схема-файл: `.schema.json` sidecar — источник истины при загрузке (по образцу AVRO); рассинхрон arrow-schema vs SQL-каталога → ошибка загрузки с описанием.
4. Dictionary encoding: `ArrowSchemaManager` умеет dictionary-поле для низкардинальных VARCHAR (порог `arrow.dictionary.threshold`), пока только на запись (использование на чтение — P5-025).
5. Тесты: все SQL-типы × insert/select round-trip; NOT NULL и NULL битмапы; dictionary-порог; рестарт по sidecar-схеме.

**Файловые изменения.**
- `diesel/storage/arrow/ArrowSchemaManager.java` (реализация), `docs/storage/arrow-types.md`, тесты `ArrowSchemaMappingTest`.

**Критерии готовности.**
- [ ] Round-trip всех маппируемых типов green (матрица-тест).
- [ ] Non-маппируемый тип → ошибка CREATE, не молчаливое искажение.
- [ ] Dictionary-кодирование включается по порогу (тест на синтетике).

---

### 22. Arrow: полная запись/загрузка IPC-файла (atomic write)

**ID:** P5-022
**Категория:** J. Arrow storage
**Приоритет:** HIGH
**Спринт:** 4
**Зависимости:** Часть 3 от P5-020/021
**Источники:** Образец: `AtomicFileWriteTest` (delimited), AVRO-путь записи.

**Проблема.** Persist-путь: без whole-file записи через `AtomicFileWriter`-паттерн crash во время записи оставит невалидный `.arrow`-файл.

**Задачи.**
1. Write: таблица → ArrowRecordBatch(es) → IPC `FileWriter` (magic `ARROW1`, footer) → временный файл → atomic rename (по образцу существующего atomic-писателя); coalesced-persist (flusher `diesel-persist-flusher`) поддерживает arrow-таблицы.
2. Load: IPC `FileReader` (валидация magic/footer/схемы vs sidecar) → rows в `Table.rows` (in-memory модель неизменна на этом этапе; колонно-ориентированное чтение — P5-025).
3. Crash-consistency: kill-симуляция в середине записи → старый файл валиден (rename-атомарность); повреждённый footer → внятная ошибка загрузки.
4. Массовые тесты: 100k строк write/load — время в бенчмарк-лог (не гейт), память bounded.
5. Тесты: `ArrowAtomicWriteTest`, `ArrowCrashRecoveryTest`, интеграция с persist-flusher (burst INSERT → один rewrite).

**Файловые изменения.**
- `diesel/storage/arrow/ArrowRowStorage.java` (write/load), интеграция в `Table.saveToFileDebounced`-путь, тесты.

**Критерии готовности.**
- [ ] Crash в середине записи не ломает загрузку (регресс-тест).
- [ ] 100k строк load < разумного бюджета (зафиксировать в docs, не в гейтах).
- [ ] `make test` green.

---

### 23. Arrow: дельта-записи (ArrowDeltaManager)

**ID:** P5-023
**Категория:** J. Arrow storage
**Приоритет:** HIGH
**Спринт:** 4
**Зависимости:** Часть 4 от P5-022
**Источники:** Образец: `JsonlDeltaManager` (+ o2_prompts JSONL-5..7: identity map, O(1) delete, two-pointer compaction).

**Проблема.** Whole-file rewrite на каждую мутацию — O(N) на INSERT; нужен delta-путь (по образцу JSONL), иначе arrow-формат неприменим к OLTP-паттерну.

**Задачи.**
1. `ArrowDeltaManager`: append-журнал мутаций (`data/arrow/<NAME>.arrowdelta`) с записями INSERT(rowId,row)/UPDATE/DELETE(rowId), CRC на запись; IdentityHashMap-строка→базовый rowId (JSONL-5 образец) для O(1) удаления.
2. Apply при load: базовый `.arrow` + replay delta (последовательность вставок по rowId, tombstone на delete); compaction-политика: при `deltaCount > N` или `deltaSize > M` — merge в новый `.arrow` (two-pointer compaction, JSONL-7 образец), фоновый job по образцу compact().
3. Взаимодействие: transactional rollback — delta-записи отката (undo-marker по образцу BulkLoader), restart по всем кейсам (коммит/роллбек/неполная запись delta — tail CRC отбрасывает).
4. Тесты: 10k INSERT → один файл-rewrite максимум (счётчик compaction); DELETE O(1) (регресс по JSONL-6 образцу); crash в delta-записи; compaction идемпотентен.

**Файловые изменения.**
- `diesel/storage/arrow/ArrowDeltaManager.java` (новый), `ArrowRowStorage.java` (routing write path), тесты `ArrowDeltaTest`.

**Критерии готовности.**
- [ ] INSERT-паттерн не переписывает базовый файл каждую мутацию (доказано счётчиком).
- [ ] Crash в delta → корректный load (tail-cut).
- [ ] `make test` + storage-arrow профиль green.

---

### 24. Arrow: ArrowIndexManager (inverse map + posting lists)

**ID:** P5-024
**Категория:** J. Arrow storage
**Приоритет:** HIGH
**Спринт:** 4
**Зависимости:** Часть 5 от P5-023
**Источники:** Образец: `JsonlIndexManager` (o2_prompts JSONL-2..4: inverse position→rowId, LinkedHashSet posting lists, bulk-mode).

**Проблема.** Без индекс-менеджера arrow-таблицы не поддерживают CREATE INDEX/JOIN-по-индексу наравне с другими форматами (фича-паритет обязательный критерий нового хранилища).

**Задачи.**
1. `ArrowIndexManager`: переиспользовать JSONL-подход — inverse `rowId→position` map (O(log n) update вместо O(n) shift), `LinkedHashSet<Long>` posting lists (O(1) remove), `beginBulkUpdate()/endBulkUpdate()` для BULK/COPY (отложенная переиндексация).
2. Персистентность индексов: sidecar-файлы по образцу существующих (`<NAME>.idx`), восстановление при load; unique-индексы — enforcement через тот же путь, что и у JSONL.
3. Тесты: паритет-тест «CREATE INDEX на arrow-таблице» — SELECT по индексу = результат по scan (multiset); 10k INSERT с индексом — время O(n log n) (микробенчмарк-критерий, не гейт); DELETE O(1)-регресс; unique violation; restart.

**Файловые изменения.**
- `diesel/storage/arrow/ArrowIndexManager.java` (новый; можно извлечь общий base с JsonlIndexManager), `Table.java` (routing), тесты `ArrowIndexTest`.

**Критерии готовности.**
- [ ] CREATE INDEX/SELECT/UNIQUE на arrow = тот же контракт, что у csv/jsonl (паритет-тесты green).
- [ ] Нет O(n) shift-путей (code-review + регресс-тесты из o2_prompts JSONL-2..4).
- [ ] `make test-storage-arrow` green.

---

### 25. Arrow: pushdown + проекция + интероп vectorized

**ID:** P5-025
**Категория:** J. Arrow storage
**Приоритет:** HIGH
**Спринт:** 5
**Зависимости:** Часть 6 от P5-020..024
**Источники:** Образец: Avro-предикатный pushdown (`AvroQueryExecutor`), `diesel/executor/vectorized` (RowBatch, P5-подобный VectorizedScan из prompt4 #126–128); KNOWN_LIMITATIONS §10/§20 (проекция/CI-колонки).

**Проблема.** Главный смысл колоночного формата — не читать/конвертировать лишнее: без projection pushdown и предикатного pushdown arrow-таблицы всегда платят полную материализацию rows и не используют векторизованный исполнитель.

**Задачи.**
1. Projection pushdown: `JsonlRowReader.setProjection`-образец — читаются только запрошенные Arrow-вектора (columnIndexToSlots-паттерн из JSONL-10); `SELECT 3 из 42` — не материализует остальные.
2. Predicate pushdown: WHERE-предикаты, приводимые к Arrow-вычислениям (равенства, диапазоны, IN, NULL-check) — фильтрация на ArrowVector без конверсии в rows (CI-колонки: bypass pushdown по образцу Avro §20 — тест).
3. Интероп с vectorized: `RowBatchAdapter`-эквивалент — выдача Arrow-батчей прямо в `VectorizedScan`/`VectorizedFilter`/`VectorizedAggregate` (zero-copy где возможно; словари — материализация при первом использовании, кэш батча).
4. Метрики/EXPLAIN: `EXPLAIN VERBOSE` показывает «Arrow scan: projected=3/42, pushdown=eq(2)»; счётчики прочитанных векторов — в MetricsRegistry (опционально).
5. Тесты: проекция ≥2× на wide-rows (образец §10 критерия); предикатный pushdown = parity со scan-фильтрацией на 10k строк (multiset); CI-колонка bypass (тест §20-образца); vectorized-интеграция — тот же результат, что и row-путь.

**Файловые изменения.**
- `diesel/storage/arrow/ArrowQueryExecutor.java`, `diesel/executor/vectorized/*` (адаптер), `SelectQuery.java` (маршрутизация), тесты `ArrowPushdownTest`.

**Критерии готовности.**
- [ ] Проекция wide-row ≥2× (регресс-тест по образцу §10).
- [ ] Pushdown-parity green (10k строк × набор предикатов).
- [ ] Vectorized-путь на arrow даёт идентичные результаты (регресс-тест).

---

### 26. Arrow: компрессия (zstd/lz4/snappy) + замеры

**ID:** P5-026
**Категория:** J. Arrow storage
**Приоритет:** HIGH
**Спринт:** 5
**Зависимости:** Часть 7 от P5-022..025
**Источники:** Образец: JSONL-компрессия (`jsonl.compression.codec`, KNOWN_LIMITATIONS §10); существующие кодеки zstd/lz4/snappy в проекте.

**Проблема.** Без компрессии arrow-файл ≈ сырой; без замеров нельзя обосновать выбор формата (а промпт-критерии новых хранилищ исторически включают ratio/скорость).

**Задачи.**
1. Компрессия Arrow IPC body (compression по контейнерам IPC): `arrow.compression.codec = none|zstd|lz4|snappy` (default zstd), `arrow.compression.level` (zstd 1–22, default 3); совместимость чтения старых no-компрессия файлов (autodetect по metadata IPC).
2. Замеры (обязательные, образец §10): файл-размер/сжатие, save/load на 500×2 строках и 5000 строках; результат — таблица в `KNOWN_LIMITATIONS.md` §10b (или новый §28 «Arrow storage measurements»).
3. Дельта-файлы (P5-023) компрессируются тем же кодеком (frame-friendly append: если codec ≠ none — delta-файл тоже целиком rewrite при compaction, append только для none; политика = политика JSONL).
4. Тесты: round-trip каждого кодека; autodetect legacy-файла; замер-тест (не жёсткий гейт: ratio ≥2× на синтетике повторяющихся строк — гейт, скорость — отчёт).

**Файловые изменения.**
- `diesel/storage/arrow/ArrowCompressionManager.java`, `ConfigLoader.java` (ключи), `KNOWN_LIMITATIONS.md`, тесты `ArrowCompressionTest`.

**Критерии готовности.**
- [ ] Матрица кодеков (none/zstd/lz4/snappy) round-trip green.
- [ ] Ratio ≥2× на повторяющихся данных (zstd); таблица замеров опубликована.
- [ ] Обратное чтение no-compression файла — autodetect тест green.

---

### 27. Arrow: ArrowBulkReader для BULK INSERT / COPY

**ID:** P5-027
**Категория:** J. Arrow storage
**Приоритет:** HIGH
**Спринт:** 5
**Зависимости:** Часть 8 от P5-020..026; интерфейсно зависит от P5-017
**Источники:** Образец: `diesel/bulk/{BulkFileReader, CsvBulkReader, JsonlBulkReader, AvroBulkReader}` (#155/#156); `@StorageType`-гейтинг.

**Проблема.** BULK INSERT FROM и COPY FROM поддерживают csv/tsv/jsonl/avro; без arrow-ридера массовая загрузка в arrow-таблицу невозможна, а она — главный сценарий колоночного формата.

**Задачи.**
1. `ArrowBulkReader` (реализация `BulkFileReader`): потоковое чтение IPC-файла (batch-by-batch, без полной материализации), инференс формата по расширению `.arrow` (+ `.arrow.zst` — компрессированный, через существующий кодек-путь).
2. Схема-сверка: file-schema vs table-schema (имена/типы — ошибка с диф-флёном; порядок колонок при совпадении имён — переупорядочивание по образцу CSV-ридера).
3. COPY TO в arrow-формат (`COPY t TO 'f.arrow'`) — writer-сторона через IPC-писателя; `WITH (FORMAT arrow)` — если целевой формат не совпадает с расширением, приоритет WITH.
4. Batch-интеграция: реальный путь через `BulkLoadContext`/`BulkBatchCommitter` (#157) — работает ON ERROR = stop/continue, DISABLE INDEXES, прогресс.
5. Тесты: BULK INSERT FROM '.arrow' (10k строк) = parity с csv-загрузкой; COPY TO → COPY FROM round-trip; ON ERROR continue (битые строки); schema mismatch ошибки.

**Файловые изменения.**
- `diesel/storage/arrow/ArrowBulkReader.java`, `diesel/bulk/*` (регистрация формата), `QueryParser`/`CopyOptions` (FORMAT arrow), тесты `ArrowBulkTest`.

**Критерии готовности.**
- [ ] BULK/COPY round-trip arrow↔arrow и csv↔arrow green (parity).
- [ ] ON ERROR/батчинг/индексы-отложенно работают (интеграционные тесты #157-образца).
- [ ] `make test-storage-arrow` green.

---

### 28. Arrow: StatisticsCollector + интеграция CBO

**ID:** P5-028
**Категория:** J. Arrow storage
**Приоритет:** HIGH
**Спринт:** 5
**Зависимости:** Часть 9 от P5-020..027
**Источники:** Образец: `AvroStatistics` (o2 Avro-3), `StatisticsCollector` (#66), CostEstimator (#67).

**Проблема.** CBO строит планы по статистике; без arrow-статистики (row counts, distinct, min/max, NDV словарей) планировщик недооценивает arrow-таблицы и не выбирает pushdown/индекс-пути.

**Задачи.**
1. `ArrowStatistics`: сбор по батчам при load/compaction (min/max/sum/distinct-оценка через dictionary cardinality, null-count по validity bitmap) — O(N) проход по векторам без rows-материализации; хранение в sidecar `<NAME>.stats.json` (обновление на compaction/flush, по образцу AVRO).
2. Интеграция: `StatisticsCollector` берёт arrow-статистику как источник (интерфейс — расширить, если статистика по форматам разно-образна); CostEstimator получает реальные rowCounts/NDV для arrow-таблиц; выбор «scan vs index» на arrow — тест планов.
3. EXPLAIN: стрелковые метаданные в EXPLAIN VERBOSE (rows, NDV, compressed size).
4. Тесты: после ANALYZE arrow-таблицы план меняется корректно (index-выбор при селективности <10%); NDV по dictionary = фактическая кардинальность; рестарт — статистика загружается.

**Файловые изменения.**
- `diesel/storage/arrow/ArrowStatistics.java`, `diesel/StatisticsCollector.java`/`CostEstimator.java` (интеграция), тесты `ArrowStatisticsTest`.

**Критерии готовности.**
- [ ] ANALYZE на arrow-таблице даёт NDV/min/max/nulls, совпадающие с фактическими (тест).
- [ ] План-выбор (scan vs index) на arrow определяется селективностью (тест планов).
- [ ] `make test` green.

---

### 29. Arrow: storage-профили + кросс-формат конверсия

**ID:** P5-029
**Категория:** J. Arrow storage
**Приоритет:** HIGH
**Спринт:** 5
**Зависимости:** Часть 10 от P5-020..028 + P5-017
**Источники:** TESTS-16/19 конвенции (`make all-tests-all-storages`, `assert-tests-ran.sh` со storage-типом), P5-017 (per-table storage).

**Проблема.** Новый формат без вписывания в тест-инфраструктуру невидим для гейтов: `all-tests-all-storages` не прогонит arrow-классы, а per-table-конверсия не проверена кросс-форматом.

**Задачи.**
1. Профили: maven-профиль `storage-arrow` (`diesel.storage.type=arrow`), `make test-storage-arrow` (Makefile + make.ps1), добавление `arrow` в `all-tests-all-storages` (5-я итерация) и в `check-flaky-jsonl-compat.sh`-аналог (flaky-exclude аудит); `assert-tests-ran.sh` принимает "arrow" как ожидаемый тип.
2. Кросс-форматы: тесты `@StorageType({"arrow","csv","jsonl","avro","tsv"})` — конверсия через `ALTER TABLE SET STORAGE_FORMAT` (P5-017): csv→arrow→jsonl round-trip без потерь; mixed-БД DML/JOIN/restart.
3. CI: ядро-гейт (fast/core) остаётся без arrow-специфики; perf-задача в `analytics/perf_history.csv` — строка загрузки 1M строк arrow vs csv vs jsonl (образец §11) — opt-in, не гейт.
4. Документация: `docs/storage/arrow.md` (формат, ключи конфига, ограничения, замеры §10b), обновление README-матрицы форматов, TIA-маппинг новых файлов.
5. Тесты-акцептанс: полный `make all-tests-all-storages` (5 типов) green — это критерий закрытия серии Arrow.

**Файловые изменения.**
- `Makefile`, `scripts/make.ps1`, `scripts/assert-tests-ran.sh`, `pom.xml` (профили), `scripts/check-flaky-jsonl-compat.sh` (переименовать/обобщить), `scripts/tia-mapping.txt`, `docs/storage/arrow.md`, `README.md`, `KNOWN_LIMITATIONS.md` §28, тесты-кросс-форматы.

**Критерии готовности.**
- [ ] `make all-tests-all-storages` включает arrow (5 итераций, каждая проверяет storage-отчёты).
- [ ] Конверсия csv↔arrow↔jsonl без потерь (round-trip-тесты green).
- [ ] Документация опубликована; TIA-дрейф-чекер exit 0.

---

## Этап 3 — Дистрибуция и упаковка (Sprint 6, HIGH/MEDIUM)

### 30. Maven Central: публикация артефактов

**ID:** P5-030
**Категория:** K. Distribution
**Приоритет:** HIGH
**Спринт:** 6
**Зависимости:** — (базовый этапа 3)
**Источники:** Список пользователя «Maven Central, инсталлятор одним файлом».

**Проблема.** Артефакт не публикуется в Maven Central — embedded-потребители не могут подключить DieselDB как зависимость (`<groupId>com.dieseldb</groupId>`).

**Задачи.**
1. pom-полировка для Central-требований: `<name>/<description>/<url>/<licenses>/<developers>/<scm>`; javadoc-jar и sources-jar (maven-javadoc-plugin/sources-plugin) — в профиль `release`; GPG-подписание (maven-gpg-plugin, ключ из CI-secrets).
2. Публикация: Sonatype OSSRH (`distributionManagement` + staging), GitHub Action `release-maven.yml` — снапшоты из main, релизы по тегу `v*` (авто-инкремент версии из существующего release-процесса).
3. Правила размещения: основной артефакт `dieseldb-core` (движок, embedded) — без сетевых тяжёлых зависимостей по возможности; опциональные классификаторы (`-server`, `-with-deps`).
4. Тесты/проверки: `mvn verify` в release-профиле подписывает и собирает все jars; smoke: consumer-проект (в CI, temp-maven-проект) резолвит артефакт и выполняет embedded SELECT.
5. Не блокировать релиз-цикл: Central-публикация opt-in по тегу.

**Файловые изменения.**
- `pom.xml` (метаданные + профили), `.github/workflows/release-maven.yml`, `docs/distribution.md`, smoke-проект `examples/maven-consumer/`.

**Критерии готовности.**
- [ ] `mvn verify -P release` собирает core+sources+javadoc с подписью (локальная проверка dryRun).
- [ ] CI-публикация по тегу (manual dispatch для первого запуска).
- [ ] Consumer-smoke green (артефакт резолвится и работает).

---

### 31. One-file инсталлятор

**ID:** P5-031
**Категория:** K. Distribution
**Приоритет:** HIGH
**Спринт:** 6
**Зависимости:** Часть 2 от P5-030 (артефакт существует)
**Источники:** Список пользователя «инсталлятор одним файлом».

**Проблема.** Установка сейчас = сборка из исходников или ручной запуск bat/sh; нет «скачал один файл — работает».

**Задачи.**
1. `dieseldb-installer.jar` — fat-jar (shade-профиль: core + server + client + все runtime-зависимости, Main-Class = интерактивный инсталлятор). Запуск: `java -jar dieseldb-installer.jar [--dir /opt/dieseldb]` — распаковывает структуру (bin/, lib/, config.properties, data-dir), пишет старт-скрипты (start-server.bat/.sh, start-client), создаёт `data/`.
2. Взаимодействие: неинтерактивный режим (флаги) + интерактивный (вопросы пути/порта/админ-пароля); генерация сильного админ-пароля по умолчанию, принудительная смена при первом входе (уже существует mustChangePassword — переиспользовать).
3. Апдейтер: `--upgrade` сохраняет data/ + config, заменяет jar/lib (версию сверяет по manifest).
4. Контрольные суммы: SHA-256 в релизе + проверка `--verify-sha`.
5. Тесты: инсталляция в temp-директорию → запуск сервера → клиентский SELECT; upgrade-сценарий (старые данные сохраняются).

**Файловые изменения.**
- `pom.xml` (shade-профиль), `diesel/installer/*` (новый пакет инсталлятора), скрипты-шаблоны, `.github/workflows/release-assets.yml` (прикрепление к релизу), тесты `InstallerTest`.

**Критерии готовности.**
- [ ] Один jar ставит рабочую копию (Windows/Linux) и поднимает сервер (регресс-тест в temp-dir).
- [ ] Upgrade сохраняет data/ и config.
- [ ] SHA-256 проверка работает.

---

### 32. Linux-инсталлятор (deb/rpm + systemd)

**ID:** P5-032
**Категория:** K. Distribution
**Приоритет:** HIGH
**Спринт:** 6
**Зависимости:** Часть 3 от P5-030/031
**Источники:** Список пользователя «Linux инсталлятор».

**Проблема.** Нет пакетов для Linux — админы ставят вручную; нет systemd-юнита (перезапуск/логи/журналирование не стандартны).

**Задачи.**
1. deb + rpm пакеты (jpackage из JDK 21 или ручная сборка структуры в CI): `/opt/dieseldb`, `/etc/dieseldb/config.properties` (conffile — не перезаписывается при апгрейде), `/var/lib/dieseldb` (data), `/var/log/dieseldb`, systemd-юнит `dieseldb.service` (non-root пользователь `diesel`, `Restart=on-failure`, `LimitNOFILE`).
2. Пост-инсталл: создание пользователя, права на data-dir; дефолт config — secure (`security.auth.required=true`, `legacy.port=0`, `tls.enabled=false` с предупреждением в README-разделе).
3. CI: workflow-джоб на ubuntu сборка deb/rpm к релизу (tag-push); smoke-джоб: установка пакета в контейнере, `systemctl start`, health-запрос `/health/ready`.
4. Тесты: интеграционные (в CI-контейнере), локально — проверка структуры пакета + юнит-файла lint (`systemd-analyze verify`).

**Файловые изменения.**
- `packaging/{deb,rpm}/*` (спеки/шаблоны), `packaging/systemd/dieseldb.service`, `.github/workflows/release-packages.yml`, `docs/install-linux.md`.

**Критерии готовности.**
- [ ] deb и rpm собираются в CI и ставятся в чистый контейнер; сервер стартует systemd-ом, health отвечает.
- [ ] Апгрейд пакета не перезаписывает `/etc/dieseldb/config.properties` и `/var/lib/dieseldb`.
- [ ] Юнит проходит `systemd-analyze verify`.

---

### 33. Официальный Docker-образ + Docker Hub

**ID:** P5-033
**Категория:** K. Distribution
**Приоритет:** HIGH
**Спринт:** 6
**Зависимости:** Часть 4 от P5-030
**Источники:** Список пользователя «Docker Hub, официальный Docker-образ»; существующие CI-Docker-заготовки из prompt4 #75 (проверить и добить).

**Проблема.** Официального образа нет — контейнер-развёртывание (и k8s-сценарии P5-056) не базируются на каноническом артефакте.

**Задачи.**
1. `Dockerfile` multi-stage: сборка (Maven+JDK 21) → runtime-слой (JRE 21 / distroless-java или eclipse-temurin-jre-alpine), non-root user, `VOLUME /var/lib/dieseldb`, HEALTHCHECK на `/health/ready` (уже реализован MetricsHttpServer-ом), конфиг через env (`DIESEL_*` интерполяция — переиспользовать P5-019 env-провайдер).
2. Публикация: GitHub Action `docker.yml` — `reider85/dieseldb:<version>`, `:latest`, `:jdk21`/`:jre-alpine` теги, buildx multi-arch (amd64/arm64), push в Docker Hub (secrets) + GHCR.
3. Образ-гигиена: максимальная сжатость слоёв, labels (source/version), SBOM (syft) в артефактах релиза, сканирование CVE (trivy) — red = fail.
4. Smoke: docker run → health → SQL round-trip через порт 3306 (в CI).
5. Docker Compose-пример (`examples/docker-compose.yml` с volume + tls-опциями).

**Файловые изменения.**
- `Dockerfile`, `.dockerignore`, `.github/workflows/docker.yml`, `examples/docker-compose.yml`, `docs/install-docker.md`.

**Критерии готовности.**
- [ ] Образ собирается multi-arch, health-проба зелёная, SQL round-trip в контейнере.
- [ ] Trivy-скан без CRITICAL/HIGH (или документированный baseline).
- [ ] Теги версии+latest опубликованы (первый пуш — manual dispatch).

---

### 34. Gradle: публикация + потребительская проверка

**ID:** P5-034
**Категория:** K. Distribution
**Приоритет:** MEDIUM
**Спринт:** 6
**Зависимости:** Часть 5 от P5-030
**Источники:** Список пользователя «Gradle».

**Проблема.** Gradle-потребители не проверены: Maven Central-артефакт может быть не резолвим или неработоспособен в Gradle-проекте (транзитивные зависимости, репозитории).

**Задачи.**
1. Проверка-программа: `examples/gradle-consumer/` (settings.gradle + build.gradle) — резолвит dieseldb-core из Central (или mavenLocal для CI), выполняет embedded CRUD; CI-джоб против каждого релиза.
2. Публикация Gradle Plugin Portal — не требуется; но: проверить и починить `<dependencies>` в pom (transitive runtime), Gradle strict-resolve должен проходить без `exclude`.
3. Опционально (если полезно): Gradle-плагин `com.dieseldb.build` для embedded-использования в тестах Gradle-проектов — только при явном запросе, в противном случае задокументировать «не делаем» в `docs/distribution.md`.
4. Тесты: consumer-smoke в CI (запуск после публикации).

**Файловые изменения.**
- `examples/gradle-consumer/*`, `.github/workflows/` (джоб), `pom.xml` (зависимости, если найдены дыры), `docs/distribution.md`.

**Критерии готовности.**
- [ ] Gradle-consumer резолвит и запускает embedded CRUD (CI green).
- [ ] Строгий resolve без excludes green.

---

### 35. Spring Boot starter

**ID:** P5-035
**Категория:** K. Distribution + L. Integrations
**Приоритет:** HIGH
**Спринт:** 6
**Зависимости:** Часть 6 от P5-030 (артефакт в Central)
**Источники:** Список пользователя «Spring Boot starter»; существующий `dieseldb-iml`-проектов нет — модуль новый; `good-first-issues.md` #1 описывает ручной вариант — автоматизировать.

**Проблема.** Нет первого класса Spring-интеграции: конфигурация, DataSource-регистрация, health-индикатор делаются руками.

**Задачи.**
1. Модуль `dieseldb-spring-boot-starter` (maven-модуль, Spring Boot 3.x parent-совместимость): autoconfiguration (`@ConditionalOnClass(Database.class)`) — бин `Database` из свойств `dieseldb.data-dir`, `dieseldb.storage.type`, `dieseldb.isolation-level` (spring-конфигурация → ConfigLoader-ключи), lifecycle: старт/стоп приложения = open/close БД.
2. `DieselJdbcConnectionSource`/DataSource-совместимость: существующий JDBC-драйвер движка (если он есть; иначе — обёртка над embedded API) регистрируется как `DataSource` бин.
3. Actuator: `DieselHealthIndicator` (`/actuator/health` — up/down по health-эндпоинту движка), `DieselMetrics` (bind MetricsRegistry к Micrometer: queries.total, latency.p99).
4. Тесты: тестовое Spring Boot приложение (test-scope) — context поднимается, INSERT/SELECT через репозиторий, actuator health UP; properties-binding тесты.

**Файловые изменения.**
- Новый maven-модуль `starter/` (pom + `src/main/java/diesel/spring/*`), `pom.xml` (модуль), `examples/spring-boot-embedded/` (по образцу good-first-issue), тесты `SpringStarterTest`.

**Критерии готовности.**
- [ ] Spring Boot 3.x приложение поднимает DieselDB через starter (autoconfig), CRUD green.
- [ ] Actuator health отражает состояние БД; Micrometer-метрики видны.
- [ ] Starter публикуется рядом с core (тот же release-процесс).

---

### 36. GraalVM native image

**ID:** P5-036
**Категория:** K. Distribution
**Приоритет:** HIGH
**Спринт:** 6
**Зависимости:** Часть 7 от P5-030/031 (fat-jar есть)
**Источники:** Список пользователя «GraalVM native image».

**Проблема.** Native-сборка отсутствует: нет бинарника с мгновенным стартом (важно для CLI/малых инсталляций и serverless-сценариев).

**Задачи.**
1. Профиль `native` (native-maven-plugin): сборка с `-H:ReflectionConfigurationFiles`, resource-конфиг (config.properties, шаблоны), JNI/Seriliazation-аудит — движок активно использует Java Object Serialization (net-протокол v2 binary — заменить критические пути на не-reflection, где native ломается; минимум — embedded-режим native-clean).
2. Ограничения честно: документировать в `docs/native-image.md` — что работает в native (embedded SQL, основной бинарный протокол v2), что нет (legacy 5440 ObjectSerialization — запрещён в native по умолчанию; TDE/KMS-провайдеры с reflection — по факту проверки).
3. CI-джоб (ubuntu, GraalVM JDK 21): native-сборка smoke — embedded CRUD + сетевой клиентский round-trip (v2 протокол) в native-бинарнике; артефакт релиза `dieseldb-native-<os>`.
4. Тесты: тест-кейс в native-junit (nativeTest target) — подмножество core-смоук-тестов; время старта <100ms (замер, не жёсткий гейт).

**Файловые изменения.**
- `pom.xml` (native-профиль), `src/main/resources/META-INF/native-image/*` (конфиги reflection/resources), `.github/workflows/native.yml`, `docs/native-image.md`.

**Критерии готовности.**
- [ ] Native-сборка проходит в CI; smoke CRUD green в native.
- [ ] Ограничения задокументированы (что не работает — честно).
- [ ] Бинарник прикладывается к релизу.

---

## Этап 4 — AI-интеграция (Sprint 7, HIGH/MEDIUM)

### 37. MCP-сервер (Model Context Protocol)

**ID:** P5-037
**Категория:** M. AI / agents
**Приоритет:** HIGH
**Спринт:** 7
**Зависимости:** — (может использовать AdminApi/http-пути или прямое embedded API)
**Источники:** Список пользователя «MCP Сервер»; ACP — отдельно (P5-038).

**Проблема.** Нет MCP-сервера: LLM-клиенты (Claude Desktop, IDE-агенты) не могут подключаться к DieselDB как к источнику данных с tool-интерфейсом.

**Задачи.**
1. Реализация MCP-сервера поверх JSON-RPC 2.0 (spec MCP): транспорт `stdio` (встроенный режим для локальных клиентов) + `streamable HTTP` (порт из конфига `mcp.http.port`, default off). Минимум зависимостей — собственный лёгкий JSON-RPC-обработчик (существующий http-сервер MetricsHttpServer-стайл), без тяжёлых SDK (или SDK — по оценке на PR-этапе).
2. Tools (по образцу psql-минимума): `list_tables`, `describe_table`, `run_query` (SELECT-only по умолчанию, `mcp.allow.writes` — opt-in, требует аутентификации), `explain_query`, `get_schema`, `list_indexes`; результаты — компактный JSON (rows, columns, rowCount, durationMs).
3. Безопасность: token-auth (`mcp.token` из env-провайдера P5-019), per-tool privilege-маппинг на движковые права (SELECT/INSERT… через Authorizer), аудит всех MCP-запросов через AuditLogger; `max.result.rows`-лимит переиспользуется.
4. Ресурсы/промпты MCP: ресурсы `dieseldb://tables/<name>` (schema) — опционально во второй очереди; конфиг `mcp.enabled=false` default.
5. Тесты: JSON-RPC protocol-тесты (initialize/tools-list/tools-call/ошибки), stdio-сессия (spawn-процесс в тесте), HTTP-транспорт, auth-gate (без токена — отказ), write-blocked по умолчанию.

**Файловые изменения.**
- `diesel/mcp/{McpServer, McpToolRegistry, McpJsonRpc, McpHttpTransport, McpStdioTransport}.java`, `config.properties`, `ConfigLoader.java`, тесты `McpServerTest`, `McpStdioTest`.

**Критерии готовности.**
- [ ] initialize/tools/call-round-trip по обоим транспортам green (протокол-тесты).
- [ ] Auth + privilege-маппинг enforced (regression: write без `mcp.allow.writes` невозможен).
- [ ] stdio-сессия живёт и обслуживает несколько вызовов (spawn-тест green).

---

### 38. ACP-сервер (Agent Communication Protocol)

**ID:** P5-038
**Категория:** M. AI / agents
**Приоритет:** MEDIUM
**Спринт:** 7
**Зависимости:** Часть 2 от P5-037 (общая HTTP/JSON-RPC-инфраструктура полезна)
**Источники:** Выбор пользователя: Agent Communication Protocol (IBM/BeeAI) — агенты обмениваются задачами/сообщениями.

**Проблема.** Нет ACP-сервера: DieselDB не может быть транспорт/стореджем для мульти-агентных сценариев (регистр агентов, обмен сообщениями/задачами, истории).

**Задачи.**
1. Сервер ACP (HTTP+JSON, по спецификации протокола на момент PR): эндпойнты `agents/register`, `agents/list`, `message/send`, `task/create`, `task/status`, `task/result`; внутреннее хранение — системные таблицы `diesel_agents`, `diesel_messages`, `diesel_tasks` (персистентность и репликация «бесплатно» из движка).
2. Очередь задач: статусная машина (queued→running→done/failed), claim-семантика `FOR UPDATE SKIP LOCKED` (P5-011!) — один агент забирает задачу; retry-политика (`acp.task.retry`), TTL неактивности.
3. Безопасность: token-auth (как MCP), изоляция по `agent_id` (клиент A не читает сообщения агента B), аудит.
4. Ограничение: streaming/SSE-обновления статуса — вторая очередь (не блокирует промпт).
5. Тесты: E2E двух агентов в тесте (регистрация → задача → claim → результат); SKIP LOCKED claim-эксклюзивность (2 конкурента); персистентность после restart; изоляция сообщений.

**Файловые изменения.**
- `diesel/acp/{AcpServer, AcpAgentRegistry, AcpTaskQueue}.java`, системные таблицы (`ensureSystemTable`), `config.properties`, тесты `AcpServerTest`.

**Критерии готовности.**
- [ ] E2E-сценарий двух агентов green; claim эксклюзивен (SKIP LOCKED).
- [ ] Персистентность задач/сообщений после restart.
- [ ] Auth + изоляция enforced (тесты).

---

## Этап 5 — Драйверы (Sprint 7–8, MEDIUM/HIGH)

> Конвенция: драйверы живут в `drivers/<lang>/` (структура уже существует); каждый — отдельный промпт-PR с smoke-тестом против тестового сервера (in-process `DatabaseServer` на рандомном порту) и README. Минимальный контракт: handshake/auth, CRUD, prepared-запросы, ошибки/коды, reconnect, TLS-опция.

### 39. Драйвер TypeScript

**ID:** P5-039
**Категория:** N. Drivers
**Приоритет:** MEDIUM
**Спринт:** 7
**Зависимости:** —
**Источники:** Список пользователя; существующий Node.js-драйвер (prompt4 #56) — TypeScript-пакет отдельный (типы + npm-публикация), при возможности использует его же протокол.

**Задачи.**
1. `drivers/typescript/`: TS-пакет (`npm`-распространение) — клиент основного порта (v2-протокол) с полными типами (`QueryResult<T>`, `Row`), `connect({host, port, user, password, tls})`, prepared statements, пул соединений (опционально — pool из existing Node.js-драйвера).
2. TypeScript-первый: строгие типы, `strict: true`, диф-дружественные ошибки (`DieselError` с кодом), async API на Promise.
3. Тесты: vitest/jest против in-process сервера — CRUD, prepared, большие результаты (streaming-подход), TLS-соединение.
4. Публикация: npm-пакет `dieseldb` (CI по тегу), badge в README.

**Файловые изменения.**
- `drivers/typescript/*` (package.json, tsconfig, src/, тесты), `.github/workflows/drivers-typescript.yml`, README-матрица драйверов.

**Критерии готовности.**
- [ ] Smoke-CRUD + prepared + TLS против реального сервера green.
- [ ] npm-публикация по тегу; types strict без `any` в публичном API.

---

### 40. Драйвер C#

**ID:** P5-040
**Категория:** N. Drivers
**Приоритет:** MEDIUM
**Спринт:** 8
**Зависимости:** —
**Источники:** Список пользователя.

**Задачи.**
1. `drivers/csharp/`: .NET-проект (net8.0), клиент v2-протокола, `DieselConnection` в стиле ADO.NET (`IDbConnection`/`DbConnection`), async API, `DieselParameter`, TLS (SslStream).
2. Тесты: xUnit против in-process сервера — CRUD/prepared/TLS/reconnect.
3. Публикация: NuGet (`dieseldb`) по тегу; CI-джоб ubuntu+windows.

**Файловые изменения.**
- `drivers/csharp/*`, `.github/workflows/drivers-csharp.yml`, README-матрица.

**Критерии готовности.**
- [ ] ADO.NET-style CRUD + TLS green (xUnit).
- [ ] NuGet-публикация по тегу.

---

### 41. Драйвер C++

**ID:** P5-041
**Категория:** N. Drivers
**Приоритет:** MEDIUM
**Спринт:** 8
**Зависимости:** —
**Источники:** Список пользователя.

**Задачи.**
1. `drivers/cpp/`: C++17 клиент v2-протокола (socket API + OpenSSL-опция), CMake-сборка (`libdiesel-client`), минимальные зависимости (никаких boost-обязательных), header-only-обёртка по желанию.
2. API: `diesel::Connection`, `Query/Prepare/Execute`, исключения с кодами, RAII-жизненный цикл, thread-safety документирован (одна коннекция = один поток или explicit mutex).
3. Тесты: CTest против in-process сервера (запуск Java-сервера из тест-скрипта); CI ubuntu (gcc/clang).

**Файловые изменения.**
- `drivers/cpp/*` (CMakeLists, src, include, tests), `.github/workflows/drivers-cpp.yml`, README-матрица.

**Критерии готовности.**
- [ ] CTest CRUD+prepared green (gcc и clang).
- [ ] CMake install-target работает (findable header+lib).

---

### 42. Драйвер PHP

**ID:** P5-042
**Категория:** N. Drivers
**Приоритет:** MEDIUM
**Спринт:** 8
**Зависимости:** —
**Источники:** Список пользователя.

**Задачи.**
1. `drivers/php/`: composer-пакет, клиент v2-протокола (sockets ext), `DieselConnection`/`DieselStatement` в PDO-стиле (prepared, параметры), TLS через stream_socket_enable_crypto.
2. Тесты: PHPUnit против in-process сервера — CRUD/prepared/TLS.
3. Публикация: packagist по тегу (CI).

**Файловые изменения.**
- `drivers/php/*` (composer.json, src/, tests/), `.github/workflows/drivers-php.yml`, README-матрица.

**Критерии готовности.**
- [ ] PDO-style CRUD + prepared + TLS green (PHPUnit).
- [ ] Packagist-публикация по тегу.

---

### 43. Драйвер Elixir

**ID:** P5-043
**Категория:** N. Drivers
**Приоритет:** MEDIUM
**Спринт:** 8
**Зависимости:** —
**Источники:** Список пользователя.

**Задачи.**
1. `drivers/elixir/`: Hex-пакет `dieseldb` — GenServer-based клиент v2-протокола (:gen_tcp/:ssl), `DieselDB.query(conn, sql, params)`, Poolboy-пул опционально, supervisory restart-семантика.
2. Тесты: ExUnit против in-process сервера — CRUD/prepared/TLS/reconnect (supervisor перезапускает соединение).
3. Публикация: Hex по тегу.

**Файловые изменения.**
- `drivers/elixir/*` (mix.exs, lib/, test/), `.github/workflows/drivers-elixir.yml`, README-матрица.

**Критерии готовности.**
- [ ] ExUnit CRUD + prepared + TLS + reconnect green.
- [ ] Hex-публикация по тегу.

---

### 44. Hibernate dialect

**ID:** P5-044
**Категория:** N. Drivers / L. Integrations
**Приоритет:** HIGH
**Спринт:** 8
**Зависимости:** — (JDBC-драйвер движка должен существовать; если нет — добавить минимальный JDBC-адаптер в рамках промпта)
**Источники:** Список пользователя «Драйвер для Hibernate»; `good-first-issues.md` #2 (Hibernate-интеграция).

**Задачи.**
1. `drivers/hibernate/`: `DieselDialect extends Dialect` (Hibernate 6.x) — регистрация типов (VARCHAR/INT/BIGINT/DECIMAL/DATE/TIMESTAMP/UUID/JSONB-как-String), limit/offset-синтаксис, identity/sequence-стратегии (sequences уже есть — P5/#152), unique/check-DDL-генерация.
2. Минимальный JDBC-драйвер (если отсутствует): JDBC-адаптер над embedded `Database`/сетевым клиентом — `Connection/Statement/PreparedStatement/ResultSet` на минимум спеки, нужной Hibernate (metadata, execute, batch).
3. Тесты: Hibernate-приложение (test-scope) — Entity CRUD, `@GeneratedValue(sequence)`, paging, транзакции; HQL-запросы базовых видов.
4. Публикация: артефакт в Central рядом с core.

**Файловые изменения.**
- `drivers/hibernate/*` (Dialect, jdbc-модуль при необходимости), `pom.xml` (модуль), `examples/hibernate-integration/`, тесты `HibernateDialectTest`.

**Критерии готовности.**
- [ ] Hibernate 6.x CRUD/sequences/paging green против реальной DieselDB.
- [ ] DDL-генерация (`hbm2ddl`) выдаёт валидный SQL движка (парсер принимает).
- [ ] Артефакт публикуется.

---

## Этап 6 — Промышленные бенчмарки (Sprint 9, HIGH/MEDIUM)

> Конвенция: все бенчмарки opt-in (`-Ddiesel.run<X>=true`), результаты — append в `analytics/perf_history.csv` (BenchmarkMetrics из #141), CI-гейт — против регрессий >10% (скрипт `check-perf-regression.sh` образца #141). Никакой бенчмарк не блокирует обычный `make test`.

### 45. TPC-C multi-dataset (масштабная матрица)

**ID:** P5-045
**Категория:** O. Benchmarks
**Приоритет:** HIGH
**Спринт:** 9
**Зависимости:** — (базируется на TpcCWorkload #139–141)
**Источники:** Список пользователя «TPC-C на разных датасетах».

**Проблема.** TPC-C зафиксирован на одной конфигурации (10 warehouses, CI-миниатюра); нет матрицы масштабов/датасетов — тренды производительности по росту данных не видны.

**Задачи.**
1. Матрица прогонов: warehouses {10, 100, 500} × storage {csv, arrow} × threads {1, 4}; каждый сценарий — tpmC, p50/p99 по 5 типам транзакций, abort-rate; запись в BenchmarkMetrics (`scenario`-ключи).
2. Datasets-вариация: детерминированные данные с разной skew (uniform/zipf-подобный item-выбор) — чувствительность планов к данным.
3. Отчёт: markdown-таблица в `analytics/perf_history` + график-снапшот (asciimd-таблица достаточно); регресс-гейт — как в #141 (>10% на том же сценарии = fail только в perf-CI джобе).
4. Тесты: опций-матрица минимальна в CI (10×csv×1 — existing; +1 новый сценарий), полная матрица — opt-in ручной/nightly.

**Файловые изменения.**
- `src/test/java/diesel/benchmarks/tpcc/*` (масштабные параметры), `scripts/check-perf-regression.sh` (сценарий-ключи), docs/benchmarks.

**Критерии готовности.**
- [ ] Матрица прогонов выполняется end-to-end (opt-in), результаты в CSV.
- [ ] Регресс-гейт различает сценарии (ключ, не глобально).

---

### 46. TPC-H multi-dataset (SF-варианты)

**ID:** P5-046
**Категория:** O. Benchmarks
**Приоритет:** HIGH
**Спринт:** 9
**Зависимости:** — (TpcHWorkload #140)
**Источники:** Список пользователя «TPC-H на разных датасетах».

**Проблема.** TPC-H идёт на SF=1 (полный) и SF=1e-6 (CI); нет промежуточных SF и вариаций датасетов — кривая масштабирования не построена.

**Задачи.**
1. SF-варианты: {0.01, 0.1, 1} — генерация стримингом (TpcHDataGenerator.streaming уже есть), замеры 22 запросов per-SF, запись в BenchmarkMetrics.
2. Storage-вариация: SF=0.1 на {csv, jsonl, arrow} — сравнение форматов (publish-отчёт).
3. Верификация: результаты всех SF против Java-oracle (TpcHResultsVerifier) — уже есть; multiset-проверка на каждом SF обязательна.
4. Regress-гейт: тот же механизм (per-SF ключ).
5. Тесты: CI-миниатюра SF=0.01 (быстро), полные SF — opt-in.

**Файловые изменения.**
- `src/test/java/diesel/benchmarks/tpch/*`, docs/benchmarks, perf_history.

**Критерии готовности.**
- [ ] 22/22 verify green на каждом SF.
- [ ] SF-кривая опубликована (таблица per-query per-SF).

---

### 47. YCSB (workloads A–F)

**ID:** P5-047
**Категория:** O. Benchmarks
**Приоритет:** HIGH
**Спринт:** 9
**Зависимости:** —
**Источники:** Список пользователя «YCSB».

**Проблема.** Нет YCSB — стандартного KV/OLTP-микробенчмарка: нельзя сравнить с опубликованными результатами других движков и измерить read-heavy/write-heavy/update-heavy профили.

**Задачи.**
1. Java-реализация YCSB-обёртки (не импортировать Yahoo-проект целиком — реализовать core workloads A–F: A=50/50, B=95/5, C=100/0, D=95/5 recent-insert, E=95/5 scan, F=50/50 read-modify-write): table `usertable`, ключи zipf/uniform (опция), операции по спецификации YCSB.
2. Метрики: throughput, p50/p95/p99 latency по операциям, при радиусе `recordcount/operationcount` параметризованным.
3. Storage-сравнение: workload A/B на {csv, arrow} (publish).
4. Opt-in CI: workload C микро (5k records) — быстрый sanity, полный — nightly.
5. Тесты: workload-корректность (CRUD-счётчики бьются), zipf-распределение тест.

**Файловые изменения.**
- `src/test/java/diesel/benchmarks/ycsb/*`, docs/benchmarks, perf_history.

**Критерии готовности.**
- [ ] Workloads A–F выполняются end-to-end с корректной метрикой.
- [ ] Результаты в perf_history; сравнение csv/arrow опубликовано.

---

### 48. pgbench

**ID:** P5-048
**Категория:** O. Benchmarks
**Приоритет:** MEDIUM
**Спринт:** 9
**Зависимости:** — (libpq-совместимость уже есть — #54–57)
**Источники:** Список пользователя «pgbench».

**Проблема.** Нет pgbench-поддержки: стандартный TPC-B-подобный бенчмарк PostgreSQL не запускается против DieselDB через libpq.

**Задачи.**
1. Совместимость: убедиться, что pgbench-скрипты (built-in: tpcb-like, simple-update, select-only) исполняются — SQL-диалект-гэпы починить в парсере (в первую очередь `\set`-метавариабельные не нужны — pgbench сам их подставляет; проверить выражения `:param`, `\if` — по мере наткновения фиксить в v2-протоколе/libpq-обработчике).
2. Инициализация: `pgbench -i` — создаёт pgbench_accounts/history/branches/tellers (bigserial-тип и foreign keys — поддержку проверить; гэпы → фикс).
3. Замеры: tps, latency avg/p95 по скриптам; запись в perf_history.
4. Тесты: docker-джоб с реальным pgbench-клиентом (как TpcExternalComparisonTest #141 использует контейнеры).

**Файловые изменения.**
- Parser/libpq-фиксы (по найденным гэпам), `src/test/java/diesel/benchmarks/pgbench/*` (скрипт-харнес), docs.

**Критерии готовности.**
- [ ] `pgbench -i` + built-in скрипты работают против DieselDB (docker-CI green).
- [ ] Найденные SQL-гэпы закрыты тестами-регрессами.

---

### 49. sysbench (Lua + PostgreSQL-драйвер)

**ID:** P5-049
**Категория:** O. Benchmarks
**Приоритет:** MEDIUM
**Спринт:** 9
**Зависимости:** — (libpq)
**Источники:** Список пользователя «sysbench (Lua + PostgreSQL driver)».

**Задачи.**
1. Совместимость sysbench PostgreSQL-драйвера: `oltp_*` Lua-скрипты против DieselDB — протокол-гэпы (sysbench использует простые подготовленные запросы) починить; `sbtest`-схема (`sbtest1..N`, id PRIMARY KEY + k индекс).
2. Prepare-режим (`--prepare`): массовая загрузка 100k строк — через драйвер (batches) — скорость зафиксировать.
3. Метрики: tps, p95/p99 latency; запись в perf_history; сравнение с pgbench-результатом (наша справка).
4. Тесты: docker-CI джоб с sysbench (Lua), oltp_read_only + oltp_write_only минимальные сценарии.

**Файловые изменения.**
- Parser/libpq-фиксы, `src/test/java/diesel/benchmarks/sysbench/*`, docs.

**Критерии готовности.**
- [ ] `sysbench oltp_read_only/write_only --db-driver=pgsql` green в CI-контейнере.
- [ ] Подготовка 100k строк работает; гэпы закрыты.

---

### 50. LinkBench

**ID:** P5-050
**Категория:** O. Benchmarks
**Приоритет:** MEDIUM
**Спринт:** 9
**Зависимости:** —
**Источники:** Список пользователя «LinkBench».

**Задачи.**
1. Java-адаптер LinkBench-семантики (Facebook graph workload): таблицы `link` (id1,id2,link_type,visibility,data) + `count`; операции mix (addlink/deletelink/getlink/countlink/getlinkedge) в стандартном соотношении; данные — синтетический граф (power-law степени).
2. Реализация поверх внутреннего API (без зависимости от MySQL-кода Facebook) — в `benchmarks/linkbench`.
3. Метрики: ops/s по типам, latency; запись в perf_history.
4. Тесты: workload-корректность (link-граф инварианты), opt-in прогон.

**Файловые изменения.**
- `src/test/java/diesel/benchmarks/linkbench/*`, docs.

**Критерии готовности.**
- [ ] Стандартный mix выполняется end-to-end, метрики в perf_history.
- [ ] Граф-инварианты (count-согласованность) проверяются тестом.

---

### 51. DBT2

**ID:** P5-051
**Категория:** O. Benchmarks
**Приоритет:** MEDIUM
**Спринт:** 9
**Зависимости:** —
**Источники:** Список пользователя «DBT2».

**Задачи.**
1. DBT2-совместимость (OLTP: warehouses, stock-level/new-order/payment/order-status/delivery): схема и транзакции — реализовать как Java-харнес по образцу TpcCWorkload (не требуя оригинального C-клиента), но с SQL-скриптами DBT2 (совместимые имена таблиц/столбцов).
2. Метрики: NOTPM, latency по транзакциям; perf_history.
3. Тесты: микро-датасет opt-in; nightly полный.

**Файловые изменения.**
- `src/test/java/diesel/benchmarks/dbt2/*`, docs.

**Критерии готовности.**
- [ ] Пять DBT2-транзакций green; NOTPM-метрика в perf_history.
- [ ] Несовместимый SQL-диалект-гэпы закрыты.

---

## Этап 7 — Хаос и корректность (Sprint 10, HIGH)

### 52. Jepsen-обёртка (Clojure-клиент + nemesis)

**ID:** P5-052
**Категория:** P. Correctness / chaos
**Приоритет:** HIGH
**Спринт:** 10
**Зависимости:** — (использует libpq/JDBC; failover P5-018 — для сценариев промоции)
**Источники:** Список пользователя «Jepsen (Clojure-клиент-обёртка для DieselDB)».

**Проблема.** Нет Jepsen-интеграции — стандарт де-факто проверки распределённых гарантий (replication, failover, serialization) не применим.

**Задачи.**
1. `drivers/jepsen/`: Clojure-проект — `diesel.client` (через JDBC к DieselDB), `diesel.nemesis` (partition/kill), проверки по подмножеству: `register` (linearizable при FOR UPDATE), `set` (eventual consistency для реплицированных данных), `counter`.
2. Сценарии (opt-in, docker-compose: 3 узла DieselDB + jepsen-контроллер): partition-heal при active replication; kill-primary + failover (P5-018); clock-skew nemesis (опция).
3. Отчёты: jepsen-стандартные (html/txt) в артефактах CI (nightly-джоб).
4. Реализм: сначала минимальный подмножество (register/set) — не вся батарея; расширение — по мере готовности failover.
5. Тесты: локальный запуск контроллера против in-process нод (не docker — для CI-быстроты), полный docker-сценарий — opt-in/nightly.

**Файловые изменения.**
- `drivers/jepsen/*` (project.clj, src/diesel/*, тесты), `.github/workflows/jepsen-nightly.yml`, docs/chaos.

**Критерии готовности.**
- [ ] register-проверка: linearizable-гарантии для FOR UPDATE-паттерна подтверждены (или найденный гэп задокументирован/починен).
- [ ] Сценарий kill-primary через P5-018 не теряет коммиты (set-проверка).
- [ ] Nightly-джоб существует; результаты — артефакты.

---

### 53. Линейность (Porcupine / Knossos-подход)

**ID:** P5-053
**Категория:** P. Correctness / chaos
**Приоритет:** HIGH
**Спринт:** 10
**Зависимости:** — (независим от P5-052; использует историю операций)
**Источники:** Список пользователя «Linearizability testing (Porcupine / Knossos)».

**Проблема.** Нет формальной проверки линейности: конкурентные истории операций не анализируются алгоритмом (Wing-Gong / Porcupine-модель) — только интуитивные тесты.

**Задачи.**
1. Java-портирование Porcupine-алгоритма (linearizability checker с sliding window — упрощённая версия Wing-Gong): вход — история `{invoke, response, operation, value}` из конкурентных клиентов; проверка регистров (single-key registers) и CAS-семантики.
2. Сбор истории: `LinearizabilityRecorder` в тест-харнесе — реальные конкурентные клиенты пишут операции (get/set/compare-and-swap через SQL UPDATE...WHERE) с лампорт-таймстемпами от движка (commit LSN как порядок!).
3. Сценарии: 4 клиента × 10k операций на одном ключе — checker подтверждает линейность; с 2 узлами (репликация, если она активно читает) — eventual-модель (не linearizable — задокументировать).
4. Тесты: deterministic-история (известно линеаризуема/нет) — checker возвращает вердикт правильно; fuzz-конкурентный тест на реальном движке.
5. Ограничение честно: checker — для регистров; транзакционные семантики — вне scope (документировать).

**Файловые изменения.**
- `src/test/java/diesel/linearizability/*` (checker + recorder + тесты), docs/correctness.

**Критерии готовности.**
- [ ] Checker проходит известные positive/negative fixtures.
- [ ] Fuzz-тест 4×10k операций на реальном движке — linearizable-вердикт (или найденный гэп → issue/фикс).
- [ ] Документация: какая модель гарантируется где (single-node FOR UPDATE = linearizable; standby = eventual).

---

### 54. Chaos Mesh / LitmusChaos сценарии

**ID:** P5-054
**Категория:** P. Correctness / chaos
**Приоритет:** HIGH
**Спринт:** 10
**Зависимости:** Часть 3 от P5-033 (Docker-образ), P5-056 (k8s-манифесты — база для chaos-экспериментов)
**Источники:** Список пользователя «Chaos Mesh / LitmusChaos».

**Проблема.** Нет структурированных chaos-экспериментов: pod-kill, network-partition, disk-pressure сценарии не повторяемы.

**Задачи.**
1. Chaos-эксперименты (yaml для Chaos Mesh; Litmus-вариант — тот же набор в их формате): `pod-kill` (primary), `network-partition` (primary↔standby), `disk-pressure` (data-dir), `cpu-hog` (нагрузка + падение производительности), `io-latency` (WAL-записи).
2. Ожидания per-эксперимент: после pod-kill — failover ≤N сек, 0 потерянных коммитов; после partition — split-brain guard не даёт двойного primary (P5-018); после disk-pressure — понятная ошибка, не повреждение файлов (CRC P5-013 + WAL).
3. Проверка после каждого эксперимента: health-пробы + SQL-смоук + сверка данных (checksum/счётчик).
4. CI: opt-in workflow с kind-кластером (chaos-эксперименты на nightly), артефакт-отчёты.
5. Тесты: локальная проверка манифестов (kind + chaos-mesh install script).

**Файловые изменения.**
- `k8s/chaos/*` (эксперименты), `.github/workflows/chaos-nightly.yml`, docs/chaos.

**Критерии готовности.**
- [ ] Каждый из 5 экспериментов выполняется в kind-кластере и заканчивается зелёной проверкой.
- [ ] 0 потерянных коммитов после pod-kill (сценарий 3 повторных прогона).
- [ ] Эксперименты документированы с ожиданиями.

---

### 55. Long-run soak / aging test

**ID:** P5-055
**Категория:** P. Correctness / chaos
**Приоритет:** HIGH
**Спринт:** 10
**Зависимости:** — (использует метрики P5-015, CRC P5-013)
**Источники:** Список пользователя «Long-run soak / aging test».

**Проблема.** Нет долгих прогонов: утечки памяти, деградация по времени (WAL-рост, tombstone-накопление, фрагментация страниц, дрейф метрик) не выявляются — быстрые тесты не показывают aging.

**Задачи.**
1. Soak-харнес: `-Ddiesel.soak.minutes=N` (default 60, nightly 240): постоянный микс (70% reads/20% writes/10% DDL-alter) на фиксированном профиле; данные на повторно используемом наборе таблиц (aging через tombstones/updates).
2. Сбор метрик: heap (jmx/GC), WAL-сегменты, tombstone/live ratio, page-фрагментация, latency percentiles по минутным окнам — CSV-тайм-серии.
3. Критерии деградации: latency p99 окна не выше 2× от первого окна; heap не растёт трендом (линейная регрессия slope ≈ 0); WAL-рост стабилизируется (checkpoint/rotation работает); compaction снижает фрагментацию (или документированный cap).
4. CI: nightly-джоб с soak 60 мин + slack-алерт на деградацию; полный 240-мин — ручной opt-in.
5. Тесты: soak-детектор (деградация → fail) проверяется на синтетике.

**Файловые изменения.**
- `src/test/java/diesel/soak/SoakTest.java` (@Tag("soak"), opt-in), `scripts/analyze-soak.py|.ps1` (регрессия/тренд), `.github/workflows/soak-nightly.yml`, docs/chaos.

**Критерии готовности.**
- [ ] 60-минутный soak green без трендов деградации (критерии выше).
- [ ] Метрики-таймсерии публикуются как артефакт.
- [ ] Деградация-детектор проверен на заведомо деградирующей синтетике.

---

## Этап 8 — Deployment hardening (Sprint 10, HIGH)

### 56. k8s production-манифесты (StatefulSet/алерты)

**ID:** P5-056
**Категория:** Q. Deployment / ops
**Приоритет:** HIGH
**Спринт:** 10
**Зависимости:** Часть 2 от P5-033 (образ), P5-018 (failover — для HA-манифестов)
**Источники:** Аудит 2026-12-20: `k8s/dieseldb-probes.yaml` — demo-grade (replicas:1, нет PVC/StatefulSet/PrometheusRule/alerts); Prometheus `/metrics` есть (P5-оценка).

**Проблема.** k8s-история — одно-деплой-пример: нет персистентности (PVC), нет HA (StatefulSet + failover), нет алертов (PrometheusRule) — production-развёртывание не готово.

**Задачи.**
1. StatefulSet: replicas {1 single, 3 HA}, headless Service, PVC template (data-dir), anti-affinity (по узлам), PodDisruptionBudget, `setHostnameAsFQDN`.
2. Конфиг: ConfigMap (config.properties-шаблон с env-подстановками P5-019), Secret (токены/пароли, env-провайдер), TLS-секреты (кейстор) — только через Secret.
3. Пробы: liveness/readiness (уже в probes.yaml) — перевезти в StatefulSet; startupProbe для долгой загрузки больших таблиц.
4. Мониторинг: ServiceMonitor (Prometheus Operator) + PrometheusRule (алерты: down, replication lag > threshold, p99 > threshold, disk > 80%, WAL-рост аномальный) + Grafana-дашборд (существующий `dashboards/dieseldb.json` — обновить под новые метрики P5-015).
5. HA-сценарий: 3 реплики + P5-018 failover wiring — анти-сплит guard из манифеста (quorum из 3).
6. Тесты: kind-деплой single + HA, chaos-эксперименты P5-054 против HA-манифеста.

**Файловые изменения.**
- `k8s/{statefulset,service,pvc,configmap,secret,monitoring}/*.yaml`, `dashboards/dieseldb.json` (обновление), `k8s/README.md` (инструкция установки), Helm-чарт (опционально — по решению на PR-этапе).

**Критерии готовности.**
- [ ] kind-деплой single и HA поднимается; пробы и ServiceMonitor green.
- [ ] Алерты срабатывают в тестовых условиях (down / p99-порог).
- [ ] HA: pod-kill primary → failover green (совместно с P5-018).

---

## Этап 11 — SQL-типы: совместимость и время/бинарники (Sprint 11, из TYPES.md P0/P1)

> Источник: `TYPES.md` (аудит типов данных 2026-12-20, дорожная карта P0/P1).
> Цель — совместимость DDL с ANSI/вендорскими диалектами (алиасы, длина,
> precision, SERIAL) и закрытие двух главных функциональных пробелов типов:
> время (`TIME`, TZ) и бинарники (SQL-имя для `byte[]`).
> Гейт: алиасы/валидация — запрос-путь (`make test` + `timing-quick`);
> P5-061..064 — новые типы: `make test` + `all-tests-all-storages`
> (сериализация через Avro/WAL) + чек-лист «добавить новый тип» из TYPES.md §4.

### 57. SQL-алиасы типов в CREATE TABLE

**ID:** P5-057
**Категория:** D. SQL surface / types
**Приоритет:** HIGH
**Спринт:** 11
**Зависимости:** — (независим; P5-058/059/061..064 выигрывают от алиасов, но не требуют его)
**Источники:** `TYPES.md` P0-1; аудит: `TEXT`/`VARCHAR`/`INT`/`BIGINT` распознаются только в сигнатурах функций (`QueryParser.java:4142-4150`), в `CREATE TABLE` — ошибка «Unsupported column type».

**Проблема.** DDL из PG/MySQL/MSSQL/Oracle/ClickHouse падает на парсинге типов: `SMALLINT`, `TINYINT`, `NUMERIC`, `REAL`, `DOUBLE PRECISION`, `TIMESTAMP`, `BOOL`, `DATETIME2` не распознаются в `resolveColumnJavaType` (`QueryParser.java:4895-4925`).

**Задачи.**
1. Маппинг алиасов (все case-insensitive, с отбрасыванием `(...)`): `TINYINT`→BYTE, `SMALLINT`→SHORT, `INT`→INTEGER, `BIGINT`→LONG, `NUMERIC`→DECIMAL, `REAL`→FLOAT, `DOUBLE PRECISION`→DOUBLE, `TEXT`/`VARCHAR`→STRING, `TIMESTAMP`→DATETIME, `DATETIME2`→DATETIME, `BOOL`→BOOLEAN. Константы — в `SqlKeywords`.
2. Обратный маппинг для `SHOW CREATE TABLE` (канонические имена, как сейчас: `ShowCreateTableQuery.java:174,189`) и для `AdminUiSupport.sqlType`.
3. `CAST(x AS <алиас>)` — те же имена принимаются в существующем CAST-механизме (`QueryParser.java:6909-6911, 8203-8230`).
4. Sequence-колонки: алиасы комбинируются с `SEQUENCE`/`*_SEQUENCE`-суффиксом (`parseSequenceColumn`, `QueryParser.java:4871`).
5. Тесты: матрица «CREATE TABLE с каждым алиасом → INSERT → SELECT → SHOW CREATE TABLE каноническое имя»; restart сохраняет таблицу; BULK INSERT/COPY с алиасами; ошибки по-прежнему внятные для неизвестных типов.

**Файловые изменения.**
- `diesel/SqlKeywords.java`, `diesel/QueryParser.java` (`resolveColumnJavaType`, `resolveFunctionType` — унифицировать), `diesel/ShowCreateTableQuery.java`, `diesel/AdminUiSupport.java`, тесты.

**Критерии готовности.**
- [ ] Все 11 алиасов работают в CREATE TABLE/CAST/sequence-колонках (матричный тест).
- [ ] `SHOW CREATE TABLE` выводит канонические имена (обратная совместимость дампов).
- [ ] `make test` + `make timing-quick` green (алиасы — запрос-путь; сравнение через timing).

---

### 58. VARCHAR(n)/CHAR(n): валидация длины

**ID:** P5-058
**Категория:** D. SQL surface / types
**Приоритет:** HIGH
**Спринт:** 11
**Зависимости:** P5-057 (алиасы; самостоятельная работа возможна — модификаторы уже отбрасываются в `parseColumnDefinition`)
**Источники:** `TYPES.md` P0-2; аудит: `VARCHAR(n)` сейчас работает только потому, что `(n)` отбрасывается (`QueryParser.java:4672-4675`) — длина НЕ проверяется; `CHAR` — это `Character` (1 символ), а не фиксированная длина.

**Проблема.** Строковые колонки не ограничивают длину: `VARCHAR(5)` примет 10MB-строку; данные переполняют ожидаемую схему, совместимость с вендорскими схемами фиктивная.

**Задачи.**
1. Парсинг: `VARCHAR(n)`/`CHARACTER VARYING(n)`/`CHAR(n)`/`CHARACTER(n)` — регистрация ширины по образцу `BIT_WIDTH`→`Table.registerBitWidth` (`QueryParser.java:4665-4668`): `Table.registerStringLength(tableName, column, n)` (CHAR(n) — тоже переменная длина до n, но с каноническим семантическим комментарием; превращать CHAR(n) в pad-до-n не требуется — документировать как VARCHAR-эквивалент).
2. Валидация на INSERT/UPDATE/ALTER ADD COLUMN: длина строки (в code points, не chars — мультибайт) > n → ошибка `value too long for type VARCHAR(n)` (PG-style текст). Проверка в coercion-пути (`QueryParser.java:8150-8320`) + `InsertQuery`/`UpdateQuery`.
3. Метаданные: v12-добавочный блок (add-блок по правилам §3 «Правила и риски»), `SHOW CREATE TABLE` печатает `(n)`, DependencyChecker не ломается на DROP COLUMN.
4. Взаимодействие: индексы и hash-ключи не меняются (строка та же); CAST в VARCHAR(n) — обрезка или ошибка (решение: ошибка, документировать).
5. Тесты: граница n/символ; мультибайт-строка (em-dash/кириллица); NULL проходит; `SHOW CREATE TABLE` с `(n)`; restart; ALTER ADD COLUMN VARCHAR(n); обратная совместимость старых `.table` без блока длины (молчаливое отсутствие ограничения).

**Файловые изменения.**
- `diesel/QueryParser.java`, `diesel/Table.java` (метаданные ширины + v12-блок), coercions, `diesel/ShowCreateTableQuery.java`, тесты.

**Критерии готовности.**
- [ ] `VARCHAR(5)` отклоняет 6-символьную строку с PG-подобной ошибкой; `VARCHAR(5)` принимает NULL и ровно 5 символов.
- [ ] Мультибайт: 5 code points принимаются, 6 отклоняются независимо от длины в байтах.
- [ ] Restart + старые файлы без length-блока читаются (v12 add-блок, тест обратной совместимости).
- [ ] `make test` green.

---

### 59. DECIMAL(p,s): enforce precision/scale

**ID:** P5-059
**Категория:** D. SQL surface / types
**Приоритет:** HIGH
**Спринт:** 11
**Зависимости:** P5-058 (общий механизм регистрации модификаторов колонок — переиспользовать)
**Источники:** `TYPES.md` P0-3; аудит: `p,s` отбрасываются в `parseColumnDefinition` (`QueryParser.java:4672-4675`); precision учитывается только в decimal→long (`QueryParser.java:6419`); Avro жёстко пишет decimal(38,18) (`AvroTypeMapper.java:85-86`).

**Проблема.** `DECIMAL(2,2)` принимает `999.99`, `DECIMAL(10,2)` принимает произвольную scale — деньги/суммы не защищены от потери точности и переполнения; Avro-маппинг фиксированной (38,18) расходится с заявленным p,s.

**Задачи.**
1. Парсинг: извлечение `(p[,s])` (по умолчанию s=0; bare `DECIMAL` = PG default 38,? — документировать выбор: bare → без ограничения, как сейчас). Регистрация в метаданных таблицы (общий модификатор-механизм из P5-058).
2. Валидация на INSERT/UPDATE/CAST: scale > s → ошибка «numeric field overflow» (или rounding по режиму — решение: ошибка для INSERT, `ROUND(x, s)` для явного CAST, документировать); integer-part digits > (p−s) → overflow-ошибка. Проверки в coercion-пути + `InsertQuery` (BIGDECIMAL-блок `InsertQuery.java:590`).
3. Avro: `toAvroSchema` использует заявленные p,s колонки (сигнатура расширена метаданными или lookup по tableName.column — по решению; логicalTypes.decimal(p, s)); совместимость: старые схемы (38,18) читаются.
4. Арифметика/агрегаты: SUM/AVG по DECIMAL — result scale по правилам (документировать; enforce только на границе записи, не в вычислениях).
5. Тесты: матрица p/s-нарушений; CAST с rounding; Avro round-trip с decimal(10,2); restart; обратная совместимость старых файлов.

**Файловые изменения.**
- `diesel/QueryParser.java`, `diesel/Table.java`, `diesel/InsertQuery.java`, `diesel/storage/avro/AvroTypeMapper.java` (+ `SchemaEvolutionManager` для совместимости), тесты.

**Критерии готовности.**
- [ ] `DECIMAL(4,2)` отклоняет `123.45` (overflow) и принимает `12.34`; scale-нарушение даёт внятную ошибку; CAST округляет.
- [ ] Avro-файл для decimal(10,2) несёт logicalTypes.decimal(10,2); чтение старых (38,18) не сломалось.
- [ ] `make test` green; `make all-tests-all-storages` green (Avro-сериализация).

---

### 60. SERIAL/BIGSERIAL (сахар над SEQUENCE-колонками)

**ID:** P5-060
**Категория:** D. SQL surface / types
**Приоритет:** MEDIUM
**Спринт:** 11
**Зависимости:** P5-057 (алиасы INT/BIGINT; механика SEQUENCE уже есть)
**Источники:** `TYPES.md` P0-4; аудит: есть нестандартный `LONG SEQUENCE`/`INTEGER SEQUENCE`-синтаксис (`QueryParser.java:4871-4893`), SERIAL-имена отсутствуют.

**Проблема.** DDL из PG (`SERIAL`, `BIGSERIAL`) и MySQL (`AUTO_INCREMENT`) не парсится; автогенерация PK есть только в нестандартном синтаксисе — миграция схем из других СУБД требует ручного редактирования.

**Задачи.**
1. Синтаксис: `col SERIAL` → INTEGER + sequence(start=1, increment=1), `col BIGSERIAL` → LONG + sequence; MySQL-вариант `col BIGINT AUTO_INCREMENT` — тот же sugar (алиас на SERIAL).
2. Имплементация: переписывание в существующий sequence-механизм на этапе парсинга (имя sequence генерируется `table_col_seq`), включая ImplicitNotNull (SERIAL подразумевает NOT NULL — PG-семантика).
3. `SHOW CREATE TABLE` — печатает канонический внутренний синтаксис (документировать: дамп не потеряет автогенерацию).
4. Тесты: SERIAL/BIGSERIAL/AUTO_INCREMENT в CREATE TABLE → INSERT без значения → инкремент; явное значение не ломает sequence; restart продолжает с последнего значения (существующее поведение SequenceManager); SHOW CREATE TABLE сохраняет генерацию.

**Файловые изменения.**
- `diesel/QueryParser.java` (`parseColumnDefinition`/`parseSequenceColumn`), `diesel/ShowCreateTableQuery.java`, тесты.

**Критерии готовности.**
- [ ] `CREATE TABLE t (id BIGSERIAL PRIMARY KEY, …)` + INSERT без id — работает, значения возрастают, restart продолжается.
- [ ] `AUTO_INCREMENT` (MySQL-синтаксис) — тот же результат.
- [ ] `make test` green.

---

### 61. TIME / TIME(6)

**ID:** P5-061
**Категория:** D. SQL surface / types
**Приоритет:** HIGH
**Спринт:** 11
**Зависимости:** P5-057 (алиасы); чек-лист нового типа из TYPES.md §4 обязателен
**Источники:** `TYPES.md` P1-1; аудит: единственные темпоральные типы — DATE/DATETIME/DATETIME_MS (`SqlKeywords.java:270-272`); `LocalTime` нигде не используется.

**Проблема.** Нет `TIME` — время-без-даты (расписания, смены, слоты) хранится строкой или DATETIME с фиктивной датой; литерал `TIME '10:30:00'` не парсится.

**Задачи.**
1. Тип: `TIME` → `java.time.LocalTime`; `TIME(n)` — дробная точность до n цифр (по умолчанию 6, PG-семантика; enforce по образцу P5-059 — округление/ошибка на границе записи).
2. Литералы/литеральный парсер: `TIME 'HH:MM:SS[.ffffff]'` в constant-fold пути (образец TIMESTAMP-литералов `QueryParser.java:5646`); coercion из строки в `QueryParser` coercions (8150-8320).
3. Сериализация (чек-лист TYPES.md §4): `DmlPayload` — новый тег (LocalTime как nano-of-day long); `QueryResultMessage` — новый тег; `AvroTypeMapper` — LocalTime → LONG (time-micros logical type); WAL round-trip; legacy-протокол `LegacyProtocolAdapter` — строка ISO.
4. Операции: сравнение (порядок LocalTime), CAST TIME↔STRING, TIME+INTERVAL (по образцу существующей INTERVAL-арифметики), EXTRACT-функции для полей времени.
5. Тесты: CREATE/INSERT/SELECT/ORDER BY/WHERE; литералы; CAST; restart; Avro/WAL round-trip; all-tests-all-storages.

**Файловые изменения.**
- `diesel/SqlKeywords.java`, `diesel/QueryParser.java` (тип, coercions, литералы), `diesel/wal/DmlPayload.java`, `diesel/net/messages/QueryResultMessage.java`, `diesel/storage/avro/AvroTypeMapper.java`, `diesel/function/FunctionTypes.java`, `diesel/AlterTableAddColumnQuery.java` (валидация), `diesel/ShowCreateTableQuery.java`, `scripts/tia-mapping.txt`, тесты.

**Критерии готовности.**
- [ ] `CREATE TABLE t (start_time TIME)`; INSERT `TIME '10:30:00.123456'`; SELECT/WHERE/ORDER BY корректны.
- [ ] WAL + Avro round-trip без потери мкс; restart сохраняет значения.
- [ ] `make test` + `make all-tests-all-storages` green.

---

### 62. TIMESTAMP WITH TIME ZONE

**ID:** P5-062
**Категория:** D. SQL surface / types
**Приоритет:** HIGH
**Спринт:** 11
**Зависимости:** P5-057; рекомендуется после P5-061 (общая инфраструктура нового типа)
**Источники:** `TYPES.md` P1-2, открытый вопрос §5 (OffsetDateTime vs Instant — решение в этом промпте); аудит: DATETIME хранит `LocalDateTime` без зоны.

**Проблема.** Нет timestamptz-аналога: мульти-таймзонные приложения (мировые события, аудит) хранят время в UTC строки без типов; `TIMESTAMP WITH TIME ZONE` из PG не парсится.

**Задачи.**
1. Тип: `TIMESTAMP WITH TIME ZONE`/`TIMESTAMPTZ` → `java.time.OffsetDateTime` (решение зафиксировать в TYPES.md §5: OffsetDateTime — JDBC-нативный; хранить как instant + offset или только instant — выбрать только instant + нормализация при выводе, как PG). `TIMESTAMP WITHOUT TIME ZONE` — алиас DATETIME.
2. Литералы: `TIMESTAMPTZ '2026-12-20 10:00:00+03'` (и `Z`); coercion из строки; сравнение/сортировка по instant (нормализованно).
3. Сериализация (чек-лист §4): `DmlPayload`/`QueryResultMessage` — новые теги (epoch-nanos + offset-seconds); Avro — instant-подход (LONG + timestamp-millis/micros, offset в метаданных); SET-конфиг таймзоны сервера для отображения (`SHOW TIME ZONE` — опционально, документировать).
4. Арифметика: +/− INTERVAL — по существующей константной fold-инфраструктуре (`QueryParser.java:5646`); CURRENT_TIMESTAMP с TZ-вариантом.
5. Тесты: литералы в разных зонах; сравнение `+03` vs `Z` (равные instants равны); ORDER BY; DST-переход (Europe/Berlin 2026-03-29); WAL/Avro round-trip; restart.

**Файловые изменения.**
- Как P5-061 (`SqlKeywords`, `QueryParser`, `DmlPayload`, `QueryResultMessage`, `AvroTypeMapper`, coercions, `ShowCreateTableQuery`), `scripts/tia-mapping.txt`, тесты.

**Критерии готовности.**
- [ ] `'2026-01-01 10:00+03'` и `'2026-01-01 07:00Z'` — равные instant'ы (равенство и индекс).
- [ ] DST-литералы корректны; ORDER BY по instant.
- [ ] WAL + Avro round-trip; `make test` + `make all-tests-all-storages` green.

---

### 63. TIMESTAMP(6): дробная точность (мкс)

**ID:** P5-063
**Категория:** D. SQL surface / types
**Приоритет:** MEDIUM
**Спринт:** 11
**Зависимости:** P5-059 (механизм модификаторов); отмечен риск изменения page/Avro layout
**Источники:** `TYPES.md` P1-3 + открытый вопрос §5; аудит: DATETIME/DATETIME_MS → `LocalDateTime`, хранение миллисекунды (`DATETIME_MS`), Avro `timestamp-millis` (`AvroTypeMapper.java:89-90`).

**Проблема.** Максимальная точность времени — мс; микросекунды (PG default 6, метки порядка событий, трейсинг) теряются при записи.

**Задачи.**
1. Парсинг: `DATETIME(6)`/`TIMESTAMP(6)` — модификатор точности (0..9; default 6 — документировать отличие от текущего мс-поведения: без модификатора поведение не меняем для обратной совместимости).
2. Хранение: для точности >3 — переход на наносекунды хранения (page-format add-блок v12 по правилам §3: старые блоки читаются, новые пишутся с нс; downgrade не гарантируется — задокументировать).
3. Сериализация: Avro `timestamp-micros`/`timestamp-nanos` logical type (совместимость чтения старых millis-файлов через `SchemaEvolutionManager`); WAL — и так хранит значение, проверить loss-путь; `QueryResultMessage` — nanos-представление.
4. Взаимодействие: DATETIME_MS остаётся как алиас/каноническое имя для мс-хранения; сравнение дат разной точности — по хронологии.
5. Тесты: round-trip мкс; старый page/Avro читается; mixed-точность в одной таблице (мс-колонка + нс-колонка); restart; все 4 формата storage.

**Файловые изменения.**
- `diesel/QueryParser.java`, `diesel/Table.java` (модификатор), page-storage сериализация (по месту DATETIME), `diesel/storage/avro/AvroTypeMapper.java` + `SchemaEvolutionManager.java`, тесты.

**Критерии готовности.**
- [ ] `TIMESTAMP(6)` сохраняет и возвращает мкс точно; `TIMESTAMP(3)`/bare — поведение прежнее.
- [ ] Старые page/Avro-файлы читаются (обратная совместимость, тест).
- [ ] `make all-tests-all-storages` green; page-format изменение задокументировано (v12 add-блок).

---

### 64. BINARY/VARBINARY/BYTEA/BLOB (SQL-имя для byte[])

**ID:** P5-064
**Категория:** D. SQL surface / types
**Приоритет:** HIGH
**Спринт:** 11
**Зависимости:** P5-057; рекомендуется после P5-061 (инфраструктура нового типа; сериализация уже поддерживает byte[] частично)
**Источники:** `TYPES.md` P1-4 + §1 (byte[] без SQL-имени); аудит: `byte[]` принимается только в `ALTER TABLE ADD COLUMN` (`AlterTableAddColumnQuery.java:200`), в `CREATE TABLE` тип недостижим.

**Проблема.** Бинарные данные (хэши, сертификаты, сжатые блобы) нельзя создать через `CREATE TABLE` — тип без SQL-имени; литеральный формат отсутствует.

**Задачи.**
1. Типы: `BINARY(n)` (фиксированная, pad до n) и `VARBINARY(n)`/`BYTEA`/`BLOB` (переменная, опциональный лимит) → `byte[]`. BLOB/CLOB-имена оставить для P3-алиасов, здесь — минимум PG/MSSQL-набора.
2. Литералы: `X'1A2B'` (hex), `0x1A2B` (MSSQL), `'\x1A2B'::bytea` — hex-канонический; coercion из STRING (hex-decode, ошибка на не-hex).
3. Сериализация (чек-лист §4): `DmlPayload`/`QueryResultMessage` — тег byte[] (length-prefixed); Avro — BYTES; сравнение/индексы — по байтам лексикографически (BTREE/HASH поддерживают byte[]-ключи — проверить `BTreeIndex`/`HashIndex`).
4. Валидация длины: overflow `BINARY(n)`/`VARBINARY(n)` → ошибка (механизм P5-058/059).
5. Тесты: CREATE/INSERT/SELECT/WHERE по равенству; hex-литералы; CAST VARBINARY↔STRING; round-trip WAL/Avro; all-tests-all-storages; restart; индекс по VARBINARY (равенство).

**Файловые изменения.**
- `diesel/SqlKeywords.java`, `diesel/QueryParser.java` (тип, coercions, литералы), `diesel/wal/DmlPayload.java`, `diesel/net/messages/QueryResultMessage.java`, `diesel/storage/avro/AvroTypeMapper.java`, `diesel/ShowCreateTableQuery.java`, `scripts/tia-mapping.txt`, тесты.

**Критерии готовности.**
- [ ] `CREATE TABLE t (h VARBINARY(32))`; INSERT `X'deadbeef'`; SELECT/равенство корректны.
- [ ] Длина enforcement: VARBINARY(2) отклоняет 3 байта.
- [ ] WAL + Avro round-trip побайтово; `make test` + `make all-tests-all-storages` green.

---

## Этап 12 — Production-Readiness: серия P5-065..090 (Sprint 13–18, все HIGH)

> **Вводная.** 26 промптов (P5-065..090, сквозные номера 65..90) закрывают production-гэпы, НЕ покрытые P5-001..064 (проверено по KNOWN_LIMITATIONS.md §1–§21 и листингам `diesel/` на 3.6.63): disk-spill всех операторов, потоковые результаты и курсоры, управление сессиями, fail-fast конфигурация, graceful shutdown, автовакуум, валидация WAL и restore-drill, таймауты и отмена запросов, наблюдаемость блокировок/памяти, глубина health-проверок, OTel-трейсинг, slow-query log v2, полнота Prometheus-метрик, гигиена сессий и аудит, hardening онлайн-ALTER, multi-page каталог, три speed-промпта и детерминизация CI. Пересечений по объёму с P5-001..064 нет; P5-065 обобщает P5-012 (выполнять после него); P5-081/082 расширяют P5-015; P5-079 дополняет P5-056; P5-072 не конфликтует с P5-013 (страницы данных vs WAL-сегменты).
>
> **80/20 серии (собственный сплит, вне списков §0а).** Стабильность: P5-070, P5-072, P5-074, P5-073, P5-078, P5-067, P5-075, P5-076 — устраняют классы отказов «OOM», «зависшая сессия», «тихая порча WAL», «негодный бэкап», «невозможно остановить/отменить». Скорость: P5-065, P5-066, P5-087, P5-088, P5-089, P5-071 — spill вместо падения, top-N вместо полной сортировки, переиспользование планов и parse-результатов. Порядок исполнения серии: стабильность → наблюдаемость (P5-077, P5-079–P5-082) → безопасность/схема (P5-083–P5-086) → скорость (P5-087–P5-089) → CI (P5-090).

### Соответствие серии P5-065..090 разделам KNOWN_LIMITATIONS.md

| Раздел KNOWN_LIMITATIONS | Покрывающий промпт |
|---|---|
| §1 max result size | P5-067 |
| §3 нет spill | P5-065, P5-078 |
| §4 OFFSET без LIMIT | P5-066 |
| §5 join по неиндексированной колонке (heap auto-index) | P5-078 (evictable auto-indexes) |
| §8 server socket timeout | P5-068 |
| §9 slow-query profiling | P5-081 |
| §15 SQL audit | P5-084 |
| §17–§19 online schema changes | P5-085 |
| §21 multi-page catalog | P5-086 |
| вне §: lifecycle/shutdown, WAL integrity, timeouts, cancel | P5-070, P5-072, P5-073, P5-075, P5-076 |

### 65. Disk-spill framework: sort, hash-агрегация, GROUP BY
**ID:** P5-065
**Категория:** A. Ресурсы / spill
**Приоритет:** HIGH
**Спринт:** 13
**Зависимости:** P5-012 (outer-join spill) — обобщает его механизм на остальные операторы
**Источники:** KNOWN_LIMITATIONS.md §3 («No spill-to-disk for row data»), §4; `diesel/AggregateFunctions.java`, `diesel/SelectQuery.java`, `diesel/executor/parallel/`, `diesel/join/`.
**Проблема.** После P5-012 spill появится только у outer join. Сортировки `ORDER BY`, hash-агрегация `GROUP BY`, `DISTINCT` и оконные функции по-прежнему материализуются в heap: любой большой `ORDER BY` на таблице вне памяти — OOM и падение JVM, то есть главный источник production-инцидентов остается открытым для всех операторов, кроме join.
**Задачи.**
1. Ввести общий `SpillManager` (каталог tmp-файлов, квота, lifecycle, cleanup после оператора) и интерфейс `SpillableOperator` по образцу spill-механики P5-012: внешний merge-sort для `ORDER BY`, partitioned hash для `GROUP BY`/`DISTINCT`, chunked run-store для оконных функций.
2. Порог срабатывания: конфигурация `query.spill.threshold.bytes` + авто-оценка размера промежуточного результата (по RuntimeStats); при превышении — spill, при невозможности — ясная ошибка вместо OOM.
3. Метрики: `spill_bytes_total`, `spill_operations_total`, `spill_active_operators` (PrometheusExporter).
4. EXPLAIN должен показывать `Spill: on/off, est. rows, partitions`.
5. Тесты: ORDER BY / GROUP BY на наборе больше heap (с малым `-Xmx`) — корректный результат и отсутствие OOM; mixed workload (spill + конкурентные запросы) не течет по tmp-файлам.
**Файловые изменения.** `diesel/executor/SpillManager.java` (новый), `diesel/AggregateFunctions.java`, `diesel/SelectQuery.java`, `diesel/window/*`, `diesel/observability/PrometheusExporter.java`, конфиг-ключи в `ConfigKeys.java`, тесты `src/test/java/diesel/executor/spill/`.
**Критерии готовности.**
- [ ] `ORDER BY` и `GROUP BY` на 10×heap-датасете выполняются без OOM, результат побитово совпадает с in-memory.
- [ ] EXPLAIN отражает решение о spill.
- [ ] tmp-каталог пуст после каждого запроса (leak-тест).

### 66. OFFSET без LIMIT: потоковая пагинация + keyset pagination
**ID:** P5-066
**Категория:** B. SQL / пагинация
**Приоритет:** HIGH
**Спринт:** 13
**Зависимости:** P5-065 (spill для ORDER BY, если сортировка все же нужна)
**Источники:** KNOWN_LIMITATIONS.md §4 (OFFSET без LIMIT форсирует материализацию и сортировку всего результата).
**Проблема.** `SELECT ... OFFSET 1000000` материализует и сортирует весь результат ради пропуска строк — классический источник медленных запросов и OOM на пагинации. Стандартного решения (потоковый skip, keyset) нет.
**Задачи.**
1. Потоковый OFFSET для seq-scan-планов: пропуск строк без материализации (счетчик в операторе проекции).
2. OFFSET+LIMIT при наличии подходящего индекса: index-scan с ранним выходом после `offset+limit` строк (top-N семантика), без полной сортировки.
3. Документировать и поддержать keyset pagination (`WHERE (k, id) > (:lastK, :lastId) ORDER BY k, id LIMIT n`) — оптимизатор должен строить index-scan план; добавить пример в docs.
4. Гард: `OFFSET` больше `query.offset.warn.threshold` пишет WARN в slow-query-канал (сигнал о неверном паттерне клиента).
5. Тесты: эквивалентность результатов `OFFSET`-пагинации и keyset-пагинации; план с индексом не содержит Sort; замеры до/после (offset=100k на 1M строк).
**Файловые изменения.** `diesel/SelectQuery.java`, `diesel/QueryOptimizer.java`, `diesel/optimizer/AccessPath.java`, `diesel/optimizer/SeqScanPath.java`, `diesel/optimizer/IndexScanPath.java`, тесты.
**Критерии готовности.**
- [ ] `OFFSET 1000000 LIMIT 10` с индексом выполняется по index-scan без Sort-оператора.
- [ ] Глубокая пагинация 1M-строчной таблицы ускоряется ≥5× (замер в тесте фиксируется).
- [ ] Keyset-план выбирается автоматически при наличии составного индекса.

### 67. Серверные курсоры и chunked fetch больших результатов
**ID:** P5-067
**Категория:** C. Протокол / результаты
**Приоритет:** HIGH
**Спринт:** 13
**Зависимости:** P5-066 (ранний выход не обязателен, но совместим)
**Источники:** KNOWN_LIMITATIONS.md §1 (лимит результата 1 000 000 строк по умолчанию); `diesel/Cursor.java`, `diesel/OpenCursorMessage.java`, `diesel/FetchCursorMessage.java`, `diesel/CloseCursorMessage.java`, `diesel/DatabaseServer.java`.
**Проблема.** Клиент, запросивший больше лимита, получает ошибку, а не данные; существующие курсорные сообщения есть в протоколе, но выдача больших выборок по-прежнему «все или ничего»: сервер держит результат целиком в памяти сессии, а клиент обязан прочитать весь ответ одним куском.
**Задачи.**
1. Довести серверные курсоры до продакшн-состояния: материализация результата в сессионный spill (P5-065) вместо heap; `FETCH n` отдает порции, позиция курсора переживает между командами; курсор закрывается автоматически при закрытии сессии/транзакции.
2. Chunked fetch в wire-протоколе и libpq-адаптере: серверная декомпозиция больших ответов на порции фиксированного размера (`net.fetch.chunk.rows`, дефолт 1000).
3. Отдать право решения клиенту: `diesel.result.max.rows` остается защитным гардом, но курсорный путь не ограничен им.
4. Метрики: `active_cursors`, `cursor_spill_bytes`, `avg_fetch_rows`.
5. Тесты: выборка 5M строк через курсор порциями по 1000 — ноль потерь, стабильная память сервера; обрыв клиента — курсор закрыт, spill очищен.
**Файловые изменения.** `diesel/Cursor.java`, `diesel/DatabaseServer.java`, `diesel/net/WireProtocol.java` (или текущий путь протокола), `diesel/LibpqServer.java`, `diesel/LibpqClientHandler.java`, `diesel/observability/MetricsRegistry.java`, тесты.
**Критерии готовности.**
- [ ] 5M-строчная выборка через курсор не растет по heap сервера (утечка отсутствует).
- [ ] Обрыв соединения не оставляет «осиротевших» курсоров.
- [ ] libpq-клиент psycopg2 читает большой результат порциями без таймаутов.

### 68. Менеджер idle-сессий: keepalive, eviction, лимиты соединений
**ID:** P5-068
**Категория:** D. Сервер / сессии
**Приоритет:** HIGH
**Спринт:** 13
**Зависимости:** — (базовый)
**Источники:** KNOWN_LIMITATIONS.md §8 (idle-соединения молча закрываются по таймауту 30 с); `diesel/DatabaseServer.java`, `diesel/security/Session.java`, `diesel/net/WireProtocol.java`.
**Проблема.** Единственный механизм управления неактивными соединениями — жесткий server-socket timeout: долгие транзакции с паузами обрываются без предупреждения (клиент узнает о смерти сессии только при следующей команде), а пул соединений, разросшийся под нагрузкой, никогда не уменьшается.
**Задачи.**
1. Разделить «idle-сессия без транзакции» и «idle внутри открытой транзакции»: первую — закрывать по `session.idle.timeout` (по умолчанию 300 с), вторую — только по `session.tx.idle.timeout` (по умолчанию 0 = никогда, явный opt-in) с предварительным WARN.
2. Серверный keepalive/heartbeat-фрейм в wire-протоколе: сервер пингует клиента до закрытия; клиент отвечает — таймер сбрасывается.
3. Глобальные лимиты: `server.max.connections`, `server.max.connections.per.user`, очередь ожидания с таймаутом; при отказе — явная ошибка «connection limit reached» вместо зависания accept-потока.
4. Метрики: `connections_active`, `connections_idle`, `connections_evicted_total`, `connection_wait_queue_size`.
5. Тесты: idle-сессия закрывается по таймауту и логирует причину; idle-в-транзакции переживает таймаут; лимит соединений возвращает ошибку, а не блокирует навсегда.
**Файловые изменения.** `diesel/DatabaseServer.java`, `diesel/net/*`, `diesel/security/Session.java`, `diesel/ConfigKeys.java`, `diesel/observability/MetricsRegistry.java`, тесты.
**Критерии готовности.**
- [ ] Транзакция с паузой 60 с не обрывается при дефолтных настройках.
- [ ] Лимит соединений возвращает явную ошибку за <1 с.
- [ ] Метрики соединений видны в `/metrics`.

### 69. Fail-fast валидация конфигурации на старте
**ID:** P5-069
**Категория:** E. Эксплуатация
**Приоритет:** HIGH
**Спринт:** 13
**Зависимости:** — (базовый)
**Источники:** `diesel/ConfigLoader.java`, `diesel/ConfigKeys.java`, `config.properties` (49 КБ настроек); повторяющиеся CI-инциденты конфигурационных расхождений (см. P5-005: три источника дефолта изоляции).
**Проблема.** Конфигурация читается «на месте»: опечатка в имени ключа, отрицательный таймаут, несовместимая комбинация флагов (например, включенный legacy-порт без auth до P5-004) обнаруживаются в рантайме — кто-то поздно, а кто-то никогда. Единая схема ключей с валидацией отсутствует; `config.properties` на 50 КБ не проверяется целиком.
**Задачи.**
1. Декларативная схема всех ключей `ConfigKeys`: тип, диапазон, дефолт, единицы (ms/bytes),Deprecation-метка; генерация `config.properties`-документации из схемы (один источник истины).
2. Startup-валидация: неизвестные ключи — WARN (опечатка), значения вне диапазона — ERROR + отказ старта (fail-fast); несовместимые комбинации (TDE без keystore, spill без tmp-каталога с правами записи) — ERROR с человеческим объяснением.
3. Startup-отчет: одно структурированное INFO-событие (JSON) с резолвом каждого ключа: источник (sysprop > config > default) и финальное значение.
4. Тесты: невалидный конфиг не поднимает сервер; неизвестный ключ дает WARN в стартовом отчете; схема и `config.properties` консистентны (тест сравнивает).
**Файловые изменения.** `diesel/ConfigLoader.java`, `diesel/ConfigKeys.java` (схема), `diesel/DatabaseServer.java` (точка валидации), `config.properties`, тесты.
**Критерии готовности.**
- [ ] Опечатка в ключе конфига ловится на старте (WARN) или раньше — в тесте.
- [ ] Независимый тест гарантирует, что каждый ключ в `config.properties` есть в схеме и наоборот.
- [ ] Startup-отчет JSON доступен в логах каждого запуска.

### 70. Graceful shutdown: drain + checkpoint + fsync
**ID:** P5-070
**Категория:** F. Сервер / lifecycle
**Приоритет:** HIGH
**Спринт:** 13
**Зависимости:** P5-067 (курсоры — часть drain), P5-076 (отмена — механизм прерывания)
**Источники:** `diesel/DatabaseServer.java`, `diesel/PersistFlusher.java`, `diesel/wal/WALManager.java`, `diesel/wal/GroupCommitCoordinator.java`, `diesel/recovery/CheckpointStrategy.java`.
**Проблема.** Нет управляемой процедуры остановки: SIGTERM/stop приводит к зависимости от того, что успеет JVM shutdown-hook — in-flight транзакции обрываются непредсказуемо, checkpoint не гарантирован, клиент получает разрыв соединения без ошибки «server is shutting down». Для k8s-деплоя (P5-056) это прямой источник ложных срабатываний и лишних recovery-циклов.
**Задачи.**
1. `ShutdownManager`: фазы stop-accepting → drain-active-queries (таймаут `server.shutdown.grace.period`) → abort-remaining → checkpoint → WAL fsync → close storage; каждый шаг логируется с длительностью.
2. В фазе drain: новые соединения отклоняются ответом «server is shutting down» (специальный код протокола), активные запросы получают cancel (P5-076), транзакции в 2PC-подготовке — не трогаются (репликация/шардинг).
3. SIGTERM/SIGINT handler + Admin API `/api/shutdown?grace=true|false`; после checkpoint — фактический LSN в логе (связка с P5-003).
4. Метрика `shutdown_duration_ms{phase}` и `ShutdownResult` в `/health` истории.
5. Тесты: kill -TERM под нагрузкой — 0 потерянных коммитов, чистый recovery без redo-подавления ошибок; повторный graceful-вызов идемпотентен.
**Файловые изменения.** `diesel/DatabaseServer.java` (ShutdownManager), `diesel/wal/WALManager.java`, `diesel/recovery/*`, Admin API, тесты `src/test/java/diesel/server/shutdown/`.
**Критерии готовности.**
- [ ] «Нагрузка → SIGTERM → старт → проверка данных» — 0 потерь (3 итерации green).
- [ ] Время от SIGTERM до закрытия портов < grace-period, все фазы в логе.
- [ ] Recovery после graceful shutdown не находит «оборванных» транзакций.

### 71. Автовакуум-демон: bloat control
**ID:** P5-071
**Категория:** G. Движок / хранение
**Приоритет:** HIGH
**Спринт:** 14
**Зависимости:** P5-073 (checkpoint-расписание, чтобы не конфликтовать с чекпойнтами)
**Источники:** `diesel/VacuumManager.java`, `diesel/VacuumQuery.java` (ручной VACUUM), `diesel/PersistFlusher.java`, `diesel/RowVersionMeta.java`, `diesel/mvcc/`.
**Проблема.** MVCC оставляет мертвые версии строк; их переупаковка возможна только ручным `VACUUM`, который никто не вызывает в продакшене. Долгоживущие OLTP-таблицы растут в файлах и индексах (bloat), замедляя сканы и раздувая бэкапы; управляемой политики нет.
**Задачи.**
1. Автовакуум-поток: периодический обход таблиц (очередь по оценке мертвых версий из RowVersionMeta), порог срабатывания `autovacuum.dead.tuple.threshold` (доля или абсолют), режим с оценкой «выгоды/цены» (не вакуумить таблицу меньше X страниц).
2. Регулирование: throttle I/O (`autovacuum.io.throttle`), пауза при высокой активности, остановка при pressure (P5-078); запрет автовакуума системных таблиц без флага.
3. Интеграция с блокировками: вакуум берет lock в режиме, совместимом с чтением; конфликт с DDL — отклонение и повтор.
4. Метрики: `dead_tuples_estimate{table}`, `vacuum_duration_ms`, `vacuum_reclaimed_bytes`, `autovacuum_skipped_total`.
5. Тесты: 100k UPDATE по одной таблице — автовакуум уменьшает файл; конкурентный OLTP-поток не ловит ошибки блокировок; выключенный автовакуум не изменяет поведение (обратная совместимость).
**Файловые изменения.** `diesel/VacuumManager.java` (демон), `diesel/ConfigKeys.java`, `diesel/observability/MetricsRegistry.java`, тесты.
**Критерии готовности.**
- [ ] После workload-теста файл таблицы возвращается к ~исходному размеру.
- [ ] Автовакуум не блокирует читателей более чем на X мс (утверждение в тесте).
- [ ] Метрики dead tuples доступны per-table.

### 72. Валидация WAL-сегментов при recovery
**ID:** P5-072
**Категория:** H. Надежность / WAL
**Приоритет:** HIGH
**Спринт:** 14
**Зависимости:** — (базовый)
**Источники:** `diesel/wal/WALManager.java`, `diesel/wal/WALSegment.java`, `diesel/wal/InvalidCRCException.java`, `diesel/recovery/RedoPhase.java`, `diesel/recovery/AnalysisPhase.java`; смежное: P5-013 (PageHeader CRC32C — страницы данных, не WAL).
**Проблема.** CRC в WAL-записях есть, но поведение recovery при повреждении сегмента не специфицировано: тихое усечение, падение с непонятным стеком или полный игнор — вместо явного отчета «какой сегмент, до какого LSN, что потеряно». Для DR-сценария (backup + PITR, P5-003) нужно точно знать границу валидной истории.
**Задачи.**
1. Recovery прогоняет проверку CRC всех сегментов до redo: формирует `WalValidationReport {segment, validFromLSN, validToLSN, corruptAt, entriesValidated}`.
2. Политика повреждения: конфигурируемая `recovery.wal.corrupt.policy = strict|truncate|quarantine` — strict: отказ старта; truncate: явный лог «история восстановлена до LSN X»; quarantine: битый сегмент выносится в `wal/quarantine/`, recovery продолжается по следующим (для PITR-диагностики).
3. Валидация в PITR-пути тоже: при накате архива (WALArchiver) сверять цепочку сегментов на дыры (gap → явная ошибка «WAL chain gap at LSN»).
4. Метрики: `wal_segments_validated`, `wal_corrupt_segments_total`, `wal_recovery_lsn`.
5. Тесты: битый байт в середине сегмента — все три политики дают документированное поведение; PITR с удаленным сегментом — явная ошибка gap.
**Файловые изменения.** `diesel/recovery/AnalysisPhase.java`, `diesel/recovery/WalValidationReport.java` (новый), `diesel/wal/WALManager.java`, `diesel/wal/WALArchiver.java`, `diesel/backup/PitrManager.java`, тесты.
**Критерии готовности.**
- [ ] Повреждение WAL дает точный отчет (segment/LSN) во всех трех политиках.
- [ ] PITR на неполной цепочке отказывает с ошибкой «gap», а не восстанавливает частично молча.
- [ ] Quarantine-режим не теряет валидные сегменты после битого.

### 73. Автоматический checkpoint по объему WAL и времени
**ID:** P5-073
**Категория:** H. Надежность / checkpoint
**Приоритет:** HIGH
**Спринт:** 14
**Зависимости:** — (базовый; связано с P5-003)
**Источники:** `diesel/recovery/CheckpointStrategy.java`, `diesel/recovery/FuzzyCheckpoint.java`, `diesel/recovery/SharpCheckpoint.java`, `diesel/recovery/CheckpointPointerFile.java`, `diesel/wal/WALSegmentRotator.java`.
**Проблема.** Checkpoint выполняется по явному триггеру (и хардкоду в PhysicalBackup до P5-003); постоянной политики «раз в N минут или после M байт WAL» нет. Долгие интервалы = длинный recovery (redo всего WAL), короткие = просадки latency на fsync. В продакшене нужен балансируемый автопилот.
**Задачи.**
1. Политики `CheckpointStrategy`: по времени (`checkpoint.interval.sec`), по объему WAL с последнего чекпойнта (`checkpoint.wal.max.bytes`), по числу dirty-страниц (для page-хранилища); выбор стратегии в конфиге, fuzzy по умолчанию.
2. Не прерывать критические секции: checkpoint «приседает» при активной batch-загрузке (BulkLoader) и переносится (счетчик отложенных).
3. Метрики: `checkpoint_duration_ms`, `checkpoint_wal_bytes_since_last`, `checkpoint_deferred_total`, `recovery_estimated_redo_bytes` (прогноз длины redo при падении «сейчас»).
4. Startup-лог: фактический LSN checkpoint-файла и длина восстановленного интервала.
5. Тесты: политика по объему срабатывает при заданном пороге; deferred-поведение под BulkLoader; recovery после падения ограничен интервалом (redo bytes <= порога).
**Файловые изменения.** `diesel/recovery/CheckpointStrategy.java`, `diesel/recovery/FuzzyCheckpoint.java`, `diesel/Database.java` (шедулер), `diesel/ConfigKeys.java`, метрики, тесты.
**Критерии готовности.**
- [ ] Порог по объему WAL соблюдается в замере (допуск 10%).
- [ ] Под bulk-нагрузкой checkpoint откладывается, а не конкурирует за I/O.
- [ ] `recovery_estimated_redo_bytes` в /metrics коррелирует с фактическим redo (тест).

### 74. Автоматический restore-drill (проверка бэкапов)
**ID:** P5-074
**Категория:** I. Backup / DR
**Приоритет:** HIGH
**Спринт:** 14
**Зависимости:** P5-001/002 (реальный дамп/restore), P5-072 (валидация WAL-цепочки)
**Источники:** `diesel/backup/BackupScheduler.java`, `diesel/backup/BackupJob.java`, `diesel/backup/BackupManifest.java`, `diesel/backup/PhysicalRestore.java`, `diesel/backup/LogicalRestore.java`.
**Проблема.** Бэкап, который ни разу не восстанавливали, — это не бэкап. BackupScheduler умеет создавать копии, но не проверяет их пригодность: манифест может ссылаться на отсутствующие WAL-сегменты, дамп — на невосстановимый порядок FK, файл — быть усеченным. Обнаружится это в момент аварии.
**Задачи.**
1. Restore-drill job: по расписанию (`backup.drill.interval`) берет последний бэкап/дамп, восстанавливает в изолированный временный каталог (не трогая рабочий экземпляр), сравнивает количество строк и контрольные суммы по таблицам с манифестом, проверяет WAL-цепочку (P5-072).
2. Отчет drill: JSON `{backup, mode, tables, rows_ok, checksum_ok, wal_chain_ok, durationMs, verdict}`; сохраняется рядом с манифестом и экспортируется в метрики `backup_drill_success_total/failed_total`.
3. Алармы: два подряд неудачных drill — WARN в /health (readiness-проверка `backup_verified` опционально).
4. Для дампов (P5-001/002) drill = полный round-trip в temp-базу; для физических — restore + открытие в read-only режиме + контроль checkpoint LSN.
5. Тесты: drill ловит усеченный файл, битый манифест, дырявую WAL-цепочку (инжекция дефектов); рабочий экземпляр не затрагивается.
**Файловые изменения.** `diesel/backup/RestoreDrillJob.java` (новый), `diesel/backup/BackupScheduler.java`, `diesel/backup/BackupManifest.java`, `diesel/observability/MetricsRegistry.java`, тесты.
**Критерии готовности.**
- [ ] Дефектный бэкап (3 типа инжекций) детектируется drill-ом.
- [ ] Drill не влияет на latency рабочего экземпляра (профиль в тесте).
- [ ] История drill-отчетов читается через Admin API.

### 75. Statement/transaction timeout enforcement
**ID:** P5-075
**Категория:** L. Сервер / лимиты
**Приоритет:** HIGH
**Спринт:** 14
**Зависимости:** P5-076 (механизм отмены)
**Источники:** KNOWN_LIMITATIONS.md §9 (только logging-порог slow-запроса, без ограничения); `diesel/QueryExecutor.java`, `diesel/Transaction.java`, `diesel/DatabaseServer.java`, `diesel/concurrency/LockTimeoutManager.java`.
**Проблема.** Ни statement timeout, ни лимит жизни транзакции не enforced: «висящий» запрос из неудачного клиента держит блокировки и память бесконечно; самый длинный путь — ожидание блокировки, у которого есть только lock-timeout, но нет глобального statement-таймаута. В продакшене это главный источник каскадных stuck-сессий.
**Задачи.**
1. `sql.statement.timeout` (0 = off по умолчанию), `sql.tx.max.duration`, per-session/per-role override (`SET STATEMENT_TIMEOUT = '30s'`, `SET IDLE_IN_TRANSACTION_TIMEOUT`).
2. Отмена по таймауту через механизм P5-076: прерывание операторов в безопасных точках (checkCancellation в цикле скана/join/агрегации), транзакция откатывается с явной ошибкой `statement_timeout_exceeded` / `transaction_too_long`.
3. Ожидание блокировки подчиняется statement-timeout (сумма по ожиданиям), логируется граф ожидания в момент отмены (связка с P5-077).
4. Метрики: `statements_cancelled_timeout_total`, `transactions_cancelled_timeout_total`, `longest_active_tx_seconds` (gauge).
5. Тесты: `SELECT` с бесконечным cross join прерывается за timeout ± погрешность; таймаут не роняет сервер и не портит кэши; per-session SET работает.
**Файловые изменения.** `diesel/QueryExecutor.java`, `diesel/Transaction.java`, `diesel/DatabaseServer.java`, парсер (`diesel/QueryParser.java` — SET STATEMENT_TIMEOUT), метрики, тесты.
**Критерии готовности.**
- [ ] Стейтмент, превысивший таймаут, отменяется; клиент получает именованную ошибку.
- [ ] Отмена не оставляет полупримененных изменений (атомарность тестом).
- [ ] Gauge `longest_active_tx_seconds` реагирует на известную долгую транзакцию.

### 76. Отмена запросов по протоколу (Cancel API)
**ID:** P5-076
**Категория:** L. Сервер / отмена
**Приоритет:** HIGH
**Спринт:** 14
**Зависимости:** — (базовый; требуется P5-075, P5-070)
**Источники:** `diesel/DatabaseServer.java`, `diesel/net/WireProtocol.java`, `diesel/net/messages/`, `diesel/LibpqServer.java` (libpq-совместимость: клиент ожидает CancelRequest), `diesel/QueryExecutor.java`.
**Проблема.** У клиента нет способа прервать долгий запрос: только убить соединение (и потерять сессию) или ждать. Протокол libpq подразумевает CancelRequest — сейчас он не поддержан; собственного cancel-сообщения в wire-протоколе нет. Без отмены невозможны ни таймауты (P5-075), ни graceful shutdown (P5-070).
**Задачи.**
1. Канал отмены: `CancelRequest{sessionToken, queryId}` в wire-протоколе и libpq-адаптере; отмена безопасно прерывает запрос в checkpoint-точках операторов (scan, join build/probe, sort, agg) — уже введенных в P5-065.
2. Семантика: запрос завершается ошибкой `query_cancelled`, транзакция НЕ откатывается автоматически (как в PostgreSQL); undo-лог используется для чистого отката частичных изменений DML.
3. Admin API: `POST /api/queries/{queryId}/cancel` и список активных запросов `GET /api/queries` (id, sql-redacted, elapsed, wait-lock) — фундамент для slow-query-аналитики (P5-081).
4. Защита: отменять можно только запросы своей сессии (или роль с привилегией `CANCEL_ANY`).
5. Тесты: конкурентно запущенный долгий запрос отменяется из другого соединения за <1 с; частичный UPDATE не оставляет эффекта; libpq (psycopg2 `conn.cancel()`) работает.
**Файловые изменения.** `diesel/DatabaseServer.java`, `diesel/net/WireProtocol.java`, `diesel/net/messages/`, `diesel/LibpqServer.java`, `diesel/QueryExecutor.java`, Admin API, тесты.
**Критерии готовности.**
- [ ] `conn.cancel()` в psycopg2 останавливает запрос с ошибкой, сервер жив.
- [ ] Активные запросы видны в `/api/queries` с корректным elapsed.
- [ ] Отмена чужой сессии без привилегии запрещена (тест).

### 77. Наблюдаемость блокировок: pg_locks-подобный обзор
**ID:** P5-077
**Категория:** M. Наблюдаемость / блокировки
**Приоритет:** HIGH
**Спринт:** 15
**Зависимости:** — (базовый)
**Источники:** `diesel/concurrency/LockManager.java`, `diesel/concurrency/WaitForGraph.java`, `diesel/concurrency/DeadlockDetector.java`, `diesel/concurrency/LockTimeoutManager.java`, `diesel/ShowTablesQuery.java` (пример SHOW-семейства).
**Проблема.** DeadlockDetector и WaitForGraph существуют, но их состояние невидимо снаружи: при «зависании на блокировках» оператор не может ответить, кто кого ждет, какая строка/таблица contested и сколько времени накапливается ожидание. Разбор инцидентов требует повторного запуска с логами.
**Задачи.**
1. `SHOW LOCKS` / `SELECT * FROM diesel_locks`: держатели и ожидающие (session, tx, mode, target, waited_ms); снапшот wait-for-графа.
2. `SHOW TRANSACTIONS`: активные транзакции (начало, уровень изоляции, длина, удерживаемые блокировки) — фундамент для диагностики long-tx.
3. Метрики: `lock_waits_active`, `lock_wait_time_ms` (histogram), `deadlocks_total`, `top_contended_objects{table}`.
4. Интеграция с deadlock-детектором: при выборе жертвы в метрику и лог пишется срез графа ожидания (объяснение «почему именно эта жертва»).
5. Тесты: смоделированное ожидание (2 сессии, конфликт UPDATE) видится в diesel_locks с корректными waited_ms; разрешение deadlock отражается в метрике и логе.
**Файловые изменения.** `diesel/ShowLocksQuery.java` (новый), `diesel/concurrency/LockManager.java` (снапшот API), `diesel/observability/MetricsRegistry.java`, тесты.
**Критерии готовности.**
- [ ] Реальный lock-конфликт виден в `diesel_locks` в момент ожидания.
- [ ] Deadlock-инцидент оставляет объясняющий срез графа в логе.
- [ ] Histogram lock-wait времени есть в /metrics.

### 78. Memory pressure guard: adaptive eviction и отказ вместо OOM
**ID:** P5-078
**Категория:** N. Ресурсы / память
**Приоритет:** HIGH
**Спринт:** 15
**Зависимости:** P5-065 (spill как выход при давлении)
**Источники:** KNOWN_LIMITATIONS.md §3; `diesel/cache/QueryResultCache.java`, `diesel/QueryCache.java`, `diesel/optimizer/PlanCache.java`, `diesel/Table.java` (in-memory индексы §5), `diesel/executor/`.
**Проблема.** Компоненты, расходующие heap (result cache, plan cache, auto-created in-memory индексы join-колонок, материализации), не координируются: суммарное давление nobody не считает. Единственная реакция на нехватку памяти — OOM JVM (падение всего сервера) вместо деградации.
**Задачи.**
1. `MemoryPressureMonitor`: регулярный срез heap usage (и счетчик зарезервированных байт компонентами); уровни OK/PRESSURE/CRITICAL (`memory.pressure.threshold.*`).
2. LEVEL PRESSURE: evictable-компоненты (result cache → plan cache → auto-indexes LRU) уменьшаются; новые большие материализации принудительно переводятся на spill (P5-065).
3. LEVEL CRITICAL: отклонение новых «тяжелых» запросов ошибкой `memory_pressure` (с повтором позже) вместо OOM; WARN в лог и метрику.
4. Метрики: `memory_pressure_level`, `heap_used_bytes`, `cache_evicted_bytes_total`, `queries_rejected_memory_total`.
5. Тесты: искусственное давление (малый -Xmx + нагрузка) приводит к eviction и отказу новых запросов, но сервер продолжает обслуживать легкие запросы; восстановление после снятия давления.
**Файловые изменения.** `diesel/executor/MemoryPressureMonitor.java` (новый), `diesel/cache/QueryResultCache.java`, `diesel/QueryCache.java`, `diesel/optimizer/PlanCache.java`, `diesel/Table.java` (evictable auto-index), тесты.
**Критерии готовности.**
- [ ] При давлении сервер деградирует (evict/spill/reject), а не падает по OOM.
- [ ] Легкие запросы продолжают выполняться в PRESSURE-режиме.
- [ ] Счетчики eviction и отказов видны в /metrics.

### 79. Health-проверки глубины: disk, WAL backlog, replication lag
**ID:** P5-079
**Категория:** M. Наблюдаемость / health
**Приоритет:** HIGH
**Спринт:** 15
**Зависимости:** P5-072 (валидность WAL-состояния), P5-074 (backup verdict); дополняет P5-056 (k8s-манифесты)
**Источники:** `diesel/HealthSupport.java`, `diesel/observability/HealthCheck.java`, `LivenessCheck.java`, `ReadinessCheck.java`, `HealthJson.java`, `diesel/wal/WALArchiver.java`, `diesel/replication/FailoverManager.java`.
**Проблема.** Liveness/readiness есть, но проверяют «процесс жив», а не «готов обслуживать»: переполненный диск, забитая WAL-очередь, отставший standby или невалидный последний бэкап не влияют на readiness — оркестратор считает Pod здоровым до последнего мгновения.
**Задачи.**
1. Readiness-проверки: `disk_space` (свободно > `health.disk.min.bytes` на data-dir и wal-dir), `wal_backlog` (непримененные/неархивированные сегменты < порога), `replication_lag` (lag LSN/время, для standby — отставание < порога), `backup_verified` (последний drill успешен, опционально).
2. Liveness оставить дешевым (thread-liveness + heartbeat), все тяжелые проверки — в readiness с кэшем результата (интервал `health.check.interval`).
3. Единый JSON `/health`: `status`, каждый чек `{name, ok, value, threshold, detail}`; HTTP-коды 200/503 согласованы с k8s-ожиданиями.
4. Метрики-дубли: `health_check_failed_total{name}`.
5. Тесты: подмена data-dir на заполненный (маленький tmpfs) переводит readiness в 503; лаг реплики отражается; кэш проверок не генерирует CPU-спайков.
**Файловые изменения.** `diesel/observability/ReadinessCheck.java`, `diesel/observability/HealthJson.java`, `diesel/HealthSupport.java`, `diesel/ConfigKeys.java`, тесты.
**Критерии готовности.**
- [ ] Переполненный диск переводит readiness в 503 за <1 интервала проверки.
- [ ] k8s-проба (liveness vs readiness) документирована и покрыта тестом кодов ответа.
- [ ] Отставание standby видится в /health и /metrics.

### 80. OpenTelemetry-трейсинг запросов
**ID:** P5-080
**Категория:** M. Наблюдаемость / трейсинг
**Приоритет:** HIGH
**Спринт:** 15
**Зависимости:** P5-082 (общий реестр метрик — не блокер, но согласованный)
**Источники:** `diesel/observability/TraceStore.java`, `diesel/QueryProfiler.java`, `diesel/observability/MetricsHttpServer.java`, `diesel/net/WireProtocol.java` (передача trace-context от клиента).
**Проблема.** TraceStore хранит трейсы локально и в изоляции: нет экспорта в стандартный бэкенд, нет распределенного контекста (traceparent от драйвера/приложения), span-и не покрывают стадии выполнения (parse→plan→execute→commit). Поиск «куда ушла задержка» между приложением и БД невозможен.
**Задачи.**
1. Span-модель: корневой span на query (с контекстом traceparent из wire/libpq), дочерние — parse, plan, execute (по операторам верхнего уровня), WAL fsync, commit.
2. Экспортер OTLP (gRPC/HTTP) — зависимость только в опциональном модуле, ядро не тянет SDK (gating как в Arrow-серии P5-020); fallback: локальный ring-buffer TraceStore сохраняется.
3. Sampling: `otel.sampling.ratio`, AlwaysOn для медленных (`otel.always.sample.slow.ms`).
4. Скрытие данных: sql-атрибут проходит redaction (связка с P5-014).
5. Тесты: запрос с traceparent создает связный трейс; экспорт в fake-коллектор (in-process) содержит все стадии; выключенный OTel не добавляет overhead (профиль).
**Файловые изменения.** `diesel/observability/TraceStore.java`, `diesel/observability/otlp/` (новый модуль), `diesel/QueryProfiler.java`, `diesel/net/WireProtocol.java`, `diesel/LibpqServer.java`, `pom.xml` (optional scope), тесты.
**Критерии готовности.**
- [ ] Трейс запроса виден со всеми стадиями и связью с клиентским traceparent.
- [ ] OTel выключен → нулевой overhead за порогом погрешности (замер).
- [ ] SQL в атрибутах redacted.

### 81. Slow-query log v2: план, бинды, redaction, ring buffer
**ID:** P5-081
**Категория:** M. Наблюдаемость / диагностика
**Приоритет:** HIGH
**Спринт:** 15
**Зависимости:** P5-015 (метрика длительности), P5-080 (трейс-id в записи)
**Источники:** KNOWN_LIMITATIONS.md §9; `diesel/QueryProfiler.java`, `diesel/ExplainQuery.java`, `diesel/logging/`, `diesel/observability/PlanNode.java`.
**Проблема.** Slow-порог пишет только строку в лог: без плана, без биндов, без связи с метриками. Разбор «почему было медленно в 14:32» требует воспроизведения вручную. Нет кольцевого буфера последних медленных запросов для Admin API.
**Задачи.**
1. Запись slow-query события: время, длительность, redacted SQL + бинды, план (EXPLAIN-эквивалент), стадии (из P5-080), trace-id, wait-lock срез (P5-077), spill-инфо (P5-065).
2. Кольцевой буфер `slow_query.ring.size` (по умолчанию 1000) + `GET /api/slow-queries` и экспорт в файл формата JSONL с ротацией.
3. Два порога: `slow.query.threshold.ms` (лог) и `slow.query.detailed.threshold.ms` (с планом, чтобы не собирать планы для всех).
4. Отдельный канал отмены по порогу не требуется — связь с P5-075 таймаутами только через события отмены (тоже попадают в буфер).
5. Тесты: медленный запрос попадает в буфер с планом и биндами; бинды с секретами redacted; ring не растет бесконечно.
**Файловые изменения.** `diesel/QueryProfiler.java`, `diesel/observability/SlowQueryRing.java` (новый), Admin API, `diesel/logging/`, тесты.
**Критерии готовности.**
- [ ] Slow-событие содержит план и redacted-бинды.
- [ ] Ring-buffer ограничен и читается через Admin API.
- [ ] Сбор планов не замедляет быстрые запросы (пороговое разделение, замер).

### 82. Полнота Prometheus-метрик: p50/p95/p99, кэши, WAL, cache hit ratio
**ID:** P5-082
**Категория:** M. Наблюдаемость / метрики
**Приоритет:** HIGH
**Спринт:** 15
**Зависимости:** P5-015 (метрика длительности — источник histogram)
**Источники:** `diesel/observability/MetricsRegistry.java`, `PrometheusExporter.java`, `Histogram.java`, `Gauge.java`, `Counter.java`, `diesel/cache/QueryResultCache.java`, `diesel/wal/WALManager.java`.
**Проблема.** Каркас метрик есть, но покрытие неполно: у Histogram отсутствуют перцентили (p50/p95/p99), не экспортируются hit/miss ratio кэшей (result cache, plan cache, page cache), состояние WAL (сегментов, backlog, fsync latency) и per-table статистика. SRE-дашборд (dashboards/) построить не на чем.
**Задачи.**
1. Histogram → гистограмма с buckets + `quantile`-вычисление (p50/p95/p99) для: query duration, statement execution, WAL fsync, lock wait, connection acquisition.
2. Стандартный набор: `db_cache_hit_ratio{cache=...}`, `wal_segments_total/backlog`, `wal_fsync_latency_ms`, `rows_read_total/rows_written_total` per-table, `prepared_statements_active`, `sessions_active{state}`.
3. Согласование имен с Prometheus-конвенциями (snake_case, unit-suffixes) и обновление существующих дашбордов dashboards/.
4. Защита кардинальности: per-table метрики только для таблиц из `metrics.table.whitelist` (иначе label explosion).
5. Тесты: scrape /metrics содержит все обязательные семейства (контрактный тест); p99 вычисляется корректно на эталонных данных; whitelist ограничивает кардинальность.
**Файловые изменения.** `diesel/observability/Histogram.java`, `MetricsRegistry.java`, `PrometheusExporter.java`, источники событий (cache/WAL), `dashboards/`, тесты.
**Критерии готовности.**
- [ ] Контрактный тест фиксирует полный список метрик-семейств.
- [ ] p50/p95/p99 доступны для всех перечисленных гистограмм.
- [ ] Дашборд из dashboards/ отображает новые семейства (скриншот/JSON обновлен).

### 83. Brute-force protection и жизненный цикл сессий
**ID:** P5-083
**Категория:** O. Безопасность / auth
**Приоритет:** HIGH
**Спринт:** 16
**Зависимости:** — (базовый; дополняет P5-004 — legacy-порт, и P5-019 — secrets)
**Источники:** `diesel/security/Authenticator.java`, `SessionToken.java`, `Session.java`, `PrivilegeCache.java`, `UserStore.java`, KNOWN_LIMITATIONS.md §14 (legacy port без auth, RBAC limits).
**Проблема.** Аутентификация принимает неограниченное число попыток (brute-force бесплатен), токены сессий не имеют времени жизни и отзывов (logout/компрометация не остановит сессию до разрыва соединения), парольная политика отсутствует. Для «production-ready» БД с сетевым портом это базовый набор.
**Задачи.**
1. Rate limiting: `auth.max.attempts` за `auth.attempt.window` на (user, source-ip); превышение — блокировка `auth.lockout.duration` + WARN и метрика `auth_failed_total{reason}`.
2. Токены сессий: expiry (`session.token.ttl`), отзыв (`ALTER USER ... REVOKE SESSIONS` / Admin API), пере-аутентификация после смены пароля; PrivilegeCache инвалидируется при изменении ролей.
3. Password policy: минимальная длина/сложность (опционально, конфиг), хэш-параметры вынесены в конфиг (cost PasswordHasher) с миграцией при смене.
4. Тесты: 6-я неверная попытка блокирует вход на заданное окно; отозванный токен убивает активную сессию; смена пароля инвалидирует старые сессии и кэш привилегий.
**Файловые изменения.** `diesel/security/Authenticator.java`, `SessionToken.java`, `Session.java`, `PrivilegeCache.java`, парсер (`ALTER USER` расширения), тесты.
**Критерии готовности.**
- [ ] Brute-force из теста блокируется по порогу; успешный вход после блокировки работает.
- [ ] Отзыв сессии действует немедленно (активное соединение закрыто).
- [ ] Все события auth попадают в audit (P5-084) с ip и причиной.

### 84. Audit log durability: async + rotation + hash-chain
**ID:** P5-084
**Категория:** O. Безопасность / аудит
**Приоритет:** HIGH
**Спринт:** 16
**Зависимости:** P5-083 (события auth — часть потока)
**Источники:** KNOWN_LIMITATIONS.md §15; `diesel/security/AuditLogger.java`, `AuditBackend.java`, `AuditRecord.java`, `diesel/logging/`.
**Проблема.** Аудит пишется без гарантий: ротация и долговечность не специфицированы, поток можно подделать или потерять при падении (async без барьера), выборка событий для расследования ограничена grep. Для compliance-сценариев этого мало.
**Задачи.**
1. Два режима: `audit.mode = sync|async` (async с флашем по барьеру и `audit.flush.interval`; sync — для `audit.always.sync.categories` = auth, ddl, grant).
2. Ротация: размер/время + сжатие закрытых файлов (zstd, через существующий CompressionFactory); retention `audit.retention.days`.
3. Tamper-evident: hash-chain (каждая запись включает хэш предыдущей) + периодический checkpoint-хэш в отдельный файл; верификатор `DieselAuditVerify`.
4. Запросы: `SELECT * FROM diesel_audit WHERE ts > ... AND category = ...` (системное представление с пагинацией).
5. Тесты: падение сервера в async-режиме не теряет sync-категории; цепочка детектирует удаление/изменение записи; ротация не теряет события на границе.
**Файловые изменения.** `diesel/security/AuditLogger.java`, `AuditBackend.java`, `diesel/security/audit/` (chain-верификатор), `diesel/ConfigKeys.java`, тесты.
**Критерии готовности.**
- [ ] Верификатор подтверждает целостность корректного лога и ловит подмену.
- [ ] Sync-категории переживают crash без потерь (crash-тест).
- [ ] Ротация и retention работают по конфигу; сжатые файлы читаются верификатором.

### 85. Онлайн-ALTER hardening: progress, lock timeout, cancel
**ID:** P5-085
**Категория:** P. Схема / онлайн-операции
**Приоритет:** HIGH
**Спринт:** 16
**Зависимости:** P5-076 (отмена), P5-077 (видимость блокировок)
**Источники:** KNOWN_LIMITATIONS.md §17–§19; `diesel/AlterTableCopyAlgorithm.java`, `diesel/AlterTableAddColumnQuery.java`, `diesel/AlterTableDropColumnQuery.java`.
**Проблема.** ALGORITHM=COPY копирует таблицу в фоне, но у операции нет: прогресса (сколько копировано), lock-timeout (DDL вечно ждет блокировку читателей), отмены (запущенный COPY нельзя остановить без потери работы) и предсказуемой паузы записи. Долгий ALTER на большой таблице — черный ящик.
**Задачи.**
1. Прогресс: `ALTER`-джоба публикует `{table, phase, rows_copied, rows_total, eta, last_write_pause_ms}` в `diesel_alter_progress` + `GET /api/alter-jobs`.
2. Lock-политика: `ALTER ... LOCK_TIMEOUT '10s'` и глобальный `ddl.lock.timeout`; не acquired — операция отменяется до начала копирования (без полусделанной работы).
3. Cancel: `ALTER CANCEL <jobId>` останавливает копирование в безопасной точке с полным undo (по образцу DropIndexUndo) — таблица остается в исходном виде.
4. Регулирование записи: batch-pause между копируемыми партиями (`alter.copy.throttle`) — не блокировать writer дольше N мс за раз.
5. Тесты: прогресс монотонен и завершается 100%; cancel в середине копирования возвращает таблицу к исходному состоянию; lock-timeout не оставляет мусорных файлов.
**Файловые изменения.** `diesel/AlterTableCopyAlgorithm.java`, `diesel/QueryParser.java` (LOCK_TIMEOUT/CANCEL), Admin API, тесты.
**Критерии готовности.**
- [ ] Прогресс ALTER виден через API в реальном времени (тест с 100k строк).
- [ ] Отмена посреди COPY не повреждает таблицу (data-equality тест).
- [ ] Занятая читателями таблица не приводит к вечно ждущему ALTER.

### 86. Multi-page catalog
**ID:** P5-086
**Категория:** Q. Хранение / каталог
**Приоритет:** HIGH
**Спринт:** 16
**Зависимости:** — (базовый; форматная миграция по образцу v10/v11/v12-прецедентов)
**Источники:** KNOWN_LIMITATIONS.md §21 (multi-page catalog); `diesel/Table.java` (сериализация схемы), `diesel/Database.java` (загрузка каталога), `diesel/schema/`.
**Проблема.** Каталог (описание всех таблиц/колонок/индексов) живет в ограниченном наборе страниц: очень большое число таблиц/колонок (сценарий мультитенантности, TenantStore) упирается в лимит формата, а загрузка каталога целиком замедляет старт.
**Задачи.**
1. Многостраничный каталог: каталог-файл как последовательность страниц с индексом-оглавлением (btree по имени таблицы), формат v13 с обратной совместимым чтением v11/v12.
2. Ленивая загрузка: при старте читается оглавление; полная схема таблицы — при первом обращении (кэш с eviction по P5-078).
3. Компактация каталога: пересборка файла при фрагментации (после DROP таблиц) — фоновая или при старте.
4. Метрики: `catalog_pages`, `catalog_size_bytes`, `catalog_lazy_loads_total`, время старта.
5. Тесты: 5000 таблиц × 50 колонок создаются, переживают restart, стартовое время растет сублинейно; старый формат читается без миграции-обрыва.
**Файловые изменения.** `diesel/Table.java` (сериализация v13), `diesel/schema/CatalogFile.java` (новый), `diesel/Database.java`, `diesel/ConfigKeys.java`, тесты.
**Критерии готовности.**
- [ ] 5000-таблицный каталог стартует и работает; restart идемпотентен.
- [ ] Каталог v11/v12 открывается без ручной миграции (compat-тест).
- [ ] Стартовое время не деградирует квадратично (замер с утверждением).

### 87. Parallel sort / top-N ORDER BY + LIMIT pushdown в индекс
**ID:** P5-087
**Категория:** R. Скорость / сортировка
**Приоритет:** HIGH
**Спринт:** 17
**Зависимости:** P5-065 (spill-инфраструктура), executor/parallel как база
**Источники:** `diesel/executor/parallel/`, `diesel/executor/RowBatchAdapter.java`, `diesel/optimizer/ParallelCostModel.java`, `diesel/optimizer/IndexScanPath.java`.
**Проблема.** `ORDER BY ... LIMIT n` сортирует все строки (quicksort/mergesort целиком), хотя top-N требует heap размера n; параллельные планы не распространяются на сортировку; LIMIT при подходящем индексе не устраняет Sort-оператор. Три независимых ускорения на самом частотном OLTP-паттерне (свежая страница комментариев/последние заказы).
**Задачи.**
1. Top-N heapsort: оператор Sort с LIMIT n держит heap размера n (сложность O(M log n) вместо O(M log M)) + spill-aware (heap в памяти, runs на диск при M >> heap).
2. Parallel sort: разбиение входа на N партиций, параллельная локальная сортировка, merge — при `max.parallel.workers > 1` и оценке входа выше порога (согласовать с ParallelCostModel).
3. LIMIT pushdown: если ORDER BY префиксно покрыт индексом — index-scan с ранним выходом (LIMIT строк), Sort исключается из плана.
4. Тесты: эквивалентность результатов (в т.ч. ties — стабильность детерминирована), план-структура (Sort отсутствует), замеры: top-10 из 10M — ≥10× быстрее полного sort; parallel sort на 4 workers — ≥2.5×.
**Файловые изменения.** `diesel/executor/` (SortOperator/top-N), `diesel/executor/parallel/`, `diesel/optimizer/ParallelCostModel.java`, `diesel/optimizer/IndexScanPath.java`, тесты.
**Критерии готовности.**
- [ ] `ORDER BY col DESC LIMIT 10` по индексу — план без Sort, время суб-мс на 10M строк.
- [ ] Топ-N без индекса — heap-алгоритм, память O(n), эквивалентность результата.
- [ ] Parallel sort масштабируется по заявленной модели (замер 1/2/4 workers).

### 88. Stats-aware plan cache: invalidation и feedback loop
**ID:** P5-088
**Категория:** R. Скорость / планировщик
**Приоритет:** HIGH
**Спринт:** 17
**Зависимости:** — (базовый)
**Источники:** `diesel/optimizer/PlanCache.java`, `PlanCacheKey.java`, `PlanFeedback.java`, `PlanFeedbackStore.java`, `RuntimeStatisticsCollector.java`, `StatisticsCollector.java`, `AnalyzeTableQuery.java`; инцидент 3.6.51 (инвалидация result cache при standby-apply — смежная проблема согласованности кэшей).
**Проблема.** План-кэш закэшированный план не знает, что статистика изменилась: после массового INSERT/DELETE или ANALYZE план становится ложным (seq-scan вместо index и наоборот), но продолжает использоваться. PlanFeedbackStore собирает обратную связь, но не влияет на инвалидацию. Результат — «запрос был быстрым вчера, медленный сегодня» без изменения кода.
**Задачи.**
1. Версионирование статистики: у каждой таблицы `statsVersion`, инкремент при ANALYZE и по порогу изменения cardinality (RuntimeStatisticsCollector); PlanCacheKey включает версии задействованных таблиц.
2. Авто-invalidation: изменение statsVersion → сброс планов этой таблицы (с счетчиком `plan_cache_invalidated_total{reason}`).
3. Feedback loop: если исполненный план отклонился от оценки более чем в K раз (rows estimated vs actual, N подряд) — план помечается «suspect» и пере-планируется; событие в slow-query-канал.
4. Инвалидация при DDL (ALTER/DROP/TRUNCATE) и при standby-apply (по образцу фикс-а 3.6.51 для result cache).
5. Тесты: после массового INSERT план меняется без ручного вмешательства; feedback-механизм ловит расхождение оценки (синтетическая статистика); hit-ratio кэша не проседает при неизменных данных.
**Файловые изменения.** `diesel/optimizer/PlanCache.java`, `PlanCacheKey.java`, `PlanFeedbackStore.java`, `RuntimeStatisticsCollector.java`, `diesel/Table.java` (statsVersion), тесты.
**Критерии готовности.**
- [ ] Смена статистики инвалидирует зависимые планы (тест с переворотом селективности).
- [ ] Suspect-план пере-планируется автоматически; событие видно в метриках.
- [ ] Стабильный workload не генерирует лишних инвалидаций (counter ~0).

### 89. Parse-cache prepared statements + protocol batching
**ID:** P5-089
**Категория:** R. Скорость / протокол
**Приоритет:** HIGH
**Спринт:** 17
**Зависимости:** — (базовый)
**Источники:** `diesel/PreparedStatement.java`, `diesel/PrepareMessage.java`, `diesel/ExecutePreparedMessage.java`, `diesel/SqlLexer.java`, `diesel/QueryParser.java` (сейчас есть `QueryParser.java.bak` — парсинг самый дорогой CPU-этап коротких запросов), `diesel/net/WireProtocol.java`, `diesel/BatchQuery.java`.
**Проблема.** Короткие OLTP-запросы тратят значимую долю времени на лексический разбор и парсинг; prepared statements есть в протоколе, но parse-результат переиспользуется только при явном Prepare (клиенты часто этого не делают), а пакетное исполнение (BatchQuery) не пайплайнит сообщения по сети (round-trip на каждый).
**Задачи.**
1. Серверный parse-cache: LRU `(sql-hash, schema-version) → parsed AST/plan-template` для неподготовленных запросов тоже; инвалидация по DDL (schema-version, связка с P5-088) и по invalidate из CacheInvalidator.
2. Расширить использование существующего `PreparedStatement`: unknown-типы параметров резолвятся на Execute (отложенная привязка), чтобы клиентские пулы без Prepare получали тот же путь.
3. Batch pipelining: BatchQuery исполняет пакет без round-trip на стейтмент (потоковая обработка с частичными ошибками `continueOnError` опционально); лимит пакета и защита от «гигантских» пакетов.
4. Метрики: `parse_cache_hit_ratio`, `parse_time_ms` (histogram), `batch_roundtrips_saved_total`.
5. Тесты: эквивалентность результатов pipelined-батча и поштучного исполнения (включая порядок ошибок); parse-cache ускоряет повторный короткий запрос (замер ≥30%); DDL инвалидирует кэш.
**Файловые изменения.** `diesel/QueryParser.java` (кэш-обертка), `diesel/PreparedStatement.java`, `diesel/BatchQuery.java`, `diesel/net/WireProtocol.java`, `diesel/LibpqServer.java`, тесты.
**Критерии готовности.**
- [ ] Повторный короткий запрос не проходит полный парсинг (метрика hit-ratio).
- [ ] Батч из 1000 INSERT исполняется за один round-trip (замер).
- [ ] DDL между запросами дает корректную инвалидацию (нет устаревших планов).

### 90. Детерминизация CI: virtual clock, flake-quarantine, timing-профиль
**ID:** P5-090
**Категория:** S. CI / тесты
**Приоритет:** HIGH
**Спринт:** 18
**Зависимости:** — (базовый)
**Источники:** Реальная история CI: 3.6.50 «Fix RotationTest writer-latency assertion», 3.6.53 «harden DelimitedIoPerfTest baseline (best-of-5, 0.25 ratio bound)», 3.6.56 «harden Truncate timing assertions (best-of-5/3, CI-aware bound)», 3.6.62 «TdeTest tamper test flaky 1/256» — паттерн повторяется: timing-утверждения ломаются на загруженных раннерах.
**Проблема.** Каждая отдельная «поломка CI» чинится ad-hoc (best-of-N, ослабление порога). Системной политики нет: тесты зависят от wall-clock, реального fsync, свободного CPU раннера; flaky-тесты продолжают собираться по одному инциденту за раз и тратить время.
**Задачи.**
1. Инвентаризация timing-тестов: пометить категорией `@TimingSensitive`; для них единая утилита `TimingAssert` (best-of-N, CI-коэффициент нагрузки, auto-skip в overloaded-среде) — заменить индивидуальные хаки 3.6.50/53/56.
2. Virtual clock: инъектируемый TimeSource для компонентов (таймауты, ротация, чекпойнт-расписание, idle-сессии) — тесты таймаутов идут на виртуальном времени (мс вместо минут).
3. Flake-quarantine: тест, упавший 2 раза за 30 дней (журнал CI), автоматически помечается quarantine-меткой (отдельный job, не блокирует merge), заведение issue автоматически.
4. Стресс-профиль: `make test-stress` — повтор N раз подряд случайных подмножеств (поймать зависящие от порядка и гонки) — обязательный перед release.
5. Тест-критерий: количество ad-hoc «harden timing» коммитов снижается (цель — 0 за спринт); suite stable 10 повторов подряд на CI.
**Файловые изменения.** `src/test/java/diesel/testkit/TimingAssert.java` (новый), `TimeSource`-инъекция в `diesel/recovery/*`, `diesel/wal/*`, `diesel/DatabaseServer.java`, `.github/workflows/`, Makefile.
**Критерии готовности.**
- [ ] `make test-stress` green 10 прогонов подряд на CI-раннере.
- [ ] Все timing-утверждения проходят через TimingAssert (grep-тест запрещает raw-сравнения времени).
- [ ] Механизм quarantine продемонстрирован на искусственно flaky-тесте.

---

## Этап 13 — Apache Parquet storage (Sprint 12, HIGH; серия из 10 промптов по образцу серии Arrow P5-020..029)

> **Решение (2026-12-20):** полная серия `storage.type = parquet` вместо interop-only варианта. Parquet дополняет Arrow там, где Arrow слаб: экосистема interchange (Spark/DuckDB/Hive/Trino/пretty much любой аналитический стек) и встроенные row-group статистики в footer (P5-096/099). Вариант 3 из `Roadmap_Parquet_Stage1.md` (`WITH (storage_format='PARQUET')`) закрывается P5-100.
> **Конвенции серии:** новый `storage.type = parquet`; расширение `.parquet` (`data/parquet/<NAME>.parquet` + sidecar-файлы по образцу AVRO/Arrow); гейт тестов через `@StorageType("parquet")`/`StorageTypeCondition`; профиль `make test-storage-parquet`; каждый промпт серии не ломает другие 5 форматов (все существующие storage-тесты green).
> **Ключевой риск (фиксируется в P5-091):** зависимость parquet-hadoop тянет Hadoop-стек — минимизировать транзитивы (писать против `OutputFile`/`InputFile` API, без hadoop-конфигов), следить за fat-jar (P5-031) и GraalVM native (P5-036 — hadoop-классы под вопросом, ограничение задокументировать). Запись Parquet дороже Arrow IPC — писать только на flush/compaction, OLTP-мутации через дельты (P5-094).

### 91. Parquet storage: фундамент (зависимость + skeleton + gating)

**ID:** P5-091
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** — (базовый серии)
**Источники:** `Roadmap_Parquet_Stage1.md` (варианты 1/3, устарели структурно — таблицы `tables/<name>/data.parquet` не совпадают с текущей архитектурой; переработать под `data/parquet/`); образец внедрения: Arrow-серия (P5-020..029), AVRO (`diesel/storage/avro/`).

**Проблема.** Шестой формат хранения (колоночный Apache Parquet) отсутствует: нет interchange с аналитической экосистемой (Spark/DuckDB/Hive) и встроенных column-статистик; векторизованный исполнитель и колоночный Arrow-путь не имеют Parquet-партнёра для обмена данными с внешними инструментами.

**Задачи.**
1. Зависимости Maven: `org.apache.parquet:parquet-common`/`parquet-column` (+ `parquet-hadoop` для `ParquetFileWriter`/`ParquetFileReader`); минимизировать транзитивы hadoop-common через exclusions — писать против `OutputFile`/`InputFile` (API parquet ≥1.11), без `Configuration`/`Path` hadoop. Jackson — уже есть/добавить для метаданных. Scope — по решению (main, если размер jar приемлем; иначе optional-классификатор, как обсуждалось в P5-030).
2. Skeleton по образцу Arrow/AVRO: `diesel/storage/parquet/{ParquetRowStorage, ParquetSchemaManager, ParquetQueryExecutor}.java`; `storage.type = parquet` принимается в `ConfigLoader`/`StorageTypeCondition`; файлы `data/parquet/<NAME>.parquet` + `data/parquet/<NAME>.schema.json` (sidecar-метаданные каталога по образцу AVRO/Arrow).
3. Gating: `@StorageType("parquet")` на новых тест-классах; `StorageTypeCondition` принимает "parquet"; maven-профиль `storage-parquet` (`diesel.storage.type=parquet`).
4. Минимальный lifecycle: create table (parquet) → insert 10 строк → restart → select — на in-memory модели (persist — P5-093; здесь — путь кода + registry).
5. Риски — зафиксировать в `docs/storage/parquet.md`: (а) fat-jar P5-031 — hadoop-транзитивы (проверить размер и exclusions); (б) GraalVM native P5-036 — hadoop-классы в native под вопросом (задокументировать ограничение «parquet-формат в native — по факту проверки»); (в) запись Parquet дороже Arrow IPC — write-path только на flush/compaction, дельты — P5-094.
6. Тесты: `ParquetStorageSmokeTest` (@StorageType("parquet")) — lifecycle выше; негатив: неизвестный `storage.type` → внятная ошибка.

**Файловые изменения.**
- `pom.xml`, `diesel/storage/parquet/*` (новые), `ConfigLoader.java`, `diesel/StorageType.java`/`StorageTypeCondition.java`, `diesel/Table.java` (routing), тесты `ParquetStorageSmokeTest`.

**Критерии готовности.**
- [ ] `-Ddiesel.storage.type=parquet` поднимает движок; smoke-тест 10 строк round-trip.
- [ ] Другие 5 форматов не затронуты (`make test` fast green).
- [ ] Документ рисков (hadoop-транзитивы, native, write-стоимость) создан.

---

### 92. Parquet: маппинг SQL-типов → Parquet Schema

**ID:** P5-092
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** Часть 2 от P5-091
**Источники:** Образец: `ArrowSchemaManager` (P5-021), `AvroTypeMapper` (DECIMAL-фикс из P5-059).

**Проблема.** Без формальной схемы-маппинга каждый следующий промпт серии изобретает свои конверсии; Parquet-типы (logical types, repetition) надо зафиксировать сразу.

**Задачи.**
1. Матрица маппинга SQL→Parquet: VARCHAR→BINARY+UTF8, BOOLEAN→BOOLEAN, INT/SMALLINT/BYTE→INT32, BIGINT→INT64, FLOAT/DOUBLE→FLOAT/DOUBLE, DECIMAL→DECIMAL(p,s) logical type (p,s из заявленных модификаторов колонки — синергия с P5-059; bare DECIMAL → без logical type, документировать), DATE→INT32+DATE, TIMESTAMP→INT64+TIMESTAMP(millis/micros, UTC), UUID→FIXED_LEN_BYTE_ARRAY(16), BINARY/VARBINARY→BINARY. Repetition: OPTIONAL/REQUIRED = NULL-флаг столбца (NOT NULL → REQUIRED).
2. Не-маппируемые типы: внятная ошибка на CREATE TABLE с parquet-форматом (перечень в `docs/storage/parquet-types.md`); JSONB→BINARY+UTF8 (текст) — задокументировать.
3. Схема-файл: `.schema.json` sidecar — источник истины при загрузке (по образцу AVRO/Arrow); рассинхрон parquet-schema vs SQL-каталога → ошибка загрузки с описанием.
4. Тесты: все SQL-типы × insert/select round-trip; NOT NULL → REQUIRED; рестарт по sidecar-схеме; Avro-параллель — decimal(10,2) round-trip.

**Файловые изменения.**
- `diesel/storage/parquet/ParquetSchemaManager.java` (реализация), `docs/storage/parquet-types.md`, тесты `ParquetSchemaMappingTest`.

**Критерии готовности.**
- [ ] Round-trip всех маппируемых типов green (матрица-тест).
- [ ] Non-маппируемый тип → ошибка CREATE, не молчаливое искажение.
- [ ] DECIMAL(p,s) пишется с заявленной точностью (не фиксированная (38,18), как старый Avro-гэп).

---

### 93. Parquet: полная запись/чтение row groups (atomic write)

**ID:** P5-093
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** Часть 3 от P5-091/092
**Источники:** Образец: `ArrowRowStorage` IPC-запись (P5-022), `AtomicFileWriteTest` (delimited).

**Проблема.** Persist-путь: без whole-file записи через `AtomicFileWriter`-паттерн crash во время записи оставит невалидный `.parquet`-файл; без row-group батчинга запись будет построчной (медленно).

**Задачи.**
1. Write: таблица → column-batches → `ParquetFileWriter` (row-group по `parquet.row.group.rows` строк, default 128k, конфигурируемо; footer) → временный файл → atomic rename (по образцу существующего atomic-писателя); coalesced-persist (flusher `diesel-persist-flusher`) поддерживает parquet-таблицы.
2. Load: `ParquetFileReader` (валидация magic/footer/схемы vs sidecar) → rows в `Table.rows` (in-memory модель неизменна на этом этапе; column-pruning на чтении — P5-096).
3. Crash-consistency: kill-симуляция в середине записи → старый файл валиден (rename-атомарность); повреждённый footer → внятная ошибка загрузки.
4. Массовые тесты: 100k строк write/load — время в бенчмарк-лог (не гейт), память bounded (row-group батчинг, без полной материализации).
5. Тесты: `ParquetAtomicWriteTest`, `ParquetCrashRecoveryTest`, интеграция с persist-flusher (burst INSERT → один rewrite).

**Файловые изменения.**
- `diesel/storage/parquet/ParquetRowStorage.java` (write/load), интеграция в `Table.saveToFileDebounced`-путь, тесты.

**Критерии готовности.**
- [ ] Crash в середине записи не ломает загрузку (регресс-тест).
- [ ] 100k строк load < разумного бюджета (зафиксировать в docs, не в гейтах).
- [ ] `make test` green.

---

### 94. Parquet: дельта-записи (ParquetDeltaManager)

**ID:** P5-094
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** Часть 4 от P5-093
**Источники:** Образец: `ArrowDeltaManager` (P5-023), `JsonlDeltaManager` (o2_prompts JSONL-5..7).

**Проблема.** Whole-file rewrite Parquet на каждую мутацию — O(N) на INSERT (и дороже, чем у Arrow из-за footer/encoding); без delta-пути parquet-формат неприменим к OLTP-паттерну.

**Задачи.**
1. `ParquetDeltaManager`: append-журнал мутаций (`data/parquet/<NAME>.parquetdelta`) с записями INSERT(rowId,row)/UPDATE/DELETE(rowId), CRC на запись; IdentityHashMap-строка→базовый rowId (JSONL-5 образец) для O(1) удаления.
2. Apply при load: базовый `.parquet` + replay delta (вставки по rowId, tombstone на delete); compaction-политика: при `deltaCount > N` или `deltaSize > M` — merge в новый `.parquet` (two-pointer compaction, JSONL-7 образец), фоновый job по образцу compact().
3. Взаимодействие: transactional rollback — delta-записи отката (undo-marker по образцу BulkLoader), restart по всем кейсам (коммит/роллбек/неполная запись delta — tail CRC отбрасывает).
4. Тесты: 10k INSERT → один файл-rewrite максимум (счётчик compaction); DELETE O(1) (регресс по JSONL-6 образцу); crash в delta-записи; compaction идемпотентен.

**Файловые изменения.**
- `diesel/storage/parquet/ParquetDeltaManager.java` (новый), `ParquetRowStorage.java` (routing write path), тесты `ParquetDeltaTest`.

**Критерии готовности.**
- [ ] INSERT-паттерн не переписывает базовый файл каждую мутацию (доказано счётчиком).
- [ ] Crash в delta → корректный load (tail-cut).
- [ ] `make test` + storage-parquet профиль green.

---

### 95. Parquet: ParquetIndexManager (inverse map + posting lists)

**ID:** P5-095
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** Часть 5 от P5-094
**Источники:** Образец: `ArrowIndexManager` (P5-024), `JsonlIndexManager` (o2_prompts JSONL-2..4).

**Проблема.** Без индекс-менеджера parquet-таблицы не поддерживают CREATE INDEX/JOIN-по-индексу наравне с другими форматами (фича-паритет обязательный критерий нового хранилища).

**Задачи.**
1. `ParquetIndexManager`: по образцу JSONL/Arrow — inverse `rowId→position` map (O(log n) update вместо O(n) shift), `LinkedHashSet<Long>` posting lists (O(1) remove), `beginBulkUpdate()/endBulkUpdate()` для BULK/COPY (отложенная переиндексация). Если общий base с JsonlIndexManager не извлечён в P5-024 — извлечь здесь.
2. Персистентность индексов: sidecar-файлы по образцу существующих (`<NAME>.idx`), восстановление при load; unique-индексы — enforcement через тот же путь, что и у JSONL/Arrow.
3. Тесты: паритет-тест «CREATE INDEX на parquet-таблице» — SELECT по индексу = результат по scan (multiset); 10k INSERT с индексом — время O(n log n) (микробенчмарк-критерий, не гейт); DELETE O(1)-регресс; unique violation; restart.

**Файловые изменения.**
- `diesel/storage/parquet/ParquetIndexManager.java` (новый; общий base с Jsonl/ArrowIndexManager при возможности), `Table.java` (routing), тесты `ParquetIndexTest`.

**Критерии готовности.**
- [ ] CREATE INDEX/SELECT/UNIQUE на parquet = тот же контракт, что у csv/jsonl/arrow (паритет-тесты green).
- [ ] Нет O(n) shift-путей (регресс-тесты из o2_prompts JSONL-2..4).
- [ ] `make test-storage-parquet` green.

---

### 96. Parquet: row-group pruning + projection pushdown

**ID:** P5-096
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** Часть 6 от P5-091..095
**Источники:** Образец: Arrow pushdown (P5-025), Avro-предикатный pushdown (`AvroQueryExecutor`); встроенные column statistics Parquet footer.

**Проблема.** Главное преимущество Parquet не использовано: footer содержит min/max/null_count каждой row group — без row-group pruning и projection pushdown parquet-таблицы читают всё и платят полную материализацию rows.

**Задачи.**
1. Row-group pruning: WHERE-предикаты (равенства, диапазоны, IN, NULL-check) сверяются со статистикой каждой row group (min/max/null_count) — целые группы отбрасываются без чтения; открытые вопросы (unbounded-предикаты, NaN) — консервативно (не отбрасывать).
2. Projection pushdown: читаются только запрошенные колонки (column-pruning через `ParquetFileReader` + requested schema); `SELECT 3 из 42` — не материализует остальные.
3. Интероп: строки выдаются в row-путь (vectorized-интероп Parquet — вне серии, как Arrow P5-025 — задокументировать); CI-колонки: bypass pushdown по образцу Avro §20 — тест.
4. Метрики/EXPLAIN: `EXPLAIN VERBOSE` показывает «Parquet scan: rowgroups=2/9 pruned, projected=3/42»; счётчики — в MetricsRegistry (опционально).
5. Тесты: pruning на синтетике (10k строк, 10 row groups, селективность 10% → читается ≤2 группы — assert по счётчику); проекция wide-row ≥2× (образец §10-критерия P5-025); предикатный pushdown = parity со scan-фильтрацией (multiset); CI-колонка bypass.

**Файловые изменения.**
- `diesel/storage/parquet/ParquetQueryExecutor.java`, `SelectQuery.java` (маршрутизация), тесты `ParquetPushdownTest`.

**Критерии готовности.**
- [ ] Row-group pruning доказан счётчиком прочитанных групп (тест).
- [ ] Проекция wide-row ≥2× (регресс-тест).
- [ ] Pushdown-parity green (10k строк × набор предикатов).

---

### 97. Parquet: компрессия + dictionary encoding + замеры

**ID:** P5-097
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** Часть 7 от P5-093..096
**Источники:** Образец: JSONL-компрессия (`jsonl.compression.codec`), Arrow-компрессия (P5-026); существующие кодеки zstd/lz4/snappy в проекте.

**Проблема.** Parquet без компрессии/dictionary encoding теряет своё главное практическое преимущество (сжатие 4–10× на аналитических данных); без замеров нельзя обосновать выбор формата.

**Задачи.**
1. Компрессия: `parquet.compression.codec = none|snappy|zstd|gzip|lz4` (default zstd), `parquet.compression.level` (zstd 1–22, default 3); совместимость чтения старых no-компрессия файлов — autodetect по footer-метаданным.
2. Dictionary encoding: ON по умолчанию (Parquet built-in для низкардинальных колонок; порог `parquet.dictionary.threshold` по образцу P5-021 — только на запись; использование на чтение — materialization при первом использовании).
3. Замеры (обязательные, образец §10/§11): файл-размер/сжатие, save/load на 500×2 строках и 5000 строках; сравнение с Arrow (P5-026-замеры) и CSV; результат — таблица в `docs/storage/parquet.md` (и `KNOWN_LIMITATIONS.md` §28b).
4. Дельта-файлы (P5-094) компрессируются тем же кодеком (frame-friendly append: если codec ≠ none — delta-файл тоже целиком rewrite при compaction, append только для none; политика = политика JSONL/Arrow).
5. Тесты: round-trip каждого кодека; autodetect legacy-файла; замер-тест (ratio ≥2× на синтетике повторяющихся строк — гейт, скорость — отчёт).

**Файловые изменения.**
- `diesel/storage/parquet/ParquetCompressionManager.java`, `ConfigLoader.java` (ключи), `docs/storage/parquet.md`, `KNOWN_LIMITATIONS.md`, тесты `ParquetCompressionTest`.

**Критерии готовности.**
- [ ] Матрица кодеков (none/snappy/zstd/gzip/lz4) round-trip green.
- [ ] Ratio ≥2× на повторяющихся данных (zstd); таблица замеров опубликована.
- [ ] Обратное чтение no-compression файла — autodetect тест green.

---

### 98. Parquet: ParquetBulkReader для BULK INSERT / COPY

**ID:** P5-098
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** Часть 8 от P5-091..097; интерфейсно зависит от P5-017
**Источники:** Образец: `ArrowBulkReader` (P5-027), `diesel/bulk/{BulkFileReader, CsvBulkReader, JsonlBulkReader, AvroBulkReader}` (#155/#156).

**Проблема.** BULK INSERT FROM и COPY FROM/TO поддерживают csv/tsv/jsonl/avro/arrow; без parquet-ридера/врайтера массовая загрузка и interchange-сценарий («выгрузил .parquet → открыл в Spark/DuckDB») невозможны.

**Задачи.**
1. `ParquetBulkReader` (реализация `BulkFileReader`): потоковое чтение (row group by row group, без полной материализации), инференс формата по расширению `.parquet` (+ `.parquet.zst` — компрессированный, через существующий кодек-путь).
2. Схема-сверка: file-schema vs table-schema (имена/типы — ошибка с диф-флёном; порядок колонок при совпадении имён — переупорядочивание по образцу CSV-ридера).
3. COPY TO в parquet-формат (`COPY t TO 'f.parquet'`) — writer-сторона через `ParquetFileWriter`; `WITH (FORMAT parquet)` — если целевой формат не совпадает с расширением, приоритет WITH.
4. Batch-интеграция: реальный путь через `BulkLoadContext`/`BulkBatchCommitter` (#157) — работает ON ERROR = stop/continue, DISABLE INDEXES, прогресс.
5. Тесты: BULK INSERT FROM '.parquet' (10k строк) = parity с csv-загрузкой; COPY TO → COPY FROM round-trip; внешняя валидация: файл открывается parquet-tools/DuckDB (док-замер, не гейт CI); ON ERROR continue (битые строки); schema mismatch ошибки.

**Файловые изменения.**
- `diesel/storage/parquet/ParquetBulkReader.java`, `diesel/bulk/*` (регистрация формата), `QueryParser`/`CopyOptions` (FORMAT parquet), тесты `ParquetBulkTest`.

**Критерии готовности.**
- [ ] BULK/COPY round-trip parquet↔parquet и csv↔parquet green (parity).
- [ ] ON ERROR/батчинг/индексы-отложенно работают (интеграционные тесты #157-образца).
- [ ] `.parquet` открывается внешним инструментом (Spark/DuckDB/parquet-tools — проверка вручную/док).

---

### 99. Parquet: Statistics + интеграция CBO

**ID:** P5-099
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** Часть 9 от P5-091..098
**Источники:** Образец: `ArrowStatistics` (P5-028), `AvroStatistics` (o2 Avro-3), `StatisticsCollector` (#66), CostEstimator (#67).

**Проблема.** CBO строит планы по статистике; без parquet-статистики планировщик недооценивает parquet-таблицы и не выбирает pushdown/индекс-пути.

**Задачи.**
1. `ParquetStatistics`: rowCount/NDV/min/max/null-count — из footer-статистик при load/compaction (O(1) чтение footer, без прохода по строкам — преимущество перед Arrow P5-028); хранение в sidecar `<NAME>.stats.json` (обновление на compaction/flush, по образцу AVRO/Arrow).
2. Интеграция: `StatisticsCollector` берёт parquet-статистику как источник; CostEstimator получает реальные rowCounts/NDV для parquet-таблиц; выбор «scan vs index vs rowgroup-pruned-scan» на parquet — тест планов.
3. EXPLAIN: parquet-метаданные в EXPLAIN VERBOSE (rows, NDV, row groups, compressed size).
4. Тесты: после ANALYZE parquet-таблицы план меняется корректно (index-выбор при селективности <10%); NDV = фактическая кардинальность; рестарт — статистика загружается.

**Файловые изменения.**
- `diesel/storage/parquet/ParquetStatistics.java`, `diesel/StatisticsCollector.java`/`CostEstimator.java` (интеграция), тесты `ParquetStatisticsTest`.

**Критерии готовности.**
- [ ] ANALYZE на parquet-таблице даёт NDV/min/max/nulls, совпадающие с фактическими (тест).
- [ ] План-выбор (scan vs index) на parquet определяется селективностью (тест планов).
- [ ] `make test` green.

---

### 100. Parquet: storage-профили + кросс-формат конверсия

**ID:** P5-100
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** Часть 10 от P5-091..099 + P5-017
**Источники:** TESTS-16/19 конвенции (`make all-tests-all-storages`, `assert-tests-ran.sh` со storage-типом), P5-017 (per-table storage), `Roadmap_Parquet_Stage1.md` Вариант 3.

**Проблема.** Новый формат без вписывания в тест-инфраструктуру невидим для гейтов: `all-tests-all-storages` не прогонит parquet-классы, а per-table-конверсия не проверена кросс-форматом.

**Задачи.**
1. Профили: maven-профиль `storage-parquet` (`diesel.storage.type=parquet`), `make test-storage-parquet` (Makefile + make.ps1), добавление `parquet` в `all-tests-all-storages` (6-я итерация) и в flaky-exclude аудит (`check-flaky-jsonl-compat.sh`-аналог); `assert-tests-ran.sh` принимает "parquet" как ожидаемый тип.
2. Кросс-форматы: тесты `@StorageType({"parquet","csv","jsonl","avro","tsv","arrow"})` — конверсия через `ALTER TABLE SET STORAGE_FORMAT` (P5-017): csv→parquet→arrow→jsonl round-trip без потерь; mixed-БД DML/JOIN/restart. Закрывает Вариант 3 `Roadmap_Parquet_Stage1.md`.
3. CI: ядро-гейт (fast/core) остаётся без parquet-специфики; perf-задача в `analytics/perf_history.csv` — строка загрузки 1M строк parquet vs arrow vs csv vs jsonl — opt-in, не гейт; замер-решение по Parquet-vs-Arrow (если parquet ≥1.5× меньше при сопоставимой скорости чтения — рассмотреть дефолт-смену, отдельное решение).
4. Документация: `docs/storage/parquet.md` (формат, ключи конфига, ограничения/риски из P5-091, замеры §28b), обновление README-матрицы форматов, TIA-маппинг новых файлов.
5. Тесты-акцептанс: полный `make all-tests-all-storages` (6 типов) green — критерий закрытия серии Parquet.

**Файловые изменения.**
- `Makefile`, `scripts/make.ps1`, `scripts/assert-tests-ran.sh`, `pom.xml` (профили), `scripts/check-flaky-jsonl-compat.sh` (обобщение), `scripts/tia-mapping.txt`, `docs/storage/parquet.md`, `README.md`, `KNOWN_LIMITATIONS.md` §28b, тесты-кросс-форматы.

**Критерии готовности.**
- [ ] `make all-tests-all-storages` включает parquet (6 итераций, каждая проверяет storage-отчёты).
- [ ] Конверсия csv↔parquet↔arrow↔jsonl без потерь (round-trip-тесты green).
- [ ] Документация опубликована; TIA-дрейф-чекер exit 0.

---

## Этап 13b — Parquet roadmap: закрытие Roadmap_Parquet_Stage1.md (Sprint 12, HIGH; промпты P5-101..103)

> **Вводная.** Roadmap_Parquet_Stage1.md (Варианты 1–5 + миграционный план) покрыт серией P5-091..100 частично: фундамент/схема/row-groups (Вариант 1) — P5-091..093; per-table storage и JSONL/CSV-гибрид (Вариант 3) — P5-017 + P5-100; BULK INSERT parquet (Вариант 4) — P5-098; компрессия/dictionary/tuning row-group/page-size (техраздел роадмапа) — P5-097; min/max-статистика для pushdown (Вариант 4) — P5-096/099. Ниже — три пункта роадмапа, которых в серии нет: пакетная миграция (Вариант 1), bitmap-индексы на parquet-пути (Вариант 5), result cache на parquet-сканах (Вариант 2).

### 101. ParquetMigrationTool: пакетная миграция CSV/JSONL → Parquet

**ID:** P5-101
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** P5-093 (запись parquet), P5-100 (кросс-конверсия, ALTER TABLE SET STORAGE_FORMAT)
**Источники:** `Roadmap_Parquet_Stage1.md` Вариант 1 (ParquetMigrationTool) + раздел «Миграционный план» (Этапы 1–4); `diesel/storage/StorageFactory.java`, `diesel/Table.java` (выбор формата).

**Проблема.** `ALTER TABLE SET STORAGE_FORMAT` конвертирует по одной таблице за раз в моменте. Пакетной миграции существующей CSV-базы на Parquet с backup, валидацией и fallback нет: эксплуатант с сотнями таблиц вынужден писать собственный скрипт, при этом ошибки валидации и обрыв посреди миграции ничем не покрыты.

**Задачи.**
1. `ParquetMigrationTool` (CLI `DieselMigrate --from csv --to parquet [--table t]` + Admin API `/api/migrate`): пакетная конвертация всех таблиц (или списка), режимы по миграционному плану роадмапа: `dry-run` (оценка размера/времени, без записи), `batch` (конвертация), `verify` (пост-валидация), `cleanup` (удаление .csv после подтверждения).
2. Backup-шаг: перед конвертацией каждой таблицы CSV-файл переименовывается в `.csv.bak` (не удаляется до `cleanup`); порядок таблиц — по возрастанию размера (быстрый фидбек на малых).
3. Валидация: число строк + построчные контрольные суммы (по образцу round-trip-тестов P5-100) для каждой таблицы; при несовпадении — откат таблицы к CSV (fallback-план Этапа 2 роадмапа) и продолжение остальных.
4. Атомарность per-table: обрыв процесса в середине конвертации таблицы не оставляет «полутаблицы» (write в temp + атомарный rename через AtomicFileWriter); реестр состояния миграции (`migration_state.json`) позволяет продолжить с места обрыва.
5. Отчет JSON `{tables, migrated, failed, rolled_back, reclaimed_bytes, durationMs}`; метрика `migration_tables_migrated_total`.
6. Тесты: 100 таблиц пакетная миграция; kill в середине → restart → продолжение; инжекция усеченного CSV → валидация ловит и откатывает.

**Файловые изменения.**
- `diesel/storage/parquet/ParquetMigrationTool.java` (новый), CLI-обертка, AdminApi/AdminApiHandler, `diesel/storage/AtomicFileWriter.java` (переиспользование), тесты `ParquetMigrationTest`.

**Критерии готовности.**
- [ ] `dry-run → batch → verify → cleanup` последовательность green на 100-таблицной базе.
- [ ] Kill в середине: после restart продолжение без потерь (сумма строк сохранена).
- [ ] Усеченный CSV-файл детектируется валидацией, таблица откатывается к CSV, остальные мигрируются.

---

### 102. Bitmap-индексы на Parquet-пути (low-cardinality AND/OR)

**ID:** P5-102
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** P5-095 (ParquetIndexManager), P5-096 (row-group pruning), P5-099 (NDV-статистика)
**Источники:** `Roadmap_Parquet_Stage1.md` Вариант 5; `diesel/BitmapIndexAdapter.java`, `diesel/optimizer/BitmapScanPath.java`, `diesel/CreateBitmapIndexQuery.java` (row-store реализация), `diesel/storage/avro/` (образец адаптера индекса под формат).

**Проблема.** Bitmap-индексы реализованы для row-хранилищ; для parquet-таблиц `CREATE BITMAP INDEX` не поддержан, и low-cardinality `WHERE status='ACTIVE' AND region='EU'` на колоночных данных не ускоряется — Вариант 5 роадмапа закрыт только наполовину.

**Задачи.**
1. Parquet-адаптер bitmap-индекса по образцу `BitmapIndexAdapter`: битовые карты строятся из dictionary-кодированных колонок и row-group статистик (O(row groups) на rebuild), хранятся в sidecar рядом с `ParquetIndexManager` (P5-095).
2. `CREATE BITMAP INDEX ... ON parquet-таблица` — валидация (low-cardinality-проверка через NDV из P5-099), интеграция в `BitmapScanPath`: bitmap-план для parquet-таблиц при селективном предикате.
3. Композитные условия: bitmap AND/OR/NOT для составных WHERE (поверх существующего BitSet-кода), комбинирование с row-group pruning (сначала prune групп, потом bitmap внутри).
4. DML-консистентность: INSERT/DELETE через дельты P5-094 обновляют bitmap (или помечают «dirty → rebuild on next scan» с порогом).
5. Автосоздание: эвристика `bitmap.autocreate.ndv.max` (по умолчанию off, opt-in) — при NDV < порога планировщик предлагает bitmap в EXPLAIN-подсказке.
6. Тесты: `WHERE status='ACTIVE'` на 10M-строчной parquet-таблице ≥5× быстрее seq-scan; AND/OR-композиция = результату seq-фильтра; обновление bitmap после дельты.

**Файловые изменения.**
- `diesel/storage/parquet/ParquetBitmapIndexAdapter.java` (новый), `diesel/optimizer/BitmapScanPath.java`, `diesel/CreateBitmapIndexQuery.java`, `diesel/ConfigKeys.java`, тесты `ParquetBitmapTest`.

**Критерии готовности.**
- [ ] Bitmap-план выбирается для parquet-таблицы с low-cardinality предикатом (тест планов).
- [ ] ≥5× ускорение против seq-scan на 10M строк (замер в тесте).
- [ ] AND/OR-композиция битмапов совпадает с seq-фильтром по битам.

---

### 103. SELECT result cache на Parquet-сканах

**ID:** P5-103
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** P5-094 (дельты), P5-099 (статистика/версии), опционально P5-078 (memory pressure guard — из серии production-readiness (P5-065..090))
**Источники:** `Roadmap_Parquet_Stage1.md` Вариант 2 (Query Cache); `diesel/cache/{QueryResultCache, CacheInvalidator, CachedResult, CacheKey}`, инцидент 3.6.51 (инвалидация result cache при standby-apply — образец политики инвалидации).

**Проблема.** SELECT result cache реализован для row-путей; parquet-сканы (самые дорогие по I/O — ради них и вводится формат) не кэшируются. Инвалидация при дельта-записях и компакциях parquet не определена: наивное кэширование дает stale-результаты.

**Задачи.**
1. Ключ кэша parquet-скана: `(table, storage-epoch, schema-version, column-projection, normalized-predicate, isolation-snapshot)`; `storage-epoch` инкрементируется при каждой дельта-флаш-записи и компакции (по образцу version-guard 3.6.51).
2. Инвалидация: INSERT/UPDATE/DELETE на parquet-таблицу → сброс записей этой таблицы (сегментная инвалидация по `CacheInvalidator`); компакция — полный сброс таблицы; standby-apply — по образцу 3.6.51.
3. Границы кэша: TTL `query.cache.ttl.sec` (opt-in, дефолт off — сохранить текущее поведение), лимит размера записи (не кэшировать > N строк), интеграция с memory pressure (если P5-078 выполнен — эвикция по давлению).
4. Метрики: `parquet_cache_hit_ratio`, `parquet_cache_invalidated_total{reason}`, `parquet_cache_bytes`.
5. Тесты: повторяющийся SELECT на parquet-таблице — hit <1ms, hit-ratio ≥80% на повторяющемся workload; INSERT инвалидирует (stale-результат невозможен — контрактный тест); компакция сбрасывает кэш.

**Файловые изменения.**
- `diesel/cache/QueryResultCache.java`, `CacheKey.java`, `CacheInvalidator.java`, `diesel/storage/parquet/ParquetRowStorage.java` (epoch-счетчик), `diesel/ConfigKeys.java`, метрики, тесты `ParquetResultCacheTest`.

**Критерии готовности.**
- [ ] Hit <1ms на повторяющемся скане; hit-ratio ≥80% (замер в тесте).
- [ ] Stale-результат невозможен: контрактный тест «write → read» всегда видит свежие данные.
- [ ] Кэш off (дефолт) — поведение идентично текущему (регресс green).

---

## Этап 14 — Оптимизатор и семантика: закрытие KNOWN_LIMITATIONS §2/§5/§20/§23/§24 (Sprint 19)

### 104. OR-join: декомпозиция non-equality OR (union-rewrite) + гигиена WARN

**ID:** P5-104
**Категория:** S. Optimizer
**Приоритет:** HIGH
**Спринт:** 19
**Зависимости:** — (независим; усиливается P5-109-подобными трансформациями, но не требует)
**Источники:** KNOWN_LIMITATIONS.md §2 (verified 3.6.58): non-equality OR (`ON a.id = b.id OR a.value > 100`) исполняется nested-loop/cartesian-путём без union-декомпозиции; WARN `JOIN with OR condition may produce large result set` пишется даже для OR-joinов, ушедших в optimized hash-путь.

**Проблема.** Равенство-ORы маршрутизируются в specialized hash join, но non-equality ORы падают в общий nested-loop/cartesian путь — на больших таблицах это O(N×M) и практический источник OOM/зависаний. Дополнительно WARN засоряет лог для уже оптимизированных запросов, обучая операторов игнорировать WARN.

**Задачи.**
1. Оптимизаторная трансформация: OR из DNF-ветвей (каждая ветвь — конъюнкция предикатов) с равенствами по join-колонкам переписывается в `UNION` (ALL, если ветви непересекающиеся по типу предиката / DISTINCT иначе) с последующим исполнением ветвей хаш-путём и слиянием; fallback на существующий путь при >4 ветвях или немаршрутизируемых предикатах (порог в конфиге `optimizer.or_join.union.max_branches`, дефолт 4).
2. Снять WARN для OR-joinов, ушедших в hash/union-путь (WARN только для реального nested-loop/cartesian исполнения).
3. EXPLAIN: строка `OR-join decomposition: N branches -> UNION [ALL]` в VERBOSE.
4. Тесты: `ON a.id=b.id OR a.code=b.code` (hash, без WARN); `ON a.id=b.id OR a.value>100` (union-decomposition, результат равен nested-loop эталону на фикстурах с пересечениями ветвей — multiset-parity); ветвей 5+ → legacy fallback; REGRESSION-бенч: декомпозиция ≥5× быстрее cartesian на 10k×10k.

**Файловые изменения.**
- `diesel/SelectQuery.java` (трансформация + маршрутизация), `diesel/optimizer/*` (новый `OrJoinDecomposer` по образцу `SubqueryUnnester`), `diesel/ConfigKeys.java`, тесты `OrJoinDecompositionTest`.

**Критерии готовности.**
- [ ] Non-equality OR-join на 10k×10k ≥5× быстрее legacy-пути (замер в тесте), результат идентичен эталону.
- [ ] WARN пишется только для реального nested-loop/cartesian исполнения (тест на лог-Appender по образцу MaxResultRowsTest).
- [ ] `make timing-quick` green (JOIN-путь затронут).

---

### 105. Auto-join-index: переиспользование вместо rebuild на каждый запрос

**ID:** P5-105
**Категория:** S. Optimizer
**Приоритет:** MEDIUM
**Спринт:** 19
**Зависимости:** — (независим; связан с P5-028-статистикой для выбора)
**Источники:** KNOWN_LIMITATIONS.md §5: auto-созданный на JOIN in-memory B-tree ребилдится на каждый запрос + лог `Consider creating index on TABLE.COLUMN for faster JOIN`.

**Проблема.** Каждый повторный JOIN по неиндексированной колонке платит полный rebuild auto-индекса. На повторяющихся ad-hoc запросах (BI-паттерн) это доминирующая стоимость, хотя индекс меняется только при DML таблицы.

**Задачи.**
1. Auto-index кэш: `Table`-scoped (или `Database`-scoped) хранилище auto-индексов с инвалидацией по версии строк (rows-epoch, аналог storage-epoch из P5-103) — DML таблицы сбрасывает её auto-индексы; rebuild только при промахе.
2. TTL + лимит: `auto.index.ttl.min` (дефолт 10), `auto.index.max.per.table` (дефолт 8) LRU; при эвикции — FINE-лог.
3. Подсказка с downgrade: если auto-индекс был использован ≥K раз (K=3), один раз писать `Consider creating persistent index...` вместо спама на каждый запрос.
4. Тесты: повторный JOIN не ребилдит (счётчик построений = 1 на N запросов до DML); DML инвалидирует; LRU-эвикция при превышении лимита; CBO-план не ломается (AccessPathTest green).

**Файловые изменения.**
- `diesel/SelectQuery.java` (auto-index точка), `diesel/Table.java` (rows-epoch счётчик, если отсутствует), `diesel/ConfigKeys.java`, тесты `AutoJoinIndexCacheTest`.

**Критерии готовности.**
- [ ] 10 повторных JOIN подряд = 1 построение auto-индекса (тест-счётчик), после INSERT — rebuild ровно один раз.
- [ ] Эвикция по TTL/лимиту не ломает результаты запросов (parity-тест).
- [ ] `make timing-quick` green.

---

### 106. COLLATE CASE_INSENSITIVE: полная семантика + CI-индексы

**ID:** P5-106
**Категория:** C. Semantics
**Приоритет:** HIGH
**Спринт:** 19
**Зависимости:** — (независим; пересекается с P5-109 по GROUP BY-путям)
**Источники:** KNOWN_LIMITATIONS.md §20: COLLATE CI покрывает только `=`/`!=`/`IN`; `<,>,<=,>=`, ORDER BY, GROUP BY, HAVING, LIKE — case-sensitive; индексы на CI-колонках запрещены; Avro pushdown обходит CI-таблицы.

**Проблема.** Приложение с CI-семантикой (имена пользователей, email) молча получает case-sensitive сортировку/группировку и не может ускорить CI-lookups индексом — каждый CI-поиск = seq scan. Это одновременно семантический риск (невидимая рассинхронизация сортировок) и скорость.

**Задачи.**
1. Единая точка сравнения: `CollationKey`-подобный компаратор (нормализация case + trim по образцу Unicode `CASE_FOLD`? — дефолт `toUpperCase(Locale.ROOT)`, конфиг `collation.ci.fold`) в `diesel/types/`, применяемый в ORDER BY/GROUP BY/HAVING/range-предикатах для CI-колонок.
2. CI-индексы: разрешить `CREATE INDEX` на CI-колонках с нормализованным ключом (ключ = folded value + ссылка на оригинал); уникальный CI-индекс → запрет дублей по CI-эквивалентности (явная семантика в доке); авто-индекс §5/P5-105 CI-aware.
3. LIKE CI: `ILIKE` как явный синтаксис + опциональное CI-поведение LIKE на CI-колонках (флаг `collation.ci.like.applies=true`, дефолт false — обратная совместимость).
4. Avro/Arrow/Parquet pushdown: прокидывать флаг CI в бинарный предикат; при отсутствии поддержки — текущий bypass (без регресса).
5. Миграция: v12 add-блок — collation map уже v5; дополнительные метаданные CI-индексов в `.table` add-блоке.
6. Тесты: ORDER BY/GROUP BY на CI-колонке = ожиданиям CI-семантики; уникальный CI-индекс ловит 'Aa' vs 'aA'; range-предикаты CI; обратная совместимость `.table` v1–v11.

**Файловые изменения.**
- `diesel/types/` (новый компаратор-утилита), `diesel/SelectQuery.java` (sort/aggregate paths), `diesel/CreateIndexQueryBase.java` + `diesel/BTreeIndex.java` (нормализованные ключи), `diesel/QueryParser.java` (ILIKE), `diesel/ConfigKeys.java`, `KNOWN_LIMITATIONS.md` §20 (→ RESOLVED), тесты `CollationFullSemanticsTest`, `CiIndexTest`.

**Критерии готовности.**
- [ ] ORDER BY/GROUP BY/range на CI-колонках следуют CI-семантике (контрактные тесты), LIKE-совместимость не меняется при дефолтном флаге.
- [ ] CI-индекс ускоряет CI-поиск ≥10× на 1M строк (замер в тесте); уникальный CI-индекс ловит CI-дубли.
- [ ] Старые `.table`-файлы (v1–v11) читаются без ошибок (регресс PersistenceTest).

---

### 107. LEFT/RIGHT LATERAL-синтаксис (паритет CROSS/INNER LATERAL)

**ID:** P5-107
**Категория:** C. Semantics
**Приоритет:** LOW
**Спринт:** 19
**Зависимости:** —
**Источники:** KNOWN_LIMITATIONS.md §23: `LEFT LATERAL`/`RIGHT LATERAL` не распознаются парсером (есть CROSS/INNER JOIN LATERAL, CROSS APPLY, OUTER APPLY).

**Проблема.** Паритет синтаксиса с PG: `LEFT JOIN LATERAL` = семантике OUTER APPLY, `RIGHT JOIN LATERAL` — зеркально. Отсутствие заставляет переписывать запросы, мигрирующие с PG.

**Задачи.**
1. Парсер: `LEFT [OUTER] JOIN LATERAL` → OUTER APPLY-путь (null-fill), `RIGHT [OUTER] JOIN LATERAL` → зеркальная перестановка сторон + OUTER APPLY; ошибка ясная при попытке FULL LATERAL.
2. EXPLAIN: печать нормализованной формы (показать APPLY-переписывание в VERBOSE).
3. Тесты: LEFT LATERAL = OUTER APPLY по результатам (включая zero-match null-fill); RIGHT LATERAL зеркален; ошибка для FULL LATERAL.

**Файловые изменения.**
- `diesel/QueryParser.java` (LATERAL-стратегия), `diesel/SqlKeywords.java`, тесты `LateralSyntaxTest`.

**Критерии готовности.**
- [ ] `LEFT JOIN LATERAL` byte-эквивалентен `OUTER APPLY` по результатам на фикстурах с zero-match строками.
- [ ] `make test` green.

---

### 108. Recursive CTE: spill/streaming в исполнитель + cycle-защита

**ID:** P5-108
**Категория:** E. Executor
**Приоритет:** MEDIUM
**Спринт:** 19
**Зависимости:** Усиливается P5-065 (spill framework); не блокируется им (можно ввести собственный bounded-iterator)
**Источники:** KNOWN_LIMITATIONS.md §24: `CommonTableExpression.materializeRecursive` материализует финальную виртуальную таблицу полностью в heap; bounded-heap гарантия действует только при прямом потреблении итератора; cap итераций (1000) молча возвращает частичный результат с WARN.

**Проблема.** Рекурсивные обходы графов (иерархии, bill-of-materials) растут экспоненциально с глубиной — материализация целиком делает движок уязвимым к OOM именно на рекурсивных запросах, где контроль объёма сложнее всего. Молчаливый частичный результат под cap — риск незаметной порчи данных в отчётах.

**Задачи.**
1. Убрать полную материализацию: потребляющий путь (`SelectQuery` в CTE-скопе) читает `RecursiveCteIterator` потоково; если потребитель требует материализации (JOIN/агрегация) — применять bounded-spill по образцу P5-065-механики (off-heap файл итераций, дефолт-лимит `cte.recursive.spill.mb=256`).
2. Cap-семантика: `cte.recursive.max.iterations` при достижении → конфигурируемая политика `cte.recursive.cap.policy=warn|error` (дефолт warn для обратной совместимости; в документации рекомендован error для production).
3. Cycle-защита: при `UNION ALL` + рекурсии предупреждать в EXPLAIN VERBOSE о риске циклов (статический анализ рекурсивной ссылки: нет монотонно-убывающего предиката) — advisory, не блокирует.
4. Тесты: глубокая рекурсия (100k строк результат) не OOM при -Xmx512m при потоковом потреблении с LIMIT; cap.policy=error бросает DieselException с явным сообщением; spill-parity результатов.

**Файловые изменения.**
- `diesel/CommonTableExpression.java` (materializeRecursive → streaming/spill), `diesel/SelectQuery.java` (CTE-scope потребление), `diesel/ConfigKeys.java`, `KNOWN_LIMITATIONS.md` §24, тесты `RecursiveCteSpillTest`.

**Критерии готовности.**
- [ ] 100k-строковая рекурсия с LIMIT 100 не растёт по heap сверх буфера (тест с -Xmx512m).
- [ ] cap.policy=error → явная ошибка, не частичный результат (контрактный тест).
- [ ] Результаты идентичны эталону материализованного исполнения (parity на 5 фикстурах).

---

## Этап 15 — SQL-surface: закрытие KNOWN_LIMITATIONS §26 + FTS + generated columns (Sprint 20)

### 109. Агрегаты: STDDEV/VARIANCE/MEDIAN/STRING_AGG/ARRAY_AGG/GROUP_CONCAT + FILTER (WHERE)

**ID:** P5-109
**Категория:** F. SQL surface
**Приоритет:** HIGH
**Спринт:** 20
**Зависимости:** — (ARRAY_AGG опирается на существующий ArrayType)
**Источники:** KNOWN_LIMITATIONS.md §26: только COUNT/MIN/MAX/AVG/SUM + window-варианты и COUNT(DISTINCT); статистические/текстовые агрегаты отсутствуют — workaround «эмитировать клиентски или через stored functions».

**Проблема.** Минимальный аналитический SQL-поверхности нет: стандартная отчётность (стандартное отклонение, медиана, конкатенация группы) требует выгрузки данных на клиента. FILTER (WHERE) — стандартный способ условной агрегации без CASE-обёрток.

**Задачи.**
1. `STDDEV_SAMP/STDDEV_POP/VAR_SAMP/VAR_POP` — варианты формул в одном проходе (Welford для стабильности); `MEDIAN` — для even-count — среднее двух центральных (документировать).
2. `STRING_AGG(expr, delim [ORDER BY ...])` и `GROUP_CONCAT` (MySQL-алиас, `SEPARATOR`-синтаксис) с опциональным ORDER BY внутри агрегата (если парсер-грамматика позволяет — иначе фаза 2, задокументировать); `ARRAY_AGG` → ArrayType.
3. `FILTER (WHERE cond)` на любой агрегат (включая существующие) — парсер-суффикс + пропуск строк в агрегатном конвейере.
4. Window-варианты новых агрегатов: повторное использование существующего window-пути (OVER-поддержка по образцу COUNT/MIN/MAX).
5. GROUP BY-интеграция: распределённая агрегация/vectorized-aggregation (`parallel_aggregation`) должны принимать новые агрегаты без деградации — регресс-тесты на оба пути.
6. Тесты: математическая корректность против эталонных значений (PostgreSQL-значения в комментариях теста); NULL-семантика; FILTER в GROUP BY и в window; DISTINCT-комбинации.

**Файловые изменения.**
- `diesel/QueryParser.java` (агрегат-реестр + FILTER), `diesel/SelectQuery.java`/`diesel/executor/vectorized/*` (агрегатные реализации), `diesel/types/ArrayType.java` (ARRAY_AGG продюсер), тесты `ExtendedAggregatesTest`, `AggregateFilterTest`.

**Критерии готовности.**
- [ ] Все 6 семейств агрегатов green против PG-эталонов (точность DOUBLE: 1e-10; MEDIAN even/odd).
- [ ] FILTER (WHERE) работает на старых и новых агрегатах, в GROUP BY и с OVER (тесты).
- [ ] Vectorized-агрегация не деградирует (существующие тесты parallel_aggregation green).

---

### 110. Quantified subqueries: ANY/ALL/SOME + row-value сравнения

**ID:** P5-110
**Категория:** F. SQL surface
**Приоритет:** MEDIUM
**Спринт:** 20
**Зависимости:** —
**Источники:** KNOWN_LIMITATIONS.md §26: `ANY/ALL/SOME` не реализованы; workaround EXISTS/IN/скалярные сравнения.

**Задачи.**
1. Парсер: `<скаляр> <оп> ANY|ALL|SOME (subquery)` и row-value форма `(a,b) <оп> (subquery)` (равенство/неравенство).
2. Исполнение: ANY → EXISTS с переписыванием (полуструктурный путь по образцу `SubqueryUnnester`); ALL → NOT EXISTS (NOT (a <op> ANY)); EMPTY-subquery семантика: ANY=false, ALL=true (контрактные тесты!).
3. Ошибка при скалярном subquery с >1 колонкой; коррелированные версии — через существующий correlate-путь.
4. Тесты: EMPTY-подзапрос, NULL-семантика (3VL: `1 = ANY(∅)` = false, `1 <> ALL(∅)` = true, NULL внутри набора), коррелированность, row-value (a,b)=(x,y).

**Файловые изменения.**
- `diesel/QueryParser.java`, `diesel/SubqueryParser.java` (или текущий путь подзапросов), `diesel/SelectQuery.java` (eval), тесты `QuantifiedSubqueryTest`.

**Критерии готовности.**
- [ ] EMPTY/NULL-семантика совпадает с PG (таблица истинности в тесте).
- [ ] Коррелированные ANY/ALL не ре-исполняют внутренний запрос per-row там, где unnesting возможен (тест-счётчик исполнений).

---

### 111. MERGE INTO

**ID:** P5-111
**Категория:** F. SQL surface
**Приоритет:** MEDIUM
**Спринт:** 20
**Зависимости:** Выигрывает от P5-112 (процедуры не нужны); ON CONFLICT-механика (UPSERT) уже есть
**Источники:** KNOWN_LIMITATIONS.md §26: MERGE INTO не реализован (workaround ON CONFLICT / ручной UPDATE+DELETE).

**Задачи.**
1. Синтаксис PG/SQL-стандарта: `MERGE INTO t USING <src> ON <cond> WHEN MATCHED [AND ...] THEN UPDATE SET ... / DELETE / DO NOTHING WHEN NOT MATCHED [AND ...] THEN INSERT ... / DO NOTHING` (несколько WHEN-ветвей, ветвь DELETE).
2. Исполнение: single-pass hash-join по ON-условию над target+source с потоковым применением ветвей; семантика «exactly-one-branch fires per row», порядок оценки WHEN top-down; UNDO/WAL через существующие UpdateQuery/DeleteQuery/InsertQuery-пути (MVCC/статистики/триггеры бесплатно).
3. Конфликт с триггерами/RLS/CHECK — естественным образом через те же пути; affected-rows = сумма ветвей по типам (тег в ответе `MERGE N`, разбивка по ветвям в VERBOSE).
4. Тесты: matched/not-matched/AND-фильтры/DELETE-ветвь/множественные ветви; атомарность при ошибке в середине (statement-rollback); конкурентный MERGE (два MERGE одной таблицы — нет lost update благодаря row locks из P5-011, тест без P5-011 — best-effort).

**Файловые изменения.**
- `diesel/MergeQuery.java` (новый), `diesel/QueryParser.java`, `diesel/Database.java` (dispatch), тесты `MergeIntoTest`.

**Критерии готовности.**
- [ ] Полная матрица ветвей green (MATCHED×{UPDATE,DELETE,DO NOTHING} × NOT MATCHED×{INSERT,DO NOTHING}).
- [ ] Атомарность: ошибка в строке 500/1000 откатывает все 499 (тест).
- [ ] Affected-rows корректен по ветвям; `make test` green.

---

### 112. CREATE PROCEDURE + CALL (транзакционная семантика)

**ID:** P5-112
**Категория:** F. SQL surface
**Приоритет:** MEDIUM
**Спринт:** 20
**Зависимости:** —
**Источники:** KNOWN_LIMITATIONS.md §26: `CREATE FUNCTION` (вкл. table-returning) есть в `diesel/function/`; `CREATE PROCEDURE` с OUT-параметрами и `CALL` — нет.

**Задачи.**
1. `CREATE PROCEDURE name(params) [LANGUAGE sql] AS $$ body $$` — тело из нескольких SQL-стейтментов (разделитель `;`, доллар-квотирование по образцу function-парсера); хранение в catalog (системная таблица `DIESEL_PROCEDURES` по образцу function-хранения); `DROP PROCEDURE`.
2. `CALL name(args)`: исполнение тел в одной сессионной области; транзакционная семантика — процедура выполняется в транзакции вызывающего (без неявного COMMIT внутри; явные BEGIN/COMMIT в теле — syntax error с ясным сообщением, PG-совместимо по духу).
3. OUT/INOUT-параметры: именованные OUT-параметры возвращаются как result-set строка (по образцу PG `CALL` с OUT).
4. Привилегии: EXECUTE-привилегия на процедуру (интеграция с Authorizer); AUDIT логирует CALL с аргументами (redaction по P5-014 применяется).
5. Тесты: multi-statement тело, OUT-параметры, рекурсивный CALL (глубина-лимит 32, защита от бесконечной рекурсии), привилегии (нет EXECUTE → ошибка), catalog round-trip после рестарта.

**Файловые изменения.**
- `diesel/procedure/` (новый пакет: `ProcedureRegistry`, `CallQuery`), `diesel/QueryParser.java`, `diesel/Database.java`, `diesel/security/Authorizer.java` (EXECUTE), тесты `ProcedureTest`, `CallSemanticsTest`.

**Критерии готовности.**
- [ ] Multi-statement тело исполняется атомарно в транзакции вызывающего; ошибка в стейтменте 2/3 откатывает стейтмент 1 (тест).
- [ ] OUT-параметры возвращаются result-set'ом; рестарту устойчивость catalog (тест).
- [ ] EXECUTE-привилегия enforced (тест с непривилегированным пользователем).

---

### 113. Текстовый JSON-тип (text-preserving поверх JSONB-хранилища)

**ID:** P5-113
**Категория:** F. SQL surface
**Приоритет:** LOW
**Спринт:** 20
**Зависимости:** —
**Источники:** KNOWN_LIMITATIONS.md §26 + TYPES.md §1 (JSONB есть; текстового JSON нет) и §2-PG (нет `JSON`).

**Проблема.** Клиенты, завязанные на PG-совместимость (ORM, миграционные скрипты), используют `JSON` в DDL; сейчас это syntax error. Семантика PG-json: хранит текст как есть (ключи/пробелы сохраняются), читает как JSON.

**Задачи.**
1. `JSON` тип → `JsonbType`-хранилище + sidecar исходного текста (или хранить canonical+raw; решение: raw-каноничная пара, как AVRO-образец схема+данные); литералы принимают как текст, так и jsonb-форму.
2. Операторы: `->/->>/#>#>>/@>/&&` работают на парсед-представлении; текстовая идентичность: `SELECT col FROM t` возвращает исходный текст (PG-совместимо), а `col::text` — canonical.
3. Сериализация: DmlPayload/QueryResultMessage/AvroTypeMapper маппинг (string + json logical type — по образцу UUID).
4. Тесты: key-order/whitespace сохранение на SELECT; операторы на json-тексте; round-trip CSV/JSONL/AVRO/Arrow; SHOW CREATE TABLE печатает `JSON`.

**Файловые изменения.**
- `diesel/types/JsonType.java` (новый), `diesel/QueryParser.java` (resolveColumnJavaType + литералы), `diesel/wal/DmlPayload.java`, `diesel/net/messages/QueryResultMessage.java`, `diesel/storage/avro/AvroTypeMapper.java`, тесты `JsonTextTypeTest` (по чек-листу TYPES.md §4).

**Критерии готовности.**
- [ ] Текстовая идентичность: вставленный с пробелами/порядком ключей JSON возвращается байт-в-байт (тест).
- [ ] Все JSONB-операторы работают на JSON-колонке (parity-тесты).
- [ ] Чек-лист TYPES.md §4 пройден (сериализация всех путей).

---

### 114. Generated columns: GENERATED ALWAYS AS (expr) STORED/VIRTUAL

**ID:** P5-114
**Категория:** C. Semantics
**Приоритет:** MEDIUM
**Спринт:** 20
**Зависимости:** Выигрывает от P5-109 (агрегаты в выражениях не нужны — только скалярные выражения)
**Источники:** Зазор PG-паритета: в TYPES.md/KNOWN_LIMITATIONS не зафиксирован, но затрагивает тот же `CREATE TABLE`-путь (`parseColumnDefinition`); движок имеет `DefaultExpressionEvaluator` (TYPES.md §4 п.3) — готовая база для вычисления.

**Задачи.**
1. Синтаксис: `<col> <type> GENERATED ALWAYS AS (<expr>) [STORED|VIRTUAL]` (STORED — дефолт); IMMUTABLE-ограничение выражения (только колонки той же таблицы + детерминированные функции; запрет subquery/SEQUENCE/недетерминированных функций — явные ошибки).
2. INSERT/UPDATE: явная попытка записать в generated-колонку → error (`GENERATED ALWAYS`); `GENERATED BY DEFAULT` — опционально фаза 2.
3. Хранение STORED: значение материализуется в строке на INSERT/UPDATE (через тот же evaluator-путь, что DEFAULT, но от других колонок текущей строки); VIRTUAL: вычисляется на чтении (проекция).
4. Метаданные: v12 add-блок (generated-спека: expr-текст, режим); `SHOW CREATE TABLE` печатает определение; ALTER ADD/DROP generated — отдельный follow-up, в этом промпте — запрет с ясной ошибкой.
5. Индексы на generated (STORED) — разрешены (колонка физически в строке); UNIQUE — работает как обычно.
6. Тесты: вычисление на INSERT/UPDATE (включая обновление при изменении зависимой колонки), error при явной записи, restart-стабильность, индекс на generated-колонке, round-trip dump/restore (P5-001-совместимость).

**Файловые изменения.**
- `diesel/QueryParser.java` (parseColumnDefinition), `diesel/Table.java` (генерация на write + проекция VIRTUAL), `diesel/InsertQuery.java`/`diesel/UpdateQuery.java` (запрет записи), `diesel/ShowCreateTableQuery.java`, тесты `GeneratedColumnsTest`.

**Критерии готовности.**
- [ ] STORED generated пересчитывается на INSERT и на UPDATE зависимой колонки; VIRTUAL — корректно читается (тесты оба).
- [ ] Явная запись в GENERATED ALWAYS → ошибка; restart не теряет спеку (тест).
- [ ] Уникальный индекс на generated ловит дубли (тест).

---

### 115. FTS SQL-surface: TSVECTOR/TSQUERY типы, @@ оператор, ранкинг

**ID:** P5-115
**Категория:** F. SQL surface
**Приоритет:** MEDIUM
**Спринт:** 20
**Зависимости:** — (требуется верификация наличия FTS-индексов: TYPES.md §4-P4 утверждает «FTS-индексы уже есть» — если нет, первой задачей ввести inverted index по токенам по образцу ArrayGinIndex)
**Источники:** TYPES.md §2 (PG: нет `TSVECTOR/TSQUERY` — «FTS-индексы есть, но типов нет») и §4-P4.

**Задачи.**
1. `TSVECTOR` тип: хранение разобранного вектора (токен → позиции), литерал `'a:1 b:2'`, функции `to_tsvector([cfg], text)` (встроенная конфигурация `simple`/`english`: lower-case, стоп-слова english, стемминг — минимальный snowball-подобный; конфиг-плагин — out of scope), `length()`.
2. `TSQUERY` тип: `'a & b | !c'` с операторами `& | ! ()` + `:*` prefix; `to_tsquery`, `plainto_tsquery`.
3. Оператор `@@` (tsvector MATCH tsquery / text @@ text через implicit to_tsvector) — интеграция в парсер предикатов и pushdown-валидацию по образцу JSONB-предикатов.
4. Ранкинг: `ts_rank/ts_rank_cd` (покрытие/позиционные веса) + `setweight` — минимальная корректная формула, документированная.
5. Индекс: `CREATE INDEX ... USING GIN (col)` для FTS-колонок (или расширение существующего gin-пути) — lookup `@@` идёт через индекс (EXPLAIN `Index:` строка).
6. Тесты: парсинг/матчинг матрица (& | ! :*), ранкинг-порядок соответствует ожиданиям, индексное ускорение ≥10× на 100k документах (замер), языковая конфигурация по умолчанию simple.

**Файловые изменения.**
- `diesel/types/{TsVectorType,TsQueryType}.java` (новые), `diesel/fts/` (tokenizer/ranker — новый пакет), `diesel/QueryParser.java`, `diesel/CreateIndexQueryBase.java` (USING GIN), тесты `FtsSurfaceTest`, `FtsRankTest`.

**Критерии готовности.**
- [ ] `@@` матчинг полной булевой семантикой green (матрица тестов); text-форма работает.
- [ ] Индексный путь выбирается и даёт ≥10× на 100k документов (замер в тесте).
- [ ] `ts_rank` упорядочивает осмысленно (контрактный тест с фиксированными ожиданиями).

---

## Этап 16 — Security и DR в глубину (Sprint 21)

### 116. Network ACL (pg_hba-style) + аудит-атрибуция legacy-порта

**ID:** P5-116
**Категория:** B. Security
**Приоритет:** HIGH
**Спринт:** 21
**Зависимости:** После P5-004 (legacy-порт дефолт-off — ACL не маскирует открытый порт)
**Источники:** Пробел против §14/§15: нет host-based правил (кто с каких IP/подсетей, каким пользователям, с/без TLS может коннектиться); legacy-порт аудируется как `embedded` без user/IP (KNOWN_LIMITATIONS §15).

**Задачи.**
1. `pg_hba`-аналог: конфиг `hba.rules` (файл `data/pg_hba.conf`-стиля, строки `type database user address [auth-options]`, first-match) + системная таблица `DIESEL_HBA` (SQL-управление: `CREATE HBA RULE ...`, приоритет строки). Решения: `allow`/`reject`/`require-tls`/`require-mtls`.
2. Enforcement на accept-точках обоих портов (3306 и legacy): до аутентификации — allow/reject по адресу; `require-tls` гейтит downgrade (tls.enabled=false + правило require-tls → отказ соединения с ясным сообщением).
3. Аудит-атрибуция legacy: минимальный session-context в v1-адаптере ( synthesized session id, source IP = socket peer, user = `legacy` либо из первого AUTH-хендшейка P5-004-п.2, если реализован) — AUDIT USER_NAME/SOURCE_IP перестают быть `embedded`.
4. Интеграция с brute-force (P5-083): reject-правила ускоряют бан; `require-mtls` — отдельный счётчик метрики.
5. Тесты: матрица allow/reject/require-tls/require-mtls; first-match побеждает; legacy-соединение в audit с реальным IP; reload правил без рестарта (file-watch или `SELECT reload_hba()`).

**Файловые изменения.**
- `diesel/security/HbaRules.java` + `HbaRule.java` (новые), `diesel/DatabaseServer.java`, `diesel/legacy/LegacyProtocolAdapter.java`, `diesel/security/AuditLogger.java` (IP-проброс), `config.properties` (образец), тесты `HbaRulesTest` (network).

**Критерии готовности.**
- [ ] Матрица правил green (allow/reject/tls/mtls × порты); first-match детерминирован (тест).
- [ ] Audit legacy-порта содержит реальный source IP (тест на appender/audit-таблицу).
- [ ] Fail-close: битое правило/файл = start refusal (fail-fast по образцу TLS-keystore).

---

### 117. Гигиена credentials: env/file-based пароли, исключение `--password` из process list

**ID:** P5-117
**Категория:** B. Security
**Приоритет:** MEDIUM
**Спринт:** 21
**Зависимости:** —
**Источники:** KNOWN_LIMITATIONS.md §14: `--password` виден в OS process list; workaround «env vars or protected environment» — но CLI-флаг остаётся ловушкой.

**Задачи.**
1. Клиент: `--password` deprecated (WARN) в пользу `--password-env VAR` (дефолт `DIESEL_PASSWORD`), `--password-file <path>` (права 0600 проверяются, иначе отказ); интерактивный prompt при отсутствии всех источников (echo off по образцу существующего prompt-ввода, если есть; иначе добавить).
2. Сервер bootstrap-admin: `security.auth.bootstrap-admin` поток создаёт админа с паролем из env/file (тот же механизм), никогда не из CLI.
3. Документация: `docs/security.md` раздел credential hygiene; KNOWN_LIMITATIONS §14 обновить (флаг deprecated, а не workaround).
4. Тесты: env/file варианты коннекта green; `--password` печатает WARN но работает (обратная совместимость); файл с правами 0644 → отказ; отсутствие пароля → интерактивный prompt (мок-ввод).

**Файловые изменения.**
- CLI-классы клиента (`DatabaseClient` main-обёртка), `diesel/DatabaseServer.java` (bootstrap), `docs/security.md`, `KNOWN_LIMITATIONS.md` §14, тесты `CredentialHygieneTest` (network).

**Критерии готовности.**
- [ ] ps-видимость пароля исключена для env/file-путей; `--password` с WARN (тест на аргумент-парсинг).
- [ ] bootstrap-admin работает с env/file-паролем (тест).
- [ ] Файл-пароль с неверными правами → отказ с ясной ошибкой (тест).

---

### 118. TLS hot-reload (ротация keystore/SNI-сертификатов без рестарта) + метрики истечения

**ID:** P5-118
**Категория:** B. Security / Ops
**Приоритет:** MEDIUM
**Спринт:** 21
**Зависимости:** —
**Источники:** KNOWN_LIMITATIONS.md §16: `DIESEL_TENANTS` читается один раз при старте (restart to apply changes); нет автоматизированного теста на истечение.

**Задачи.**
1. File-watch на `tls.keystore.path` и SNI-keystore путях (java.nio WatchService, дебаунс 2s): перечитывание keystore + tenant-таблицы атомарно (double-buffer SSLSocketFactory-контекста; в-flight хендшейки не ломаются).
2. SQL `RELOAD TLS` — явная альтернатива file-watch (для сетапов без watch-сервиса).
3. Мониторинг: метрики `tls_cert_expiry_days{alias,host}` (парсинг X509 из keystore, обновление при reload) + WARN-лог при <30/<7 днях; Admin API `/api/tls/status` (aliases, expiry, активная фабрика версия).
4. Тесты: замена keystore-файла на лету → новые хендшейки с новым сертификатом (реальный SSLSocket-клиент), старые сессии живы; RELOAD TLS эквивалентен; expiry-метрика корректна для самоподписанного фикстурного серта.

**Файловые изменения.**
- `diesel/net/TlsContextManager.java` (новый/рефакторинг существующего TLS-пути), `diesel/DatabaseServer.java`, `diesel/AdminApi.java`, `diesel/ConfigKeys.java`, тесты `TlsReloadTest` (network).

**Критерии готовности.**
- [ ] Ротация сертификата без рестарта: новый хендшейк видит новый серт, существующая сессия не разрывается (тест).
- [ ] `tls_cert_expiry_days` присутствует и обновляется при reload (тест).
- [ ] Битый новый keystore → сохраняется старый контекст + ERROR (fail-safe, не fail-open).

---

### 119. Шифрование бэкапов (envelope, KMS-wrapped DEK) + BackupTarget: S3/GCS/Azure

**ID:** P5-119
**Категория:** A. Backup / DR
**Приоритет:** HIGH
**Спринт:** 21
**Зависимости:** После P5-003 (реальный checkpoint LSN в манифесте); переиспользует KMS/Vault-провайдеры TDE (PROMPT_STATUS: `KmsProvider`/`VaultProvider`)
**Источники:** Гэп DR-цепочки: TDE шифрует страницы в покое, но LogicalDump/PhysicalBackup-потоки уходят на диск/стор открытыми; off-site DR требует передачи бэкапов наружу — сейчас только ручное копирование файлов.

**Задачи.**
1. Envelope-шифрование бэкапов: per-backup DEK (AES-256-GCM), DEK оборачивается master-ключом через существующий KMS/Vault-провайдер; формат манифеста v2 (alg, dek-wrap, iv, размеры, checksums — совместимо-расширяемо); восстановление требует доступа к KMS (флаг `--skip-decrypt` для открытых бэкапов — default off).
2. Pluggable `BackupTarget` интерфейс: `LocalTarget` (дефолт), `S3Target` (минимальный AWS SDK v2 или s3 REST-подпись — решение по размеру зависимостей, с учётом риска fat-jar P5-031: вынести в optional-модуль `dieseldb-backup-s3`), `GcsTarget`/`AzureTarget` — интерфейс готов, реализации фаза 2 (задокументировать).
3. Потоковая заливка: multipart-upload для больших бэкапов (часть = N MB), resume/verify по манифесту; retention-метки (tags) на объектах.
4. Restore-обратный путь: скачивание + verify (manifest checksum) + decrypt перед restore; интеграция с restore-drill P5-004→P5-074: drill может тянуть бэкап с S3 напрямую.
5. Секреты: access-key/secret — только env/file (правило P5-019/P5-117), не config.properties plaintext.
6. Тесты: round-trip encrypted backup через KMS-mock; restore без KMS-доступа → ясная ошибка; S3Target через localstack/testcontainers или HTTP-стаб (если недоступно — contract-тест интерфейса + ручной замер в docs); манифест v1 читается (обратная совместимость).

**Файловые изменения.**
- `diesel/backup/{BackupEncryption,BackupTarget,S3BackupTarget}.java`, `diesel/backup/PhysicalBackup.java` (манифест v2 + потоки), `pom.xml` (optional-модуль), `docs/backup.md`, `KNOWN_LIMITATIONS.md` §25 (апдейт), тесты `BackupEncryptionTest`, `S3BackupTargetContractTest`.

**Критерии готовности.**
- [ ] Зашифрованный бэкап: дамп снаружи не читается без KMS; restore с KMS идентичен исходным данным (round-trip тест).
- [ ] S3Target: multipart-заливка + verify green на стабе/эмуляторе; интерфейс позволяет GCS/Azure без изменений ядра (тест на вторую in-memory реализацию).
- [ ] Манифест v1-бэкапы restore'ятся без изменений (регресс).

---

### 120. Инкрементальный физический бэкап (changed-page tracking по LSN)

**ID:** P5-120
**Категория:** A. Backup / DR
**Приоритет:** HIGH
**Спринт:** 21
**Зависимости:** После P5-003; усиливается P5-013 (CRC-страниц — верификация дельт)
**Источники:** Полный физический бэкап каждый раз = полная копия dataDir; для 100+ GB баз (в перспективе роста) это неподъёмно по окну/каналу — промежуточный уровень DR между full и PITR отсутствует.

**Задачи.**
1. Changed-page tracking: страница несёт pageLSN (проверить наличие; если нет — ввести v12 add-блок метаданных страницы, не ломая layout); Bitmap/Filer-индекс «грязных» страниц с последнего full/delta (persist в `data/incr/`).
2. `DieselBackup --incremental`: копирует только страницы с pageLSN > prevLSN + WAL-сегменты окна + delta-манифест (base-backup-id, LSN-диапазон, список страниц, CRC); merge-проверка целостности (restore chain: full + N дельт).
3. Merge/verify-утилита: `DieselBackup --merge full + deltas → materialized full` (в т.ч. в памяти/на лету при restore); restore из цепочки = автоматический merge во временный каталог + стандартный restore.
4. Retention: политика `backup.retention.full.days` / `incremental.days` — автоочистка цепочек (с защитой: нельзя удалить full, на который ссылаются живые дельты).
5. Тесты: full → N дней дельт (мутируемое подмножество страниц) → crash → restore chain идентичен эталону; обрыв цепочки (удалена средняя дельта) → ясная ошибка; retention не рвёт живые цепочки; объём дельты ≪ full (замер: дельта после 5% изменений <20% размера full).

**Файловые изменения.**
- `diesel/backup/{IncrementalBackup,DeltaManifest,BackupChain}.java`, `diesel/storage/page/` (pageLSN гейт, если отсутствует), CLI/Admin API, `docs/backup.md`, тесты `IncrementalBackupTest`.

**Критерии готовности.**
- [ ] Цепочка full+дельты восстанавливает состояние побайтово-эквивалентно полному бэкапу на контрольной точке (тест 3 итерации).
- [ ] Разрыв цепочки → явная ошибка «backup chain incomplete at delta X» (тест).
- [ ] Дельта после 5% мутаций <20% размера full (замер в тесте).

---

## Этап 17 — Reliability engineering (Sprint 22)

### 121. Deadlock-детектор (wait-for graph, жертва) + lock_wait_timeout

**ID:** P5-121
**Категория:** G. Concurrency
**Приоритет:** HIGH
**Спринт:** 22
**Зависимости:** Прямо после P5-011 (FOR UPDATE row locks) — детектор поверх того же lock manager
**Источники:** Пробел, порождённый P5-011: row-level блокировки без wait-for анализа гарантированно дают взаимные блокировки под конкурентным UPDATE-паттерном; NOWAIT — обходной путь для приложений, а не защита движка.

**Задачи.**
1. Wait-for graph в lock manager: при блокировке потока на row lock — ребро (holder → waiter); детектор — фоновый проход каждые `lock.deadlock.check.ms` (дефолт 100) + on-wait точечная проверка; цикл → выбор жертвы (минимум работы: младший xid, затем минимум удерживаемых lock'ов), `DieselException DEADLOCK` у жертвы с разблокировкой.
2. `lock_wait_timeout` (config, дефолт 5s, 0=∞): истёкшее ожидание → error независимо от deadlock-статуса (PG-совместимая семантика).
3. Метрики: `diesel_deadlocks_total`, `diesel_lock_waits_total{table}`, histogram ожидания; событие в slow-query log v2 (P5-081-интеграция при наличии).
4. Интеграция SHOW LOCKS (P5-077): колонка WAITING/GRANTED + wait-for цепочки.
5. Тесты: детерминированный deadlock 2 и 3 сессий (latch-координированный) → ровно одна жертва, вторая транзакция завершается; lock_wait_timeout без deadlock; граф очищается при release (нет утечки рёбер — тест на размер структуры).

**Файловые изменения.**
- `diesel/lock/` (новый пакет manager+detector, либо расширение существующего lock-пути P5-011), `diesel/ConfigKeys.java`, метрики, `diesel/ShowLocksQuery`-интеграция (P5-077), тесты `DeadlockDetectorTest`, `LockWaitTimeoutTest` (concurrency).

**Критерии готовности.**
- [ ] Детерминированный 2-сессионный deadlock: одна сессия получает DEADLOCK, другая коммитит (тест с latch).
- [ ] lock_wait_timeout срабатывает без deadlock с ясным error (тест).
- [ ] `diesel_deadlocks_total` инкрементируется; wait-for graph пуст после завершения всех сессий (утечка-контроль).

---

### 122. Background scrubber: фоновая проверка CRC страниц + карантин

**ID:** P5-122
**Категория:** H. Storage reliability
**Приоритет:** MEDIUM
**Спринт:** 22
**Зависимости:** После P5-013 (CRC32C на PageHeader)
**Источники:** P5-013 детектит повреждение при чтении — но чтение случайно: страницы, к которым не обращаются, могут гнить молча до момента restore. Scrubber — стандартная практика (ZFS/pg_amcheck-аналог).

**Задачи.**
1. Демон `diesel-scrubber`: проход по всем страницам dataDir (pages.db + sidecar-файлы) с verify CRC (rate-limit `scrub.rate.mb.sec`, дефолт 50, приоритет ниже пользовательского I/O); расписание `scrub.interval.hours` (дефолт 24) + ручной `SCRUB START/STATUS` SQL и Admin API.
2. Обнаруженная битая страница: карантин (копия во `data/quarantine/` с метаданными), попытка восстановления из реплики (если standby-attach жив — P5-018-интеграция; иначе mark-corrupt + WARN), метрика `diesel_scrub_corruptions_total{file,page}` + алерт-кандидат для P5-056.
3. Отчёт: последний проход `{pages, corrupted, repaired, durationMs}` в системной таблице `DIESEL_SCRUB_STATUS`; fail-open по дизайну (scrub не блокирует запросы).
4. Тесты: инжекция бита страницы (flip byte) между проходами → детект, карантин, репорт; rate-limit соблюдается (замер окон); restart-стойкость статуса.

**Файловые изменения.**
- `diesel/storage/page/PageScrubber.java` (новый), `diesel/Database.java` (диспетчер демона), `diesel/ConfigKeys.java`, метрики, тесты `PageScrubberTest`.

**Критерии готовности.**
- [ ] Инжектированная порча детектится следующим проходом, страница карантинится, отчёт корректен (тест).
- [ ] Пользовательские запросы не деградируют сверх rate-limit-бюджета (тест-замер).
- [ ] `DIESEL_SCRUB_STATUS` round-trip через restart (тест).

---

### 123. CHECKDB: кросс-валидация catalog ↔ data ↔ index, repair-отчёт

**ID:** P5-123
**Категория:** H. Storage reliability
**Приоритет:** HIGH
**Спринт:** 22
**Зависимости:** После P5-013; усиливается P5-086 (catalog-полнота)
**Источники:** Операционный пробел: у эксплуатанта нет способа ответить «здорова ли база» без полного restore-drill (P5-074 — тяжёлый путь). CHECKDB — стандартный инструмент SQL Server-подобной дисциплины эксплуатации.

**Задачи.**
1. `CHECKDB [TABLE t] [MODE quick|full]`: quick — CRC всех страниц/файлов + валидность catalog-записей (все таблицы имеют data-файлы, формат `.table` парсится); full — дополнительно heap↔index cross-check (для каждого индекса: все ключи индекса указывают на живые строки, все строки попадают в индексы) + constraints revalidation (PK/UNIQUE/FK/CHECK выборочно) + WAL-chain целостность (segment sequence, LSN-монотонность).
2. Repair-отвёт: структурированный отчёт `{level, object, issue, suggested_action}` (REBUILD INDEX / RESTORE FROM BACKUP / DROP ORPHAN); авто-repair — только rebuild индексов флагом `WITH REPAIR INDEXES` (остальное — advisory).
3. Интеграция: Admin API `/api/checkdb`, CLI `DieselCheckdb`, опциональный post-restore авто-чек (флаг конфига `checkdb.on.restore=true`, дефолт false).
4. Тесты: инжекции — порча CRC, расхождение index/heap (удалённая строка в индексе), разрыв WAL-цепочки, orphan catalog entry; каждая находится с корректным suggested_action; rebuild чинит индексное расхождение.

**Файловые изменения.**
- `diesel/maintenance/CheckdbTool.java` + валидаторы (новый пакет), `diesel/AdminApi.java`, CLI, `docs/maintenance.md`, тесты `CheckdbTest` (storage/core).

**Критерии готовности.**
- [ ] Все 4 класса инжекций детектятся с корректным уровнем и suggested_action (тесты).
- [ ] `WITH REPAIR INDEXES` восстанавливает индексное расхождение; данные не теряются (тест).
- [ ] full-проход на тестовой базе завершается ≤ заданного бюджета (порог в тесте, не гейт timing).

---

### 124. SQL-фаззинг + дифференциальное тестирование против PostgreSQL (nightly)

**ID:** P5-124
**Категория:** T. Test infrastructure
**Приоритет:** HIGH
**Спринт:** 22
**Зависимости:** После P5-090 (детерминизированный CI — фаззеру нужен стабильный фундамент)
**Источники:** Хаос/линейность (P5-052..055) проверяют инфраструктурную отказоустойчивость, но не семантику SQL: парсер/планировщик/исполнитель никогда не прогоняются случайными запросами; краши семантики (неверный результат без exception) невидимы.

**Задачи.**
1. Грамматический фаззер: генератор случайных валидных SQL-запросов по грамматике DieselDB (SELECT/JOIN/UNION/subquery/CTE/window/агрегаты — включая новые P5-109..115 при их готовности), встраиваемый в CI-nightly (job `nightly-fuzz`, cron): crash-fuzz (каталог не должен падать/зависать; assertion-фреймворк движка остаётся включённым).
2. Differential-раннер: тот же генератор → исполнение на DieselDB и PostgreSQL (testcontainers) с сравнением результатов (multiset-parity с нормализацией типов/порядка); расхождения — артефакт-корпус `target/fuzz-findings/` (SQL + планы) в upload-артефакты job'а; seed-корпус в репо `src/test/resources/fuzz-corpus/`.
3. Metamorphic-проверки без PG: детерминированность (один запрос → один результат N раз), idempotence VIEW материализации, эквивалентности переписываний (DISTINCT-UNION vs UNION ALL дедуп и т.п.).
4. Минимизация находок: редьюсер (ddmin-подобный) уменьшает SQL до минимального воспроизводящего (opt-in, `-Dfuzz.minimize=true`).
5. Тесты: self-check фаззера (генерация валидна — парсится без syntax error в 100% случаев на smoke-выборке), differential на 5k сидах nightly green по построению.

**Файловые изменения.**
- `src/test/java/diesel/fuzz/` (генератор, раннер, дифф-нормализатор, минимайзер — test-only), `.github/workflows/fuzz-nightly.yml` (новый workflow), `src/test/resources/fuzz-corpus/`, `docs/testing.md`, `analytics/TESTS4.md`-запись (TESTS-23).

**Критерии готовности.**
- [ ] Nightly job green: 50k сгенерированных запросов без краша/зависания движка (crash-fuzz).
- [ ] Differential-модуль сравнивает против PG на ≥5k сидах, находка = корпус-артефакт (self-check тест).
- [ ] Находки не блокируют CI (отдельный nightly, как flaky-nightly), но пишут `fuzz-findings` summary в job summary.

---

### 125. Supply-chain: CodeQL/SpotBugs/OWASP dependency-check + SBOM в релизах

**ID:** P5-125
**Категория:** U. Distribution / Security
**Приоритет:** MEDIUM
**Спринт:** 22
**Зависимости:** Параллельно P5-030 (Maven Central) — артефакты должны быть чистыми до публикации; CI-инфраструктура существует
**Источники:** Пробел supply-chain готовности: публикация в Central (P5-030) и Docker Hub (P5-033) без SAST/CVE-сканирования и SBOM — риск публикации уязвимых транзитивов (релевантно: fat-jar P5-031 с hadoop-транзитивами Parquet P5-091+).

**Задачи.**
1. CodeQL (Java) — workflow на PR/push (`.github/workflows/codeql.yml`), блокирующий на severity high+ (после начального прогона и разбора находок; первый прогон может быть advisory — зафиксировать baseline).
2. SpotBugs (профиль `sast`, exclude-фильтр для известных ложных) — advisory в CI, блокирующий только новые high-паттерны (baseline-файл).
3. OWASP dependency-check (`dependency-check-maven`, профиль `sast`, suppression-файл под контролем версий) — блокирующий на CVSS ≥7; скан каждого релиза.
4. SBOM: CycloneDX-maven-plugin (`make release` артефакт `target/bom.json`), прикрепление к GitHub Release (workflow `release` обновление); Docker-образ — SBOM-лабель/артефакт (buildx `--sbom`).
5. Тесты/проверки: workflow-файлы валидны (YAML-линт), dependency-check проходит на текущем дереве (или suppression с обоснованием), SBOM генерируется и содержит все артефакты (`bom.json` sanity-check в CI).

**Файловые изменения.**
- `.github/workflows/codeql.yml`, `.github/workflows/sast.yml`, `pom.xml` (профили spotbugs/dependency-check/cyclonedx), `scripts/spotbugs-excludes.xml`, `scripts/owasp-suppressions.xml`, `docs/distribution.md` (раздел supply-chain), `analytics/TESTS4.md`-запись.

**Критерии готовности.**
- [ ] CodeQL + dependency-check блокируют PR с high-находками (тестовый PR с инжектированной уязвимостью — валидация workflow в fork/ветке).
- [ ] `bom.json` генерируется `make release`-пайплайном и прикрепляется к релизу (проверка workflow).
- [ ] Текущее дерево: 0 неподавленных high CVE в транзитивах (отчёт прикладывается к промпту).

---

### 126. Logical replication slots / CDC (logical decoding WAL, row-level stream)

**ID:** P5-126
**Категория:** V. Replication / Integration
**Приоритет:** HIGH
**Спринт:** 22
**Зависимости:** После P5-018 (failover wiring) и P5-120 (LSN-инфраструктура бэкапов); WAL-формат стабилен
**Источники:** Интеграционный пробел экосистемы: streaming-replication (hot standby) есть, но внешние системы (кэши, витрины, ETL, Debezium-паттерн) могут получать изменения только polling'ом — нет row-level change stream.

**Задачи.**
1. Logical decoding: ретроспективное чтение WAL (DmlPayload уже типизирован — TYPES.md §4 п.5) в поток row-level событий `{lsn, txid, op, table, old, new}`; snapshot-экспорт для инициализации consumer'а (consistent point = checkpoint LSN из P5-003).
2. Slots: `CREATE_REPLICATION_SLOT name [TEMPORARY]`, `DROP_REPLICATION_SLOT`, `pg_catalog`-подобные представления (DIESEL_REPLICATION_SLOTS: name, confirmed_lsn, active, created_at); задержка подтверждения → retention WAL-сегментов (не удалять сегменты старше min(confirmed_lsn) активных слотов — интеграция с WAL-архиватором; при переполнении — explicit error создания слота).
3. Delivery: встроенный CDC-endpoint (Admin API SSE/WebSocket или отдельный порт с простым framed-протоколом — решение по образцу libpq-сервера) + at-least-once семантика (consumer подтверждает LSN; replay после reconnect по confirmed_lsn).
4. Schema evolution: изменение схемы таблицы с активным слотом — событие `schema_change` в потоке (consumer сам решает); DROP таблицы — `truncate/drop` события.
5. Тесты: insert/update/delete → события в порядке LSN; транзакционная гранулярность (commit-order, rollback не публикуется); reconnect с replay с confirmed_lsn; slot без подтверждения удерживает WAL (тест на retention) + ошибка при исчерпании лимита удержания.

**Файловые изменения.**
- `diesel/replication/logical/` (новый пакет: `LogicalDecoder`, `ReplicationSlotManager`, `CdcStreamEndpoint`), `diesel/recovery/` (WAL-read интеграция), `diesel/QueryParser.java` (slot SQL), тесты `LogicalReplicationTest` (network/concurrency).

**Критерии готовности.**
- [ ] Insert+update+delete публикуются в commit-order; rollback не виден (контрактный тест).
- [ ] Consumer reconnect по confirmed_lsn → at-least-once без дублей выше подтверждённого LSN (тест).
- [ ] Активный слот удерживает WAL-сегменты; удаление слота освобождает retention (тест).

---

### 127. Per-principal governance: квоты памяти/конкурентности/стоимости на пользователя

**ID:** P5-127
**Категория:** W. Governance
**Приоритет:** MEDIUM
**Спринт:** 22
**Зависимости:** Усиливается P5-078 (global memory guard) и P5-068 (idle-менеджер); CBO-стоимость из существующего CostEstimator
**Источники:** Пробел multi-tenant готовности: глобальные guard'ы защищают движок, но один «тяжёлый» пользователь может вытеснить остальных (fairness-пробел); нет per-user лимитов.

**Задачи.**
1. Per-user лимиты (системная таблица `DIESEL_USER_QUOTAS` + defaults в конфиге): `max_concurrent_queries`, `query_memory_budget.mb` (hard cap на исполнение запроса сессии), `max_rows_returned` (переопределение max.result.rows), `cost_ceiling` (оценка CostEstimator > потолка → отказ до исполнения).
2. Enforcement: admission-control на вход запроса (concurrent-счётчик сессии), memory-budget — учёт peak-аллокаций исполнителя (интеграция с spill-фреймворком P5-065: превышение → принудительный spill или abort по политике), cost-ceiling — pre-check планом.
3. Наблюдаемость: метрики `diesel_quota_rejected_total{user,reason}`, отражение в slow-query log; `SHOW MY QUOTAS` / админ-просмотр всех.
4. Тесты: пользователь с budget=64mb на join 600×600 получает abort/spill-политику, соседний пользователь не затронут; concurrent-лимит (3-й одновременный запрос → wait/отказ по политике); cost-ceiling отсекает известный тяжёлый план до старта.

**Файловые изменения.**
- `diesel/governance/` (новый пакет: `QuotaManager`, `UserQuotas`), `diesel/Database.java` (admission точка), `diesel/ConfigKeys.java`, метрики, тесты `UserQuotasTest` (concurrency).

**Критерии готовности.**
- [ ] Превышение memory-budget не влияет на сессии других пользователей (изоляционный тест).
- [ ] Cost-ceiling отказывает до начала исполнения (тест на план-оценку).
- [ ] Метрики rejected по причинам инкрементируются; `SHOW MY QUOTAS` корректно (тесты).

---

### 128. Static data masking: профили маскирования для дампов (non-prod clones)

**ID:** P5-128
**Категория:** A. Backup / Compliance
**Приоритет:** MEDIUM
**Спринт:** 22
**Зависимости:** После P5-001 (LogicalDump-поток)
**Источники:** Пробел compliance-готовности: P5-014 redaction закрывает логи, но дампы для тестовых контуров содержат production-PII без штатного способа обезличить (ручной SQL после restore — типичная дыра процесса).

**Задачи.**
1. Профили маскирования: системная таблица `DIESEL_MASKING_RULES` (table, column, strategy, params): `null | constant | shuffle | hash | format_preserving (regex-shape) | fake (faker-подобная генерация: email/name/phone — встроенные генераторы без внешних зависимостей)`; режимы `deterministic` (стабильно по значению — joinability в клоне) / `random`.
2. Интеграция с LogicalDump: `DUMP ... WITH MASKING PROFILE <name>` — правила применяются в потоке дампа (P5-001-стриминг сохраняется); метаданные: профиль в заголовке дампа (для аудита: «дамп обезличен»).
3. Проверки: masking не ломает типы/constraints (unique-столбцы получают уникальные маскированные значения — strategy-контракт), FK-совместимость shuffle в пределах таблицы.
4. Тесты: round-trip masked-dump → restore — значения замаскированы по стратегии, формат сохранён (email остаётся email), детерминизм (одно значение → одна маска), unique-индексы не нарушены; audit-запись о применении профиля.

**Файловые изменения.**
- `diesel/masking/` (новый пакет: `MaskingRule`, `MaskingEngine` + генераторы), `diesel/backup/LogicalDump.java` (опция), `diesel/QueryParser.java` (WITH MASKING), тесты `StaticMaskingTest`.

**Критерии готовности.**
- [ ] Каждая стратегия маскирует согласно контракту (значение+формат), детерминизм-режим стабилен (тесты матрицы).
- [ ] Masked dump round-trip green; UNIQUE/PK constraints не нарушены (тест).
- [ ] Применение профиля записано в audit (тест).

---

### 129. Result cache: инвалидация по mtime/epoch для внешних изменений файлов

**ID:** P5-129
**Категория:** K. Cache correctness
**Приоритет:** LOW
**Спринт:** 22
**Зависимости:** —
**Источники:** KNOWN_LIMITATIONS.md §27: изменения файлов вне движка (внешние записи в CSV/JSONL) не инвалидируют result cache до TTL — stale-результаты для reload-паттернов.

**Задачи.**
1. Storage-epoch per table: mtime+size data-файла (и sidecar-файлов) на load; детектор на access (дешёвая проверка mtime при cache-lookup) + file-watch (WatchService, опционально `cache.filewatch=true`).
2. Интеграция с CacheKey: epoch входит в ключ (по образцу P5-103 parquet-epoch) — внешняя мутация мгновенно делает старые записи недостижимыми; TTL остаётся вторым рубежом.
3. `FLUSH CACHE`-семантика не меняется; документация §27 → RESOLVED с оговоркой про сетевые ФС (mtime-гранулярность).
4. Тесты: внешняя запись в CSV → SELECT без FLUSH CACHE видит новые данные (cache-hit на старое невозможен); engine-DML путь не деградирует (epoch-инкремент по DML — тест на counters); file-watch детектит touch+append.

**Файловые изменения.**
- `diesel/cache/CacheKey.java` (epoch-компонент), `diesel/Table.java` (epoch/mtime-инфо), `diesel/cache/` (watch-детектор опционально), `KNOWN_LIMITATIONS.md` §27, тесты `ResultCacheExternalInvalidationTest`.

**Критерии готовности.**
- [ ] Внешнее изменение файла инвалидирует кэш до TTL (контрактный тест без FLUSH CACHE).
- [ ] Engine-DML инвалидация не дублируется лишней работой (counters-тест); `make test` green.

---

### 130. removeRow: харднинг физической конкурентности (известный lack of locks, §18)

**ID:** P5-130
**Категория:** G. Concurrency
**Приоритет:** HIGH
**Спринт:** 22
**Зависимости:** До масштабного внедрения P5-085 (ALTER hardening) желательно; пересекается с P5-121 (lock manager — removeRow берёт те же примитивы)
**Источники:** KNOWN_LIMITATIONS.md §18: «Physical `removeRow` during copy is supported (REMOVE event), but its concurrency with other removeRow is not synchronized — a pre-existing lack of locks in `removeRow`» — зафиксированная незащищённая гонка в движке.

**Проблема.** Два конкурентных физических удаления (например, два DELETE с условием, пересекающимся на строках, или DELETE параллельно copy-on-write публикации) могут сдвигать индексы одновременно — классический индекс-shift race: потерянные удаления, дубли индексных записей, повреждение covering-индексов.

**Задачи.**
1. Защита removeRow теми же примитивами, что и addRow/updateRowInPlace (table write lock или striped row-locks при миграции на P5-121-примитивы): per-table lock вокруг index-shift секции; readers не блокируются дольше существующего пути.
2. Реестр физических операций: валидация, что REMOVE/добавление во время активного copy-on-write публикации идут через журнал (§18-механизм), а не напрямую — assert-путь в тестах.
3. Регрессионные тесты: N потоков DELETE с пересекающимися WHERE на 100k строк — итоговое количество строк и индексные структуры корректны (count + index-scan parity); DELETE, пересекающийся с TRUNCATE/ALTER COPY (barrier-корректность); deadlock-free проверка (lock ordering документирован).
4. Perf-контроль: DELETE- throughput не деградирует >10% на single-thread пути (timing-замер в тесте, не гейт).

**Файловые изменения.**
- `diesel/Table.java` (removeRow lock-секция), `diesel/Database.java` (call-site аудит: все физические удаления через одну точку), тесты `ConcurrentRemoveRowTest` (concurrency).

**Критерии готовности.**
- [ ] N-поточный DELETE с пересечениями: итоговый count и индекс-parity корректны (стресс-тест, ранее воспроизводил гонку).
- [ ] Lock-ordering документирован (addRow < removeRow < swap-публикация), нет deadlock в mixed-workload тесте.
- [ ] Single-thread DELETE не деградировал >10% (замер).

---

## План спринтов (сводка)

> Порядок разделов отражает порядок документа: сначала production-readiness (P5-065..090, спринты 13–18), затем Apache Parquet (P5-091..100, спринт 12) и закрытие Parquet-roadmap (P5-101..103), затем v1.4-серия (P5-104..130, спринты 19–22).

### Sprint 1 (P5-001..004): DR + security — критический минимум
- LogicalDump (реальный дамп) → LogicalRestore (атомарный импорт) → PhysicalBackup LSN
- Legacy-порт 5440 RCE-харднинг (дефолт off)

### Sprint 2 (P5-005..011): семантика SQL
- READ_COMMITTED дефолт → statement/transaction snapshot
- Декларативные констрейнты: именованные → ALTER CONSTRAINT → DEFERRABLE → EXCLUDE
- FOR UPDATE + SKIP LOCKED / NOWAIT

### Sprint 3 (P5-012..019): исполнитель, storage, ops
- OUTER JOIN spill, PageHeader CRC32C, редакция логов, метрика длительности
- executeBatch ре-аудит, per-table storage через SQL, failover wiring, secrets/SHOW/O_DIRECT

### Sprint 4–5 (P5-020..029): Apache Arrow storage (серия из 10)
- Фундамент → схема → IPC-запись → дельты → индексы → pushdown/vectorized → компрессия → bulk → статистика/CBO → профили + конверсия

### Sprint 6 (P5-030..036): дистрибуция
- Maven Central → one-file инсталлятор → Linux deb/rpm → Docker Hub → Gradle → Spring Boot starter → GraalVM native

### Sprint 7 (P5-037..039): AI + драйверы (начало)
- MCP-сервер → ACP-сервер → TypeScript-драйвер

### Sprint 8 (P5-040..044): драйверы
- C# → C++ → PHP → Elixir → Hibernate dialect

### Sprint 9 (P5-045..051): бенчмарки
- TPC-C multi-dataset → TPC-H multi-dataset → YCSB → pgbench → sysbench → LinkBench → DBT2

### Sprint 10 (P5-052..056): корректность + ops
- Jepsen → линейность → Chaos Mesh/Litmus → soak/aging → k8s production-манифесты

### Sprint 11 (P5-057..064): SQL-типы (TYPES.md P0/P1)
- Алиасы → VARCHAR(n) → DECIMAL(p,s) → SERIAL/BIGSERIAL
- TIME → TIMESTAMP WITH TIME ZONE → TIMESTAMP(6) → BINARY/VARBINARY/BYTEA/BLOB

### Sprint 13 (P5-065..070): ресурсы, протокол, жизненный цикл
- Disk-spill framework → keyset пагинация → серверные курсоры → idle-сессии → fail-fast конфиг → graceful shutdown

### Sprint 14 (P5-071..076): движок и надежность
- Автовакуум → WAL-валидация → авт-checkpoint → restore-drill → таймауты → Cancel API

### Sprint 15 (P5-077..082): наблюдаемость
- SHOW LOCKS → memory pressure guard → health-глубина → OTel-трейсинг → slow-query log v2 → Prometheus-полнота

### Sprint 16 (P5-083..086): безопасность и схема
- Brute-force/сессии → audit hash-chain → онлайн-ALTER hardening → multi-page catalog

### Sprint 17 (P5-087..089): скорость
- Top-N/parallel sort → stats-aware plan cache → parse-cache + protocol batching

### Sprint 18 (P5-090): CI
- Детерминизация: virtual clock, flake-quarantine, timing-профиль

### Sprint 12 (P5-091..100): Apache Parquet storage (серия из 10)
- Фундамент → схема → row-group запись → дельты → индексы → pruning/pushdown → компрессия → bulk → статистика/CBO → профили + конверсия

### Sprint 12b (P5-101..103): закрытие Roadmap_Parquet_Stage1.md
- ParquetMigrationTool (пакетная миграция CSV→Parquet) → bitmap-индексы на Parquet-пути → result cache на Parquet-сканах

### Sprint 19 (P5-104..108): оптимизатор и семантика — закрытие остатков KNOWN_LIMITATIONS
- OR-join декомпозиция (non-equality OR → UNION) → auto-join-index reuse → COLLATE полная семантика + CI-индексы → LEFT/RIGHT LATERAL → Recursive CTE spill/streaming

### Sprint 20 (P5-109..115): SQL-surface (§26 + паритет)
- Расширенные агрегаты + FILTER → ANY/ALL/SOME → MERGE INTO → CREATE PROCEDURE/CALL → текстовый JSON → generated columns → FTS SQL-surface

### Sprint 21 (P5-116..120): security и DR в глубину
- Network ACL + legacy-аудит → credential hygiene → TLS hot-reload → шифрование бэкапов + S3/GCS → инкрементальный бэкап

### Sprint 22 (P5-121..130): reliability engineering
- Deadlock-детектор → scrubber → CHECKDB → SQL-фаззинг → supply-chain (SAST/SBOM) → CDC/слоты → per-user governance → static masking → result-cache инвалидация → removeRow харднинг

**Порядок исполнения (80/20, §0а):** сначала список «Стабильность» (P5-001..004 → 005/006 → 011 → 012 → 013 → 015/016 → 018 → 053/055 — по возрастанию ID), затем список «Скорость» (015/022/023/025/026/028/046/047), затем спринты 2..11 по порядку таблицы; далее серия production-readiness P5-065..090 — сначала её список «Стабильность» (P5-070/072/074/073/078/067/075/076), затем «Скорость» (P5-065/066/087/088/089/071), затем остальные по порядку (наблюдаемость → безопасность/схема → CI); затем Parquet-серия P5-091..100 (по порядку) и закрытие Parquet-roadmap P5-101..103. Далее v1.4-серия: спринты 19–22 после существующего бэклога (или параллельно по мере освобождения спринтов); внутри Sprint 22 первым — P5-121 (unlocks безопасную эксплуатацию P5-011), далее стабильностная тройка P5-123/124/130, затем P5-119/120 (DR-глубина), остальное по ID; P5-116 — после P5-004.

---

## Правила и риски

1. **Порядок.** Sprint 1 — безусловный первый (DR/security); дальше действует правило 80/20 (§0а): список «Стабильность» → список «Скорость» → остальное по спринтам. Внутри серий держать порядок: Arrow 20→29, Parquet 91→100 (каждый — зависимость предыдущего). Серия production-readiness P5-065..090 исполняется по своему 80/20-правилу (см. вводную Этапа 12).
2. **Гейты по AGENTS.md.** Каждый промпт: `make compile` → профиль по таблице (запрос/движок — `make test` + `timing-quick`; storage-формат — `test-storage-*`/`all-tests-all-storages`; WAL/MVCC/recovery — timing skip; тест-инфраструктура — compile+test-incr). Промпты 12/45/46 — обязательный `check-profile`/timing (JOIN/performance-текст в описании).
3. **Обратная совместимость.** Изменения формата `.table` (v12) — только add-блоки по образцу v4/v5/v10; старые файлы читаются; downgrade не гарантируется (задокументировать в каждом промпте).
4. **Storage-нейтральность.** Серии Arrow (P5-020..029) и Parquet (P5-091..100) не должны ломать другие форматы — каждый промпт серий прогоняет существующие storage-тесты (fast green).
5. **Opt-in бенчмарки.** Ничего из этапа 6 не попадает в обязательный гейт; регресс-детекция — только в perf-CI/nightly.
6. **Хаос/soak — opt-in.** Этап 7 — nightly/manual; деградация-детекторы проверяются на синтетике (не на машинном шуме).
7. **Секреты.** Ни один промпт не вводит plaintext-секрет в config.properties без флага небезопасности и env/file-альтернативы (P5-019 — референс).
8. **Dead-code правило.** P5-018 закрывает вопрос мёртвого consensus-кода: рабочий wiring или удаление, «заглушечные» классы не живут в main.
9. **Fail-close для security-пromptов (P5-116..118).** Как и в P5-004: битая конфигурация правил/keystore = отказ старта, никогда — silent downgrade.
10. **CDC и слоты — не блокируют основной путь.** Logical decoding (P5-126) читает WAL ретроспективно; доставка — opt-in endpoint; retention-взаимодействие с WAL-архиватором покрыто тестами на удаление слота.
11. **Фаззинг не входит в обязательный гейт** (правило 5/6 по аналогии): nightly-only, находки — артефакты, не красный CI.

---

## Зависимости между этапами (карта)

- Arrow-серия (20..29) зависит от P5-017 (per-table storage) только для промпта 29 (кросс-конверсия); остальное независимо.
- Parquet-серия (91..100) — по образцу Arrow-серии; зависит от P5-017 (промпт 100, кросс-конверсия) и от P5-059 (промпт 92, DECIMAL(p,s) из заявленных модификаторов); порядок внутри серии 91→100 обязателен.
- P5-029 требует P5-020..028 и расширяет `all-tests-all-storages` на 5-й формат; P5-100 требует P5-091..099 и расширяет на 6-й.
- P5-033 (Docker) — база для P5-054 (chaos) и P5-056 (k8s).
- P5-011 (SKIP LOCKED) переиспользуется в P5-038 (ACP task claim).
- P5-018 (failover) требуется для Jepsen/chaos/k8s HA-сценариев (52, 54, 56).
- P5-013/015 усиливают P5-054/055 (CRC для disk-pressure, метрики для soak) — не блокируют.
- P5-101 (ParquetMigrationTool) зависит от P5-093 + P5-100 + P5-017; закрывает Вариант 1 п.4 и «Миграционный план» `Roadmap_Parquet_Stage1.md`. P5-102 (bitmap-индексы) зависит от P5-095 + P5-096 + P5-099; P5-103 (result cache) — от P5-094 + P5-099 (+ опционально P5-078).
- Серия production-readiness (P5-065..090): внутри серии P5-076 (cancel) — база для P5-075/070/085; P5-065 (spill) — база для P5-066/067/078/087; P5-072 → P5-074; P5-073 → P5-071; P5-088 → P5-089 (schema-version инвалидация). Внешние связи: P5-065 после P5-012 (обобщение spill-механики); P5-081/082 расширяют P5-015; P5-079 дополняет P5-056; P5-074 опирается на P5-001/002; P5-072 не конфликтует с P5-013.
- Sprint 11 (P5-057..064, SQL-типы из TYPES.md) независим от остальных этапов; P5-058/059 — общий механизм модификаторов (n)/(p,s); P5-061..064 — новые типы по чек-листу TYPES.md §4; P5-062/063/064 выигрывают от P5-061 (инфраструктура типа), но могут идти параллельно; P5-063 затрагивает page-format (v12 add-блок, см. правило §3).
- P5-104..108 независимы от существующих серий; P5-106 CI-индексы усиливаются P5-105 (auto-index cache).
- P5-109..115 — поверх существующего parser/executor; P5-114 (generated) переиспользует `DefaultExpressionEvaluator`; P5-115 требует верификации FTS-индексов (TYPES.md §4-P4).
- P5-116 после P5-004; P5-117 независим; P5-118 — TLS-путь; P5-119 после P5-003 + KMS/Vault-провайдеры TDE; P5-120 после P5-003 (+P5-013 для верификации дельт).
- P5-121 после P5-011 (и взаимодействует с P5-130 по lock-примитивам); P5-122 после P5-013; P5-123 после P5-013/P5-086; P5-124 после P5-090; P5-125 параллельно P5-030; P5-126 после P5-018 (+P5-120 LSN-инфраструктура); P5-127 усиливается P5-065/078; P5-128 после P5-001; P5-129 независим; P5-130 — до P5-085, синергия с P5-121.

---

## Не включено (осознанно)

- Полная Jepsen-батарея (все nemesis/checkers) — только подмножество, расширение по факту.
- Gradle Plugin Portal-плагин — только consumer-проверка (решение задокументировать в `docs/distribution.md`).
- Streaming/SSE в ACP — вторая очередь после базового REST-контракта.
- Vector index / HNSW — вне prompt5 (остаётся в KNOWN_LIMITATIONS §26).
- Bloom-фильтры и page-level индексы Parquet — вторая очередь (после замеров P5-096/097; встроенного row-group pruning достаточно для первой очереди).
- Parquet-серия в 80/20-списках (§0а) — новая серия оценивается после Sprint 12; переоценка приоритетов — после замеров P5-096/097.
- Vectorized-интероп Parquet (аналог P5-025 для Arrow) — вне серии: Parquet-путь сначала в row-исполнителе; решение — по замерам Sprint 12.
- Из `Roadmap_Parquet_Stage1.md` вне бэклога осознанно: Materialized Views («Следующий этап») — уже реализованы в коде (`diesel/materializedview/`), отдельный промпт не требуется; QueryCache (Вариант 2) и bitmap-индексы (Вариант 5) закрыты P5-102/P5-103 с учётом существующей row-store реализации (`diesel/cache/QueryResultCache.java`, `diesel/index/bitmap/` + `BitmapIndexAdapter`).
- Векторный индекс/HNSW и `ORDER BY embedding <=>` — прежнее решение сохраняется (KNOWN_LIMITATIONS §26).
- Геометрия/география, MAP/STRUCT/Tuple, unsigned/128-256-битные целые, CREATE DOMAIN/composite types — TYPES.md P4, вне данного бэклога.
- k8s Operator (управляемый контроллер поверх P5-056 StatefulSet) — отдельное решение после готовности манифестов и CDC (P5-126 — типичный триггер для operator-паттернов).
- PgBouncer-аналог (внешний пулер соединений) — virtual threads (PROMPT_STATUS) закрывают основной сценарий; внешний пулер не требуется.
- Sampling-based ANALYZE для таблиц, превышающих heap — ограничение in-memory дизайна (KNOWN_LIMITATIONS §3); решается сериями Arrow/Parquet (P5-020..029/091..100).
- Scan/join spill для row-store «в лоб» — дизайн-решение (rows в heap); P5-012/065 закрывают практические точки (outer join, sort/agg), полная спилл-семантика row-store — отдельное архитектурное решение после замеров P5-065/066/067.










