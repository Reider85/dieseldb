# prompt5.md — DieselDB Production-Gaps, Arrow Storage, Distribution & Ecosystem Prompts

> **Документ:** prompt5.md
> **Версия:** 1.0
> **Дата:** 2026-12-20
> **Цель:** закрыть подтверждённые production-гэпы движка (DR/backup, изоляция, декларативные констрейнты, locking), добавить Apache Arrow как пятое хранилище, довести дистрибуцию до production (Maven Central/Docker/Linux/GraalVM), добавить AI-интеграцию (MCP/ACP), драйверы, промышленные бенчмарки и хаос-тестирование.
> **Источники:**
> - `KNOWN_LIMITATIONS.md` (§22–§27, verified 3.6.58) + аудит 2026-12-20 (legacy-порт RCE, failover wiring, outer-join spill, PageHeader checksum, лог-редакция, метрика длительности, secrets, k8s).
> - Список фич от пользователя (2026-12-20): дистрибуция, TPC-C/TPC-H multi-dataset, MCP/ACP, Arrow, YCSB/sysbench/pgbench/LinkBench/DBT2, Jepsen/Chaos Mesh/линейность/soak, драйверы C++/C#/TS/Elixir/Hibernate/PHP, LogicalDump/Restore, PhysicalBackup LSN, executeBatch ре-аудит, READ_COMMITTED дефолт, декларативные констрейнты, statement-vs-transaction snapshot, SKIP LOCKED/NOWAIT, per-table storage через SQL.
> **Организация:** сквозная нумерация 1..N (ID-неймспейс `P5-xxx`). Один промпт = один PR/коммит. Внутри серии каждый следующий промпт зависит от предыдущего.
> **Связь с AGENTS.md:** приоритет решения — по порядку спринтов; для каждого промпта действует стандартный гейт (`make compile` → `make test`/`test-incr` → acceptance по таблице из AGENTS.md → `make release`).

---

## 0. Сводная таблица промптов по этапам и спринтам

| # | ID | Промпт | Спринт | Приоритет |
|---|-----|--------|--------|-----------|
| 1 | P5-001 | LogicalDump: реальный SQL-дамп (схема + данные) | 1 | CRITICAL |
| 2 | P5-002 | LogicalRestore: транзакционный импорт дампа | 1 | CRITICAL |
| 3 | P5-003 | PhysicalBackup.triggerCheckpoint: реальный checkpoint LSN | 1 | CRITICAL |
| 4 | P5-004 | Legacy-порт 5440: RCE-харднинг (дефолт off + auth) | 1 | CRITICAL |
| 5 | P5-005 | READ_COMMITTED как дефолт изоляции (все три источника) | 2 | HIGH |
| 6 | P5-006 | MvccReadContext: statement- vs transaction-snapshot | 2 | HIGH |
| 7 | P5-007 | Декларативные констрейнты: именованные в CREATE TABLE | 2 | HIGH |
| 8 | P5-008 | ALTER TABLE ADD/DROP CONSTRAINT (общая форма) | 2 | HIGH |
| 9 | P5-009 | DEFERRABLE + SET CONSTRAINTS | 2 | HIGH |
| 10 | P5-010 | EXCLUDE-констрейнт | 2 | MEDIUM |
| 11 | P5-011 | SELECT FOR UPDATE + SKIP LOCKED / NOWAIT | 2 | HIGH |
| 12 | P5-012 | OUTER JOIN spill (partitioned hash join) | 3 | HIGH |
| 13 | P5-013 | PageHeader CRC32C-чекчум | 3 | HIGH |
| 14 | P5-014 | Реализация DieselRedaction/SamplingTurboFilter | 3 | HIGH |
| 15 | P5-015 | Метрика длительности запроса (DatabaseServer TODO) | 3 | HIGH |
| 16 | P5-016 | executeBatch: полный ре-аудит конкурентности | 3 | HIGH |
| 17 | P5-017 | Per-table storage через SQL | 3 | HIGH |
| 18 | P5-018 | Replication failover wiring | 3 | HIGH |
| 19 | P5-019 | Секреты + SHOW-индексы + честный O_DIRECT | 3 | MEDIUM |
| 20 | P5-020 | Arrow storage: фундамент (зависимость + skeleton + gating) | 4 | HIGH |
| 21 | P5-021 | Arrow: маппинг SQL-типов → Arrow Schema | 4 | HIGH |
| 22 | P5-022 | Arrow: полная запись/загрузка IPC-файла (atomic write) | 4 | HIGH |
| 23 | P5-023 | Arrow: дельта-записи (ArrowDeltaManager) | 4 | HIGH |
| 24 | P5-024 | Arrow: ArrowIndexManager (inverse map + posting lists) | 4 | HIGH |
| 25 | P5-025 | Arrow: pushdown + проекция + интероп vectorized | 5 | HIGH |
| 26 | P5-026 | Arrow: компрессия (zstd/lz4/snappy) + замеры | 5 | HIGH |
| 27 | P5-027 | Arrow: ArrowBulkReader для BULK INSERT / COPY | 5 | HIGH |
| 28 | P5-028 | Arrow: StatisticsCollector + интеграция CBO | 5 | HIGH |
| 29 | P5-029 | Arrow: storage-профили + кросс-формат конверсия | 5 | HIGH |
| 30 | P5-030 | Maven Central: публикация артефактов | 6 | HIGH |
| 31 | P5-031 | One-file инсталлятор | 6 | HIGH |
| 32 | P5-032 | Linux-инсталлятор (deb/rpm + systemd) | 6 | HIGH |
| 33 | P5-033 | Официальный Docker-образ + Docker Hub | 6 | HIGH |
| 34 | P5-034 | Gradle: публикация + потребительская проверка | 6 | MEDIUM |
| 35 | P5-035 | Spring Boot starter | 6 | HIGH |
| 36 | P5-036 | GraalVM native image | 6 | HIGH |
| 37 | P5-037 | MCP-сервер (Model Context Protocol) | 7 | HIGH |
| 38 | P5-038 | ACP-сервер (Agent Communication Protocol) | 7 | MEDIUM |
| 39 | P5-039 | Драйвер TypeScript | 7 | MEDIUM |
| 40 | P5-040 | Драйвер C# | 8 | MEDIUM |
| 41 | P5-041 | Драйвер C++ | 8 | MEDIUM |
| 42 | P5-042 | Драйвер PHP | 8 | MEDIUM |
| 43 | P5-043 | Драйвер Elixir | 8 | MEDIUM |
| 44 | P5-044 | Hibernate dialect | 8 | HIGH |
| 45 | P5-045 | TPC-C multi-dataset (масштабная матрица) | 9 | HIGH |
| 46 | P5-046 | TPC-H multi-dataset (SF-варианты) | 9 | HIGH |
| 47 | P5-047 | YCSB (workloads A–F) | 9 | HIGH |
| 48 | P5-048 | pgbench | 9 | MEDIUM |
| 49 | P5-049 | sysbench (Lua + PostgreSQL-драйвер) | 9 | MEDIUM |
| 50 | P5-050 | LinkBench | 9 | MEDIUM |
| 51 | P5-051 | DBT2 | 9 | MEDIUM |
| 52 | P5-052 | Jepsen-обёртка (Clojure-клиент + nemesis) | 10 | HIGH |
| 53 | P5-053 | Линейность (Porcupine/Knossos-подход) | 10 | HIGH |
| 54 | P5-054 | Chaos Mesh / LitmusChaos сценарии | 10 | HIGH |
| 55 | P5-055 | Long-run soak / aging test | 10 | HIGH |
| 56 | P5-056 | k8s production-манифесты (StatefulSet/алерты) | 10 | HIGH |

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

## План спринтов (сводка)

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

---

## Правила и риски

1. **Порядок.** Sprint 1 — безусловный первый (DR/security); дальше спринты можно смешивать, но внутри серии Arrow держать порядок 20→29 (каждый — зависимость предыдущего).
2. **Гейты по AGENTS.md.** Каждый промпт: `make compile` → профиль по таблице (запрос/движок — `make test` + `timing-quick`; storage-формат — `test-storage-*`/`all-tests-all-storages`; WAL/MVCC/recovery — timing skip; тест-инфраструктура — compile+test-incr). Промпты 12/45/46 — обязательный `check-profile`/timing (JOIN/performance-текст в описании).
3. **Обратная совместимость.** Изменения формата `.table` (v12) — только add-блоки по образцу v4/v5/v10; старые файлы читаются; downgrade не гарантируется (задокументировать в каждом промпте).
4. **Storage-нейтральность.** Вся серия Arrow не должна ломать другие 4 формата — каждый промпт серии прогоняет существующие storage-тесты (fast green).
5. **Opt-in бенчмарки.** Ничего из этапа 6 не попадает в обязательный гейт; регресс-детекция — только в perf-CI/nightly.
6. **Хаос/soak — opt-in.** Этап 7 — nightly/manual; деградация-детекторы проверяются на синтетике (не на машинном шуме).
7. **Секреты.** Ни один промпт не вводит plaintext-секрет в config.properties без флага небезопасности и env/file-альтернативы (P5-019 — референс).
8. **Dead-code правило.** P5-018 закрывает вопрос мёртвого consensus-кода: рабочий wiring или удаление, «заглушечные» классы не живут в main.

---

## Зависимости между этапами (карта)

- Arrow-серия (20..29) зависит от P5-017 (per-table storage) только для промпта 29 (кросс-конверсия); остальное независимо.
- P5-029 требует P5-020..028 и расширяет `all-tests-all-storages` на 5-й формат.
- P5-033 (Docker) — база для P5-054 (chaos) и P5-056 (k8s).
- P5-011 (SKIP LOCKED) переиспользуется в P5-038 (ACP task claim).
- P5-018 (failover) требуется для Jepsen/chaos/k8s HA-сценариев (52, 54, 56).
- P5-013/015 усиливают P5-054/055 (CRC для disk-pressure, метрики для soak) — не блокируют.

---

## Не включено (осознанно)

- Полная Jepsen-батарея (все nemesis/checkers) — только подмножество, расширение по факту.
- Gradle Plugin Portal-плагин — только consumer-проверка (решение задокументировать в `docs/distribution.md`).
- Streaming/SSE в ACP — вторая очередь после базового REST-контракта.
- Vector index / HNSW — вне prompt5 (остаётся в KNOWN_LIMITATIONS §26).










