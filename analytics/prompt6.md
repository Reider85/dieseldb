# prompt6.md — DieselDB Production-Readiness, Reliability & Speed Prompts (серия P6) + закрытие Roadmap_Parquet_Stage1.md

> **Документ:** prompt6.md
> **Версия:** 1.0
> **Дата:** 2026-12-21
> **Назначение:** дополнение к `analytics/prompt5.md` v1.1. Содержание подготовлено для включения в prompt5.md **v1.2** как Этап 12b (номера 75–77, P5-075..077 — закрытие недостающих пунктов `Roadmap_Parquet_Stage1.md`) и Этап 13 (номера 78–103, серия P6 — 26 production-промптов, Sprint 13–18). В prompt5.md v1.2 им соответствуют сквозные номера 75..103; здесь сохранена локальная нумерация серии.
> **Источники:** KNOWN_LIMITATIONS.md §1–§21 (verified 3.6.58); листинги `diesel/` (wal, storage, recovery, backup, observability, security, net, concurrency, tx, optimizer, cache, executor); история flaky-инцидентов CI 3.6.50/3.6.53/3.6.56/3.6.62; `Roadmap_Parquet_Stage1.md` (Варианты 1–5 + миграционный план).
> **Организация:** один промпт = один PR/коммит. Все промпты — приоритет **HIGH**. Стандартный гейт: `make compile` → `make test`/`test-incr` → acceptance → `make release`. Пересечений по объему с P5-001..074 нет; P6-001 обобщает P5-012 (выполнять после него); P6-017/018 расширяют P5-015; P6-015 дополняет P5-056; P6-008 не конфликтует с P5-013 (страницы данных vs WAL-сегменты).

---

## Сводная таблица

| # | ID | Промпт | Спринт | 80/20 |
|---|-----|--------|--------|-------|
| 12b-1 | P5-075 | ParquetMigrationTool: пакетная миграция CSV/JSONL → Parquet | 12 | S |
| 12b-2 | P5-076 | Bitmap-индексы на Parquet-пути (low-cardinality AND/OR) | 12 | B |
| 12b-3 | P5-077 | SELECT result cache на Parquet-сканах (дельты/компакции) | 12 | B |
| 1 | P6-001 | Disk-spill framework: sort, hash-агрегация, GROUP BY | 13 | S/B |
| 2 | P6-002 | OFFSET без LIMIT: потоковая пагинация + keyset | 13 | S/B |
| 3 | P6-003 | Серверные курсоры и chunked fetch больших результатов | 13 | S |
| 4 | P6-004 | Менеджер idle-сессий: keepalive, eviction, лимиты | 13 | S |
| 5 | P6-005 | Fail-fast валидация конфигурации на старте | 13 | S |
| 6 | P6-006 | Graceful shutdown: drain + checkpoint + fsync | 13 | S |
| 7 | P6-007 | Автовакуум-демон (bloat control) | 14 | S/B |
| 8 | P6-008 | Валидация WAL-сегментов при recovery | 14 | S |
| 9 | P6-009 | Автоматический checkpoint по объему WAL/времени | 14 | S |
| 10 | P6-010 | Автоматический restore-drill (проверка бэкапов) | 14 | S |
| 11 | P6-011 | Statement/transaction timeout enforcement | 14 | S |
| 12 | P6-012 | Отмена запросов по протоколу (Cancel API) | 14 | S |
| 13 | P6-013 | Наблюдаемость блокировок: SHOW LOCKS / diesel_locks | 15 | S |
| 14 | P6-014 | Memory pressure guard: adaptive eviction, отказ вместо OOM | 15 | S |
| 15 | P6-015 | Health-проверки глубины: disk, WAL backlog, replication lag | 15 | S |
| 16 | P6-016 | OpenTelemetry-трейсинг запросов | 15 | — |
| 17 | P6-017 | Slow-query log v2: план, бинды, redaction, ring buffer | 15 | S |
| 18 | P6-018 | Полнота Prometheus-метрик: p50/p95/p99, кэши, WAL | 15 | S |
| 19 | P6-019 | Brute-force protection и жизненный цикл сессий | 16 | S |
| 20 | P6-020 | Audit log durability: async + rotation + hash-chain | 16 | S |
| 21 | P6-021 | Онлайн-ALTER hardening: progress, lock timeout, cancel | 16 | S |
| 22 | P6-022 | Multi-page catalog | 16 | S |
| 23 | P6-023 | Parallel sort / top-N ORDER BY + LIMIT pushdown в индекс | 17 | B |
| 24 | P6-024 | Stats-aware plan cache: invalidation + feedback loop | 17 | B |
| 25 | P6-025 | Parse-cache prepared statements + protocol batching | 17 | B |
| 26 | P6-026 | Детерминизация CI: virtual clock, flake-quarantine | 18 | S |

### 80/20 приоритизация серии
**Стабильность (первая очередь):** P6-006, P6-008, P6-010, P6-009, P6-014, P6-003, P6-011, P6-012 — устраняют классы отказов «OOM», «зависшая сессия», «тихая порча WAL», «негодный бэкап», «невозможно остановить/отменить».
**Скорость (вторая очередь):** P6-001, P6-002, P6-023, P6-024, P6-025, P6-007 — spill вместо падения, top-N вместо полной сортировки, переиспользование планов и parse-результатов.
**Правило исполнения:** P6-006..014 → наблюдаемость (013, 015–018) → безопасность/схема (019–022) → скорость (023–025) → CI (026).

---

## Этап 12b — Parquet-роадмап: закрытие Roadmap_Parquet_Stage1.md (Sprint 12, HIGH; номера 75–77 в prompt5.md v1.2)

> **Вводная.** Roadmap_Parquet_Stage1.md (Варианты 1–5 + миграционный план) покрыт серией P5-065..074 частично: фундамент/схема/row-groups (Вариант 1) — P5-065..067; per-table storage и JSONL/CSV-гибрид (Вариант 3) — P5-017 + P5-074; BULK INSERT parquet (Вариант 4) — P5-072; компрессия/dictionary/tuning row-group/page-size (техраздел роадмапа) — P5-071; min/max-статистика для pushdown (Вариант 4) — P5-070/073. Ниже — три пункта роадмапа, которых в серии нет: пакетная миграция (Вариант 1), bitmap-индексы на parquet-пути (Вариант 5), result cache на parquet-сканах (Вариант 2).

### 75. ParquetMigrationTool: пакетная миграция CSV/JSONL → Parquet

**ID:** P5-075
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** P5-067 (запись parquet), P5-074 (кросс-конверсия, ALTER TABLE SET STORAGE_FORMAT)
**Источники:** `Roadmap_Parquet_Stage1.md` Вариант 1 (ParquetMigrationTool) + раздел «Миграционный план» (Этапы 1–4); `diesel/storage/StorageFactory.java`, `diesel/Table.java` (выбор формата).

**Проблема.** `ALTER TABLE SET STORAGE_FORMAT` конвертирует по одной таблице за раз в моменте. Пакетной миграции существующей CSV-базы на Parquet с backup, валидацией и fallback нет: эксплуатант с сотнями таблиц вынужден писать собственный скрипт, при этом ошибки валидации и обрыв посреди миграции ничем не покрыты.

**Задачи.**
1. `ParquetMigrationTool` (CLI `DieselMigrate --from csv --to parquet [--table t]` + Admin API `/api/migrate`): пакетная конвертация всех таблиц (или списка), режимы по миграционному плану роадмапа: `dry-run` (оценка размера/времени, без записи), `batch` (конвертация), `verify` (пост-валидация), `cleanup` (удаление .csv после подтверждения).
2. Backup-шаг: перед конвертацией каждой таблицы CSV-файл переименовывается в `.csv.bak` (не удаляется до `cleanup`); порядок таблиц — по возрастанию размера (быстрый фидбек на малых).
3. Валидация: число строк + построчные контрольные суммы (по образцу round-trip-тестов P5-074) для каждой таблицы; при несовпадении — откат таблицы к CSV (fallback-план Этапа 2 роадмапа) и продолжение остальных.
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

### 76. Bitmap-индексы на Parquet-пути (low-cardinality AND/OR)

**ID:** P5-076
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** P5-069 (ParquetIndexManager), P5-070 (row-group pruning), P5-073 (NDV-статистика)
**Источники:** `Roadmap_Parquet_Stage1.md` Вариант 5; `diesel/BitmapIndexAdapter.java`, `diesel/optimizer/BitmapScanPath.java`, `diesel/CreateBitmapIndexQuery.java` (row-store реализация), `diesel/storage/avro/` (образец адаптера индекса под формат).

**Проблема.** Bitmap-индексы реализованы для row-хранилищ; для parquet-таблиц `CREATE BITMAP INDEX` не поддержан, и low-cardinality `WHERE status='ACTIVE' AND region='EU'` на колоночных данных не ускоряется — Вариант 5 роадмапа закрыт только наполовину.

**Задачи.**
1. Parquet-адаптер bitmap-индекса по образцу `BitmapIndexAdapter`: битовые карты строятся из dictionary-кодированных колонок и row-group статистик (O(row groups) на rebuild), хранятся в sidecar рядом с `ParquetIndexManager` (P5-069).
2. `CREATE BITMAP INDEX ... ON parquet-таблица` — валидация (low-cardinality-проверка через NDV из P5-073), интеграция в `BitmapScanPath`: bitmap-план для parquet-таблиц при селективном предикате.
3. Композитные условия: bitmap AND/OR/NOT для составных WHERE (поверх существующего BitSet-кода), комбинирование с row-group pruning (сначала prune групп, потом bitmap внутри).
4. DML-консистентность: INSERT/DELETE через дельты P5-068 обновляют bitmap (или помечают «dirty → rebuild on next scan» с порогом).
5. Автосоздание: эвристика `bitmap.autocreate.ndv.max` (по умолчанию off, opt-in) — при NDV < порога планировщик предлагает bitmap в EXPLAIN-подсказке.
6. Тесты: `WHERE status='ACTIVE'` на 10M-строчной parquet-таблице ≥5× быстрее seq-scan; AND/OR-композиция = результату seq-фильтра; обновление bitmap после дельты.

**Файловые изменения.**
- `diesel/storage/parquet/ParquetBitmapIndexAdapter.java` (новый), `diesel/optimizer/BitmapScanPath.java`, `diesel/CreateBitmapIndexQuery.java`, `diesel/ConfigKeys.java`, тесты `ParquetBitmapTest`.

**Критерии готовности.**
- [ ] Bitmap-план выбирается для parquet-таблицы с low-cardinality предикатом (тест планов).
- [ ] ≥5× ускорение против seq-scan на 10M строк (замер в тесте).
- [ ] AND/OR-композиция битмапов совпадает с seq-фильтром по битам.

---

### 77. SELECT result cache на Parquet-сканах

**ID:** P5-077
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12
**Зависимости:** P5-068 (дельты), P5-073 (статистика/версии), опционально P6-014 (memory pressure guard — из серии P6 ниже)
**Источники:** `Roadmap_Parquet_Stage1.md` Вариант 2 (Query Cache); `diesel/cache/{QueryResultCache, CacheInvalidator, CachedResult, CacheKey}`, инцидент 3.6.51 (инвалидация result cache при standby-apply — образец политики инвалидации).

**Проблема.** SELECT result cache реализован для row-путей; parquet-сканы (самые дорогие по I/O — ради них и вводится формат) не кэшируются. Инвалидация при дельта-записях и компакциях parquet не определена: наивное кэширование дает stale-результаты.

**Задачи.**
1. Ключ кэша parquet-скана: `(table, storage-epoch, schema-version, column-projection, normalized-predicate, isolation-snapshot)`; `storage-epoch` инкрементируется при каждой дельта-флаш-записи и компакции (по образцу version-guard 3.6.51).
2. Инвалидация: INSERT/UPDATE/DELETE на parquet-таблицу → сброс записей этой таблицы (сегментная инвалидация по `CacheInvalidator`); компакция — полный сброс таблицы; standby-apply — по образцу 3.6.51.
3. Границы кэша: TTL `query.cache.ttl.sec` (opt-in, дефолт off — сохранить текущее поведение), лимит размера записи (не кэшировать > N строк), интеграция с memory pressure (если P6-014 выполнен — эвикция по давлению).
4. Метрики: `parquet_cache_hit_ratio`, `parquet_cache_invalidated_total{reason}`, `parquet_cache_bytes`.
5. Тесты: повторяющийся SELECT на parquet-таблице — hit <1ms, hit-ratio ≥80% на повторяющемся workload; INSERT инвалидирует (stale-результат невозможен — контрактный тест); компакция сбрасывает кэш.

**Файловые изменения.**
- `diesel/cache/QueryResultCache.java`, `CacheKey.java`, `CacheInvalidator.java`, `diesel/storage/parquet/ParquetRowStorage.java` (epoch-счетчик), `diesel/ConfigKeys.java`, метрики, тесты `ParquetResultCacheTest`.

**Критерии готовности.**
- [ ] Hit <1ms на повторяющемся скане; hit-ratio ≥80% (замер в тесте).
- [ ] Stale-результат невозможен: контрактный тест «write → read» всегда видит свежие данные.
- [ ] Кэш off (дефолт) — поведение идентично текущему (регресс green).

---

### 1. Disk-spill framework: sort, hash-агрегация, GROUP BY
**ID:** P6-001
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

### 2. OFFSET без LIMIT: потоковая пагинация + keyset pagination
**ID:** P6-002
**Категория:** B. SQL / пагинация
**Приоритет:** HIGH
**Спринт:** 13
**Зависимости:** P6-001 (spill для ORDER BY, если сортировка все же нужна)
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

### 3. Серверные курсоры и chunked fetch больших результатов
**ID:** P6-003
**Категория:** C. Протокол / результаты
**Приоритет:** HIGH
**Спринт:** 13
**Зависимости:** P6-002 (ранний выход не обязателен, но совместим)
**Источники:** KNOWN_LIMITATIONS.md §1 (лимит результата 1 000 000 строк по умолчанию); `diesel/Cursor.java`, `diesel/OpenCursorMessage.java`, `diesel/FetchCursorMessage.java`, `diesel/CloseCursorMessage.java`, `diesel/DatabaseServer.java`.
**Проблема.** Клиент, запросивший больше лимита, получает ошибку, а не данные; существующие курсорные сообщения есть в протоколе, но выдача больших выборок по-прежнему «все или ничего»: сервер держит результат целиком в памяти сессии, а клиент обязан прочитать весь ответ одним куском.
**Задачи.**
1. Довести серверные курсоры до продакшн-состояния: материализация результата в сессионный spill (P6-001) вместо heap; `FETCH n` отдает порции, позиция курсора переживает между командами; курсор закрывается автоматически при закрытии сессии/транзакции.
2. Chunked fetch в wire-протоколе и libpq-адаптере: серверная декомпозиция больших ответов на порции фиксированного размера (`net.fetch.chunk.rows`, дефолт 1000).
3. Отдать право решения клиенту: `diesel.result.max.rows` остается защитным гардом, но курсорный путь не ограничен им.
4. Метрики: `active_cursors`, `cursor_spill_bytes`, `avg_fetch_rows`.
5. Тесты: выборка 5M строк через курсор порциями по 1000 — ноль потерь, стабильная память сервера; обрыв клиента — курсор закрыт, spill очищен.
**Файловые изменения.** `diesel/Cursor.java`, `diesel/DatabaseServer.java`, `diesel/net/WireProtocol.java` (или текущий путь протокола), `diesel/LibpqServer.java`, `diesel/LibpqClientHandler.java`, `diesel/observability/MetricsRegistry.java`, тесты.
**Критерии готовности.**
- [ ] 5M-строчная выборка через курсор не растет по heap сервера (утечка отсутствует).
- [ ] Обрыв соединения не оставляет «осиротевших» курсоров.
- [ ] libpq-клиент psycopg2 читает большой результат порциями без таймаутов.

### 4. Менеджер idle-сессий: keepalive, eviction, лимиты соединений
**ID:** P6-004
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

### 5. Fail-fast валидация конфигурации на старте
**ID:** P6-005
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

### 6. Graceful shutdown: drain + checkpoint + fsync
**ID:** P6-006
**Категория:** F. Сервер / lifecycle
**Приоритет:** HIGH
**Спринт:** 13
**Зависимости:** P6-003 (курсоры — часть drain), P6-012 (отмена — механизм прерывания)
**Источники:** `diesel/DatabaseServer.java`, `diesel/PersistFlusher.java`, `diesel/wal/WALManager.java`, `diesel/wal/GroupCommitCoordinator.java`, `diesel/recovery/CheckpointStrategy.java`.
**Проблема.** Нет управляемой процедуры остановки: SIGTERM/stop приводит к зависимости от того, что успеет JVM shutdown-hook — in-flight транзакции обрываются непредсказуемо, checkpoint не гарантирован, клиент получает разрыв соединения без ошибки «server is shutting down». Для k8s-деплоя (P5-056) это прямой источник ложных срабатываний и лишних recovery-циклов.
**Задачи.**
1. `ShutdownManager`: фазы stop-accepting → drain-active-queries (таймаут `server.shutdown.grace.period`) → abort-remaining → checkpoint → WAL fsync → close storage; каждый шаг логируется с длительностью.
2. В фазе drain: новые соединения отклоняются ответом «server is shutting down» (специальный код протокола), активные запросы получают cancel (P6-012), транзакции в 2PC-подготовке — не трогаются (репликация/шардинг).
3. SIGTERM/SIGINT handler + Admin API `/api/shutdown?grace=true|false`; после checkpoint — фактический LSN в логе (связка с P5-003).
4. Метрика `shutdown_duration_ms{phase}` и `ShutdownResult` в `/health` истории.
5. Тесты: kill -TERM под нагрузкой — 0 потерянных коммитов, чистый recovery без redo-подавления ошибок; повторный graceful-вызов идемпотентен.
**Файловые изменения.** `diesel/DatabaseServer.java` (ShutdownManager), `diesel/wal/WALManager.java`, `diesel/recovery/*`, Admin API, тесты `src/test/java/diesel/server/shutdown/`.
**Критерии готовности.**
- [ ] «Нагрузка → SIGTERM → старт → проверка данных» — 0 потерь (3 итерации green).
- [ ] Время от SIGTERM до закрытия портов < grace-period, все фазы в логе.
- [ ] Recovery после graceful shutdown не находит «оборванных» транзакций.

### 7. Автовакуум-демон: bloat control
**ID:** P6-007
**Категория:** G. Движок / хранение
**Приоритет:** HIGH
**Спринт:** 14
**Зависимости:** P6-009 (checkpoint-расписание, чтобы не конфликтовать с чекпойнтами)
**Источники:** `diesel/VacuumManager.java`, `diesel/VacuumQuery.java` (ручной VACUUM), `diesel/PersistFlusher.java`, `diesel/RowVersionMeta.java`, `diesel/mvcc/`.
**Проблема.** MVCC оставляет мертвые версии строк; их переупаковка возможна только ручным `VACUUM`, который никто не вызывает в продакшене. Долгоживущие OLTP-таблицы растут в файлах и индексах (bloat), замедляя сканы и раздувая бэкапы; управляемой политики нет.
**Задачи.**
1. Автовакуум-поток: периодический обход таблиц (очередь по оценке мертвых версий из RowVersionMeta), порог срабатывания `autovacuum.dead.tuple.threshold` (доля или абсолют), режим с оценкой «выгоды/цены» (не вакуумить таблицу меньше X страниц).
2. Регулирование: throttle I/O (`autovacuum.io.throttle`), пауза при высокой активности, остановка при pressure (P6-014); запрет автовакуума системных таблиц без флага.
3. Интеграция с блокировками: вакуум берет lock в режиме, совместимом с чтением; конфликт с DDL — отклонение и повтор.
4. Метрики: `dead_tuples_estimate{table}`, `vacuum_duration_ms`, `vacuum_reclaimed_bytes`, `autovacuum_skipped_total`.
5. Тесты: 100k UPDATE по одной таблице — автовакуум уменьшает файл; конкурентный OLTP-поток не ловит ошибки блокировок; выключенный автовакуум не изменяет поведение (обратная совместимость).
**Файловые изменения.** `diesel/VacuumManager.java` (демон), `diesel/ConfigKeys.java`, `diesel/observability/MetricsRegistry.java`, тесты.
**Критерии готовности.**
- [ ] После workload-теста файл таблицы возвращается к ~исходному размеру.
- [ ] Автовакуум не блокирует читателей более чем на X мс (утверждение в тесте).
- [ ] Метрики dead tuples доступны per-table.

### 8. Валидация WAL-сегментов при recovery
**ID:** P6-008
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

### 9. Автоматический checkpoint по объему WAL и времени
**ID:** P6-009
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

### 10. Автоматический restore-drill (проверка бэкапов)
**ID:** P6-010
**Категория:** I. Backup / DR
**Приоритет:** HIGH
**Спринт:** 14
**Зависимости:** P5-001/002 (реальный дамп/restore), P6-008 (валидация WAL-цепочки)
**Источники:** `diesel/backup/BackupScheduler.java`, `diesel/backup/BackupJob.java`, `diesel/backup/BackupManifest.java`, `diesel/backup/PhysicalRestore.java`, `diesel/backup/LogicalRestore.java`.
**Проблема.** Бэкап, который ни разу не восстанавливали, — это не бэкап. BackupScheduler умеет создавать копии, но не проверяет их пригодность: манифест может ссылаться на отсутствующие WAL-сегменты, дамп — на невосстановимый порядок FK, файл — быть усеченным. Обнаружится это в момент аварии.
**Задачи.**
1. Restore-drill job: по расписанию (`backup.drill.interval`) берет последний бэкап/дамп, восстанавливает в изолированный временный каталог (не трогая рабочий экземпляр), сравнивает количество строк и контрольные суммы по таблицам с манифестом, проверяет WAL-цепочку (P6-008).
2. Отчет drill: JSON `{backup, mode, tables, rows_ok, checksum_ok, wal_chain_ok, durationMs, verdict}`; сохраняется рядом с манифестом и экспортируется в метрики `backup_drill_success_total/failed_total`.
3. Алармы: два подряд неудачных drill — WARN в /health (readiness-проверка `backup_verified` опционально).
4. Для дампов (P5-001/002) drill = полный round-trip в temp-базу; для физических — restore + открытие в read-only режиме + контроль checkpoint LSN.
5. Тесты: drill ловит усеченный файл, битый манифест, дырявую WAL-цепочку (инжекция дефектов); рабочий экземпляр не затрагивается.
**Файловые изменения.** `diesel/backup/RestoreDrillJob.java` (новый), `diesel/backup/BackupScheduler.java`, `diesel/backup/BackupManifest.java`, `diesel/observability/MetricsRegistry.java`, тесты.
**Критерии готовности.**
- [ ] Дефектный бэкап (3 типа инжекций) детектируется drill-ом.
- [ ] Drill не влияет на latency рабочего экземпляра (профиль в тесте).
- [ ] История drill-отчетов читается через Admin API.

### 11. Statement/transaction timeout enforcement
**ID:** P6-011
**Категория:** L. Сервер / лимиты
**Приоритет:** HIGH
**Спринт:** 14
**Зависимости:** P6-012 (механизм отмены)
**Источники:** KNOWN_LIMITATIONS.md §9 (только logging-порог slow-запроса, без ограничения); `diesel/QueryExecutor.java`, `diesel/Transaction.java`, `diesel/DatabaseServer.java`, `diesel/concurrency/LockTimeoutManager.java`.
**Проблема.** Ни statement timeout, ни лимит жизни транзакции не enforced: «висящий» запрос из неудачного клиента держит блокировки и память бесконечно; самый длинный путь — ожидание блокировки, у которого есть только lock-timeout, но нет глобального statement-таймаута. В продакшене это главный источник каскадных stuck-сессий.
**Задачи.**
1. `sql.statement.timeout` (0 = off по умолчанию), `sql.tx.max.duration`, per-session/per-role override (`SET STATEMENT_TIMEOUT = '30s'`, `SET IDLE_IN_TRANSACTION_TIMEOUT`).
2. Отмена по таймауту через механизм P6-012: прерывание операторов в безопасных точках (checkCancellation в цикле скана/join/агрегации), транзакция откатывается с явной ошибкой `statement_timeout_exceeded` / `transaction_too_long`.
3. Ожидание блокировки подчиняется statement-timeout (сумма по ожиданиям), логируется граф ожидания в момент отмены (связка с P6-013).
4. Метрики: `statements_cancelled_timeout_total`, `transactions_cancelled_timeout_total`, `longest_active_tx_seconds` (gauge).
5. Тесты: `SELECT` с бесконечным cross join прерывается за timeout ± погрешность; таймаут не роняет сервер и не портит кэши; per-session SET работает.
**Файловые изменения.** `diesel/QueryExecutor.java`, `diesel/Transaction.java`, `diesel/DatabaseServer.java`, парсер (`diesel/QueryParser.java` — SET STATEMENT_TIMEOUT), метрики, тесты.
**Критерии готовности.**
- [ ] Стейтмент, превысивший таймаут, отменяется; клиент получает именованную ошибку.
- [ ] Отмена не оставляет полупримененных изменений (атомарность тестом).
- [ ] Gauge `longest_active_tx_seconds` реагирует на известную долгую транзакцию.

### 12. Отмена запросов по протоколу (Cancel API)
**ID:** P6-012
**Категория:** L. Сервер / отмена
**Приоритет:** HIGH
**Спринт:** 14
**Зависимости:** — (базовый; требуется P6-011, P6-006)
**Источники:** `diesel/DatabaseServer.java`, `diesel/net/WireProtocol.java`, `diesel/net/messages/`, `diesel/LibpqServer.java` (libpq-совместимость: клиент ожидает CancelRequest), `diesel/QueryExecutor.java`.
**Проблема.** У клиента нет способа прервать долгий запрос: только убить соединение (и потерять сессию) или ждать. Протокол libpq подразумевает CancelRequest — сейчас он не поддержан; собственного cancel-сообщения в wire-протоколе нет. Без отмены невозможны ни таймауты (P6-011), ни graceful shutdown (P6-006).
**Задачи.**
1. Канал отмены: `CancelRequest{sessionToken, queryId}` в wire-протоколе и libpq-адаптере; отмена безопасно прерывает запрос в checkpoint-точках операторов (scan, join build/probe, sort, agg) — уже введенных в P6-001.
2. Семантика: запрос завершается ошибкой `query_cancelled`, транзакция НЕ откатывается автоматически (как в PostgreSQL); undo-лог используется для чистого отката частичных изменений DML.
3. Admin API: `POST /api/queries/{queryId}/cancel` и список активных запросов `GET /api/queries` (id, sql-redacted, elapsed, wait-lock) — фундамент для slow-query-аналитики (P6-017).
4. Защита: отменять можно только запросы своей сессии (или роль с привилегией `CANCEL_ANY`).
5. Тесты: конкурентно запущенный долгий запрос отменяется из другого соединения за <1 с; частичный UPDATE не оставляет эффекта; libpq (psycopg2 `conn.cancel()`) работает.
**Файловые изменения.** `diesel/DatabaseServer.java`, `diesel/net/WireProtocol.java`, `diesel/net/messages/`, `diesel/LibpqServer.java`, `diesel/QueryExecutor.java`, Admin API, тесты.
**Критерии готовности.**
- [ ] `conn.cancel()` в psycopg2 останавливает запрос с ошибкой, сервер жив.
- [ ] Активные запросы видны в `/api/queries` с корректным elapsed.
- [ ] Отмена чужой сессии без привилегии запрещена (тест).

### 13. Наблюдаемость блокировок: pg_locks-подобный обзор
**ID:** P6-013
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

### 14. Memory pressure guard: adaptive eviction и отказ вместо OOM
**ID:** P6-014
**Категория:** N. Ресурсы / память
**Приоритет:** HIGH
**Спринт:** 15
**Зависимости:** P6-001 (spill как выход при давлении)
**Источники:** KNOWN_LIMITATIONS.md §3; `diesel/cache/QueryResultCache.java`, `diesel/QueryCache.java`, `diesel/optimizer/PlanCache.java`, `diesel/Table.java` (in-memory индексы §5), `diesel/executor/`.
**Проблема.** Компоненты, расходующие heap (result cache, plan cache, auto-created in-memory индексы join-колонок, материализации), не координируются: суммарное давление nobody не считает. Единственная реакция на нехватку памяти — OOM JVM (падение всего сервера) вместо деградации.
**Задачи.**
1. `MemoryPressureMonitor`: регулярный срез heap usage (и счетчик зарезервированных байт компонентами); уровни OK/PRESSURE/CRITICAL (`memory.pressure.threshold.*`).
2. LEVEL PRESSURE: evictable-компоненты (result cache → plan cache → auto-indexes LRU) уменьшаются; новые большие материализации принудительно переводятся на spill (P6-001).
3. LEVEL CRITICAL: отклонение новых «тяжелых» запросов ошибкой `memory_pressure` (с повтором позже) вместо OOM; WARN в лог и метрику.
4. Метрики: `memory_pressure_level`, `heap_used_bytes`, `cache_evicted_bytes_total`, `queries_rejected_memory_total`.
5. Тесты: искусственное давление (малый -Xmx + нагрузка) приводит к eviction и отказу новых запросов, но сервер продолжает обслуживать легкие запросы; восстановление после снятия давления.
**Файловые изменения.** `diesel/executor/MemoryPressureMonitor.java` (новый), `diesel/cache/QueryResultCache.java`, `diesel/QueryCache.java`, `diesel/optimizer/PlanCache.java`, `diesel/Table.java` (evictable auto-index), тесты.
**Критерии готовности.**
- [ ] При давлении сервер деградирует (evict/spill/reject), а не падает по OOM.
- [ ] Легкие запросы продолжают выполняться в PRESSURE-режиме.
- [ ] Счетчики eviction и отказов видны в /metrics.

### 15. Health-проверки глубины: disk, WAL backlog, replication lag
**ID:** P6-015
**Категория:** M. Наблюдаемость / health
**Приоритет:** HIGH
**Спринт:** 15
**Зависимости:** P6-008 (валидность WAL-состояния), P6-010 (backup verdict); дополняет P5-056 (k8s-манифесты)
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

### 16. OpenTelemetry-трейсинг запросов
**ID:** P6-016
**Категория:** M. Наблюдаемость / трейсинг
**Приоритет:** HIGH
**Спринт:** 15
**Зависимости:** P6-018 (общий реестр метрик — не блокер, но согласованный)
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

### 17. Slow-query log v2: план, бинды, redaction, ring buffer
**ID:** P6-017
**Категория:** M. Наблюдаемость / диагностика
**Приоритет:** HIGH
**Спринт:** 15
**Зависимости:** P5-015 (метрика длительности), P6-016 (трейс-id в записи)
**Источники:** KNOWN_LIMITATIONS.md §9; `diesel/QueryProfiler.java`, `diesel/ExplainQuery.java`, `diesel/logging/`, `diesel/observability/PlanNode.java`.
**Проблема.** Slow-порог пишет только строку в лог: без плана, без биндов, без связи с метриками. Разбор «почему было медленно в 14:32» требует воспроизведения вручную. Нет кольцевого буфера последних медленных запросов для Admin API.
**Задачи.**
1. Запись slow-query события: время, длительность, redacted SQL + бинды, план (EXPLAIN-эквивалент), стадии (из P6-016), trace-id, wait-lock срез (P6-013), spill-инфо (P6-001).
2. Кольцевой буфер `slow_query.ring.size` (по умолчанию 1000) + `GET /api/slow-queries` и экспорт в файл формата JSONL с ротацией.
3. Два порога: `slow.query.threshold.ms` (лог) и `slow.query.detailed.threshold.ms` (с планом, чтобы не собирать планы для всех).
4. Отдельный канал отмены по порогу не требуется — связь с P6-011 таймаутами только через события отмены (тоже попадают в буфер).
5. Тесты: медленный запрос попадает в буфер с планом и биндами; бинды с секретами redacted; ring не растет бесконечно.
**Файловые изменения.** `diesel/QueryProfiler.java`, `diesel/observability/SlowQueryRing.java` (новый), Admin API, `diesel/logging/`, тесты.
**Критерии готовности.**
- [ ] Slow-событие содержит план и redacted-бинды.
- [ ] Ring-buffer ограничен и читается через Admin API.
- [ ] Сбор планов не замедляет быстрые запросы (пороговое разделение, замер).

### 18. Полнота Prometheus-метрик: p50/p95/p99, кэши, WAL, cache hit ratio
**ID:** P6-018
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

### 19. Brute-force protection и жизненный цикл сессий
**ID:** P6-019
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
- [ ] Все события auth попадают в audit (P6-020) с ip и причиной.

### 20. Audit log durability: async + rotation + hash-chain
**ID:** P6-020
**Категория:** O. Безопасность / аудит
**Приоритет:** HIGH
**Спринт:** 16
**Зависимости:** P6-019 (события auth — часть потока)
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

### 21. Онлайн-ALTER hardening: progress, lock timeout, cancel
**ID:** P6-021
**Категория:** P. Схема / онлайн-операции
**Приоритет:** HIGH
**Спринт:** 16
**Зависимости:** P6-012 (отмена), P6-013 (видимость блокировок)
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

### 22. Multi-page catalog
**ID:** P6-022
**Категория:** Q. Хранение / каталог
**Приоритет:** HIGH
**Спринт:** 16
**Зависимости:** — (базовый; форматная миграция по образцу v10/v11/v12-прецедентов)
**Источники:** KNOWN_LIMITATIONS.md §21 (multi-page catalog); `diesel/Table.java` (сериализация схемы), `diesel/Database.java` (загрузка каталога), `diesel/schema/`.
**Проблема.** Каталог (описание всех таблиц/колонок/индексов) живет в ограниченном наборе страниц: очень большое число таблиц/колонок (сценарий мультитенантности, TenantStore) упирается в лимит формата, а загрузка каталога целиком замедляет старт.
**Задачи.**
1. Многостраничный каталог: каталог-файл как последовательность страниц с индексом-оглавлением (btree по имени таблицы), формат v13 с обратной совместимым чтением v11/v12.
2. Ленивая загрузка: при старте читается оглавление; полная схема таблицы — при первом обращении (кэш с eviction по P6-014).
3. Компактация каталога: пересборка файла при фрагментации (после DROP таблиц) — фоновая или при старте.
4. Метрики: `catalog_pages`, `catalog_size_bytes`, `catalog_lazy_loads_total`, время старта.
5. Тесты: 5000 таблиц × 50 колонок создаются, переживают restart, стартовое время растет сублинейно; старый формат читается без миграции-обрыва.
**Файловые изменения.** `diesel/Table.java` (сериализация v13), `diesel/schema/CatalogFile.java` (новый), `diesel/Database.java`, `diesel/ConfigKeys.java`, тесты.
**Критерии готовности.**
- [ ] 5000-таблицный каталог стартует и работает; restart идемпотентен.
- [ ] Каталог v11/v12 открывается без ручной миграции (compat-тест).
- [ ] Стартовое время не деградирует квадратично (замер с утверждением).

### 23. Parallel sort / top-N ORDER BY + LIMIT pushdown в индекс
**ID:** P6-023
**Категория:** R. Скорость / сортировка
**Приоритет:** HIGH
**Спринт:** 17
**Зависимости:** P6-001 (spill-инфраструктура), executor/parallel как база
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

### 24. Stats-aware plan cache: invalidation и feedback loop
**ID:** P6-024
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

### 25. Parse-cache prepared statements + protocol batching
**ID:** P6-025
**Категория:** R. Скорость / протокол
**Приоритет:** HIGH
**Спринт:** 17
**Зависимости:** — (базовый)
**Источники:** `diesel/PreparedStatement.java`, `diesel/PrepareMessage.java`, `diesel/ExecutePreparedMessage.java`, `diesel/SqlLexer.java`, `diesel/QueryParser.java` (сейчас есть `QueryParser.java.bak` — парсинг самый дорогой CPU-этап коротких запросов), `diesel/net/WireProtocol.java`, `diesel/BatchQuery.java`.
**Проблема.** Короткие OLTP-запросы тратят значимую долю времени на лексический разбор и парсинг; prepared statements есть в протоколе, но parse-результат переиспользуется только при явном Prepare (клиенты часто этого не делают), а пакетное исполнение (BatchQuery) не пайплайнит сообщения по сети (round-trip на каждый).
**Задачи.**
1. Серверный parse-cache: LRU `(sql-hash, schema-version) → parsed AST/plan-template` для неподготовленных запросов тоже; инвалидация по DDL (schema-version, связка с P6-024) и по invalidate из CacheInvalidator.
2. Расширить использование существующего `PreparedStatement`: unknown-типы параметров резолвятся на Execute (отложенная привязка), чтобы клиентские пулы без Prepare получали тот же путь.
3. Batch pipelining: BatchQuery исполняет пакет без round-trip на стейтмент (потоковая обработка с частичными ошибками `continueOnError` опционально); лимит пакета и защита от «гигантских» пакетов.
4. Метрики: `parse_cache_hit_ratio`, `parse_time_ms` (histogram), `batch_roundtrips_saved_total`.
5. Тесты: эквивалентность результатов pipelined-батча и поштучного исполнения (включая порядок ошибок); parse-cache ускоряет повторный короткий запрос (замер ≥30%); DDL инвалидирует кэш.
**Файловые изменения.** `diesel/QueryParser.java` (кэш-обертка), `diesel/PreparedStatement.java`, `diesel/BatchQuery.java`, `diesel/net/WireProtocol.java`, `diesel/LibpqServer.java`, тесты.
**Критерии готовности.**
- [ ] Повторный короткий запрос не проходит полный парсинг (метрика hit-ratio).
- [ ] Батч из 1000 INSERT исполняется за один round-trip (замер).
- [ ] DDL между запросами дает корректную инвалидацию (нет устаревших планов).

### 26. Детерминизация CI: virtual clock, flake-quarantine, timing-профиль
**ID:** P6-026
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

## Приложение: карта зависимостей

```
P6-001 (spill) ──► P6-002, P6-003, P6-014, P6-023
P6-012 (cancel) ──► P6-011, P6-006, P6-021
P6-008 (wal validation) ──► P6-010 (restore drill)
P6-009 (auto checkpoint) ──► P6-007 (autovacuum scheduler)
P6-016 (otel) ──► P6-017 (slow log v2 использует trace-id)
P6-024 (schema version) ──► P6-025 (parse cache invalidation)
P5-012 ──► P6-001; P5-015 ──► P6-017/018; P5-001/002 ──► P6-010
P5-067+P5-074 ──► P5-075; P5-069/070/073 ──► P5-076; P5-068/073 ──► P5-077
```

## Приложение: соответствие KNOWN_LIMITATIONS
| Раздел KNOWN_LIMITATIONS | Покрывающий промпт |
|---|---|
| §1 max result size | P6-003 |
| §3 нет spill | P6-001, P6-014 |
| §4 OFFSET без LIMIT | P6-002 |
| §5 join по неиндексированной колонке (heap auto-index) | P6-014 (evictable auto-indexes) |
| §8 server socket timeout | P6-004 |
| §9 slow-query profiling | P6-017 |
| §15 SQL audit | P6-020 |
| §17–§19 online schema changes | P6-021 |
| §21 multi-page catalog | P6-022 |
| (вне §) lifecycle/shutdown, WAL integrity, timeouts | P6-006, P6-008, P6-009, P6-011 |
