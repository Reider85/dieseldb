## Этап 12b — Parquet roadmap: закрытие Roadmap_Parquet_Stage1.md (Sprint 12b, HIGH)

### 75. Parquet: ParquetMigrationTool + миграционный план (закрытие Roadmap_Parquet_Stage1.md)

**ID:** P5-075
**Категория:** R. Parquet storage
**Приоритет:** HIGH
**Спринт:** 12b
**Зависимости:** P5-067 (запись parquet), P5-074 (кросс-конверсия), P5-017 (per-table storage)
**Источники:** `Roadmap_Parquet_Stage1.md` Вариант 1 п.4 (ParquetMigrationTool) + раздел «Миграционный план» (Этапы 1–4); P5-074, P5-071 (tuning компрессии).

**Проблема.** P5-074 закрывает конверсию per-table (`ALTER TABLE SET STORAGE_FORMAT`) и Вариант 3 роадмапа, но пакетной миграции существующей CSV-базы на Parquet — утилиты и 4-этапного плана (backup → параллельная работа → переключение → tuning) — в бэклоге нет. Эксплуатант с сотнями таблиц остаётся без инструмента: ручная конвертация по одной таблице не масштабируется, а обрыв в середине конвертации ничем не покрыт.

**Задачи.**
1. `ParquetMigrationTool`: CLI-утилита пакетной конвертации всех CSV-таблиц data-dir в parquet — `dry-run` (отчёт: таблицы, размер до/после, оценка времени), `batch` (по таблице: backup CSV → конвертация → валидация), откат при ошибке.
2. Валидация после миграции: построчная сверка row-count + checksum (по образцу round-trip-тестов P5-074); при несовпадении — автоматический откат таблицы к CSV и статус FAILED в отчёте.
3. Миграционный план роадмапа: этап 1 — backup (CSV-файлы переименовываются в `.csv.backup`, не удаляются до подтверждения); этап 2 — параллельная работа (новые записи идут в parquet через дельты P5-068, чтение fallback на CSV для неотконвертированных таблиц); этап 3 — переключение и удаление CSV после подтверждения; этап 4 — tuning компрессии (ключи P5-071). План документируется в `docs/storage/parquet-migration.md`.
4. Интеграция: Admin API endpoint `/api/migrate/parquet` (прогресс, cancel), метрики `parquet_migration_tables_total`/`parquet_migration_failed_total`, конфиг-флаг `parquet.migration.backup.csv=true`.
5. Тесты: пакетная миграция 100 таблиц (mixed-типы из P5-066); обрыв в середине → restart → продолжение/откат без потерь; валидация ловит инжектированное повреждение файла.

**Файловые изменения.**
- `diesel/storage/parquet/ParquetMigrationTool.java`, `diesel/admin/*` (endpoint), `ConfigLoader.java` (ключи), `docs/storage/parquet-migration.md`, тесты `ParquetMigrationTest`.

**Критерии готовности.**
- [ ] Пакетная миграция 100 таблиц без потерь (checksum-сверка green).
- [ ] Обрыв процесса в середине → restart → целостность данных (продолжение или полный откат).
- [ ] Dry-run отчёт совпадает с фактическим результатом (размер/время ±20%).

---

## Этап 13 — Production-Readiness: серия P6 (Sprint 13–18, все HIGH)

> **Вводная.** 26 промптов (P6-001..026, сквозные номера 76..101) закрывают production-гэпы, НЕ покрытые P5-001..074 (проверено по KNOWN_LIMITATIONS.md §1–§21 и листингам `diesel/` на 3.6.63): disk-spill всех операторов, потоковые результаты и курсоры, управление сессиями, fail-fast конфигурация, graceful shutdown, автовакуум, валидация WAL и restore-drill, таймауты и отмена запросов, наблюдаемость блокировок/памяти, глубина health-проверок, OTel-трейсинг, slow-query log v2, полнота Prometheus-метрик, гигиена сессий и аудит, hardening онлайн-ALTER, multi-page каталог, три speed-промпта и детерминизация CI. Пересечений по объёму с P5-001..074 нет; P6-001 обобщает P5-012 (выполнять после него); P6-017/018 расширяют P5-015; P6-015 дополняет P5-056; P6-008 не конфликтует с P5-013 (страницы данных vs WAL-сегменты).
>
> **80/20 серии P6 (собственный сплит, вне списков §0а).** Стабильность: P6-006, 008, 010, 009, 014, 003, 011, 012 — устраняют классы отказов «OOM», «зависшая сессия», «тихая порча WAL», «негодный бэкап», «нельзя остановить/отменить». Скорость: P6-001, 002, 023, 024, 025, 007. Порядок исполнения серии: стабильность → наблюдаемость (013, 015–018) → безопасность/схема (019–022) → скорость → CI (026).

### Соответствие серии P6 разделам KNOWN_LIMITATIONS.md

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
| вне §: lifecycle/shutdown, WAL integrity, timeouts, cancel | P6-006, P6-008, P6-009, P6-011, P6-012 |

---


### 76. Disk-spill framework: sort, hash-агрегация, GROUP BY
**ID:** P6-001
**Категория:** S. Ресурсы / spill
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

### 77. OFFSET без LIMIT: потоковая пагинация + keyset pagination
**ID:** P6-002
**Категория:** T. SQL / пагинация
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

### 78. Серверные курсоры и chunked fetch больших результатов
**ID:** P6-003
**Категория:** U. Протокол / результаты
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

### 79. Менеджер idle-сессий: keepalive, eviction, лимиты соединений
**ID:** P6-004
**Категория:** V. Сервер / сессии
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

---


### 80. Fail-fast валидация конфигурации на старте
**ID:** P6-005
**Категория:** W. Эксплуатация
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

### 81. Graceful shutdown: drain + checkpoint + fsync
**ID:** P6-006
**Категория:** X. Сервер / lifecycle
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

### 82. Автовакуум-демон: bloat control
**ID:** P6-007
**Категория:** Y. Движок / хранение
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

### 83. Валидация WAL-сегментов при recovery
**ID:** P6-008
**Категория:** Z. Надежность / WAL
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

### 84. Автоматический checkpoint по объему WAL и времени
**ID:** P6-009
**Категория:** Z. Надежность / checkpoint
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

### 85. Автоматический restore-drill (проверка бэкапов)
**ID:** P6-010
**Категория:** AA. Backup / DR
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

### 86. Statement/transaction timeout enforcement
**ID:** P6-011
**Категория:** AB. Сервер / лимиты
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

### 87. Отмена запросов по протоколу (Cancel API)
**ID:** P6-012
**Категория:** AB. Сервер / отмена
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

---


