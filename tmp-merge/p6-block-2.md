### 88. Наблюдаемость блокировок: pg_locks-подобный обзор
**ID:** P6-013
**Категория:** AC. Наблюдаемость / блокировки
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

### 89. Memory pressure guard: adaptive eviction и отказ вместо OOM
**ID:** P6-014
**Категория:** AD. Ресурсы / память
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

### 90. Health-проверки глубины: disk, WAL backlog, replication lag
**ID:** P6-015
**Категория:** AC. Наблюдаемость / health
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

### 91. OpenTelemetry-трейсинг запросов
**ID:** P6-016
**Категория:** AC. Наблюдаемость / трейсинг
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

### 92. Slow-query log v2: план, бинды, redaction, ring buffer
**ID:** P6-017
**Категория:** AC. Наблюдаемость / диагностика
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

### 93. Полнота Prometheus-метрик: p50/p95/p99, кэши, WAL, cache hit ratio
**ID:** P6-018
**Категория:** AC. Наблюдаемость / метрики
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

---


### 94. Brute-force protection и жизненный цикл сессий
**ID:** P6-019
**Категория:** AE. Безопасность / auth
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

### 95. Audit log durability: async + rotation + hash-chain
**ID:** P6-020
**Категория:** AE. Безопасность / аудит
**Приоритет:** HIGH
**Спринт:** 16
**Зависимости:** P6-019 (события auth — часть потока)
**Источники:** KNOWN_LIMITATIONS.md §15; `diesel/security/AuditLogger.java`, `AuditBackend.java`, `AuditRecord.java`, `diesel/logging/`.
**Проблема.** Аудит пишется без гарантий: ротация и долговечность не специфицированы, поток можно подделать или потерять при падении (async без барьера), выборка событий для расследования ограничена grep. Для compliance-сценариев этого мало.
**Задачи.**
1. Два режима: `audit.mode = sync|async` (async с флашем по барьеру и `audit.flush.interval`; sync — для `audit.always.sync.categories` = auth, ddl, grant).
2. Ротация: размер/время + сжатие закрытых файлов (zstd,_existing CompressionFactory); retention `audit.retention.days`.
3. Tamper-evident: hash-chain (каждая запись включает хэш предыдущей) + периодический checkpoint-хэш в отдельный файл; верификатор `DieselAuditVerify`.
4. Запросы: `SELECT * FROM diesel_audit WHERE ts > ... AND category = ...` (системное представление с пагинацией).
5. Тесты: падение сервера в async-режиме не теряет sync-категории; цепочка детектирует удаление/изменение записи; ротация не теряет события на границе.
**Файловые изменения.** `diesel/security/AuditLogger.java`, `AuditBackend.java`, `diesel/security/audit/` (chain-верификатор), `diesel/ConfigKeys.java`, тесты.
**Критерии готовности.**
- [ ] Верификатор подтверждает целостность корректного лога и ловит подмену.
- [ ] Sync-категории переживают crash без потерь (crash-тест).
- [ ] Ротация и retention работают по конфигу; сжатые файлы читаются верификатором.

### 96. Онлайн-ALTER hardening: progress, lock timeout, cancel
**ID:** P6-021
**Категория:** AF. Схема / онлайн-операции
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

### 97. Multi-page catalog
**ID:** P6-022
**Категория:** AG. Хранение / каталог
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

---


### 98. Parallel sort / top-N ORDER BY + LIMIT pushdown в индекс
**ID:** P6-023
**Категория:** AH. Скорость / сортировка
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

### 99. Stats-aware plan cache: invalidation и feedback loop
**ID:** P6-024
**Категория:** AH. Скорость / планировщик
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

### 100. Parse-cache prepared statements + protocol batching
**ID:** P6-025
**Категория:** AH. Скорость / протокол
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

---


### 101. Детерминизация CI: virtual clock, flake-quarantine, timing-профиль
**ID:** P6-026
**Категория:** AI. CI / тесты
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

| Раздел KNOWN_LIMITATIONS | Покрывающий промпт P6 |
|---|---|
| §1 max result size | P6-003 |
| §3 нет spill | P6-001, P6-014 |
| §4 OFFSET без LIMIT | P6-002 |
| §5 join по неиндексированной колонке (auto-index heap) | P6-014 (evictable auto-indexes) |
| §8 server socket timeout | P6-004 |
| §9 slow-query profiling | P6-017 |
| §15 SQL audit | P6-020 |
| §17–§19 online schema changes | P6-021 |
| §21 multi-page catalog | P6-022 |
| (вне §) lifecycle/shutdown, WAL integrity, timeouts | P6-006, P6-008, P6-009, P6-011 |

---

