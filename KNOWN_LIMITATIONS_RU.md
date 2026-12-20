# Известные ограничения DieselDB и workaround'ы

Документ описывает известные ограничения экспериментальной БД DieselDB и
рекомендуемые обходные пути (workaround) для каждого из них. Файлы
конфигурации читаются из `config.properties` в рабочем каталоге процесса.

> **Проверено по исходному коду на версии 3.6.58 (2026-12-20).**
> Roadmap prompt4 завершён (159/159). Секции с пометкой **РЕШЕНО** описывают
> ограничения, исправленные в текущем коде, и оставлены для истории.
> Секции 22+ документируют ограничения, добавленные вместе с новыми
> подсистемами (outer joins, LATERAL/APPLY, CTE, backup, пробелы SQL-слоя).

---

## 1. Максимальный размер результата запроса

**Ограничение.** Движок ограничивает количество строк, которое может вернуть
запрос. По умолчанию предел — **1 000 000 строк** (ключ `max.result.rows` в
`config.properties`, дефолт `1000000`). Предел применяется на каждом этапе
выполнения (фильтрация, join, агрегация и т.д.), поэтому ошибка может
сработать даже на промежуточном результате.

- при достижении ~80% лимита в лог пишется предупреждение
  `WARNING: query result is approaching the maximum allowed row limit: ... (80%). Consider adding LIMIT or a MAX_ROWS hint.`;
- при достижении 100% лимита запрос завершается ошибкой
  `Query result exceeds the maximum allowed row limit of N rows at stage '...'. Add LIMIT or a /* MAX_ROWS=N */ hint to override.`

**Workaround:**
- добавляйте `LIMIT` к запросам, которые могут вернуть много строк;
- для отдельного запроса используйте хинт `/* MAX_ROWS=N */` (например
  `SELECT /* MAX_ROWS=5000000 */ ...`), а `/* MAX_ROWS=0 */` полностью
  отключает предел для запроса;
- если лимит нужен выше глобально — поднимите `max.result.rows` в
  `config.properties` и соразмерно увеличьте heap JVM (см. раздел 3);
- сузьте выборку условиями `WHERE`.

---

## 2. JOIN с условием OR

**Ограничение (частично решено).** JOIN, условие которого содержит `OR`
(например `JOIN b ON a.id = b.id OR a.code = b.code`), больше не падает на
наивный cartesian-путь, если OR состоит из *равенств колонок*: со времён
работы по hash join `SelectQuery.canUseSpecializedHashJoinForOrConditions`
направляет такие join'ы в специализированный hash join (один хэш-проход на
каждую ветку равенства), с fallback на block nested loop, когда оценка
build-стороны приближается к ~70% бюджета (`max.hash.table.size.mb`).
Движок по-прежнему логирует
`WARNING: JOIN with OR condition may produce large result set` для каждого
OR-join, включая оптимизированные.

Что всё ещё не оптимизировано:
- **OR с не-равенствами** (`ON a.id = b.id OR a.value > 100`) — исполняется
  общим nested-loop/cartesian-путём без разложения на union;
- автоматического `UNION`-переписывания веток OR нет.

**Workaround:**
- оставляйте условия OR-join *равенствами колонок*, чтобы сработал
  hash-путь;
- для не-равенств перепишите `OR` как объединение двух запросов с
  равенствами (`SELECT ... WHERE cond1 UNION SELECT ... WHERE cond2`);
- замените `OR` на список `IN` там, где это возможно;
- добавьте индекс на колонки соединения (см. раздел 5);
- ограничьте результат `WHERE`/`LIMIT`.

---

## 3. Требования к памяти / размер heap

**Ограничение.** DieselDB держит активные строки таблицы в heap JVM
(`Table.rows` — `ArrayList<Map<String, Object>>`), а результаты запросов
буферизуются в памяти на время выполнения. Каталог схем и WAL пишутся через
page-based storage (`PageManager`, `BufferPool` с LRU eviction), но для
самих строковых данных spill-to-disk на scan/join отсутствует — таблица
должна помещаться в память. Пиковые потребности зависят от объёма данных
и типа операций:

- в тестовой/dev конфигурации используется heap **512 MB** (`-Xmx512m`);
- тяжёлые операции (например join 600x600 строк с `ORDER BY`, ~360 тыс. строк
  результата) могут пиково требовать **0.7–1.5 GB** — для них нужен
  `-Xmx4g`;
- ключи конфигурации: `max.inmemory.rows` (порог потоковой обработки / spill,
  дефолт `10000`), `max.hash.table.size.mb` (бюджет hash-join, при превышении
  join разбивается на партиции и выполняет spill, дефолт `512`).
- **у outer join spill нет** (см. также раздел 22): `LEFT`/`RIGHT`/`FULL`
  OUTER JOIN всегда полностью материализуют обе стороны в памяти (путь
  `FullOuterJoinExecutor` идёт мимо partitioned hash join), потому что
  отслеживание несматчеванных строк требует identity-сравнения по полному
  множеству строк. Streaming для outer join отключён.

**Workaround:**
- сузьте рабочее множество условиями `WHERE` и `LIMIT`;
- увеличьте heap: `-Xmx4g` (или больше) для больших join'ов;
- при необходимости измените `max.inmemory.rows` и `max.hash.table.size.mb`;
- держите размеры отдельных таблиц умеренными — движок не умеет работать с
  таблицами, которые не помещаются в память.

---

## 4. OFFSET без LIMIT

**Ограничение.** Запрос с `OFFSET`, но без `LIMIT`, вынуждает движок
материализовать и отсортировать весь результат до пропуска строк. Движок
логирует `OFFSET without LIMIT may be inefficient`.

**Workaround:** всегда указывайте `LIMIT` вместе с `OFFSET`
(`... LIMIT 50 OFFSET 100`).

---

## 5. JOIN по неиндексированной колонке

**Ограничение.** При JOIN по колонке без индекса движок автоматически создаёт
in-memory B-tree индекс на колонке соединения и логирует
`Consider creating index on TABLE.COLUMN for faster JOIN`. Такой индекс
создаётся заново при каждом запросе.

**Workaround:** создайте постоянный индекс явно — `CREATE INDEX` (поддерживаются
типы BTREE, HASH, UNIQUE, CLUSTERED). Это ускоряет повторные JOIN'ы и
проверки по равенству.

---

## 6. Персистентность и формат файлов

**Ограничение.** Каждая таблица хранится как `<NAME>.<ext>` (данные) +
`<NAME>.table` (сериализованные метаданные) в `dataDir` базы данных
(по умолчанию — `data/`). Расширение и физический layout определяются
типом хранилища — его выбирает ключ `storage.type` в `config.properties`
(или системное свойство `-Ddiesel.storage.type`). Поддерживаются пять
backends: `csv`, `tsv`, `jsonl` (с опциональным сжатием `.zst`/`.lz4`/`.snappy`),
`avro` (пишет в `data/avro/<NAME>.avro` + sidecar-файлы) и `in_memory`
(данные только в heap; persisted only если `diesel.inmemory.persist=true`).
Значение по умолчанию в `config.properties` — `csv`; в коде при отсутствии
`config.properties` — `in_memory`. При старте/загрузке таблица целиком
считывается в память; затраты на запись растут вместе с размером таблицы
(coalesced-persist daemon `diesel-persist-flusher` группирует всплески
мутаций в один whole-file rewrite, см. `Table.saveToFileDebounced`).

**Workaround:**
- держите размеры таблиц в разумных пределах (см. раздел 3);
- для серверных запусков используйте отдельный каталог данных
  (`start-server.bat`/`start-server.sh`, либо `--local [dataDir]`), чтобы не
  засорять рабочий каталог артефактами;
- подбирайте backend под нагрузку: `csv`/`tsv` — простой interchange,
  `jsonl` — вложенные типы + сжатие, `avro` — schema evolution и block-level
  compression, `in_memory` — max throughput без требований к персистентности.

---

## 7. Транзакции и уровень изоляции

**Ограничение.** Применяются два разных дефолта в зависимости от источника
конфигурации:

- идущий в репозитории `config.properties` задаёт
  `transaction.isolation.level = SERIALIZABLE` — фактический дефолт для
  серверных/движковых запусков из репозитория — самый строгий уровень:
  при конкурирующих транзакциях возможны конфликты и необходимость
  повторного выполнения;
- **fallback в коде** (когда `config.properties` отсутствует) —
  `READ_UNCOMMITTED` (`Database.defaultIsolationLevel`;
  `DatabaseServer`/`DieselDatabase` читают ключ с дефолтом
  `READ_UNCOMMITTED`) — embedded-пользователи без конфиг-файла случайно
  получают заметно более слабый уровень.

Кроме того, семантика MVCC-видимости сейчас упрощена: `TupleVisibility`
трактует `READ_COMMITTED` и `SERIALIZABLE` так же, как `REPEATABLE_READ`
(snapshot на BEGIN; per-statement снапшоты и отдельная детекция
serializable-аномалий не реализованы — см. javadoc класса). API принимает
четыре уровня, но два из них ведут себя как `REPEATABLE_READ`.

**Workaround:**
- для продакшена с чувствительной конкурентностью явно держите
  `SERIALIZABLE` в `config.properties` (не полагайтесь на кодовый fallback);
- если рабочей нагрузке строгая сериализуемость не нужна, задайте более
  низкий уровень изоляции (`READ_UNCOMMITTED`, `READ_COMMITTED`,
  `REPEATABLE_READ`) в `config.properties` — в обмен на большее число
  конкурирующих читателей;
- не полагайтесь на семантику, специфичную для `READ_COMMITTED`
  (per-statement снапшоты) или на SSI-детекцию write-аномалий — они ещё
  не реализованы.

---

## 8. Таймаут сокета сервера

**Ограничение.** Простаивающие клиентские соединения закрываются по таймауту —
по умолчанию **30 секунд** (ключ `server.socket.timeout=30000` в
`config.properties`).

**Workaround:** при длительных сессиях увеличьте `server.socket.timeout` или
переустанавливайте соединение до истечения таймаута.

---

## 9. Порог профилирования медленных запросов

**Ограничение.** Запросы дольше `diesel.profile.slow.threshold.ms`
(по умолчанию **1000 мс**) попадают в лог как
`Slow query breakdown: parse=...ms, plan=...ms, execute=...ms, sort=...ms`.
Значение переопределяется системным свойством `-Ddiesel.profile.slow.threshold.ms`.

**Workaround:** для диагностики медленных запросов снизьте порог (например
`-Ddiesel.profile.slow.threshold.ms=100`); для тихих логов — повысьте его.

---

## 10. JSONL-сжатие: размеры и производительность (Prompt 52)

**Результаты замеров** (500 строк × повторяющийся шаблон `name-XXXX` + 200
символов; Java 21 / Windows 11 / Intel Xeon).

| Кодек | Размер файла | Сжатие | Отношение |
|-------|-------------|--------|-----------|
| none  | 119 230 Б   | —      | 1×        |
| zstd  |   1 756 Б   | 67.9×  | ×1/67.9   |
| lz4   |   5 300 Б   | 22.5×  | ×1/22.5   |
| snappy|  11 596 Б   | 10.3×  | ×1/10.3   |

**Производительность** (5000 строк × повторяющийся шаблон, 3 прогона):

| Сценарий | Сохранение | Загрузка (min/3) |
|----------|-----------|-----------------|
| none     | 328 мс    | 143 мс          |
| zstd     | 434 мс    | 18 мс           |

Последовательное чтение zstd-файла **быстрее** несжатого (~8× в замере),
т.к. обрабатывается в 13 раз меньше данных.

**Ключ конфигурации:** `jsonl.compression.codec = none | zstd | lz4 | snappy`
(default: `zstd`). Ключ `jsonl.compression.level` управляет уровнем ZSTD
(1–22, default 3); LZ4/Snappy игнорируют его.

**Ограничения:**
- Append-режим (`jsonl.write.mode=append`) не совместим с сжатием —
  автоматический fallback на полный rewrite с предупреждением в логе.
- Append-данные перезаписываются при каждом save при codec ≠ none;
 delta-файл не создаётся, т.к. сжатые потоки фреймовые и не дополняются.

## 11. JSONL cross-format benchmark (Prompt 56)

**Результаты замеров** (@LargeTest, Java 21 / Windows 11 / 4-core; PROMPT 56
качественный гейт, файлы тестовых данных во временной директории).

**Загрузка 1M строк** ([JSONL-BENCH-1M], csv vs jsonl vs jsonl+zstd):

| Формат | Время загрузки | Примечание |
|--------|---------------|------------|
| csv    | 1266 мс       | CSV-хранение (дельфированный) |
| jsonl  | 54 055 мс     | JSONL без сжатия |
| jsonl+zstd | 55 166 мс | JSONL + кодек zstd |

**Проекция на широких строках** ([JSONL-BENCH-WIDE], 20k строк × 42 колонки,
проекция 3 из 42 колонок):

| Сценарий | Время | Ускорение |
|----------|-------|-----------|
| full scan       | 1913 мс | 1×  |
| projection      |  341 мс | **5.61×** (требование ≥2×) |

**Append vs rewrite** ([JSONL-BENCH-APPEND], 10 пакетов × 1000 inserts):

| Сценарий | Время | Преимущество |
|----------|-------|--------------|
| rewrite (полный) | 620 мс | 1× |
| append (дополнение) | 153 мс | **4.1×** (требование ≥2×) |

**Ограничения/наблюдения:**
- JSONL-загрузка 1M строк расчётно медленнее CSV (~42× в этом замере);
  это ожидаемо для JSON (объект-парсинг), считается измерением, а не
  критерием — никакого требования на скорость не накладывается.
- JSONL+zstd загружается не быстрее plain JSONL на больших данных (в этом
  замере даже чуть медленнее — кодек-циклы на распаковке); выгода zstd —
  размер файла, а не скорость чтения.
- Проекция даёт ускорение >5× на широких строках (критерий ≥2× выполнен);
  append быстрее rewrite >4× (критерий ≥2× выполнен).
- Замеры единичные (по одному прогону на сценарий, ожидаемый разброс ±10%;
  тяжёлые прогоны идут в -P large, 4GB heap).

---

## 12. Устаревший протокол (Prompt 4 #29)

**Ограничение.** Для совместимости со старыми клиентами (v1) на порту **5440** 
работает устаревший Java Object Serialization протокол. Этот протокол уязвим
для RCE-атак через десериализацию и будет удалён в **Фазе 2**.

**Workaround:**
- новые клиенты должны использовать основной порт (по умолчанию 3306) с 
  новым бинарным протоколом v2;
- на основном порту (3306) Java-сериализация отклоняется с ошибкой при 
  обнаружении магических байтов `ObjectOutputStream`;
- legacy-клиенты на порту 5440 получают deprecation-предупреждение в логах;
- отключить legacy-порт можно установив `legacy.port = 0` в `config.properties`.

**Ключ конфигурации:** `legacy.port = 5440` (default: 5440, 0 = disabled).

**Примечание:** Удаление legacy-протокола запланировано на Фазу 2 разработки.

---

## 13. Параллельный executeBatch по одной таблице — РЕШЕНО

**Статус: исправлено в 3.5.84.** `Database.executeBatch(...)` без транзакции
больше не исполняет запросы по одной таблице конкурентно. Граф зависимостей
помечает любые два запроса, разделяющие хотя бы одну таблицу, как взаимно
зависимые (`buildDependencyGraph`), `groupIntoBatches` укладывает в одну
волну только запросы с непересекающимися таблицами, а
`executeBatchQueries` исполняет **волны строго последовательно** — внутри
одной волны параллельно идут только независимые запросы
(`Database.java:8219-8238`). Два INSERT-а в одну таблицу всегда попадают в
разные волны и сериализуются; историческая гонка
(`QuerySyntaxException: Index: N, Size: M`, дубликат ключа на больших
партиях) больше не воспроизводится.

Сохранённое поведение:
- внутри явной транзакции `executeBatch` по-прежнему уходит в
  последовательный `executeBatchSequential`;
- параллелизм ограничен шириной самой широкой волны
  (`availableProcessors`);
- исключение любого запроса батча перебрасывается как
  `QuerySyntaxException` после завершения всех отправленных запросов
  волны.

---

## 14. Аутентификация и авторизация: legacy-порт без auth, ограничения RBAC

**Ограничение.** Prompt 4 #31-32 включили аутентификацию и авторизацию,
но остаются ограничения:

- **legacy-порт (5440) не умеет аутентифицироваться** — протокол v1 не имеет
  сообщения AUTH. При включённом `security.auth.required` legacy-адаптер
  отклоняет SQL-запросы с `Error: Authentication required` (либо владелец
  сервера отключает проверку через `security.auth.required = false` для
  legacy-клиентов);
- **принудительная смена пароля — hard-enforcement**: Prompt 4 #32 реализовал
  жёсткую блокировку всех запросов кроме `ALTER USER` до смены пароля
  (флаг `mustChangePassword`);
- **`ALTER USER` с правом ADMIN**: Prompt 4 #32 добавил Authorizer — пользователь
  с правом ADMIN может менять пароль любого пользователя; без ADMIN — только свой;
- **FETCH по курсору не перепроверяется после REVOKE**: при открытом курсоре
  пользователь может продолжить выборку данных даже после отзыва прав
  (аналогично другим СУБД);
- **`--password` виден в списке процессов ОС** — пароль передаётся аргументом
  командной строки; для автоматизации используйте переменные окружения или
  запускайте клиент из защищённого окружения.

**Workaround:**
- в проде оставляйте `security.auth.required = true`; legacy-порт отключайте
  через `legacy.port = 0`;
- смена пароля другого пользователя: пользователю с правом ADMIN или
  локальный `--reset-admin`;
- шифрование учётных данных в транспорте: серверный и клиентский TLS доступны с
  Prompt 4 #34/35 (`tls.enabled`, CLI-флаги); mTLS/SNI — #36; legacy-порт шифрование не поддерживает.

**Ключи конфигурации:** `security.auth.required` (default: true),
`security.auth.bootstrap-admin` (default: true).

## 15. SQL Audit log (prompt4 #33, 2026-10-20)

Ограничения аудита SQL-операций (R3-008 step 4/4):

- **audit выключен по умолчанию** — udit.enabled = false для dev-среды;
  включайте явно для production (compliance-логирование);
- **legacy-порт (5440) аудируется как `embedded`** — v1-адаптер вызывает
  session-less `executeQuery`, поэтому USER_NAME/SOURCE_IP записываются как
  `embedded` (IP недоступен без сессии). Основной v2-порт пишет реальные
  user/IP из сессии;
- **вложенные subquery/batch-выражения не аудируются отдельно** — внешний
  оператор получает одну запись (AUDIT_INNER guard); это осознанно: одна
  запись на пользовательский стейтмент, без шума от внутренних переиспользований;
- **переполнение очереди → graceful drop** — при полной bounded-очереди
  (`audit.queue.capacity`, default 10000) запись отбрасывается, счётчик
  `droppedCount` растёт, WARN логируется каждые 1000; основной запрос
  никогда не блокируется;
- **retention архивирует, а не удаляет** — строки старше
  `audit.retention.days` (default 90) переносятся в gzip-архив
  (`data/audit-archive/audit-<ts>.log.gz`, pipe-delimited) и только потом
  удаляются из таблицы; данные не теряются;
- **`DIESEL_AUDIT_LOG` защищён от DROP** — как и все `diesel_*` системные
  таблицы (guard в `Database.dropTable`);
- **отличие от AVRO audit (Prompt 95)**: `diesel.security.AuditLogger` —
  SQL-аудит (кто/что/когда/ip/статус), `AvroAuditLogger` — storage-level
  аудит операций AVRO-бэкенда; независимые подсистемы с разными ключами
  (`audit.*` vs `avro.audit.*`).

**Workaround:**
- в проде: `audit.enabled = true`, `audit.retention.days` по политике
  compliance (обычно 90-365);
- для отладки: `-Daudit.enabled=true` как system property (перекрывает
  config.properties).

**Ключи конфигурации:** udit.enabled (default: false),
udit.retention.days (default: 90), udit.queue.capacity (default: 10000),
udit.retention.interval.ms (default: 86400000), udit.archive.dir
(default: data/audit-archive).

## 16. TLS transport (prompt4 #34/#35/#36, 2026-10-20/21)

Серверный TLS поверх TCP accept (R3-009 step 1/3):

- **TLS выключен по умолчанию** — `tls.enabled = false`; для продакшена
  включайте явно и поднимайте keystore (см. команду keytool в комментариях
  `config.properties`);
- **broken keystore → отказ в старте** — при `tls.enabled=true` с
  отсутствующим/битым keystore сервер не поднимает accept-сокет
  (fail fast вместо молчаливого downgrade на plaintext);
- **handshake ленивый** — обёртка в SSLSocket происходит после accept,
  сам handshake — на первом чтении в worker-потоке; медленный/вредоносный
  клиент не может заблокировать accept-цикл (anti handshake-DoS); сбой
  handshake закрывает соединение в ClientHandler;
- **cipher whitelist — allow-list** — только 3 TLS 1.3 suites + PFS/AEAD
  TLS 1.2 (ECDHE/DHE + AES-GCM/CHACHA20); legacy (TLS 1.0/1.1, RSA key
  exchange, CBC, RC4, 3DES, анон/NULL) отключены белым списком, не deny-list;
  включены только протоколы TLSv1.3/TLSv1.2;
- **клиент TLS реализован (Prompt 4 #35)** — CLI-флаги `--tls`/`--tls-ca`/`--tls-cert`/`--tls-key` 
  работают; DatabaseClient поддерживает TLS через setSslSocketFactory(); hostname+chain 
  verification, expired cert rejection; опциональный diesel-client.conf; 
  mTLS/SNI реализованы в #36 (см. ниже);
- **legacy-порт (5440) не шифруется** — TLS врезан только в основной
  v2-порт; legacy v1-адаптер остаётся plaintext (ещё один повод держать
  `legacy.port = 0` в проде);
- **mTLS (Prompt 4 #36)** — `tls.client.auth = none|request|require`
  (default `none`); при `require` клиент обязан предоставить сертификат,
  проверяемый серверным truststore (`tls.ca.path`); при `request` cert
  опционален, но при наличии — проверяется; невалидный/отсутствующий cert
  при `require` = сбой handshake в worker-потоке (клиент получает
  IOException, соединение закрывается); отсутствие `tls.ca.path` при
  `auth != none` → отказ в старте (fail fast, без downgrade);
- **SNI multi-tenant (Prompt 4 #36)** — выбор keystore по SNI-хостнейму:
  конфиг-ключи `tls.sni.<hostname>.keystore.path/.password/.type` или
  строки системной таблицы `DIESEL_TENANTS` (SQL `CREATE TENANT <name>
  SNI '<host>' KEYSTORE '<path>' [PASSWORD '<pw>']` / `DROP TENANT <name>`).
  Неизвестный/отсутствующий SNI → fallback на дефолтный `tls.keystore.*`;
  таблица читается один раз при старте сервера (restart для изменений);
  конфиг-ключи приоритетнее таблицы при конфликте хостнеймов;
- **SSL Labs A+ — ручная ops-валидация** — автоматического прогона
  testssl.sh/sslyze в CI нет; prerequisites (TLS 1.2/1.3 only, AEAD-only
  cipher whitelist, no renegotiation) уже покрыты `CipherAuditTest`; при
  включённом mTLS/SNI и валидных сертификатах конфигурация соответствует
  требованиям A+ (HSTS/OCSP stapling — на уровне reverse proxy);
- **пароль keystore в DIESEL_TENANTS хранится открытым** — как и
  `tls.keystore.password` в config.properties (all-String колонки
  системных таблиц); защита — filesystem permissions доступа к БД.

**Workaround:**
- в проде: `tls.enabled = true` + валидный PKCS12 keystore;
- mTLS: `tls.client.auth = require` + `tls.ca.path` (CA, подписавший
  клиентские сертификаты);
- SNI: `CREATE TENANT` для каждого хостнейма или `tls.sni.*` ключи;
- тестовая пара ключей: `keytool -genkeypair -alias dieseldb -keyalg RSA
  -keysize 2048 -storetype PKCS12 -keystore data/diesel-keystore.p12
  -storepass <password> -dname "CN=localhost"
  -ext "SAN=dns:localhost,ip:127.0.0.1"`.

**Ключи конфигурации:** tls.enabled (default: false), tls.keystore.path
(default: data/diesel-keystore.p12), tls.keystore.password (default:
changeit), tls.keystore.type (default: PKCS12), tls.client.auth (default:
none), tls.ca.path (server truststore для mTLS), tls.truststore.type

## §17 Online schema changes (Prompt4 #37, шаг 1/3)

**Ограничения текущей реализации (R3-010 step 1/3):**

- **История версий** — персистится только счётчик + последняя схема. Полная история версий — in-memory (ограничена 32 версиями + pinned), не восстанавливается при restart.
- **ALTER TABLE** — поддерживает `ADD COLUMN <nullable>` (metadata-only, step 1)
  и `DROP COLUMN` (INPLACE-tombstone, step 3 — см. §19). `NOT NULL`, `DEFAULT`
  — отложены до промптов 113/114.
- **Per-query snapshot** — `SelectQuery.execute` пинает версию на время execute (timeout bookkeeping), но колонки читаются из `current()` (не из пиннутой версии). Строгий per-query schema snapshot (чтение строго из пиннутой версии) — шаги 2/3.
- **Mid-execute ALTER видимость** — как сегодня (безопасность ссылок гарантируется immutable-списками в Table). MVCC на уровне схем — шаги 2/3.

**Workaround для персистентности в проде:**
- Каталог персистится page-backed по умолчанию (см. §21): `Database()`
  и `Database(dataDir)` вызывают `createPageManager()` → `setCatalogPageManager(...)`,
  fallback на heap-only только если создание `pages.db` упало (диск заполнен,
  нет прав). Отдельный «тестовый режим» больше не нужен.

**Ключ конфигурации:** `schema.old.version.timeout.min` (default: 10, минуты) — время жизни старых версий.
(default: AUTO), tls.truststore.password, tls.sni.<hostname>.keystore.path
(per-tenant SNI keystore).

## §18 Online ALTER TABLE ALGORITHM=COPY (Prompt4 #38, шаг 2/3)

**Ограничения текущей реализации (R3-010 step 2/3):**

- **Новая колонка видна только после завершения copy** — во время фонового
  копирования действует старая схема: DML не может ссылаться на добавляемую
  колонку (INSERT с новой колонкой отклоняется как unknown column до swap).
  После COMPLETED колонка видна всем; INSERT может её опускать (значение
  null — пометка хранится в памяти через `alterAddedColumns`, после restart
  пометка теряется и правило снова строгое).
- **Dual-write — deferred journal, а не синхронное дублирование** — записи
  во время копирования идут в старую таблицу + журнал
  (`DualWriteCoordinator`); журнал применяется к shadow-таблице один раз при
  finalize. Барьер (active-counter + seal) гарантирует, что каждая мутация
  атомарна относительно swap; цена — окно finalize, когда DML ждёт
  установку (см. `BARRIER_WAIT_MS` в `ALTER STATUS`; критерий «writers не
  блокированы > 100 ms» меряется именно им, а не суммарной стоимостью
  insert'ов, которые всегда включают pre-existing persist-путь CSV).
- **Compaction/reload откладываются на время copy** — `Table.compact()` и
  `reloadFromStorage()` пропускаются, пока журнал прикреплён (сдвиг индексов
  сломал бы replay); VACUUM повторит попытку после завершения. Физическое
  `removeRow` во время copy поддерживается (событие REMOVE), но его
  конкурентность с другими removeRow не синхронизирована — pre-existing
  отсутствие блокировок в `removeRow`.
- **Batch-DML и DROP TABLE заблокированы во время copy** — `END BATCH`
  (copy-on-write публикация заменила бы таблицу под журнал) и `DROP TABLE`
  на таблице с активным copy отклоняются с ошибкой; дождитесь завершения
  или отмените copy.
- **Отмена доступна только через API** — `Database.cancelAlter(table)`;
  SQL `ALTER ROLLBACK` не реализован. Отмена во время финализации может
  прийти слишком поздно (copy успеет завершиться — это не ошибка, статус
  COMPLETED). Rollback до finalize гарантирует: схема, версии, данные не
  изменены, shadow отбрасывается.
- **Индексы не перестраиваются при swap** — layout shadow-таблицы
  позиционно-идентичен боевой (baseline + те же мутации), поэтому записи
  индексов остаются валидными; это верно, пока во время copy не происходят
  операции, смещающие индексы иным способом (сам CREATE INDEX во время copy
  допустим — его результат обслуживается обычным путём).
- **Crash-семантика** — swap (in-memory) и запись каталога/данных
  разделены: crash между install и persist означает «ALTER не произошёл»
  при старте (каталог + файлы данных не тронуты); промежуточного состояния
  «новый каталог + старые данные» не бывает: данные пишутся первыми,
  каталог последним.
- **Масштаб тестов** — acceptance-критерий «10M строк» отмасштабирован до
  20k строк (бюджет fast-сьюта; проверяются блокировка писателей и
  целостность swap, не абсолютный размер — precedent: prompt4 #37).
- **`ALGORITHM=INPLACE` выполняется** — с шага 3 (prompt4 #39) INPLACE
  исполняется (metadata-only для ADD, tombstone для DROP); неизвестные токены
  ALGORITHM → syntax error. Для COPY-пути токен LOCK принимается, но
  ограничения LOCK действуют только на INPLACE-выполнение (см. §19).

**Workaround:**
- прогресс: `ALTER STATUS` (TABLE_NAME, STATE, PROGRESS_PERCENT,
  ROWS_COPIED/ROWS_TOTAL, BARRIER_WAIT_MS, MESSAGE);
- отмена: `Database.cancelAlter(<table>)` до состояния COMPLETED;
- тестовые настройки скорости copy: `-Dalter.copy.batch.size=1000
  -Dalter.copy.batch.sleep.ms=1`, таймаут барьера:
  `-Dalter.copy.gate.timeout.ms=10000`.

**Ключи конфигурации (system properties):** `alter.copy.batch.size`
(default: 2048), `alter.copy.batch.sleep.ms` (default: 0),
`alter.copy.gate.timeout.ms` (default: 10000); `schema.old.version.timeout.min`
(default: 10, наследуется из шага 1).
## §19 Online ALTER TABLE ALGORITHM=INPLACE + LOCK (Prompt4 #39, шаг 3/3)

**Ограничения текущей реализации (R3-010 step 3/3):**

- **LOCK — advisory-гейты на окно statement** — `LOCK=SHARED` блокирует DML
  (`awaitAlterWritersUnblocked` в addRow/updateRowInPlace/removeRow/markDeleted/
  markDelete/addRowWithMVCC), `LOCK=EXCLUSIVE` дополнительно блокирует SELECT
  (`awaitAlterReadersUnblocked` в execute/executeStreaming). Окно гейта =
  время самой metadata-операции (микросекунды) + тестовый хук
  `alter.inplace.hold.ms`; таймаут ожидания — `alter.copy.gate.timeout.ms`
  (10s, по истечении `DieselException`, а не вечный hang). Писатель, уже
  прошедший проверку до выставления гейта, завершит свою мутацию — гейт не
  является мьютексом вокруг отдельных DML. Для `ALGORITHM=COPY` токен LOCK
  парсится и принимается, но не влияет на исполнение (барьер шага #38 —
  единственный регулятор).
- **Физические ключи dropped-колонки живут до strip** — после INPLACE DROP
  row-мапы ещё содержат ключ; `SELECT *` скрывает его через hidden-set
  (`Table.droppedColumns`), явные проекции ведут себя как отсутствующая
  колонка, WHERE отклоняется на парсе («Unknown column» — валидация по
  схеме). Физический strip выполняется фоновым `compact()` (submit на
  alter-executor после statement; vacuum/saveToFile — резерв). Strip
  заменяет ссылки на row-мапы (не мутирует их), поэтому снапшоты читателей
  не ломаются. Hidden-set при этом **не очищается** компактом: MVCC
  pre-images и релоад из устаревшего файла могут ре-материализовать ключ —
  набор защищает до пере-`ADD COLUMN` того же имени (его и очищает) или
  закрытия таблицы; цена — один set-lookup на ключ в `SELECT *`.
- **Цепочка форматов `.table` (текущий: `CURRENT_FORMAT_VERSION = 11`)** —
  версионированные tail-блоки добавляются по фичам: v4 набор
  dropped-колонок, v5 collation-мапа, v9 NOT NULL/DEFAULT, v10
  constraint-name-алиасы (всё пишется в `Table.writeObject`). Старые файлы
  (v1–v8) читаются (отсутствующие блоки десериализуются пустыми), но файлы,
  записанные более новой версией движка, **нечитаемы старыми версиями**
  (forward compat отсутствует; downgrade старой версией откатится на
  пустую таблицу через catch-loadFromFile). Прочие файлы (CSV)
  переписываются штатным persist-путём (`markAlterPersistDirty` +
  flusher).
- **DROP COLUMN с индексом** — INPLACE не поддерживается (колонка не
  переписывается, индекс не перестроить) → fallback на `ALGORITHM=COPY` с
  warning в ответе и в логе (WARNING); индекс снимается в finalize-окне
  копии. Откат копии (`cancelAlter`) индекс не трогает — полный rollback.
- **DROP запрещён для PK и clustered-колонки** — `DieselException`; ALTER
  DROP неизвестной колонки → `ColumnNotFoundException`.
- **INPLACE не регистрируется в ALTER STATUS** — операции инстантны и не
  создают фоновых job'ов (как DEFAULT-ADD из шага 1); `ALTER STATUS`
  отражает только COPY-пути.
- **Пере-ADD колонки после DROP** — снимает пометку скрытия; новые значения
  записываются, но старые row-мапы, ещё не stripнутые к моменту пере-ADD,
  сохраняют прежние ключи (strip-задание, прочитавшее пустой set, пропускает
  вырезание — семантически верно: колонка снова легальна).
- **Масштаб тестов** — «10M строк» отмасштабирован до 20k (бюджет fast-сьюта
  и 512m heap; проверяются metadata-стоимость и консистентность, не абсолютный
  размер — precedent: prompt4 #37/#38). OnlineAlterTest: 2k строк + пейсинг
  readers/writer (tight-loop вариант OOMил 512m heap на 4-ядерной машине).

**Workaround / тестовые ключи:**
- расширение окна гейта для наблюдаемости: `-Dalter.inplace.hold.ms=600`;
- таймаут гейта: `-Dalter.copy.gate.timeout.ms` (наследуется из §18).

**Ключи конфигурации (system properties):** `alter.inplace.hold.ms`
(default: 0 — без задержки), `alter.copy.gate.timeout.ms` (default: 10000,
общий с §18).

## §20 COLLATE CASE_INSENSITIVE + регистр строковых литералов (Prompt4 #49, 2026-10-30)

Со счёта 3 (R3-013c): строковые литералы сохраняют оригинальный регистр
(включая JOIN ON — residual-фикс через quote-aware нормализацию), сравнения
case-sensitive по умолчанию, опционально `COLLATE CASE_INSENSITIVE` на
STRING-колонке (равенство `=`/`!=`/`IN` в SELECT/UPDATE/DELETE), legacy-режим
`compat.uppercase.string.literals` (default false).

**Ограничения осознанные (вне скоупа #49, согласовано):**
- **COLLATE покрывает только равенство** (`=`, `!=`, `IN`). Операторы
  упорядочивания (`<`, `>`, `<=`, `>=`), `ORDER BY`, `GROUP BY`, `HAVING` и
  `LIKE` на CI-колонках остаются case-sensitive (сравнения идут через
  `Comparable.compareTo` / regex без `CASE_INSENSITIVE`-флага).
- **Индексы на CI-колонках запрещены**: `CREATE INDEX`/`CREATE HASH INDEX`/
  composite с CI-колонкой бросают IllegalArgumentException (ключи индекса
  упорядочиваются case-sensitive natural-порядком — индексная выборка
  молча теряла бы строки). Авто-индексирование (§7) CI-колонку молча
  пропускает (FINE-лог).
- **COLLATE + PRIMARY KEY отклоняется на парсере** (clustered-ключи не могут
  не согласовываться с семантикой сравнения).
- **Avro pushdown** — бинарный предикат не знает о collations: таблица с
  любой CI-колонкой при наличии WHERE обходит pushdown (in-memory scan
  применяет CI-aware eval). Незаметно на дефолтных таблицах.
- **COLLATE только на уровне колонки при CREATE TABLE** — ALTER TABLE
  не добавляет/не меняет collation (нет синтаксиса).
- **Формат .table v5**: collation-мапа пишется хвостом после v4-блока
  (droppedColumns). Файлы v5 нечитаемы старыми бинарниками (CURRENT
  FORMAT_VERSION guard, как v4→v3); downgrade старой версией откатится на
  пустую таблицу через catch-loadFromFile (прецедент v4).

**Ключи конфигурации:** `compat.uppercase.string.literals` (default false;
sysprop `-Dcompat.uppercase.string.literals=true` или config.properties;
sysprop-first). С compat=true литералы упираются в UPPER на parse-time
(INSERT хранит 'NAME2', обе стороны сравнения апперкасится — case-blind,
старое поведение до #49).

## §21 Multi-page catalog support (Prompt 10, 2026-11-21)

**Multi-page catalog implementation removes the ~40-table limit and enables page-backed catalog in production:**

- **Catalog format v1 (JSON array in page 0)** — for small catalogs (≤40 tables), uses JSON array serialization in page 0 for backward compatibility;
- **Catalog format v2 (binary header + chunk pages)** — for large catalogs (>40 tables), uses binary header "DSC2" in page 0 + additional chunk pages for table metadata;
- **CRC32C validation** — all catalog pages include CRC32C checksums for crash consistency;
- **Automatic format detection** — catalog automatically detects and loads from v1 or v2 format on startup;
- **Schema version restoration** — schema versions are persisted and restored on database restart through `SchemaVersionRegistry.restoreTo()` method;
- **Page-backed catalog включён в проде по умолчанию** — `Database()` и `Database(String dataDir)` сами вызывают `createPageManager()` (создаёт `data/pages.db`, 100 страниц) и `setCatalogPageManager(pageManager)`, который строит `new CatalogTable(pageManager)` и грузит каталог с диска. Fallback на heap-only (`CatalogTable(null)`) происходит только если `createPageManager()` бросил `IOException` (нет места на диске / нет прав) — это обрабатывается в `try/catch` и логируется как WARN.

**Current limitations:**
- **Catalog directory change requires rebind** — `setDataDir()` must rebind catalog if page file path changes (реализовано в `Database.setDataDir`: останавливает page flusher/scrubber, создаёт новый PageManager в новой локации и перевязывает каталог);
- **Schema version persistence** — `Table.schemaVersions` is transient; full schema version history is restored but in-memory state is reset;
- **ALTER TABLE persistence** — `alterAddedColumns` markers are not persisted across restarts (lost on crash recovery).

**Configuration and usage:**
- **PageManager integration** — `Database` constructors use page-backed catalog by default, `close()` properly closes PageManager;
- **Catalog page ID** — `CATALOG_PAGE_ID = PageId(0,1,0)` (fixed page location for catalog);
- **Fallback behavior** — 100+ test files using `new Database()` without `setDataDir()` work with fallback mechanism;
- **Test coverage** — `CatalogMultiPageTest`, `ProductionCatalogRestartTest`, `CatalogFallbackTest` provide comprehensive test coverage.

**Key implementation files:**
- `diesel/storage/page/CatalogTable.java` — Multi-page format implementation (v1/v2 discrimination, binary header, chunk pages, CRC32C);
- `diesel/Database.java` — Page-backed catalog integration, setDataDir rebind, close() updates;
- `diesel/schema/SchemaVersionRegistry.java` — Schema version restoration (WP3) - added restoreTo() method.

**Migration path:**
- **Phase 1 (done)** — Multi-page format implementation and testing;
- **Phase 2 (done)** — Enable page-backed catalog by default in production (`Database()`/`Database(dataDir)` автоматически создают PageManager и привязывают его к каталогу);
- **Phase 3 (всё ещё TODO, проверено 2026-12-20)** — Завершить персистентность версий схем и ALTER TABLE: `Table.schemaVersions` и `alterAddedColumns` всё ещё `transient`. Из каталога восстанавливается только *текущий* номер версии схемы (создаётся заново как единственная запись); полная история версий не персистится, а после рестарта INSERT, опускающий ALTER-добавленную колонку, бросает `Missing value for column`, пока колонку не пере-ALTER-ить. Сама сериализация `.table` — на формате v11 (см. §19).

---

## 22. Outer join исполняется только в памяти (без spill)

**Ограничение.** Partitioned (grace) hash join со spill-to-disk покрывает
только inner equi-join путь (пороги `max.inmemory.rows` /
`max.hash.table.size.mb` в `SelectQuery`). `LEFT`, `RIGHT` и `FULL OUTER
JOIN` всегда исполняются in-memory outer-join исполнителем: обе стороны
полностью материализуются через `getLiveRows()`, несматчеванные строки
отслеживаются по identity, проверка размера и партиционирование
отсутствуют. Streaming для outer join отключён.

**Следствие:** большой outer join (например, 1M x 1M строк) может
переполнить heap, хотя эквивалентный inner join успешно spill-ил бы;
пиковая память пропорциональна сумме живых строк обеих таблиц.

**Workaround:**
- предварительно фильтруйте обе стороны `WHERE`-ами до outer join;
- держите входы outer join в рамках heap-бюджета (`-Xmx4g` для тяжёлых
  join'ов);
- если нужны только сматчеванные строки — используйте inner join и верните
  spill-путь.

## 23. LATERAL / APPLY: нет вариантов LEFT/RIGHT LATERAL

**Ограничение.** Коррелированные подзапросы во FROM поддерживаются как
`CROSS JOIN LATERAL`, `INNER JOIN LATERAL`, `CROSS APPLY` и `OUTER APPLY`
(prompt4 #83/#84; OUTER APPLY сохраняет одну строку с NULL-заполнением для
outer-строк без inner-строк). Синтаксис **`LEFT LATERAL` / `RIGHT LATERAL`
не реализован** — ни один тип join его не несёт; streaming отключён для
всех lateral/apply запросов (внутренний SQL исполняется заново на каждую
outer-строку через nested-loop переписывание).

**Workaround:** используйте `CROSS APPLY` для «оставлять outer-строки без
совпадений» вместо отсутствующего `LEFT LATERAL`; явный `OUTER APPLY`
покрывает случай NULL-заполнения.

## 24. Рекурсивный CTE: материализация и лимит итераций

**Ограничение.** `WITH RECURSIVE` вычисляется pull-based итератором
(`RecursiveCteIterator`), но SQL-путь исполнения всё ещё **полностью
материализует финальную виртуальную таблицу в памяти**
(`CommonTableExpression.materializeRecursive`) — гарантия ограниченного
heap действует для итератора только при его прямом потреблении. Итерации
ограничены `cte.recursive.max.iterations` (дефолт 1000); при достижении
лимита пишется warning и возвращаются собранные к этому моменту строки
(без ошибки). `UNION` дедуплицирует, `UNION ALL` — нет; случайный цикл под
`UNION ALL` завершится только на лимите.

**Workaround:** поднимайте `cte.recursive.max.iterations` для легитимно
глубоких иерархий; предпочитайте `UNION` (дедупликацию) при возможных
циклах; ограничивайте выборку `WHERE`/`LIMIT` на потребляющем запросе.

## 25. Backup/Restore: logical dump — заглушка, physical checkpoint LSN захардкожен

**Ограничение.** В подсистеме резервного копирования две заглушки:

- `diesel/backup/LogicalDump.execute()` пишет только заголовок-комментарий —
  `-- This is a placeholder dump implementation / Full implementation will
  be added later`. SQL-уровня dump/restore (LogicalRestore) не экспортирует
  ни схему, ни строки; четыре значения `DumpFormat` (SQL/CSV/JSONL/AVRO)
  принимаются, но не используются;
- `diesel/backup/PhysicalBackup.triggerCheckpoint()` не выполняет
  настоящий checkpoint — требует уже существующего `checkpoint.json` в
  каталоге БД и возвращает захардкоженный placeholder LSN `1000L`;
  координаты backup/restore поэтому приблизительны.

**Workaround:** полагайтесь на page-level physical backup (копирование
файлов с checksum/manifest) плюс PITR
(`diesel/recovery/PointInTimeRecovery`, `DieselRestore --pitr`) вместо
`LogicalDump`; запускайте checkpoint явно перед `PhysicalBackup`, чтобы
`checkpoint.json` существовал. Для логического экспорта используйте
`COPY TO` / дампами на стороне клиента.

## 26. Пробелы SQL-слоя (не реализовано)

Проверено по коду на 3.6.58. Следующие конструкции в стиле PostgreSQL
парсером нигде не принимаются (нет ни ключевого слова, ни исполнителя):

- **Stored procedures** — `CREATE FUNCTION` (stored-функции, включая
  table-returning) существует в `diesel/function/`, но `CREATE PROCEDURE`
  с OUT-параметрами и `CALL` — нет;
- **`MERGE INTO`** — не реализован; используйте `INSERT ... ON CONFLICT`
  (цель по колонкам или named-constraint) либо явные UPDATE/DELETE;
- **Квантифицированные подзапросы `ANY/ALL/SOME`** — не реализованы;
  используйте `EXISTS` / `IN` / скалярные сравнения;
- **Plain `JSON` тип** — существует только `JSONB` (бинарный + GIN-индекс);
  текст-сохраняющего JSON-типа колонок нет;
- **Агрегатные функции** — только `COUNT/MIN/MAX/AVG/SUM` (плюс window-
  варианты и `COUNT(DISTINCT)`); нет `STDDEV/VARIANCE/MEDIAN/STRING_AGG/
  ARRAY_AGG/GROUP_CONCAT`;
- **Vector search** — SIMD vectorized *execution* существует
  (`diesel/executor/vectorized`, `parallel_scan`/`parallel_aggregation`),
  но нет embedding/HNSW векторного индекса и similarity-поиска
  `ORDER BY embedding <=>`.

**Workaround:** эмулируйте агрегаты на клиенте или через stored-функции;
выражайте логику MERGE через `ON CONFLICT`-UPSERT'ы; для JSON-нагрузок
используйте JSONB.

## 27. Кэш результатов SELECT

**Ограничение.** Результаты `SELECT` кэшируются с TTL/LRU (prompt4 #154;
`FLUSH CACHE`, счётчики в EXPLAIN). Инвалидация крупнозернистая: по таблице
при DML и полная при DDL/ANALYZE (`invalidateCaches`), плюс
version-guard-инвалидация при применении на replication standby (3.6.51).
Строчной (row-level) инвалидации нет, а данные, изменённые вне движка
(прямая перезапись файлов CSV/JSONL внешними инструментами), не
инвалидируют кэш до истечения TTL. В perf-бенчмарк профиле кэш отключён,
чтобы не искажать измерения.

**Workaround:** после изменения файлов таблицы извне (или перезагрузки
таблицы) выполняйте `FLUSH CACHE` или дождитесь TTL; для строгой
read-after-write согласованности при внешних мутациях предпочитайте DML
через движок — он инвалидирует затронутую таблицу автоматически.
