# DieselDB — Типы данных: статус, сравнение с СУБД, дорожная карта

Актуально на декабрь 2026. Источники: `diesel/SqlKeywords.java:256-277`,
`diesel/QueryParser.java#resolveColumnJavaType` (строки 4895-4925),
`diesel/QueryParser.java#parseColumnDefinition` (строки 4660-4705),
`diesel/types/*`, `diesel/AlterTableAddColumnQuery.java:178-205`,
`diesel/function/FunctionTypes.java`, `diesel/storage/avro/AvroTypeMapper.java`.

---

## 1. Реализованные типы

| SQL-имя | Java-класс | Заметки / пробелы |
|---|---|---|
| `STRING` | `String` | Переменная длина без ограничения. **Нет `VARCHAR(n)`/`CHAR(n)` с валидацией длины.** `COLLATE CASE_INSENSITIVE` поддерживается (`QueryParser.java:4818`). |
| `CHAR` | `Character` | Это **1 символ**, а не `CHAR(n)` фиксированной длины — частая ловушка совместимости. |
| `INTEGER` | `Integer` | Алиас `INT` работает только в сигнатурах функций (`QueryParser.java:4145`), не в `CREATE TABLE`. |
| `LONG` | `Long` | Алиас `BIGINT` — только в функциях. Есть нестандартный `LONG_SEQUENCE` (колонки-последовательности, `QueryParser.java:4871`). |
| `SHORT` | `Short` | Алиас `SMALLINT` отсутствует. |
| `BYTE` | `Byte` | Самый узкий целочисленный тип; алиас `TINYINT` отсутствует. |
| `DECIMAL` / `BIGDECIMAL` | `BigDecimal` | **`(p,s)` игнорируется** — `p,s` отбрасываются в `parseColumnDefinition` (`QueryParser.java:4672-4675`); хранится любая scale. Precision учитывается только в decimal→long конверсии (`QueryParser.java:6419`). |
| `FLOAT` | `Float` | Алиас `REAL` отсутствует. |
| `DOUBLE` | `Double` | Алиас `DOUBLE PRECISION` отсутствует. |
| `BOOLEAN` | `Boolean` | Есть 3VL (`ThreeValuedLogic.java`) и коэрсинг boolean↔integer (`QueryParser.java:8186`). |
| `DATE` | `LocalDate` | Без TZ — ок. |
| `DATETIME` / `DATETIME_MS` | `LocalDateTime` | Миллисекунды; **нет наносекунд (мкс), нет TIME ZONE, нет отдельного `TIME`.** |
| `INTERVAL` | `IntervalType` (record `months + nanos`) | Полноценный PG-style: единицы от microseconds до years (`IntervalType.java:22-77`), календарная арифметика. Нет Oracle-синтаксиса `INTERVAL YEAR TO MONTH` / `DAY TO SECOND` и `justify_*` функций. |
| `UUID` | `UUID` | Avro: string + uuid logical type (`AvroTypeMapper.java`). |
| `JSONB` | `JsonbType` + `JsonbValue` | Бинарный JSON с gin-индексами, предикатами `@>`, `&&` и т.д. **Нет текстового `JSON`** как отдельного типа. |
| `ARRAY` | `ArrayType` (`List`) | PG-литералы `{1,2,3}`/`[...]`, глубина `T[][]`, элементы ограничены скалярами (`ArrayType.java:42-54`); gin-индекс по элементам (`ArrayGinIndex.java`). |
| `ENUM` | `EnumType` | Через `CREATE TYPE ... AS ENUM` (`CreateTypeQuery.java`, `Database.hasEnumType:4831`). Нет `Enum8/16` (CH) и `SET` (MySQL). |
| `INET` | `InetType` | Нет алиасов `IPv4`/`IPv6` (ClickHouse). |
| `CIDR` | `CidrType` | — |
| `BIT` | `BitType` | Фиксированная ширина `BIT(n)` регистрируется (`Table.registerBitWidth`, `QueryParser.java:4665`). |
| `BIT VARYING` / `VARBIT` | `BitVaryingType` | `VARBIT(n)` тоже парсится. |
| — | `byte[]` | **Бинарный тип без SQL-имени**: принимается только внутри `ALTER TABLE ADD COLUMN` (`AlterTableAddColumnQuery.java:200`); в `CREATE TABLE` недостижим. |

**Служебное:** `NOT NULL` (именованные констрейнты), `DEFAULT` (без подзапросов),
`PRIMARY KEY`, `SEQUENCE`-колонки, `COLLATE` — есть; `CREATE DOMAIN` и
composite types — нет.

---

## 2. Матрица сравнения с PG / MySQL / MSSQL / Oracle / ClickHouse

### PostgreSQL — чего нет
`TIME`, `TIMETZ`, `TIMESTAMP WITH TIME ZONE` (`TIMESTAMPTZ`), `TIMESTAMP(6)`,
`JSON` (текстовый), `XML`, `MONEY`, `BYTEA`, `SERIAL`/`BIGSERIAL`/`SMALLSERIAL`
(есть только нестандартные `*_SEQUENCE`), алиасы `NUMERIC`, `REAL`,
`DOUBLE PRECISION`, `INT2/4/8`, `CHAR(n)`/`VARCHAR(n)` с длиной, геометрия
(`POINT`, `LINE`, `LSEG`, `BOX`, `PATH`, `POLYGON`, `CIRCLE`), `RANGE`/
`MULTIRANGE`, `MACADDR`/`MACADDR8`, `PG_LSN`, `TSVECTOR`/`TSQUERY` (FTS-индексы
есть, но типов нет), `OID`, `CREATE DOMAIN`, composite types, `NOT`-алиасы
`BOOL`/`INT8` и пр. (частично: `BOOL`, `BIGINT` принимаются в `ArrayType.elementClass`).

### MySQL — чего нет
`TINYINT`, `MEDIUMINT`, все `UNSIGNED`-варианты, `ZEROFILL`, `YEAR`, `TIME`,
`TIMESTAMP`, `DATETIME(fsp)` с дробной точностью, `VARCHAR(n)`/`CHAR(n)` в
таблицах, `TINYTEXT`/`MEDIUMTEXT`/`LONGTEXT`, `TINYBLOB`/`BLOB`/`LONGBLOB`,
`BINARY`/`VARBINARY`, `SET`, геометрия (`GEOMETRY`, `POINT`, `LINESTRING`, …).

### MSSQL — чего нет
`TINYINT`, `SMALLINT` (внутренний SHORT есть, SQL-имени нет), `MONEY`,
`SMALLMONEY`, `SMALLDATETIME`, `DATETIME2`, `DATETIMEOFFSET`, `TIME`,
`CHAR(n)`/`NCHAR`/`VARCHAR(n)`/`NVARCHAR`/`TEXT`/`NTEXT`, `BINARY`/`VARBINARY`/
`IMAGE`, `XML`, `SQL_VARIANT`, `HIERARCHYID`, `GEOGRAPHY`/`GEOMETRY`,
`ROWVERSION`/`TIMESTAMP` (rowversion), `UNIQUEIDENTIFIER` (=UUID есть).

### Oracle — чего нет
`NUMBER(p,s)` (DECIMAL есть, но precision не enforced), `BINARY_FLOAT`/
`BINARY_DOUBLE`, `VARCHAR2`/`NVARCHAR2`, `CLOB`/`NCLOB`/`BLOB`/`BFILE`,
`RAW`/`LONG RAW`, `LONG`, `TIMESTAMP WITH [LOCAL] TIME ZONE`,
`INTERVAL YEAR TO MONTH` / `INTERVAL DAY TO SECOND` (есть общий INTERVAL),
`ROWID`/`UROWID`, `XMLTYPE`, `SDO_GEOMETRY`.

### ClickHouse — чего нет
`UInt8/16/32/64/128/256` (беззнаковых нет вовсе), `Int128/256`,
`Decimal32/64/128/256` (точность `(p,s)` не фиксирована), `FixedString(N)`,
`Date32`, `DateTime64` (наносекунды), `LowCardinality(T)`, `Nullable(T)`
(в DieselDB nullable — свойство колонки, а не типа), `Tuple`, `Map`, `Nested`,
`AggregateFunction`/`SimpleAggregateFunction`, `Variant`/`Dynamic`, `JSON`
(semi-structured), `IPv4`/`IPv6`, `Point`/`Ring`/`Polygon`/`MultiPolygon`.

### Общие ключевые пробелы (все 5 СУБД)
1. **Время и TZ**: `TIME`, `TIMESTAMP WITH TIME ZONE` / `DATETIMEOFFSET`;
   мкс/наносекунды.
2. **Бинарные типы**: нет SQL-имени для `byte[]` в `CREATE TABLE`
   (`BINARY`/`VARBINARY`/`BYTEA`/`BLOB`).
3. **Беззнаковые и 128/256-битные целые**.
4. **Фиксированная длина строк** `CHAR(n)`/`VARCHAR(n)` — не валидируется.
5. **`DECIMAL(p,s)`** — precision/scale не enforced.
6. **Денежные типы** (`MONEY`).
7. **XML**.
8. **Пространственные типы** (геометрия/география).
9. **Составные/словарные типы**: `MAP`, `STRUCT`/`TUPLE`, `SET`, `RANGE`,
   `Nested`, `LowCardinality`.
10. **Алиасы ANSI/вендорские имён** в `CREATE TABLE` (SMALLINT, NUMERIC, REAL,
    DOUBLE PRECISION, TEXT, TIMESTAMP, SERIAL…) — `TEXT`/`VARCHAR`/`INT`/
    `BIGINT` пока распознаются только в сигнатурах функций
    (`QueryParser.java:4142-4150`).

---

## 3. Дорожная карта (приоритеты)

Оценка сложности: **алиас** = только маппинг имён в `resolveColumnJavaType` +
`SqlKeywords`; **тип** = новый Java-класс + coercions в `InsertQuery`/`QueryParser`
(8150-8320) + сериализация (`DmlPayload` теги, `AvroTypeMapper`,
`QueryResultMessage` теги) + storage-маппинг; **рантайм** = изменения движка
(индексы, сравнение, планировщик).

### P0 — совместимость и корректность (почти бесплатно, самый большой эффект)
| Пункт | Тип работы | Где менять |
|---|---|---|
| Алиасы: `SMALLINT`→SHORT, `TINYINT`→BYTE, `BIGINT`→LONG, `INT`/`INTEGER`, `NUMERIC`→DECIMAL, `REAL`→FLOAT, `DOUBLE PRECISION`→DOUBLE, `TEXT`/`VARCHAR`→STRING, `TIMESTAMP`→DATETIME, `BOOL`→BOOLEAN, `DATETIME2`→DATETIME | алиас | `SqlKeywords`, `QueryParser.resolveColumnJavaType:4895`, `ShowCreateTableQuery` (обратный маппинг), `FunctionTypes` |
| `VARCHAR(n)` / `CHAR(n)`: валидация длины на INSERT/UPDATE (по образцу `BIT_WIDTH`-механизма `QueryParser.java:4665-4668` → `Table.registerBitWidth`) | тип (лёгкий) | `parseColumnDefinition`, `Table` (метаданные ширины), coercions |
| `DECIMAL(p,s)`: enforce precision/scale (rounding по scale, ошибка при переполнении precision) | тип (лёгкий) | `parseColumnDefinition` (сейчас `p,s` отбрасываются на 4672-4675), coercions `QueryParser.java:8283` |
| `SERIAL` / `BIGSERIAL` как сахар над `INTEGER SEQUENCE`/`LONG SEQUENCE` | алиас | `parseColumnDefinition` (SEQUENCE-логика `QueryParser.java:4871`) |

### P1 — время и бинарники (самый частый пробел во всех СУБД)
| Пункт | Тип работы | Где менять |
|---|---|---|
| `TIME` / `TIME(6)` → `LocalTime` | тип | `SqlKeywords`, `resolveColumnJavaType`, coercions, `DmlPayload` (новый тег), `AvroTypeMapper` (time-millis), `QueryResultMessage` (новый тег) |
| `TIMESTAMP WITH TIME ZONE` → `OffsetDateTime` (или `Instant`) | тип | то же + арифметика литералов (`QueryParser.java:5646`, INTERVAL-связка) |
| `TIMESTAMP(6)` — дробная точность (мкс) | тип (лёгкий) | хранить nanos; хранение сейчас мс (`DATETIME_MS`) — проверить page/Avro layouts |
| `BINARY(n)` / `VARBINARY(n)` / `BYTEA` / `BLOB` → SQL-имя для `byte[]` | тип (лёгкий) | `byte[]` уже валиден в `ALTER TABLE ADD COLUMN:200`; добавить имя, литеральный формат (hex `X'…'`/`0x…`), `DmlPayload`/Avro bytes |

### P2 — распространённые обёртки
| Пункт | Тип работы |
|---|---|
| `SET('a','b',…)` (MySQL) — bitmask как `Set<String>` | тип |
| `MONEY` — фасад над DECIMAL(19,4) | алиас+проверка scale |
| `YEAR` — фасад над SHORT с диапазоном 1901-2155 | алиас |
| `MEDIUMINT` (3 байта) → LONG | алиас |
| `IPv4`/`IPv6` → INET | алиас |
| `Enum8`/`Enum16` → ENUM | алиас |
| `Date32`/`DateTime64` → DATE/DATETIME | алиас |
| `REAL`/`DOUBLE PRECISION` (если не сделаны в P0) | алиас |

### P3 — вендор-специфичные строковые/бинарные семейства
| Пункт | Тип работы |
|---|---|
| `CLOB`/`NCLOB`/`TINYTEXT`/`MEDIUMTEXT`/`LONGTEXT`/`NTEXT` → STRING | алиасы |
| `BLOB`/`LONGBLOB`/`IMAGE`/`RAW` → VARBINARY | алиасы (после P1-бинарников) |
| `NCHAR`/`NVARCHAR`/`VARCHAR2` → CHAR/VARCHAR с длиной | алиасы |
| `XML` — строковый фасад без валидации (позже — parse/existsNode) | тип (фасад) |
| `ROWID`/`UROWID` — synthetic row id (штатные row-id уже есть в движке) | тип (фасад) |
| `MACADDR`/`MACADDR8` — фасад над STRING с валидацией | тип (лёгкий) |

### P4 — структурные / отложить (требуют рантайм-изменений)
| Пункт | Почему дорого |
|---|---|
| `MAP(K,V)` | индексы, сравнение, сериализация Avro map; новый `DmlPayload`/`QueryResultMessage` тег |
| `STRUCT`/`TUPLE` / CH `Nested` | вложенные схемы, планировщик, проекции |
| `RANGE`/`MULTIRANGE` (PG) | операторы `@>`, `&&`, exclusion constraints, GiST-аналог |
| `GEOMETRY`/`GEOGRAPHY` | spatial-предикаты, R-tree/RTree-индекс |
| `HIERARCHYID` | дерево-навигация |
| `SQL_VARIANT` / `Variant` / `Dynamic` | ломает статическую типизацию coercions |
| `UInt128/256`, `Int128/256` | новая арифметика вне long-пути (сейчас всё на Java-примитивах) |
| `CREATE DOMAIN`, composite types (`CREATE TYPE … AS (…)`) | компиляция домена в проверяемый констрейнт |
| `LowCardinality(T)` | по сути метрика хранения, не тип — решить на уровне storage |
| `TSVECTOR`/`TSQUERY` | FTS-индексы уже есть; нужны только представление в SQL |

---

## 4. Чек-лист «добавить новый тип» (для каждого пункта)

1. `SqlKeywords` — константа `TYPE_*`.
2. `QueryParser.resolveColumnJavaType` (4895) — Java-класс (+ модификаторы
   `(p,s)`/`n` в `parseColumnDefinition`).
3. Coercions/валидация литералов: `QueryParser` 8150-8320, `InsertQuery`
   (BOOLEAN/BIGDECIMAL блоки), `DefaultExpressionEvaluator`.
4. Провайд: `QueryParser` 5777 (DECIMAL-ветка CAST-литералов), CAST-поддержка
   6909-6911, 8203-8230.
5. WAL/сериализация: `wal/DmlPayload` (теги 44-50), `net/messages/QueryResultMessage`
   (теги 52-56), wire-формат `LegacyProtocolAdapter` при необходимости.
6. Storage-маппинг: `storage/avro/AvroTypeMapper` (61+), `SchemaEvolutionManager`,
   `ShowCreateTableQuery` (обратное имя типа), `AdminUiSupport.sqlType`.
7. Индексы (если сравнимый): `BTreeIndex`/`HashIndex` ключи, `SubqueryParser`
   1637 (типовая проверка литералов).
8. Тесты: `@StorageType`-независимый класс + строка в `scripts/tia-mapping.txt`.

---

## 5. Открытые вопросы (для решения мейнтейнера)

- `Nullable(T)`: сделать ли nullable явным типом (CH-стиль) или оставить
  свойство колонки (текущее)? Текущее проще и совместимо с PG.
- `TIMESTAMP WITH TIME ZONE`: `OffsetDateTime` (хранит offset) или `Instant`
  (UTC, как PG timestamptz)? Для JDBC-драйвера естественнее `OffsetDateTime`.
- Хранить ли `DATETIME` в наносекундах — это меняет page-format/Avro layout
  (`timestamp-millis` → `timestamp-nanos`), потребуется миграция schema
  (`SchemaEvolutionManager`).
