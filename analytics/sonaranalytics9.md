# SonarQube Analytics Report - DieselDB (Pareto Analysis)

**Дата анализа:** 2026-12-22
**Проект:** dieseldb
**Источник данных:** sonar9.md (SonarQube 10.7.0.96327, SonarScanner CLI 6.2.1.4610, скан 2026-12-22 17:45)
**Масштаб:** 3,258 открытых проблем в **155 правилах** (BLOCKER 4 / CRITICAL 20 / MAJOR 73 / MINOR 51 / INFO 7)

---

## 📊 Executive Summary

| Метрика | Значение |
|---------|----------|
| Всего правил с проблемами | 155 (все детализированы ниже) |
| Общее количество проблем | 3,258 |
| Из них BUG / CODE_SMELL | 234 / 3,024 |
| Файлов с проблемами | 601 (main: 449, tests: 152) |
| Проблем в main / tests | 2,914 / 344 |
| Lines of Code (ncloc) | 122,694 |
| Файлов (main, Sonar) | 843 |
| Классов / функций | 1,334 / 10,467 |
| Duplicated Lines Density | 3.3% |
| Comment Lines Density | 15.7% |
| Test Coverage | 0.0% |
| Tests | 1,611 |
| Complexity / Cognitive Complexity | 31,633 / 26,816 |
| Remediation Effort | 33,993 мин (566.6 ч), debt ratio 0.9% |
| Ratings | Reliability E (234 BUG), Security A (0 vulnerabilities), Maintainability A |
| Security Hotspots | 159 (0 reviewed) |
| Quality Gate | **OK** (0 условий оценено — первый анализ на инстансе) |

**Динамика относительно sonar8:** problems 964 → 3,258 (+238%), ncloc 40,723 → 122,694 (+201%), main-файлы 177 → 843 (+376%), тесты 1,198 → 1,611 (+34.5%). Детальная таблица — в конце отчёта.

---

## 🎯 Принцип Парето: 20% усилий дают 80% результата

### Правила, закрывающие 80% проблем (34 правила из 155 → 2,625 из 3,258, 80.6%)

| # | Правило | Проблем | Severity | Type | Что исправляет | Effort | Накопительно |
|---|---------|---------|----------|------|----------------|--------|--------------|
| 1 | java:S3776 | 332 | CRITICAL | CODE_SMELL | Cognitive Complexity of methods should not be too high | Высокий | 332 (10.2%) |
| 2 | java:S1192 | 271 | CRITICAL | CODE_SMELL | String literals should not be duplicated | Средний | 603 (18.5%) |
| 3 | java:S106 | 256 | MAJOR | CODE_SMELL | Standard outputs should not be used directly to log anything | Низкий | 859 (26.4%) |
| 4 | java:S5869 | 178 | MAJOR | CODE_SMELL | Character classes in regular expressions should not contain the same character twice | Низкий | 1,037 (31.8%) |
| 5 | java:S2925 | 119 | MAJOR | CODE_SMELL | "Thread.sleep" should not be used in tests | Средний | 1,156 (35.5%) |
| 6 | java:S135 | 102 | MINOR | CODE_SMELL | Loops should not contain more than a single "break" or "continue" statement | Средний | 1,258 (38.6%) |
| 7 | java:S6206 | 95 | MAJOR | CODE_SMELL | Records should be used instead of ordinary classes when representing immutable data structure | Средний | 1,353 (41.5%) |
| 8 | java:S1068 | 91 | MAJOR | CODE_SMELL | Unused "private" fields should be removed | Низкий | 1,444 (44.3%) |
| 9 | java:S1481 | 79 | MINOR | CODE_SMELL | Unused local variables should be removed | Низкий | 1,523 (46.7%) |
| 10 | java:S3077 | 78 | MINOR | BUG | Non-primitive fields should not be "volatile" | Средний | 1,601 (49.1%) |
| 11 | java:S1168 | 77 | MAJOR | CODE_SMELL | Empty arrays and collections should be returned instead of null | Низкий | 1,678 (51.5%) |
| 12 | java:S127 | 74 | MAJOR | CODE_SMELL | "for" loop stop conditions should be invariant | Низкий | 1,752 (53.8%) |
| 13 | java:S1128 | 73 | MINOR | CODE_SMELL | Unnecessary imports should be removed | Низкий | 1,825 (56.0%) |
| 14 | java:S1854 | 72 | MAJOR | CODE_SMELL | Unused assignments should be removed | Низкий | 1,897 (58.2%) |
| 15 | java:S1172 | 70 | MAJOR | CODE_SMELL | Unused method parameters should be removed | Низкий | 1,967 (60.4%) |
| 16 | java:S6213 | 69 | MAJOR | CODE_SMELL | Restricted Identifiers should not be used as Identifiers | Низкий | 2,036 (62.5%) |
| 17 | java:S107 | 51 | MAJOR | CODE_SMELL | Methods should not have too many parameters | Средний | 2,087 (64.1%) |
| 18 | java:S1141 | 38 | MAJOR | CODE_SMELL | Try-catch blocks should not be nested | Низкий | 2,125 (65.2%) |
| 19 | java:S3358 | 38 | MAJOR | CODE_SMELL | Ternary operators should not be nested | Низкий | 2,163 (66.4%) |
| 20 | java:S5843 | 37 | MAJOR | CODE_SMELL | Regular expressions should not be too complicated | Средний | 2,200 (67.5%) |
| 21 | java:S1905 | 36 | MINOR | CODE_SMELL | Redundant casts should not be used | Низкий | 2,236 (68.6%) |
| 22 | java:S1117 | 35 | MAJOR | CODE_SMELL | Local variables should not shadow class fields | Низкий | 2,271 (69.7%) |
| 23 | java:S6353 | 35 | MINOR | CODE_SMELL | Regular expression quantifiers and character classes should be used concisely | Низкий | 2,306 (70.8%) |
| 24 | java:S6539 | 35 | INFO | CODE_SMELL | Classes should not depend on an excessive number of classes (aka Monster Class) | Высокий | 2,341 (71.9%) |
| 25 | java:S112 | 32 | MAJOR | CODE_SMELL | Generic exceptions should never be thrown | Низкий | 2,373 (72.8%) |
| 26 | java:S1130 | 32 | MINOR | CODE_SMELL | Exceptions in "throws" clauses should not be superfluous | Низкий | 2,405 (73.8%) |
| 27 | java:S6201 | 32 | MINOR | CODE_SMELL | Pattern Matching for "instanceof" operator should be used instead of simple "instanceof" + cast | Низкий | 2,437 (74.8%) |
| 28 | java:S2259 | 31 | MAJOR | BUG | Null pointers should not be dereferenced | Низкий | 2,468 (75.8%) |
| 29 | java:S1948 | 30 | CRITICAL | CODE_SMELL | Fields in a "Serializable" class should either be transient or serializable | Средний | 2,498 (76.7%) |
| 30 | java:S1144 | 26 | MAJOR | CODE_SMELL | Unused "private" methods should be removed | Низкий | 2,524 (77.5%) |
| 31 | java:S125 | 26 | MAJOR | CODE_SMELL | Sections of code should not be commented out | Низкий | 2,550 (78.3%) |
| 32 | java:S3400 | 26 | MINOR | CODE_SMELL | Methods should not return constants | Низкий | 2,576 (79.1%) |
| 33 | java:S1450 | 25 | MINOR | CODE_SMELL | Private fields only used as local variables in methods should become local variables | Средний | 2,601 (79.8%) |
| 34 | java:S6397 | 24 | MAJOR | CODE_SMELL | Character classes in regular expressions should not contain only one character | Низкий | 2,625 (80.6%) |

> Остальные **121 правило** дают лишь **633 проблемы (19.4%)** — это «длинный хвост» sonar9.

### Пороговые срезы (накопительно по числу проблем)

| Правил (топ по количеству) | Проблем | % от всех |
|---|---:|---:|
| Топ-1 | 332 | 10.2% |
| Топ-2 | 603 | 18.5% |
| Топ-3 | 859 | 26.4% |
| Топ-5 | 1,156 | 35.5% |
| Топ-10 | 1,601 | 49.1% |
| Топ-15 | 1,967 | 60.4% |
| Топ-20 | 2,200 | 67.5% |
| Топ-30 | 2,524 | 77.5% |
| Топ-34 | 2,625 | 80.6% |
| Топ-40 | 2,736 | 84.0% |
| Топ-50 | 2,867 | 88.0% |
| Топ-75 | 3,079 | 94.5% |
| Топ-100 | 3,181 | 97.6% |
| Топ-125 | 3,228 | 99.1% |
| Топ-155 | 3,258 | 100.0% |

### Топ-15 правил (главные цели)

| # | Правило | Проблем | Severity | Type | Что исправляет | Накопительно |
|---|---------|---------|----------|------|----------------|--------------|
| 1 | java:S3776 | 332 | CRITICAL | CODE_SMELL | Cognitive Complexity of methods should not be too high | 332 (10.2%) |
| 2 | java:S1192 | 271 | CRITICAL | CODE_SMELL | String literals should not be duplicated | 603 (18.5%) |
| 3 | java:S106 | 256 | MAJOR | CODE_SMELL | Standard outputs should not be used directly to log anything | 859 (26.4%) |
| 4 | java:S5869 | 178 | MAJOR | CODE_SMELL | Character classes in regular expressions should not contain the same character twice | 1,037 (31.8%) |
| 5 | java:S2925 | 119 | MAJOR | CODE_SMELL | "Thread.sleep" should not be used in tests | 1,156 (35.5%) |
| 6 | java:S135 | 102 | MINOR | CODE_SMELL | Loops should not contain more than a single "break" or "continue" statement | 1,258 (38.6%) |
| 7 | java:S6206 | 95 | MAJOR | CODE_SMELL | Records should be used instead of ordinary classes when representing immutable data structure | 1,353 (41.5%) |
| 8 | java:S1068 | 91 | MAJOR | CODE_SMELL | Unused "private" fields should be removed | 1,444 (44.3%) |
| 9 | java:S1481 | 79 | MINOR | CODE_SMELL | Unused local variables should be removed | 1,523 (46.7%) |
| 10 | java:S3077 | 78 | MINOR | BUG | Non-primitive fields should not be "volatile" | 1,601 (49.1%) |
| 11 | java:S1168 | 77 | MAJOR | CODE_SMELL | Empty arrays and collections should be returned instead of null | 1,678 (51.5%) |
| 12 | java:S127 | 74 | MAJOR | CODE_SMELL | "for" loop stop conditions should be invariant | 1,752 (53.8%) |
| 13 | java:S1128 | 73 | MINOR | CODE_SMELL | Unnecessary imports should be removed | 1,825 (56.0%) |
| 14 | java:S1854 | 72 | MAJOR | CODE_SMELL | Unused assignments should be removed | 1,897 (58.2%) |
| 15 | java:S1172 | 70 | MAJOR | CODE_SMELL | Unused method parameters should be removed | 1,967 (60.4%) |

---

## 🚨 Все правила по уровню критичности (порядок исправления)

> Сортировка: BLOCKER → CRITICAL → MAJOR → MINOR → INFO; внутри уровня — по убыванию количества проблем. Накопительный % считается по всему списку 155 правил.

### 🛑 BLOCKER — 4 правила, 11 проблем (0.3%)

| # | Правило | Проблем | Type | Файлов | Что исправляет (кратко) | Effort | Как исправлять (кратко) | Накопительно |
|---|---------|---------|------|--------|--------------------------|--------|--------------------------|--------------|
| 1 | java:S2095 | 5 | BUG | 5 | Resources should be closed | Средний | Обернуть ресурс в try-with-resources (несколько ресурсов — через ; в заголовке try) | 5 (0.2%) |
| 2 | java:S1845 | 3 | CODE_SMELL | 3 | Methods and field names should not be the same or differ only by capitalization | Низкий | Переименовать метод в глагольную форму: getMagic(), computeMagic(), isMagicSet() | 8 (0.2%) |
| 3 | java:S3516 | 2 | CODE_SMELL | 2 | Methods returns should not be invariant | Средний | Удалить мёртвые ветки; если метод всегда возвращает константу — сделать void или заменить вызовы константой | 10 (0.3%) |
| 4 | java:S2189 | 1 | BUG | 1 | Loops should not be infinite | Средний | Добавить условие в while/for или break по условию | 11 (0.3%) |

### 🔥 CRITICAL — 20 правил, 684 проблемы (21.0%)

| # | Правило | Проблем | Type | Файлов | Что исправляет (кратко) | Effort | Как исправлять (кратко) | Накопительно |
|---|---------|---------|------|--------|--------------------------|--------|--------------------------|--------------|
| 5 | java:S3776 | 332 | CODE_SMELL | 139 | Cognitive Complexity of methods should not be too high | Высокий | Применить Extract Method: вынести вложенные блоки (if, for, try, switch) в приватные helper-методы с осмысленными именами | 343 (10.5%) |
| 6 | java:S1192 | 271 | CODE_SMELL | 64 | String literals should not be duplicated | Средний | Вынести литерал в private static final String в этом же классе или в общий constants-класс (например ErrorMessages, SqlKeywords) | 614 (18.8%) |
| 7 | java:S1948 | 30 | CODE_SMELL | 12 | Fields in a "Serializable" class should either be transient or serializable | Средний | Если поле — runtime-состояние (кэш, метрики, lock, stream): добавить transient и при необходимости ленивую инициализацию / readObject | 644 (19.8%) |
| 8 | java:S1452 | 10 | CODE_SMELL | 8 | Generic wildcard types should not be used in return types | Низкий | Вернуть конкретный параметризованный тип (List<T>, Collection<T>) вместо wildcard | 654 (20.1%) |
| 9 | java:S2479 | 8 | CODE_SMELL | 1 | Whitespace and control characters in literals should be explicit | Низкий | Заменить символ на явную escape-последовательность (\u00A0, \t, \r, \n) | 662 (20.3%) |
| 10 | java:S1186 | 7 | CODE_SMELL | 6 | Methods should not be empty | Низкий | Для намеренных no-op/хуков добавить комментарий // intentionally empty: reason | 669 (20.5%) |
| 11 | java:S5826 | 5 | CODE_SMELL | 3 | Methods setUp() and tearDown() should be correctly annotated starting with JUnit4 | Низкий | JUnit 5: пометить @BeforeEach/@AfterEach; JUnit 4: @Before/@After | 674 (20.7%) |
| 12 | java:S4275 | 4 | BUG | 4 | Getters and setters should access the expected fields | Низкий | Исправить ссылку на поле; для boolean — проверить пару isX()/getX() | 678 (20.8%) |
| 13 | java:S2093 | 4 | CODE_SMELL | 3 | Try-with-resources should be used | Низкий | Переписать try { ... } finally { r.close(); } в try (R r = ...) { ... } | 682 (20.9%) |
| 14 | java:S3518 | 3 | BUG | 3 | Zero should not be a possible denominator | Низкий | Проверить делитель до деления и обработать нулевой случай | 685 (21.0%) |
| 15 | java:S1143 | 1 | BUG | 1 | Jump statements should not occur in "finally" blocks | Средний | Вынести управляющий код из finally в try после очистки | 686 (21.1%) |
| 16 | java:S1175 | 1 | BUG | 1 | The signature of "finalize()" should match that of "Object.finalize()" | Низкий | Переименовать метод в осмысленное имя (cleanup/close) или удалить | 687 (21.1%) |
| 17 | java:S5994 | 1 | BUG | 1 | Regex patterns following a possessive quantifier should not always fail | Средний | Переписать шаблон: убрать конфликтующий подшаблон или заменить possessive квантификатор на жадный/ленивый | 688 (21.1%) |
| 18 | java:S1163 | 1 | CODE_SMELL | 1 | Exceptions should not be thrown in finally blocks | Средний | Перенести throw из finally в try/catch или выполнить проверку после блока очистки | 689 (21.1%) |
| 19 | java:S131 | 1 | CODE_SMELL | 1 | "switch" statements should have "default" clauses | Низкий | Добавить default: с явным поведением: throw new IllegalArgumentException(...) или осмысленный fallback + комментарий | 690 (21.2%) |
| 20 | java:S1598 | 1 | CODE_SMELL | 1 | Package declaration should match source file directory | Низкий | Переместить файл в каталог, соответствующий пакету (или исправить package под фактическое расположение) | 691 (21.2%) |
| 21 | java:S2447 | 1 | CODE_SMELL | 1 | "null" should not be returned from a "Boolean" method | Низкий | Вернуть примитив boolean или Optional<Boolean>; либо явно вернуть true/false с комментарием | 692 (21.2%) |
| 22 | java:S2692 | 1 | CODE_SMELL | 1 | "indexOf" checks should not be for positive numbers | Низкий | Заменить > 0 на >= 0 либо на contains(...)/startsWith(...) | 693 (21.3%) |
| 23 | java:S5361 | 1 | CODE_SMELL | 1 | "String#replace" should be preferred to "String#replaceAll" | Низкий | Заменить replaceAll("literal", replacement) на replace("literal", replacement) | 694 (21.3%) |
| 24 | python:S1192 | 1 | CODE_SMELL | 1 | String literals should not be duplicated | Низкий | Вынести литерал в константу модуля (MY_CONST = ...) в верхней части файла | 695 (21.3%) |

### ⚠️ MAJOR — 73 правила, 1753 проблемы (53.8%)

| # | Правило | Проблем | Type | Файлов | Что исправляет (кратко) | Effort | Как исправлять (кратко) | Накопительно |
|---|---------|---------|------|--------|--------------------------|--------|--------------------------|--------------|
| 25 | java:S106 | 256 | CODE_SMELL | 28 | Standard outputs should not be used directly to log anything | Низкий | Заменить на LOGGER.info(...) / LOGGER.warn(...) / LOGGER.debug(...) (Log4j/Jul — что уже используется в классе) | 951 (29.2%) |
| 26 | java:S5869 | 178 | CODE_SMELL | 19 | Character classes in regular expressions should not contain the same character twice | Низкий | Удалить дубликаты и пересечения диапазонов, оставить эквивалентный минимальный класс | 1,129 (34.7%) |
| 27 | java:S2925 | 119 | CODE_SMELL | 59 | "Thread.sleep" should not be used in tests | Средний | Заменить на Awaitility.await().atMost(...).until(...) (уже есть в зависимостях) | 1,248 (38.3%) |
| 28 | java:S6206 | 95 | CODE_SMELL | 88 | Records should be used instead of ordinary classes when representing immutable data structure | Средний | Заменить на record Name(Type a, Type b) {} с компактным конструктором при валидации | 1,343 (41.2%) |
| 29 | java:S1068 | 91 | CODE_SMELL | 38 | Unused "private" fields should be removed | Низкий | Удалить поле и все присваивания ему (если RHS имеет side effects — оставить вызов) | 1,434 (44.0%) |
| 30 | java:S1168 | 77 | CODE_SMELL | 29 | Empty arrays and collections should be returned instead of null | Низкий | Возвращать Collections.emptyList()/emptyMap()/emptySet(), new Type[0] или List.of()/Map.of() | 1,511 (46.4%) |
| 31 | java:S127 | 74 | CODE_SMELL | 27 | "for" loop stop conditions should be invariant | Низкий | Ввести отдельную переменную-индекс и использовать while, либо управлять счётчиком только в for-заголовке | 1,585 (48.6%) |
| 32 | java:S1854 | 72 | CODE_SMELL | 38 | Unused assignments should be removed | Низкий | Удалить присваивание или переменную; если правая часть имеет побочный эффект — оставить только вызов | 1,657 (50.9%) |
| 33 | java:S1172 | 70 | CODE_SMELL | 51 | Unused method parameters should be removed | Низкий | Удалить параметр и обновить все вызовы (IDE Change Signature / поиск вызовов) | 1,727 (53.0%) |
| 34 | java:S6213 | 69 | CODE_SMELL | 26 | Restricted Identifiers should not be used as Identifiers | Низкий | Переименовать переменную/метод/параметр по смыслу: record → avroRecord/logRecord/schemaRecord, sealed → isSealed/sealedFlag, yield → value/result | 1,796 (55.1%) |
| 35 | java:S107 | 51 | CODE_SMELL | 25 | Methods should not have too many parameters | Средний | Сгруппировать параметры в parameter object / record-контекст (QueryParserContext, TableOptions) или Builder для конструкторов | 1,847 (56.7%) |
| 36 | java:S1141 | 38 | CODE_SMELL | 21 | Try-catch blocks should not be nested | Низкий | Вынести внутренний try в отдельный приватный метод | 1,885 (57.9%) |
| 37 | java:S3358 | 38 | CODE_SMELL | 13 | Ternary operators should not be nested | Низкий | Развернуть в if/else (или switch-выражение) либо вынести в отдельную переменную/метод с осмысленным именем | 1,923 (59.0%) |
| 38 | java:S5843 | 37 | CODE_SMELL | 10 | Regular expressions should not be too complicated | Средний | Разбить шаблон на именованные константы-фрагменты (Pattern.compile(PART1 + PART2 + ...)) | 1,960 (60.2%) |
| 39 | java:S1117 | 35 | CODE_SMELL | 17 | Local variables should not shadow class fields | Низкий | Переименовать локальную переменную (tables → localTables) или использовать this.tables для поля | 1,995 (61.2%) |
| 40 | java:S112 | 32 | CODE_SMELL | 22 | Generic exceptions should never be thrown | Низкий | Заменить на доменное исключение (QuerySyntaxException, DieselException, IllegalArgumentException) с сообщением и cause | 2,027 (62.2%) |
| 41 | java:S2259 | 31 | BUG | 16 | Null pointers should not be dereferenced | Низкий | Добавить явную проверку if (x == null) ... / Objects.requireNonNull(x, "msg") / ранний возврат | 2,058 (63.2%) |
| 42 | java:S1144 | 26 | CODE_SMELL | 16 | Unused "private" methods should be removed | Низкий | Удалить метод и его импорты, если он не используется | 2,084 (64.0%) |
| 43 | java:S125 | 26 | CODE_SMELL | 22 | Sections of code should not be commented out | Низкий | Удалить закомментированный код (история доступна в git) | 2,110 (64.8%) |
| 44 | java:S6397 | 24 | CODE_SMELL | 2 | Character classes in regular expressions should not contain only one character | Низкий | Заменить [x] на x, [.] на \., [$] на \$ и т.п | 2,134 (65.5%) |
| 45 | java:S5998 | 21 | BUG | 7 | Regular expressions should not overflow the stack | Средний | Заменить вложенные квантификаторы на possessive/atomic (++, *+, (?>)) или переписать на однопроходный сканер | 2,155 (66.1%) |
| 46 | java:S6885 | 20 | CODE_SMELL | 11 | Use built-in "Math.clamp" methods | Низкий | Заменить на Math.clamp(value, min, max) (и Math.clamp(long, long, long)/float/double по типу) | 2,175 (66.8%) |
| 47 | java:S6126 | 19 | CODE_SMELL | 11 | String multiline concatenation should be replaced with Text Blocks | Низкий | Переписать в """...""", сохранив переводы строк и отступы (использовать \ для trim или stripIndent) | 2,194 (67.3%) |
| 48 | java:S6880 | 18 | CODE_SMELL | 17 | Use switch instead of if-else chain to compare a variable against multiple cases | Низкий | Заменить на switch-выражение/оператор; для String учесть null (switch бросает NPE) | 2,212 (67.9%) |
| 49 | java:S108 | 17 | CODE_SMELL | 13 | Nested blocks of code should not be left empty | Низкий | Удалить блок, залогировать ошибку или пробросить исключение | 2,229 (68.4%) |
| 50 | java:S6355 | 16 | CODE_SMELL | 4 | Deprecated annotations should include explanations | Низкий | Указать @Deprecated(since = "x.y.z", forRemoval = true/false) и, при необходимости, добавить Javadoc @deprecated <причина и замена> | 2,245 (68.9%) |
| 51 | java:S6204 | 15 | CODE_SMELL | 9 | "Stream.toList()" method should be used instead of "collectors" when unmodifiable list needed | Низкий | Заменить на .toList() (Java 16+), если не требуется изменяемый список | 2,260 (69.4%) |
| 52 | java:S1118 | 14 | CODE_SMELL | 14 | Utility classes should not have public constructors | Низкий | Добавить private ClassName() {} (при необходимости комментарий/throw) | 2,274 (69.8%) |
| 53 | java:S5164 | 12 | BUG | 7 | "ThreadLocal" variables should be cleaned up when no longer used | Низкий | В finally вызывать threadLocal.remove() после использования | 2,286 (70.2%) |
| 54 | java:S6485 | 12 | CODE_SMELL | 10 | Hash-based collections with known capacity should be initialized with the proper related static method | Низкий | Заменить на HashMap.newHashMap(capacity), LinkedHashMap.newLinkedHashMap, HashSet.newHashSet, ConcurrentHashMap.newKeySet (Java 19+) | 2,298 (70.5%) |
| 55 | java:S6218 | 11 | BUG | 8 | Equals method should be overridden in records containing array fields | Низкий | Переопределить equals, hashCode, toString с Arrays.equals/Arrays.hashCode/Arrays.toString | 2,309 (70.9%) |
| 56 | java:S6395 | 10 | CODE_SMELL | 3 | Non-capturing groups without quantifier should not be used | Низкий | Убрать лишние (?: ), если группировка не нужна для квантификатора/чередования | 2,319 (71.2%) |
| 57 | java:S2142 | 9 | BUG | 1 | "InterruptedException" and "ThreadDeath" should not be ignored | Низкий | Либо пробросить исключение выше, либо восстановить флаг Thread.currentThread().interrupt(); и корректно завершить работу | 2,328 (71.5%) |
| 58 | java:S5860 | 9 | CODE_SMELL | 1 | Names of regular expressions named groups should be used | Низкий | Использовать matcher.group("name") в коде либо убрать имя и использовать нумерованные группы | 2,337 (71.7%) |
| 59 | java:S1181 | 8 | CODE_SMELL | 6 | Throwable and Error should not be caught | Низкий | Ловить конкретные Exception/RuntimeException; для очистки ресурсов использовать finally/try-with-resources | 2,345 (72.0%) |
| 60 | java:S3011 | 8 | CODE_SMELL | 8 | Reflection should not be used to increase accessibility of classes, methods, or fields | Средний | Использовать публичный API/конструктор/фабрику | 2,353 (72.2%) |
| 61 | java:S1066 | 7 | CODE_SMELL | 6 | Mergeable "if" statements should be combined | Низкий | Заменить if (a) { if (b) { ... } } на if (a && b) { ... }, если вычисление b безопасно при ложном a (нет side effects/NPE) | 2,360 (72.4%) |
| 62 | java:S1171 | 7 | CODE_SMELL | 2 | Only static class initializers should be used | Низкий | Перенести содержимое в конструктор или в инициализаторы полей; в крайнем случае — в приватный метод, вызываемый из конструкторов | 2,367 (72.7%) |
| 63 | java:S2864 | 7 | CODE_SMELL | 5 | "entrySet()" should be iterated when both the key and value are needed | Низкий | Итерироваться по map.entrySet() и брать entry.getKey()/entry.getValue() | 2,374 (72.9%) |
| 64 | java:S3740 | 6 | CODE_SMELL | 4 | Raw types should not be used | Низкий | Добавить параметры типа (List<String>, Map<String, Object>); для точек входа — @SuppressWarnings("rawtypes") с обоснованием | 2,380 (73.1%) |
| 65 | java:S6916 | 6 | CODE_SMELL | 3 | Use when instead of a single if inside a pattern match body | Низкий | Заменить на case Foo f when (cond) -> ... или if (o instanceof Foo f && cond) | 2,386 (73.2%) |
| 66 | java:S2589 | 5 | CODE_SMELL | 3 | Boolean expressions should not be gratuitous | Низкий | Упростить условие и удалить недостижимую ветку | 2,391 (73.4%) |
| 67 | java:S2583 | 4 | BUG | 2 | Conditionally executed code should be reachable | Низкий | Исправить условие или удалить мёртвую ветку; проверить потенциальный баг | 2,395 (73.5%) |
| 68 | java:S1871 | 4 | CODE_SMELL | 3 | Two branches in a conditional structure should not have exactly the same implementation | Низкий | Объединить условия через ///&& или убрать дублирующую ветку | 2,399 (73.6%) |
| 69 | java:S2234 | 4 | CODE_SMELL | 3 | Parameters should be passed in the correct order | Низкий | Проверить сигнатуру метода и семантику аргументов; исправить порядок на корректный | 2,403 (73.8%) |
| 70 | java:S4042 | 4 | CODE_SMELL | 4 | "java.nio.Files#delete" should be preferred | Низкий | Заменить на Files.deleteIfExists(path) с обработкой IOException (логирование/проброс) | 2,407 (73.9%) |
| 71 | java:S4144 | 4 | CODE_SMELL | 4 | Methods should not have identical implementations | Низкий | Вынести общую реализацию в приватный метод и делегировать из обоих | 2,411 (74.0%) |
| 72 | java:S1161 | 3 | CODE_SMELL | 3 | "@Override" should be used on overriding and implementing methods | Низкий | Добавить @Override — компилятор проверит соответствие сигнатуры | 2,414 (74.1%) |
| 73 | java:S3824 | 3 | CODE_SMELL | 1 | "Map.get" and value test should be replaced with single method call | Низкий | Использовать map.computeIfAbsent(k, key -> value); для замены существующего значения — putIfAbsent/merge | 2,417 (74.2%) |
| 74 | java:S1751 | 2 | BUG | 2 | Loops with at most one iteration should be refactored | Низкий | Убрать цикл и заменить на if/прямой вызов | 2,419 (74.2%) |
| 75 | java:S2111 | 2 | BUG | 1 | "BigDecimal(double)" should not be used | Низкий | Использовать BigDecimal.valueOf(double) или new BigDecimal(String.valueOf(x)) / строковый конструктор | 2,421 (74.3%) |
| 76 | java:S2886 | 2 | BUG | 2 | Getters and setters should be synchronized in pairs | Низкий | Синхронизировать оба метода на одном lock-объекте или перейти на volatile/Atomic*/Concurrent* | 2,423 (74.4%) |
| 77 | java:S3078 | 2 | BUG | 2 | "volatile" variables should not be used with compound operators | Средний | Использовать AtomicInteger/AtomicLong/AtomicReference или синхронизацию | 2,425 (74.4%) |
| 78 | java:S5850 | 2 | BUG | 2 | Alternatives in regular expressions should be grouped when used with anchors | Низкий | Явно сгруппировать: ^(?:a/b)$, если якорь должен относиться к обеим альтернативам | 2,427 (74.5%) |
| 79 | java:S3457 | 2 | CODE_SMELL | 2 | Format strings should be used correctly | Низкий | Использовать %n для перевода строки в String.format, не передавать лишние аргументы, проверять типы спецификаторов | 2,429 (74.6%) |
| 80 | java:S6019 | 2 | CODE_SMELL | 1 | Reluctant quantifiers in regular expressions should be followed by an expression that can't match the empty string | Низкий | Заменить на жадный .* или possessive .*+/\w*+, переставить части шаблона | 2,431 (74.6%) |
| 81 | java:S1764 | 1 | BUG | 1 | Identical expressions should not be used on both sides of a binary operator | Низкий | Исправить одну из сторон на задуманную переменную/выражение | 2,432 (74.6%) |
| 82 | java:S1872 | 1 | BUG | 1 | Classes should not be compared by name | Низкий | Использовать instanceof или Class.equals (obj.getClass() == Foo.class) | 2,433 (74.7%) |
| 83 | java:S2118 | 1 | BUG | 1 | "writeObject" argument must implement "Serializable" | Средний | Сделать тип Serializable или не писать его в поток / пометить transient | 2,434 (74.7%) |
| 84 | java:S2154 | 1 | BUG | 1 | Dissimilar primitive wrappers should not be used with the ternary operator without explicit casting | Низкий | Явно привести ветви к общему типу (например ((Number) x).longValue() или x.longValue()) | 2,435 (74.7%) |
| 85 | java:S2445 | 1 | BUG | 1 | Blocks should be synchronized on "private final" fields | Низкий | Ввести private final Object lock = new Object() и синхронизироваться на нём | 2,436 (74.8%) |
| 86 | java:S2677 | 1 | BUG | 1 | "read" and "readLine" return values should be used | Низкий | Использовать возвращённое значение (проверить/накопить) либо явно документировать намеренный пропуск через long skipped = in.skip(...)/комментарий | 2,437 (74.8%) |
| 87 | java:S3923 | 1 | BUG | 1 | All branches in a conditional structure should not have exactly the same implementation | Низкий | Упростить до одного выражения/ветки | 2,438 (74.8%) |
| 88 | java:S4348 | 1 | BUG | 1 | "iterator" should not return "this" | Средний | Возвращать новый экземпляр Iterator на каждый вызов iterator() | 2,439 (74.9%) |
| 89 | java:S5855 | 1 | BUG | 1 | Regex alternatives should not be redundant | Низкий | Удалить избыточную альтернативу или переписать шаблон компактнее | 2,440 (74.9%) |
| 90 | java:S110 | 1 | CODE_SMELL | 1 | Inheritance tree of classes should not be too deep | Средний | Заменить наследование композицией/делегированием или уплостить иерархию | 2,441 (74.9%) |
| 91 | java:S1149 | 1 | CODE_SMELL | 1 | Synchronized classes "Vector", "Hashtable", "Stack" and "StringBuffer" should not be used | Низкий | Заменить на ArrayList, HashMap, ArrayDeque, StringBuilder (синхронизация — на уровне вызывающего кода при необходимости) | 2,442 (75.0%) |
| 92 | java:S1191 | 1 | CODE_SMELL | 1 | Classes from "sun.*" packages should not be used | Средний | Заменить на стандартный API (java.*) либо удалить зависимость от внутреннего класса | 2,443 (75.0%) |
| 93 | java:S1479 | 1 | CODE_SMELL | 1 | "switch" statements should not have too many "case" clauses | Средний | Вынести обработку в Map<Key, Handler>/enum-методы/стратегии или разбить на несколько методов | 2,444 (75.0%) |
| 94 | java:S3985 | 1 | CODE_SMELL | 1 | Unused "private" classes should be removed | Низкий | Удалить класс, если он не используется; если нужен для будущего/рефлексии — @SuppressWarnings("unused") + комментарий | 2,445 (75.0%) |
| 95 | java:S4165 | 1 | CODE_SMELL | 1 | Assignments should not be redundant | Низкий | Удалить лишнее присваивание/ветвление | 2,446 (75.1%) |
| 96 | java:S6035 | 1 | CODE_SMELL | 1 | Single-character alternations in regular expressions should be replaced with character classes | Низкий | Заменить на [abc] (экранировать -, ], ^, \ при необходимости) | 2,447 (75.1%) |
| 97 | java:S6207 | 1 | CODE_SMELL | 1 | Redundant constructors/methods should be avoided in records | Низкий | Удалить лишний конструктор | 2,448 (75.1%) |

### 🔹 MINOR — 51 правило, 708 проблем (21.7%)

| # | Правило | Проблем | Type | Файлов | Что исправляет (кратко) | Effort | Как исправлять (кратко) | Накопительно |
|---|---------|---------|------|--------|--------------------------|--------|--------------------------|--------------|
| 98 | java:S135 | 102 | CODE_SMELL | 51 | Loops should not contain more than a single "break" or "continue" statement | Средний | Вынести тело итерации/поиска в отдельный метод с early return (возвращающий найденное/boolean) | 2,550 (78.3%) |
| 99 | java:S1481 | 79 | CODE_SMELL | 45 | Unused local variables should be removed | Низкий | Удалить объявление; если инициализация имеет побочный эффект — оставить вызов без переменной | 2,629 (80.7%) |
| 100 | java:S3077 | 78 | BUG | 29 | Non-primitive fields should not be "volatile" | Средний | Заменить на потокобезопасный тип (AtomicReference, ConcurrentHashMap, CopyOnWriteArrayList, неизменяемые объекты) или синхронизацию | 2,707 (83.1%) |
| 101 | java:S1128 | 73 | CODE_SMELL | 43 | Unnecessary imports should be removed | Низкий | Удалить импорт (IDE Organize Imports); осторожно с wildcard-импортами и аннотациями/статическими импортами | 2,780 (85.3%) |
| 102 | java:S1905 | 36 | CODE_SMELL | 24 | Redundant casts should not be used | Низкий | Удалить cast; перекомпилировать, чтобы убедиться в отсутствии перегрузок, зависящих от приведения | 2,816 (86.4%) |
| 103 | java:S6353 | 35 | CODE_SMELL | 11 | Regular expression quantifiers and character classes should be used concisely | Низкий | Заменить [0-9] на \d, [a-zA-Z0-9_] на \w (проверить флаги Unicode), {1,} на +, {0,1} на ? | 2,851 (87.5%) |
| 104 | java:S1130 | 32 | CODE_SMELL | 28 | Exceptions in "throws" clauses should not be superfluous | Низкий | Удалить лишнее исключение из throws; проверить Javadoc и вызывающих (убрать обработку недостижимого checked-исключения) | 2,883 (88.5%) |
| 105 | java:S6201 | 32 | CODE_SMELL | 14 | Pattern Matching for "instanceof" operator should be used instead of simple "instanceof" + cast | Низкий | Заменить на if (x instanceof Foo f) { ... }; убрать дублирующий cast/переменную | 2,915 (89.5%) |
| 106 | java:S3400 | 26 | CODE_SMELL | 5 | Methods should not return constants | Низкий | Заменить вызовы константой и удалить метод (или оставить метод только если это переопределение интерфейса — тогда @Override) | 2,941 (90.3%) |
| 107 | java:S1450 | 25 | CODE_SMELL | 8 | Private fields only used as local variables in methods should become local variables | Средний | Удалить поле; передавать значение параметром/локальной переменной (или вернуть из вызывающего метода) | 2,966 (91.0%) |
| 108 | java:S2184 | 12 | BUG | 8 | Math operands should be cast before assignment | Низкий | Привести операнд до операции к целевому типу ((long) a * b) или использовать *Exact-методы | 2,978 (91.4%) |
| 109 | java:S2065 | 12 | CODE_SMELL | 1 | Fields in non-serializable classes should not be "transient" | Низкий | Удалить transient либо добавить implements Serializable (тогда проверить S1948) | 2,990 (91.8%) |
| 110 | java:S5411 | 12 | CODE_SMELL | 6 | Avoid using boxed "Boolean" types directly in boolean expressions | Низкий | Использовать примитив boolean или Boolean.TRUE.equals(x)/Objects.equals | 3,002 (92.1%) |
| 111 | java:S6878 | 12 | CODE_SMELL | 2 | Use record pattern instead of explicit field access | Низкий | Применить record pattern в instanceof/switch (Java 21) | 3,014 (92.5%) |
| 112 | java:S1126 | 11 | CODE_SMELL | 8 | Return of boolean expressions should not be wrapped into an "if-then-else" statement | Низкий | Заменить на return c; | 3,025 (92.8%) |
| 113 | java:S3626 | 11 | CODE_SMELL | 6 | Jump statements should not be redundant | Низкий | Удалить избыточный jump | 3,036 (93.2%) |
| 114 | java:S100 | 10 | CODE_SMELL | 4 | Method names should comply with a naming convention | Низкий | Переименовать метод и обновить вызовы | 3,046 (93.5%) |
| 115 | java:S117 | 10 | CODE_SMELL | 6 | Local variable and method parameter names should comply with a naming convention | Низкий | Переименовать через IDE Rename | 3,056 (93.8%) |
| 116 | java:S3599 | 7 | BUG | 2 | Double Brace Initialization should not be used | Низкий | Создать коллекцию обычным способом и заполнить put/add/Map.of/List.of или передать в конструктор | 3,063 (94.0%) |
| 117 | java:S1488 | 7 | CODE_SMELL | 7 | Local variables should not be declared and then immediately returned or thrown | Низкий | Возвращать/бросать выражение напрямую; если нужен понятный промежуточный шаг — вынести в метод с именем | 3,070 (94.2%) |
| 118 | java:S5842 | 6 | BUG | 1 | Repeated patterns in regular expressions should not match the empty string | Средний | Переписать квантификатор так, чтобы повторение требовало хотя бы один символ; добавить тест на пустой вход | 3,076 (94.4%) |
| 119 | java:S2293 | 6 | CODE_SMELL | 3 | The diamond operator ("<>") should be used | Низкий | Заменить на diamond <>; для анонимных классов (до Java 9) diamond недоступен — учесть | 3,082 (94.6%) |
| 120 | java:S3012 | 6 | CODE_SMELL | 3 | Arrays and lists should not be copied using loops | Низкий | Использовать Arrays.copyOf/System.arraycopy/Collections.addAll/new ArrayList<>(src) | 3,088 (94.8%) |
| 121 | java:S116 | 5 | CODE_SMELL | 3 | Field names should comply with a naming convention | Низкий | Переименовать поле и обновить использования | 3,093 (94.9%) |
| 122 | java:S2386 | 5 | CODE_SMELL | 5 | Mutable fields should not be "public static" | Низкий | Сделать private/protected + getter, либо неизменяемым (final, List.copyOf, unmodifiable) | 3,098 (95.1%) |
| 123 | java:S1075 | 4 | CODE_SMELL | 4 | URIs should not be hardcoded | Низкий | Вынести в конфиг/параметр/константу с возможностью переопределения | 3,102 (95.2%) |
| 124 | java:S1157 | 4 | CODE_SMELL | 3 | Case insensitive string comparisons should be made without intermediate upper or lower casing | Низкий | Использовать equalsIgnoreCase или нормализацию с Locale.ROOT | 3,106 (95.3%) |
| 125 | java:S1612 | 4 | CODE_SMELL | 4 | Lambdas should be replaced with method references | Низкий | Заменить на method reference Type::method | 3,110 (95.5%) |
| 126 | java:S2147 | 4 | CODE_SMELL | 3 | Catches should be combined | Низкий | Объединить в multi-catch catch (A / B e) | 3,114 (95.6%) |
| 127 | java:S2676 | 3 | BUG | 2 | "Math.abs" and negation should not be used on numbers that could be "MIN_VALUE" | Низкий | Использовать Math.absExact/negateExact или проверку границ | 3,117 (95.7%) |
| 128 | java:S899 | 3 | BUG | 3 | Return values should not be ignored when they contain the operation status code | Низкий | Проверить и обработать результат либо явно задокументировать намеренный пропуск | 3,120 (95.8%) |
| 129 | java:S101 | 3 | CODE_SMELL | 3 | Class names should comply with a naming convention | Низкий | Переименовать класс и файл, обновить ссылки | 3,123 (95.9%) |
| 130 | java:S1155 | 3 | CODE_SMELL | 2 | "Collection.isEmpty()" should be used to test for emptiness | Низкий | Заменить на isEmpty()/!isEmpty() | 3,126 (95.9%) |
| 131 | java:S2272 | 2 | BUG | 2 | "Iterator.next()" methods should throw "NoSuchElementException" | Низкий | Проверять hasNext() и бросать NoSuchElementException | 3,128 (96.0%) |
| 132 | java:S1125 | 2 | CODE_SMELL | 1 | Boolean literals should not be redundant | Низкий | Упростить условие/возврат | 3,130 (96.1%) |
| 133 | java:S1220 | 2 | CODE_SMELL | 2 | The default unnamed package should not be used | Низкий | Перенести в именованный пакет | 3,132 (96.1%) |
| 134 | java:S1301 | 2 | CODE_SMELL | 2 | "switch" statements should have at least 3 "case" clauses | Низкий | Заменить на if/else | 3,134 (96.2%) |
| 135 | java:S1602 | 2 | CODE_SMELL | 2 | Lambdas containing only one statement should not nest this statement in a block | Низкий | Убрать блок и return | 3,136 (96.3%) |
| 136 | java:S1640 | 2 | CODE_SMELL | 2 | Maps with keys that are enum values should use the EnumMap implementation | Низкий | Заменить на new EnumMap<>(EnumType.class) | 3,138 (96.3%) |
| 137 | java:S1643 | 2 | CODE_SMELL | 1 | Strings should not be concatenated using '+' in a loop | Низкий | Использовать StringBuilder/StringJoiner | 3,140 (96.4%) |
| 138 | java:S1659 | 2 | CODE_SMELL | 1 | Multiple variables should not be declared on the same line | Низкий | Разделить объявления по строкам | 3,142 (96.4%) |
| 139 | java:S2094 | 2 | CODE_SMELL | 1 | Classes should not be empty | Низкий | Удалить, сделать интерфейсом или наполнить | 3,144 (96.5%) |
| 140 | java:S2160 | 2 | CODE_SMELL | 2 | Subclasses that add fields to classes that override "equals" should also override "equals" | Низкий | Переопределить equals/hashCode или использовать композицию | 3,146 (96.6%) |
| 141 | java:S2737 | 2 | CODE_SMELL | 2 | "catch" clauses should do more than rethrow | Низкий | Удалить блок или добавить контекст/логирование | 3,148 (96.6%) |
| 142 | java:S4276 | 2 | CODE_SMELL | 2 | Functional Interfaces should be as specialised as possible | Низкий | Заменить на ToIntFunction/ToLongFunction/ToDoubleFunction и т.п | 3,150 (96.7%) |
| 143 | java:S1153 | 1 | CODE_SMELL | 1 | "String.valueOf()" should not be appended to a "String" | Низкий | Заменить на append(x) (учесть перегрузку для char[]) | 3,151 (96.7%) |
| 144 | java:S1165 | 1 | CODE_SMELL | 1 | Exception classes should have final fields | Низкий | Сделать поле final | 3,152 (96.7%) |
| 145 | java:S1264 | 1 | CODE_SMELL | 1 | A "while" loop should be used instead of a "for" loop | Низкий | Заменить на while | 3,153 (96.8%) |
| 146 | java:S4034 | 1 | CODE_SMELL | 1 | "Stream" call chains should be simplified when possible | Низкий | Упростить цепочку: anyMatch, noneMatch, allMatch или count() == 0 → isEmpty для коллекций | 3,154 (96.8%) |
| 147 | java:S4201 | 1 | CODE_SMELL | 1 | Null checks should not be used with "instanceof" | Низкий | Убрать проверку null; instanceof для null возвращает false | 3,155 (96.8%) |
| 148 | java:S6205 | 1 | CODE_SMELL | 1 | Switch arrow labels should not use redundant keywords | Низкий | Убрать фигурные скобки и yield, оставить выражение | 3,156 (96.9%) |

### ℹ️ INFO — 7 правил, 102 проблемы (3.1%)

| # | Правило | Проблем | Type | Файлов | Что исправляет (кратко) | Effort | Как исправлять (кратко) | Накопительно |
|---|---------|---------|------|--------|--------------------------|--------|--------------------------|--------------|
| 149 | java:S6539 | 35 | CODE_SMELL | 10 | Classes should not depend on an excessive number of classes (aka Monster Class) | Высокий | Выделить вспомогательные классы/пакеты по ответственностям (например парсинг/планирование/исполнение) | 3,191 (97.9%) |
| 150 | java:S1133 | 16 | CODE_SMELL | 4 | Deprecated code should be removed | Средний | Удалить после миграции вызовов или заменить на актуальный API | 3,207 (98.4%) |
| 151 | java:S6541 | 14 | CODE_SMELL | 11 | Methods should not perform too many tasks (aka Brain method) | Высокий | Разбить метод на фазы/шаги (extract method), выделить именованные подзадачи | 3,221 (98.9%) |
| 152 | java:S1135 | 11 | CODE_SMELL | 8 | Track uses of "TODO" tags | Низкий | Выполнить, удалить или оформить ссылкой на issue | 3,232 (99.2%) |
| 153 | java:S6208 | 11 | CODE_SMELL | 5 | Comma-separated labels should be used in Switch with colon case | Низкий | Объединить пустые метки через запятую; тело перенести в общую ветку | 3,243 (99.5%) |
| 154 | java:S5786 | 9 | CODE_SMELL | 2 | JUnit5 test classes and methods should have default package visibility | Низкий | Убрать public | 3,252 (99.8%) |
| 155 | java:S6548 | 6 | CODE_SMELL | 6 | The Singleton design pattern should be used with care | Средний | Рассмотреть внедрение зависимости (DI) или передачу экземпляра явно | 3,258 (100.0%) |

---

## 📖 Полный каталог всех 155 правил: что не так и как исправлять

> Каждый блок содержит полное описание проблемы, пошаговый рецепт исправления, примеры сообщений Sonar и локации. Порядок: критичность → количество проблем.

### 🛑 BLOCKER (4 правила, 11 проблем)

#### 1. java:S2095 — Resources should be closed (5 проблем)

- **Severity / Type:** BLOCKER / BUG
- **Затронуто файлов:** 5 | **Доля от всех проблем:** 0.2% | **Накопительно:** 5 (0.2%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Ресурс (поток, файл, WAL-сегмент, соединение) открыт, но не закрыт на всех ветках выполнения.

**Как исправлять:**
1. Обернуть ресурс в try-with-resources (несколько ресурсов — через `;` в заголовке try).
2. Если ресурс живёт дольше метода — закрывать в `finally` или через `close()` владельца; для `AutoCloseable`-обёрток проверить все пути выхода, включая исключения.
3. Не глотать ошибку закрытия: логировать или добавлять в suppressed.

**Примеры сообщений Sonar:**
- `Use try-with-resources or close this "ReplicationCoordinator" in a "finally" clause.` (1×)
- `Use try-with-resources or close this "RotationJournal" in a "finally" clause.` (1×)
- `Use try-with-resources or close this "Stream" in a "finally" clause.` (1×)

**Локации (5 проблем, все 5 файлов):**
- `diesel/backup/PhysicalRestore.java`:204
- `diesel/ReplicationCoordinator.java`:77
- `diesel/security/tde/RotationJournal.java`:62
- `diesel/SelectQuery.java`:1618
- `diesel/wal/WALSegment.java`:107

#### 2. java:S1845 — Methods and field names should not be the same or differ only by capitalization (3 проблемы)

- **Severity / Type:** BLOCKER / CODE_SMELL
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.1% | **Накопительно:** 8 (0.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Имя метода совпадает с именем поля (или отличается только регистром), что путает читателя.

**Как исправлять:**
1. Переименовать метод в глагольную форму: `getMagic()`, `computeMagic()`, `isMagicSet()`.
2. Либо переименовать поле, если метод — устоявшийся публичный API. Обновить все вызовы через IDE Rename.

**Примеры сообщений Sonar:**
- `Rename field "cardinality" to prevent any misunderstanding/clash with field "CARDINALITY".` (1×)
- `Rename field "count" to prevent any misunderstanding/clash with field "COUNT".` (1×)
- `Rename field "magic" to prevent any misunderstanding/clash with field "MAGIC".` (1×)

**Локации (3 проблемы, все 3 файлов):**
- `diesel/executor/vectorized/VectorizedAggregate.java`:102
- `diesel/observability/PlanNode.java`:25
- `diesel/storage/page/PageHeader.java`:58

#### 3. java:S3516 — Methods returns should not be invariant (2 проблемы)

- **Severity / Type:** BLOCKER / CODE_SMELL
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 10 (0.3%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Метод возвращает одно и то же значение на всех путях — ветвления не влияют на результат.

**Как исправлять:**
1. Удалить мёртвые ветки; если метод всегда возвращает константу — сделать `void` или заменить вызовы константой.
2. Если ветвление должно было возвращать разные значения — найти логическую ошибку и восстановить намерение.

**Примеры сообщений Sonar:**
- `Refactor this method to not always return the same value.` (2×)

**Локации (2 проблемы, все 2 файлов):**
- `diesel/checksum/ChecksummedPage.java`:134
- `diesel/recovery/FuzzyCheckpoint.java`:115

#### 4. java:S2189 — Loops should not be infinite (1 проблема)

- **Severity / Type:** BLOCKER / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 11 (0.3%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Цикл не имеет достижимого условия выхода и может повесить поток.

**Как исправлять:**
1. Добавить условие в `while`/`for` или `break` по условию.
2. Для намеренных серверных циклов — проверять `Thread.currentThread().isInterrupted()` / флаг остановки и документировать комментарием.
3. Добавить таймаут/лимит итераций в тестах.

**Примеры сообщений Sonar:**
- `Add an end condition to this loop.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/net/libpq/LibpqMessageDecoder.java`:42

### 🔥 CRITICAL (20 правил, 684 проблемы)

#### 5. java:S3776 — Cognitive Complexity of methods should not be too high (332 проблемы)

- **Severity / Type:** CRITICAL / CODE_SMELL
- **Затронуто файлов:** 139 | **Доля от всех проблем:** 10.2% | **Накопительно:** 343 (10.5%)
- **Effort:** Высокий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Когнитивная сложность метода выше лимита 15 из-за глубокой вложенности условий, циклов, catch и тернарных операторов.

**Как исправлять:**
1. Применить Extract Method: вынести вложенные блоки (`if`, `for`, `try`, `switch`) в приватные helper-методы с осмысленными именами.
2. Заменить вложенные условия на guard clauses (early return), каскад `if/else if` — на `switch`-выражение.
3. Упростить булевы выражения через именованные предикаты; разбить метод по фазам.
4. Цель: Cognitive Complexity ≤ 15 на метод; поведение сохранить (юнит-тесты до/после).

**Примеры сообщений Sonar:**
- `Refactor this method to reduce its Cognitive Complexity from 16 to the 15 allowed.` (38×)
- `Refactor this method to reduce its Cognitive Complexity from 17 to the 15 allowed.` (29×)
- `Refactor this method to reduce its Cognitive Complexity from 18 to the 15 allowed.` (29×)

**Локации (332 проблемы, топ-10 из 139 файлов):**
- `diesel/QueryParser.java`:1088, 2083, 2676, 3360, 3417 … (+34)
- `diesel/SelectQuery.java`:1356, 1952, 2023, 2144, 2220 … (+31)
- `diesel/Database.java`:952, 1204, 1310, 1471, 1696 … (+28)
- `diesel/Table.java`:1558, 2114, 2605, 2857, 3546 … (+10)
- `diesel/expression/sql/SqlExpressionParser.java`:72, 252, 351, 401, 452 … (+4)
- `diesel/SubqueryParser.java`:245, 601, 722, 983, 1070 … (+3)
- `diesel/benchmarks/tpch/TpcHReferenceCalculator.java`:129, 249, 307, 352, 421 … (+1)
- `diesel/CliRepl.java`:249, 345, 759, 886
- `diesel/setop/SetOperationExecutor.java`:87, 132, 193, 233
- `diesel/setop/SetOperationParser.java`:29, 237, 338, 395
- … ещё 129 файлов (см. JSON/API)

#### 6. java:S1192 — String literals should not be duplicated (271 проблема)

- **Severity / Type:** CRITICAL / CODE_SMELL
- **Затронуто файлов:** 64 | **Доля от всех проблем:** 8.3% | **Накопительно:** 614 (18.8%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Один и тот же строковый литерал повторяется 3+ раза; при изменении легко пропустить копию.

**Как исправлять:**
1. Вынести литерал в `private static final String` в этом же классе или в общий constants-класс (например `ErrorMessages`, `SqlKeywords`).
2. Заменять по одному литералу; при повторении между модулями — создать общий public-класс констант.
3. Не выносить форматы `LOGGER.info(...)` с разной семантикой и SQL-токены, которые уже есть в `SqlKeywords`.

**Примеры сообщений Sonar:**
- `Define a constant instead of duplicating this literal "(?i)(?<![\\w.\"])(" 3 times.` (2×)
- `Define a constant instead of duplicating this literal "columns" 4 times.` (2×)
- `Use already-defined constant 'COL_OPERATOR' instead of duplicating its value here.` (2×)

**Локации (271 проблема, топ-10 из 64 файлов):**
- `diesel/benchmarks/tpch/TpcHReferenceCalculator.java`:90, 93, 104, 105, 107 … (+34)
- `diesel/Database.java`:249, 1095, 2808, 3339, 4097 … (+19)
- `diesel/QueryParser.java`:144, 176, 200, 2335, 2381 … (+19)
- `diesel/Table.java`:309, 551, 552, 590, 3421 … (+7)
- `diesel/security/UserStore.java`:73, 96, 106, 153, 154 … (+4)
- `diesel/storage/JsonlSchemaManager.java`:706, 707, 709, 710, 711 … (+4)
- `diesel/AdminUiSupport.java`:94, 157, 204, 222, 223 … (+1)
- `diesel/CliRepl.java`:90, 350, 386, 394, 402 … (+1)
- `diesel/ConfigLoader.java`:37, 42, 452, 732, 762
- `diesel/LibpqClientHandler.java`:176, 376, 405, 614, 635
- … ещё 54 файлов (см. JSON/API)

#### 7. java:S1948 — Fields in a "Serializable" class should either be transient or serializable (30 проблем)

- **Severity / Type:** CRITICAL / CODE_SMELL
- **Затронуто файлов:** 12 | **Доля от всех проблем:** 0.9% | **Накопительно:** 644 (19.8%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Класс реализует `Serializable`, но содержит поле несериализуемого типа без `transient`.

**Как исправлять:**
1. Если поле — runtime-состояние (кэш, метрики, lock, stream): добавить `transient` и при необходимости ленивую инициализацию / `readObject`.
2. Если поле должно сериализоваться: заменить тип на сериализуемую реализацию (например `HashMap` вместо `Map` с несериализуемой имплементацией, `ArrayList` вместо кастомного списка).
3. Если класс вообще не должен сериализоваться — убрать `implements Serializable`.

**Примеры сообщений Sonar:**
- `Make "columns" private or transient.` (2×)
- `Make "rows" transient or serializable.` (2×)
- `Make "sequenceValues" private or transient.` (2×)

**Локации (30 проблем, топ-10 из 12 файлов):**
- `diesel/Table.java`:922, 923, 924, 925, 926 … (+4)
- `diesel/storage/JsonlIndexManager.java`:1049, 1051, 1052, 1053, 1054 … (+1)
- `diesel/storage/AbstractRowStorage.java`:445, 446, 448
- `diesel/function/SqlFunction.java`:34, 35
- `diesel/materializedview/MaterializedViewDeltaJournal.java`:42, 43
- `diesel/optimizer/ColumnStatistics.java`:18, 36
- `diesel/ExecutePreparedMessage.java`:20
- `diesel/Row.java`:31
- `diesel/RowVersionMeta.java`:31
- `diesel/storage/page/PageCorruptedException.java`:14
- … ещё 2 файлов (см. JSON/API)

#### 8. java:S1452 — Generic wildcard types should not be used in return types (10 проблем)

- **Severity / Type:** CRITICAL / CODE_SMELL
- **Затронуто файлов:** 8 | **Доля от всех проблем:** 0.3% | **Накопительно:** 654 (20.1%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Возвращаемый тип содержит wildcard (`? extends T`, `? super T`, `?`), что усложняет использование API.

**Как исправлять:**
1. Вернуть конкретный параметризованный тип (`List<T>`, `Collection<T>`) вместо wildcard.
2. Если нужна гибкость — сделать wildcard параметром метода/дженерик-типа, а не возвращаемого типа.
3. Проверить сигнатуры вызывающих методов и обновить их.

**Примеры сообщений Sonar:**
- `Remove usage of generic wildcard type.` (10×)

**Локации (10 проблем, все 8 файлов):**
- `diesel/QueryParser.java`:1083, 1970, 9556
- `diesel/AlterTableCopyAlgorithm.java`:289
- `diesel/concurrency/LockTimeoutManager.java`:190
- `diesel/CteQuery.java`:21
- `diesel/ExplainQuery.java`:46
- `diesel/PreparedStatement.java`:180
- `diesel/QueryCache.java`:154
- `diesel/SubqueryParser.java`:62

#### 9. java:S2479 — Whitespace and control characters in literals should be explicit (8 проблем)

- **Severity / Type:** CRITICAL / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.2% | **Накопительно:** 662 (20.3%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** В строковом литерале присутствуют невидимые или управляющие символы (NBSP, табы, переводы строк и т.п.), закодированные напрямую.

**Как исправлять:**
1. Заменить символ на явную escape-последовательность (`\u00A0`, `\t`, `\r`, `\n`).
2. Убедиться, что строковое значение не изменилось (сравнить hex/длину) либо изменение намеренно.
3. Для многострочных текстов рассмотреть text block `"""`.

**Примеры сообщений Sonar:**
- `Remove the non-escaped \u00A0 character from this literal.` (8×)

**Локации (8 проблем, все 1 файлов):**
- `diesel/QueryParser.java`:5204, 6246, 6500, 6502, 6541, 6626, 6670, 6697

#### 10. java:S1186 — Methods should not be empty (7 проблем)

- **Severity / Type:** CRITICAL / CODE_SMELL
- **Затронуто файлов:** 6 | **Доля от всех проблем:** 0.2% | **Накопительно:** 669 (20.5%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Пустой метод без пояснения — неясно, это заглушка, намеренное бездействие или забытая реализация.

**Как исправлять:**
1. Для намеренных no-op/хуков добавить комментарий `// intentionally empty: reason`.
2. Для заглушек бросать `UnsupportedOperationException("not implemented")`.
3. Либо удалить метод, если он нигде не используется.

**Примеры сообщений Sonar:**
- `Add a nested comment explaining why this method is empty, throw an UnsupportedOperationException or complete the implementation.` (7×)

**Локации (7 проблем, все 6 файлов):**
- `diesel/storage/avro/AvroRowStorage.java`:194, 197
- `diesel/ConfigLoader.java`:16
- `diesel/fts/Highlighter.java`:9
- `diesel/ShowTablesQuery.java`:15
- `diesel/UndoLog.java`:437
- `src/test/java/diesel/RotationTest.java`:429

#### 11. java:S5826 — Methods setUp() and tearDown() should be correctly annotated starting with JUnit4 (5 проблем)

- **Severity / Type:** CRITICAL / CODE_SMELL
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.2% | **Накопительно:** 674 (20.7%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Метод с именем `setUp`/`tearDown` без правильной JUnit-аннотации не будет вызван как lifecycle-хук.

**Как исправлять:**
1. JUnit 5: пометить `@BeforeEach`/`@AfterEach`; JUnit 4: `@Before`/`@After`.
2. Если метод не lifecycle — переименовать, чтобы не вводить в заблуждение.
3. Проверить, что тесты реально вызывают подготовку/очистку.

**Примеры сообщений Sonar:**
- `Annotate this method with JUnit5 '@org.junit.jupiter.api.AfterEach' or rename it to avoid confusion.` (3×)
- `Annotate this method with JUnit5 '@org.junit.jupiter.api.BeforeEach' or rename it to avoid confusion.` (2×)

**Локации (5 проблем, все 3 файлов):**
- `src/test/java/diesel/AvroDatePartitionerTest.java`:30, 48
- `src/test/java/diesel/UndoLogTest.java`:27, 46
- `src/test/java/diesel/AvroRangePartitionerTest.java`:36

#### 12. java:S4275 — Getters and setters should access the expected fields (4 проблемы)

- **Severity / Type:** CRITICAL / BUG
- **Затронуто файлов:** 4 | **Доля от всех проблем:** 0.1% | **Накопительно:** 678 (20.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Getter/setter обращается не к тому полю, которое ожидается по имени метода (кандидат на реальный баг).

**Как исправлять:**
1. Исправить ссылку на поле; для `boolean` — проверить пару `isX()`/`getX()`.
2. Убедиться в отсутствии copy-paste ошибки и прогнать юнит-тесты класса.

**Примеры сообщений Sonar:**
- `Refactor this getter so that it actually refers to the field "lineNumber".` (3×)
- `Refactor this setter so that it actually refers to the field "maxResultRows".` (1×)

**Локации (4 проблемы, все 4 файлов):**
- `diesel/SelectQuery.java`:512
- `diesel/storage/CsvRowReader.java`:303
- `diesel/storage/JsonlRowReader.java`:855
- `diesel/storage/TsvRowReader.java`:298

#### 13. java:S2093 — Try-with-resources should be used (4 проблемы)

- **Severity / Type:** CRITICAL / CODE_SMELL
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.1% | **Накопительно:** 682 (20.9%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Ручное закрытие ресурса в `finally` вместо try-with-resources.

**Как исправлять:**
1. Переписать `try { ... } finally { r.close(); }` в `try (R r = ...) { ... }`.
2. Несколько ресурсов перечислить в заголовке try; порядок закрытия будет обратным порядку открытия.
3. Убедиться, что `close()` не подавляет исходное исключение.

**Примеры сообщений Sonar:**
- `Change this "try" to a try-with-resources.` (4×)

**Локации (4 проблемы, все 3 файлов):**
- `diesel/storage/page/BufferPool.java`:204, 244
- `diesel/DatabaseServer.java`:818
- `diesel/LegacyProtocolAdapter.java`:110

#### 14. java:S3518 — Zero should not be a possible denominator (3 проблемы)

- **Severity / Type:** CRITICAL / BUG
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.1% | **Накопительно:** 685 (21.0%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Делитель может быть нулём — `ArithmeticException`.

**Как исправлять:**
1. Проверить делитель до деления и обработать нулевой случай.
2. Добавить тест.

**Примеры сообщений Sonar:**
- `Make sure this expression can't be zero before doing this division.` (2×)
- `Make sure "distinct" can't be zero before doing this division.` (1×)

**Локации (3 проблемы, все 3 файлов):**
- `diesel/optimizer/CostEstimator.java`:196
- `diesel/optimizer/JoinCostModel.java`:51
- `diesel/storage/avro/AdaptiveCompressionManager.java`:420

#### 15. java:S1143 — Jump statements should not occur in "finally" blocks (1 проблема)

- **Severity / Type:** CRITICAL / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 686 (21.1%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** `return`/`break`/`continue` в `finally` подавляет исключения и неожиданно меняет поток управления.

**Как исправлять:**
1. Вынести управляющий код из `finally` в `try` после очистки.
2. В `finally` оставить только освобождение ресурсов/логирование.

**Примеры сообщений Sonar:**
- `Remove this throw statement from this finally block.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/Database.java`:3326

#### 16. java:S1175 — The signature of "finalize()" should match that of "Object.finalize()" (1 проблема)

- **Severity / Type:** CRITICAL / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 687 (21.1%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Метод `finalize()` объявлен с неверной сигнатурой — он не будет вызван как финализатор (или это случайное совпадение имени).

**Как исправлять:**
1. Переименовать метод в осмысленное имя (cleanup/close) или удалить.
2. Для освобождения ресурсов использовать try-with-resources/Cleaner, а не финализацию.

**Примеры сообщений Sonar:**
- `Rename this method to avoid any possible confusion with Object.finalize().` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/executor/parallel/AggregateMerger.java`:95

#### 17. java:S5994 — Regex patterns following a possessive quantifier should not always fail (1 проблема)

- **Severity / Type:** CRITICAL / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 688 (21.1%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** После possessивного квантификатора идёт подшаблон, который не может совпасть — часть шаблона всегда мертва.

**Как исправлять:**
1. Переписать шаблон: убрать конфликтующий подшаблон или заменить possessive квантификатор на жадный/ленивый.
2. Добавить тест на реальных входных строках, где должен срабатывать regex.

**Примеры сообщений Sonar:**
- `Change this impossible to match sub-pattern that conflicts with the previous possessive quantifier.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/QueryParser.java`:424

#### 18. java:S1163 — Exceptions should not be thrown in finally blocks (1 проблема)

- **Severity / Type:** CRITICAL / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 689 (21.1%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Бросок исключения из `finally` перекрывает исходное исключение из `try`.

**Как исправлять:**
1. Перенести `throw` из `finally` в `try`/`catch` или выполнить проверку после блока очистки.
2. В `finally` оставить только закрытие ресурсов/очистку, логируя ошибки закрытия.

**Примеры сообщений Sonar:**
- `Refactor this code to not throw exceptions in finally blocks.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/Database.java`:3326

#### 19. java:S131 — "switch" statements should have "default" clauses (1 проблема)

- **Severity / Type:** CRITICAL / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 690 (21.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** `switch` без ветки `default` не покрывает новые значения `enum`/неожиданные числа.

**Как исправлять:**
1. Добавить `default:` с явным поведением: `throw new IllegalArgumentException(...)` или осмысленный fallback + комментарий.
2. Для `switch`-выражений по `enum` — указать все значения и `default` при необходимости.

**Примеры сообщений Sonar:**
- `Add a default case to this switch.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `src/test/java/diesel/AvroBloomFilterTest.java`:417

#### 20. java:S1598 — Package declaration should match source file directory (1 проблема)

- **Severity / Type:** CRITICAL / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 691 (21.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Путь файла не соответствует объявленному `package` — проблемы с classpath, сборкой и рефлексией.

**Как исправлять:**
1. Переместить файл в каталог, соответствующий пакету (или исправить `package` под фактическое расположение).
2. Обновить импорты/ссылки и прогнать `make compile`.

**Примеры сообщений Sonar:**
- `This file "EnhancedRowStorageTest.java" should be located in "diesel\storage" directory, not in "C:\Users\user\IdeaProjects\dieseldb\src\test\java\diesel".` (1×)

**Локации (1 проблема, все 1 файлов):**
- `src/test/java/diesel/EnhancedRowStorageTest.java`:1

#### 21. java:S2447 — "null" should not be returned from a "Boolean" method (1 проблема)

- **Severity / Type:** CRITICAL / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 692 (21.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Метод возвращает `Boolean` и может вернуть `null`, что приведёт к NPE при авто-распаковке.

**Как исправлять:**
1. Вернуть примитив `boolean` или `Optional<Boolean>`; либо явно вернуть `true`/`false` с комментарием.
2. Обновить вызывающий код, чтобы убрать null-проверки, если контракт стал non-null.

**Примеры сообщений Sonar:**
- `Null is returned but a "Boolean" is expected.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/storage/DelimitedByteParser.java`:289

#### 22. java:S2692 — "indexOf" checks should not be for positive numbers (1 проблема)

- **Severity / Type:** CRITICAL / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 693 (21.3%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Проверка `indexOf(...) > 0` пропускает валидный индекс 0 (начало строки/коллекции) — логическая ошибка.

**Как исправлять:**
1. Заменить `> 0` на `>= 0` либо на `contains(...)`/`startsWith(...)`.
2. Проверить тесты на поиск в начале строки.

**Примеры сообщений Sonar:**
- `0 is a valid index, but is ignored by this check.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/Database.java`:4870

#### 23. java:S5361 — "String#replace" should be preferred to "String#replaceAll" (1 проблема)

- **Severity / Type:** CRITICAL / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 694 (21.3%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** `replaceAll()` используется для замены обычной строки, хотя аргумент не содержит regex-метасимволов.

**Как исправлять:**
1. Заменить `replaceAll("literal", replacement)` на `replace("literal", replacement)`.
2. Убедиться, что regex-семантика не требуется (иначе оставить `replaceAll` с `Pattern.quote`).

**Примеры сообщений Sonar:**
- `Replace this call to "replaceAll()" by a call to the "replace()" method.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/net/SslContextFactory.java`:342

#### 24. python:S1192 — String literals should not be duplicated (1 проблема)

- **Severity / Type:** CRITICAL / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 695 (21.3%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** В Python-скрипте один и тот же строковый литерал повторяется 3+ раза.

**Как исправлять:**
1. Вынести литерал в константу модуля (`MY_CONST = ...`) в верхней части файла.
2. Заменить все вхождения; проверить запуск скрипта.

**Примеры сообщений Sonar:**
- `Define a constant instead of duplicating this literal 'new Object[]{' 3 times.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/replace_finerst.py`:19

### ⚠️ MAJOR (73 правила, 1753 проблемы)

#### 25. java:S106 — Standard outputs should not be used directly to log anything (256 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 28 | **Доля от всех проблем:** 7.9% | **Накопительно:** 951 (29.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Используется `System.out`/`System.err` вместо логгера — нет уровней, времени и управления выводом.

**Как исправлять:**
1. Заменить на `LOGGER.info(...)` / `LOGGER.warn(...)` / `LOGGER.debug(...)` (Log4j/Jul — что уже используется в классе).
2. Если `System.out` — публичный контракт CLI/бенчмарка (вывод данных пользователю), инкапсулировать в один метод вывода или пометить `@SuppressWarnings("java:S106")` с комментарием.
3. Для серверных классов исключить прямой stdout полностью.

**Примеры сообщений Sonar:**
- `Replace this use of System.out by a logger.` (186×)
- `Replace this use of System.err by a logger.` (70×)

**Локации (256 проблем, топ-10 из 28 файлов):**
- `diesel/backup/DieselRestore.java`:31, 37, 41, 53, 68 … (+67)
- `diesel/backup/DieselBackup.java`:26, 31, 36, 44, 56 … (+35)
- `diesel/backup/PhysicalRestore.java`:42, 43, 44, 47, 51 … (+18)
- `diesel/replication/ReplicationApplyPipeline.java`:59, 63, 86, 100, 105 … (+17)
- `diesel/replication/LogicalDecoder.java`:53, 55, 59, 70, 80 … (+7)
- `diesel/backup/RestoreTool.java`:27, 39, 43, 49, 50 … (+5)
- `diesel/backup/DumpTool.java`:39, 43, 49, 50, 51 … (+4)
- `diesel/Database.java`:6116, 6121, 6130, 6139, 6150 … (+4)
- `diesel/backup/PhysicalBackup.java`:69, 70, 74, 93, 114 … (+1)
- `diesel/LibpqClientHandler.java`:62, 65, 70, 249, 382 … (+1)
- … ещё 18 файлов (см. JSON/API)

#### 26. java:S5869 — Character classes in regular expressions should not contain the same character twice (178 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 19 | **Доля от всех проблем:** 5.5% | **Накопительно:** 1,129 (34.7%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** В `[...]` регулярного выражения символ или диапазон повторяется (например `[a-zA-Z_a-z]`).

**Как исправлять:**
1. Удалить дубликаты и пересечения диапазонов, оставить эквивалентный минимальный класс.
2. Упростить до `\w`, `\d`, `\s`, если семантика совпадает (учитывать Unicode-флаги).
3. Прогнать тесты regex-парсера (`RegexRobustnessTest` и парсерные тесты).

**Примеры сообщений Sonar:**
- `Remove duplicates in this character class.` (178×)

**Локации (178 проблем, топ-10 из 19 файлов):**
- `diesel/QueryParser.java`:129, 131, 237, 284, 296 … (+21)
- `diesel/Database.java`:7123, 7125, 7127, 7128, 7175 … (+4)
- `diesel/expression/sql/CanonicalSqlRewriter.java`:356, 558, 589
- `diesel/optimizer/SubqueryUnnester.java`:10, 11, 13
- `diesel/SubqueryParser.java`:459, 1294, 1458
- `diesel/benchmarks/tpch/TpcHQueries.java`:70, 75
- `diesel/SelectQuery.java`:6442, 6470
- `diesel/sharding/DistributedAggregate.java`:15, 16
- `diesel/sharding/DistributedQueryPlanner.java`:14, 16
- `diesel/trigger/TriggerExecutor.java`:22, 26
- … ещё 9 файлов (см. JSON/API)

#### 27. java:S2925 — "Thread.sleep" should not be used in tests (119 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 59 | **Доля от всех проблем:** 3.7% | **Накопительно:** 1,248 (38.3%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Тест использует `Thread.sleep()` для синхронизации или ожидания — медленно и нестабильно.

**Как исправлять:**
1. Заменить на `Awaitility.await().atMost(...).until(...)` (уже есть в зависимостях).
2. Для координации потоков использовать `CountDownLatch`/`CyclicBarrier`/`Condition`/`LockSupport`.
3. Для бенчмарков — изолировать sleep в helper и при необходимости `@SuppressWarnings("java:S2925")` с комментарием; для тестов асинхронщины — polling через Awaitility.

**Примеры сообщений Sonar:**
- `Remove this use of "Thread.sleep()".` (119×)

**Локации (119 проблем, топ-10 из 59 файлов):**
- `src/test/java/diesel/replication/raft/BaseRaftTest.java`:171, 175, 263, 273, 283 … (+2)
- `src/test/java/diesel/replication/raft/RaftElectionTest.java`:74, 122, 141, 209, 250
- `src/test/java/diesel/CancelTimerTest.java`:71, 121, 173, 211
- `src/test/java/diesel/OldVersionTimeoutTest.java`:83, 119, 179, 232
- `src/test/java/diesel/OnlineAlterTest.java`:101, 106, 138, 217
- `src/test/java/diesel/replication/raft/SplitBrainTest.java`:80, 126, 247, 289
- `src/test/java/diesel/AlterLockTest.java`:107, 132, 347
- `src/test/java/diesel/ChainDeadlockTest.java`:43, 64, 168
- `src/test/java/diesel/DeadlockOverheadTest.java`:98, 158, 204
- `src/test/java/diesel/DeadlockTest.java`:41, 96, 224
- … ещё 49 файлов (см. JSON/API)

#### 28. java:S6206 — Records should be used instead of ordinary classes when representing immutable data structure (95 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 88 | **Доля от всех проблем:** 2.9% | **Накопительно:** 1,343 (41.2%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Класс — неизменяемая структура данных (private final поля, конструктор, геттеры/equals/hashCode/toString), которую можно заменить `record`.

**Как исправлять:**
1. Заменить на `record Name(Type a, Type b) {}` с компактным конструктором при валидации.
2. Проверить отсутствие наследования, изменяемых полей и зависимостей от `getX()`-нейминга (в record методы называются `x()`).
3. Проверить отражение/сериализацию (Jackson, Avro, Gson) и при необходимости добавить совместимые методы.

**Примеры сообщений Sonar:**
- `Refactor this class declaration to use 'record AlterTableAddCheckConstraintQuery(CheckConstraint constraint)'.` (1×)
- `Refactor this class declaration to use 'record AlterTableAddForeignKeyQuery(ForeignKeyConstraint constraint)'.` (1×)
- `Refactor this class declaration to use 'record AlterTableExchangePartitionQuery(String tableName, String partitionName, String ...)'.` (1×)

**Локации (95 проблем, топ-10 из 88 файлов):**
- `diesel/SelectQuery.java`:682, 717, 732, 747, 776 … (+1)
- `diesel/optimizer/ColumnStatistics.java`:10, 33
- `diesel/partition/Subpartition.java`:18, 144
- `diesel/AlterTableExchangePartitionQuery.java`:11
- `diesel/benchmarks/tpch/TpcHDataset.java`:10
- `diesel/bulk/BulkLoadOptions.java`:13
- `diesel/cache/CacheKey.java`:12
- `diesel/CommitPreparedTransactionQuery.java`:6
- `diesel/concurrency/Lock.java`:11
- `diesel/concurrency/LockTimeoutManager.java`:171
- … ещё 78 файлов (см. JSON/API)

#### 29. java:S1068 — Unused "private" fields should be removed (91 проблема)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 38 | **Доля от всех проблем:** 2.8% | **Накопительно:** 1,434 (44.0%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Приватное поле объявлено, но нигде не читается.

**Как исправлять:**
1. Удалить поле и все присваивания ему (если RHS имеет side effects — оставить вызов).
2. Если поле оставлено намеренно для будущего/сериализации — `@SuppressWarnings("unused")` + комментарий с причиной.

**Примеры сообщений Sonar:**
- `Remove this unused "database" private field.` (6×)
- `Remove this unused "batchSize" private field.` (2×)
- `Remove this unused "headerRead" private field.` (2×)

**Локации (91 проблема, топ-10 из 38 файлов):**
- `diesel/storage/page/PageHeader.java`:42, 43, 44, 45, 46 … (+9)
- `diesel/CliRepl.java`:167, 168, 169, 170, 171 … (+7)
- `diesel/backup/LogicalRestore.java`:10, 12, 13, 14, 15 … (+1)
- `diesel/backup/LogicalDump.java`:10, 13, 14, 15
- `diesel/logging/DieselRedactionTurboFilter.java`:24, 28, 32, 36
- `diesel/QueryOptimizer.java`:61, 62, 232, 233
- `diesel/Database.java`:278, 279, 280
- `diesel/DumpAccess.java`:148, 150, 153
- `diesel/LibpqClientHandler.java`:31, 33, 34
- `diesel/QueryParser.java`:248, 250, 256
- … ещё 28 файлов (см. JSON/API)

#### 30. java:S1168 — Empty arrays and collections should be returned instead of null (77 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 29 | **Доля от всех проблем:** 2.4% | **Накопительно:** 1,511 (46.4%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Метод возвращает `null` для массива/коллекции вместо пустой коллекции — вызовы падают на итерации.

**Как исправлять:**
1. Возвращать `Collections.emptyList()/emptyMap()/emptySet()`, `new Type[0]` или `List.of()`/`Map.of()`.
2. Если вызывающий код мутирует результат — `new ArrayList<>()`/`new HashMap<>()`.
3. Убрать лишние null-проверки у вызывающих после изменения контракта.

**Примеры сообщений Sonar:**
- `Return an empty collection instead of null.` (38×)
- `Return an empty array instead of null.` (23×)
- `Return an empty map instead of null.` (16×)

**Локации (77 проблем, топ-10 из 29 файлов):**
- `diesel/SelectQuery.java`:3049, 4393, 4400, 4404, 4427 … (+16)
- `diesel/storage/avro/AvroPrimaryKeyIndex.java`:652, 674, 689, 694, 698 … (+2)
- `diesel/security/tde/WalCipher.java`:114, 118, 122, 134, 150 … (+1)
- `diesel/types/ArrayType.java`:60, 189, 205, 309
- `diesel/cache/QueryResultCache.java`:94, 99, 104
- `diesel/QueryParser.java`:4626, 7879, 9074
- `diesel/storage/avro/AvroRowStorage.java`:113, 115, 118
- `diesel/storage/JsonlRowReader.java`:313, 320, 330
- `diesel/storage/page/SlottedPageLayout.java`:127, 131, 136
- `diesel/net/SniSelector.java`:249, 254
- … ещё 19 файлов (см. JSON/API)

#### 31. java:S127 — "for" loop stop conditions should be invariant (74 проблемы)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 27 | **Доля от всех проблем:** 2.3% | **Накопительно:** 1,585 (48.6%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Счётчик `for`-цикла изменяется внутри тела — условие завершения становится неочевидным и легко уйти в бесконечный цикл.

**Как исправлять:**
1. Ввести отдельную переменную-индекс и использовать `while`, либо управлять счётчиком только в `for`-заголовке.
2. Переписать обход через `Iterator`/`for-each`.
3. Убедиться, что семантика пропуска/перехода сохранена (тесты).

**Примеры сообщений Sonar:**
- `Refactor the code in order to not assign to this loop counter from within the loop body.` (74×)

**Локации (74 проблемы, топ-10 из 27 файлов):**
- `diesel/QueryParser.java`:2775, 2776, 2777, 2796, 3373 … (+17)
- `diesel/CliRepl.java`:266, 269, 272, 278, 281 … (+6)
- `diesel/bulk/CopyDelimitedReader.java`:172, 191, 210, 214, 226
- `diesel/setop/SetOperationParser.java`:257, 262, 271, 362, 367
- `diesel/backup/DieselRestore.java`:71, 78
- `diesel/bulk/CsvBulkReader.java`:151, 172
- `diesel/expression/sql/CanonicalSqlRewriter.java`:489, 810
- `diesel/sharding/DistributedQueryPlanner.java`:257, 300
- `diesel/SqlLexer.java`:96, 99
- `diesel/storage/CsvRowReader.java`:364, 468
- … ещё 17 файлов (см. JSON/API)

#### 32. java:S1854 — Unused assignments should be removed (72 проблемы)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 38 | **Доля от всех проблем:** 2.2% | **Накопительно:** 1,657 (50.9%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Локальной переменной присвоено значение, которое не читается до перезаписи/выхода.

**Как исправлять:**
1. Удалить присваивание или переменную; если правая часть имеет побочный эффект — оставить только вызов.
2. Не трогать поля/мутабельные объекты с побочными эффектами (List/Map/Atomic) без анализа.

**Примеры сообщений Sonar:**
- `Remove this useless assignment to local variable "e1".` (4×)
- `Remove this useless assignment to local variable "e2".` (3×)
- `Remove this useless assignment to local variable "backup".` (2×)

**Локации (72 проблемы, топ-10 из 38 файлов):**
- `src/test/java/diesel/wal/GroupCommitCoordinatorTest.java`:85, 86, 87, 88, 103 … (+4)
- `diesel/LibpqClientHandler.java`:230, 489, 492, 519, 522 … (+1)
- `diesel/QueryParser.java`:2145, 5927, 6509, 6599, 8561
- `diesel/wal/WALSegment.java`:435, 756, 780, 781, 782
- `src/test/java/diesel/checksum/CRC32CThroughputTest.java`:39, 44, 126, 131
- `src/test/java/diesel/logging/DieselSamplingTurboFilterTest.java`:142, 143, 144, 145
- `diesel/partition/PartitionPruner.java`:128, 140
- `diesel/storage/avro/AvroRowStorage.java`:343, 344
- `src/test/java/diesel/AvroRestoreManagerTest.java`:298, 316
- `src/test/java/diesel/checksum/CorruptionDetectionTest.java`:50, 71
- … ещё 28 файлов (см. JSON/API)

#### 33. java:S1172 — Unused method parameters should be removed (70 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 51 | **Доля от всех проблем:** 2.1% | **Накопительно:** 1,727 (53.0%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Параметр метода не используется в теле.

**Как исправлять:**
1. Удалить параметр и обновить все вызовы (IDE Change Signature / поиск вызовов).
2. Для `@Override`/интерфейсов и публичного API внешних клиентов — оставить параметр, добавить `@SuppressWarnings("java:S1172")` с комментарием.
3. Проверить рефлексию/сериализацию, завязанные на сигнатуру.

**Примеры сообщений Sonar:**
- `Remove this unused method parameter "database".` (5×)
- `Remove this unused method parameter "tableName".` (5×)
- `Remove this unused method parameter "combinedColumnTypes".` (3×)

**Локации (70 проблем, топ-10 из 51 файлов):**
- `diesel/QueryParser.java`:2487, 2502, 5557, 8106, 8119 … (+1)
- `diesel/SelectQuery.java`:1736, 1754, 3713, 4720
- `diesel/executor/vectorized/VectorizedExpression.java`:333, 354, 375
- `diesel/storage/avro/AvroSecondaryIndexManager.java`:45, 420, 553
- `diesel/benchmarks/tpch/TpcHDataGenerator.java`:158, 169
- `diesel/net/libpq/LibpqMessageDecoder.java`:170, 193
- `diesel/QuerySyntaxException.java`:4, 8
- `diesel/storage/avro/AvroQueryExecutor.java`:235, 334
- `diesel/storage/avro/AvroStatistics.java`:178, 205
- `diesel/storage/json/JsonSchemaInference.java`:224, 332
- … ещё 41 файлов (см. JSON/API)

#### 34. java:S6213 — Restricted Identifiers should not be used as Identifiers (69 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 26 | **Доля от всех проблем:** 2.1% | **Накопительно:** 1,796 (55.1%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** В качестве имени используется restricted identifier Java (`record`, `sealed`, `permits`, `yield`, `var`).

**Как исправлять:**
1. Переименовать переменную/метод/параметр по смыслу: `record` → `avroRecord`/`logRecord`/`schemaRecord`, `sealed` → `isSealed`/`sealedFlag`, `yield` → `value`/`result`.
2. Обновить все использования в области видимости; IDE Rename безопаснее ручного поиска.

**Примеры сообщений Sonar:**
- `Rename this variable to not match a restricted identifier.` (60×)
- `Rename this method to not match a restricted identifier.` (9×)

**Локации (69 проблем, топ-10 из 26 файлов):**
- `diesel/UndoLog.java`:475, 501, 515, 559, 583 … (+5)
- `diesel/materializedview/MaterializedViewDeltaJournal.java`:94, 108, 133, 150, 162 … (+2)
- `diesel/storage/page/PageCipher.java`:178, 230, 241, 266, 270 … (+2)
- `diesel/security/AuditLogger.java`:145, 273, 311, 324, 340 … (+1)
- `diesel/security/tde/WalCipher.java`:90, 112, 152, 161
- `src/test/java/diesel/recovery/CheckpointRecordTest.java`:16, 26, 36, 201
- `diesel/bulk/CopyDelimitedReader.java`:80, 137, 182
- `diesel/bulk/CsvBulkReader.java`:65, 119, 161
- `src/test/java/diesel/storage/page/CheckpointManagerTest.java`:102, 156, 321
- `src/test/java/diesel/storage/page/CheckpointRecoveryStartsAtLastCheckpointTest.java`:96, 152, 181
- … ещё 16 файлов (см. JSON/API)

#### 35. java:S107 — Methods should not have too many parameters (51 проблема)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 25 | **Доля от всех проблем:** 1.6% | **Накопительно:** 1,847 (56.7%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Метод/конструктор принимает больше 7 параметров — легко перепутать аргументы.

**Как исправлять:**
1. Сгруппировать параметры в parameter object / record-контекст (`QueryParserContext`, `TableOptions`) или Builder для конструкторов.
2. Обновить все вызовы; поведение сохранить.
3. Не смешивать рефакторинг с изменением логики.

**Примеры сообщений Sonar:**
- `Constructor has 8 parameters, which is greater than 7 authorized.` (13×)
- `Constructor has 9 parameters, which is greater than 7 authorized.` (8×)
- `Constructor has 10 parameters, which is greater than 7 authorized.` (4×)

**Локации (51 проблема, топ-10 из 25 файлов):**
- `diesel/QueryParser.java`:700, 801, 898, 4853, 6043 … (+3)
- `diesel/CreateTableQuery.java`:81, 89, 97, 107, 119
- `diesel/Database.java`:1174, 1182, 1192, 1204
- `diesel/SelectQuery.java`:582, 638, 856, 868
- `diesel/storage/DelimitedByteParser.java`:154, 468, 561, 605
- `diesel/wal/WALConfig.java`:181, 636, 678
- `diesel/function/CreateFunctionQuery.java`:27, 34
- `diesel/function/SqlFunction.java`:43, 50
- `diesel/setop/SetOperationExecutor.java`:41, 52
- `diesel/SubqueryParser.java`:468, 783
- … ещё 15 файлов (см. JSON/API)

#### 36. java:S1141 — Try-catch blocks should not be nested (38 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 21 | **Доля от всех проблем:** 1.2% | **Накопительно:** 1,885 (57.9%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Вложенные `try/catch` усложняют обработку ошибок и скрывают реальные причины.

**Как исправлять:**
1. Вынести внутренний `try` в отдельный приватный метод.
2. Если оба `try` ловят разные исключения с одинаковой обработкой — объединить в multi-catch `catch (A | B e)`.

**Примеры сообщений Sonar:**
- `Extract this nested try block into a separate method.` (38×)

**Локации (38 проблем, топ-10 из 21 файлов):**
- `diesel/CliRepl.java`:780, 792, 908, 917, 927
- `diesel/Database.java`:382, 530, 1048, 3252, 8387
- `diesel/DatabaseServer.java`:406, 422, 433, 461
- `diesel/LegacyProtocolAdapter.java`:117, 136
- `diesel/storage/avro/AvroHashPartitioner.java`:365, 381
- `diesel/storage/page/PageManager.java`:561, 567
- `diesel/tx/CoordinatorLog.java`:155, 163
- `diesel/tx/TwoPhaseCommitCoordinator.java`:52, 71
- `diesel/wal/WALWriter.java`:264, 274
- `diesel/benchmarks/tpch/TpcHBenchmark.java`:35
- … ещё 11 файлов (см. JSON/API)

#### 37. java:S3358 — Ternary operators should not be nested (38 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 13 | **Доля от всех проблем:** 1.2% | **Накопительно:** 1,923 (59.0%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Вложенные тернарные операторы трудно читать.

**Как исправлять:**
1. Развернуть в `if/else` (или `switch`-выражение) либо вынести в отдельную переменную/метод с осмысленным именем.
2. Сохранить ленивость вычислений (не вычислять лишние ветки).

**Примеры сообщений Sonar:**
- `Extract this nested ternary operation into an independent statement.` (38×)

**Локации (38 проблем, топ-10 из 13 файлов):**
- `diesel/QueryParser.java`:642, 2211, 5354, 5704, 5720 … (+5)
- `diesel/Database.java`:4397, 5845, 5846, 5847, 5849 … (+4)
- `diesel/SelectQuery.java`:1566, 5973, 5977, 5981
- `diesel/sharding/DistributedJoinPlanner.java`:94, 96, 97
- `diesel/executor/vectorized/VectorizedAggregate.java`:30, 243
- `diesel/CopyQuery.java`:34
- `diesel/setop/SetOperationExecutor.java`:142
- `diesel/storage/avro/AvroTransactionManager.java`:619
- `diesel/SubqueryParser.java`:1902
- `diesel/types/BitType.java`:28
- … ещё 3 файлов (см. JSON/API)

#### 38. java:S5843 — Regular expressions should not be too complicated (37 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 10 | **Доля от всех проблем:** 1.1% | **Накопительно:** 1,960 (60.2%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Сложность регулярного выражения выше 20 — тяжело читать и сопровождать, риск ReDoS.

**Как исправлять:**
1. Разбить шаблон на именованные константы-фрагменты (`Pattern.compile(PART1 + PART2 + ...)`).
2. Упростить чередования/группы, использовать possessive/atomic квантификаторы, избегать лишних lookaround.
3. Покрыть тестами позитивные/негативные примеры.

**Примеры сообщений Sonar:**
- `Simplify this regular expression to reduce its complexity from 21 to the 20 allowed.` (5×)
- `Simplify this regular expression to reduce its complexity from 34 to the 20 allowed.` (3×)
- `Simplify this regular expression to reduce its complexity from 22 to the 20 allowed.` (2×)

**Локации (37 проблем, все 10 файлов):**
- `diesel/QueryParser.java`:129, 135, 170, 175, 180 … (+21)
- `diesel/Database.java`:7123, 7127
- `diesel/SubqueryResolver.java`:162, 264
- `diesel/CreateAvroIndexQuery.java`:15
- `diesel/expression/sql/CanonicalSqlRewriter.java`:18
- `diesel/optimizer/SubqueryUnnester.java`:10
- `diesel/sharding/ColocatedJoinChecker.java`:9
- `diesel/sharding/DistributedAggregate.java`:15
- `diesel/SubqueryParser.java`:146
- `diesel/types/IntervalType.java`:22

#### 39. java:S1117 — Local variables should not shadow class fields (35 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 17 | **Доля от всех проблем:** 1.1% | **Накопительно:** 1,995 (61.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Локальная переменная/параметр перекрывает поле класса — легко случайно обратиться не к тому.

**Как исправлять:**
1. Переименовать локальную переменную (`tables` → `localTables`) или использовать `this.tables` для поля.
2. Проверить все использования в методе.

**Примеры сообщений Sonar:**
- `Rename "tables" which hides the field declared at line 241.` (5×)
- `Rename "columns" which hides the field declared at line 184.` (3×)
- `Rename "name" which hides the field declared at line 183.` (3×)

**Локации (35 проблем, топ-10 из 17 файлов):**
- `diesel/Table.java`:1329, 1930, 1998, 2001, 2015 … (+3)
- `diesel/Database.java`:2056, 2163, 6160, 6598, 6684 … (+1)
- `diesel/BTreeIndex.java`:699, 714, 729
- `diesel/LibpqClientHandler.java`:176, 177
- `diesel/SelectQuery.java`:2208, 6209
- `diesel/storage/JsonlSchemaManager.java`:512, 578
- `src/test/java/diesel/CsvTsvHeaderMappingTest.java`:186, 330
- `diesel/cte/CommonTableExpression.java`:93
- `diesel/observability/AdminApiHandler.java`:60
- `diesel/storage/avro/AvroSecondaryIndexManager.java`:465
- … ещё 7 файлов (см. JSON/API)

#### 40. java:S112 — Generic exceptions should never be thrown (32 проблемы)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 22 | **Доля от всех проблем:** 1.0% | **Накопительно:** 2,027 (62.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Бросается `RuntimeException`/`Exception`/`Throwable` вместо предметного исключения.

**Как исправлять:**
1. Заменить на доменное исключение (`QuerySyntaxException`, `DieselException`, `IllegalArgumentException`) с сообщением и cause.
2. Сохранить текст сообщения для обратной совместимости тестов.

**Примеры сообщений Sonar:**
- `Define and throw a dedicated exception instead of using a generic one.` (32×)

**Локации (32 проблемы, топ-10 из 22 файлов):**
- `diesel/SelectQuery.java`:1306, 2629, 2635, 2657, 2663
- `diesel/net/libpq/ScramSha256.java`:53, 153, 166, 178
- `diesel/backup/PhysicalBackup.java`:109, 129
- `diesel/Database.java`:3699, 3861
- `diesel/replication/raft/RaftLog.java`:63, 292
- `diesel/backup/LogicalDump.java`:27
- `diesel/backup/LogicalRestore.java`:34
- `diesel/backup/PhysicalRestore.java`:83
- `diesel/backup/PitrManager.java`:159
- `diesel/QueryExecutor.java`:51
- … ещё 12 файлов (см. JSON/API)

#### 41. java:S2259 — Null pointers should not be dereferenced (31 проблема)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 16 | **Доля от всех проблем:** 1.0% | **Накопительно:** 2,058 (63.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Значение может быть `null`, а код разыменовывает его — возможен `NullPointerException`.

**Как исправлять:**
1. Добавить явную проверку `if (x == null) ...` / `Objects.requireNonNull(x, "msg")` / ранний возврат.
2. Для `Optional`-источников — `orElseThrow(...)`; для методов, возвращающих nullable-коллекции — исправить по S1168.
3. Проверить контракт вызываемого метода (может ли реально вернуть null) и добавить тест.

**Примеры сообщений Sonar:**
- `A "NullPointerException" could be thrown; "table" is nullable here.` (4×)
- `A "NullPointerException" could be thrown; "text()" can return null.` (4×)
- `"NullPointerException" will be thrown when invoking method "value()".` (3×)

**Локации (31 проблема, топ-10 из 16 файлов):**
- `diesel/benchmarks/tpch/TpcHReferenceCalculator.java`:396, 525, 555, 594, 722
- `diesel/Database.java`:2255, 4289, 4303, 6346
- `diesel/benchmarks/tpcc/TpcCAcidChecker.java`:51, 86, 97
- `diesel/benchmarks/tpcc/TpcCWorkload.java`:336, 339, 395
- `diesel/executor/vectorized/VectorizedExpression.java`:186, 191, 196
- `diesel/QueryParser.java`:5739, 5926
- `diesel/storage/json/JsonPathResolver.java`:112, 190
- `diesel/array/ArrayGinIndex.java`:115
- `diesel/concurrency/TransactionRetry.java`:57
- `diesel/fts/Tokenizer.java`:84
- … ещё 6 файлов (см. JSON/API)

#### 42. java:S1144 — Unused "private" methods should be removed (26 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 16 | **Доля от всех проблем:** 0.8% | **Накопительно:** 2,084 (64.0%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Приватный метод/конструктор нигде не вызывается.

**Как исправлять:**
1. Удалить метод и его импорты, если он не используется.
2. Если нужен для рефлексии/будущего — `@SuppressWarnings("unused")` + комментарий.

**Примеры сообщений Sonar:**
- `Remove this unused private "InsertQuery" constructor.` (2×)
- `Remove this unused private "appendInsert" method.` (1×)
- `Remove this unused private "canUseSpecializedHashJoinForOrConditions" method.` (1×)

**Локации (26 проблем, топ-10 из 16 файлов):**
- `diesel/Database.java`:1292, 1301, 8948
- `diesel/expression/sql/CanonicalSqlRewriter.java`:453, 467, 778
- `diesel/SelectQuery.java`:582, 3713, 5890
- `diesel/storage/avro/AvroRangePartitioner.java`:656, 662, 669
- `diesel/InsertQuery.java`:90, 94
- `diesel/QueryParser.java`:2477, 5878
- `diesel/logging/DieselLogConfig.java`:509
- `diesel/TransactionTableSnapshot.java`:307
- `diesel/wal/WALSegment.java`:101
- `src/test/java/diesel/CopyAlgorithmTest.java`:198
- … ещё 6 файлов (см. JSON/API)

#### 43. java:S125 — Sections of code should not be commented out (26 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 22 | **Доля от всех проблем:** 0.8% | **Накопительно:** 2,110 (64.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Закомментированный фрагмент кода засоряет файл.

**Как исправлять:**
1. Удалить закомментированный код (история доступна в git).
2. Если это пояснение/пример — переоформить как обычный комментарий или Javadoc.

**Примеры сообщений Sonar:**
- `This block of commented-out lines of code should be removed.` (26×)

**Локации (26 проблем, топ-10 из 22 файлов):**
- `src/test/java/diesel/recovery/AnalysisTest.java`:131, 154, 157
- `diesel/backup/IncrementalBackup.java`:163, 421
- `diesel/SelectQuery.java`:1365, 1493
- `diesel/Database.java`:6606
- `diesel/LibpqClientHandler.java`:682
- `diesel/storage/avro/AvroPrimaryKeyIndex.java`:337
- `diesel/storage/avro/SchemaCompatibilityChecker.java`:245
- `diesel/storage/page/BufferPool.java`:537
- `diesel/UndoLog.java`:244
- `src/test/java/diesel/AvroHashPartitionerTest.java`:135
- … ещё 12 файлов (см. JSON/API)

#### 44. java:S6397 — Character classes in regular expressions should not contain only one character (24 проблемы)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.7% | **Накопительно:** 2,134 (65.5%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Класс из одного символа `[x]` избыточен (или маскирует ошибку экранирования).

**Как исправлять:**
1. Заменить `[x]` на `x`, `[.]` на `\.`, `[$]` на `\$` и т.п.
2. Проверить тесты regex после замены.

**Примеры сообщений Sonar:**
- `Replace this character class by the character itself.` (24×)

**Локации (24 проблемы, все 2 файлов):**
- `diesel/QueryParser.java`:287, 328, 336, 365, 371, 373
- `diesel/types/TypeOperatorSql.java`:11, 30, 33, 35

#### 45. java:S5998 — Regular expressions should not overflow the stack (21 проблема)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 7 | **Доля от всех проблем:** 0.6% | **Накопительно:** 2,155 (66.1%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Вложенные/неограниченные квантификаторы приводят к переполнению стека или катастрофическому бэктрекингу на длинных входах.

**Как исправлять:**
1. Заменить вложенные квантификаторы на possessive/atomic (`++`, `*+`, `(?>)`) или переписать на однопроходный сканер.
2. Разбить сложный шаблон на шаги/ограничить вход.
3. Добавить тест с длинной строкой (например 10k+ символов).

**Примеры сообщений Sonar:**
- `Refactor this repetition that can lead to a stack overflow for large inputs.` (21×)

**Локации (21 проблема, все 7 файлов):**
- `diesel/QueryParser.java`:237, 253, 273, 378
- `diesel/array/ArraySql.java`:12
- `diesel/expression/sql/CanonicalSqlRewriter.java`:18
- `diesel/jsonb/JsonbSql.java`:12
- `diesel/partition/PartitionPruningIntegration.java`:222
- `diesel/sharding/DistributedQueryPlanner.java`:14
- `diesel/types/TypeOperatorSql.java`:10

#### 46. java:S6885 — Use built-in "Math.clamp" methods (20 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 11 | **Доля от всех проблем:** 0.6% | **Накопительно:** 2,175 (66.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Ручной clamp через `Math.max(min, Math.min(v, max))` (Java 21).

**Как исправлять:**
1. Заменить на `Math.clamp(value, min, max)` (и `Math.clamp(long, long, long)`/`float`/`double` по типу).
2. Убедиться, что `min <= max` и семантика границ совпадает.

**Примеры сообщений Sonar:**
- `Use "Math.clamp" instead of "Math.min" or "Math.max".` (20×)

**Локации (20 проблем, топ-10 из 11 файлов):**
- `diesel/executor/vectorized/SimdAccelerator.java`:47, 51, 55, 149, 164
- `diesel/optimizer/CostEstimator.java`:117, 227, 264, 305
- `diesel/storage/page/AdaptiveFlushStrategy.java`:81, 144
- `diesel/window/WindowFrameEvaluator.java`:38, 39
- `diesel/ConfigLoader.java`:496
- `diesel/Database.java`:7621
- `diesel/executor/parallel/ParallelScanExecutor.java`:104
- `diesel/net/CompressionHandshakeHandler.java`:126
- `diesel/optimizer/PlanFeedback.java`:55
- `diesel/optimizer/RuntimeStats.java`:15
- … ещё 1 файлов (см. JSON/API)

#### 47. java:S6126 — String multiline concatenation should be replaced with Text Blocks (19 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 11 | **Доля от всех проблем:** 0.6% | **Накопительно:** 2,194 (67.3%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Многострочная склейка строк через `+` заменяется text block.

**Как исправлять:**
1. Переписать в `"""..."""`, сохранив переводы строк и отступы (использовать `\` для trim или `stripIndent`).
2. Проверить тесты сравнения строк.

**Примеры сообщений Sonar:**
- `Replace this String concatenation with Text block.` (19×)

**Локации (19 проблем, топ-10 из 11 файлов):**
- `src/test/java/diesel/backup/PhysicalBackupRestoreTest.java`:224, 229, 236
- `src/test/java/diesel/JsonlParallelLoadTest.java`:172, 219, 273
- `src/test/java/diesel/JsonlCompressionTest.java`:151, 561
- `src/test/java/diesel/JsonlNullSemanticsTest.java`:88, 122
- `src/test/java/diesel/JsonlSchemaProjectionTest.java`:148, 257
- `src/test/java/diesel/JsonlStorageAdvancedTest.java`:235, 323
- `src/test/java/diesel/AvroBatchOperatorTest.java`:139
- `src/test/java/diesel/JsonlAppendModeTest.java`:346
- `src/test/java/diesel/JsonlLazyLoadTest.java`:128
- `src/test/java/diesel/JsonlSchemaModeTest.java`:155
- … ещё 1 файлов (см. JSON/API)

#### 48. java:S6880 — Use switch instead of if-else chain to compare a variable against multiple cases (18 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 17 | **Доля от всех проблем:** 0.6% | **Накопительно:** 2,212 (67.9%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Длинная цепочка `if/else if` сравнивает одну переменную с константами — читабельнее `switch`.

**Как исправлять:**
1. Заменить на `switch`-выражение/оператор; для `String` учесть null (switch бросает NPE).
2. Сохранить порядок проверок и обработку default.

**Примеры сообщений Sonar:**
- `Replace the chain of if/else with a switch expression.` (18×)

**Локации (18 проблем, топ-10 из 17 файлов):**
- `diesel/CompositeBTreeIndex.java`:140, 141
- `diesel/AdminUiSupport.java`:547
- `diesel/Database.java`:5720
- `diesel/executor/vectorized/VectorizedAggregate.java`:159
- `diesel/executor/vectorized/VectorizedExpression.java`:242
- `diesel/ExplainQuery.java`:195
- `diesel/expression/sql/SqlExpressionParser.java`:576
- `diesel/jsonb/JsonbGinIndex.java`:91
- `diesel/net/messages/QueryResultMessage.java`:221
- `diesel/SelectQuery.java`:5263
- … ещё 7 файлов (см. JSON/API)

#### 49. java:S108 — Nested blocks of code should not be left empty (17 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 13 | **Доля от всех проблем:** 0.5% | **Накопительно:** 2,229 (68.4%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Пустой блок (`catch`, `finally`, `if`, `synchronized`) без объяснения.

**Как исправлять:**
1. Удалить блок, залогировать ошибку или пробросить исключение.
2. Если блок намеренно пуст — добавить комментарий `// intentionally empty: reason`.

**Примеры сообщений Sonar:**
- `Either remove or fill this block of code.` (17×)

**Локации (17 проблем, топ-10 из 13 файлов):**
- `diesel/sharding/ShardManager.java`:148, 158, 166
- `diesel/storage/avro/AvroPrimaryKeyIndex.java`:837, 840
- `src/test/java/diesel/sharding/ShardCluster.java`:110, 150
- `diesel/AdminUiSupport.java`:607
- `diesel/fts/RelevanceScorer.java`:80
- `diesel/observability/AdminApiHandler.java`:389
- `diesel/storage/json/GsonStreamParser.java`:186
- `diesel/storage/tablespace/Tablespace.java`:63
- `src/test/java/diesel/AvroStorageTest.java`:77
- `src/test/java/diesel/NoDeadlockTest.java`:73
- … ещё 3 файлов (см. JSON/API)

#### 50. java:S6355 — Deprecated annotations should include explanations (16 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 4 | **Доля от всех проблем:** 0.5% | **Накопительно:** 2,245 (68.9%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Аннотация `@Deprecated` без `since`/`forRemoval` — непонятно, когда и зачем помечен код.

**Как исправлять:**
1. Указать `@Deprecated(since = "x.y.z", forRemoval = true|false)` и, при необходимости, добавить Javadoc `@deprecated <причина и замена>`.

**Примеры сообщений Sonar:**
- `Add 'since' and/or 'forRemoval' arguments to the @Deprecated annotation.` (16×)

**Локации (16 проблем, все 4 файлов):**
- `diesel/storage/CsvRowStorage.java`:434, 443, 453, 463, 473
- `diesel/storage/DelimitedIndexManager.java`:773, 798, 813, 823, 833
- `diesel/storage/TsvRowStorage.java`:407, 416, 426, 436, 446
- `diesel/partition/PartitionManager.java`:151

#### 51. java:S6204 — "Stream.toList()" method should be used instead of "collectors" when unmodifiable list needed (15 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 9 | **Доля от всех проблем:** 0.5% | **Накопительно:** 2,260 (69.4%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** `stream().collect(Collectors.toList())` вместо более простого `stream().toList()`.

**Как исправлять:**
1. Заменить на `.toList()` (Java 16+), если не требуется изменяемый список.
2. Если результат потом мутируется — оставить `Collectors.toCollection(ArrayList::new)` и добавить комментарий/подавление.

**Примеры сообщений Sonar:**
- `Replace this usage of 'Stream.collect(Collectors.toList())' with 'Stream.toList()' and ensure that the list is unmodified.` (15×)

**Локации (15 проблем, все 9 файлов):**
- `diesel/SelectQuery.java`:2316, 2448, 3316, 3414, 3838
- `diesel/QueryParser.java`:7640, 7710, 8759
- `diesel/BTreeIndex.java`:759
- `diesel/DeleteQuery.java`:297
- `diesel/SubqueryParser.java`:1381
- `diesel/UpdateQuery.java`:475
- `diesel/wal/WALManager.java`:178
- `src/test/java/diesel/ComplexChainTest.java`:92
- `src/test/java/diesel/wal/WALCrashRecoveryTest.java`:71

#### 52. java:S1118 — Utility classes should not have public constructors (14 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 14 | **Доля от всех проблем:** 0.4% | **Накопительно:** 2,274 (69.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** У служебного класса (только статические методы) неявный или публичный конструктор.

**Как исправлять:**
1. Добавить `private ClassName() {}` (при необходимости комментарий/`throw`).
2. Пометить класс `final`, чтобы нельзя было наследовать.

**Примеры сообщений Sonar:**
- `Add a private constructor to hide the implicit public one.` (13×)
- `Hide this public constructor.` (1×)

**Локации (14 проблем, все 14 файлов):**
- `diesel/checksum/ChecksummedPage.java`:18
- `diesel/checksum/PageValidator.java`:13
- `diesel/ConfigLoader.java`:16
- `diesel/DumpAccess.java`:14
- `diesel/logging/DieselLogConfig.java`:33
- `diesel/logging/DieselTraceContext.java`:17
- `diesel/net/libpq/LibpqMessageDecoder.java`:12
- `diesel/net/libpq/ScramSha256.java`:16
- `diesel/partition/PartitionPruner.java`:14
- `diesel/partition/PartitionPruningIntegration.java`:13
- `diesel/QueryOptimizer.java`:307
- `diesel/SqlParsingUtils.java`:21
- `diesel/storage/page/AtomicFileWriter.java`:22
- `diesel/storage/page/O_DIRECT_Natives.java`:6

#### 53. java:S5164 — "ThreadLocal" variables should be cleaned up when no longer used (12 проблем)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 7 | **Доля от всех проблем:** 0.4% | **Накопительно:** 2,286 (70.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** `ThreadLocal` не очищается через `remove()` — в пулах потоков значение «протекает» между задачами.

**Как исправлять:**
1. В `finally` вызывать `threadLocal.remove()` после использования.
2. Для долгоживущих потоков — периодическая очистка/контроль размера.

**Примеры сообщений Sonar:**
- `Call "remove()" on "ACTIVE_ROLE".` (1×)
- `Call "remove()" on "ACTIVE".` (1×)
- `Call "remove()" on "AUDIT_INNER".` (1×)

**Локации (12 проблем, все 7 файлов):**
- `diesel/CurrentUserContext.java`:14, 15, 16
- `diesel/Database.java`:350, 351, 354
- `diesel/optimizer/RuntimeStatisticsCollector.java`:31, 32
- `diesel/BenchmarkSupport.java`:6
- `diesel/security/tde/TdeCipher.java`:28
- `diesel/SelectQuery.java`:458
- `diesel/SequenceManager.java`:18

#### 54. java:S6485 — Hash-based collections with known capacity should be initialized with the proper related static method (12 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 10 | **Доля от всех проблем:** 0.4% | **Накопительно:** 2,298 (70.5%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** `new HashMap<>(capacity)` без нормализации к мощности — перерасход памяти.

**Как исправлять:**
1. Заменить на `HashMap.newHashMap(capacity)`, `LinkedHashMap.newLinkedHashMap`, `HashSet.newHashSet`, `ConcurrentHashMap.newKeySet` (Java 19+).
2. Убедиться, что семантика capacity не важна вызывающему.

**Примеры сообщений Sonar:**
- `Replace this call to the constructor with the better suited static method LinkedHashMap.newLinkedHashMap(int numMappings)` (6×)
- `Replace this call to the constructor with the better suited static method HashMap.newHashMap(int numMappings)` (3×)
- `Replace this call to the constructor with the better suited static method LinkedHashSet.newLinkedHashSet(int numMappings)` (2×)

**Локации (12 проблем, все 10 файлов):**
- `diesel/recovery/AnalysisPhase.java`:90, 137
- `diesel/storage/avro/AvroMapHandler.java`:83, 110
- `diesel/DatabaseClient.java`:574
- `diesel/join/OuterApplyExecutor.java`:54
- `diesel/replication/StreamingApplier.java`:262
- `diesel/SelectQuery.java`:5542
- `diesel/storage/avro/AvroBatchOperator.java`:538
- `diesel/storage/avro/AvroQueryExecutor.java`:248
- `diesel/storage/avro/AvroSchemaManager.java`:232
- `diesel/storage/json/JsonSchemaInference.java`:274

#### 55. java:S6218 — Equals method should be overridden in records containing array fields (11 проблем)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 8 | **Доля от всех проблем:** 0.3% | **Накопительно:** 2,309 (70.9%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Record с массивными полями использует ссылочное сравнение массивов в сгенерированных `equals`/`hashCode`/`toString`.

**Как исправлять:**
1. Переопределить `equals`, `hashCode`, `toString` с `Arrays.equals`/`Arrays.hashCode`/`Arrays.toString`.
2. Либо заменить массив на неизменяемый `List`/`ByteBuffer`/`String`.

**Примеры сообщений Sonar:**
- `Override equals, hashCode and toString to consider array's content in the method` (11×)

**Локации (11 проблем, все 8 файлов):**
- `diesel/storage/avro/AvroSyncMarkerManager.java`:90, 129, 352
- `diesel/replication/ReplicationWire.java`:87, 203
- `diesel/net/WireProtocol.java`:79
- `diesel/storage/avro/AvroDataFileReader.java`:202
- `diesel/storage/avro/AvroInputFormatCompat.java`:147
- `diesel/storage/JsonlDeltaManager.java`:71
- `diesel/wal/GroupCommitCoordinator.java`:467
- `diesel/wal/WALWriteRequest.java`:10

#### 56. java:S6395 — Non-capturing groups without quantifier should not be used (10 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.3% | **Накопительно:** 2,319 (71.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Группа `(?:...)` без квантификатора не влияет на приоритет и только загромождает regex.

**Как исправлять:**
1. Убрать лишние `(?:` `)`, если группировка не нужна для квантификатора/чередования.

**Примеры сообщений Sonar:**
- `Unwrap this unnecessarily grouped subpattern.` (10×)

**Локации (10 проблем, все 3 файлов):**
- `diesel/QueryParser.java`:184, 186
- `diesel/SubqueryParser.java`:823, 831
- `diesel/types/TypeOperatorSql.java`:10

#### 57. java:S2142 — "InterruptedException" and "ThreadDeath" should not be ignored (9 проблем)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.3% | **Накопительно:** 2,328 (71.5%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Пойман `InterruptedException`, но флаг прерывания не восстановлен и исключение проглочено.

**Как исправлять:**
1. Либо пробросить исключение выше, либо восстановить флаг `Thread.currentThread().interrupt();` и корректно завершить работу.
2. Для отменяемых задач — проверить interrupt-флаг в цикле.

**Примеры сообщений Sonar:**
- `Either re-interrupt this method or rethrow the "InterruptedException" that can be caught here.` (9×)

**Локации (9 проблем, все 1 файлов):**
- `diesel/Database.java`:3448, 3526, 3565, 3792, 3834, 3879, 3906, 4611 … (+1)

#### 58. java:S5860 — Names of regular expressions named groups should be used (9 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.3% | **Накопительно:** 2,337 (71.7%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Группа названа `(?<name>...)`, но именованное обращение `group("name")` не используется.

**Как исправлять:**
1. Использовать `matcher.group("name")` в коде либо убрать имя и использовать нумерованные группы.

**Примеры сообщений Sonar:**
- `Use the named groups of this regex or remove the names.` (9×)

**Локации (9 проблем, все 1 файлов):**
- `diesel/QueryParser.java`:3231, 3242, 3248, 3262, 3266, 3270, 3275, 3279 … (+1)

#### 59. java:S1181 — Throwable and Error should not be caught (8 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 6 | **Доля от всех проблем:** 0.2% | **Накопительно:** 2,345 (72.0%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** `catch (Throwable)` / `catch (Error)` перехватывает фатальные ошибки JVM (OOM, StackOverflow) и маскирует их.

**Как исправлять:**
1. Ловить конкретные `Exception`/`RuntimeException`; для очистки ресурсов использовать `finally`/try-with-resources.
2. Если нужен последний рубеж в главном потоке — залогировать и перебросить `Error`.

**Примеры сообщений Sonar:**
- `Catch Exception instead of Throwable.` (7×)
- `Catch Exception instead of Error.` (1×)

**Локации (8 проблем, все 6 файлов):**
- `diesel/wal/WALWriter.java`:267, 287, 337
- `diesel/AlterTableCopyAlgorithm.java`:160
- `diesel/backup/BackupScheduler.java`:151
- `diesel/concurrency/VirtualThreadScheduler.java`:78
- `diesel/PersistFlusher.java`:111
- `diesel/VacuumManager.java`:374

#### 60. java:S3011 — Reflection should not be used to increase accessibility of classes, methods, or fields (8 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 8 | **Доля от всех проблем:** 0.2% | **Накопительно:** 2,353 (72.2%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** `setAccessible(true)` обходит инкапсуляцию и ломается на JPMS/новых JDK.

**Как исправлять:**
1. Использовать публичный API/конструктор/фабрику.
2. Если рефлексия неизбежна (тесты/сериализация/legacy) — ограничить её и добавить `@SuppressWarnings("java:S3011")` с комментарием.

**Примеры сообщений Sonar:**
- `This accessibility update should be removed.` (8×)

**Локации (8 проблем, все 8 файлов):**
- `diesel/logging/DieselLogConfig.java`:181
- `diesel/storage/avro/AvroDataFileReader.java`:716
- `diesel/storage/avro/AvroDataFileWriter.java`:246
- `diesel/storage/avro/AvroDatePartitioner.java`:190
- `diesel/storage/avro/AvroHashPartitioner.java`:504
- `diesel/storage/avro/AvroIntegrityChecker.java`:961
- `diesel/storage/avro/AvroRangePartitioner.java`:714
- `diesel/storage/avro/RangePartitionStrategy.java`:236

#### 61. java:S1066 — Mergeable "if" statements should be combined (7 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 6 | **Доля от всех проблем:** 0.2% | **Накопительно:** 2,360 (72.4%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Два вложенных `if` без `else` между ними можно объединить в одно условие.

**Как исправлять:**
1. Заменить `if (a) { if (b) { ... } }` на `if (a && b) { ... }`, если вычисление `b` безопасно при ложном `a` (нет side effects/NPE).
2. Если `b` дорогое или может упасть при ложном `a` — оставить вложенность и добавить комментарий.

**Примеры сообщений Sonar:**
- `Merge this if statement with the enclosing one.` (7×)

**Локации (7 проблем, все 6 файлов):**
- `src/test/java/diesel/replication/BaseReplicationTest.java`:274, 328
- `diesel/concurrency/LockManager.java`:354
- `diesel/expression/sql/CanonicalSqlRewriter.java`:797
- `diesel/replication/raft/RaftNode.java`:303
- `diesel/SelectQuery.java`:3661
- `diesel/Table.java`:2325

#### 62. java:S1171 — Only static class initializers should be used (7 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.2% | **Накопительно:** 2,367 (72.7%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Нестатический инициализационный блок `{ ... }` вместо конструктора/инициализации полей.

**Как исправлять:**
1. Перенести содержимое в конструктор или в инициализаторы полей; в крайнем случае — в приватный метод, вызываемый из конструкторов.
2. Сохранить порядок инициализации.

**Примеры сообщений Sonar:**
- `Move the contents of this initializer to a standard constructor or to field initializers.` (7×)

**Локации (7 проблем, все 2 файлов):**
- `diesel/Table.java`:593, 676, 685, 2233, 2526, 4515
- `diesel/schema/SchemaVersionRegistry.java`:225

#### 63. java:S2864 — "entrySet()" should be iterated when both the key and value are needed (7 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 5 | **Доля от всех проблем:** 0.2% | **Накопительно:** 2,374 (72.9%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Итерация по `keySet()` с последующим `map.get(key)` неэффективна и многословна.

**Как исправлять:**
1. Итерироваться по `map.entrySet()` и брать `entry.getKey()`/`entry.getValue()`.
2. Если нужна только проверка ключа — оставить `keySet()`/`containsKey`.

**Примеры сообщений Sonar:**
- `Iterate over the "entrySet" instead of the "keySet".` (7×)

**Локации (7 проблем, все 5 файлов):**
- `diesel/optimizer/PlanFeedbackStore.java`:200, 210
- `diesel/storage/avro/AvroTransactionManager.java`:482, 511
- `diesel/concurrency/WaitForGraph.java`:68
- `diesel/Database.java`:4925
- `diesel/storage/avro/AvroDataValidator.java`:273

#### 64. java:S3740 — Raw types should not be used (6 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 4 | **Доля от всех проблем:** 0.2% | **Накопительно:** 2,380 (73.1%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Используется raw-тип (`List`, `Map`) без параметров типа — теряется типобезопасность.

**Как исправлять:**
1. Добавить параметры типа (`List<String>`, `Map<String, Object>`); для точек входа — `@SuppressWarnings("rawtypes")` с обоснованием.
2. Проверить непроверяемые приведения.

**Примеры сообщений Sonar:**
- `Provide the parametrized type for this generic.` (6×)

**Локации (6 проблем, все 4 файлов):**
- `diesel/CompositeBTreeIndex.java`:57, 150
- `diesel/BTreeClusteredIndex.java`:491
- `diesel/BTreeIndex.java`:479
- `diesel/Table.java`:1700

#### 65. java:S6916 — Use when instead of a single if inside a pattern match body (6 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.2% | **Накопительно:** 2,386 (73.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Внутри `case`/`instanceof` с паттерном единственный `if` — в Java 21 доступен guard `when`.

**Как исправлять:**
1. Заменить на `case Foo f when (cond) -> ...` или `if (o instanceof Foo f && cond)`.
2. Проверить порядок case-веток.

**Примеры сообщений Sonar:**
- `Replace this "if" statement with a pattern match guard.` (6×)

**Локации (6 проблем, все 3 файлов):**
- `diesel/storage/page/CatalogSchema.java`:567, 572, 577
- `diesel/storage/json/JsonSchemaInference.java`:169, 174
- `diesel/fts/RelevanceScorer.java`:74

#### 66. java:S2589 — Boolean expressions should not be gratuitous (5 проблем)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.2% | **Накопительно:** 2,391 (73.4%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Логическое выражение всегда истинно или всегда ложно — мёртвая ветка или ошибка в условии.

**Как исправлять:**
1. Упростить условие и удалить недостижимую ветку.
2. Проверить, не является ли это реальной логической ошибкой (перепутан оператор/переменная).

**Примеры сообщений Sonar:**
- `Remove this expression which always evaluates to "false"` (4×)
- `Remove this expression which always evaluates to "true"` (1×)

**Локации (5 проблем, все 3 файлов):**
- `diesel/replication/LogicalDecoder.java`:138, 156, 172
- `diesel/replication/raft/RaftLog.java`:408
- `diesel/storage/json/JsonCopy.java`:27

#### 67. java:S2583 — Conditionally executed code should be reachable (4 проблемы)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 2,395 (73.5%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Условие всегда ложно/истинно — код в ветке недостижим.

**Как исправлять:**
1. Исправить условие или удалить мёртвую ветку; проверить потенциальный баг.
2. Перепроверить после изменения тестами.

**Примеры сообщений Sonar:**
- `Change this condition so that it does not always evaluate to "false"` (4×)

**Локации (4 проблемы, все 2 файлов):**
- `diesel/SelectQuery.java`:5154, 5159, 6354
- `diesel/QueryParser.java`:6840

#### 68. java:S1871 — Two branches in a conditional structure should not have exactly the same implementation (4 проблемы)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.1% | **Накопительно:** 2,399 (73.6%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Две ветки `if/else` или `switch` имеют одинаковое тело.

**Как исправлять:**
1. Объединить условия через `||`/`&&` или убрать дублирующую ветку.
2. Проверить, не должна ли одна из веток отличаться (потенциальный баг).

**Примеры сообщений Sonar:**
- `This branch's code block is the same as the block for the branch on line 51.` (1×)
- `This branch's code block is the same as the block for the branch on line 63.` (1×)
- `This branch's code block is the same as the block for the branch on line 83.` (1×)

**Локации (4 проблемы, все 3 файлов):**
- `diesel/storage/DelimitedContent.java`:89, 92
- `diesel/storage/avro/AvroSecondaryIndexManager.java`:53
- `diesel/types/ArrayType.java`:65

#### 69. java:S2234 — Parameters should be passed in the correct order (4 проблемы)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.1% | **Накопительно:** 2,403 (73.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** В вызове метода аргументы с одинаковыми именами параметров переданы в другом порядке — вероятен перепутанный порядок.

**Как исправлять:**
1. Проверить сигнатуру метода и семантику аргументов; исправить порядок на корректный.
2. Добавить/прогнать тест, покрывающий этот вызов.

**Примеры сообщений Sonar:**
- `Parameters to compare have the same names but not the same order as the method arguments.` (2×)
- `Parameters to contains have the same names but not the same order as the method arguments.` (1×)
- `Parameters to isCompatible have the same names but not the same order as the method arguments.` (1×)

**Локации (4 проблемы, все 3 файлов):**
- `diesel/concurrency/LockCompatibility.java`:58
- `diesel/executor/parallel/PartialAggregate.java`:106
- `diesel/types/ArrayType.java`:264

#### 70. java:S4042 — "java.nio.Files#delete" should be preferred (4 проблемы)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 4 | **Доля от всех проблем:** 0.1% | **Накопительно:** 2,407 (73.9%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** `File.delete()` возвращает `false` без причины — ошибка удаления игнорируется.

**Как исправлять:**
1. Заменить на `Files.deleteIfExists(path)` с обработкой `IOException` (логирование/проброс).
2. Для best-effort очистки — явно логировать.

**Примеры сообщений Sonar:**
- `Use "java.nio.file.Files#delete" here for better messages on error conditions.` (4×)

**Локации (4 проблемы, все 4 файлов):**
- `diesel/storage/avro/AvroAuditLogger.java`:350
- `diesel/storage/avro/AvroDataFileWriter.java`:297
- `diesel/storage/avro/AvroSecondaryIndexManager.java`:413
- `diesel/storage/avro/AvroTransactionManager.java`:807

#### 71. java:S4144 — Methods should not have identical implementations (4 проблемы)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 4 | **Доля от всех проблем:** 0.1% | **Накопительно:** 2,411 (74.0%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Два метода имеют одинаковую реализацию — дублирование логики.

**Как исправлять:**
1. Вынести общую реализацию в приватный метод и делегировать из обоих.
2. Либо один метод вызывает другой, если это осмысленно.

**Примеры сообщений Sonar:**
- `Update this method so that its implementation is not identical to "acquireLock" on line 207.` (1×)
- `Update this method so that its implementation is not identical to "flush" on line 162.` (1×)
- `Update this method so that its implementation is not identical to "getPartitionNumber" on line 52.` (1×)

**Локации (4 проблемы, все 4 файлов):**
- `diesel/DeleteQuery.java`:333
- `diesel/partition/HashPartition.java`:86
- `diesel/wal/GroupCommitCoordinator.java`:196
- `diesel/wal/WALSegment.java`:622

#### 72. java:S1161 — "@Override" should be used on overriding and implementing methods (3 проблемы)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.1% | **Накопительно:** 2,414 (74.1%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Переопределяющий/реализующий метод без `@Override`.

**Как исправлять:**
1. Добавить `@Override` — компилятор проверит соответствие сигнатуры.

**Примеры сообщений Sonar:**
- `Add the "@Override" annotation above this method signature` (3×)

**Локации (3 проблемы, все 3 файлов):**
- `diesel/optimizer/IndexScanPath.java`:22
- `src/test/java/diesel/replication/ConflictTest.java`:33
- `src/test/java/diesel/replication/UpdateDeleteTest.java`:29

#### 73. java:S3824 — "Map.get" and value test should be replaced with single method call (3 проблемы)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.1% | **Накопительно:** 2,417 (74.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Паттерн `if (!map.containsKey(k)) map.put(k, v);` заменяется на `computeIfAbsent`.

**Как исправлять:**
1. Использовать `map.computeIfAbsent(k, key -> value)`; для замены существующего значения — `putIfAbsent`/`merge`.
2. Учесть, что `computeIfAbsent` не вставляет при null-результате функции.

**Примеры сообщений Sonar:**
- `Replace this "Map.containsKey()" with a call to "Map.computeIfAbsent()".` (2×)
- `Replace this "Map.get()" and condition with a call to "Map.computeIfAbsent()".` (1×)

**Локации (3 проблемы, все 1 файлов):**
- `diesel/SelectQuery.java`:2360, 3294, 6010

#### 74. java:S1751 — Loops with at most one iteration should be refactored (2 проблемы)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 2,419 (74.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Цикл всегда выполняет не более одной итерации (`break`/`return` в начале тела).

**Как исправлять:**
1. Убрать цикл и заменить на `if`/прямой вызов.
2. Проверить, не задумывалась ли реальная итерация по коллекции.

**Примеры сообщений Sonar:**
- `Remove this "break" statement or make it conditional.` (1×)
- `Remove this "return" statement or make it conditional.` (1×)

**Локации (2 проблемы, все 2 файлов):**
- `diesel/executor/vectorized/VectorizedGroupBy.java`:69
- `diesel/security/UserStore.java`:296

#### 75. java:S2111 — "BigDecimal(double)" should not be used (2 проблемы)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.1% | **Накопительно:** 2,421 (74.3%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** `new BigDecimal(double)` даёт неточное двоичное представление.

**Как исправлять:**
1. Использовать `BigDecimal.valueOf(double)` или `new BigDecimal(String.valueOf(x))` / строковый конструктор.

**Примеры сообщений Sonar:**
- `Use "BigDecimal.valueOf" instead.` (2×)

**Локации (2 проблемы, все 1 файлов):**
- `diesel/executor/parallel/PartialAggregate.java`:129, 132

#### 76. java:S2886 — Getters and setters should be synchronized in pairs (2 проблемы)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 2,423 (74.4%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Один из пары getter/setter синхронизирован, а второй — нет (или на разных мониторах).

**Как исправлять:**
1. Синхронизировать оба метода на одном lock-объекте или перейти на `volatile`/`Atomic*`/`Concurrent*`.

**Примеры сообщений Sonar:**
- `Synchronize this method to match the synchronization on "setCipher".` (1×)
- `Synchronize this method to match the synchronization on "setRows".` (1×)

**Локации (2 проблемы, все 2 файлов):**
- `diesel/storage/avro/AvroRowStorage.java`:169
- `diesel/storage/tablespace/Tablespace.java`:111

#### 77. java:S3078 — "volatile" variables should not be used with compound operators (2 проблемы)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 2,425 (74.4%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** `volatile` не обеспечивает атомарность `++`, `+=` и т.п. — возможна потеря обновлений.

**Как исправлять:**
1. Использовать `AtomicInteger`/`AtomicLong`/`AtomicReference` или синхронизацию.
2. Для флагов — `volatile` с простым присваиванием допустим.

**Примеры сообщений Sonar:**
- `Use an "AtomicInteger" for this field; its operations are atomic.` (1×)
- `Use an "AtomicLong" for this field; its operations are atomic.` (1×)

**Локации (2 проблемы, все 2 файлов):**
- `diesel/storage/avro/AvroAuditLogger.java`:423
- `diesel/storage/avro/AvroTransactionManager.java`:685

#### 78. java:S5850 — Alternatives in regular expressions should be grouped when used with anchors (2 проблемы)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 2,427 (74.5%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Чередование с якорями `^a|b$` на самом деле означает `(^a)|(b$)`.

**Как исправлять:**
1. Явно сгруппировать: `^(?:a|b)$`, если якорь должен относиться к обеим альтернативам.

**Примеры сообщений Sonar:**
- `Group parts of the regex together to make the intended operator precedence explicit.` (2×)

**Локации (2 проблемы, все 2 файлов):**
- `diesel/QueryParser.java`:184
- `diesel/SubqueryParser.java`:823

#### 79. java:S3457 — Format strings should be used correctly (2 проблемы)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 2,429 (74.6%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Некорректный формат: `\n` в `String.format` ведёт себя не платформо-независимо, неиспользуемые аргументы и т.п.

**Как исправлять:**
1. Использовать `%n` для перевода строки в `String.format`, не передавать лишние аргументы, проверять типы спецификаторов.

**Примеры сообщений Sonar:**
- `%n should be used in place of \n to produce the platform-specific line separator.` (2×)

**Локации (2 проблемы, все 2 файлов):**
- `src/test/java/diesel/LockPolicyBenchmarkTest.java`:62
- `src/test/java/diesel/replication/WALArchiverReplicationSlotTest.java`:270

#### 80. java:S6019 — Reluctant quantifiers in regular expressions should be followed by an expression that can't match the empty string (2 проблемы)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.1% | **Накопительно:** 2,431 (74.6%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Ленивый квантификатор `.*?` после которого идёт выражение, не способное совпасть с пустой строкой — квантификатор избыточно ленив/неэффективен.

**Как исправлять:**
1. Заменить на жадный `.*` или possessive `.*+`/`\w*+`, переставить части шаблона.
2. Проверить тестами на реальных строках.

**Примеры сообщений Sonar:**
- `Fix this reluctant quantifier that will only ever match 1 repetition.` (1×)
- `Remove the '?' from this unnecessarily reluctant quantifier.` (1×)

**Локации (2 проблемы, все 1 файлов):**
- `diesel/security/column/MaskingPolicy.java`:29, 31

#### 81. java:S1764 — Identical expressions should not be used on both sides of a binary operator (1 проблема)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,432 (74.6%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Одинаковые выражения слева и справа от оператора (`a == a`, `x && x`, `a - a`) — тавтология или ошибка.

**Как исправлять:**
1. Исправить одну из сторон на задуманную переменную/выражение.
2. Если это намеренно — упростить выражение.

**Примеры сообщений Sonar:**
- `Correct one of the identical sub-expressions on both sides of operator "&&"` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/storage/avro/AvroSecondaryIndexManager.java`:378

#### 82. java:S1872 — Classes should not be compared by name (1 проблема)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,433 (74.7%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Сравнение классов по `getClass().getName()`/`getSimpleName()` ломается при прокси/загрузчиках.

**Как исправлять:**
1. Использовать `instanceof` или `Class.equals` (`obj.getClass() == Foo.class`).

**Примеры сообщений Sonar:**
- `Use an "instanceof" comparison instead.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/storage/JsonlRowReader.java`:1026

#### 83. java:S2118 — "writeObject" argument must implement "Serializable" (1 проблема)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,434 (74.7%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** В `writeObject` передаётся объект, не реализующий `Serializable` — `NotSerializableException` при сериализации.

**Как исправлять:**
1. Сделать тип `Serializable` или не писать его в поток / пометить transient.

**Примеры сообщений Sonar:**
- `Make the "java.util.List" class "Serializable" or don't write it.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/storage/avro/AvroDataValidator.java`:183

#### 84. java:S2154 — Dissimilar primitive wrappers should not be used with the ternary operator without explicit casting (1 проблема)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,435 (74.7%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Тернарный оператор с разными обёртками (`Integer` и `Long`) приводит к неожиданному приведению/распаковке.

**Как исправлять:**
1. Явно привести ветви к общему типу (например `((Number) x).longValue()` или `x.longValue()`).
2. Добавить тест на обе ветви.

**Примеры сообщений Sonar:**
- `Add an explicit cast to match types of operands.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/executor/vectorized/VectorizedAggregate.java`:129

#### 85. java:S2445 — Blocks should be synchronized on "private final" fields (1 проблема)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,436 (74.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Синхронизация на параметре/не-final поле/this, доступном извне — монитор могут захватить другие.

**Как исправлять:**
1. Ввести `private final Object lock = new Object()` и синхронизироваться на нём.
2. Убедиться, что все критические секции используют один и тот же lock.

**Примеры сообщений Sonar:**
- `"state" is a method parameter, and should not be used for synchronization.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/concurrency/LockManager.java`:501

#### 86. java:S2677 — "read" and "readLine" return values should be used (1 проблема)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,437 (74.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Результат `readLine()`/`read()` проигнорирован — можно пропустить данные/ошибку.

**Как исправлять:**
1. Использовать возвращённое значение (проверить/накопить) либо явно документировать намеренный пропуск через `long skipped = in.skip(...)`/комментарий.

**Примеры сообщений Sonar:**
- `Use or store the value returned from "readLine" instead of throwing it away.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/storage/JsonlRowReader.java`:1160

#### 87. java:S3923 — All branches in a conditional structure should not have exactly the same implementation (1 проблема)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,438 (74.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Все ветки `if/else`/`switch` возвращают или делают одно и то же.

**Как исправлять:**
1. Упростить до одного выражения/ветки.
2. Проверить, не должна ли какая-то ветка отличаться.

**Примеры сообщений Sonar:**
- `This conditional operation returns the same value whether the condition is "true" or "false".` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/storage/avro/AvroTypeMapper.java`:143

#### 88. java:S4348 — "iterator" should not return "this" (1 проблема)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,439 (74.9%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Метод `iterator()` возвращает `this` — один и тот же итератор нельзя обходить повторно/параллельно.

**Как исправлять:**
1. Возвращать новый экземпляр `Iterator` на каждый вызов `iterator()`.

**Примеры сообщений Sonar:**
- `Refactor this code so that the Iterator supports multiple traversal` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/storage/avro/AvroReadIterator.java`:75

#### 89. java:S5855 — Regex alternatives should not be redundant (1 проблема)

- **Severity / Type:** MAJOR / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,440 (74.9%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Одна из альтернатив в regex полностью покрывается другой (`a|a`, `[a-z]|[b]`).

**Как исправлять:**
1. Удалить избыточную альтернативу или переписать шаблон компактнее.
2. Проверить тестами граничные случаи.

**Примеры сообщений Sonar:**
- `Remove or rework this redundant alternative.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/QueryParser.java`:207

#### 90. java:S110 — Inheritance tree of classes should not be too deep (1 проблема)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,441 (74.9%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Глубина наследования больше 5 — сложно понимать и менять иерархию.

**Как исправлять:**
1. Заменить наследование композицией/делегированием или уплостить иерархию.
2. Не менять публичный контракт без анализа вызывающих.

**Примеры сообщений Sonar:**
- `This class has 6 parents which is greater than 5 authorized.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/SerializationFailureException.java`:9

#### 91. java:S1149 — Synchronized classes "Vector", "Hashtable", "Stack" and "StringBuffer" should not be used (1 проблема)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,442 (75.0%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Используется устаревший синхронизированный класс вместо современного.

**Как исправлять:**
1. Заменить на `ArrayList`, `HashMap`, `ArrayDeque`, `StringBuilder` (синхронизация — на уровне вызывающего кода при необходимости).
2. Проверить, не полагается ли код на неявную синхронизацию.

**Примеры сообщений Sonar:**
- `Replace the synchronized class "Stack" by an unsynchronized one such as "Deque".` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/concurrency/WaitForGraph.java`:93

#### 92. java:S1191 — Classes from "sun.*" packages should not be used (1 проблема)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,443 (75.0%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Импорт/использование внутренних классов `sun.*` не переносим между JDK.

**Как исправлять:**
1. Заменить на стандартный API (`java.*`) либо удалить зависимость от внутреннего класса.
2. Если класс нужен только для тестов/замера — изолировать и документировать.

**Примеры сообщений Sonar:**
- `Use classes from the Java API instead of Sun classes.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/DatabaseServer.java`:1330

#### 93. java:S1479 — "switch" statements should not have too many "case" clauses (1 проблема)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,444 (75.0%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** В `switch` больше 30 непустых веток — тяжело сопровождать.

**Как исправлять:**
1. Вынести обработку в `Map<Key, Handler>`/enum-методы/стратегии или разбить на несколько методов.

**Примеры сообщений Sonar:**
- `Reduce the number of non-empty switch cases from 40 to at most 30.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/QueryOptimizer.java`:103

#### 94. java:S3985 — Unused "private" classes should be removed (1 проблема)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,445 (75.0%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Приватный внутренний класс нигде не используется.

**Как исправлять:**
1. Удалить класс, если он не используется; если нужен для будущего/рефлексии — `@SuppressWarnings("unused")` + комментарий.

**Примеры сообщений Sonar:**
- `Remove this unused private "AsyncAppenderStatusListener" class.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/logging/DieselLogConfig.java`:477

#### 95. java:S4165 — Assignments should not be redundant (1 проблема)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,446 (75.1%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Переменной присваивается значение, которое на всех путях уже совпадает с текущим.

**Как исправлять:**
1. Удалить лишнее присваивание/ветвление.

**Примеры сообщений Sonar:**
- `Remove this useless assignment; "kind" already holds the assigned value along all execution paths.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/window/WindowFrameSpec.java`:17

#### 96. java:S6035 — Single-character alternations in regular expressions should be replaced with character classes (1 проблема)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,447 (75.1%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Чередование односимвольных альтернатив `(a|b|c)` заменяется классом `[abc]`.

**Как исправлять:**
1. Заменить на `[abc]` (экранировать `-`, `]`, `^`, `\` при необходимости).

**Примеры сообщений Sonar:**
- `Replace this alternation with a character class.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/QueryParser.java`:209

#### 97. java:S6207 — Redundant constructors/methods should be avoided in records (1 проблема)

- **Severity / Type:** MAJOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 2,448 (75.1%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** В record объявлен канонический конструктор, полностью совпадающий с автоматическим.

**Как исправлять:**
1. Удалить лишний конструктор.

**Примеры сообщений Sonar:**
- `Remove this redundant constructor which is the same as a default one.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/storage/JsonlRowWriter.java`:315

### 🔹 MINOR (51 правило, 708 проблем)

#### 98. java:S135 — Loops should not contain more than a single "break" or "continue" statement (102 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 51 | **Доля от всех проблем:** 3.1% | **Накопительно:** 2,550 (78.3%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** В цикле больше одного `break`/`continue` — сложно понять поток управления.

**Как исправлять:**
1. Вынести тело итерации/поиска в отдельный метод с early return (возвращающий найденное/boolean).
2. Перестроить условия через `if/else if` или `filter`/`findFirst` для коллекций.
3. Цель: не более одного `break`/`continue` на цикл.

**Примеры сообщений Sonar:**
- `Reduce the total number of break and continue statements in this loop to use at most one.` (102×)

**Локации (102 проблемы, топ-10 из 51 файлов):**
- `diesel/benchmarks/tpch/TpcHReferenceCalculator.java`:160, 197, 259, 268, 310 … (+9)
- `diesel/QueryParser.java`:2111, 3370, 4737, 5526, 5536 … (+8)
- `diesel/Database.java`:4781, 5050, 5070, 5126, 5456
- `diesel/constraint/ConstraintValidator.java`:94, 104, 151, 176
- `diesel/expression/sql/CanonicalSqlRewriter.java`:93, 639, 715, 746
- `diesel/expression/sql/SqlExpressionParser.java`:355, 407, 867, 945
- `diesel/SelectQuery.java`:2030, 4560, 5644, 6264
- `diesel/storage/JsonlRowReader.java`:553, 671, 745
- `diesel/wal/WALSegment.java`:481, 748, 834
- `diesel/cache/CacheInvalidator.java`:88, 172
- … ещё 41 файлов (см. JSON/API)

#### 99. java:S1481 — Unused local variables should be removed (79 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 45 | **Доля от всех проблем:** 2.4% | **Накопительно:** 2,629 (80.7%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Локальная переменная объявлена/инициализирована, но не используется.

**Как исправлять:**
1. Удалить объявление; если инициализация имеет побочный эффект — оставить вызов без переменной.

**Примеры сообщений Sonar:**
- `Remove this unused "e1" local variable.` (4×)
- `Remove this unused "e2" local variable.` (3×)
- `Remove this unused "node" local variable.` (3×)

**Локации (79 проблем, топ-10 из 45 файлов):**
- `src/test/java/diesel/wal/GroupCommitCoordinatorTest.java`:85, 86, 87, 88, 103 … (+4)
- `diesel/LibpqClientHandler.java`:230, 489, 492, 519, 522
- `diesel/wal/WALSegment.java`:435, 744, 745, 746, 756
- `src/test/java/diesel/checksum/CRC32CThroughputTest.java`:39, 44, 126, 131
- `src/test/java/diesel/logging/DieselSamplingTurboFilterTest.java`:142, 143, 144, 145
- `diesel/SelectQuery.java`:1237, 1238, 3735
- `diesel/partition/PartitionPruner.java`:128, 140
- `diesel/QueryParser.java`:2145, 5927
- `diesel/storage/avro/AvroRowStorage.java`:343, 344
- `src/test/java/diesel/checksum/CorruptionDetectionTest.java`:50, 71
- … ещё 35 файлов (см. JSON/API)

#### 100. java:S3077 — Non-primitive fields should not be "volatile" (78 проблем)

- **Severity / Type:** MINOR / BUG
- **Затронуто файлов:** 29 | **Доля от всех проблем:** 2.4% | **Накопительно:** 2,707 (83.1%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** `volatile` на ссылочном поле не делает содержимое объекта потокобезопасным (составные операции/мутации не атомарны).

**Как исправлять:**
1. Заменить на потокобезопасный тип (`AtomicReference`, `ConcurrentHashMap`, `CopyOnWriteArrayList`, неизменяемые объекты) или синхронизацию.
2. Если поле — просто ссылка на неизменяемый конфиг, `volatile`/`final` достаточно — проверить по каждому кейсу и при необходимости `@SuppressWarnings` с комментарием.

**Примеры сообщений Sonar:**
- `Use a thread-safe type; adding "volatile" is not enough to make this field thread-safe.` (74×)
- `Use an "AtomicReferenceArray" instead.` (4×)

**Локации (78 проблем, топ-10 из 29 файлов):**
- `diesel/Database.java`:250, 273, 276, 277, 278 … (+23)
- `diesel/Table.java`:193, 194, 199, 205, 225 … (+6)
- `diesel/DatabaseServer.java`:70, 72, 79, 81, 85 … (+2)
- `diesel/RecoveryManager.java`:66, 67, 68
- `diesel/concurrency/ConflictDetector.java`:61, 63
- `diesel/replication/WalReceiver.java`:73, 74
- `diesel/storage/JsonlBlockManager.java`:85, 88
- `diesel/wal/GroupCommitCoordinator.java`:69, 71
- `diesel/AlterTableCopyAlgorithm.java`:62
- `diesel/backup/BackupJob.java`:31
- … ещё 19 файлов (см. JSON/API)

#### 101. java:S1128 — Unnecessary imports should be removed (73 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 43 | **Доля от всех проблем:** 2.2% | **Накопительно:** 2,780 (85.3%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Неиспользуемый импорт.

**Как исправлять:**
1. Удалить импорт (IDE Organize Imports); осторожно с wildcard-импортами и аннотациями/статическими импортами.

**Примеры сообщений Sonar:**
- `Remove this unused import 'java.util.Map'.` (4×)
- `Remove this unused import 'diesel.Database'.` (3×)
- `Remove this unused import 'java.nio.ByteBuffer'.` (3×)

**Локации (73 проблемы, топ-10 из 43 файлов):**
- `diesel/concurrency/SavepointManager.java`:9, 10, 11, 12, 13 … (+2)
- `diesel/LibpqServer.java`:5, 6, 7, 13, 14
- `diesel/replication/ReplicationApplyPipeline.java`:5, 6, 10, 11
- `diesel/backup/PhysicalBackup.java`:6, 7, 8
- `diesel/concurrency/DeadlockDetector.java`:6, 7, 15
- `diesel/storage/tablespace/TablespaceRegistry.java`:4, 16, 17
- `diesel/backup/DumpTool.java`:3, 5
- `diesel/backup/RestoreTool.java`:3, 5
- `diesel/benchmarks/tpch/TpcHDataGenerator.java`:3, 15
- `diesel/checksum/ChecksummedPage.java`:3, 10
- … ещё 33 файлов (см. JSON/API)

#### 102. java:S1905 — Redundant casts should not be used (36 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 24 | **Доля от всех проблем:** 1.1% | **Накопительно:** 2,816 (86.4%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Избыточное приведение типа (объект уже нужного типа).

**Как исправлять:**
1. Удалить cast; перекомпилировать, чтобы убедиться в отсутствии перегрузок, зависящих от приведения.

**Примеры сообщений Sonar:**
- `Remove this unnecessary cast to "long".` (23×)
- `Remove this unnecessary cast to "int".` (4×)
- `Remove this unnecessary cast to "Comparable".` (3×)

**Локации (36 проблем, топ-10 из 24 файлов):**
- `diesel/security/tde/WalCipher.java`:49, 66, 120, 139, 162
- `diesel/storage/page/FallbackIO.java`:58, 82, 103
- `diesel/storage/page/PageCipher.java`:263, 271, 279
- `diesel/optimizer/JoinCostModel.java`:39, 43
- `diesel/replication/raft/RaftNode.java`:84, 382
- `diesel/security/tde/KeyRotationManager.java`:146, 187
- `diesel/BTreeClusteredIndex.java`:493
- `diesel/BTreeIndex.java`:481
- `diesel/Database.java`:7562
- `diesel/DatabaseServer.java`:1044
- … ещё 14 файлов (см. JSON/API)

#### 103. java:S6353 — Regular expression quantifiers and character classes should be used concisely (35 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 11 | **Доля от всех проблем:** 1.1% | **Накопительно:** 2,851 (87.5%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** В regex используются многословные конструкции: `[0-9]`, `[a-zA-Z0-9_]`, `{1,}` вместо `\d`, `\w`, `+`.

**Как исправлять:**
1. Заменить `[0-9]` на `\d`, `[a-zA-Z0-9_]` на `\w` (проверить флаги Unicode), `{1,}` на `+`, `{0,1}` на `?`.
2. Проверить, что семантика для реальных входов не изменилась (тесты парсера).

**Примеры сообщений Sonar:**
- `Use concise character class syntax '\\d' instead of '[0-9]'.` (15×)
- `Use concise character class syntax '\\w' instead of '[A-Za-z0-9_]'.` (15×)
- `Use concise character class syntax '\\w' instead of '[a-zA-Z0-9_]'.` (5×)

**Локации (35 проблем, топ-10 из 11 файлов):**
- `diesel/observability/PlanNode.java`:15, 17, 19, 21
- `diesel/QueryParser.java`:237, 8107, 8120, 8133
- `diesel/expression/sql/CanonicalSqlRewriter.java`:18, 85, 580
- `diesel/optimizer/SubqueryUnnester.java`:10, 11, 13
- `diesel/sharding/DistributedQueryPlanner.java`:14, 16
- `diesel/trigger/TriggerExecutor.java`:22, 26
- `diesel/AdminUiSupport.java`:41
- `diesel/bulk/BulkErrorHandler.java`:25
- `diesel/expression/sql/SqlExpressionParser.java`:21
- `diesel/sharding/DistributedAggregate.java`:16
- … ещё 1 файлов (см. JSON/API)

#### 104. java:S1130 — Exceptions in "throws" clauses should not be superfluous (32 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 28 | **Доля от всех проблем:** 1.0% | **Накопительно:** 2,883 (88.5%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** В `throws` указано исключение, которое метод не может бросить.

**Как исправлять:**
1. Удалить лишнее исключение из `throws`; проверить Javadoc и вызывающих (убрать обработку недостижимого checked-исключения).

**Примеры сообщений Sonar:**
- `Remove the declaration of thrown exception 'java.io.IOException', as it cannot be thrown from method's body.` (20×)
- `Remove the declaration of thrown exception 'java.lang.Exception', as it cannot be thrown from method's body.` (9×)
- `Remove the declaration of thrown exception 'diesel.storage.page.PageCorruptedException', as it cannot be thrown from method's body.` (1×)

**Локации (32 проблемы, топ-10 из 28 файлов):**
- `diesel/net/libpq/LibpqMessageDecoder.java`:58, 89, 112, 155, 178
- `diesel/backup/PhysicalRestore.java`:94
- `diesel/backup/PitrManager.java`:122
- `diesel/bulk/CopyToExecutor.java`:62
- `diesel/checksum/ChecksummedPage.java`:134
- `diesel/LegacyProtocolAdapter.java`:159
- `diesel/LibpqClientHandler.java`:254
- `diesel/SelectQuery.java`:3137
- `diesel/storage/avro/AvroDatePartitioner.java`:283
- `diesel/storage/avro/AvroHashPartitioner.java`:447
- … ещё 18 файлов (см. JSON/API)

#### 105. java:S6201 — Pattern Matching for "instanceof" operator should be used instead of simple "instanceof" + cast (32 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 14 | **Доля от всех проблем:** 1.0% | **Накопительно:** 2,915 (89.5%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** `if (x instanceof Foo) { Foo f = (Foo) x; ... }` заменяется pattern matching.

**Как исправлять:**
1. Заменить на `if (x instanceof Foo f) { ... }`; убрать дублирующий cast/переменную.

**Примеры сообщений Sonar:**
- `Replace this instanceof check and cast with 'instanceof String string'` (5×)
- `Replace this instanceof check and cast with 'instanceof IOException ioexception'` (4×)
- `Replace this instanceof check and cast with 'instanceof Number number'` (4×)

**Локации (32 проблемы, топ-10 из 14 файлов):**
- `diesel/Database.java`:8959, 8961, 8963, 8965, 8967 … (+1)
- `diesel/net/messages/ExecutePreparedMessage.java`:120, 123, 126, 129, 132
- `diesel/wal/WALWriter.java`:192, 194, 223, 230
- `diesel/logging/DieselJsonLayout.java`:114, 120, 186
- `diesel/DatabaseServer.java`:364, 998
- `diesel/ExplainQuery.java`:310, 313
- `diesel/LibpqClientHandler.java`:359, 537
- `diesel/partition/PartitionPruner.java`:93, 265
- `diesel/DumpAccess.java`:91
- `diesel/executor/parallel/PartialAggregate.java`:112
- … ещё 4 файлов (см. JSON/API)

#### 106. java:S3400 — Methods should not return constants (26 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 5 | **Доля от всех проблем:** 0.8% | **Накопительно:** 2,941 (90.3%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Метод всегда возвращает константу — его можно заменить константой.

**Как исправлять:**
1. Заменить вызовы константой и удалить метод (или оставить метод только если это переопределение интерфейса — тогда `@Override`).

**Примеры сообщений Sonar:**
- `Remove this method and declare a constant for this value.` (26×)

**Локации (26 проблем, все 5 файлов):**
- `diesel/benchmarks/tpch/TpcHQueries.java`:86, 112, 155, 183, 206 … (+17)
- `diesel/concurrency/ThreadModeSelector.java`:46
- `diesel/Database.java`:8914
- `diesel/LibpqClientHandler.java`:257
- `diesel/UndoLog.java`:821

#### 107. java:S1450 — Private fields only used as local variables in methods should become local variables (25 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 8 | **Доля от всех проблем:** 0.8% | **Накопительно:** 2,966 (91.0%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Приватное поле используется только как локальная переменная внутри методов — лишнее состояние объекта.

**Как исправлять:**
1. Удалить поле; передавать значение параметром/локальной переменной (или вернуть из вызывающего метода).
2. Проверить потокобезопасность/тесты.

**Примеры сообщений Sonar:**
- `Remove the "alertLowCompressionRatio" field and declare it as a local variable in the relevant methods.` (1×)
- `Remove the "authenticated" field and declare it as a local variable in the relevant methods.` (1×)
- `Remove the "cacheSize" field and declare it as a local variable in the relevant methods.` (1×)

**Локации (25 проблем, все 8 файлов):**
- `diesel/CliRepl.java`:167, 168, 169, 170, 171, 172, 173, 174 … (+4)
- `diesel/Database.java`:278, 279, 280
- `diesel/QueryOptimizer.java`:61, 232, 233
- `diesel/LibpqClientHandler.java`:31, 33
- `diesel/storage/avro/AvroMetrics.java`:115, 119
- `diesel/backup/BackupJob.java`:34
- `diesel/DatabaseServer.java`:81
- `diesel/storage/avro/AvroAuditLogger.java`:103

#### 108. java:S2184 — Math operands should be cast before assignment (12 проблем)

- **Severity / Type:** MINOR / BUG
- **Затронуто файлов:** 8 | **Доля от всех проблем:** 0.4% | **Накопительно:** 2,978 (91.4%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Арифметика может переполниться до расширения типа.

**Как исправлять:**
1. Привести операнд до операции к целевому типу (`(long) a * b`) или использовать `*Exact`-методы.

**Примеры сообщений Sonar:**
- `Cast one of the operands of this addition operation to a "long".` (7×)
- `Cast one of the operands of this multiplication operation to a "long".` (3×)
- `Cast one of the operands of this subtraction operation to a "double".` (1×)

**Локации (12 проблем, все 8 файлов):**
- `diesel/benchmarks/tpch/TpcHDataGenerator.java`:286, 288, 289, 290
- `diesel/benchmarks/tpcc/TpcCWorkload.java`:122, 322
- `diesel/AlterTableCopyAlgorithm.java`:176
- `diesel/storage/avro/AvroBloomFilter.java`:338
- `diesel/storage/InMemoryRowStorage.java`:146
- `diesel/storage/page/AtomicFileWriter.java`:132
- `diesel/wal/WALConfig.java`:66
- `diesel/wal/WALSegment.java`:826

#### 109. java:S2065 — Fields in non-serializable classes should not be "transient" (12 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.4% | **Накопительно:** 2,990 (91.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** `transient` в классе без `Serializable` бессмыслен.

**Как исправлять:**
1. Удалить `transient` либо добавить `implements Serializable` (тогда проверить S1948).

**Примеры сообщений Sonar:**
- `Remove the "transient" modifier from this field.` (12×)

**Локации (12 проблем, все 1 файлов):**
- `diesel/SelectQuery.java`:127, 128, 129, 130, 131, 132, 133, 174 … (+4)

#### 110. java:S5411 — Avoid using boxed "Boolean" types directly in boolean expressions (12 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 6 | **Доля от всех проблем:** 0.4% | **Накопительно:** 3,002 (92.1%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** `Boolean` в условии может дать NPE при `null`.

**Как исправлять:**
1. Использовать примитив `boolean` или `Boolean.TRUE.equals(x)`/`Objects.equals`.

**Примеры сообщений Sonar:**
- `Use a primitive boolean expression here.` (12×)

**Локации (12 проблем, все 6 файлов):**
- `diesel/Database.java`:1709, 2235, 2341, 5036, 5106, 5120, 5144
- `diesel/executor/vectorized/DoubleColumn.java`:51
- `diesel/executor/vectorized/IntColumn.java`:51
- `diesel/executor/vectorized/LongColumn.java`:51
- `diesel/PreparedStatement.java`:158
- `diesel/SelectQuery.java`:2396

#### 111. java:S6878 — Use record pattern instead of explicit field access (12 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.4% | **Накопительно:** 3,014 (92.5%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Ручное извлечение компонентов record после `instanceof` — можно записать короче.

**Как исправлять:**
1. Применить record pattern в `instanceof`/`switch` (Java 21).

**Примеры сообщений Sonar:**
- `Use the record pattern instead of this pattern match variable.` (12×)

**Локации (12 проблем, все 2 файлов):**
- `diesel/Table.java`:2606, 2614, 2616, 2623, 2625, 2627, 2629, 2635
- `diesel/expression/sql/SqlExpressionParser.java`:624, 627, 631, 636

#### 112. java:S1126 — Return of boolean expressions should not be wrapped into an "if-then-else" statement (11 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 8 | **Доля от всех проблем:** 0.3% | **Накопительно:** 3,025 (92.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** `if (c) return true; else return false;`.

**Как исправлять:**
1. Заменить на `return c;`.

**Примеры сообщений Sonar:**
- `Replace this if-then-else statement by a single return statement.` (11×)

**Локации (11 проблем, все 8 файлов):**
- `diesel/TupleVisibility.java`:101, 144, 245
- `diesel/SelectQuery.java`:2493, 5511
- `diesel/checksum/ChecksummedPage.java`:137
- `diesel/concurrency/Lock.java`:89
- `diesel/partition/PartitionExchange.java`:159
- `diesel/partition/RangePartition.java`:79
- `diesel/SqlLexer.java`:140
- `diesel/storage/DelimitedByteParser.java`:123

#### 113. java:S3626 — Jump statements should not be redundant (11 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 6 | **Доля от всех проблем:** 0.3% | **Накопительно:** 3,036 (93.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Лишний `continue`/`return` в конце блока.

**Как исправлять:**
1. Удалить избыточный jump.

**Примеры сообщений Sonar:**
- `Remove this redundant jump.` (11×)

**Локации (11 проблем, все 6 файлов):**
- `diesel/storage/avro/AvroRowStorage.java`:410, 418, 426, 434, 442
- `diesel/wal/WALSegment.java`:791, 795
- `diesel/concurrency/LockManager.java`:258
- `diesel/expression/sql/CanonicalSqlRewriter.java`:732
- `diesel/replication/LogicalDecoder.java`:108
- `diesel/sharding/DistributedInsertPlanner.java`:116

#### 114. java:S100 — Method names should comply with a naming convention (10 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 4 | **Доля от всех проблем:** 0.3% | **Накопительно:** 3,046 (93.5%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Имя метода не camelCase.

**Как исправлять:**
1. Переименовать метод и обновить вызовы.

**Примеры сообщений Sonar:**
- `Rename this method name to match the regular expression '^[a-z][a-zA-Z0-9]*$'.` (10×)

**Локации (10 проблем, все 4 файлов):**
- `diesel/storage/page/O_DIRECT_Natives.java`:23, 35, 43, 56, 69, 77, 86
- `diesel/storage/page/FallbackIO.java`:222
- `diesel/storage/page/FileChannelIO.java`:239
- `diesel/storage/page/O_DIRECT_IO.java`:298

#### 115. java:S117 — Local variable and method parameter names should comply with a naming convention (10 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 6 | **Доля от всех проблем:** 0.3% | **Накопительно:** 3,056 (93.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Имя локальной переменной/параметра не camelCase.

**Как исправлять:**
1. Переименовать через IDE Rename.

**Примеры сообщений Sonar:**
- `Rename this local variable to match the regular expression '^[a-z][a-zA-Z0-9]*$'.` (10×)

**Локации (10 проблем, все 6 файлов):**
- `diesel/storage/page/FileChannelIO.java`:55, 56, 57
- `src/test/java/diesel/partition/PartitionInsertTest.java`:233, 234, 235
- `diesel/checksum/CRC32C.java`:107
- `diesel/storage/page/O_DIRECT_IO.java`:63
- `diesel/storage/page/O_DIRECT_Natives.java`:35
- `src/test/java/diesel/storage/page/O_DIRECT_Integration_Test.java`:129

#### 116. java:S3599 — Double Brace Initialization should not be used (7 проблем)

- **Severity / Type:** MINOR / BUG
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.2% | **Накопительно:** 3,063 (94.0%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Инициализация через двойные фигурные скобки создаёт анонимный подкласс (лишний класс, проблемы с equals/сериализацией).

**Как исправлять:**
1. Создать коллекцию обычным способом и заполнить `put`/`add`/`Map.of`/`List.of` или передать в конструктор.

**Примеры сообщений Sonar:**
- `Use another way to initialize this instance.` (7×)

**Локации (7 проблем, все 2 файлов):**
- `diesel/Table.java`:593, 676, 685, 2233, 2526, 4515
- `diesel/schema/SchemaVersionRegistry.java`:225

#### 117. java:S1488 — Local variables should not be declared and then immediately returned or thrown (7 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 7 | **Доля от всех проблем:** 0.2% | **Накопительно:** 3,070 (94.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Переменная создаётся только чтобы сразу быть возвращённой/брошенной.

**Как исправлять:**
1. Возвращать/бросать выражение напрямую; если нужен понятный промежуточный шаг — вынести в метод с именем.

**Примеры сообщений Sonar:**
- `Immediately return this expression instead of assigning it to the temporary variable "durationMs".` (1×)
- `Immediately return this expression instead of assigning it to the temporary variable "entry".` (1×)
- `Immediately return this expression instead of assigning it to the temporary variable "node".` (1×)

**Локации (7 проблем, все 7 файлов):**
- `diesel/SelectQuery.java`:6251
- `diesel/types/JsonbValue.java`:112
- `src/test/java/diesel/checksum/CRC32CThroughputTest.java`:146
- `src/test/java/diesel/FlusherThroughputTest.java`:151
- `src/test/java/diesel/JsonlNullSemanticsTest.java`:44
- `src/test/java/diesel/replication/raft/BaseRaftTest.java`:96
- `src/test/java/diesel/WALBackpressureTest.java`:70

#### 118. java:S5842 — Repeated patterns in regular expressions should not match the empty string (6 проблем)

- **Severity / Type:** MINOR / BUG
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.2% | **Накопительно:** 3,076 (94.4%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Повторяющийся подшаблон может совпасть с пустой строкой.

**Как исправлять:**
1. Переписать квантификатор так, чтобы повторение требовало хотя бы один символ; добавить тест на пустой вход.

**Примеры сообщений Sonar:**
- `Rework this part of the regex to not match the empty string.` (6×)

**Локации (6 проблем, все 1 файлов):**
- `diesel/types/TypeOperatorSql.java`:10

#### 119. java:S2293 — The diamond operator ("<>") should be used (6 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.2% | **Накопительно:** 3,082 (94.6%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Тип-аргумент указан дважды `new ArrayList<String>()` вместо `new ArrayList<>()`.

**Как исправлять:**
1. Заменить на diamond `<>`; для анонимных классов (до Java 9) diamond недоступен — учесть.

**Примеры сообщений Sonar:**
- `Replace the type specification in this constructor call with the diamond operator ("<>").` (6×)

**Локации (6 проблем, все 3 файлов):**
- `diesel/Table.java`:5956, 5984, 5999
- `diesel/Database.java`:1099, 1219
- `diesel/wal/WALWriter.java`:441

#### 120. java:S3012 — Arrays and lists should not be copied using loops (6 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.2% | **Накопительно:** 3,088 (94.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Ручное копирование массива/списка циклом.

**Как исправлять:**
1. Использовать `Arrays.copyOf`/`System.arraycopy`/`Collections.addAll`/`new ArrayList<>(src)`.

**Примеры сообщений Sonar:**
- `Use "Arrays.copyOf", "Arrays.asList", "Collections.addAll" or "System.arraycopy" instead.` (6×)

**Локации (6 проблем, все 3 файлов):**
- `diesel/storage/json/JsonPathResolver.java`:79, 89, 158, 168
- `diesel/AggregateFunctions.java`:525
- `diesel/storage/avro/AvroPrimaryKeyIndex.java`:538

#### 121. java:S116 — Field names should comply with a naming convention (5 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.2% | **Накопительно:** 3,093 (94.9%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Имя поля не соответствует соглашению (camelCase / UPPER_SNAKE для констант).

**Как исправлять:**
1. Переименовать поле и обновить использования.

**Примеры сообщений Sonar:**
- `Rename this field "NESTED_READ" to match the regular expression '^[a-z][a-zA-Z0-9]*$'.` (1×)
- `Rename this field "NESTED_WRITE" to match the regular expression '^[a-z][a-zA-Z0-9]*$'.` (1×)
- `Rename this field "o_directIO" to match the regular expression '^[a-z][a-zA-Z0-9]*$'.` (1×)

**Локации (5 проблем, все 3 файлов):**
- `diesel/storage/page/FileChannelIO.java`:32, 33
- `src/test/java/diesel/AvroComplexTypeTest.java`:56, 57
- `diesel/storage/page/O_DIRECT_IO.java`:20

#### 122. java:S2386 — Mutable fields should not be "public static" (5 проблем)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 5 | **Доля от всех проблем:** 0.2% | **Накопительно:** 3,098 (95.1%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Публичное статическое мутабельное поле.

**Как исправлять:**
1. Сделать private/protected + getter, либо неизменяемым (`final`, `List.copyOf`, unmodifiable).

**Примеры сообщений Sonar:**
- `Make this member "protected".` (5×)

**Локации (5 проблем, все 5 файлов):**
- `diesel/net/WireProtocol.java`:45
- `diesel/replication/ReplicationWire.java`:52
- `diesel/storage/avro/DeflateLevelConfig.java`:69
- `diesel/storage/avro/SnappyOptimizedCodec.java`:47
- `diesel/storage/page/PageConfig.java`:28

#### 123. java:S1075 — URIs should not be hardcoded (4 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 4 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,102 (95.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Захардкоженный URI/путь.

**Как исправлять:**
1. Вынести в конфиг/параметр/константу с возможностью переопределения.

**Примеры сообщений Sonar:**
- `Refactor your code to get this URI from a customizable parameter.` (4×)

**Локации (4 проблемы, все 4 файлов):**
- `diesel/observability/AdminApiHandler.java`:19
- `diesel/observability/HealthCheck.java`:38
- `diesel/observability/MetricsHttpServer.java`:36
- `diesel/storage/avro/AvroMetrics.java`:75

#### 124. java:S1157 — Case insensitive string comparisons should be made without intermediate upper or lower casing (4 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,106 (95.3%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Сравнение через `toLowerCase()/toUpperCase()` + `equals()`.

**Как исправлять:**
1. Использовать `equalsIgnoreCase` или нормализацию с `Locale.ROOT`.

**Примеры сообщений Sonar:**
- `Replace these toUpperCase()/toLowerCase() and equals() calls with a single equalsIgnoreCase() call.` (4×)

**Локации (4 проблемы, все 3 файлов):**
- `diesel/CliRepl.java`:617, 618
- `diesel/QueryParser.java`:5384
- `diesel/SubqueryParser.java`:680

#### 125. java:S1612 — Lambdas should be replaced with method references (4 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 4 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,110 (95.5%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Лямбда-обёртка над существующим методом.

**Как исправлять:**
1. Заменить на method reference `Type::method`.

**Примеры сообщений Sonar:**
- `Replace this lambda with method reference 'activeTransactions::size'.` (1×)
- `Replace this lambda with method reference 'samples::putIfAbsent'.` (1×)
- `Replace this lambda with method reference 'Session::getToken'.` (1×)

**Локации (4 проблемы, все 4 файлов):**
- `diesel/AdminUiSupport.java`:606
- `diesel/BTreeIndex.java`:755
- `diesel/Database.java`:450
- `diesel/executor/parallel/AggregateMerger.java`:57

#### 126. java:S2147 — Catches should be combined (4 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,114 (95.6%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Дублирующиеся `catch`-блоки.

**Как исправлять:**
1. Объединить в multi-catch `catch (A | B e)`.

**Примеры сообщений Sonar:**
- `Combine this catch with the one at line 103, which has the same body.` (1×)
- `Combine this catch with the one at line 1895, which has the same body.` (1×)
- `Combine this catch with the one at line 221, which has the same body.` (1×)

**Локации (4 проблемы, все 3 файлов):**
- `diesel/Database.java`:1899, 2369
- `diesel/storage/json/GsonStreamParser.java`:105
- `diesel/wal/WALWriter.java`:228

#### 127. java:S2676 — "Math.abs" and negation should not be used on numbers that could be "MIN_VALUE" (3 проблемы)

- **Severity / Type:** MINOR / BUG
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,117 (95.7%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Возможное переполнение при `Math.abs`/отрицании MIN_VALUE.

**Как исправлять:**
1. Использовать `Math.absExact`/`negateExact` или проверку границ.

**Примеры сообщений Sonar:**
- `Use the original value instead.` (3×)

**Локации (3 проблемы, все 2 файлов):**
- `diesel/partition/HashPartition.java`:79, 103
- `diesel/SubqueryParser.java`:623

#### 128. java:S899 — Return values should not be ignored when they contain the operation status code (3 проблемы)

- **Severity / Type:** MINOR / BUG
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,120 (95.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Игнорируется статусный boolean-результат операции.

**Как исправлять:**
1. Проверить и обработать результат либо явно задокументировать намеренный пропуск.

**Примеры сообщений Sonar:**
- `Do something with the "boolean" value returned by "await".` (1×)
- `Do something with the "boolean" value returned by "delete".` (1×)
- `Do something with the "boolean" value returned by "hasNext".` (1×)

**Локации (3 проблемы, все 3 файлов):**
- `diesel/DatabaseServer.java`:1347
- `diesel/SelectQuery.java`:3203
- `diesel/storage/avro/AvroSecondaryIndexManager.java`:413

#### 129. java:S101 — Class names should comply with a naming convention (3 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 3 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,123 (95.9%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Имя класса не PascalCase.

**Как исправлять:**
1. Переименовать класс и файл, обновить ссылки.

**Примеры сообщений Sonar:**
- `Rename this class name to match the regular expression '^[A-Z][a-zA-Z0-9]*$'.` (3×)

**Локации (3 проблемы, все 3 файлов):**
- `diesel/storage/page/O_DIRECT_BufferPool.java`:14
- `diesel/storage/page/O_DIRECT_IO.java`:15
- `diesel/storage/page/O_DIRECT_Natives.java`:6

#### 130. java:S1155 — "Collection.isEmpty()" should be used to test for emptiness (3 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,126 (95.9%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Проверка размера коллекции вместо `isEmpty()`.

**Как исправлять:**
1. Заменить на `isEmpty()`/`!isEmpty()`.

**Примеры сообщений Sonar:**
- `Use isEmpty() to check whether the collection is empty or not.` (3×)

**Локации (3 проблемы, все 2 файлов):**
- `diesel/ShowCreateTableQuery.java`:128, 154
- `diesel/CliRepl.java`:314

#### 131. java:S2272 — "Iterator.next()" methods should throw "NoSuchElementException" (2 проблемы)

- **Severity / Type:** MINOR / BUG
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,128 (96.0%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** `next()` не бросает `NoSuchElementException` при отсутствии элемента.

**Как исправлять:**
1. Проверять `hasNext()` и бросать `NoSuchElementException`.

**Примеры сообщений Sonar:**
- `Add a "NoSuchElementException" for iteration beyond the end of the collection.` (2×)

**Локации (2 проблемы, все 2 файлов):**
- `diesel/SelectQuery.java`:5537
- `diesel/storage/avro/AvroReadIterator.java`:46

#### 132. java:S1125 — Boolean literals should not be redundant (2 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,130 (96.1%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Лишние `true`/`false` в логических выражениях.

**Как исправлять:**
1. Упростить условие/возврат.

**Примеры сообщений Sonar:**
- `Remove the unnecessary boolean literal.` (2×)

**Локации (2 проблемы, все 1 файлов):**
- `diesel/setop/SetOperationParser.java`:62, 99

#### 133. java:S1220 — The default unnamed package should not be used (2 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,132 (96.1%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Класс в пакете по умолчанию.

**Как исправлять:**
1. Перенести в именованный пакет.

**Примеры сообщений Sonar:**
- `Move this file to a named package.` (2×)

**Локации (2 проблемы, все 2 файлов):**
- `src/test/java/diesel/checksum/SimpleChecksumTest.java`:n/a
- `src/test/java/diesel/TransactionDebugTest.java`:n/a

#### 134. java:S1301 — "switch" statements should have at least 3 "case" clauses (2 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,134 (96.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Маленький `switch` (1–2 ветки).

**Как исправлять:**
1. Заменить на `if/else`.

**Примеры сообщений Sonar:**
- `Replace this "switch" statement by "if" statements to increase readability.` (2×)

**Локации (2 проблемы, все 2 файлов):**
- `diesel/Database.java`:5630
- `diesel/QueryParser.java`:8537

#### 135. java:S1602 — Lambdas containing only one statement should not nest this statement in a block (2 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,136 (96.3%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Лямбда с одним выражением в блоке `{ return ...; }`.

**Как исправлять:**
1. Убрать блок и `return`.

**Примеры сообщений Sonar:**
- `Remove useless curly braces around statement` (1×)
- `Remove useless curly braces around statement and then remove useless return keyword` (1×)

**Локации (2 проблемы, все 2 файлов):**
- `diesel/BTreeIndex.java`:755
- `diesel/SyncReplicationCoordinator.java`:138

#### 136. java:S1640 — Maps with keys that are enum values should use the EnumMap implementation (2 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,138 (96.3%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** `HashMap<Enum, V>` вместо `EnumMap`.

**Как исправлять:**
1. Заменить на `new EnumMap<>(EnumType.class)`.

**Примеры сообщений Sonar:**
- `Convert this Map to an EnumMap.` (2×)

**Локации (2 проблемы, все 2 файлов):**
- `diesel/net/messages/MessageCodecRegistry.java`:12
- `diesel/SubqueryResolver.java`:48

#### 137. java:S1643 — Strings should not be concatenated using '+' in a loop (2 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,140 (96.4%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Конкатенация строк в цикле через `+`.

**Как исправлять:**
1. Использовать `StringBuilder`/`StringJoiner`.

**Примеры сообщений Sonar:**
- `Use a StringBuilder instead.` (2×)

**Локации (2 проблемы, все 1 файлов):**
- `diesel/storage/json/JsonPathResolver.java`:84, 163

#### 138. java:S1659 — Multiple variables should not be declared on the same line (2 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,142 (96.4%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Несколько объявлений переменных в одной строке.

**Как исправлять:**
1. Разделить объявления по строкам.

**Примеры сообщений Sonar:**
- `Declare "durationNanos" on a separate line.` (1×)
- `Declare "source" and all following declarations on a separate line.` (1×)

**Локации (2 проблемы, все 1 файлов):**
- `diesel/storage/avro/AvroBackupManager.java`:441, 442

#### 139. java:S2094 — Classes should not be empty (2 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,144 (96.5%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Пустой класс.

**Как исправлять:**
1. Удалить, сделать интерфейсом или наполнить.

**Примеры сообщений Sonar:**
- `Remove this empty class, write its code or make it an "interface".` (2×)

**Локации (2 проблемы, все 1 файлов):**
- `diesel/net/libpq/LibpqMessageDecoder.java`:282, 302

#### 140. java:S2160 — Subclasses that add fields to classes that override "equals" should also override "equals" (2 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,146 (96.6%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Подкласс добавляет поля, но не переопределяет `equals`.

**Как исправлять:**
1. Переопределить `equals`/`hashCode` или использовать композицию.

**Примеры сообщений Sonar:**
- `Override the "equals" method in this class.` (2×)

**Локации (2 проблемы, все 2 файлов):**
- `diesel/storage/JsonlBlockManager.java`:123
- `diesel/wal/WALManager.java`:763

#### 141. java:S2737 — "catch" clauses should do more than rethrow (2 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,148 (96.6%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** `catch`, который только перебрасывает исключение.

**Как исправлять:**
1. Удалить блок или добавить контекст/логирование.

**Примеры сообщений Sonar:**
- `Add logic to this catch clause or eliminate it and rethrow the exception automatically.` (2×)

**Локации (2 проблемы, все 2 файлов):**
- `diesel/net/WireProtocol.java`:147
- `diesel/QueryParser.java`:8198

#### 142. java:S4276 — Functional Interfaces should be as specialised as possible (2 проблемы)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.1% | **Накопительно:** 3,150 (96.7%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Используется обобщённый функциональный интерфейс с боксом вместо примитивного.

**Как исправлять:**
1. Заменить на `ToIntFunction`/`ToLongFunction`/`ToDoubleFunction` и т.п.

**Примеры сообщений Sonar:**
- `Refactor this code to use the more specialised Functional Interface 'ToDoubleFunction<Object>'` (1×)
- `Refactor this code to use the more specialised Functional Interface 'UnaryOperator<String>'` (1×)

**Локации (2 проблемы, все 2 файлов):**
- `diesel/SqlParsingUtils.java`:162
- `diesel/storage/avro/RangePartitionStrategy.java`:159

#### 143. java:S1153 — "String.valueOf()" should not be appended to a "String" (1 проблема)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 3,151 (96.7%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** `append(String.valueOf(x))` избыточен.

**Как исправлять:**
1. Заменить на `append(x)` (учесть перегрузку для `char[]`).

**Примеры сообщений Sonar:**
- `Directly append the argument of String.valueOf().` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/array/ArrayGinIndex.java`:141

#### 144. java:S1165 — Exception classes should have final fields (1 проблема)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 3,152 (96.7%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Не-final поле в классе исключения.

**Как исправлять:**
1. Сделать поле `final`.

**Примеры сообщений Sonar:**
- `Make this "errors" field final.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/storage/avro/AvroDataValidator.java`:171

#### 145. java:S1264 — A "while" loop should be used instead of a "for" loop (1 проблема)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 3,153 (96.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** `for` без инициализации/инкремента.

**Как исправлять:**
1. Заменить на `while`.

**Примеры сообщений Sonar:**
- `Replace this "for" loop with a "while" loop.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/QueryParser.java`:5116

#### 146. java:S4034 — "Stream" call chains should be simplified when possible (1 проблема)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 3,154 (96.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** `filter(...).findAny().isPresent()` заменяется `anyMatch(...)`.

**Как исправлять:**
1. Упростить цепочку: `anyMatch`, `noneMatch`, `allMatch` или `count() == 0` → `isEmpty` для коллекций.

**Примеры сообщений Sonar:**
- `Replace this "filter().findAny().isPresent()" chain with "anyMatch()".` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/backup/PhysicalRestore.java`:205

#### 147. java:S4201 — Null checks should not be used with "instanceof" (1 проблема)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 3,155 (96.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** `if (x != null && x instanceof Foo)` — проверка `null` избыточна.

**Как исправлять:**
1. Убрать проверку `null`; `instanceof` для `null` возвращает `false`.

**Примеры сообщений Sonar:**
- `Remove this unnecessary null check; "instanceof" returns false for nulls.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/partition/RangePartition.java`:128

#### 148. java:S6205 — Switch arrow labels should not use redundant keywords (1 проблема)

- **Severity / Type:** MINOR / CODE_SMELL
- **Затронуто файлов:** 1 | **Доля от всех проблем:** 0.0% | **Накопительно:** 3,156 (96.9%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** В `case X -> { ... }` лишний блок/`yield` для одного выражения.

**Как исправлять:**
1. Убрать фигурные скобки и `yield`, оставить выражение.

**Примеры сообщений Sonar:**
- `Remove this redundant block.` (1×)

**Локации (1 проблема, все 1 файлов):**
- `diesel/recovery/UndoPhase.java`:183

### ℹ️ INFO (7 правил, 102 проблемы)

#### 149. java:S6539 — Classes should not depend on an excessive number of classes (aka Monster Class) (35 проблем)

- **Severity / Type:** INFO / CODE_SMELL
- **Затронуто файлов:** 10 | **Доля от всех проблем:** 1.1% | **Накопительно:** 3,191 (97.9%)
- **Effort:** Высокий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Класс зависит от слишком большого числа других классов — «монстр-класс» с множеством ответственностей.

**Как исправлять:**
1. Выделить вспомогательные классы/пакеты по ответственностям (например парсинг/планирование/исполнение).
2. Разбивать постепенно, оставляя публичный фасад и покрывая поведение тестами.
3. INFO-правило: делать после BLOCKER/CRITICAL/MAJOR.

**Примеры сообщений Sonar:**
- `Split this âMonster Classâ into smaller and more specialized ones to reduce its dependencies on other classes from 69 to the maximum authorized 20 or less.` (6×)
- `Split this âMonster Classâ into smaller and more specialized ones to reduce its dependencies on other classes from 81 to the maximum authorized 20 or less.` (3×)
- `Split this âMonster Classâ into smaller and more specialized ones to reduce its dependencies on other classes from 82 to the maximum authorized 20 or less.` (3×)

**Локации (35 проблем, все 10 файлов):**
- `diesel/QueryParser.java`:121, 471, 487, 682, 723 … (+8)
- `diesel/SelectQuery.java`:109, 682, 717, 732, 747 … (+4)
- `diesel/Table.java`:164, 270, 920, 966, 2724
- `diesel/Database.java`:235, 3151
- `diesel/AdminUiSupport.java`:38
- `diesel/DatabaseClient.java`:65
- `diesel/DatabaseServer.java`:40
- `diesel/ExplainQuery.java`:29
- `diesel/QueryOptimizer.java`:39
- `diesel/storage/JsonlRowStorage.java`:108

#### 150. java:S1133 — Deprecated code should be removed (16 проблем)

- **Severity / Type:** INFO / CODE_SMELL
- **Затронуто файлов:** 4 | **Доля от всех проблем:** 0.5% | **Накопительно:** 3,207 (98.4%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Устаревший код всё ещё присутствует.

**Как исправлять:**
1. Удалить после миграции вызовов или заменить на актуальный API.

**Примеры сообщений Sonar:**
- `Do not forget to remove this deprecated code someday.` (16×)

**Локации (16 проблем, все 4 файлов):**
- `diesel/storage/CsvRowStorage.java`:435, 444, 454, 464, 474
- `diesel/storage/DelimitedIndexManager.java`:774, 799, 814, 824, 834
- `diesel/storage/TsvRowStorage.java`:408, 417, 427, 437, 447
- `diesel/partition/PartitionManager.java`:152

#### 151. java:S6541 — Methods should not perform too many tasks (aka Brain method) (14 проблем)

- **Severity / Type:** INFO / CODE_SMELL
- **Затронуто файлов:** 11 | **Доля от всех проблем:** 0.4% | **Накопительно:** 3,221 (98.9%)
- **Effort:** Высокий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** «Мозговой» метод: много строк, высокая сложность и вложенность — тяжело понимать и тестировать.

**Как исправлять:**
1. Разбить метод на фазы/шаги (extract method), выделить именованные подзадачи.
2. Связано с S3776: рефакторинг сложности закрывает оба правила.
3. INFO-правило: планировать вместе с S3776.

**Примеры сообщений Sonar:**
- `A "Brain Method" was detected. Refactor it to reduce at least one of the following metrics: LOC from 105 to 64, Complexity from 21 to 14, Nesting Level from 4 to 2, Number of Variables from 20 to 6.` (1×)
- `A "Brain Method" was detected. Refactor it to reduce at least one of the following metrics: LOC from 105 to 64, Complexity from 23 to 14, Nesting Level from 5 to 2, Number of Variables from 22 to 6.` (1×)
- `A "Brain Method" was detected. Refactor it to reduce at least one of the following metrics: LOC from 125 to 64, Complexity from 35 to 14, Nesting Level from 5 to 2, Number of Variables from 25 to 6.` (1×)

**Локации (14 проблем, все 11 файлов):**
- `diesel/Database.java`:1696, 3194, 7881
- `diesel/DatabaseServer.java`:271, 1022
- `diesel/concurrency/LockManager.java`:132
- `diesel/observability/AdminApiHandler.java`:56
- `diesel/partition/PartitionPruner.java`:124
- `diesel/QueryParser.java`:2083
- `diesel/recovery/PointInTimeRecovery.java`:75
- `diesel/recovery/UndoPhase.java`:79
- `diesel/SelectQuery.java`:1356
- `diesel/storage/JsonlSchemaManager.java`:571
- `diesel/Table.java`:4288

#### 152. java:S1135 — Track uses of "TODO" tags (11 проблем)

- **Severity / Type:** INFO / CODE_SMELL
- **Затронуто файлов:** 8 | **Доля от всех проблем:** 0.3% | **Накопительно:** 3,232 (99.2%)
- **Effort:** Низкий | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Незакрытый TODO.

**Как исправлять:**
1. Выполнить, удалить или оформить ссылкой на issue.

**Примеры сообщений Sonar:**
- `Complete the task associated to this TODO comment.` (11×)

**Локации (11 проблем, все 8 файлов):**
- `diesel/SelectQuery.java`:1653, 1725, 1738
- `diesel/Database.java`:1130, 1255
- `diesel/DatabaseServer.java`:1026
- `diesel/logging/DieselLogConfig.java`:493
- `diesel/logging/DieselRedactionTurboFilter.java`:57
- `diesel/logging/DieselSamplingTurboFilter.java`:116
- `src/test/java/diesel/logging/DieselAsyncAppenderTest.java`:390
- `src/test/java/diesel/logging/DieselRedactionTurboFilterTest.java`:126

#### 153. java:S6208 — Comma-separated labels should be used in Switch with colon case (11 проблем)

- **Severity / Type:** INFO / CODE_SMELL
- **Затронуто файлов:** 5 | **Доля от всех проблем:** 0.3% | **Накопительно:** 3,243 (99.5%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** Пустые `case A: case B:` можно записать компактнее `case A, B:`.

**Как исправлять:**
1. Объединить пустые метки через запятую; тело перенести в общую ветку.

**Примеры сообщений Sonar:**
- `Merge the previous cases into this one using comma-separated label.` (11×)

**Локации (11 проблем, все 5 файлов):**
- `diesel/logging/DieselLogConfig.java`:255, 260, 267
- `diesel/storage/avro/AdaptiveCompressionManager.java`:473, 477
- `diesel/storage/avro/AvroCompressionConfig.java`:172, 176
- `diesel/storage/avro/AvroDataValidator.java`:687, 691
- `diesel/storage/avro/SchemaConflictResolver.java`:637, 642

#### 154. java:S5786 — JUnit5 test classes and methods should have default package visibility (9 проблем)

- **Severity / Type:** INFO / CODE_SMELL
- **Затронуто файлов:** 2 | **Доля от всех проблем:** 0.3% | **Накопительно:** 3,252 (99.8%)
- **Effort:** Низкий | **Авто-фиксируемость:** высокая (IDE/механика)

**Что не так:** `public` у JUnit 5 теста избыточен.

**Как исправлять:**
1. Убрать `public`.

**Примеры сообщений Sonar:**
- `Remove this 'public' modifier.` (9×)

**Локации (9 проблем, все 2 файлов):**
- `src/test/java/diesel/net/messages/WireProtocolSecurityTest.java`:17, 20, 35, 55, 87, 107, 129, 149
- `src/test/java/diesel/replication/raft/SplitBrainTest.java`:23

#### 155. java:S6548 — The Singleton design pattern should be used with care (6 проблем)

- **Severity / Type:** INFO / CODE_SMELL
- **Затронуто файлов:** 6 | **Доля от всех проблем:** 0.2% | **Накопительно:** 3,258 (100.0%)
- **Effort:** Средний | **Авто-фиксируемость:** требует ручного/полуавтоматического рефакторинга

**Что не так:** Обнаружена реализация Singleton — сложно тестировать, глобальное состояние, проблемы с загрузкой классов.

**Как исправлять:**
1. Рассмотреть внедрение зависимости (DI) или передачу экземпляра явно.
2. Если singleton нужен — сделать инициализацию потокобезопасной (static holder / enum) и документировать.
3. INFO-правило: не блокер.

**Примеры сообщений Sonar:**
- `A Singleton implementation was detected. Make sure the use of the Singleton pattern is required and the implementation is the right one for the context.` (6×)

**Локации (6 проблем, все 6 файлов):**
- `diesel/observability/MetricsRegistry.java`:30
- `diesel/QueryOptimizer.java`:39
- `diesel/QueryProfiler.java`:42
- `diesel/storage/avro/AvroAuditLogger.java`:48
- `diesel/storage/avro/AvroMetrics.java`:54
- `diesel/trigger/TriggerPriorityComparator.java`:6

---

## 📈 Распределение проблем по типам

| Тип проблемы | Проблем | Правил | % от всех |
|--------------|---------|--------|-----------|
| BUG | 234 | 34 | 7.2% |
| CODE_SMELL | 3,024 | 121 | 92.8% |
| VULNERABILITY | 0 | 0 | 0.0% |
| SECURITY_HOTSPOT | 0 | 0 | 0.0% |

### BUG-правила (34 правил, 234 багов) — reliability rating E

| # | Правило | Severity | Проблем | Файлов | Описание |
|---|---------|----------|---------|--------|----------|
| 1 | java:S2095 | BLOCKER | 5 | 5 | Resources should be closed |
| 2 | java:S2189 | BLOCKER | 1 | 1 | Loops should not be infinite |
| 3 | java:S4275 | CRITICAL | 4 | 4 | Getters and setters should access the expected fields |
| 4 | java:S3518 | CRITICAL | 3 | 3 | Zero should not be a possible denominator |
| 5 | java:S1143 | CRITICAL | 1 | 1 | Jump statements should not occur in "finally" blocks |
| 6 | java:S1175 | CRITICAL | 1 | 1 | The signature of "finalize()" should match that of "Object.finalize()" |
| 7 | java:S5994 | CRITICAL | 1 | 1 | Regex patterns following a possessive quantifier should not always fail |
| 8 | java:S2259 | MAJOR | 31 | 16 | Null pointers should not be dereferenced |
| 9 | java:S5998 | MAJOR | 21 | 7 | Regular expressions should not overflow the stack |
| 10 | java:S5164 | MAJOR | 12 | 7 | "ThreadLocal" variables should be cleaned up when no longer used |
| 11 | java:S6218 | MAJOR | 11 | 8 | Equals method should be overridden in records containing array fields |
| 12 | java:S2142 | MAJOR | 9 | 1 | "InterruptedException" and "ThreadDeath" should not be ignored |
| 13 | java:S2583 | MAJOR | 4 | 2 | Conditionally executed code should be reachable |
| 14 | java:S1751 | MAJOR | 2 | 2 | Loops with at most one iteration should be refactored |
| 15 | java:S2111 | MAJOR | 2 | 1 | "BigDecimal(double)" should not be used |
| 16 | java:S2886 | MAJOR | 2 | 2 | Getters and setters should be synchronized in pairs |
| 17 | java:S3078 | MAJOR | 2 | 2 | "volatile" variables should not be used with compound operators |
| 18 | java:S5850 | MAJOR | 2 | 2 | Alternatives in regular expressions should be grouped when used with anchors |
| 19 | java:S1764 | MAJOR | 1 | 1 | Identical expressions should not be used on both sides of a binary operator |
| 20 | java:S1872 | MAJOR | 1 | 1 | Classes should not be compared by name |
| 21 | java:S2118 | MAJOR | 1 | 1 | "writeObject" argument must implement "Serializable" |
| 22 | java:S2154 | MAJOR | 1 | 1 | Dissimilar primitive wrappers should not be used with the ternary operator without explicit casting |
| 23 | java:S2445 | MAJOR | 1 | 1 | Blocks should be synchronized on "private final" fields |
| 24 | java:S2677 | MAJOR | 1 | 1 | "read" and "readLine" return values should be used |
| 25 | java:S3923 | MAJOR | 1 | 1 | All branches in a conditional structure should not have exactly the same implementation |
| 26 | java:S4348 | MAJOR | 1 | 1 | "iterator" should not return "this" |
| 27 | java:S5855 | MAJOR | 1 | 1 | Regex alternatives should not be redundant |
| 28 | java:S3077 | MINOR | 78 | 29 | Non-primitive fields should not be "volatile" |
| 29 | java:S2184 | MINOR | 12 | 8 | Math operands should be cast before assignment |
| 30 | java:S3599 | MINOR | 7 | 2 | Double Brace Initialization should not be used |
| 31 | java:S5842 | MINOR | 6 | 1 | Repeated patterns in regular expressions should not match the empty string |
| 32 | java:S2676 | MINOR | 3 | 2 | "Math.abs" and negation should not be used on numbers that could be "MIN_VALUE" |
| 33 | java:S899 | MINOR | 3 | 3 | Return values should not be ignored when they contain the operation status code |
| 34 | java:S2272 | MINOR | 2 | 2 | "Iterator.next()" methods should throw "NoSuchElementException" |

**Рекомендация:** BUG-правила исправлять вместе с их severity-фазой, но при равенстве — раньше code smells (особенно BLOCKER BUG S2095, CRITICAL BUG S4275/S3518/S5994/S1175/S1143 и MAJOR BUG S2259/S3077/S5998/S5164).

---

## 🏆 Топ-30 файлов по количеству проблем

| # | Файл | Проблем | % от всех | Главное правило файла |
|---|------|---------|-----------|------------------------|
| 1 | diesel/QueryParser.java | 345 | 10.6% | java:S5869 (103) |
| 2 | diesel/Database.java | 216 | 6.6% | java:S1192 (37) |
| 3 | diesel/SelectQuery.java | 154 | 4.7% | java:S3776 (36) |
| 4 | diesel/Table.java | 94 | 2.9% | java:S3776 (15) |
| 5 | diesel/backup/DieselRestore.java | 75 | 2.3% | java:S106 (72) |
| 6 | diesel/benchmarks/tpch/TpcHReferenceCalculator.java | 67 | 2.1% | java:S1192 (42) |
| 7 | diesel/CliRepl.java | 54 | 1.7% | java:S1068 (12) |
| 8 | diesel/backup/DieselBackup.java | 40 | 1.2% | java:S106 (40) |
| 9 | diesel/expression/sql/CanonicalSqlRewriter.java | 39 | 1.2% | java:S5869 (8) |
| 10 | diesel/LibpqClientHandler.java | 37 | 1.1% | java:S106 (6) |
| 11 | diesel/replication/ReplicationApplyPipeline.java | 30 | 0.9% | java:S106 (22) |
| 12 | diesel/types/TypeOperatorSql.java | 30 | 0.9% | java:S6397 (12) |
| 13 | diesel/DatabaseServer.java | 29 | 0.9% | java:S3077 (7) |
| 14 | diesel/backup/PhysicalRestore.java | 28 | 0.9% | java:S106 (23) |
| 15 | diesel/benchmarks/tpch/TpcHQueries.java | 28 | 0.9% | java:S3400 (22) |
| 16 | diesel/SubqueryParser.java | 27 | 0.8% | java:S3776 (8) |
| 17 | diesel/wal/WALSegment.java | 25 | 0.8% | java:S1481 (5) |
| 18 | diesel/replication/LogicalDecoder.java | 23 | 0.7% | java:S106 (12) |
| 19 | diesel/expression/sql/SqlExpressionParser.java | 21 | 0.6% | java:S3776 (9) |
| 20 | diesel/optimizer/SubqueryUnnester.java | 20 | 0.6% | java:S5869 (12) |
| 21 | src/test/java/diesel/wal/GroupCommitCoordinatorTest.java | 19 | 0.6% | java:S1481 (9) |
| 22 | diesel/setop/SetOperationParser.java | 18 | 0.6% | java:S127 (5) |
| 23 | diesel/sharding/DistributedQueryPlanner.java | 18 | 0.6% | java:S5869 (6) |
| 24 | diesel/UndoLog.java | 18 | 0.6% | java:S6213 (10) |
| 25 | diesel/storage/avro/AvroRowStorage.java | 17 | 0.5% | java:S3626 (5) |
| 26 | diesel/storage/page/PageHeader.java | 17 | 0.5% | java:S1068 (14) |
| 27 | diesel/security/tde/WalCipher.java | 16 | 0.5% | java:S1168 (6) |
| 28 | diesel/storage/avro/AvroPrimaryKeyIndex.java | 16 | 0.5% | java:S1168 (7) |
| 29 | diesel/storage/JsonlSchemaManager.java | 16 | 0.5% | java:S1192 (9) |
| 30 | diesel/AdminUiSupport.java | 14 | 0.4% | java:S1192 (7) |

**Вывод:** 3 файла (`QueryParser.java`, `Database.java`, `SelectQuery.java`) содержат **715 проблем (21.9%)**. Топ-10 файлов — **1,121 (34.4%)**.

### Концентрация по каталогам/модулям

| Каталог | Проблем | % от всех |
|---------|---------|-----------|
| diesel/ | 1,172 | 36.0% |
| diesel/storage/ | 456 | 14.0% |
| diesel/backup/ | 211 | 6.5% |
| src/test/java/diesel/ | 178 | 5.5% |
| diesel/benchmarks/ | 132 | 4.1% |
| diesel/replication/ | 84 | 2.6% |
| diesel/optimizer/ | 79 | 2.4% |
| diesel/security/ | 70 | 2.1% |
| diesel/wal/ | 67 | 2.1% |
| diesel/expression/ | 66 | 2.0% |
| diesel/net/ | 57 | 1.7% |
| diesel/types/ | 53 | 1.6% |
| src/test/java/diesel/replication/ | 52 | 1.6% |
| diesel/executor/ | 47 | 1.4% |
| diesel/sharding/ | 44 | 1.4% |
| diesel/concurrency/ | 43 | 1.3% |
| diesel/partition/ | 33 | 1.0% |
| diesel/recovery/ | 27 | 0.8% |
| diesel/setop/ | 26 | 0.8% |
| diesel/materializedview/ | 25 | 0.8% |

… ещё 33 каталогов: 336 проблем.

---

## 🗺️ План действий (Roadmap)

Порядок строго по критичности и количеству проблем (соответствует `sonar-prompt9.md`):

### Фаза 0 — BLOCKER — 4 правила, 11 проблем (накопительно 11, 0.3%)

Из них ключевые: java:S2095 (5), java:S1845 (3), java:S3516 (2), java:S2189 (1).

### Фаза 1 — CRITICAL — 20 правил, 684 проблемы (накопительно 695, 21.3%)

Из них ключевые: java:S3776 (332), java:S1192 (271), java:S1948 (30), java:S1452 (10), java:S2479 (8), java:S1186 (7), java:S5826 (5), java:S4275 (4) и ещё 12 правил.

### Фаза 2 — MAJOR — 73 правила, 1753 проблемы (накопительно 2,448, 75.1%)

Из них ключевые: java:S106 (256), java:S5869 (178), java:S2925 (119), java:S6206 (95), java:S1068 (91), java:S1168 (77), java:S127 (74), java:S1854 (72) и ещё 65 правил.

### Фаза 3 — MINOR — 51 правило, 708 проблем (накопительно 3,156, 96.9%)

Из них ключевые: java:S135 (102), java:S1481 (79), java:S3077 (78), java:S1128 (73), java:S1905 (36), java:S6353 (35), java:S1130 (32), java:S6201 (32) и ещё 43 правил.

### Фаза 4 — INFO — 7 правил, 102 проблемы (накопительно 3,258, 100.0%)

Из них ключевые: java:S6539 (35), java:S1133 (16), java:S6541 (14), java:S1135 (11), java:S6208 (11), java:S5786 (9), java:S6548 (6).

**Порядок работы:**
1. Закрыть BLOCKER-проблемы (ресурсы, инвариантные возвраты, бесконечный цикл) — 1 промпт на правило.
2. Закрыть CRITICAL: начать с S3776 (332) и S1192 (271) — они дают 18.5% всех проблем; далее S1948, S1452, S2479 и мелкие CRITICAL.
3. MAJOR: сначала механические/однотипные (S106, S5869, S2925, S6206, S1068, S127, S1854, S1172, S6213) и опасные BUG (S2259, S5998, S5164, S6218, S2142), затем крупные рефакторинги (S107, S1141, S3358, S5843, S125, S4042 и т.д.).
4. MINOR: S135, S1481, S3077, S1128, S1905, S6353, S6201, S1130 и хвост.
5. INFO: S6539, S1133, S6541, S6208, S1135, S5786, S6548 — архитектурные/документационные.
6. Параллельно: включить передачу JaCoCo-отчёта в SonarScanner (Test Coverage = 0.0%).

---

## ➕ Сценарий «+20 проблем» (масштаб sonar9)

| Сценарий | Правил | Проблем | % от 3258 | Прирост проблем | Прирост, п.п. |
|----------|--------|---------|-----------|-----------------|---------------|
| Топ-20 правил | 20 | 2,200 | 67.5% | — | — |
| Топ-20 + 20 проблем из хвоста | 21 | 2,220 | 68.1% | +20 | +0.61 |
| Топ-30 правил | 30 | 2,524 | 77.5% | +324 | +9.9 |
| Топ-34 (порог 80%) | 34 | 2,625 | 80.6% | +425 | +13.0 |
| Топ-40 правил | 40 | 2,736 | 84.0% | +536 | +16.5 |
| Топ-50 правил | 50 | 2,867 | 88.0% | +667 | +20.5 |
| Топ-100 правил | 100 | 3,181 | 97.6% | +981 | +30.1 |
| Все 155 правил | 155 | 3,258 | 100.0% | +1,058 | +32.5 |

**Вывод:** одна «+20 проблем» даёт всего **+0.61 п.п.** покрытия (67.5% → 68.1%) — хвост sonar9 ещё длиннее, чем в sonar8. Чтобы дойти до 80%, нужно закрыть **34 правил целиком (2,625 проблем)**; оптимальная тактика — идти по severity-фазам и внутри каждой закрывать правила целиком, начиная с самых крупных.

---

## 💡 Ключевые инсайты

1. **Код вырос в 3 раза, долг — в 2.4 раза:** ncloc +201% (40,723 → 122,694), проблем +238% (964 → 3,258). Плотность проблем на 1K LOC выросла с 23.7 до 26.6 — качество на строку немного ухудшилось.
2. **Очень длинный хвост (155 правил):** топ-2 правила (S3776+S1192) дают **18.5%** проблем, топ-10 — **49.1%**, топ-30 — **77.5%**, а для 80% нужно **34 правил**; оставшееся 121 правило даёт лишь 19.4%.
3. **Концентрация в 3 файлах:** diesel/QueryParser.java (345, 10.6%), diesel/Database.java (216), diesel/SelectQuery.java (154) — вместе **715 (21.9%)**.
4. **Главный источник новых проблем — крупные новые модули:** backup/restore (DieselRestore 75, DieselBackup 40, PhysicalRestore 28, RestoreTool 14, DumpTool 13), benchmarks (TpcHReferenceCalculator 67, TpcHQueries 28), expression/sql (CanonicalSqlRewriter 39 и др.), sharding/replication/wal/security, а также тесты (10.6% всех проблем).
5. **Регрессии относительно sonar8 по сопоставимым правилам:** S106 5→256, S5869 17→178, S2925 8→119, S3776 100→332, S1192 66→271, S1068 27→91, S135 21→102, S1128 17→73, S1854 21→72, S1172 38→70, S6213 53→69, S1905 17→36, S1948 16→30, S1144 15→26, S2259 10→31, S127 10→74, S5843 9→37, S107 13→51, S1481 17→79. Новые высокочастотные правила (не входили в топ-30 sonar8): S3077 (78, BUG), S6206 (95, records), S5998 (21, BUG), S5164 (12, BUG), S6218 (11, BUG), S2142 (9, BUG), S6916 (6). Улучшились: S108 41→17, S1066 15→7, S6485 18→12, S3457 6→2, S1123 15→0.
6. **BUG-долг вырос: 234 багов в 34 правилах** (reliability rating E). Крупнейшие: S3077 (78, volatile на ссылках), S2259 (31, NPE), S5998 (21, переполнение стека regex), S5164 (12, ThreadLocal), S6218 (11, record+array equals), S2142 (9, InterruptedException), S2184 (12, переполнение int), S2095 (5, незакрытые ресурсы, BLOCKER).
7. **Дешёвые механические победы** (скрипты/IDE/автозамена): S106 (256), S5869 (178), S2925 (119), S1481 (79), S1128 (73), S1905 (36), S6353 (35), S6213 (69), S6201 (32), S6204 (15), S6885 (20), S6485 (12), S6126 (19), S1130 (32), S3626 (11), S1126 (11), S1125 (2), S1161 (3), S5786 (9) — вместе дают значимую долю без изменения логики.
8. **Крупные рефакторинги (не механические):** S3776 (332, Cognitive Complexity), S1192 (271, дубли литералов), S6206 (95, переход на records), S1168 (77, возврат пустых коллекций), S127 (74, мутация счётчика цикла), S107 (51), S6539 (35, Monster Class), S6541 (14, Brain Method), S1450 (25).
9. **Аномалии:** в основном дереве `diesel/` лежит Python-скрипт `diesel/replace_finerst.py` — из-за него появилось правило `python:S1192` (1 проблема); файл `src/test/java/diesel/storage/EnhancedRowStorageTest.java` нарушает соответствие package/директории (`java:S1598` CRITICAL).
10. **Test Coverage = 0.0% и Quality Gate:** JaCoCo настроен в pom.xml, но JaCoCo-отчёт не передаётся сканеру; Quality Gate вернул OK только потому, что на текущем инстансе это первый анализ (0 оценённых условий new-code). Для реального контроля качества нужно поднять инстанс/базу и настроить передачу покрытия.

---

## 📉 Эволюция ключевых метрик (vs sonar8.md)

| Метрика | sonar8 (2026-09-23) | sonar9 (2026-12-22) | Изменение |
|---------|---------------------|---------------------|-----------|
| Lines of Code (ncloc) | 40,723 | 122,694 | +81,971 (+201.3%) |
| Файлов main | 177 | 843 | +666 (+376.3%) |
| Функций | 3,291 | 10,467 | +7,176 (+218.0%) |
| Классов | 380 | 1,334 | +954 (+251.1%) |
| Tests | 1,198 | 1,611 | +413 (+34.5%) |
| Complexity | 10,580 | 31,633 | +21,053 (+199.0%) |
| Cognitive Complexity | 9,287 | 26,816 | +17,529 (+188.7%) |
| BLOCKER | 5 | 11 | +6 (+120.0%) |
| CRITICAL | 205 | 684 | +479 (+233.7%) |
| MAJOR | 542 | 1,753 | +1,211 (+223.4%) |
| MINOR | 167 | 708 | +541 (+324.0%) |
| INFO | 45 | 102 | +57 (+126.7%) |
| BUG | 45 | 234 | +189 (+420.0%) |
| Всего открытых проблем | 964 | 3,258 | +2,294 (+238.0%) |
| Duplicated Lines Density | 5.4% | 3.3% | -2.1 п.п. |
| Comment Lines Density | 18.5% | 15.7% | -2.8 п.п. |
| Test Coverage | 0.0% | 0.0% | 0 |
| Remediation Effort | 8,834 мин (147.2 ч) | 33,993 мин (566.6 ч) | +25,159 мин (+284.8%) |

> **Примечание об охвате:** sonar8 сканировал 177 main + 148 test файлов; sonar9 — 843 main + 744 test файлов (всего 1,590 проанализированных файлов). Рост метрик связан с развитием проекта за 3 месяца (сентябрь–декабрь 2026).

---

## 📋 Быстрая шпаргалка: полный список 155 правил по приоритету

| # | Правило | Severity | Type | Проблем | Файлов | Effort | Что исправляет |
|---|---------|----------|------|---------|--------|--------|----------------|
| 1 | java:S2095 | BLOCKER | BUG | 5 | 5 | Средний | Resources should be closed |
| 2 | java:S1845 | BLOCKER | CODE_SMELL | 3 | 3 | Низкий | Methods and field names should not be the same or differ only by capitalization |
| 3 | java:S3516 | BLOCKER | CODE_SMELL | 2 | 2 | Средний | Methods returns should not be invariant |
| 4 | java:S2189 | BLOCKER | BUG | 1 | 1 | Средний | Loops should not be infinite |
| 5 | java:S3776 | CRITICAL | CODE_SMELL | 332 | 139 | Высокий | Cognitive Complexity of methods should not be too high |
| 6 | java:S1192 | CRITICAL | CODE_SMELL | 271 | 64 | Средний | String literals should not be duplicated |
| 7 | java:S1948 | CRITICAL | CODE_SMELL | 30 | 12 | Средний | Fields in a "Serializable" class should either be transient or serializable |
| 8 | java:S1452 | CRITICAL | CODE_SMELL | 10 | 8 | Низкий | Generic wildcard types should not be used in return types |
| 9 | java:S2479 | CRITICAL | CODE_SMELL | 8 | 1 | Низкий | Whitespace and control characters in literals should be explicit |
| 10 | java:S1186 | CRITICAL | CODE_SMELL | 7 | 6 | Низкий | Methods should not be empty |
| 11 | java:S5826 | CRITICAL | CODE_SMELL | 5 | 3 | Низкий | Methods setUp() and tearDown() should be correctly annotated starting with JUnit4 |
| 12 | java:S4275 | CRITICAL | BUG | 4 | 4 | Низкий | Getters and setters should access the expected fields |
| 13 | java:S2093 | CRITICAL | CODE_SMELL | 4 | 3 | Низкий | Try-with-resources should be used |
| 14 | java:S3518 | CRITICAL | BUG | 3 | 3 | Низкий | Zero should not be a possible denominator |
| 15 | java:S1143 | CRITICAL | BUG | 1 | 1 | Средний | Jump statements should not occur in "finally" blocks |
| 16 | java:S1175 | CRITICAL | BUG | 1 | 1 | Низкий | The signature of "finalize()" should match that of "Object.finalize()" |
| 17 | java:S5994 | CRITICAL | BUG | 1 | 1 | Средний | Regex patterns following a possessive quantifier should not always fail |
| 18 | java:S1163 | CRITICAL | CODE_SMELL | 1 | 1 | Средний | Exceptions should not be thrown in finally blocks |
| 19 | java:S131 | CRITICAL | CODE_SMELL | 1 | 1 | Низкий | "switch" statements should have "default" clauses |
| 20 | java:S1598 | CRITICAL | CODE_SMELL | 1 | 1 | Низкий | Package declaration should match source file directory |
| 21 | java:S2447 | CRITICAL | CODE_SMELL | 1 | 1 | Низкий | "null" should not be returned from a "Boolean" method |
| 22 | java:S2692 | CRITICAL | CODE_SMELL | 1 | 1 | Низкий | "indexOf" checks should not be for positive numbers |
| 23 | java:S5361 | CRITICAL | CODE_SMELL | 1 | 1 | Низкий | "String#replace" should be preferred to "String#replaceAll" |
| 24 | python:S1192 | CRITICAL | CODE_SMELL | 1 | 1 | Низкий | String literals should not be duplicated |
| 25 | java:S106 | MAJOR | CODE_SMELL | 256 | 28 | Низкий | Standard outputs should not be used directly to log anything |
| 26 | java:S5869 | MAJOR | CODE_SMELL | 178 | 19 | Низкий | Character classes in regular expressions should not contain the same character twice |
| 27 | java:S2925 | MAJOR | CODE_SMELL | 119 | 59 | Средний | "Thread.sleep" should not be used in tests |
| 28 | java:S6206 | MAJOR | CODE_SMELL | 95 | 88 | Средний | Records should be used instead of ordinary classes when representing immutable data structure |
| 29 | java:S1068 | MAJOR | CODE_SMELL | 91 | 38 | Низкий | Unused "private" fields should be removed |
| 30 | java:S1168 | MAJOR | CODE_SMELL | 77 | 29 | Низкий | Empty arrays and collections should be returned instead of null |
| 31 | java:S127 | MAJOR | CODE_SMELL | 74 | 27 | Низкий | "for" loop stop conditions should be invariant |
| 32 | java:S1854 | MAJOR | CODE_SMELL | 72 | 38 | Низкий | Unused assignments should be removed |
| 33 | java:S1172 | MAJOR | CODE_SMELL | 70 | 51 | Низкий | Unused method parameters should be removed |
| 34 | java:S6213 | MAJOR | CODE_SMELL | 69 | 26 | Низкий | Restricted Identifiers should not be used as Identifiers |
| 35 | java:S107 | MAJOR | CODE_SMELL | 51 | 25 | Средний | Methods should not have too many parameters |
| 36 | java:S1141 | MAJOR | CODE_SMELL | 38 | 21 | Низкий | Try-catch blocks should not be nested |
| 37 | java:S3358 | MAJOR | CODE_SMELL | 38 | 13 | Низкий | Ternary operators should not be nested |
| 38 | java:S5843 | MAJOR | CODE_SMELL | 37 | 10 | Средний | Regular expressions should not be too complicated |
| 39 | java:S1117 | MAJOR | CODE_SMELL | 35 | 17 | Низкий | Local variables should not shadow class fields |
| 40 | java:S112 | MAJOR | CODE_SMELL | 32 | 22 | Низкий | Generic exceptions should never be thrown |
| 41 | java:S2259 | MAJOR | BUG | 31 | 16 | Низкий | Null pointers should not be dereferenced |
| 42 | java:S1144 | MAJOR | CODE_SMELL | 26 | 16 | Низкий | Unused "private" methods should be removed |
| 43 | java:S125 | MAJOR | CODE_SMELL | 26 | 22 | Низкий | Sections of code should not be commented out |
| 44 | java:S6397 | MAJOR | CODE_SMELL | 24 | 2 | Низкий | Character classes in regular expressions should not contain only one character |
| 45 | java:S5998 | MAJOR | BUG | 21 | 7 | Средний | Regular expressions should not overflow the stack |
| 46 | java:S6885 | MAJOR | CODE_SMELL | 20 | 11 | Низкий | Use built-in "Math.clamp" methods |
| 47 | java:S6126 | MAJOR | CODE_SMELL | 19 | 11 | Низкий | String multiline concatenation should be replaced with Text Blocks |
| 48 | java:S6880 | MAJOR | CODE_SMELL | 18 | 17 | Низкий | Use switch instead of if-else chain to compare a variable against multiple cases |
| 49 | java:S108 | MAJOR | CODE_SMELL | 17 | 13 | Низкий | Nested blocks of code should not be left empty |
| 50 | java:S6355 | MAJOR | CODE_SMELL | 16 | 4 | Низкий | Deprecated annotations should include explanations |
| 51 | java:S6204 | MAJOR | CODE_SMELL | 15 | 9 | Низкий | "Stream.toList()" method should be used instead of "collectors" when unmodifiable list needed |
| 52 | java:S1118 | MAJOR | CODE_SMELL | 14 | 14 | Низкий | Utility classes should not have public constructors |
| 53 | java:S5164 | MAJOR | BUG | 12 | 7 | Низкий | "ThreadLocal" variables should be cleaned up when no longer used |
| 54 | java:S6485 | MAJOR | CODE_SMELL | 12 | 10 | Низкий | Hash-based collections with known capacity should be initialized with the proper related static method |
| 55 | java:S6218 | MAJOR | BUG | 11 | 8 | Низкий | Equals method should be overridden in records containing array fields |
| 56 | java:S6395 | MAJOR | CODE_SMELL | 10 | 3 | Низкий | Non-capturing groups without quantifier should not be used |
| 57 | java:S2142 | MAJOR | BUG | 9 | 1 | Низкий | "InterruptedException" and "ThreadDeath" should not be ignored |
| 58 | java:S5860 | MAJOR | CODE_SMELL | 9 | 1 | Низкий | Names of regular expressions named groups should be used |
| 59 | java:S1181 | MAJOR | CODE_SMELL | 8 | 6 | Низкий | Throwable and Error should not be caught |
| 60 | java:S3011 | MAJOR | CODE_SMELL | 8 | 8 | Средний | Reflection should not be used to increase accessibility of classes, methods, or fields |
| 61 | java:S1066 | MAJOR | CODE_SMELL | 7 | 6 | Низкий | Mergeable "if" statements should be combined |
| 62 | java:S1171 | MAJOR | CODE_SMELL | 7 | 2 | Низкий | Only static class initializers should be used |
| 63 | java:S2864 | MAJOR | CODE_SMELL | 7 | 5 | Низкий | "entrySet()" should be iterated when both the key and value are needed |
| 64 | java:S3740 | MAJOR | CODE_SMELL | 6 | 4 | Низкий | Raw types should not be used |
| 65 | java:S6916 | MAJOR | CODE_SMELL | 6 | 3 | Низкий | Use when instead of a single if inside a pattern match body |
| 66 | java:S2589 | MAJOR | CODE_SMELL | 5 | 3 | Низкий | Boolean expressions should not be gratuitous |
| 67 | java:S2583 | MAJOR | BUG | 4 | 2 | Низкий | Conditionally executed code should be reachable |
| 68 | java:S1871 | MAJOR | CODE_SMELL | 4 | 3 | Низкий | Two branches in a conditional structure should not have exactly the same implementation |
| 69 | java:S2234 | MAJOR | CODE_SMELL | 4 | 3 | Низкий | Parameters should be passed in the correct order |
| 70 | java:S4042 | MAJOR | CODE_SMELL | 4 | 4 | Низкий | "java.nio.Files#delete" should be preferred |
| 71 | java:S4144 | MAJOR | CODE_SMELL | 4 | 4 | Низкий | Methods should not have identical implementations |
| 72 | java:S1161 | MAJOR | CODE_SMELL | 3 | 3 | Низкий | "@Override" should be used on overriding and implementing methods |
| 73 | java:S3824 | MAJOR | CODE_SMELL | 3 | 1 | Низкий | "Map.get" and value test should be replaced with single method call |
| 74 | java:S1751 | MAJOR | BUG | 2 | 2 | Низкий | Loops with at most one iteration should be refactored |
| 75 | java:S2111 | MAJOR | BUG | 2 | 1 | Низкий | "BigDecimal(double)" should not be used |
| 76 | java:S2886 | MAJOR | BUG | 2 | 2 | Низкий | Getters and setters should be synchronized in pairs |
| 77 | java:S3078 | MAJOR | BUG | 2 | 2 | Средний | "volatile" variables should not be used with compound operators |
| 78 | java:S5850 | MAJOR | BUG | 2 | 2 | Низкий | Alternatives in regular expressions should be grouped when used with anchors |
| 79 | java:S3457 | MAJOR | CODE_SMELL | 2 | 2 | Низкий | Format strings should be used correctly |
| 80 | java:S6019 | MAJOR | CODE_SMELL | 2 | 1 | Низкий | Reluctant quantifiers in regular expressions should be followed by an expression that can't match the empty string |
| 81 | java:S1764 | MAJOR | BUG | 1 | 1 | Низкий | Identical expressions should not be used on both sides of a binary operator |
| 82 | java:S1872 | MAJOR | BUG | 1 | 1 | Низкий | Classes should not be compared by name |
| 83 | java:S2118 | MAJOR | BUG | 1 | 1 | Средний | "writeObject" argument must implement "Serializable" |
| 84 | java:S2154 | MAJOR | BUG | 1 | 1 | Низкий | Dissimilar primitive wrappers should not be used with the ternary operator without explicit casting |
| 85 | java:S2445 | MAJOR | BUG | 1 | 1 | Низкий | Blocks should be synchronized on "private final" fields |
| 86 | java:S2677 | MAJOR | BUG | 1 | 1 | Низкий | "read" and "readLine" return values should be used |
| 87 | java:S3923 | MAJOR | BUG | 1 | 1 | Низкий | All branches in a conditional structure should not have exactly the same implementation |
| 88 | java:S4348 | MAJOR | BUG | 1 | 1 | Средний | "iterator" should not return "this" |
| 89 | java:S5855 | MAJOR | BUG | 1 | 1 | Низкий | Regex alternatives should not be redundant |
| 90 | java:S110 | MAJOR | CODE_SMELL | 1 | 1 | Средний | Inheritance tree of classes should not be too deep |
| 91 | java:S1149 | MAJOR | CODE_SMELL | 1 | 1 | Низкий | Synchronized classes "Vector", "Hashtable", "Stack" and "StringBuffer" should not be used |
| 92 | java:S1191 | MAJOR | CODE_SMELL | 1 | 1 | Средний | Classes from "sun.*" packages should not be used |
| 93 | java:S1479 | MAJOR | CODE_SMELL | 1 | 1 | Средний | "switch" statements should not have too many "case" clauses |
| 94 | java:S3985 | MAJOR | CODE_SMELL | 1 | 1 | Низкий | Unused "private" classes should be removed |
| 95 | java:S4165 | MAJOR | CODE_SMELL | 1 | 1 | Низкий | Assignments should not be redundant |
| 96 | java:S6035 | MAJOR | CODE_SMELL | 1 | 1 | Низкий | Single-character alternations in regular expressions should be replaced with character classes |
| 97 | java:S6207 | MAJOR | CODE_SMELL | 1 | 1 | Низкий | Redundant constructors/methods should be avoided in records |
| 98 | java:S135 | MINOR | CODE_SMELL | 102 | 51 | Средний | Loops should not contain more than a single "break" or "continue" statement |
| 99 | java:S1481 | MINOR | CODE_SMELL | 79 | 45 | Низкий | Unused local variables should be removed |
| 100 | java:S3077 | MINOR | BUG | 78 | 29 | Средний | Non-primitive fields should not be "volatile" |
| 101 | java:S1128 | MINOR | CODE_SMELL | 73 | 43 | Низкий | Unnecessary imports should be removed |
| 102 | java:S1905 | MINOR | CODE_SMELL | 36 | 24 | Низкий | Redundant casts should not be used |
| 103 | java:S6353 | MINOR | CODE_SMELL | 35 | 11 | Низкий | Regular expression quantifiers and character classes should be used concisely |
| 104 | java:S1130 | MINOR | CODE_SMELL | 32 | 28 | Низкий | Exceptions in "throws" clauses should not be superfluous |
| 105 | java:S6201 | MINOR | CODE_SMELL | 32 | 14 | Низкий | Pattern Matching for "instanceof" operator should be used instead of simple "instanceof" + cast |
| 106 | java:S3400 | MINOR | CODE_SMELL | 26 | 5 | Низкий | Methods should not return constants |
| 107 | java:S1450 | MINOR | CODE_SMELL | 25 | 8 | Средний | Private fields only used as local variables in methods should become local variables |
| 108 | java:S2184 | MINOR | BUG | 12 | 8 | Низкий | Math operands should be cast before assignment |
| 109 | java:S2065 | MINOR | CODE_SMELL | 12 | 1 | Низкий | Fields in non-serializable classes should not be "transient" |
| 110 | java:S5411 | MINOR | CODE_SMELL | 12 | 6 | Низкий | Avoid using boxed "Boolean" types directly in boolean expressions |
| 111 | java:S6878 | MINOR | CODE_SMELL | 12 | 2 | Низкий | Use record pattern instead of explicit field access |
| 112 | java:S1126 | MINOR | CODE_SMELL | 11 | 8 | Низкий | Return of boolean expressions should not be wrapped into an "if-then-else" statement |
| 113 | java:S3626 | MINOR | CODE_SMELL | 11 | 6 | Низкий | Jump statements should not be redundant |
| 114 | java:S100 | MINOR | CODE_SMELL | 10 | 4 | Низкий | Method names should comply with a naming convention |
| 115 | java:S117 | MINOR | CODE_SMELL | 10 | 6 | Низкий | Local variable and method parameter names should comply with a naming convention |
| 116 | java:S3599 | MINOR | BUG | 7 | 2 | Низкий | Double Brace Initialization should not be used |
| 117 | java:S1488 | MINOR | CODE_SMELL | 7 | 7 | Низкий | Local variables should not be declared and then immediately returned or thrown |
| 118 | java:S5842 | MINOR | BUG | 6 | 1 | Средний | Repeated patterns in regular expressions should not match the empty string |
| 119 | java:S2293 | MINOR | CODE_SMELL | 6 | 3 | Низкий | The diamond operator ("<>") should be used |
| 120 | java:S3012 | MINOR | CODE_SMELL | 6 | 3 | Низкий | Arrays and lists should not be copied using loops |
| 121 | java:S116 | MINOR | CODE_SMELL | 5 | 3 | Низкий | Field names should comply with a naming convention |
| 122 | java:S2386 | MINOR | CODE_SMELL | 5 | 5 | Низкий | Mutable fields should not be "public static" |
| 123 | java:S1075 | MINOR | CODE_SMELL | 4 | 4 | Низкий | URIs should not be hardcoded |
| 124 | java:S1157 | MINOR | CODE_SMELL | 4 | 3 | Низкий | Case insensitive string comparisons should be made without intermediate upper or lower casing |
| 125 | java:S1612 | MINOR | CODE_SMELL | 4 | 4 | Низкий | Lambdas should be replaced with method references |
| 126 | java:S2147 | MINOR | CODE_SMELL | 4 | 3 | Низкий | Catches should be combined |
| 127 | java:S2676 | MINOR | BUG | 3 | 2 | Низкий | "Math.abs" and negation should not be used on numbers that could be "MIN_VALUE" |
| 128 | java:S899 | MINOR | BUG | 3 | 3 | Низкий | Return values should not be ignored when they contain the operation status code |
| 129 | java:S101 | MINOR | CODE_SMELL | 3 | 3 | Низкий | Class names should comply with a naming convention |
| 130 | java:S1155 | MINOR | CODE_SMELL | 3 | 2 | Низкий | "Collection.isEmpty()" should be used to test for emptiness |
| 131 | java:S2272 | MINOR | BUG | 2 | 2 | Низкий | "Iterator.next()" methods should throw "NoSuchElementException" |
| 132 | java:S1125 | MINOR | CODE_SMELL | 2 | 1 | Низкий | Boolean literals should not be redundant |
| 133 | java:S1220 | MINOR | CODE_SMELL | 2 | 2 | Низкий | The default unnamed package should not be used |
| 134 | java:S1301 | MINOR | CODE_SMELL | 2 | 2 | Низкий | "switch" statements should have at least 3 "case" clauses |
| 135 | java:S1602 | MINOR | CODE_SMELL | 2 | 2 | Низкий | Lambdas containing only one statement should not nest this statement in a block |
| 136 | java:S1640 | MINOR | CODE_SMELL | 2 | 2 | Низкий | Maps with keys that are enum values should use the EnumMap implementation |
| 137 | java:S1643 | MINOR | CODE_SMELL | 2 | 1 | Низкий | Strings should not be concatenated using '+' in a loop |
| 138 | java:S1659 | MINOR | CODE_SMELL | 2 | 1 | Низкий | Multiple variables should not be declared on the same line |
| 139 | java:S2094 | MINOR | CODE_SMELL | 2 | 1 | Низкий | Classes should not be empty |
| 140 | java:S2160 | MINOR | CODE_SMELL | 2 | 2 | Низкий | Subclasses that add fields to classes that override "equals" should also override "equals" |
| 141 | java:S2737 | MINOR | CODE_SMELL | 2 | 2 | Низкий | "catch" clauses should do more than rethrow |
| 142 | java:S4276 | MINOR | CODE_SMELL | 2 | 2 | Низкий | Functional Interfaces should be as specialised as possible |
| 143 | java:S1153 | MINOR | CODE_SMELL | 1 | 1 | Низкий | "String.valueOf()" should not be appended to a "String" |
| 144 | java:S1165 | MINOR | CODE_SMELL | 1 | 1 | Низкий | Exception classes should have final fields |
| 145 | java:S1264 | MINOR | CODE_SMELL | 1 | 1 | Низкий | A "while" loop should be used instead of a "for" loop |
| 146 | java:S4034 | MINOR | CODE_SMELL | 1 | 1 | Низкий | "Stream" call chains should be simplified when possible |
| 147 | java:S4201 | MINOR | CODE_SMELL | 1 | 1 | Низкий | Null checks should not be used with "instanceof" |
| 148 | java:S6205 | MINOR | CODE_SMELL | 1 | 1 | Низкий | Switch arrow labels should not use redundant keywords |
| 149 | java:S6539 | INFO | CODE_SMELL | 35 | 10 | Высокий | Classes should not depend on an excessive number of classes (aka Monster Class) |
| 150 | java:S1133 | INFO | CODE_SMELL | 16 | 4 | Средний | Deprecated code should be removed |
| 151 | java:S6541 | INFO | CODE_SMELL | 14 | 11 | Высокий | Methods should not perform too many tasks (aka Brain method) |
| 152 | java:S1135 | INFO | CODE_SMELL | 11 | 8 | Низкий | Track uses of "TODO" tags |
| 153 | java:S6208 | INFO | CODE_SMELL | 11 | 5 | Низкий | Comma-separated labels should be used in Switch with colon case |
| 154 | java:S5786 | INFO | CODE_SMELL | 9 | 2 | Низкий | JUnit5 test classes and methods should have default package visibility |
| 155 | java:S6548 | INFO | CODE_SMELL | 6 | 6 | Средний | The Singleton design pattern should be used with care |

---

*Отчёт сгенерирован на основе данных sonar9.md (3,258 проблем, 155 правил).*
