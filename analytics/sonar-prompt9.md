# SonarQube Fix Prompts - DieselDB (sonar9)

**Дата создания:** 2026-12-22
**Проект:** dieseldb
**Источник данных:** analytics/sonar9.md, analytics/sonaranalytics9.md
**SonarQube:** 10.7.0.96327 (SonarScanner CLI 6.2.1.4610)
**Цель:** промпты на исправление **всех 3,258 проблем** из **155 правил** (100% покрытия), в порядке критичности, а внутри уровня — по убыванию количества проблем.

---

## Стратегия приоритезации

Промпты упорядочены строго по принципу:
1. **Severity:** BLOCKER → CRITICAL → MAJOR → MINOR → INFO.
2. **Количество проблем правила:** внутри уровня — от большего к меньшему.
3. **Крупные правила (>100 проблем) разбиты на части**, чтобы каждый промпт был выполним за одну итерацию: S3776 ×4, S1192 ×3, S106 ×3, S5869 ×2, S2925 ×2.
4. **BUG-правила** внутри уровня имеют приоритет при равном количестве проблем (reliability rating E).

| Фаза | Правил | Промптов | Проблем | % от 3258 |
|------|-------|----------|---------|-----------|
| Фаза 0 — BLOCKER | 4 | 4 | 11 | 0.3% |
| Фаза 1 — CRITICAL | 20 | 25 | 684 | 21.0% |
| Фаза 2 — MAJOR | 73 | 77 | 1,753 | 53.8% |
| Фаза 3 — MINOR | 51 | 51 | 708 | 21.7% |
| Фаза 4 — INFO | 7 | 7 | 102 | 3.1% |
| **Итого** | **155** | **164** | **3,258** | **100.0%** |

## Общие правила выполнения

1. **Один промпт = один commit** (или логическая группа правок одного правила); после каждого промпта — `make compile` и профильные тесты.
2. **Поведение сохраняется:** любой рефакторинг (S3776, S1192, S6206, S107, S135, S3358, S1450) не должен менять семантику SQL/транзакций/хранения; при сомнении — сначала тест, потом рефакторинг.
3. **Гейты:** быстрый гейт — `make compile` + `make test-incr`; для изменений логики запросов/планировщика/индексов — `make test`; для storage/WAL/MVCC — профильные тесты (`make test-core`, `make test-one T=Class#method`).
4. **После партии промптов** (фазы или каждые 5–10 промптов) — пересканировать SonarQube и проверить, что счётчик правила упал до 0 (или уменьшился на ожидаемое число). Команда пересканирования (JAVA_HOME=JDK21):
   ```powershell
   $env:JAVA_HOME = "C:\Program Files\Axiom\AxiomJDK-21"
   & "C:\tools\sonar-scanner\bin\sonar-scanner.bat" -Dsonar.projectKey=diesel -Dsonar.sources=diesel -Dsonar.tests=src/test/java `
     -Dsonar.java.binaries=target/classes -Dsonar.java.test.binaries=target/test-classes -Dsonar.java.source=21 `
     -Dsonar.host.url=http://localhost:9000 -Dsonar.login=<TOKEN>
   ```
   Проверка конкретного правила: `GET http://localhost:9000/api/issues/search?componentKeys=diesel&resolved=false&rules=java:S3776&ps=1` (`total` должен стать 0).
5. **Не подавлять правила `@SuppressWarnings` без причины:** только для намеренных исключений (reflection, CLI stdout, benchmark sleep) с комментарием.
6. **Порядок внутри правила:** сначала main-код, затем тесты; начинать с самых «горячих» файлов (QueryParser, Database, SelectQuery, Table).
7. **Если правка раскрывает новые проблемы** (например, extract method добавляет параметры → S1172/S107): фиксировать их в рамках того же коммита и добавлять в отчёт следующей итерации.

---

## 📋 Сводная таблица промптов

| # | Промпт | Правило | Severity | Type | Проблем | Фаза | Effort | Покрытие | Накопительно |
|---|--------|---------|----------|------|---------|------|--------|----------|--------------|
| 1 | java:S2095 | Resources should be closed | BLOCKER | BUG | 5 | 0 | Средний | 0.2% | 5 (0.2%) |
| 2 | java:S1845 | Methods and field names should not be the same or differ only by capitalization | BLOCKER | CODE_SMELL | 3 | 0 | Низкий | 0.1% | 8 (0.2%) |
| 3 | java:S3516 | Methods returns should not be invariant | BLOCKER | CODE_SMELL | 2 | 0 | Средний | 0.1% | 10 (0.3%) |
| 4 | java:S2189 | Loops should not be infinite | BLOCKER | BUG | 1 | 0 | Средний | 0.0% | 11 (0.3%) |
| 5 | java:S3776 (часть 1/4) | Cognitive Complexity of methods should not be too high | CRITICAL | CODE_SMELL | 83 | 1 | Высокий | 2.5% | 94 (2.9%) |
| 6 | java:S3776 (часть 2/4) | Cognitive Complexity of methods should not be too high | CRITICAL | CODE_SMELL | 83 | 1 | Высокий | 2.5% | 177 (5.4%) |
| 7 | java:S3776 (часть 3/4) | Cognitive Complexity of methods should not be too high | CRITICAL | CODE_SMELL | 83 | 1 | Высокий | 2.5% | 260 (8.0%) |
| 8 | java:S3776 (часть 4/4) | Cognitive Complexity of methods should not be too high | CRITICAL | CODE_SMELL | 83 | 1 | Высокий | 2.5% | 343 (10.5%) |
| 9 | java:S1192 (часть 1/3) | String literals should not be duplicated | CRITICAL | CODE_SMELL | 91 | 1 | Средний | 2.8% | 434 (13.3%) |
| 10 | java:S1192 (часть 2/3) | String literals should not be duplicated | CRITICAL | CODE_SMELL | 90 | 1 | Средний | 2.8% | 524 (16.1%) |
| 11 | java:S1192 (часть 3/3) | String literals should not be duplicated | CRITICAL | CODE_SMELL | 90 | 1 | Средний | 2.8% | 614 (18.8%) |
| 12 | java:S1948 | Fields in a "Serializable" class should either be transient or serializable | CRITICAL | CODE_SMELL | 30 | 1 | Средний | 0.9% | 644 (19.8%) |
| 13 | java:S1452 | Generic wildcard types should not be used in return types | CRITICAL | CODE_SMELL | 10 | 1 | Низкий | 0.3% | 654 (20.1%) |
| 14 | java:S2479 | Whitespace and control characters in literals should be explicit | CRITICAL | CODE_SMELL | 8 | 1 | Низкий | 0.2% | 662 (20.3%) |
| 15 | java:S1186 | Methods should not be empty | CRITICAL | CODE_SMELL | 7 | 1 | Низкий | 0.2% | 669 (20.5%) |
| 16 | java:S5826 | Methods setUp() and tearDown() should be correctly annotated starting with JUnit4 | CRITICAL | CODE_SMELL | 5 | 1 | Низкий | 0.2% | 674 (20.7%) |
| 17 | java:S4275 | Getters and setters should access the expected fields | CRITICAL | BUG | 4 | 1 | Низкий | 0.1% | 678 (20.8%) |
| 18 | java:S2093 | Try-with-resources should be used | CRITICAL | CODE_SMELL | 4 | 1 | Низкий | 0.1% | 682 (20.9%) |
| 19 | java:S3518 | Zero should not be a possible denominator | CRITICAL | BUG | 3 | 1 | Низкий | 0.1% | 685 (21.0%) |
| 20 | java:S1143 | Jump statements should not occur in "finally" blocks | CRITICAL | BUG | 1 | 1 | Средний | 0.0% | 686 (21.1%) |
| 21 | java:S1175 | The signature of "finalize()" should match that of "Object.finalize()" | CRITICAL | BUG | 1 | 1 | Низкий | 0.0% | 687 (21.1%) |
| 22 | java:S5994 | Regex patterns following a possessive quantifier should not always fail | CRITICAL | BUG | 1 | 1 | Средний | 0.0% | 688 (21.1%) |
| 23 | java:S1163 | Exceptions should not be thrown in finally blocks | CRITICAL | CODE_SMELL | 1 | 1 | Средний | 0.0% | 689 (21.1%) |
| 24 | java:S131 | "switch" statements should have "default" clauses | CRITICAL | CODE_SMELL | 1 | 1 | Низкий | 0.0% | 690 (21.2%) |
| 25 | java:S1598 | Package declaration should match source file directory | CRITICAL | CODE_SMELL | 1 | 1 | Низкий | 0.0% | 691 (21.2%) |
| 26 | java:S2447 | "null" should not be returned from a "Boolean" method | CRITICAL | CODE_SMELL | 1 | 1 | Низкий | 0.0% | 692 (21.2%) |
| 27 | java:S2692 | "indexOf" checks should not be for positive numbers | CRITICAL | CODE_SMELL | 1 | 1 | Низкий | 0.0% | 693 (21.3%) |
| 28 | java:S5361 | "String#replace" should be preferred to "String#replaceAll" | CRITICAL | CODE_SMELL | 1 | 1 | Низкий | 0.0% | 694 (21.3%) |
| 29 | python:S1192 | String literals should not be duplicated | CRITICAL | CODE_SMELL | 1 | 1 | Низкий | 0.0% | 695 (21.3%) |
| 30 | java:S106 (часть 1/3) | Standard outputs should not be used directly to log anything | MAJOR | CODE_SMELL | 86 | 2 | Низкий | 2.6% | 781 (24.0%) |
| 31 | java:S106 (часть 2/3) | Standard outputs should not be used directly to log anything | MAJOR | CODE_SMELL | 85 | 2 | Низкий | 2.6% | 866 (26.6%) |
| 32 | java:S106 (часть 3/3) | Standard outputs should not be used directly to log anything | MAJOR | CODE_SMELL | 85 | 2 | Низкий | 2.6% | 951 (29.2%) |
| 33 | java:S5869 (часть 1/2) | Character classes in regular expressions should not contain the same character twice | MAJOR | CODE_SMELL | 89 | 2 | Низкий | 2.7% | 1,040 (31.9%) |
| 34 | java:S5869 (часть 2/2) | Character classes in regular expressions should not contain the same character twice | MAJOR | CODE_SMELL | 89 | 2 | Низкий | 2.7% | 1,129 (34.7%) |
| 35 | java:S2925 (часть 1/2) | "Thread.sleep" should not be used in tests | MAJOR | CODE_SMELL | 60 | 2 | Средний | 1.8% | 1,189 (36.5%) |
| 36 | java:S2925 (часть 2/2) | "Thread.sleep" should not be used in tests | MAJOR | CODE_SMELL | 59 | 2 | Средний | 1.8% | 1,248 (38.3%) |
| 37 | java:S6206 | Records should be used instead of ordinary classes when representing immutable data structure | MAJOR | CODE_SMELL | 95 | 2 | Средний | 2.9% | 1,343 (41.2%) |
| 38 | java:S1068 | Unused "private" fields should be removed | MAJOR | CODE_SMELL | 91 | 2 | Низкий | 2.8% | 1,434 (44.0%) |
| 39 | java:S1168 | Empty arrays and collections should be returned instead of null | MAJOR | CODE_SMELL | 77 | 2 | Низкий | 2.4% | 1,511 (46.4%) |
| 40 | java:S127 | "for" loop stop conditions should be invariant | MAJOR | CODE_SMELL | 74 | 2 | Низкий | 2.3% | 1,585 (48.6%) |
| 41 | java:S1854 | Unused assignments should be removed | MAJOR | CODE_SMELL | 72 | 2 | Низкий | 2.2% | 1,657 (50.9%) |
| 42 | java:S1172 | Unused method parameters should be removed | MAJOR | CODE_SMELL | 70 | 2 | Низкий | 2.1% | 1,727 (53.0%) |
| 43 | java:S6213 | Restricted Identifiers should not be used as Identifiers | MAJOR | CODE_SMELL | 69 | 2 | Низкий | 2.1% | 1,796 (55.1%) |
| 44 | java:S107 | Methods should not have too many parameters | MAJOR | CODE_SMELL | 51 | 2 | Средний | 1.6% | 1,847 (56.7%) |
| 45 | java:S1141 | Try-catch blocks should not be nested | MAJOR | CODE_SMELL | 38 | 2 | Низкий | 1.2% | 1,885 (57.9%) |
| 46 | java:S3358 | Ternary operators should not be nested | MAJOR | CODE_SMELL | 38 | 2 | Низкий | 1.2% | 1,923 (59.0%) |
| 47 | java:S5843 | Regular expressions should not be too complicated | MAJOR | CODE_SMELL | 37 | 2 | Средний | 1.1% | 1,960 (60.2%) |
| 48 | java:S1117 | Local variables should not shadow class fields | MAJOR | CODE_SMELL | 35 | 2 | Низкий | 1.1% | 1,995 (61.2%) |
| 49 | java:S112 | Generic exceptions should never be thrown | MAJOR | CODE_SMELL | 32 | 2 | Низкий | 1.0% | 2,027 (62.2%) |
| 50 | java:S2259 | Null pointers should not be dereferenced | MAJOR | BUG | 31 | 2 | Низкий | 1.0% | 2,058 (63.2%) |
| 51 | java:S1144 | Unused "private" methods should be removed | MAJOR | CODE_SMELL | 26 | 2 | Низкий | 0.8% | 2,084 (64.0%) |
| 52 | java:S125 | Sections of code should not be commented out | MAJOR | CODE_SMELL | 26 | 2 | Низкий | 0.8% | 2,110 (64.8%) |
| 53 | java:S6397 | Character classes in regular expressions should not contain only one character | MAJOR | CODE_SMELL | 24 | 2 | Низкий | 0.7% | 2,134 (65.5%) |
| 54 | java:S5998 | Regular expressions should not overflow the stack | MAJOR | BUG | 21 | 2 | Средний | 0.6% | 2,155 (66.1%) |
| 55 | java:S6885 | Use built-in "Math.clamp" methods | MAJOR | CODE_SMELL | 20 | 2 | Низкий | 0.6% | 2,175 (66.8%) |
| 56 | java:S6126 | String multiline concatenation should be replaced with Text Blocks | MAJOR | CODE_SMELL | 19 | 2 | Низкий | 0.6% | 2,194 (67.3%) |
| 57 | java:S6880 | Use switch instead of if-else chain to compare a variable against multiple cases | MAJOR | CODE_SMELL | 18 | 2 | Низкий | 0.6% | 2,212 (67.9%) |
| 58 | java:S108 | Nested blocks of code should not be left empty | MAJOR | CODE_SMELL | 17 | 2 | Низкий | 0.5% | 2,229 (68.4%) |
| 59 | java:S6355 | Deprecated annotations should include explanations | MAJOR | CODE_SMELL | 16 | 2 | Низкий | 0.5% | 2,245 (68.9%) |
| 60 | java:S6204 | "Stream.toList()" method should be used instead of "collectors" when unmodifiable list needed | MAJOR | CODE_SMELL | 15 | 2 | Низкий | 0.5% | 2,260 (69.4%) |
| 61 | java:S1118 | Utility classes should not have public constructors | MAJOR | CODE_SMELL | 14 | 2 | Низкий | 0.4% | 2,274 (69.8%) |
| 62 | java:S5164 | "ThreadLocal" variables should be cleaned up when no longer used | MAJOR | BUG | 12 | 2 | Низкий | 0.4% | 2,286 (70.2%) |
| 63 | java:S6485 | Hash-based collections with known capacity should be initialized with the proper related static method | MAJOR | CODE_SMELL | 12 | 2 | Низкий | 0.4% | 2,298 (70.5%) |
| 64 | java:S6218 | Equals method should be overridden in records containing array fields | MAJOR | BUG | 11 | 2 | Низкий | 0.3% | 2,309 (70.9%) |
| 65 | java:S6395 | Non-capturing groups without quantifier should not be used | MAJOR | CODE_SMELL | 10 | 2 | Низкий | 0.3% | 2,319 (71.2%) |
| 66 | java:S2142 | "InterruptedException" and "ThreadDeath" should not be ignored | MAJOR | BUG | 9 | 2 | Низкий | 0.3% | 2,328 (71.5%) |
| 67 | java:S5860 | Names of regular expressions named groups should be used | MAJOR | CODE_SMELL | 9 | 2 | Низкий | 0.3% | 2,337 (71.7%) |
| 68 | java:S1181 | Throwable and Error should not be caught | MAJOR | CODE_SMELL | 8 | 2 | Низкий | 0.2% | 2,345 (72.0%) |
| 69 | java:S3011 | Reflection should not be used to increase accessibility of classes, methods, or fields | MAJOR | CODE_SMELL | 8 | 2 | Средний | 0.2% | 2,353 (72.2%) |
| 70 | java:S1066 | Mergeable "if" statements should be combined | MAJOR | CODE_SMELL | 7 | 2 | Низкий | 0.2% | 2,360 (72.4%) |
| 71 | java:S1171 | Only static class initializers should be used | MAJOR | CODE_SMELL | 7 | 2 | Низкий | 0.2% | 2,367 (72.7%) |
| 72 | java:S2864 | "entrySet()" should be iterated when both the key and value are needed | MAJOR | CODE_SMELL | 7 | 2 | Низкий | 0.2% | 2,374 (72.9%) |
| 73 | java:S3740 | Raw types should not be used | MAJOR | CODE_SMELL | 6 | 2 | Низкий | 0.2% | 2,380 (73.1%) |
| 74 | java:S6916 | Use when instead of a single if inside a pattern match body | MAJOR | CODE_SMELL | 6 | 2 | Низкий | 0.2% | 2,386 (73.2%) |
| 75 | java:S2589 | Boolean expressions should not be gratuitous | MAJOR | CODE_SMELL | 5 | 2 | Низкий | 0.2% | 2,391 (73.4%) |
| 76 | java:S2583 | Conditionally executed code should be reachable | MAJOR | BUG | 4 | 2 | Низкий | 0.1% | 2,395 (73.5%) |
| 77 | java:S1871 | Two branches in a conditional structure should not have exactly the same implementation | MAJOR | CODE_SMELL | 4 | 2 | Низкий | 0.1% | 2,399 (73.6%) |
| 78 | java:S2234 | Parameters should be passed in the correct order | MAJOR | CODE_SMELL | 4 | 2 | Низкий | 0.1% | 2,403 (73.8%) |
| 79 | java:S4042 | "java.nio.Files#delete" should be preferred | MAJOR | CODE_SMELL | 4 | 2 | Низкий | 0.1% | 2,407 (73.9%) |
| 80 | java:S4144 | Methods should not have identical implementations | MAJOR | CODE_SMELL | 4 | 2 | Низкий | 0.1% | 2,411 (74.0%) |
| 81 | java:S1161 | "@Override" should be used on overriding and implementing methods | MAJOR | CODE_SMELL | 3 | 2 | Низкий | 0.1% | 2,414 (74.1%) |
| 82 | java:S3824 | "Map.get" and value test should be replaced with single method call | MAJOR | CODE_SMELL | 3 | 2 | Низкий | 0.1% | 2,417 (74.2%) |
| 83 | java:S1751 | Loops with at most one iteration should be refactored | MAJOR | BUG | 2 | 2 | Низкий | 0.1% | 2,419 (74.2%) |
| 84 | java:S2111 | "BigDecimal(double)" should not be used | MAJOR | BUG | 2 | 2 | Низкий | 0.1% | 2,421 (74.3%) |
| 85 | java:S2886 | Getters and setters should be synchronized in pairs | MAJOR | BUG | 2 | 2 | Низкий | 0.1% | 2,423 (74.4%) |
| 86 | java:S3078 | "volatile" variables should not be used with compound operators | MAJOR | BUG | 2 | 2 | Средний | 0.1% | 2,425 (74.4%) |
| 87 | java:S5850 | Alternatives in regular expressions should be grouped when used with anchors | MAJOR | BUG | 2 | 2 | Низкий | 0.1% | 2,427 (74.5%) |
| 88 | java:S3457 | Format strings should be used correctly | MAJOR | CODE_SMELL | 2 | 2 | Низкий | 0.1% | 2,429 (74.6%) |
| 89 | java:S6019 | Reluctant quantifiers in regular expressions should be followed by an expression that can't match the empty string | MAJOR | CODE_SMELL | 2 | 2 | Низкий | 0.1% | 2,431 (74.6%) |
| 90 | java:S1764 | Identical expressions should not be used on both sides of a binary operator | MAJOR | BUG | 1 | 2 | Низкий | 0.0% | 2,432 (74.6%) |
| 91 | java:S1872 | Classes should not be compared by name | MAJOR | BUG | 1 | 2 | Низкий | 0.0% | 2,433 (74.7%) |
| 92 | java:S2118 | "writeObject" argument must implement "Serializable" | MAJOR | BUG | 1 | 2 | Средний | 0.0% | 2,434 (74.7%) |
| 93 | java:S2154 | Dissimilar primitive wrappers should not be used with the ternary operator without explicit casting | MAJOR | BUG | 1 | 2 | Низкий | 0.0% | 2,435 (74.7%) |
| 94 | java:S2445 | Blocks should be synchronized on "private final" fields | MAJOR | BUG | 1 | 2 | Низкий | 0.0% | 2,436 (74.8%) |
| 95 | java:S2677 | "read" and "readLine" return values should be used | MAJOR | BUG | 1 | 2 | Низкий | 0.0% | 2,437 (74.8%) |
| 96 | java:S3923 | All branches in a conditional structure should not have exactly the same implementation | MAJOR | BUG | 1 | 2 | Низкий | 0.0% | 2,438 (74.8%) |
| 97 | java:S4348 | "iterator" should not return "this" | MAJOR | BUG | 1 | 2 | Средний | 0.0% | 2,439 (74.9%) |
| 98 | java:S5855 | Regex alternatives should not be redundant | MAJOR | BUG | 1 | 2 | Низкий | 0.0% | 2,440 (74.9%) |
| 99 | java:S110 | Inheritance tree of classes should not be too deep | MAJOR | CODE_SMELL | 1 | 2 | Средний | 0.0% | 2,441 (74.9%) |
| 100 | java:S1149 | Synchronized classes "Vector", "Hashtable", "Stack" and "StringBuffer" should not be used | MAJOR | CODE_SMELL | 1 | 2 | Низкий | 0.0% | 2,442 (75.0%) |
| 101 | java:S1191 | Classes from "sun.*" packages should not be used | MAJOR | CODE_SMELL | 1 | 2 | Средний | 0.0% | 2,443 (75.0%) |
| 102 | java:S1479 | "switch" statements should not have too many "case" clauses | MAJOR | CODE_SMELL | 1 | 2 | Средний | 0.0% | 2,444 (75.0%) |
| 103 | java:S3985 | Unused "private" classes should be removed | MAJOR | CODE_SMELL | 1 | 2 | Низкий | 0.0% | 2,445 (75.0%) |
| 104 | java:S4165 | Assignments should not be redundant | MAJOR | CODE_SMELL | 1 | 2 | Низкий | 0.0% | 2,446 (75.1%) |
| 105 | java:S6035 | Single-character alternations in regular expressions should be replaced with character classes | MAJOR | CODE_SMELL | 1 | 2 | Низкий | 0.0% | 2,447 (75.1%) |
| 106 | java:S6207 | Redundant constructors/methods should be avoided in records | MAJOR | CODE_SMELL | 1 | 2 | Низкий | 0.0% | 2,448 (75.1%) |
| 107 | java:S135 | Loops should not contain more than a single "break" or "continue" statement | MINOR | CODE_SMELL | 102 | 3 | Средний | 3.1% | 2,550 (78.3%) |
| 108 | java:S1481 | Unused local variables should be removed | MINOR | CODE_SMELL | 79 | 3 | Низкий | 2.4% | 2,629 (80.7%) |
| 109 | java:S3077 | Non-primitive fields should not be "volatile" | MINOR | BUG | 78 | 3 | Средний | 2.4% | 2,707 (83.1%) |
| 110 | java:S1128 | Unnecessary imports should be removed | MINOR | CODE_SMELL | 73 | 3 | Низкий | 2.2% | 2,780 (85.3%) |
| 111 | java:S1905 | Redundant casts should not be used | MINOR | CODE_SMELL | 36 | 3 | Низкий | 1.1% | 2,816 (86.4%) |
| 112 | java:S6353 | Regular expression quantifiers and character classes should be used concisely | MINOR | CODE_SMELL | 35 | 3 | Низкий | 1.1% | 2,851 (87.5%) |
| 113 | java:S1130 | Exceptions in "throws" clauses should not be superfluous | MINOR | CODE_SMELL | 32 | 3 | Низкий | 1.0% | 2,883 (88.5%) |
| 114 | java:S6201 | Pattern Matching for "instanceof" operator should be used instead of simple "instanceof" + cast | MINOR | CODE_SMELL | 32 | 3 | Низкий | 1.0% | 2,915 (89.5%) |
| 115 | java:S3400 | Methods should not return constants | MINOR | CODE_SMELL | 26 | 3 | Низкий | 0.8% | 2,941 (90.3%) |
| 116 | java:S1450 | Private fields only used as local variables in methods should become local variables | MINOR | CODE_SMELL | 25 | 3 | Средний | 0.8% | 2,966 (91.0%) |
| 117 | java:S2184 | Math operands should be cast before assignment | MINOR | BUG | 12 | 3 | Низкий | 0.4% | 2,978 (91.4%) |
| 118 | java:S2065 | Fields in non-serializable classes should not be "transient" | MINOR | CODE_SMELL | 12 | 3 | Низкий | 0.4% | 2,990 (91.8%) |
| 119 | java:S5411 | Avoid using boxed "Boolean" types directly in boolean expressions | MINOR | CODE_SMELL | 12 | 3 | Низкий | 0.4% | 3,002 (92.1%) |
| 120 | java:S6878 | Use record pattern instead of explicit field access | MINOR | CODE_SMELL | 12 | 3 | Низкий | 0.4% | 3,014 (92.5%) |
| 121 | java:S1126 | Return of boolean expressions should not be wrapped into an "if-then-else" statement | MINOR | CODE_SMELL | 11 | 3 | Низкий | 0.3% | 3,025 (92.8%) |
| 122 | java:S3626 | Jump statements should not be redundant | MINOR | CODE_SMELL | 11 | 3 | Низкий | 0.3% | 3,036 (93.2%) |
| 123 | java:S100 | Method names should comply with a naming convention | MINOR | CODE_SMELL | 10 | 3 | Низкий | 0.3% | 3,046 (93.5%) |
| 124 | java:S117 | Local variable and method parameter names should comply with a naming convention | MINOR | CODE_SMELL | 10 | 3 | Низкий | 0.3% | 3,056 (93.8%) |
| 125 | java:S3599 | Double Brace Initialization should not be used | MINOR | BUG | 7 | 3 | Низкий | 0.2% | 3,063 (94.0%) |
| 126 | java:S1488 | Local variables should not be declared and then immediately returned or thrown | MINOR | CODE_SMELL | 7 | 3 | Низкий | 0.2% | 3,070 (94.2%) |
| 127 | java:S5842 | Repeated patterns in regular expressions should not match the empty string | MINOR | BUG | 6 | 3 | Средний | 0.2% | 3,076 (94.4%) |
| 128 | java:S2293 | The diamond operator ("<>") should be used | MINOR | CODE_SMELL | 6 | 3 | Низкий | 0.2% | 3,082 (94.6%) |
| 129 | java:S3012 | Arrays and lists should not be copied using loops | MINOR | CODE_SMELL | 6 | 3 | Низкий | 0.2% | 3,088 (94.8%) |
| 130 | java:S116 | Field names should comply with a naming convention | MINOR | CODE_SMELL | 5 | 3 | Низкий | 0.2% | 3,093 (94.9%) |
| 131 | java:S2386 | Mutable fields should not be "public static" | MINOR | CODE_SMELL | 5 | 3 | Низкий | 0.2% | 3,098 (95.1%) |
| 132 | java:S1075 | URIs should not be hardcoded | MINOR | CODE_SMELL | 4 | 3 | Низкий | 0.1% | 3,102 (95.2%) |
| 133 | java:S1157 | Case insensitive string comparisons should be made without intermediate upper or lower casing | MINOR | CODE_SMELL | 4 | 3 | Низкий | 0.1% | 3,106 (95.3%) |
| 134 | java:S1612 | Lambdas should be replaced with method references | MINOR | CODE_SMELL | 4 | 3 | Низкий | 0.1% | 3,110 (95.5%) |
| 135 | java:S2147 | Catches should be combined | MINOR | CODE_SMELL | 4 | 3 | Низкий | 0.1% | 3,114 (95.6%) |
| 136 | java:S2676 | "Math.abs" and negation should not be used on numbers that could be "MIN_VALUE" | MINOR | BUG | 3 | 3 | Низкий | 0.1% | 3,117 (95.7%) |
| 137 | java:S899 | Return values should not be ignored when they contain the operation status code | MINOR | BUG | 3 | 3 | Низкий | 0.1% | 3,120 (95.8%) |
| 138 | java:S101 | Class names should comply with a naming convention | MINOR | CODE_SMELL | 3 | 3 | Низкий | 0.1% | 3,123 (95.9%) |
| 139 | java:S1155 | "Collection.isEmpty()" should be used to test for emptiness | MINOR | CODE_SMELL | 3 | 3 | Низкий | 0.1% | 3,126 (95.9%) |
| 140 | java:S2272 | "Iterator.next()" methods should throw "NoSuchElementException" | MINOR | BUG | 2 | 3 | Низкий | 0.1% | 3,128 (96.0%) |
| 141 | java:S1125 | Boolean literals should not be redundant | MINOR | CODE_SMELL | 2 | 3 | Низкий | 0.1% | 3,130 (96.1%) |
| 142 | java:S1220 | The default unnamed package should not be used | MINOR | CODE_SMELL | 2 | 3 | Низкий | 0.1% | 3,132 (96.1%) |
| 143 | java:S1301 | "switch" statements should have at least 3 "case" clauses | MINOR | CODE_SMELL | 2 | 3 | Низкий | 0.1% | 3,134 (96.2%) |
| 144 | java:S1602 | Lambdas containing only one statement should not nest this statement in a block | MINOR | CODE_SMELL | 2 | 3 | Низкий | 0.1% | 3,136 (96.3%) |
| 145 | java:S1640 | Maps with keys that are enum values should use the EnumMap implementation | MINOR | CODE_SMELL | 2 | 3 | Низкий | 0.1% | 3,138 (96.3%) |
| 146 | java:S1643 | Strings should not be concatenated using '+' in a loop | MINOR | CODE_SMELL | 2 | 3 | Низкий | 0.1% | 3,140 (96.4%) |
| 147 | java:S1659 | Multiple variables should not be declared on the same line | MINOR | CODE_SMELL | 2 | 3 | Низкий | 0.1% | 3,142 (96.4%) |
| 148 | java:S2094 | Classes should not be empty | MINOR | CODE_SMELL | 2 | 3 | Низкий | 0.1% | 3,144 (96.5%) |
| 149 | java:S2160 | Subclasses that add fields to classes that override "equals" should also override "equals" | MINOR | CODE_SMELL | 2 | 3 | Низкий | 0.1% | 3,146 (96.6%) |
| 150 | java:S2737 | "catch" clauses should do more than rethrow | MINOR | CODE_SMELL | 2 | 3 | Низкий | 0.1% | 3,148 (96.6%) |
| 151 | java:S4276 | Functional Interfaces should be as specialised as possible | MINOR | CODE_SMELL | 2 | 3 | Низкий | 0.1% | 3,150 (96.7%) |
| 152 | java:S1153 | "String.valueOf()" should not be appended to a "String" | MINOR | CODE_SMELL | 1 | 3 | Низкий | 0.0% | 3,151 (96.7%) |
| 153 | java:S1165 | Exception classes should have final fields | MINOR | CODE_SMELL | 1 | 3 | Низкий | 0.0% | 3,152 (96.7%) |
| 154 | java:S1264 | A "while" loop should be used instead of a "for" loop | MINOR | CODE_SMELL | 1 | 3 | Низкий | 0.0% | 3,153 (96.8%) |
| 155 | java:S4034 | "Stream" call chains should be simplified when possible | MINOR | CODE_SMELL | 1 | 3 | Низкий | 0.0% | 3,154 (96.8%) |
| 156 | java:S4201 | Null checks should not be used with "instanceof" | MINOR | CODE_SMELL | 1 | 3 | Низкий | 0.0% | 3,155 (96.8%) |
| 157 | java:S6205 | Switch arrow labels should not use redundant keywords | MINOR | CODE_SMELL | 1 | 3 | Низкий | 0.0% | 3,156 (96.9%) |
| 158 | java:S6539 | Classes should not depend on an excessive number of classes (aka Monster Class) | INFO | CODE_SMELL | 35 | 4 | Высокий | 1.1% | 3,191 (97.9%) |
| 159 | java:S1133 | Deprecated code should be removed | INFO | CODE_SMELL | 16 | 4 | Средний | 0.5% | 3,207 (98.4%) |
| 160 | java:S6541 | Methods should not perform too many tasks (aka Brain method) | INFO | CODE_SMELL | 14 | 4 | Высокий | 0.4% | 3,221 (98.9%) |
| 161 | java:S1135 | Track uses of "TODO" tags | INFO | CODE_SMELL | 11 | 4 | Низкий | 0.3% | 3,232 (99.2%) |
| 162 | java:S6208 | Comma-separated labels should be used in Switch with colon case | INFO | CODE_SMELL | 11 | 4 | Низкий | 0.3% | 3,243 (99.5%) |
| 163 | java:S5786 | JUnit5 test classes and methods should have default package visibility | INFO | CODE_SMELL | 9 | 4 | Низкий | 0.3% | 3,252 (99.8%) |
| 164 | java:S6548 | The Singleton design pattern should be used with care | INFO | CODE_SMELL | 6 | 4 | Средний | 0.2% | 3,258 (100.0%) |

---

# Промпты

## 🛑 BLOCKER — Фаза 0 (11 проблем, 4 промптов)

### Промпт 1. java:S2095 — Resources should be closed

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **BLOCKER** / BUG |
| Проблем в промпте | **5** |
| Фаза | 0 — BLOCKER |
| Файлов затронуто | 5 |
| Оценка усилий | Средний |
| Покрытие | 5 = 0.2% от 3,258; накопительно после промпта: 5 (0.2%) |
| Строка покрытия | 0 → 5 из 3,258 |

**Что не так:** Ресурс (поток, файл, WAL-сегмент, соединение) открыт, но не закрыт на всех ветках выполнения.

**Как исправлять:**
1. Обернуть ресурс в try-with-resources (несколько ресурсов — через `;` в заголовке try).
2. Если ресурс живёт дольше метода — закрывать в `finally` или через `close()` владельца; для `AutoCloseable`-обёрток проверить все пути выхода, включая исключения.
3. Не глотать ошибку закрытия: логировать или добавлять в suppressed.

**Локации (5):**
- `diesel/backup/PhysicalRestore.java`:204
- `diesel/ReplicationCoordinator.java`:77
- `diesel/security/tde/RotationJournal.java`:62
- `diesel/SelectQuery.java`:1618
- `diesel/wal/WALSegment.java`:107

**Примеры сообщений Sonar:**
- `Use try-with-resources or close this "ReplicationCoordinator" in a "finally" clause.` (1×)
- `Use try-with-resources or close this "RotationJournal" in a "finally" clause.` (1×)
- `Use try-with-resources or close this "Stream" in a "finally" clause.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (5 проблем) пересканировать SonarQube и убедиться, что `rules=java:S2095` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 5.

---

### Промпт 2. java:S1845 — Methods and field names should not be the same or differ only by capitalization

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **BLOCKER** / CODE_SMELL |
| Проблем в промпте | **3** |
| Фаза | 0 — BLOCKER |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 3 = 0.1% от 3,258; накопительно после промпта: 8 (0.2%) |
| Строка покрытия | 5 → 8 из 3,258 |

**Что не так:** Имя метода совпадает с именем поля (или отличается только регистром), что путает читателя.

**Как исправлять:**
1. Переименовать метод в глагольную форму: `getMagic()`, `computeMagic()`, `isMagicSet()`.
2. Либо переименовать поле, если метод — устоявшийся публичный API. Обновить все вызовы через IDE Rename.

**Локации (3):**
- `diesel/executor/vectorized/VectorizedAggregate.java`:102
- `diesel/observability/PlanNode.java`:25
- `diesel/storage/page/PageHeader.java`:58

**Примеры сообщений Sonar:**
- `Rename field "cardinality" to prevent any misunderstanding/clash with field "CARDINALITY".` (1×)
- `Rename field "count" to prevent any misunderstanding/clash with field "COUNT".` (1×)
- `Rename field "magic" to prevent any misunderstanding/clash with field "MAGIC".` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (3 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1845` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 3.

---

### Промпт 3. java:S3516 — Methods returns should not be invariant

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **BLOCKER** / CODE_SMELL |
| Проблем в промпте | **2** |
| Фаза | 0 — BLOCKER |
| Файлов затронуто | 2 |
| Оценка усилий | Средний |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 10 (0.3%) |
| Строка покрытия | 8 → 10 из 3,258 |

**Что не так:** Метод возвращает одно и то же значение на всех путях — ветвления не влияют на результат.

**Как исправлять:**
1. Удалить мёртвые ветки; если метод всегда возвращает константу — сделать `void` или заменить вызовы константой.
2. Если ветвление должно было возвращать разные значения — найти логическую ошибку и восстановить намерение.

**Локации (2):**
- `diesel/checksum/ChecksummedPage.java`:134
- `diesel/recovery/FuzzyCheckpoint.java`:115

**Примеры сообщений Sonar:**
- `Refactor this method to not always return the same value.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S3516` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 4. java:S2189 — Loops should not be infinite

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **BLOCKER** / BUG |
| Проблем в промпте | **1** |
| Фаза | 0 — BLOCKER |
| Файлов затронуто | 1 |
| Оценка усилий | Средний |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 11 (0.3%) |
| Строка покрытия | 10 → 11 из 3,258 |

**Что не так:** Цикл не имеет достижимого условия выхода и может повесить поток.

**Как исправлять:**
1. Добавить условие в `while`/`for` или `break` по условию.
2. Для намеренных серверных циклов — проверять `Thread.currentThread().isInterrupted()` / флаг остановки и документировать комментарием.
3. Добавить таймаут/лимит итераций в тестах.

**Локации (1):**
- `diesel/net/libpq/LibpqMessageDecoder.java`:42

**Примеры сообщений Sonar:**
- `Add an end condition to this loop.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S2189` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

## 🔥 CRITICAL — Фаза 1 (684 проблемы, 25 промптов)

### Промпт 5. java:S3776 — часть 1/4 — Cognitive Complexity of methods should not be too high

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **83** (из 332 по правилу) |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 32 |
| Оценка усилий | Высокий |
| Покрытие | 83 = 2.5% от 3,258; накопительно после промпта: 94 (2.9%) |
| Строка покрытия | 11 → 94 из 3,258 |

**Что не так:** Когнитивная сложность метода выше лимита 15 из-за глубокой вложенности условий, циклов, catch и тернарных операторов.

**Как исправлять:**
1. Применить Extract Method: вынести вложенные блоки (`if`, `for`, `try`, `switch`) в приватные helper-методы с осмысленными именами.
2. Заменить вложенные условия на guard clauses (early return), каскад `if/else if` — на `switch`-выражение.
3. Упростить булевы выражения через именованные предикаты; разбить метод по фазам.
4. Цель: Cognitive Complexity ≤ 15 на метод; поведение сохранить (юнит-тесты до/после).

**Локации (83):**
- `diesel/Database.java`:952, 1204, 1310, 1471, 1696, 1928, 2025, 2100, 2162, 2462, 3194, 3337, 3536, 3938, 4753, 5034, 5209, 5452, 5623, 5705, 5835, 6136, 6543, 6616, 6806, 7097, 7136, 7435, 7881, 8113, 8228, 8786, 8948
- `diesel/benchmarks/tpch/TpcHReferenceCalculator.java`:129, 249, 307, 352, 421, 744
- `diesel/CliRepl.java`:249, 345, 759, 886
- `diesel/DatabaseServer.java`:271, 494, 1022
- `diesel/expression/sql/CanonicalSqlRewriter.java`:498, 636, 738
- `diesel/BTreeIndex.java`:209, 252
- `diesel/concurrency/LockManager.java`:132, 417
- `diesel/constraint/ConstraintValidator.java`:85, 143
- `diesel/executor/vectorized/VectorizedAggregate.java`:151, 230
- `diesel/executor/vectorized/VectorizedExpression.java`:181, 235
- `diesel/ExplainQuery.java`:89, 269
- `diesel/expression/sql/SqlExpressionParser.java`:72, 252
- `diesel/AdminUiSupport.java`:536
- `diesel/backup/BackupScheduler.java`:212
- `diesel/backup/DieselRestore.java`:51
- `diesel/benchmarks/reports/BenchmarkReportGenerator.java`:101
- `diesel/benchmarks/tpcc/TpcCWorkload.java`:113
- `diesel/BTreeClusteredIndex.java`:440
- `diesel/bulk/CopyDelimitedReader.java`:182
- `diesel/bulk/CsvBulkReader.java`:161
- `diesel/cache/CacheInvalidator.java`:85
- `diesel/concurrency/ConflictDetector.java`:187
- `diesel/concurrency/WaitForGraph.java`:92
- `diesel/ConditionEvaluator.java`:313
- `diesel/constraint/ColumnDependencyChecker.java`:30
- `diesel/constraint/ConstraintRegistry.java`:12
- `diesel/cte/RecursiveCteIterator.java`:63
- `diesel/DatabaseRecoverySink.java`:75
- `diesel/executor/parallel/AggregateMerger.java`:21
- `diesel/executor/parallel/PartitionAwareParallelScan.java`:34
- `diesel/executor/vectorized/VectorizedGroupBy.java`:39
- `diesel/expression/ExpressionParser.java`:81

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (332 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S3776` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 83 (часть 1/4).

---

### Промпт 6. java:S3776 — часть 2/4 — Cognitive Complexity of methods should not be too high

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **83** (из 332 по правилу) |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 31 |
| Оценка усилий | Высокий |
| Покрытие | 83 = 2.5% от 3,258; накопительно после промпта: 177 (5.4%) |
| Строка покрытия | 94 → 177 из 3,258 |

**Что не так:** Когнитивная сложность метода выше лимита 15 из-за глубокой вложенности условий, циклов, catch и тернарных операторов.

**Как исправлять:**
1. Применить Extract Method: вынести вложенные блоки (`if`, `for`, `try`, `switch`) в приватные helper-методы с осмысленными именами.
2. Заменить вложенные условия на guard clauses (early return), каскад `if/else if` — на `switch`-выражение.
3. Упростить булевы выражения через именованные предикаты; разбить метод по фазам.
4. Цель: Cognitive Complexity ≤ 15 на метод; поведение сохранить (юнит-тесты до/после).

**Локации (83):**
- `diesel/QueryParser.java`:1088, 2083, 2676, 3360, 3417, 3521, 3740, 3981, 4057, 4264, 4346, 4487, 4566, 4727, 5251, 5334, 5460, 5524, 5577, 5647, 5688, 6043, 6259, 6318, 6561, 7237, 7356, 7482, 7508, 7592, 7623, 7671, 7764, 7823, 7962, 8146, 8234, 8967, 9497
- `diesel/expression/sql/SqlExpressionParser.java`:351, 401, 452, 534, 620, 742, 864
- `diesel/materializedview/QueryRewriter.java`:39, 107, 184
- `diesel/IncrementalRefresher.java`:44, 148
- `diesel/index/bitmap/WahCompressor.java`:43, 87
- `diesel/InsertQuery.java`:209, 314
- `diesel/observability/AdminApiHandler.java`:56, 295
- `diesel/optimizer/CostEstimator.java`:90, 230
- `diesel/optimizer/JoinOrderEnumerator.java`:23, 91
- `diesel/fts/Tokenizer.java`:101
- `diesel/function/FunctionTypes.java`:66
- `diesel/function/SqlFunction.java`:157
- `diesel/function/TableReturningFunction.java`:175
- `diesel/join/FullOuterJoinExecutor.java`:23
- `diesel/join/OuterApplyExecutor.java`:16
- `diesel/jsonb/JsonbGinIndex.java`:86
- `diesel/LibpqClientHandler.java`:324
- `diesel/logging/DieselLogConfig.java`:279
- `diesel/net/SniSelector.java`:95
- `diesel/observability/PrometheusExporter.java`:230
- `diesel/partition/PartitionPruner.java`:124
- `diesel/partition/Subpartition.java`:91
- `diesel/QueryExecutor.java`:257
- `diesel/recovery/AnalysisPhase.java`:81
- `diesel/recovery/PointInTimeRecovery.java`:75
- `diesel/recovery/RedoPhase.java`:109
- `diesel/recovery/UndoPhase.java`:79
- `diesel/replication/HotStandbyHandler.java`:84
- `diesel/replication/LogicalDecoder.java`:46
- `diesel/replication/ReplicationApplyPipeline.java`:227
- `diesel/replication/StreamingApplier.java`:102

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (332 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S3776` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 83 (часть 2/4).

---

### Промпт 7. java:S3776 — часть 3/4 — Cognitive Complexity of methods should not be too high

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **83** (из 332 по правилу) |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 36 |
| Оценка усилий | Высокий |
| Покрытие | 83 = 2.5% от 3,258; накопительно после промпта: 260 (8.0%) |
| Строка покрытия | 177 → 260 из 3,258 |

**Что не так:** Когнитивная сложность метода выше лимита 15 из-за глубокой вложенности условий, циклов, catch и тернарных операторов.

**Как исправлять:**
1. Применить Extract Method: вынести вложенные блоки (`if`, `for`, `try`, `switch`) в приватные helper-методы с осмысленными именами.
2. Заменить вложенные условия на guard clauses (early return), каскад `if/else if` — на `switch`-выражение.
3. Упростить булевы выражения через именованные предикаты; разбить метод по фазам.
4. Цель: Cognitive Complexity ≤ 15 на метод; поведение сохранить (юнит-тесты до/после).

**Локации (83):**
- `diesel/SelectQuery.java`:1356, 1952, 2023, 2144, 2220, 2376, 2412, 2546, 2678, 3620, 3802, 3929, 3985, 4141, 4228, 4367, 4424, 4554, 4787, 4857, 4915, 4979, 5132, 5235, 5400, 5479, 5558, 5668, 5795, 5938, 6018, 6193, 6375, 6685, 6732, 6861
- `diesel/setop/SetOperationExecutor.java`:87, 132, 193, 233
- `diesel/setop/SetOperationParser.java`:29, 237, 338, 395
- `diesel/sharding/DistributedQueryPlanner.java`:131, 249, 290
- `diesel/storage/avro/AvroPrimaryKeyIndex.java`:378, 648, 734
- `diesel/ShowCreateTableQuery.java`:71, 169
- `diesel/storage/avro/AvroRowStorage.java`:772, 838
- `diesel/replication/WalSender.java`:201
- `diesel/security/Authorizer.java`:120
- `diesel/security/column/MaskingApplier.java`:25
- `diesel/security/rls/RlsApplier.java`:255
- `diesel/security/rls/RlsRowValidator.java`:37
- `diesel/security/UserStore.java`:453
- `diesel/sharding/DistributedAggregate.java`:82
- `diesel/sharding/DistributedInsertPlanner.java`:38
- `diesel/sharding/DistributedJoinPlanner.java`:50
- `diesel/sharding/ResultMerger.java`:32
- `diesel/sharding/ShardRouter.java`:85
- `diesel/ShowCreateIndexesQuery.java`:55
- `diesel/SqlParsingUtils.java`:162
- `diesel/storage/avro/AdaptiveCompressionManager.java`:372
- `diesel/storage/avro/AvroBackupManager.java`:438
- `diesel/storage/avro/AvroBufferManager.java`:363
- `diesel/storage/avro/AvroCrashDetector.java`:206
- `diesel/storage/avro/AvroDataValidator.java`:252
- `diesel/storage/avro/AvroDatePartitioner.java`:123
- `diesel/storage/avro/AvroHashPartitioner.java`:348
- `diesel/storage/avro/AvroIntegrityChecker.java`:490
- `diesel/storage/avro/AvroParallelReader.java`:112
- `diesel/storage/avro/AvroQueryExecutor.java`:242
- `diesel/storage/avro/AvroRangePartitioner.java`:530
- `diesel/storage/avro/AvroSchemaManager.java`:214
- `diesel/storage/avro/AvroSecondaryIndexManager.java`:152
- `diesel/storage/avro/AvroStatistics.java`:204
- `diesel/storage/avro/AvroSyncMarkerManager.java`:442
- `diesel/storage/avro/AvroTransactionManager.java`:720

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (332 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S3776` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 83 (часть 3/4).

---

### Промпт 8. java:S3776 — часть 4/4 — Cognitive Complexity of methods should not be too high

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **83** (из 332 по правилу) |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 41 |
| Оценка усилий | Высокий |
| Покрытие | 83 = 2.5% от 3,258; накопительно после промпта: 343 (10.5%) |
| Строка покрытия | 260 → 343 из 3,258 |

**Что не так:** Когнитивная сложность метода выше лимита 15 из-за глубокой вложенности условий, циклов, catch и тернарных операторов.

**Как исправлять:**
1. Применить Extract Method: вынести вложенные блоки (`if`, `for`, `try`, `switch`) в приватные helper-методы с осмысленными именами.
2. Заменить вложенные условия на guard clauses (early return), каскад `if/else if` — на `switch`-выражение.
3. Упростить булевы выражения через именованные предикаты; разбить метод по фазам.
4. Цель: Cognitive Complexity ≤ 15 на метод; поведение сохранить (юнит-тесты до/после).

**Локации (83):**
- `diesel/Table.java`:1558, 2114, 2605, 2857, 3546, 4029, 4218, 4288, 4550, 4633, 4874, 4942, 5002, 5121, 6077
- `diesel/SubqueryParser.java`:245, 601, 722, 983, 1070, 1657, 1730, 1836
- `diesel/storage/avro/SchemaConflictResolver.java`:300, 378, 582
- `diesel/storage/DelimitedByteParser.java`:358, 414, 468
- `diesel/storage/JsonlIndexManager.java`:419, 800, 982
- `diesel/storage/JsonlRowWriter.java`:168, 269, 347
- `diesel/storage/JsonlSchemaManager.java`:285, 349, 571
- `diesel/storage/page/CatalogSchema.java`:235, 318, 864
- `diesel/storage/json/JsonSchemaInference.java`:269, 332
- `diesel/storage/JsonlParallelLoader.java`:193, 263
- `diesel/storage/JsonlRowReader.java`:667, 743
- `diesel/storage/JsonlRowStorage.java`:541, 643
- `diesel/tx/TwoPhaseCommitCoordinator.java`:29, 106
- `diesel/types/EnumType.java`:21, 53
- `diesel/types/InetType.java`:25, 117
- `diesel/UpdateQuery.java`:102, 330
- `diesel/wal/WALSegment.java`:459, 811
- `diesel/storage/avro/AvroUnionHandler.java`:278
- `diesel/storage/avro/SnappyOptimizedCodec.java`:112
- `diesel/storage/CsvRowReader.java`:455
- `diesel/storage/DelimitedContent.java`:68
- `diesel/storage/DelimitedIndexManager.java`:1024
- `diesel/storage/json/JsonCopy.java`:38
- `diesel/storage/JsonlBlockManager.java`:356
- `diesel/storage/JsonlDeltaManager.java`:259
- `diesel/storage/page/PageConfig.java`:59
- `diesel/storage/page/PageScrubber.java`:136
- `diesel/storage/page/SlottedPageLayout.java`:346
- `diesel/SubqueryResolver.java`:107
- `diesel/trigger/TriggerManager.java`:23
- `diesel/TupleVisibility.java`:179
- `diesel/tx/CoordinatorLog.java`:139
- `diesel/types/ArrayType.java`:80
- `diesel/types/JsonbValue.java`:262
- `diesel/VacuumManager.java`:261
- `diesel/view/ViewExpander.java`:79
- `diesel/view/ViewSql.java`:42
- `diesel/wal/WALArchiver.java`:258
- `diesel/wal/WALConfig.java`:312
- `diesel/wal/WALWriter.java`:247
- `diesel/window/AggregateOverFunction.java`:39

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (332 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S3776` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 83 (часть 4/4).

---

### Промпт 9. java:S1192 — часть 1/3 — String literals should not be duplicated

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **91** (из 271 по правилу) |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 9 |
| Оценка усилий | Средний |
| Покрытие | 91 = 2.8% от 3,258; накопительно после промпта: 434 (13.3%) |
| Строка покрытия | 343 → 434 из 3,258 |

**Что не так:** Один и тот же строковый литерал повторяется 3+ раза; при изменении легко пропустить копию.

**Как исправлять:**
1. Вынести литерал в `private static final String` в этом же классе или в общий constants-класс (например `ErrorMessages`, `SqlKeywords`).
2. Заменять по одному литералу; при повторении между модулями — создать общий public-класс констант.
3. Не выносить форматы `LOGGER.info(...)` с разной семантикой и SQL-токены, которые уже есть в `SqlKeywords`.

**Локации (91):**
- `diesel/benchmarks/tpch/TpcHReferenceCalculator.java`:90, 93 (×2), 104, 105, 107, 132, 133, 134, 139 (×2), 143, 144, 145, 148, 170, 171, 172, 175, 177, 192, 201, 202, 203, 215, 228 (×2), 236, 239, 265, 269, 331, 355, 381, 442, 444, 447, 466, 477, 493, 593, 667
- `diesel/Database.java`:249 (×5), 1095, 2808, 3339, 4097, 4237, 4258, 4707 (×6), 4708, 4725, 4726, 4729, 5321, 5711 (×2), 6042
- `diesel/AdminUiSupport.java`:94, 157, 204, 222, 223 (×2), 224
- `diesel/CliRepl.java`:90, 350, 386, 394, 402, 813
- `diesel/ConfigLoader.java`:37, 42, 452, 732, 762
- `diesel/benchmarks/tpcc/TpcCAcidChecker.java`:45, 50
- `diesel/concurrency/ConflictDetector.java`:96, 150
- `diesel/array/ArraySql.java`:15
- `diesel/benchmarks/tpch/TpcHDataGenerator.java`:91

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (271 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1192` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 91 (часть 1/3).

---

### Промпт 10. java:S1192 — часть 2/3 — String literals should not be duplicated

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **90** (из 271 по правилу) |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 23 |
| Оценка усилий | Средний |
| Покрытие | 90 = 2.8% от 3,258; накопительно после промпта: 524 (16.1%) |
| Строка покрытия | 434 → 524 из 3,258 |

**Что не так:** Один и тот же строковый литерал повторяется 3+ раза; при изменении легко пропустить копию.

**Как исправлять:**
1. Вынести литерал в `private static final String` в этом же классе или в общий constants-класс (например `ErrorMessages`, `SqlKeywords`).
2. Заменять по одному литералу; при повторении между модулями — создать общий public-класс констант.
3. Не выносить форматы `LOGGER.info(...)` с разной семантикой и SQL-токены, которые уже есть в `SqlKeywords`.

**Локации (90):**
- `diesel/QueryParser.java`:144, 176, 200, 2335, 2381, 3089, 3326, 3524, 3628, 3655, 3689, 3810, 3855, 4080, 4658, 4668, 5352, 5652, 5654
- `diesel/Database.java`:6089, 6090 (×3), 6102, 6103, 6480, 6556 (×2), 6620, 7181, 7182
- `diesel/optimizer/StatisticsCollector.java`:27 (×5), 28 (×3)
- `diesel/expression/sql/CanonicalSqlRewriter.java`:114, 275 (×4), 394
- `diesel/LibpqClientHandler.java`:176, 376, 405, 614, 635 (×2)
- `diesel/optimizer/PlanFeedback.java`:16 (×6)
- `diesel/optimizer/RuntimeStatisticsCollector.java`:15 (×6)
- `diesel/logging/DieselLogConfig.java`:112, 134, 312, 482
- `diesel/jsonb/JsonbSql.java`:15, 19, 25
- `diesel/partition/PartitionPruner.java`:152, 213, 214
- `diesel/expression/ExpressionParser.java`:39 (×2)
- `diesel/materializedview/QueryRewriter.java`:93 (×2)
- `diesel/observability/AdminApiHandler.java`:21, 123
- `diesel/QueryOptimizer.java`:105, 110
- `diesel/DatabaseRecoverySink.java`:137
- `diesel/DumpAccess.java`:46
- `diesel/executor/vectorized/VectorizedAggregate.java`:133
- `diesel/executor/vectorized/VectorizedExpression.java`:177
- `diesel/expression/ArithmeticExpression.java`:39
- `diesel/expression/sql/SqlExpressionParser.java`:496
- `diesel/logging/DieselTraceContext.java`:25
- `diesel/net/libpq/ScramSha256.java`:149
- `diesel/net/SslContextFactory.java`:299

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (271 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1192` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 90 (часть 2/3).

---

### Промпт 11. java:S1192 — часть 3/3 — String literals should not be duplicated

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **90** (из 271 по правилу) |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 34 |
| Оценка усилий | Средний |
| Покрытие | 90 = 2.8% от 3,258; накопительно после промпта: 614 (18.8%) |
| Строка покрытия | 524 → 614 из 3,258 |

**Что не так:** Один и тот же строковый литерал повторяется 3+ раза; при изменении легко пропустить копию.

**Как исправлять:**
1. Вынести литерал в `private static final String` в этом же классе или в общий constants-класс (например `ErrorMessages`, `SqlKeywords`).
2. Заменять по одному литералу; при повторении между модулями — создать общий public-класс констант.
3. Не выносить форматы `LOGGER.info(...)` с разной семантикой и SQL-токены, которые уже есть в `SqlKeywords`.

**Локации (90):**
- `diesel/Table.java`:309, 551, 552 (×2), 590, 3421 (×2), 3860, 4563, 4568, 4581, 4596, 4599, 4600
- `diesel/security/UserStore.java`:73, 96, 106, 153, 154, 424, 425, 426, 552
- `diesel/storage/JsonlSchemaManager.java`:706, 707, 709, 710, 711, 712, 713, 714, 716
- `diesel/sequence/Sequence.java`:9 (×4), 10 (×3)
- `diesel/QueryParser.java`:5669, 5701, 6094, 6958, 6959
- `diesel/replication/raft/RaftConfig.java`:61, 62 (×2), 65
- `diesel/setop/SetOperationParser.java`:42, 71, 72, 73
- `diesel/replication/raft/RaftLogEntry.java`:85, 92
- `diesel/replication/ReplicationRegistry.java`:25, 39
- `diesel/security/Authorizer.java`:38 (×2)
- `diesel/SelectQuery.java`:1183, 2235
- `diesel/storage/avro/SnappyOptimizedCodec.java`:312, 373
- `diesel/storage/page/CatalogSchema.java`:254, 539
- `diesel/storage/page/PageManager.java`:272, 573
- `diesel/tx/TwoPhaseCommitCoordinator.java`:72, 96
- `diesel/types/TypeOperatorSql.java`:15 (×2)
- `diesel/wal/WALConfig.java`:535, 566
- `diesel/wal/WALSegment.java`:423 (×2)
- `diesel/replication/LogicalDecoder.java`:245
- `diesel/replication/ReplicationApplyPipeline.java`:270
- `diesel/security/tde/VaultHttpClient.java`:47
- `diesel/sharding/DistributedAggregate.java`:72
- `diesel/sharding/ShardRouter.java`:177
- `diesel/ShowCreateTableQuery.java`:82
- `diesel/storage/avro/AvroDataValidator.java`:661
- `diesel/storage/avro/BZip2Codec.java`:146
- `diesel/storage/avro/SchemaCompatibilityChecker.java`:352
- `diesel/storage/page/FallbackIO.java`:54
- `diesel/storage/page/O_DIRECT_IO.java`:99
- `diesel/storage/page/PageConfig.java`:84
- `diesel/storage/page/SlottedPageLayout.java`:72
- `diesel/types/InetType.java`:41
- `diesel/view/UpdatableViewChecker.java`:20
- `diesel/window/AggregateOverFunction.java`:12

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (271 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1192` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 90 (часть 3/3).

---

### Промпт 12. java:S1948 — Fields in a "Serializable" class should either be transient or serializable

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **30** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 12 |
| Оценка усилий | Средний |
| Покрытие | 30 = 0.9% от 3,258; накопительно после промпта: 644 (19.8%) |
| Строка покрытия | 614 → 644 из 3,258 |

**Что не так:** Класс реализует `Serializable`, но содержит поле несериализуемого типа без `transient`.

**Как исправлять:**
1. Если поле — runtime-состояние (кэш, метрики, lock, stream): добавить `transient` и при необходимости ленивую инициализацию / `readObject`.
2. Если поле должно сериализоваться: заменить тип на сериализуемую реализацию (например `HashMap` вместо `Map` с несериализуемой имплементацией, `ArrayList` вместо кастомного списка).
3. Если класс вообще не должен сериализоваться — убрать `implements Serializable`.

**Локации (30):**
- `diesel/Table.java`:922, 923, 924, 925, 926, 968, 970, 971, 972
- `diesel/storage/JsonlIndexManager.java`:1049, 1051, 1052, 1053, 1054, 1055
- `diesel/storage/AbstractRowStorage.java`:445, 446, 448
- `diesel/function/SqlFunction.java`:34, 35
- `diesel/materializedview/MaterializedViewDeltaJournal.java`:42, 43
- `diesel/optimizer/ColumnStatistics.java`:18, 36
- `diesel/ExecutePreparedMessage.java`:20
- `diesel/Row.java`:31
- `diesel/RowVersionMeta.java`:31
- `diesel/storage/page/PageCorruptedException.java`:14
- `diesel/types/JsonbValue.java`:31
- `diesel/wal/TruncatePayload.java`:71

**Примеры сообщений Sonar:**
- `Make "columns" private or transient.` (2×)
- `Make "rows" transient or serializable.` (2×)
- `Make "sequenceValues" private or transient.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (30 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1948` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 30.

---

### Промпт 13. java:S1452 — Generic wildcard types should not be used in return types

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **10** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 8 |
| Оценка усилий | Низкий |
| Покрытие | 10 = 0.3% от 3,258; накопительно после промпта: 654 (20.1%) |
| Строка покрытия | 644 → 654 из 3,258 |

**Что не так:** Возвращаемый тип содержит wildcard (`? extends T`, `? super T`, `?`), что усложняет использование API.

**Как исправлять:**
1. Вернуть конкретный параметризованный тип (`List<T>`, `Collection<T>`) вместо wildcard.
2. Если нужна гибкость — сделать wildcard параметром метода/дженерик-типа, а не возвращаемого типа.
3. Проверить сигнатуры вызывающих методов и обновить их.

**Локации (10):**
- `diesel/QueryParser.java`:1083, 1970, 9556
- `diesel/AlterTableCopyAlgorithm.java`:289
- `diesel/concurrency/LockTimeoutManager.java`:190
- `diesel/CteQuery.java`:21
- `diesel/ExplainQuery.java`:46
- `diesel/PreparedStatement.java`:180
- `diesel/QueryCache.java`:154
- `diesel/SubqueryParser.java`:62

**Примеры сообщений Sonar:**
- `Remove usage of generic wildcard type.` (10×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (10 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1452` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 10.

---

### Промпт 14. java:S2479 — Whitespace and control characters in literals should be explicit

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **8** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 8 = 0.2% от 3,258; накопительно после промпта: 662 (20.3%) |
| Строка покрытия | 654 → 662 из 3,258 |

**Что не так:** В строковом литерале присутствуют невидимые или управляющие символы (NBSP, табы, переводы строк и т.п.), закодированные напрямую.

**Как исправлять:**
1. Заменить символ на явную escape-последовательность (`\u00A0`, `\t`, `\r`, `\n`).
2. Убедиться, что строковое значение не изменилось (сравнить hex/длину) либо изменение намеренно.
3. Для многострочных текстов рассмотреть text block `"""`.

**Локации (8):**
- `diesel/QueryParser.java`:5204, 6246, 6500, 6502, 6541, 6626, 6670, 6697

**Примеры сообщений Sonar:**
- `Remove the non-escaped \u00A0 character from this literal.` (8×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (8 проблем) пересканировать SonarQube и убедиться, что `rules=java:S2479` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 8.

---

### Промпт 15. java:S1186 — Methods should not be empty

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **7** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 6 |
| Оценка усилий | Низкий |
| Покрытие | 7 = 0.2% от 3,258; накопительно после промпта: 669 (20.5%) |
| Строка покрытия | 662 → 669 из 3,258 |

**Что не так:** Пустой метод без пояснения — неясно, это заглушка, намеренное бездействие или забытая реализация.

**Как исправлять:**
1. Для намеренных no-op/хуков добавить комментарий `// intentionally empty: reason`.
2. Для заглушек бросать `UnsupportedOperationException("not implemented")`.
3. Либо удалить метод, если он нигде не используется.

**Локации (7):**
- `diesel/storage/avro/AvroRowStorage.java`:194, 197
- `diesel/ConfigLoader.java`:16
- `diesel/fts/Highlighter.java`:9
- `diesel/ShowTablesQuery.java`:15
- `diesel/UndoLog.java`:437
- `src/test/java/diesel/RotationTest.java`:429

**Примеры сообщений Sonar:**
- `Add a nested comment explaining why this method is empty, throw an UnsupportedOperationException or complete the implementation.` (7×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (7 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1186` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 7.

---

### Промпт 16. java:S5826 — Methods setUp() and tearDown() should be correctly annotated starting with JUnit4

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **5** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 5 = 0.2% от 3,258; накопительно после промпта: 674 (20.7%) |
| Строка покрытия | 669 → 674 из 3,258 |

**Что не так:** Метод с именем `setUp`/`tearDown` без правильной JUnit-аннотации не будет вызван как lifecycle-хук.

**Как исправлять:**
1. JUnit 5: пометить `@BeforeEach`/`@AfterEach`; JUnit 4: `@Before`/`@After`.
2. Если метод не lifecycle — переименовать, чтобы не вводить в заблуждение.
3. Проверить, что тесты реально вызывают подготовку/очистку.

**Локации (5):**
- `src/test/java/diesel/AvroDatePartitionerTest.java`:30, 48
- `src/test/java/diesel/UndoLogTest.java`:27, 46
- `src/test/java/diesel/AvroRangePartitionerTest.java`:36

**Примеры сообщений Sonar:**
- `Annotate this method with JUnit5 '@org.junit.jupiter.api.AfterEach' or rename it to avoid confusion.` (3×)
- `Annotate this method with JUnit5 '@org.junit.jupiter.api.BeforeEach' or rename it to avoid confusion.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (5 проблем) пересканировать SonarQube и убедиться, что `rules=java:S5826` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 5.

---

### Промпт 17. java:S4275 — Getters and setters should access the expected fields

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / BUG |
| Проблем в промпте | **4** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 4 |
| Оценка усилий | Низкий |
| Покрытие | 4 = 0.1% от 3,258; накопительно после промпта: 678 (20.8%) |
| Строка покрытия | 674 → 678 из 3,258 |

**Что не так:** Getter/setter обращается не к тому полю, которое ожидается по имени метода (кандидат на реальный баг).

**Как исправлять:**
1. Исправить ссылку на поле; для `boolean` — проверить пару `isX()`/`getX()`.
2. Убедиться в отсутствии copy-paste ошибки и прогнать юнит-тесты класса.

**Локации (4):**
- `diesel/SelectQuery.java`:512
- `diesel/storage/CsvRowReader.java`:303
- `diesel/storage/JsonlRowReader.java`:855
- `diesel/storage/TsvRowReader.java`:298

**Примеры сообщений Sonar:**
- `Refactor this getter so that it actually refers to the field "lineNumber".` (3×)
- `Refactor this setter so that it actually refers to the field "maxResultRows".` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (4 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S4275` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 4.

---

### Промпт 18. java:S2093 — Try-with-resources should be used

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **4** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 4 = 0.1% от 3,258; накопительно после промпта: 682 (20.9%) |
| Строка покрытия | 678 → 682 из 3,258 |

**Что не так:** Ручное закрытие ресурса в `finally` вместо try-with-resources.

**Как исправлять:**
1. Переписать `try { ... } finally { r.close(); }` в `try (R r = ...) { ... }`.
2. Несколько ресурсов перечислить в заголовке try; порядок закрытия будет обратным порядку открытия.
3. Убедиться, что `close()` не подавляет исходное исключение.

**Локации (4):**
- `diesel/storage/page/BufferPool.java`:204, 244
- `diesel/DatabaseServer.java`:818
- `diesel/LegacyProtocolAdapter.java`:110

**Примеры сообщений Sonar:**
- `Change this "try" to a try-with-resources.` (4×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (4 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S2093` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 4.

---

### Промпт 19. java:S3518 — Zero should not be a possible denominator

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / BUG |
| Проблем в промпте | **3** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий |
| Покрытие | 3 = 0.1% от 3,258; накопительно после промпта: 685 (21.0%) |
| Строка покрытия | 682 → 685 из 3,258 |

**Что не так:** Делитель может быть нулём — `ArithmeticException`.

**Как исправлять:**
1. Проверить делитель до деления и обработать нулевой случай.
2. Добавить тест.

**Локации (3):**
- `diesel/optimizer/CostEstimator.java`:196
- `diesel/optimizer/JoinCostModel.java`:51
- `diesel/storage/avro/AdaptiveCompressionManager.java`:420

**Примеры сообщений Sonar:**
- `Make sure this expression can't be zero before doing this division.` (2×)
- `Make sure "distinct" can't be zero before doing this division.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (3 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S3518` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 3.

---

### Промпт 20. java:S1143 — Jump statements should not occur in "finally" blocks

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / BUG |
| Проблем в промпте | **1** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 1 |
| Оценка усилий | Средний |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 686 (21.1%) |
| Строка покрытия | 685 → 686 из 3,258 |

**Что не так:** `return`/`break`/`continue` в `finally` подавляет исключения и неожиданно меняет поток управления.

**Как исправлять:**
1. Вынести управляющий код из `finally` в `try` после очистки.
2. В `finally` оставить только освобождение ресурсов/логирование.

**Локации (1):**
- `diesel/Database.java`:3326

**Примеры сообщений Sonar:**
- `Remove this throw statement from this finally block.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1143` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 21. java:S1175 — The signature of "finalize()" should match that of "Object.finalize()"

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / BUG |
| Проблем в промпте | **1** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 687 (21.1%) |
| Строка покрытия | 686 → 687 из 3,258 |

**Что не так:** Метод `finalize()` объявлен с неверной сигнатурой — он не будет вызван как финализатор (или это случайное совпадение имени).

**Как исправлять:**
1. Переименовать метод в осмысленное имя (cleanup/close) или удалить.
2. Для освобождения ресурсов использовать try-with-resources/Cleaner, а не финализацию.

**Локации (1):**
- `diesel/executor/parallel/AggregateMerger.java`:95

**Примеры сообщений Sonar:**
- `Rename this method to avoid any possible confusion with Object.finalize().` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1175` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 22. java:S5994 — Regex patterns following a possessive quantifier should not always fail

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / BUG |
| Проблем в промпте | **1** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 1 |
| Оценка усилий | Средний |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 688 (21.1%) |
| Строка покрытия | 687 → 688 из 3,258 |

**Что не так:** После possessивного квантификатора идёт подшаблон, который не может совпасть — часть шаблона всегда мертва.

**Как исправлять:**
1. Переписать шаблон: убрать конфликтующий подшаблон или заменить possessive квантификатор на жадный/ленивый.
2. Добавить тест на реальных входных строках, где должен срабатывать regex.

**Локации (1):**
- `diesel/QueryParser.java`:424

**Примеры сообщений Sonar:**
- `Change this impossible to match sub-pattern that conflicts with the previous possessive quantifier.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S5994` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 23. java:S1163 — Exceptions should not be thrown in finally blocks

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 1 |
| Оценка усилий | Средний |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 689 (21.1%) |
| Строка покрытия | 688 → 689 из 3,258 |

**Что не так:** Бросок исключения из `finally` перекрывает исходное исключение из `try`.

**Как исправлять:**
1. Перенести `throw` из `finally` в `try`/`catch` или выполнить проверку после блока очистки.
2. В `finally` оставить только закрытие ресурсов/очистку, логируя ошибки закрытия.

**Локации (1):**
- `diesel/Database.java`:3326

**Примеры сообщений Sonar:**
- `Refactor this code to not throw exceptions in finally blocks.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1163` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 24. java:S131 — "switch" statements should have "default" clauses

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 690 (21.2%) |
| Строка покрытия | 689 → 690 из 3,258 |

**Что не так:** `switch` без ветки `default` не покрывает новые значения `enum`/неожиданные числа.

**Как исправлять:**
1. Добавить `default:` с явным поведением: `throw new IllegalArgumentException(...)` или осмысленный fallback + комментарий.
2. Для `switch`-выражений по `enum` — указать все значения и `default` при необходимости.

**Локации (1):**
- `src/test/java/diesel/AvroBloomFilterTest.java`:417

**Примеры сообщений Sonar:**
- `Add a default case to this switch.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S131` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 25. java:S1598 — Package declaration should match source file directory

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 691 (21.2%) |
| Строка покрытия | 690 → 691 из 3,258 |

**Что не так:** Путь файла не соответствует объявленному `package` — проблемы с classpath, сборкой и рефлексией.

**Как исправлять:**
1. Переместить файл в каталог, соответствующий пакету (или исправить `package` под фактическое расположение).
2. Обновить импорты/ссылки и прогнать `make compile`.

**Локации (1):**
- `src/test/java/diesel/EnhancedRowStorageTest.java`:1

**Примеры сообщений Sonar:**
- `This file "EnhancedRowStorageTest.java" should be located in "diesel\storage" directory, not in "C:\Users\user\IdeaProjects\dieseldb\src\test\java\diesel".` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1598` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 26. java:S2447 — "null" should not be returned from a "Boolean" method

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 692 (21.2%) |
| Строка покрытия | 691 → 692 из 3,258 |

**Что не так:** Метод возвращает `Boolean` и может вернуть `null`, что приведёт к NPE при авто-распаковке.

**Как исправлять:**
1. Вернуть примитив `boolean` или `Optional<Boolean>`; либо явно вернуть `true`/`false` с комментарием.
2. Обновить вызывающий код, чтобы убрать null-проверки, если контракт стал non-null.

**Локации (1):**
- `diesel/storage/DelimitedByteParser.java`:289

**Примеры сообщений Sonar:**
- `Null is returned but a "Boolean" is expected.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S2447` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 27. java:S2692 — "indexOf" checks should not be for positive numbers

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 693 (21.3%) |
| Строка покрытия | 692 → 693 из 3,258 |

**Что не так:** Проверка `indexOf(...) > 0` пропускает валидный индекс 0 (начало строки/коллекции) — логическая ошибка.

**Как исправлять:**
1. Заменить `> 0` на `>= 0` либо на `contains(...)`/`startsWith(...)`.
2. Проверить тесты на поиск в начале строки.

**Локации (1):**
- `diesel/Database.java`:4870

**Примеры сообщений Sonar:**
- `0 is a valid index, but is ignored by this check.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S2692` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 28. java:S5361 — "String#replace" should be preferred to "String#replaceAll"

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 694 (21.3%) |
| Строка покрытия | 693 → 694 из 3,258 |

**Что не так:** `replaceAll()` используется для замены обычной строки, хотя аргумент не содержит regex-метасимволов.

**Как исправлять:**
1. Заменить `replaceAll("literal", replacement)` на `replace("literal", replacement)`.
2. Убедиться, что regex-семантика не требуется (иначе оставить `replaceAll` с `Pattern.quote`).

**Локации (1):**
- `diesel/net/SslContextFactory.java`:342

**Примеры сообщений Sonar:**
- `Replace this call to "replaceAll()" by a call to the "replace()" method.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S5361` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 29. python:S1192 — String literals should not be duplicated

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **CRITICAL** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 1 — CRITICAL |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 695 (21.3%) |
| Строка покрытия | 694 → 695 из 3,258 |

**Что не так:** В Python-скрипте один и тот же строковый литерал повторяется 3+ раза.

**Как исправлять:**
1. Вынести литерал в константу модуля (`MY_CONST = ...`) в верхней части файла.
2. Заменить все вхождения; проверить запуск скрипта.

**Локации (1):**
- `diesel/replace_finerst.py`:19

**Примеры сообщений Sonar:**
- `Define a constant instead of duplicating this literal 'new Object[]{' 3 times.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=python:S1192` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

## ⚠️ MAJOR — Фаза 2 (1753 проблемы, 77 промптов)

### Промпт 30. java:S106 — часть 1/3 — Standard outputs should not be used directly to log anything

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **86** (из 256 по правилу) |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий |
| Покрытие | 86 = 2.6% от 3,258; накопительно после промпта: 781 (24.0%) |
| Строка покрытия | 695 → 781 из 3,258 |

**Что не так:** Используется `System.out`/`System.err` вместо логгера — нет уровней, времени и управления выводом.

**Как исправлять:**
1. Заменить на `LOGGER.info(...)` / `LOGGER.warn(...)` / `LOGGER.debug(...)` (Log4j/Jul — что уже используется в классе).
2. Если `System.out` — публичный контракт CLI/бенчмарка (вывод данных пользователю), инкапсулировать в один метод вывода или пометить `@SuppressWarnings("java:S106")` с комментарием.
3. Для серверных классов исключить прямой stdout полностью.

**Локации (86):**
- `diesel/backup/DieselRestore.java`:31, 37, 41, 53, 68, 75, 82, 94, 95, 96, 97, 98, 105, 106, 107, 111, 112, 113, 114, 116, 118, 122, 126, 132, 147, 148, 149, 154, 155, 158, 159, 160, 161, 162, 163, 166, 174, 175, 176, 177, 178
- `diesel/backup/DieselBackup.java`:26, 31, 36, 44, 56, 61, 68, 73, 74, 79, 80, 81, 82, 83, 90, 91, 94, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 115, 116, 117, 118, 119, 120, 121, 122, 123
- `diesel/backup/BackupManifest.java`:141, 150, 155, 164, 171

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (256 проблем) пересканировать SonarQube и убедиться, что `rules=java:S106` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 86 (часть 1/3).

---

### Промпт 31. java:S106 — часть 2/3 — Standard outputs should not be used directly to log anything

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **85** (из 256 по правилу) |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 8 |
| Оценка усилий | Низкий |
| Покрытие | 85 = 2.6% от 3,258; накопительно после промпта: 866 (26.6%) |
| Строка покрытия | 781 → 866 из 3,258 |

**Что не так:** Используется `System.out`/`System.err` вместо логгера — нет уровней, времени и управления выводом.

**Как исправлять:**
1. Заменить на `LOGGER.info(...)` / `LOGGER.warn(...)` / `LOGGER.debug(...)` (Log4j/Jul — что уже используется в классе).
2. Если `System.out` — публичный контракт CLI/бенчмарка (вывод данных пользователю), инкапсулировать в один метод вывода или пометить `@SuppressWarnings("java:S106")` с комментарием.
3. Для серверных классов исключить прямой stdout полностью.

**Локации (85):**
- `diesel/backup/DieselRestore.java`:179, 180, 181, 182, 183, 184, 185, 186, 187, 188, 189, 190, 191, 192, 193, 194, 195, 196, 197, 198, 199, 200, 201, 202, 203, 204, 205, 206, 207, 208, 209
- `diesel/backup/PhysicalRestore.java`:42, 43, 44, 47, 51, 55, 58, 81, 88, 98, 114, 136, 145, 146, 147, 148, 149, 150, 154, 155, 156, 160, 162
- `diesel/backup/RestoreTool.java`:27, 39, 43, 49, 50, 51, 52, 53, 54, 55
- `diesel/backup/DumpTool.java`:39, 43, 49, 50, 51, 52, 53, 54, 55
- `diesel/backup/PhysicalBackup.java`:69, 70, 74, 93, 114, 134
- `diesel/benchmarks/BenchmarkRunner.java`:32, 34, 38
- `diesel/backup/LogicalRestore.java`:43, 44
- `diesel/benchmarks/tpch/TpcHBenchmark.java`:38

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (256 проблем) пересканировать SonarQube и убедиться, что `rules=java:S106` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 85 (часть 2/3).

---

### Промпт 32. java:S106 — часть 3/3 — Standard outputs should not be used directly to log anything

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **85** (из 256 по правилу) |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 19 |
| Оценка усилий | Низкий |
| Покрытие | 85 = 2.6% от 3,258; накопительно после промпта: 951 (29.2%) |
| Строка покрытия | 866 → 951 из 3,258 |

**Что не так:** Используется `System.out`/`System.err` вместо логгера — нет уровней, времени и управления выводом.

**Как исправлять:**
1. Заменить на `LOGGER.info(...)` / `LOGGER.warn(...)` / `LOGGER.debug(...)` (Log4j/Jul — что уже используется в классе).
2. Если `System.out` — публичный контракт CLI/бенчмарка (вывод данных пользователю), инкапсулировать в один метод вывода или пометить `@SuppressWarnings("java:S106")` с комментарием.
3. Для серверных классов исключить прямой stdout полностью.

**Локации (85):**
- `diesel/replication/ReplicationApplyPipeline.java`:59, 63, 86, 100, 105, 117, 121, 131, 137, 139, 143, 154, 158, 174, 176, 218, 312, 352, 369, 374, 378, 432
- `diesel/replication/LogicalDecoder.java`:53, 55, 59, 70, 80, 84, 90, 92, 99, 102, 228, 256
- `diesel/Database.java`:6116, 6121, 6130, 6139, 6150, 6170, 6181, 8625, 8641
- `diesel/LibpqClientHandler.java`:62, 65, 70, 249, 382, 383
- `diesel/QueryParser.java`:4243, 4244, 4247, 4250, 4253, 4379
- `diesel/LibpqServer.java`:56, 58, 67, 84
- `diesel/storage/page/PageScrubber.java`:194, 196, 199, 269
- `diesel/concurrency/DeadlockDetector.java`:119, 137, 146
- `diesel/materializedview/MaterializedViewDeltaJournal.java`:100, 120, 178
- `diesel/recovery/FuzzyCheckpoint.java`:60, 103, 106
- `diesel/UndoLog.java`:484, 682, 760
- `diesel/benchmarks/tpch/TpcHBenchmark.java`:41, 46
- `diesel/storage/page/FileChannelIO.java`:65, 111
- `diesel/materializedview/MaterializedViewRefreshScheduler.java`:39
- `diesel/recovery/CheckpointMode.java`:38
- `diesel/recovery/SharpCheckpoint.java`:72
- `diesel/storage/page/AtomicFileWriter.java`:163
- `diesel/storage/page/O_DIRECT_Natives.java`:16
- `diesel/storage/page/PageManager.java`:716

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (256 проблем) пересканировать SonarQube и убедиться, что `rules=java:S106` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 85 (часть 3/3).

---

### Промпт 33. java:S5869 — часть 1/2 — Character classes in regular expressions should not contain the same character twice

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **89** (из 178 по правилу) |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 11 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 89 = 2.7% от 3,258; накопительно после промпта: 1,040 (31.9%) |
| Строка покрытия | 951 → 1,040 из 3,258 |

**Что не так:** В `[...]` регулярного выражения символ или диапазон повторяется (например `[a-zA-Z_a-z]`).

**Как исправлять:**
1. Удалить дубликаты и пересечения диапазонов, оставить эквивалентный минимальный класс.
2. Упростить до `\w`, `\d`, `\s`, если семантика совпадает (учитывать Unicode-флаги).
3. Прогнать тесты regex-парсера (`RegexRobustnessTest` и парсерные тесты).

**Локации (89):**
- `diesel/QueryParser.java`:129, 131 (×41)
- `diesel/Database.java`:7123, 7125, 7127, 7128, 7175, 7188 (×2), 7194 (×2), 7200 (×2), 7207
- `diesel/optimizer/SubqueryUnnester.java`:10 (×4), 11 (×4), 13 (×4)
- `diesel/expression/sql/CanonicalSqlRewriter.java`:356 (×2), 558 (×2), 589 (×4)
- `diesel/benchmarks/tpch/TpcHQueries.java`:70 (×2), 75 (×4)
- `diesel/bulk/BulkErrorHandler.java`:25 (×2)
- `diesel/CreateAvroIndexQuery.java`:15 (×2)
- `diesel/materializedview/MaterializedViewDefinition.java`:77 (×2)
- `diesel/function/NamedArgument.java`:7
- `diesel/function/SqlFunction.java`:182
- `diesel/optimizer/CteMaterializationPlanner.java`:103

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (178 проблем) пересканировать SonarQube и убедиться, что `rules=java:S5869` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 89 (часть 1/2).

---

### Промпт 34. java:S5869 — часть 2/2 — Character classes in regular expressions should not contain the same character twice

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **89** (из 178 по правилу) |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 9 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 89 = 2.7% от 3,258; накопительно после промпта: 1,129 (34.7%) |
| Строка покрытия | 1,040 → 1,129 из 3,258 |

**Что не так:** В `[...]` регулярного выражения символ или диапазон повторяется (например `[a-zA-Z_a-z]`).

**Как исправлять:**
1. Удалить дубликаты и пересечения диапазонов, оставить эквивалентный минимальный класс.
2. Упростить до `\w`, `\d`, `\s`, если семантика совпадает (учитывать Unicode-флаги).
3. Прогнать тесты regex-парсера (`RegexRobustnessTest` и парсерные тесты).

**Локации (89):**
- `diesel/QueryParser.java`:131 (×27), 237 (×4), 284 (×2), 296, 304, 305, 306, 353 (×2), 357, 371, 373, 375, 378 (×2), 382, 383, 3230, 3242, 3341 (×2), 3791, 3792, 3800, 3801, 8107 (×2), 8120 (×2), 8133 (×2)
- `diesel/sharding/DistributedQueryPlanner.java`:14 (×4), 16 (×2)
- `diesel/SubqueryParser.java`:459, 1294 (×2), 1458 (×2)
- `diesel/SelectQuery.java`:6442 (×2), 6470 (×2)
- `diesel/sharding/DistributedAggregate.java`:15 (×2), 16 (×2)
- `diesel/trigger/TriggerExecutor.java`:22 (×2), 26 (×2)
- `diesel/trigger/AfterTriggerExecutor.java`:17 (×2)
- `diesel/view/ViewDefinition.java`:12 (×2)
- `diesel/security/column/MaskingApplier.java`:20

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (178 проблем) пересканировать SonarQube и убедиться, что `rules=java:S5869` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 89 (часть 2/2).

---

### Промпт 35. java:S2925 — часть 1/2 — "Thread.sleep" should not be used in tests

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **60** (из 119 по правилу) |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 31 |
| Оценка усилий | Средний |
| Покрытие | 60 = 1.8% от 3,258; накопительно после промпта: 1,189 (36.5%) |
| Строка покрытия | 1,129 → 1,189 из 3,258 |

**Что не так:** Тест использует `Thread.sleep()` для синхронизации или ожидания — медленно и нестабильно.

**Как исправлять:**
1. Заменить на `Awaitility.await().atMost(...).until(...)` (уже есть в зависимостях).
2. Для координации потоков использовать `CountDownLatch`/`CyclicBarrier`/`Condition`/`LockSupport`.
3. Для бенчмарков — изолировать sleep в helper и при необходимости `@SuppressWarnings("java:S2925")` с комментарием; для тестов асинхронщины — polling через Awaitility.

**Локации (60):**
- `src/test/java/diesel/CancelTimerTest.java`:71, 121, 173, 211
- `src/test/java/diesel/OldVersionTimeoutTest.java`:83, 119, 179, 232
- `src/test/java/diesel/OnlineAlterTest.java`:101, 106, 138, 217
- `src/test/java/diesel/AlterLockTest.java`:107, 132, 347
- `src/test/java/diesel/ChainDeadlockTest.java`:43, 64, 168
- `src/test/java/diesel/DeadlockOverheadTest.java`:98, 158, 204
- `src/test/java/diesel/DeadlockTest.java`:41, 96, 224
- `src/test/java/diesel/LockReleaseTest.java`:81, 143, 209
- `src/test/java/diesel/LockTimeoutTest.java`:74, 121, 153
- `src/test/java/diesel/PitrTest.java`:100, 108, 112
- `src/test/java/diesel/AlterProgressTest.java`:92, 163
- `src/test/java/diesel/backup/BackupScheduleTest.java`:179, 193
- `src/test/java/diesel/BufferPoolFlusherTest.java`:41, 125
- `src/test/java/diesel/CopyAlgorithmTest.java`:89, 192
- `src/test/java/diesel/LockTimeoutConfigTest.java`:93, 161
- `src/test/java/diesel/LowContentionBenchmark.java`:78, 81
- `src/test/java/diesel/AlterDualWriteTest.java`:130
- `src/test/java/diesel/AlterRollbackTest.java`:126
- `src/test/java/diesel/AuditRetentionTest.java`:75
- `src/test/java/diesel/BackupUiTest.java`:68
- `src/test/java/diesel/CliTlsTest.java`:218
- `src/test/java/diesel/concurrency/VirtualThreadMemoryTest.java`:54
- `src/test/java/diesel/ConcurrentRefreshTest.java`:57
- `src/test/java/diesel/ExpiredCertTest.java`:194
- `src/test/java/diesel/FallbackTest.java`:158
- `src/test/java/diesel/HotStandbyTest.java`:169
- `src/test/java/diesel/InplaceTest.java`:216
- `src/test/java/diesel/LockManagerTest.java`:79
- `src/test/java/diesel/NoDeadlockTest.java`:95
- `src/test/java/diesel/NoWaitTest.java`:70
- `src/test/java/diesel/PersistFlusherTest.java`:58

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (119 проблем) пересканировать SonarQube и убедиться, что `rules=java:S2925` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 60 (часть 1/2).

---

### Промпт 36. java:S2925 — часть 2/2 — "Thread.sleep" should not be used in tests

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **59** (из 119 по правилу) |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 28 |
| Оценка усилий | Средний |
| Покрытие | 59 = 1.8% от 3,258; накопительно после промпта: 1,248 (38.3%) |
| Строка покрытия | 1,189 → 1,248 из 3,258 |

**Что не так:** Тест использует `Thread.sleep()` для синхронизации или ожидания — медленно и нестабильно.

**Как исправлять:**
1. Заменить на `Awaitility.await().atMost(...).until(...)` (уже есть в зависимостях).
2. Для координации потоков использовать `CountDownLatch`/`CyclicBarrier`/`Condition`/`LockSupport`.
3. Для бенчмарков — изолировать sleep в helper и при необходимости `@SuppressWarnings("java:S2925")` с комментарием; для тестов асинхронщины — polling через Awaitility.

**Локации (59):**
- `src/test/java/diesel/replication/raft/BaseRaftTest.java`:171, 175, 263, 273, 283, 293, 303
- `src/test/java/diesel/replication/raft/RaftElectionTest.java`:74, 122, 141, 209, 250
- `src/test/java/diesel/replication/raft/SplitBrainTest.java`:80, 126, 247, 289
- `src/test/java/diesel/replication/LogicalReplTest.java`:84, 122, 202
- `src/test/java/diesel/replication/raft/RaftQuorumTest.java`:71, 116, 191
- `src/test/java/diesel/replication/UpdateDeleteTest.java`:68, 96, 257
- `src/test/java/diesel/storage/page/CheckpointManagerTest.java`:93, 186, 232
- `src/test/java/diesel/StreamingReplTest.java`:189, 355, 367
- `src/test/java/diesel/WoundWaitTest.java`:91, 107, 133
- `src/test/java/diesel/PitrWithActiveTxTest.java`:84, 98
- `src/test/java/diesel/replication/BaseReplicationTest.java`:143, 160
- `src/test/java/diesel/storage/page/CheckpointArchivesSegmentsTest.java`:144, 177
- `src/test/java/diesel/VacuumManagerTest.java`:220, 230
- `src/test/java/diesel/VacuumTest.java`:265, 338
- `src/test/java/diesel/WALBackpressureTest.java`:159, 225
- `src/test/java/diesel/PsqlCopyTest.java`:167
- `src/test/java/diesel/ReconnectTest.java`:225
- `src/test/java/diesel/replication/ConflictTest.java`:108
- `src/test/java/diesel/RollbackTest.java`:148
- `src/test/java/diesel/SelfSignedTest.java`:156
- `src/test/java/diesel/storage/page/CheckpointDurationTest.java`:197
- `src/test/java/diesel/TombstoneTest.java`:178
- `src/test/java/diesel/tx/TwoPcTimeoutTest.java`:177
- `src/test/java/diesel/VolatileNotInlinedTest.java`:61
- `src/test/java/diesel/WaitDieTest.java`:88
- `src/test/java/diesel/wal/AsyncWALWriterTest.java`:139
- `src/test/java/diesel/wal/GroupCommitCoordinatorTest.java`:101
- `src/test/java/diesel/WALWriterThroughputTest.java`:169

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (119 проблем) пересканировать SonarQube и убедиться, что `rules=java:S2925` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 59 (часть 2/2).

---

### Промпт 37. java:S6206 — Records should be used instead of ordinary classes when representing immutable data structure

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **95** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 88 |
| Оценка усилий | Средний |
| Покрытие | 95 = 2.9% от 3,258; накопительно после промпта: 1,343 (41.2%) |
| Строка покрытия | 1,248 → 1,343 из 3,258 |

**Что не так:** Класс — неизменяемая структура данных (private final поля, конструктор, геттеры/equals/hashCode/toString), которую можно заменить `record`.

**Как исправлять:**
1. Заменить на `record Name(Type a, Type b) {}` с компактным конструктором при валидации.
2. Проверить отсутствие наследования, изменяемых полей и зависимостей от `getX()`-нейминга (в record методы называются `x()`).
3. Проверить отражение/сериализацию (Jackson, Avro, Gson) и при необходимости добавить совместимые методы.

**Локации (95):**
- `diesel/SelectQuery.java`:682, 717, 732, 747, 776, 791
- `diesel/optimizer/ColumnStatistics.java`:10, 33
- `diesel/partition/Subpartition.java`:18, 144
- `diesel/AlterTableExchangePartitionQuery.java`:11
- `diesel/benchmarks/tpch/TpcHDataset.java`:10
- `diesel/bulk/BulkLoadOptions.java`:13
- `diesel/cache/CacheKey.java`:12
- `diesel/CommitPreparedTransactionQuery.java`:6
- `diesel/concurrency/Lock.java`:11
- `diesel/concurrency/LockTimeoutManager.java`:171
- `diesel/concurrency/NestedSavepointStack.java`:163
- `diesel/concurrency/Savepoint.java`:18
- `diesel/constraint/AlterTableAddCheckConstraintQuery.java`:6
- `diesel/constraint/AlterTableAddForeignKeyQuery.java`:6
- `diesel/constraint/CheckConstraint.java`:6
- `diesel/constraint/NotNullConstraint.java`:6
- `diesel/constraint/UniqueConstraint.java`:4
- `diesel/constraint/ValidateConstraintQuery.java`:6
- `diesel/CreateExpressionIndexQuery.java`:5
- `diesel/CreateTablespaceQuery.java`:6
- `diesel/CreateTypeQuery.java`:7
- `diesel/CteQuery.java`:10
- `diesel/DropShardedTableQuery.java`:3
- `diesel/executor/vectorized/VectorizedAggregate.java`:19
- `diesel/executor/vectorized/VectorizedFilter.java`:10
- `diesel/executor/vectorized/VectorizedGroupBy.java`:15
- `diesel/fts/FtsPredicate.java`:3
- `diesel/function/DefaultArgument.java`:10
- `diesel/function/DropFunctionQuery.java`:8
- `diesel/function/FunctionCall.java`:5
- `diesel/function/NamedArgument.java`:6
- `diesel/HeuristicResolutionQuery.java`:10
- `diesel/jsonb/JsonbProjection.java`:6
- `diesel/materializedview/MaterializedViewDeltaJournal.java`:34
- `diesel/net/messages/AuthMessage.java`:22
- `diesel/net/messages/AuthResponseMessage.java`:23
- `diesel/net/messages/BatchQueryMessage.java`:22
- `diesel/net/messages/CloseCursorMessage.java`:17
- `diesel/net/messages/CloseCursorResponseMessage.java`:17
- `diesel/net/messages/ClosePreparedMessage.java`:17
- `diesel/net/messages/ClosePreparedResponseMessage.java`:17
- `diesel/net/messages/CompressionHandshakeResponseMessage.java`:19
- `diesel/net/messages/ExecutePreparedMessage.java`:24
- `diesel/net/messages/FetchCursorMessage.java`:17
- `diesel/net/messages/HealthCheckMessage.java`:17
- `diesel/net/messages/HealthCheckResponse.java`:17
- `diesel/net/messages/OpenCursorMessage.java`:17
- `diesel/net/messages/PrepareMessage.java`:17
- `diesel/net/messages/PrepareResponseMessage.java`:17
- `diesel/net/messages/QueryMessage.java`:17
- `diesel/net/messages/QueryResultMessage.java`:37
- `diesel/optimizer/ColumnFilter.java`:6
- `diesel/optimizer/JoinCostModel.java`:9
- `diesel/optimizer/PlanCacheKey.java`:6
- `diesel/optimizer/PlanDecision.java`:3
- `diesel/partition/PartitionManager.java`:385
- `diesel/PreparedTransaction.java`:9
- `diesel/PrepareTransactionQuery.java`:6
- `diesel/recovery/AnalysisResult.java`:27
- `diesel/recovery/CheckpointRecord.java`:12
- `diesel/recovery/PitrResult.java`:11
- `diesel/recovery/RecoveryResult.java`:7
- `diesel/RollbackPreparedTransactionQuery.java`:6
- `diesel/schema/SchemaVersion.java`:15
- `diesel/security/AuditRecord.java`:17
- `diesel/security/column/ColumnGrantQuery.java`:9
- `diesel/security/column/ColumnPrivilege.java`:14
- `diesel/security/column/ColumnRevokeQuery.java`:9
- `diesel/security/rls/AlterTableRlsQuery.java`:8
- `diesel/security/rls/DropPolicyQuery.java`:8
- `diesel/security/SessionToken.java`:11
- `diesel/security/tde/EncryptionPolicy.java`:12
- `diesel/security/tde/KmsTransport.java`:32
- `diesel/security/tde/VaultTransport.java`:34
- `diesel/security/User.java`:12
- `diesel/sequence/SequenceFunctionSelectQuery.java`:12
- `diesel/SetRoleQuery.java`:7
- `diesel/SetTenantQuery.java`:7
- `diesel/sharding/DistributedInsertPlanner.java`:20
- `diesel/sharding/DistributedJoinPlanner.java`:13
- `diesel/sharding/ShardPlacement.java`:6
- `diesel/storage/avro/AvroSyncMarkerManager.java`:59
- `diesel/storage/avro/SnappyOptimizedCodec.java`:488
- `diesel/storage/page/PageScrubber.java`:48
- `diesel/trigger/DropTriggerQuery.java`:8
- `diesel/view/CreateViewQuery.java`:7
- `diesel/view/DropViewQuery.java`:7
- `diesel/window/WindowSpec.java`:8

**Примеры сообщений Sonar:**
- `Refactor this class declaration to use 'record AlterTableAddCheckConstraintQuery(CheckConstraint constraint)'.` (1×)
- `Refactor this class declaration to use 'record AlterTableAddForeignKeyQuery(ForeignKeyConstraint constraint)'.` (1×)
- `Refactor this class declaration to use 'record AlterTableExchangePartitionQuery(String tableName, String partitionName, String ...)'.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (95 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6206` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 95.

---

### Промпт 38. java:S1068 — Unused "private" fields should be removed

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **91** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 38 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 91 = 2.8% от 3,258; накопительно после промпта: 1,434 (44.0%) |
| Строка покрытия | 1,343 → 1,434 из 3,258 |

**Что не так:** Приватное поле объявлено, но нигде не читается.

**Как исправлять:**
1. Удалить поле и все присваивания ему (если RHS имеет side effects — оставить вызов).
2. Если поле оставлено намеренно для будущего/сериализации — `@SuppressWarnings("unused")` + комментарий с причиной.

**Локации (91):**
- `diesel/storage/page/PageHeader.java`:42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55
- `diesel/CliRepl.java`:167, 168, 169, 170, 171, 172, 173, 174, 175, 176, 177, 178
- `diesel/backup/LogicalRestore.java`:10, 12, 13, 14, 15, 16
- `diesel/backup/LogicalDump.java`:10, 13, 14, 15
- `diesel/logging/DieselRedactionTurboFilter.java`:24, 28, 32, 36
- `diesel/QueryOptimizer.java`:61, 62, 232, 233
- `diesel/Database.java`:278, 279, 280
- `diesel/DumpAccess.java`:148, 150, 153
- `diesel/LibpqClientHandler.java`:31, 33, 34
- `diesel/QueryParser.java`:248, 250, 256
- `diesel/storage/avro/AvroBlockManager.java`:28, 33, 34
- `diesel/DatabaseServer.java`:623, 624
- `diesel/storage/avro/AvroMetrics.java`:115, 119
- `diesel/storage/page/LruEvictionPolicy.java`:32, 44
- `diesel/SyncReplicationCoordinator.java`:49, 203
- `src/test/java/diesel/replication/LogicalReplTest.java`:26, 27
- `diesel/benchmarks/tpcc/TpcCWorkload.java`:52
- `diesel/net/libpq/ScramSha256.java`:18
- `diesel/partition/PartitionManager.java`:17
- `diesel/partition/RangePartition.java`:16
- `diesel/QueryExecutor.java`:20
- `diesel/replication/raft/election/ElectionTimeout.java`:23
- `diesel/replication/ReplicationApplyPipeline.java`:25
- `diesel/storage/avro/AvroBloomFilter.java`:57
- `diesel/storage/avro/AvroBufferConfig.java`:67
- `diesel/storage/CsvRowReader.java`:51
- `diesel/storage/page/FileChannelIO.java`:30
- `diesel/storage/TsvRowReader.java`:51
- `diesel/Table.java`:489
- `diesel/wal/AsyncWALWriter.java`:57
- `diesel/wal/WALManager.java`:69
- `diesel/wal/WALWriter.java`:76
- `src/test/java/diesel/AllocationProfileTest.java`:33
- `src/test/java/diesel/ConflictDetectorCartesianBenchmarkTest.java`:17
- `src/test/java/diesel/DeadlockOverheadTest.java`:30
- `src/test/java/diesel/JsonlLoadDiagnosticsTest.java`:37
- `src/test/java/diesel/LegacyCompatTest.java`:47
- `src/test/java/diesel/ReconnectTest.java`:31

**Примеры сообщений Sonar:**
- `Remove this unused "database" private field.` (6×)
- `Remove this unused "batchSize" private field.` (2×)
- `Remove this unused "headerRead" private field.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (91 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1068` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 91.

---

### Промпт 39. java:S1168 — Empty arrays and collections should be returned instead of null

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **77** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 29 |
| Оценка усилий | Низкий |
| Покрытие | 77 = 2.4% от 3,258; накопительно после промпта: 1,511 (46.4%) |
| Строка покрытия | 1,434 → 1,511 из 3,258 |

**Что не так:** Метод возвращает `null` для массива/коллекции вместо пустой коллекции — вызовы падают на итерации.

**Как исправлять:**
1. Возвращать `Collections.emptyList()/emptyMap()/emptySet()`, `new Type[0]` или `List.of()`/`Map.of()`.
2. Если вызывающий код мутирует результат — `new ArrayList<>()`/`new HashMap<>()`.
3. Убрать лишние null-проверки у вызывающих после изменения контракта.

**Локации (77):**
- `diesel/SelectQuery.java`:3049, 4393, 4400, 4404, 4427, 4436, 4444, 4448, 4462, 4722, 4725, 4732, 4876, 4896, 4919, 4967, 5016, 5300, 5315, 5637, 6380
- `diesel/storage/avro/AvroPrimaryKeyIndex.java`:652, 674, 689, 694, 698, 704, 709
- `diesel/security/tde/WalCipher.java`:114, 118, 122, 134, 150, 158
- `diesel/types/ArrayType.java`:60, 189, 205, 309
- `diesel/cache/QueryResultCache.java`:94, 99, 104
- `diesel/QueryParser.java`:4626, 7879, 9074
- `diesel/storage/avro/AvroRowStorage.java`:113, 115, 118
- `diesel/storage/JsonlRowReader.java`:313, 320, 330
- `diesel/storage/page/SlottedPageLayout.java`:127, 131, 136
- `diesel/net/SniSelector.java`:249, 254
- `diesel/sharding/DistributedQueryPlanner.java`:201, 213
- `diesel/storage/CsvRowReader.java`:399, 551
- `diesel/storage/page/CatalogTable.java`:348, 361
- `diesel/AlterStatusQuery.java`:20
- `diesel/BTreeIndex.java`:781
- `diesel/BulkStatusQuery.java`:15
- `diesel/Database.java`:5092
- `diesel/InsertQuery.java`:305
- `diesel/partition/ListPartition.java`:58
- `diesel/security/tde/KmsMasterKeyProvider.java`:75
- `diesel/security/tde/RotatableMasterKeyProvider.java`:31
- `diesel/security/tde/VaultMasterKeyProvider.java`:71
- `diesel/sharding/ColocatedJoinChecker.java`:32
- `diesel/storage/avro/AvroArrayHandler.java`:98
- `diesel/storage/avro/AvroMapHandler.java`:102
- `diesel/storage/avro/AvroRecordHandler.java`:141
- `diesel/storage/avro/AvroSecondaryIndex.java`:302
- `diesel/storage/avro/AvroTransactionManager.java`:406
- `diesel/storage/TsvRowReader.java`:382

**Примеры сообщений Sonar:**
- `Return an empty collection instead of null.` (38×)
- `Return an empty array instead of null.` (23×)
- `Return an empty map instead of null.` (16×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (77 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1168` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 77.

---

### Промпт 40. java:S127 — "for" loop stop conditions should be invariant

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **74** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 27 |
| Оценка усилий | Низкий |
| Покрытие | 74 = 2.3% от 3,258; накопительно после промпта: 1,585 (48.6%) |
| Строка покрытия | 1,511 → 1,585 из 3,258 |

**Что не так:** Счётчик `for`-цикла изменяется внутри тела — условие завершения становится неочевидным и легко уйти в бесконечный цикл.

**Как исправлять:**
1. Ввести отдельную переменную-индекс и использовать `while`, либо управлять счётчиком только в `for`-заголовке.
2. Переписать обход через `Iterator`/`for-each`.
3. Убедиться, что семантика пропуска/перехода сохранена (тесты).

**Локации (74):**
- `diesel/QueryParser.java`:2775, 2776, 2777, 2796, 3373, 3378, 4740, 4745, 4784, 5049, 5052, 7771, 7774, 7831, 7834, 9090, 9093, 9096, 9098, 9104, 9510, 9514
- `diesel/CliRepl.java`:266, 269, 272, 278, 281, 284, 782, 798, 910, 919, 933
- `diesel/bulk/CopyDelimitedReader.java`:172, 191, 210, 214, 226
- `diesel/setop/SetOperationParser.java`:257, 262, 271, 362, 367
- `diesel/backup/DieselRestore.java`:71, 78
- `diesel/bulk/CsvBulkReader.java`:151, 172
- `diesel/expression/sql/CanonicalSqlRewriter.java`:489, 810
- `diesel/sharding/DistributedQueryPlanner.java`:257, 300
- `diesel/SqlLexer.java`:96, 99
- `diesel/storage/CsvRowReader.java`:364, 468
- `diesel/trigger/StatementTriggerExecutor.java`:76, 83
- `diesel/types/InetType.java`:153, 160
- `diesel/benchmarks/metrics/BenchmarkMetrics.java`:118
- `diesel/bulk/CopyDelimitedWriter.java`:91
- `diesel/cache/CacheInvalidator.java`:76
- `diesel/function/TableReturningFunction.java`:202
- `diesel/materializedview/QueryRewriter.java`:192
- `diesel/security/rls/RlsApplier.java`:227
- `diesel/SelectQuery.java`:5710
- `diesel/storage/avro/AvroPrimaryKeyIndex.java`:820
- `diesel/storage/TsvRowReader.java`:460
- `diesel/SubqueryParser.java`:1750
- `diesel/trigger/TriggerExecutor.java`:155
- `diesel/types/ArrayType.java`:140
- `diesel/types/EnumType.java`:62
- `diesel/view/ViewExpander.java`:87
- `diesel/view/ViewSql.java`:50

**Примеры сообщений Sonar:**
- `Refactor the code in order to not assign to this loop counter from within the loop body.` (74×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (74 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S127` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 74.

---

### Промпт 41. java:S1854 — Unused assignments should be removed

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **72** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 38 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 72 = 2.2% от 3,258; накопительно после промпта: 1,657 (50.9%) |
| Строка покрытия | 1,585 → 1,657 из 3,258 |

**Что не так:** Локальной переменной присвоено значение, которое не читается до перезаписи/выхода.

**Как исправлять:**
1. Удалить присваивание или переменную; если правая часть имеет побочный эффект — оставить только вызов.
2. Не трогать поля/мутабельные объекты с побочными эффектами (List/Map/Atomic) без анализа.

**Локации (72):**
- `src/test/java/diesel/wal/GroupCommitCoordinatorTest.java`:85, 86, 87, 88, 103, 104, 133, 134, 145
- `diesel/LibpqClientHandler.java`:230, 489, 492, 519, 522, 650
- `diesel/QueryParser.java`:2145, 5927, 6509, 6599, 8561
- `diesel/wal/WALSegment.java`:435, 756, 780, 781, 782
- `src/test/java/diesel/checksum/CRC32CThroughputTest.java`:39, 44, 126, 131
- `src/test/java/diesel/logging/DieselSamplingTurboFilterTest.java`:142, 143, 144, 145
- `diesel/partition/PartitionPruner.java`:128, 140
- `diesel/storage/avro/AvroRowStorage.java`:343, 344
- `src/test/java/diesel/AvroRestoreManagerTest.java`:298, 316
- `src/test/java/diesel/checksum/CorruptionDetectionTest.java`:50, 71
- `src/test/java/diesel/ExpiredCertTest.java`:107, 118
- `src/test/java/diesel/replication/ReplicationSlotTest.java`:98, 191
- `src/test/java/diesel/StorageArrayRepresentationTest.java`:377, 383
- `diesel/backup/DumpTool.java`:22
- `diesel/backup/RestoreTool.java`:22
- `diesel/concurrency/LockManager.java`:257
- `diesel/constraint/ConstraintValidator.java`:91
- `diesel/replication/FailoverManager.java`:200
- `diesel/SelectQuery.java`:2032
- `diesel/storage/avro/AvroTypeMapper.java`:143
- `diesel/storage/avro/SchemaEvolutionManager.java`:417
- `diesel/storage/DelimitedByteParser.java`:161
- `diesel/storage/page/PageHeader.java`:164
- `src/test/java/diesel/AdminTest.java`:151
- `src/test/java/diesel/AvroSchemaTest.java`:519
- `src/test/java/diesel/AvroTransactionManagerTest.java`:500
- `src/test/java/diesel/DefragTest.java`:207
- `src/test/java/diesel/JsonlSchemaModeTest.java`:77
- `src/test/java/diesel/net/libpq/PsqlCompatTest.java`:40
- `src/test/java/diesel/net/messages/WireProtocolSecurityTest.java`:25
- `src/test/java/diesel/PerformanceTest.java`:121
- `src/test/java/diesel/replication/raft/BaseRaftTest.java`:47
- `src/test/java/diesel/replication/raft/RaftLogPersistTest.java`:39
- `src/test/java/diesel/replication/raft/RaftQuorumTest.java`:222
- `src/test/java/diesel/replication/raft/SplitBrainTest.java`:57
- `src/test/java/diesel/storage/page/CheckpointManagerTest.java`:247
- `src/test/java/diesel/TransactionTableSnapshotTest.java`:258
- `src/test/java/diesel/WALWriterThroughputTest.java`:154

**Примеры сообщений Sonar:**
- `Remove this useless assignment to local variable "e1".` (4×)
- `Remove this useless assignment to local variable "e2".` (3×)
- `Remove this useless assignment to local variable "backup".` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (72 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1854` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 72.

---

### Промпт 42. java:S1172 — Unused method parameters should be removed

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **70** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 51 |
| Оценка усилий | Низкий |
| Покрытие | 70 = 2.1% от 3,258; накопительно после промпта: 1,727 (53.0%) |
| Строка покрытия | 1,657 → 1,727 из 3,258 |

**Что не так:** Параметр метода не используется в теле.

**Как исправлять:**
1. Удалить параметр и обновить все вызовы (IDE Change Signature / поиск вызовов).
2. Для `@Override`/интерфейсов и публичного API внешних клиентов — оставить параметр, добавить `@SuppressWarnings("java:S1172")` с комментарием.
3. Проверить рефлексию/сериализацию, завязанные на сигнатуру.

**Локации (70):**
- `diesel/QueryParser.java`:2487, 2502, 5557, 8106, 8119, 8132
- `diesel/SelectQuery.java`:1736, 1754, 3713, 4720
- `diesel/executor/vectorized/VectorizedExpression.java`:333, 354, 375
- `diesel/storage/avro/AvroSecondaryIndexManager.java`:45, 420, 553
- `diesel/benchmarks/tpch/TpcHDataGenerator.java`:158, 169
- `diesel/net/libpq/LibpqMessageDecoder.java`:170, 193
- `diesel/QuerySyntaxException.java`:4, 8
- `diesel/storage/avro/AvroQueryExecutor.java`:235, 334
- `diesel/storage/avro/AvroStatistics.java`:178, 205
- `diesel/storage/json/JsonSchemaInference.java`:224, 332
- `diesel/window/WindowFrameEvaluator.java`:122, 132
- `diesel/benchmarks/reports/BenchmarkReportGenerator.java`:59
- `diesel/bulk/CopyToExecutor.java`:62
- `diesel/checksum/ChecksummedPage.java`:134
- `diesel/concurrency/ConflictDetector.java`:187
- `diesel/concurrency/LockManager.java`:349
- `diesel/ConditionEvaluator.java`:183
- `diesel/Database.java`:8911
- `diesel/DatabaseServer.java`:633
- `diesel/expression/sql/CanonicalSqlRewriter.java`:712
- `diesel/LibpqClientHandler.java`:507
- `diesel/materializedview/QueryRewriter.java`:107
- `diesel/net/libpq/ScramSha256.java`:107
- `diesel/partition/PartitionPruner.java`:328
- `diesel/partition/PartitionPruningIntegration.java`:53
- `diesel/replication/raft/election/ElectionTimeout.java`:58
- `diesel/storage/avro/AdaptiveCompressionManager.java`:560
- `diesel/storage/avro/AvroDataFileWriter.java`:50
- `diesel/storage/avro/AvroDatePartitioner.java`:186
- `diesel/storage/avro/AvroHashPartitioner.java`:500
- `diesel/storage/avro/AvroRangePartitioner.java`:710
- `diesel/storage/avro/AvroSecondaryIndex.java`:300
- `diesel/storage/avro/BZip2Codec.java`:179
- `diesel/storage/avro/RangePartitionStrategy.java`:232
- `diesel/storage/avro/SchemaConflictResolver.java`:567
- `diesel/storage/DelimitedByteParser.java`:156
- `diesel/storage/json/GsonStreamGenerator.java`:26
- `diesel/storage/JsonlDeltaManager.java`:86
- `diesel/storage/JsonlParallelLoader.java`:193
- `diesel/storage/page/CatalogSchema.java`:656
- `diesel/SubqueryParser.java`:1336
- `diesel/UndoLog.java`:819
- `src/test/java/diesel/EnginePolicySwitchTest.java`:56
- `src/test/java/diesel/FrameTest.java`:116
- `src/test/java/diesel/GracefulShutdownTest.java`:115
- `src/test/java/diesel/logging/DieselJsonLayoutTest.java`:145
- `src/test/java/diesel/logging/DieselRedactionTurboFilterTest.java`:124
- `src/test/java/diesel/replication/raft/RaftLogPersistTest.java`:416
- `src/test/java/diesel/SnappyOptimizationBenchmark.java`:305
- `src/test/java/diesel/storage/page/O_DIRECT_Performance_Test.java`:66
- `src/test/java/diesel/TestWaitHelper.java`:26

**Примеры сообщений Sonar:**
- `Remove this unused method parameter "database".` (5×)
- `Remove this unused method parameter "tableName".` (5×)
- `Remove this unused method parameter "combinedColumnTypes".` (3×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (70 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1172` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 70.

---

### Промпт 43. java:S6213 — Restricted Identifiers should not be used as Identifiers

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **69** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 26 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 69 = 2.1% от 3,258; накопительно после промпта: 1,796 (55.1%) |
| Строка покрытия | 1,727 → 1,796 из 3,258 |

**Что не так:** В качестве имени используется restricted identifier Java (`record`, `sealed`, `permits`, `yield`, `var`).

**Как исправлять:**
1. Переименовать переменную/метод/параметр по смыслу: `record` → `avroRecord`/`logRecord`/`schemaRecord`, `sealed` → `isSealed`/`sealedFlag`, `yield` → `value`/`result`.
2. Обновить все использования в области видимости; IDE Rename безопаснее ручного поиска.

**Локации (69):**
- `diesel/UndoLog.java`:475, 501, 515, 559, 583, 613, 672, 708, 756, 819
- `diesel/materializedview/MaterializedViewDeltaJournal.java`:94, 108, 133, 150, 162, 168, 186
- `diesel/storage/page/PageCipher.java`:178, 230, 241, 266, 270, 292, 301
- `diesel/security/AuditLogger.java`:145, 273, 311, 324, 340, 354
- `diesel/security/tde/WalCipher.java`:90, 112, 152, 161
- `src/test/java/diesel/recovery/CheckpointRecordTest.java`:16, 26, 36, 201
- `diesel/bulk/CopyDelimitedReader.java`:80, 137, 182
- `diesel/bulk/CsvBulkReader.java`:65, 119, 161
- `src/test/java/diesel/storage/page/CheckpointManagerTest.java`:102, 156, 321
- `src/test/java/diesel/storage/page/CheckpointRecoveryStartsAtLastCheckpointTest.java`:96, 152, 181
- `diesel/IncrementalRefresher.java`:65, 78
- `diesel/storage/avro/AdaptiveCompressionManager.java`:144, 545
- `src/test/java/diesel/recovery/AnalysisCheckpointIsLinearTest.java`:52, 81
- `diesel/AdminUiSupport.java`:514
- `diesel/backup/BackupJob.java`:72
- `diesel/bulk/AvroBulkReader.java`:33
- `diesel/Database.java`:5044
- `diesel/DatabaseClient.java`:574
- `diesel/observability/Histogram.java`:86
- `diesel/observability/TraceStore.java`:23
- `diesel/optimizer/RuntimeStatisticsCollector.java`:46
- `diesel/QueryProfiler.java`:121
- `diesel/recovery/AnalysisPhase.java`:136
- `diesel/replication/LogicalDecoder.java`:88
- `diesel/security/tde/RotationJournal.java`:74
- `src/test/java/diesel/security/AuditLoggerTest.java`:179

**Примеры сообщений Sonar:**
- `Rename this variable to not match a restricted identifier.` (60×)
- `Rename this method to not match a restricted identifier.` (9×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (69 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6213` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 69.

---

### Промпт 44. java:S107 — Methods should not have too many parameters

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **51** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 25 |
| Оценка усилий | Средний |
| Покрытие | 51 = 1.6% от 3,258; накопительно после промпта: 1,847 (56.7%) |
| Строка покрытия | 1,796 → 1,847 из 3,258 |

**Что не так:** Метод/конструктор принимает больше 7 параметров — легко перепутать аргументы.

**Как исправлять:**
1. Сгруппировать параметры в parameter object / record-контекст (`QueryParserContext`, `TableOptions`) или Builder для конструкторов.
2. Обновить все вызовы; поведение сохранить.
3. Не смешивать рефакторинг с изменением логики.

**Локации (51):**
- `diesel/QueryParser.java`:700, 801, 898, 4853, 6043, 6653, 6674, 7168
- `diesel/CreateTableQuery.java`:81, 89, 97, 107, 119
- `diesel/Database.java`:1174, 1182, 1192, 1204
- `diesel/SelectQuery.java`:582, 638, 856, 868
- `diesel/storage/DelimitedByteParser.java`:154, 468, 561, 605
- `diesel/wal/WALConfig.java`:181, 636, 678
- `diesel/function/CreateFunctionQuery.java`:27, 34
- `diesel/function/SqlFunction.java`:43, 50
- `diesel/setop/SetOperationExecutor.java`:41, 52
- `diesel/SubqueryParser.java`:468, 783
- `diesel/constraint/ForeignKeyConstraint.java`:31
- `diesel/materializedview/QueryRewriter.java`:107
- `diesel/net/libpq/LibpqMessage.java`:283
- `diesel/optimizer/BitmapScanPath.java`:15
- `diesel/optimizer/IndexScanPath.java`:9
- `diesel/recovery/PitrResult.java`:28
- `diesel/replication/raft/RaftConfig.java`:76
- `diesel/RowVersionMeta.java`:146
- `diesel/sequence/Sequence.java`:35
- `diesel/setop/SetOperationParser.java`:448
- `diesel/storage/avro/AvroFileHeader.java`:92
- `diesel/storage/JsonlIndexManager.java`:1058
- `diesel/storage/JsonlParallelLoader.java`:355
- `diesel/storage/page/CheckpointManager.java`:75
- `diesel/window/WindowSpec.java`:22

**Примеры сообщений Sonar:**
- `Constructor has 8 parameters, which is greater than 7 authorized.` (13×)
- `Constructor has 9 parameters, which is greater than 7 authorized.` (8×)
- `Constructor has 10 parameters, which is greater than 7 authorized.` (4×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (51 проблема) пересканировать SonarQube и убедиться, что `rules=java:S107` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 51.

---

### Промпт 45. java:S1141 — Try-catch blocks should not be nested

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **38** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 21 |
| Оценка усилий | Низкий |
| Покрытие | 38 = 1.2% от 3,258; накопительно после промпта: 1,885 (57.9%) |
| Строка покрытия | 1,847 → 1,885 из 3,258 |

**Что не так:** Вложенные `try/catch` усложняют обработку ошибок и скрывают реальные причины.

**Как исправлять:**
1. Вынести внутренний `try` в отдельный приватный метод.
2. Если оба `try` ловят разные исключения с одинаковой обработкой — объединить в multi-catch `catch (A | B e)`.

**Локации (38):**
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
- `diesel/DatabaseClient.java`:630
- `diesel/storage/AtomicFileWriter.java`:217
- `diesel/storage/avro/AvroPrimaryKeyIndex.java`:678
- `diesel/storage/avro/AvroRangePartitioner.java`:571
- `diesel/storage/avro/AvroRecoveryManager.java`:266
- `diesel/storage/page/BufferPoolFlusher.java`:292
- `diesel/storage/page/CheckpointManager.java`:427
- `diesel/storage/page/PageScrubber.java`:266
- `diesel/wal/CommitPayload.java`:159
- `diesel/wal/WALArchiver.java`:349
- `diesel/wal/WALSegment.java`:786

**Примеры сообщений Sonar:**
- `Extract this nested try block into a separate method.` (38×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (38 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1141` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 38.

---

### Промпт 46. java:S3358 — Ternary operators should not be nested

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **38** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 13 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 38 = 1.2% от 3,258; накопительно после промпта: 1,923 (59.0%) |
| Строка покрытия | 1,885 → 1,923 из 3,258 |

**Что не так:** Вложенные тернарные операторы трудно читать.

**Как исправлять:**
1. Развернуть в `if/else` (или `switch`-выражение) либо вынести в отдельную переменную/метод с осмысленным именем.
2. Сохранить ленивость вычислений (не вычислять лишние ветки).

**Локации (38):**
- `diesel/QueryParser.java`:642, 2211, 5354, 5704, 5720, 6142, 6282, 6461, 7391, 9231
- `diesel/Database.java`:4397, 5845, 5846, 5847, 5849, 5850, 5851, 5852, 5853
- `diesel/SelectQuery.java`:1566, 5973, 5977, 5981
- `diesel/sharding/DistributedJoinPlanner.java`:94, 96, 97
- `diesel/executor/vectorized/VectorizedAggregate.java`:30, 243
- `diesel/CopyQuery.java`:34
- `diesel/setop/SetOperationExecutor.java`:142
- `diesel/storage/avro/AvroTransactionManager.java`:619
- `diesel/SubqueryParser.java`:1902
- `diesel/types/BitType.java`:28
- `diesel/types/InetType.java`:114
- `diesel/UpdateQuery.java`:480
- `diesel/window/WindowSpec.java`:89

**Примеры сообщений Sonar:**
- `Extract this nested ternary operation into an independent statement.` (38×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (38 проблем) пересканировать SonarQube и убедиться, что `rules=java:S3358` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 38.

---

### Промпт 47. java:S5843 — Regular expressions should not be too complicated

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **37** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 10 |
| Оценка усилий | Средний |
| Покрытие | 37 = 1.1% от 3,258; накопительно после промпта: 1,960 (60.2%) |
| Строка покрытия | 1,923 → 1,960 из 3,258 |

**Что не так:** Сложность регулярного выражения выше 20 — тяжело читать и сопровождать, риск ReDoS.

**Как исправлять:**
1. Разбить шаблон на именованные константы-фрагменты (`Pattern.compile(PART1 + PART2 + ...)`).
2. Упростить чередования/группы, использовать possessive/atomic квантификаторы, избегать лишних lookaround.
3. Покрыть тестами позитивные/негативные примеры.

**Локации (37):**
- `diesel/QueryParser.java`:129, 135, 170, 175, 180, 183, 188, 223, 237, 239, 286, 304, 336, 340, 346, 359, 371, 373, 375, 378, 382, 404, 408, 3278, 3289, 3791
- `diesel/Database.java`:7123, 7127
- `diesel/SubqueryResolver.java`:162, 264
- `diesel/CreateAvroIndexQuery.java`:15
- `diesel/expression/sql/CanonicalSqlRewriter.java`:18
- `diesel/optimizer/SubqueryUnnester.java`:10
- `diesel/sharding/ColocatedJoinChecker.java`:9
- `diesel/sharding/DistributedAggregate.java`:15
- `diesel/SubqueryParser.java`:146
- `diesel/types/IntervalType.java`:22

**Примеры сообщений Sonar:**
- `Simplify this regular expression to reduce its complexity from 21 to the 20 allowed.` (5×)
- `Simplify this regular expression to reduce its complexity from 34 to the 20 allowed.` (3×)
- `Simplify this regular expression to reduce its complexity from 22 to the 20 allowed.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (37 проблем) пересканировать SonarQube и убедиться, что `rules=java:S5843` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 37.

---

### Промпт 48. java:S1117 — Local variables should not shadow class fields

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **35** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 17 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 35 = 1.1% от 3,258; накопительно после промпта: 1,995 (61.2%) |
| Строка покрытия | 1,960 → 1,995 из 3,258 |

**Что не так:** Локальная переменная/параметр перекрывает поле класса — легко случайно обратиться не к тому.

**Как исправлять:**
1. Переименовать локальную переменную (`tables` → `localTables`) или использовать `this.tables` для поля.
2. Проверить все использования в методе.

**Локации (35):**
- `diesel/Table.java`:1329, 1930, 1998, 2001, 2015, 2881, 3854, 3888
- `diesel/Database.java`:2056, 2163, 6160, 6598, 6684, 7377
- `diesel/BTreeIndex.java`:699, 714, 729
- `diesel/LibpqClientHandler.java`:176, 177
- `diesel/SelectQuery.java`:2208, 6209
- `diesel/storage/JsonlSchemaManager.java`:512, 578
- `src/test/java/diesel/CsvTsvHeaderMappingTest.java`:186, 330
- `diesel/cte/CommonTableExpression.java`:93
- `diesel/observability/AdminApiHandler.java`:60
- `diesel/storage/avro/AvroSecondaryIndexManager.java`:465
- `diesel/storage/CsvRowReader.java`:115
- `diesel/storage/JsonlRowReader.java`:599
- `diesel/storage/TsvRowReader.java`:113
- `src/test/java/diesel/logging/DieselSamplingTurboFilterTest.java`:131
- `src/test/java/diesel/MvccDeleteTest.java`:36
- `src/test/java/diesel/MvccUpdateTest.java`:35
- `src/test/java/diesel/RotationTest.java`:292

**Примеры сообщений Sonar:**
- `Rename "tables" which hides the field declared at line 241.` (5×)
- `Rename "columns" which hides the field declared at line 184.` (3×)
- `Rename "name" which hides the field declared at line 183.` (3×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (35 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1117` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 35.

---

### Промпт 49. java:S112 — Generic exceptions should never be thrown

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **32** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 22 |
| Оценка усилий | Низкий |
| Покрытие | 32 = 1.0% от 3,258; накопительно после промпта: 2,027 (62.2%) |
| Строка покрытия | 1,995 → 2,027 из 3,258 |

**Что не так:** Бросается `RuntimeException`/`Exception`/`Throwable` вместо предметного исключения.

**Как исправлять:**
1. Заменить на доменное исключение (`QuerySyntaxException`, `DieselException`, `IllegalArgumentException`) с сообщением и cause.
2. Сохранить текст сообщения для обратной совместимости тестов.

**Локации (32):**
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
- `diesel/replication/raft/LogSegment.java`:299
- `diesel/replication/raft/RaftState.java`:62
- `diesel/replication/ReplicationApplyPipeline.java`:365
- `diesel/storage/avro/AvroDatePartitioner.java`:194
- `diesel/storage/avro/AvroHashPartitioner.java`:508
- `diesel/storage/avro/AvroRangePartitioner.java`:718
- `diesel/storage/avro/AvroTransactionManager.java`:187
- `diesel/storage/avro/RangePartitionStrategy.java`:240
- `diesel/storage/tablespace/Tablespace.java`:42
- `diesel/Table.java`:5867
- `diesel/Transaction.java`:145
- `diesel/wal/WALWriter.java`:197

**Примеры сообщений Sonar:**
- `Define and throw a dedicated exception instead of using a generic one.` (32×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (32 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S112` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 32.

---

### Промпт 50. java:S2259 — Null pointers should not be dereferenced

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **31** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 16 |
| Оценка усилий | Низкий |
| Покрытие | 31 = 1.0% от 3,258; накопительно после промпта: 2,058 (63.2%) |
| Строка покрытия | 2,027 → 2,058 из 3,258 |

**Что не так:** Значение может быть `null`, а код разыменовывает его — возможен `NullPointerException`.

**Как исправлять:**
1. Добавить явную проверку `if (x == null) ...` / `Objects.requireNonNull(x, "msg")` / ранний возврат.
2. Для `Optional`-источников — `orElseThrow(...)`; для методов, возвращающих nullable-коллекции — исправить по S1168.
3. Проверить контракт вызываемого метода (может ли реально вернуть null) и добавить тест.

**Локации (31):**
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
- `diesel/jsonb/JsonbGinIndex.java`:123
- `diesel/optimizer/RuntimeStatisticsCollector.java`:142
- `diesel/security/column/MaskingPolicy.java`:60
- `diesel/SelectQuery.java`:6899
- `diesel/storage/JsonlSchemaManager.java`:665
- `diesel/Table.java`:303

**Примеры сообщений Sonar:**
- `A "NullPointerException" could be thrown; "table" is nullable here.` (4×)
- `A "NullPointerException" could be thrown; "text()" can return null.` (4×)
- `"NullPointerException" will be thrown when invoking method "value()".` (3×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (31 проблема) пересканировать SonarQube и убедиться, что `rules=java:S2259` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 31.

---

### Промпт 51. java:S1144 — Unused "private" methods should be removed

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **26** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 16 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 26 = 0.8% от 3,258; накопительно после промпта: 2,084 (64.0%) |
| Строка покрытия | 2,058 → 2,084 из 3,258 |

**Что не так:** Приватный метод/конструктор нигде не вызывается.

**Как исправлять:**
1. Удалить метод и его импорты, если он не используется.
2. Если нужен для рефлексии/будущего — `@SuppressWarnings("unused")` + комментарий.

**Локации (26):**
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
- `src/test/java/diesel/logging/DieselRedactionTurboFilterTest.java`:124
- `src/test/java/diesel/recovery/UndoPhaseDescendingIterationTest.java`:95
- `src/test/java/diesel/replication/LogicalReplTest.java`:128
- `src/test/java/diesel/TupleVisibilityTest.java`:39
- `src/test/java/diesel/WALBackpressureTest.java`:239
- `src/test/java/diesel/WALWriterTest.java`:209

**Примеры сообщений Sonar:**
- `Remove this unused private "InsertQuery" constructor.` (2×)
- `Remove this unused private "appendInsert" method.` (1×)
- `Remove this unused private "canUseSpecializedHashJoinForOrConditions" method.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (26 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1144` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 26.

---

### Промпт 52. java:S125 — Sections of code should not be commented out

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **26** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 22 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 26 = 0.8% от 3,258; накопительно после промпта: 2,110 (64.8%) |
| Строка покрытия | 2,084 → 2,110 из 3,258 |

**Что не так:** Закомментированный фрагмент кода засоряет файл.

**Как исправлять:**
1. Удалить закомментированный код (история доступна в git).
2. Если это пояснение/пример — переоформить как обычный комментарий или Javadoc.

**Локации (26):**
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
- `src/test/java/diesel/DefragTest.java`:275
- `src/test/java/diesel/FlusherTest.java`:84
- `src/test/java/diesel/logging/DieselAsyncAppenderTest.java`:298
- `src/test/java/diesel/optimizer/EnableCboTest.java`:38
- `src/test/java/diesel/recovery/AnalysisCheckpointIsLinearTest.java`:101
- `src/test/java/diesel/RowIdStabilityTest.java`:223
- `src/test/java/diesel/SchemaEvolutionTest.java`:96
- `src/test/java/diesel/SnapshotReadBenchmarkTest.java`:50
- `src/test/java/diesel/storage/avro/AvroShiftPositionsIsOAffectedTest.java`:115
- `src/test/java/diesel/StorageBulkUpdateTest.java`:172
- `src/test/java/diesel/TombstoneTest.java`:112
- `src/test/java/diesel/WaitForGraphTest.java`:104

**Примеры сообщений Sonar:**
- `This block of commented-out lines of code should be removed.` (26×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (26 проблем) пересканировать SonarQube и убедиться, что `rules=java:S125` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 26.

---

### Промпт 53. java:S6397 — Character classes in regular expressions should not contain only one character

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **24** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 24 = 0.7% от 3,258; накопительно после промпта: 2,134 (65.5%) |
| Строка покрытия | 2,110 → 2,134 из 3,258 |

**Что не так:** Класс из одного символа `[x]` избыточен (или маскирует ошибку экранирования).

**Как исправлять:**
1. Заменить `[x]` на `x`, `[.]` на `\.`, `[$]` на `\$` и т.п.
2. Проверить тесты regex после замены.

**Локации (24):**
- `diesel/QueryParser.java`:287, 328, 336, 365, 371, 373
- `diesel/types/TypeOperatorSql.java`:11, 30, 33, 35

**Примеры сообщений Sonar:**
- `Replace this character class by the character itself.` (24×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (24 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S6397` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 24.

---

### Промпт 54. java:S5998 — Regular expressions should not overflow the stack

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **21** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 7 |
| Оценка усилий | Средний |
| Покрытие | 21 = 0.6% от 3,258; накопительно после промпта: 2,155 (66.1%) |
| Строка покрытия | 2,134 → 2,155 из 3,258 |

**Что не так:** Вложенные/неограниченные квантификаторы приводят к переполнению стека или катастрофическому бэктрекингу на длинных входах.

**Как исправлять:**
1. Заменить вложенные квантификаторы на possessive/atomic (`++`, `*+`, `(?>)`) или переписать на однопроходный сканер.
2. Разбить сложный шаблон на шаги/ограничить вход.
3. Добавить тест с длинной строкой (например 10k+ символов).

**Локации (21):**
- `diesel/QueryParser.java`:237, 253, 273, 378
- `diesel/array/ArraySql.java`:12
- `diesel/expression/sql/CanonicalSqlRewriter.java`:18
- `diesel/jsonb/JsonbSql.java`:12
- `diesel/partition/PartitionPruningIntegration.java`:222
- `diesel/sharding/DistributedQueryPlanner.java`:14
- `diesel/types/TypeOperatorSql.java`:10

**Примеры сообщений Sonar:**
- `Refactor this repetition that can lead to a stack overflow for large inputs.` (21×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (21 проблема) пересканировать SonarQube и убедиться, что `rules=java:S5998` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 21.

---

### Промпт 55. java:S6885 — Use built-in "Math.clamp" methods

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **20** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 11 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 20 = 0.6% от 3,258; накопительно после промпта: 2,175 (66.8%) |
| Строка покрытия | 2,155 → 2,175 из 3,258 |

**Что не так:** Ручной clamp через `Math.max(min, Math.min(v, max))` (Java 21).

**Как исправлять:**
1. Заменить на `Math.clamp(value, min, max)` (и `Math.clamp(long, long, long)`/`float`/`double` по типу).
2. Убедиться, что `min <= max` и семантика границ совпадает.

**Локации (20):**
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
- `diesel/security/tde/WalCipher.java`:69

**Примеры сообщений Sonar:**
- `Use "Math.clamp" instead of "Math.min" or "Math.max".` (20×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (20 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6885` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 20.

---

### Промпт 56. java:S6126 — String multiline concatenation should be replaced with Text Blocks

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **19** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 11 |
| Оценка усилий | Низкий |
| Покрытие | 19 = 0.6% от 3,258; накопительно после промпта: 2,194 (67.3%) |
| Строка покрытия | 2,175 → 2,194 из 3,258 |

**Что не так:** Многострочная склейка строк через `+` заменяется text block.

**Как исправлять:**
1. Переписать в `"""..."""`, сохранив переводы строк и отступы (использовать `\` для trim или `stripIndent`).
2. Проверить тесты сравнения строк.

**Локации (19):**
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
- `src/test/java/diesel/JsonStreamAbstractionTest.java`:99

**Примеры сообщений Sonar:**
- `Replace this String concatenation with Text block.` (19×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (19 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6126` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 19.

---

### Промпт 57. java:S6880 — Use switch instead of if-else chain to compare a variable against multiple cases

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **18** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 17 |
| Оценка усилий | Низкий |
| Покрытие | 18 = 0.6% от 3,258; накопительно после промпта: 2,212 (67.9%) |
| Строка покрытия | 2,194 → 2,212 из 3,258 |

**Что не так:** Длинная цепочка `if/else if` сравнивает одну переменную с константами — читабельнее `switch`.

**Как исправлять:**
1. Заменить на `switch`-выражение/оператор; для `String` учесть null (switch бросает NPE).
2. Сохранить порядок проверок и обработку default.

**Локации (18):**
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
- `diesel/storage/avro/AvroCompressionConfig.java`:145
- `diesel/storage/avro/AvroDatePartitioner.java`:99
- `diesel/storage/avro/AvroQueryExecutor.java`:254
- `diesel/storage/CsvRowWriter.java`:119
- `diesel/storage/json/JsonTypeMapper.java`:116
- `diesel/storage/TsvRowWriter.java`:131
- `diesel/wal/WALSegment.java`:176

**Примеры сообщений Sonar:**
- `Replace the chain of if/else with a switch expression.` (18×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (18 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6880` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 18.

---

### Промпт 58. java:S108 — Nested blocks of code should not be left empty

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **17** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 13 |
| Оценка усилий | Низкий |
| Покрытие | 17 = 0.5% от 3,258; накопительно после промпта: 2,229 (68.4%) |
| Строка покрытия | 2,212 → 2,229 из 3,258 |

**Что не так:** Пустой блок (`catch`, `finally`, `if`, `synchronized`) без объяснения.

**Как исправлять:**
1. Удалить блок, залогировать ошибку или пробросить исключение.
2. Если блок намеренно пуст — добавить комментарий `// intentionally empty: reason`.

**Локации (17):**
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
- `src/test/java/diesel/partition/DefaultPartitionTest.java`:55
- `src/test/java/diesel/partition/PartitionCreateTest.java`:63
- `src/test/java/diesel/partition/PartitionInsertTest.java`:53

**Примеры сообщений Sonar:**
- `Either remove or fill this block of code.` (17×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (17 проблем) пересканировать SonarQube и убедиться, что `rules=java:S108` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 17.

---

### Промпт 59. java:S6355 — Deprecated annotations should include explanations

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **16** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 4 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 16 = 0.5% от 3,258; накопительно после промпта: 2,245 (68.9%) |
| Строка покрытия | 2,229 → 2,245 из 3,258 |

**Что не так:** Аннотация `@Deprecated` без `since`/`forRemoval` — непонятно, когда и зачем помечен код.

**Как исправлять:**
1. Указать `@Deprecated(since = "x.y.z", forRemoval = true|false)` и, при необходимости, добавить Javadoc `@deprecated <причина и замена>`.

**Локации (16):**
- `diesel/storage/CsvRowStorage.java`:434, 443, 453, 463, 473
- `diesel/storage/DelimitedIndexManager.java`:773, 798, 813, 823, 833
- `diesel/storage/TsvRowStorage.java`:407, 416, 426, 436, 446
- `diesel/partition/PartitionManager.java`:151

**Примеры сообщений Sonar:**
- `Add 'since' and/or 'forRemoval' arguments to the @Deprecated annotation.` (16×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (16 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6355` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 16.

---

### Промпт 60. java:S6204 — "Stream.toList()" method should be used instead of "collectors" when unmodifiable list needed

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **15** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 9 |
| Оценка усилий | Низкий |
| Покрытие | 15 = 0.5% от 3,258; накопительно после промпта: 2,260 (69.4%) |
| Строка покрытия | 2,245 → 2,260 из 3,258 |

**Что не так:** `stream().collect(Collectors.toList())` вместо более простого `stream().toList()`.

**Как исправлять:**
1. Заменить на `.toList()` (Java 16+), если не требуется изменяемый список.
2. Если результат потом мутируется — оставить `Collectors.toCollection(ArrayList::new)` и добавить комментарий/подавление.

**Локации (15):**
- `diesel/SelectQuery.java`:2316, 2448, 3316, 3414, 3838
- `diesel/QueryParser.java`:7640, 7710, 8759
- `diesel/BTreeIndex.java`:759
- `diesel/DeleteQuery.java`:297
- `diesel/SubqueryParser.java`:1381
- `diesel/UpdateQuery.java`:475
- `diesel/wal/WALManager.java`:178
- `src/test/java/diesel/ComplexChainTest.java`:92
- `src/test/java/diesel/wal/WALCrashRecoveryTest.java`:71

**Примеры сообщений Sonar:**
- `Replace this usage of 'Stream.collect(Collectors.toList())' with 'Stream.toList()' and ensure that the list is unmodified.` (15×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (15 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6204` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 15.

---

### Промпт 61. java:S1118 — Utility classes should not have public constructors

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **14** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 14 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 14 = 0.4% от 3,258; накопительно после промпта: 2,274 (69.8%) |
| Строка покрытия | 2,260 → 2,274 из 3,258 |

**Что не так:** У служебного класса (только статические методы) неявный или публичный конструктор.

**Как исправлять:**
1. Добавить `private ClassName() {}` (при необходимости комментарий/`throw`).
2. Пометить класс `final`, чтобы нельзя было наследовать.

**Локации (14):**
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

**Примеры сообщений Sonar:**
- `Add a private constructor to hide the implicit public one.` (13×)
- `Hide this public constructor.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (14 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1118` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 14.

---

### Промпт 62. java:S5164 — "ThreadLocal" variables should be cleaned up when no longer used

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **12** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 7 |
| Оценка усилий | Низкий |
| Покрытие | 12 = 0.4% от 3,258; накопительно после промпта: 2,286 (70.2%) |
| Строка покрытия | 2,274 → 2,286 из 3,258 |

**Что не так:** `ThreadLocal` не очищается через `remove()` — в пулах потоков значение «протекает» между задачами.

**Как исправлять:**
1. В `finally` вызывать `threadLocal.remove()` после использования.
2. Для долгоживущих потоков — периодическая очистка/контроль размера.

**Локации (12):**
- `diesel/CurrentUserContext.java`:14, 15, 16
- `diesel/Database.java`:350, 351, 354
- `diesel/optimizer/RuntimeStatisticsCollector.java`:31, 32
- `diesel/BenchmarkSupport.java`:6
- `diesel/security/tde/TdeCipher.java`:28
- `diesel/SelectQuery.java`:458
- `diesel/SequenceManager.java`:18

**Примеры сообщений Sonar:**
- `Call "remove()" on "ACTIVE_ROLE".` (1×)
- `Call "remove()" on "ACTIVE".` (1×)
- `Call "remove()" on "AUDIT_INNER".` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (12 проблем) пересканировать SonarQube и убедиться, что `rules=java:S5164` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 12.

---

### Промпт 63. java:S6485 — Hash-based collections with known capacity should be initialized with the proper related static method

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **12** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 10 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 12 = 0.4% от 3,258; накопительно после промпта: 2,298 (70.5%) |
| Строка покрытия | 2,286 → 2,298 из 3,258 |

**Что не так:** `new HashMap<>(capacity)` без нормализации к мощности — перерасход памяти.

**Как исправлять:**
1. Заменить на `HashMap.newHashMap(capacity)`, `LinkedHashMap.newLinkedHashMap`, `HashSet.newHashSet`, `ConcurrentHashMap.newKeySet` (Java 19+).
2. Убедиться, что семантика capacity не важна вызывающему.

**Локации (12):**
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

**Примеры сообщений Sonar:**
- `Replace this call to the constructor with the better suited static method LinkedHashMap.newLinkedHashMap(int numMappings)` (6×)
- `Replace this call to the constructor with the better suited static method HashMap.newHashMap(int numMappings)` (3×)
- `Replace this call to the constructor with the better suited static method LinkedHashSet.newLinkedHashSet(int numMappings)` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (12 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6485` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 12.

---

### Промпт 64. java:S6218 — Equals method should be overridden in records containing array fields

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **11** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 8 |
| Оценка усилий | Низкий |
| Покрытие | 11 = 0.3% от 3,258; накопительно после промпта: 2,309 (70.9%) |
| Строка покрытия | 2,298 → 2,309 из 3,258 |

**Что не так:** Record с массивными полями использует ссылочное сравнение массивов в сгенерированных `equals`/`hashCode`/`toString`.

**Как исправлять:**
1. Переопределить `equals`, `hashCode`, `toString` с `Arrays.equals`/`Arrays.hashCode`/`Arrays.toString`.
2. Либо заменить массив на неизменяемый `List`/`ByteBuffer`/`String`.

**Локации (11):**
- `diesel/storage/avro/AvroSyncMarkerManager.java`:90, 129, 352
- `diesel/replication/ReplicationWire.java`:87, 203
- `diesel/net/WireProtocol.java`:79
- `diesel/storage/avro/AvroDataFileReader.java`:202
- `diesel/storage/avro/AvroInputFormatCompat.java`:147
- `diesel/storage/JsonlDeltaManager.java`:71
- `diesel/wal/GroupCommitCoordinator.java`:467
- `diesel/wal/WALWriteRequest.java`:10

**Примеры сообщений Sonar:**
- `Override equals, hashCode and toString to consider array's content in the method` (11×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (11 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6218` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 11.

---

### Промпт 65. java:S6395 — Non-capturing groups without quantifier should not be used

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **10** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 10 = 0.3% от 3,258; накопительно после промпта: 2,319 (71.2%) |
| Строка покрытия | 2,309 → 2,319 из 3,258 |

**Что не так:** Группа `(?:...)` без квантификатора не влияет на приоритет и только загромождает regex.

**Как исправлять:**
1. Убрать лишние `(?:` `)`, если группировка не нужна для квантификатора/чередования.

**Локации (10):**
- `diesel/QueryParser.java`:184, 186
- `diesel/SubqueryParser.java`:823, 831
- `diesel/types/TypeOperatorSql.java`:10

**Примеры сообщений Sonar:**
- `Unwrap this unnecessarily grouped subpattern.` (10×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (10 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6395` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 10.

---

### Промпт 66. java:S2142 — "InterruptedException" and "ThreadDeath" should not be ignored

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **9** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 9 = 0.3% от 3,258; накопительно после промпта: 2,328 (71.5%) |
| Строка покрытия | 2,319 → 2,328 из 3,258 |

**Что не так:** Пойман `InterruptedException`, но флаг прерывания не восстановлен и исключение проглочено.

**Как исправлять:**
1. Либо пробросить исключение выше, либо восстановить флаг `Thread.currentThread().interrupt();` и корректно завершить работу.
2. Для отменяемых задач — проверить interrupt-флаг в цикле.

**Локации (9):**
- `diesel/Database.java`:3448, 3526, 3565, 3792, 3834, 3879, 3906, 4611, 8389

**Примеры сообщений Sonar:**
- `Either re-interrupt this method or rethrow the "InterruptedException" that can be caught here.` (9×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (9 проблем) пересканировать SonarQube и убедиться, что `rules=java:S2142` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 9.

---

### Промпт 67. java:S5860 — Names of regular expressions named groups should be used

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **9** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 9 = 0.3% от 3,258; накопительно после промпта: 2,337 (71.7%) |
| Строка покрытия | 2,328 → 2,337 из 3,258 |

**Что не так:** Группа названа `(?<name>...)`, но именованное обращение `group("name")` не используется.

**Как исправлять:**
1. Использовать `matcher.group("name")` в коде либо убрать имя и использовать нумерованные группы.

**Локации (9):**
- `diesel/QueryParser.java`:3231, 3242, 3248, 3262, 3266, 3270, 3275, 3279, 3284

**Примеры сообщений Sonar:**
- `Use the named groups of this regex or remove the names.` (9×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (9 проблем) пересканировать SonarQube и убедиться, что `rules=java:S5860` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 9.

---

### Промпт 68. java:S1181 — Throwable and Error should not be caught

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **8** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 6 |
| Оценка усилий | Низкий |
| Покрытие | 8 = 0.2% от 3,258; накопительно после промпта: 2,345 (72.0%) |
| Строка покрытия | 2,337 → 2,345 из 3,258 |

**Что не так:** `catch (Throwable)` / `catch (Error)` перехватывает фатальные ошибки JVM (OOM, StackOverflow) и маскирует их.

**Как исправлять:**
1. Ловить конкретные `Exception`/`RuntimeException`; для очистки ресурсов использовать `finally`/try-with-resources.
2. Если нужен последний рубеж в главном потоке — залогировать и перебросить `Error`.

**Локации (8):**
- `diesel/wal/WALWriter.java`:267, 287, 337
- `diesel/AlterTableCopyAlgorithm.java`:160
- `diesel/backup/BackupScheduler.java`:151
- `diesel/concurrency/VirtualThreadScheduler.java`:78
- `diesel/PersistFlusher.java`:111
- `diesel/VacuumManager.java`:374

**Примеры сообщений Sonar:**
- `Catch Exception instead of Throwable.` (7×)
- `Catch Exception instead of Error.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (8 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1181` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 8.

---

### Промпт 69. java:S3011 — Reflection should not be used to increase accessibility of classes, methods, or fields

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **8** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 8 |
| Оценка усилий | Средний |
| Покрытие | 8 = 0.2% от 3,258; накопительно после промпта: 2,353 (72.2%) |
| Строка покрытия | 2,345 → 2,353 из 3,258 |

**Что не так:** `setAccessible(true)` обходит инкапсуляцию и ломается на JPMS/новых JDK.

**Как исправлять:**
1. Использовать публичный API/конструктор/фабрику.
2. Если рефлексия неизбежна (тесты/сериализация/legacy) — ограничить её и добавить `@SuppressWarnings("java:S3011")` с комментарием.

**Локации (8):**
- `diesel/logging/DieselLogConfig.java`:181
- `diesel/storage/avro/AvroDataFileReader.java`:716
- `diesel/storage/avro/AvroDataFileWriter.java`:246
- `diesel/storage/avro/AvroDatePartitioner.java`:190
- `diesel/storage/avro/AvroHashPartitioner.java`:504
- `diesel/storage/avro/AvroIntegrityChecker.java`:961
- `diesel/storage/avro/AvroRangePartitioner.java`:714
- `diesel/storage/avro/RangePartitionStrategy.java`:236

**Примеры сообщений Sonar:**
- `This accessibility update should be removed.` (8×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (8 проблем) пересканировать SonarQube и убедиться, что `rules=java:S3011` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 8.

---

### Промпт 70. java:S1066 — Mergeable "if" statements should be combined

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **7** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 6 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 7 = 0.2% от 3,258; накопительно после промпта: 2,360 (72.4%) |
| Строка покрытия | 2,353 → 2,360 из 3,258 |

**Что не так:** Два вложенных `if` без `else` между ними можно объединить в одно условие.

**Как исправлять:**
1. Заменить `if (a) { if (b) { ... } }` на `if (a && b) { ... }`, если вычисление `b` безопасно при ложном `a` (нет side effects/NPE).
2. Если `b` дорогое или может упасть при ложном `a` — оставить вложенность и добавить комментарий.

**Локации (7):**
- `src/test/java/diesel/replication/BaseReplicationTest.java`:274, 328
- `diesel/concurrency/LockManager.java`:354
- `diesel/expression/sql/CanonicalSqlRewriter.java`:797
- `diesel/replication/raft/RaftNode.java`:303
- `diesel/SelectQuery.java`:3661
- `diesel/Table.java`:2325

**Примеры сообщений Sonar:**
- `Merge this if statement with the enclosing one.` (7×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (7 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1066` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 7.

---

### Промпт 71. java:S1171 — Only static class initializers should be used

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **7** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий |
| Покрытие | 7 = 0.2% от 3,258; накопительно после промпта: 2,367 (72.7%) |
| Строка покрытия | 2,360 → 2,367 из 3,258 |

**Что не так:** Нестатический инициализационный блок `{ ... }` вместо конструктора/инициализации полей.

**Как исправлять:**
1. Перенести содержимое в конструктор или в инициализаторы полей; в крайнем случае — в приватный метод, вызываемый из конструкторов.
2. Сохранить порядок инициализации.

**Локации (7):**
- `diesel/Table.java`:593, 676, 685, 2233, 2526, 4515
- `diesel/schema/SchemaVersionRegistry.java`:225

**Примеры сообщений Sonar:**
- `Move the contents of this initializer to a standard constructor or to field initializers.` (7×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (7 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1171` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 7.

---

### Промпт 72. java:S2864 — "entrySet()" should be iterated when both the key and value are needed

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **7** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 5 |
| Оценка усилий | Низкий |
| Покрытие | 7 = 0.2% от 3,258; накопительно после промпта: 2,374 (72.9%) |
| Строка покрытия | 2,367 → 2,374 из 3,258 |

**Что не так:** Итерация по `keySet()` с последующим `map.get(key)` неэффективна и многословна.

**Как исправлять:**
1. Итерироваться по `map.entrySet()` и брать `entry.getKey()`/`entry.getValue()`.
2. Если нужна только проверка ключа — оставить `keySet()`/`containsKey`.

**Локации (7):**
- `diesel/optimizer/PlanFeedbackStore.java`:200, 210
- `diesel/storage/avro/AvroTransactionManager.java`:482, 511
- `diesel/concurrency/WaitForGraph.java`:68
- `diesel/Database.java`:4925
- `diesel/storage/avro/AvroDataValidator.java`:273

**Примеры сообщений Sonar:**
- `Iterate over the "entrySet" instead of the "keySet".` (7×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (7 проблем) пересканировать SonarQube и убедиться, что `rules=java:S2864` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 7.

---

### Промпт 73. java:S3740 — Raw types should not be used

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **6** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 4 |
| Оценка усилий | Низкий |
| Покрытие | 6 = 0.2% от 3,258; накопительно после промпта: 2,380 (73.1%) |
| Строка покрытия | 2,374 → 2,380 из 3,258 |

**Что не так:** Используется raw-тип (`List`, `Map`) без параметров типа — теряется типобезопасность.

**Как исправлять:**
1. Добавить параметры типа (`List<String>`, `Map<String, Object>`); для точек входа — `@SuppressWarnings("rawtypes")` с обоснованием.
2. Проверить непроверяемые приведения.

**Локации (6):**
- `diesel/CompositeBTreeIndex.java`:57, 150
- `diesel/BTreeClusteredIndex.java`:491
- `diesel/BTreeIndex.java`:479
- `diesel/Table.java`:1700

**Примеры сообщений Sonar:**
- `Provide the parametrized type for this generic.` (6×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (6 проблем) пересканировать SonarQube и убедиться, что `rules=java:S3740` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 6.

---

### Промпт 74. java:S6916 — Use when instead of a single if inside a pattern match body

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **6** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий |
| Покрытие | 6 = 0.2% от 3,258; накопительно после промпта: 2,386 (73.2%) |
| Строка покрытия | 2,380 → 2,386 из 3,258 |

**Что не так:** Внутри `case`/`instanceof` с паттерном единственный `if` — в Java 21 доступен guard `when`.

**Как исправлять:**
1. Заменить на `case Foo f when (cond) -> ...` или `if (o instanceof Foo f && cond)`.
2. Проверить порядок case-веток.

**Локации (6):**
- `diesel/storage/page/CatalogSchema.java`:567, 572, 577
- `diesel/storage/json/JsonSchemaInference.java`:169, 174
- `diesel/fts/RelevanceScorer.java`:74

**Примеры сообщений Sonar:**
- `Replace this "if" statement with a pattern match guard.` (6×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (6 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6916` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 6.

---

### Промпт 75. java:S2589 — Boolean expressions should not be gratuitous

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **5** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий |
| Покрытие | 5 = 0.2% от 3,258; накопительно после промпта: 2,391 (73.4%) |
| Строка покрытия | 2,386 → 2,391 из 3,258 |

**Что не так:** Логическое выражение всегда истинно или всегда ложно — мёртвая ветка или ошибка в условии.

**Как исправлять:**
1. Упростить условие и удалить недостижимую ветку.
2. Проверить, не является ли это реальной логической ошибкой (перепутан оператор/переменная).

**Локации (5):**
- `diesel/replication/LogicalDecoder.java`:138, 156, 172
- `diesel/replication/raft/RaftLog.java`:408
- `diesel/storage/json/JsonCopy.java`:27

**Примеры сообщений Sonar:**
- `Remove this expression which always evaluates to "false"` (4×)
- `Remove this expression which always evaluates to "true"` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (5 проблем) пересканировать SonarQube и убедиться, что `rules=java:S2589` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 5.

---

### Промпт 76. java:S2583 — Conditionally executed code should be reachable

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **4** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий |
| Покрытие | 4 = 0.1% от 3,258; накопительно после промпта: 2,395 (73.5%) |
| Строка покрытия | 2,391 → 2,395 из 3,258 |

**Что не так:** Условие всегда ложно/истинно — код в ветке недостижим.

**Как исправлять:**
1. Исправить условие или удалить мёртвую ветку; проверить потенциальный баг.
2. Перепроверить после изменения тестами.

**Локации (4):**
- `diesel/SelectQuery.java`:5154, 5159, 6354
- `diesel/QueryParser.java`:6840

**Примеры сообщений Sonar:**
- `Change this condition so that it does not always evaluate to "false"` (4×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (4 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S2583` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 4.

---

### Промпт 77. java:S1871 — Two branches in a conditional structure should not have exactly the same implementation

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **4** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий |
| Покрытие | 4 = 0.1% от 3,258; накопительно после промпта: 2,399 (73.6%) |
| Строка покрытия | 2,395 → 2,399 из 3,258 |

**Что не так:** Две ветки `if/else` или `switch` имеют одинаковое тело.

**Как исправлять:**
1. Объединить условия через `||`/`&&` или убрать дублирующую ветку.
2. Проверить, не должна ли одна из веток отличаться (потенциальный баг).

**Локации (4):**
- `diesel/storage/DelimitedContent.java`:89, 92
- `diesel/storage/avro/AvroSecondaryIndexManager.java`:53
- `diesel/types/ArrayType.java`:65

**Примеры сообщений Sonar:**
- `This branch's code block is the same as the block for the branch on line 51.` (1×)
- `This branch's code block is the same as the block for the branch on line 63.` (1×)
- `This branch's code block is the same as the block for the branch on line 83.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (4 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1871` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 4.

---

### Промпт 78. java:S2234 — Parameters should be passed in the correct order

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **4** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий |
| Покрытие | 4 = 0.1% от 3,258; накопительно после промпта: 2,403 (73.8%) |
| Строка покрытия | 2,399 → 2,403 из 3,258 |

**Что не так:** В вызове метода аргументы с одинаковыми именами параметров переданы в другом порядке — вероятен перепутанный порядок.

**Как исправлять:**
1. Проверить сигнатуру метода и семантику аргументов; исправить порядок на корректный.
2. Добавить/прогнать тест, покрывающий этот вызов.

**Локации (4):**
- `diesel/concurrency/LockCompatibility.java`:58
- `diesel/executor/parallel/PartialAggregate.java`:106
- `diesel/types/ArrayType.java`:264

**Примеры сообщений Sonar:**
- `Parameters to compare have the same names but not the same order as the method arguments.` (2×)
- `Parameters to contains have the same names but not the same order as the method arguments.` (1×)
- `Parameters to isCompatible have the same names but not the same order as the method arguments.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (4 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S2234` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 4.

---

### Промпт 79. java:S4042 — "java.nio.Files#delete" should be preferred

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **4** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 4 |
| Оценка усилий | Низкий |
| Покрытие | 4 = 0.1% от 3,258; накопительно после промпта: 2,407 (73.9%) |
| Строка покрытия | 2,403 → 2,407 из 3,258 |

**Что не так:** `File.delete()` возвращает `false` без причины — ошибка удаления игнорируется.

**Как исправлять:**
1. Заменить на `Files.deleteIfExists(path)` с обработкой `IOException` (логирование/проброс).
2. Для best-effort очистки — явно логировать.

**Локации (4):**
- `diesel/storage/avro/AvroAuditLogger.java`:350
- `diesel/storage/avro/AvroDataFileWriter.java`:297
- `diesel/storage/avro/AvroSecondaryIndexManager.java`:413
- `diesel/storage/avro/AvroTransactionManager.java`:807

**Примеры сообщений Sonar:**
- `Use "java.nio.file.Files#delete" here for better messages on error conditions.` (4×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (4 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S4042` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 4.

---

### Промпт 80. java:S4144 — Methods should not have identical implementations

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **4** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 4 |
| Оценка усилий | Низкий |
| Покрытие | 4 = 0.1% от 3,258; накопительно после промпта: 2,411 (74.0%) |
| Строка покрытия | 2,407 → 2,411 из 3,258 |

**Что не так:** Два метода имеют одинаковую реализацию — дублирование логики.

**Как исправлять:**
1. Вынести общую реализацию в приватный метод и делегировать из обоих.
2. Либо один метод вызывает другой, если это осмысленно.

**Локации (4):**
- `diesel/DeleteQuery.java`:333
- `diesel/partition/HashPartition.java`:86
- `diesel/wal/GroupCommitCoordinator.java`:196
- `diesel/wal/WALSegment.java`:622

**Примеры сообщений Sonar:**
- `Update this method so that its implementation is not identical to "acquireLock" on line 207.` (1×)
- `Update this method so that its implementation is not identical to "flush" on line 162.` (1×)
- `Update this method so that its implementation is not identical to "getPartitionNumber" on line 52.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (4 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S4144` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 4.

---

### Промпт 81. java:S1161 — "@Override" should be used on overriding and implementing methods

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **3** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 3 = 0.1% от 3,258; накопительно после промпта: 2,414 (74.1%) |
| Строка покрытия | 2,411 → 2,414 из 3,258 |

**Что не так:** Переопределяющий/реализующий метод без `@Override`.

**Как исправлять:**
1. Добавить `@Override` — компилятор проверит соответствие сигнатуры.

**Локации (3):**
- `diesel/optimizer/IndexScanPath.java`:22
- `src/test/java/diesel/replication/ConflictTest.java`:33
- `src/test/java/diesel/replication/UpdateDeleteTest.java`:29

**Примеры сообщений Sonar:**
- `Add the "@Override" annotation above this method signature` (3×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (3 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1161` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 3.

---

### Промпт 82. java:S3824 — "Map.get" and value test should be replaced with single method call

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **3** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 3 = 0.1% от 3,258; накопительно после промпта: 2,417 (74.2%) |
| Строка покрытия | 2,414 → 2,417 из 3,258 |

**Что не так:** Паттерн `if (!map.containsKey(k)) map.put(k, v);` заменяется на `computeIfAbsent`.

**Как исправлять:**
1. Использовать `map.computeIfAbsent(k, key -> value)`; для замены существующего значения — `putIfAbsent`/`merge`.
2. Учесть, что `computeIfAbsent` не вставляет при null-результате функции.

**Локации (3):**
- `diesel/SelectQuery.java`:2360, 3294, 6010

**Примеры сообщений Sonar:**
- `Replace this "Map.containsKey()" with a call to "Map.computeIfAbsent()".` (2×)
- `Replace this "Map.get()" and condition with a call to "Map.computeIfAbsent()".` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (3 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S3824` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 3.

---

### Промпт 83. java:S1751 — Loops with at most one iteration should be refactored

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **2** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 2,419 (74.2%) |
| Строка покрытия | 2,417 → 2,419 из 3,258 |

**Что не так:** Цикл всегда выполняет не более одной итерации (`break`/`return` в начале тела).

**Как исправлять:**
1. Убрать цикл и заменить на `if`/прямой вызов.
2. Проверить, не задумывалась ли реальная итерация по коллекции.

**Локации (2):**
- `diesel/executor/vectorized/VectorizedGroupBy.java`:69
- `diesel/security/UserStore.java`:296

**Примеры сообщений Sonar:**
- `Remove this "break" statement or make it conditional.` (1×)
- `Remove this "return" statement or make it conditional.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1751` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 84. java:S2111 — "BigDecimal(double)" should not be used

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **2** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 2,421 (74.3%) |
| Строка покрытия | 2,419 → 2,421 из 3,258 |

**Что не так:** `new BigDecimal(double)` даёт неточное двоичное представление.

**Как исправлять:**
1. Использовать `BigDecimal.valueOf(double)` или `new BigDecimal(String.valueOf(x))` / строковый конструктор.

**Локации (2):**
- `diesel/executor/parallel/PartialAggregate.java`:129, 132

**Примеры сообщений Sonar:**
- `Use "BigDecimal.valueOf" instead.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S2111` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 85. java:S2886 — Getters and setters should be synchronized in pairs

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **2** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 2,423 (74.4%) |
| Строка покрытия | 2,421 → 2,423 из 3,258 |

**Что не так:** Один из пары getter/setter синхронизирован, а второй — нет (или на разных мониторах).

**Как исправлять:**
1. Синхронизировать оба метода на одном lock-объекте или перейти на `volatile`/`Atomic*`/`Concurrent*`.

**Локации (2):**
- `diesel/storage/avro/AvroRowStorage.java`:169
- `diesel/storage/tablespace/Tablespace.java`:111

**Примеры сообщений Sonar:**
- `Synchronize this method to match the synchronization on "setCipher".` (1×)
- `Synchronize this method to match the synchronization on "setRows".` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S2886` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 86. java:S3078 — "volatile" variables should not be used with compound operators

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **2** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 2 |
| Оценка усилий | Средний |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 2,425 (74.4%) |
| Строка покрытия | 2,423 → 2,425 из 3,258 |

**Что не так:** `volatile` не обеспечивает атомарность `++`, `+=` и т.п. — возможна потеря обновлений.

**Как исправлять:**
1. Использовать `AtomicInteger`/`AtomicLong`/`AtomicReference` или синхронизацию.
2. Для флагов — `volatile` с простым присваиванием допустим.

**Локации (2):**
- `diesel/storage/avro/AvroAuditLogger.java`:423
- `diesel/storage/avro/AvroTransactionManager.java`:685

**Примеры сообщений Sonar:**
- `Use an "AtomicInteger" for this field; its operations are atomic.` (1×)
- `Use an "AtomicLong" for this field; its operations are atomic.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S3078` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 87. java:S5850 — Alternatives in regular expressions should be grouped when used with anchors

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **2** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 2,427 (74.5%) |
| Строка покрытия | 2,425 → 2,427 из 3,258 |

**Что не так:** Чередование с якорями `^a|b$` на самом деле означает `(^a)|(b$)`.

**Как исправлять:**
1. Явно сгруппировать: `^(?:a|b)$`, если якорь должен относиться к обеим альтернативам.

**Локации (2):**
- `diesel/QueryParser.java`:184
- `diesel/SubqueryParser.java`:823

**Примеры сообщений Sonar:**
- `Group parts of the regex together to make the intended operator precedence explicit.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S5850` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 88. java:S3457 — Format strings should be used correctly

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **2** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 2,429 (74.6%) |
| Строка покрытия | 2,427 → 2,429 из 3,258 |

**Что не так:** Некорректный формат: `\n` в `String.format` ведёт себя не платформо-независимо, неиспользуемые аргументы и т.п.

**Как исправлять:**
1. Использовать `%n` для перевода строки в `String.format`, не передавать лишние аргументы, проверять типы спецификаторов.

**Локации (2):**
- `src/test/java/diesel/LockPolicyBenchmarkTest.java`:62
- `src/test/java/diesel/replication/WALArchiverReplicationSlotTest.java`:270

**Примеры сообщений Sonar:**
- `%n should be used in place of \n to produce the platform-specific line separator.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S3457` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 89. java:S6019 — Reluctant quantifiers in regular expressions should be followed by an expression that can't match the empty string

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **2** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 2,431 (74.6%) |
| Строка покрытия | 2,429 → 2,431 из 3,258 |

**Что не так:** Ленивый квантификатор `.*?` после которого идёт выражение, не способное совпасть с пустой строкой — квантификатор избыточно ленив/неэффективен.

**Как исправлять:**
1. Заменить на жадный `.*` или possessive `.*+`/`\w*+`, переставить части шаблона.
2. Проверить тестами на реальных строках.

**Локации (2):**
- `diesel/security/column/MaskingPolicy.java`:29, 31

**Примеры сообщений Sonar:**
- `Fix this reluctant quantifier that will only ever match 1 repetition.` (1×)
- `Remove the '?' from this unnecessarily reluctant quantifier.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S6019` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 90. java:S1764 — Identical expressions should not be used on both sides of a binary operator

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,432 (74.6%) |
| Строка покрытия | 2,431 → 2,432 из 3,258 |

**Что не так:** Одинаковые выражения слева и справа от оператора (`a == a`, `x && x`, `a - a`) — тавтология или ошибка.

**Как исправлять:**
1. Исправить одну из сторон на задуманную переменную/выражение.
2. Если это намеренно — упростить выражение.

**Локации (1):**
- `diesel/storage/avro/AvroSecondaryIndexManager.java`:378

**Примеры сообщений Sonar:**
- `Correct one of the identical sub-expressions on both sides of operator "&&"` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1764` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 91. java:S1872 — Classes should not be compared by name

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,433 (74.7%) |
| Строка покрытия | 2,432 → 2,433 из 3,258 |

**Что не так:** Сравнение классов по `getClass().getName()`/`getSimpleName()` ломается при прокси/загрузчиках.

**Как исправлять:**
1. Использовать `instanceof` или `Class.equals` (`obj.getClass() == Foo.class`).

**Локации (1):**
- `diesel/storage/JsonlRowReader.java`:1026

**Примеры сообщений Sonar:**
- `Use an "instanceof" comparison instead.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1872` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 92. java:S2118 — "writeObject" argument must implement "Serializable"

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Средний |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,434 (74.7%) |
| Строка покрытия | 2,433 → 2,434 из 3,258 |

**Что не так:** В `writeObject` передаётся объект, не реализующий `Serializable` — `NotSerializableException` при сериализации.

**Как исправлять:**
1. Сделать тип `Serializable` или не писать его в поток / пометить transient.

**Локации (1):**
- `diesel/storage/avro/AvroDataValidator.java`:183

**Примеры сообщений Sonar:**
- `Make the "java.util.List" class "Serializable" or don't write it.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S2118` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 93. java:S2154 — Dissimilar primitive wrappers should not be used with the ternary operator without explicit casting

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,435 (74.7%) |
| Строка покрытия | 2,434 → 2,435 из 3,258 |

**Что не так:** Тернарный оператор с разными обёртками (`Integer` и `Long`) приводит к неожиданному приведению/распаковке.

**Как исправлять:**
1. Явно привести ветви к общему типу (например `((Number) x).longValue()` или `x.longValue()`).
2. Добавить тест на обе ветви.

**Локации (1):**
- `diesel/executor/vectorized/VectorizedAggregate.java`:129

**Примеры сообщений Sonar:**
- `Add an explicit cast to match types of operands.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S2154` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 94. java:S2445 — Blocks should be synchronized on "private final" fields

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,436 (74.8%) |
| Строка покрытия | 2,435 → 2,436 из 3,258 |

**Что не так:** Синхронизация на параметре/не-final поле/this, доступном извне — монитор могут захватить другие.

**Как исправлять:**
1. Ввести `private final Object lock = new Object()` и синхронизироваться на нём.
2. Убедиться, что все критические секции используют один и тот же lock.

**Локации (1):**
- `diesel/concurrency/LockManager.java`:501

**Примеры сообщений Sonar:**
- `"state" is a method parameter, and should not be used for synchronization.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S2445` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 95. java:S2677 — "read" and "readLine" return values should be used

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,437 (74.8%) |
| Строка покрытия | 2,436 → 2,437 из 3,258 |

**Что не так:** Результат `readLine()`/`read()` проигнорирован — можно пропустить данные/ошибку.

**Как исправлять:**
1. Использовать возвращённое значение (проверить/накопить) либо явно документировать намеренный пропуск через `long skipped = in.skip(...)`/комментарий.

**Локации (1):**
- `diesel/storage/JsonlRowReader.java`:1160

**Примеры сообщений Sonar:**
- `Use or store the value returned from "readLine" instead of throwing it away.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S2677` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 96. java:S3923 — All branches in a conditional structure should not have exactly the same implementation

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,438 (74.8%) |
| Строка покрытия | 2,437 → 2,438 из 3,258 |

**Что не так:** Все ветки `if/else`/`switch` возвращают или делают одно и то же.

**Как исправлять:**
1. Упростить до одного выражения/ветки.
2. Проверить, не должна ли какая-то ветка отличаться.

**Локации (1):**
- `diesel/storage/avro/AvroTypeMapper.java`:143

**Примеры сообщений Sonar:**
- `This conditional operation returns the same value whether the condition is "true" or "false".` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S3923` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 97. java:S4348 — "iterator" should not return "this"

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Средний |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,439 (74.9%) |
| Строка покрытия | 2,438 → 2,439 из 3,258 |

**Что не так:** Метод `iterator()` возвращает `this` — один и тот же итератор нельзя обходить повторно/параллельно.

**Как исправлять:**
1. Возвращать новый экземпляр `Iterator` на каждый вызов `iterator()`.

**Локации (1):**
- `diesel/storage/avro/AvroReadIterator.java`:75

**Примеры сообщений Sonar:**
- `Refactor this code so that the Iterator supports multiple traversal` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S4348` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 98. java:S5855 — Regex alternatives should not be redundant

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / BUG |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,440 (74.9%) |
| Строка покрытия | 2,439 → 2,440 из 3,258 |

**Что не так:** Одна из альтернатив в regex полностью покрывается другой (`a|a`, `[a-z]|[b]`).

**Как исправлять:**
1. Удалить избыточную альтернативу или переписать шаблон компактнее.
2. Проверить тестами граничные случаи.

**Локации (1):**
- `diesel/QueryParser.java`:207

**Примеры сообщений Sonar:**
- `Remove or rework this redundant alternative.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S5855` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 99. java:S110 — Inheritance tree of classes should not be too deep

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Средний |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,441 (74.9%) |
| Строка покрытия | 2,440 → 2,441 из 3,258 |

**Что не так:** Глубина наследования больше 5 — сложно понимать и менять иерархию.

**Как исправлять:**
1. Заменить наследование композицией/делегированием или уплостить иерархию.
2. Не менять публичный контракт без анализа вызывающих.

**Локации (1):**
- `diesel/SerializationFailureException.java`:9

**Примеры сообщений Sonar:**
- `This class has 6 parents which is greater than 5 authorized.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S110` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 100. java:S1149 — Synchronized classes "Vector", "Hashtable", "Stack" and "StringBuffer" should not be used

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,442 (75.0%) |
| Строка покрытия | 2,441 → 2,442 из 3,258 |

**Что не так:** Используется устаревший синхронизированный класс вместо современного.

**Как исправлять:**
1. Заменить на `ArrayList`, `HashMap`, `ArrayDeque`, `StringBuilder` (синхронизация — на уровне вызывающего кода при необходимости).
2. Проверить, не полагается ли код на неявную синхронизацию.

**Локации (1):**
- `diesel/concurrency/WaitForGraph.java`:93

**Примеры сообщений Sonar:**
- `Replace the synchronized class "Stack" by an unsynchronized one such as "Deque".` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1149` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 101. java:S1191 — Classes from "sun.*" packages should not be used

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Средний |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,443 (75.0%) |
| Строка покрытия | 2,442 → 2,443 из 3,258 |

**Что не так:** Импорт/использование внутренних классов `sun.*` не переносим между JDK.

**Как исправлять:**
1. Заменить на стандартный API (`java.*`) либо удалить зависимость от внутреннего класса.
2. Если класс нужен только для тестов/замера — изолировать и документировать.

**Локации (1):**
- `diesel/DatabaseServer.java`:1330

**Примеры сообщений Sonar:**
- `Use classes from the Java API instead of Sun classes.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1191` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 102. java:S1479 — "switch" statements should not have too many "case" clauses

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Средний |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,444 (75.0%) |
| Строка покрытия | 2,443 → 2,444 из 3,258 |

**Что не так:** В `switch` больше 30 непустых веток — тяжело сопровождать.

**Как исправлять:**
1. Вынести обработку в `Map<Key, Handler>`/enum-методы/стратегии или разбить на несколько методов.

**Локации (1):**
- `diesel/QueryOptimizer.java`:103

**Примеры сообщений Sonar:**
- `Reduce the number of non-empty switch cases from 40 to at most 30.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1479` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 103. java:S3985 — Unused "private" classes should be removed

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,445 (75.0%) |
| Строка покрытия | 2,444 → 2,445 из 3,258 |

**Что не так:** Приватный внутренний класс нигде не используется.

**Как исправлять:**
1. Удалить класс, если он не используется; если нужен для будущего/рефлексии — `@SuppressWarnings("unused")` + комментарий.

**Локации (1):**
- `diesel/logging/DieselLogConfig.java`:477

**Примеры сообщений Sonar:**
- `Remove this unused private "AsyncAppenderStatusListener" class.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S3985` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 104. java:S4165 — Assignments should not be redundant

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,446 (75.1%) |
| Строка покрытия | 2,445 → 2,446 из 3,258 |

**Что не так:** Переменной присваивается значение, которое на всех путях уже совпадает с текущим.

**Как исправлять:**
1. Удалить лишнее присваивание/ветвление.

**Локации (1):**
- `diesel/window/WindowFrameSpec.java`:17

**Примеры сообщений Sonar:**
- `Remove this useless assignment; "kind" already holds the assigned value along all execution paths.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S4165` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 105. java:S6035 — Single-character alternations in regular expressions should be replaced with character classes

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,447 (75.1%) |
| Строка покрытия | 2,446 → 2,447 из 3,258 |

**Что не так:** Чередование односимвольных альтернатив `(a|b|c)` заменяется классом `[abc]`.

**Как исправлять:**
1. Заменить на `[abc]` (экранировать `-`, `]`, `^`, `\` при необходимости).

**Локации (1):**
- `diesel/QueryParser.java`:209

**Примеры сообщений Sonar:**
- `Replace this alternation with a character class.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S6035` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 106. java:S6207 — Redundant constructors/methods should be avoided in records

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MAJOR** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 2 — MAJOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 2,448 (75.1%) |
| Строка покрытия | 2,447 → 2,448 из 3,258 |

**Что не так:** В record объявлен канонический конструктор, полностью совпадающий с автоматическим.

**Как исправлять:**
1. Удалить лишний конструктор.

**Локации (1):**
- `diesel/storage/JsonlRowWriter.java`:315

**Примеры сообщений Sonar:**
- `Remove this redundant constructor which is the same as a default one.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S6207` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

## 🔹 MINOR — Фаза 3 (708 проблем, 51 промптов)

### Промпт 107. java:S135 — Loops should not contain more than a single "break" or "continue" statement

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **102** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 51 |
| Оценка усилий | Средний |
| Покрытие | 102 = 3.1% от 3,258; накопительно после промпта: 2,550 (78.3%) |
| Строка покрытия | 2,448 → 2,550 из 3,258 |

**Что не так:** В цикле больше одного `break`/`continue` — сложно понять поток управления.

**Как исправлять:**
1. Вынести тело итерации/поиска в отдельный метод с early return (возвращающий найденное/boolean).
2. Перестроить условия через `if/else if` или `filter`/`findFirst` для коллекций.
3. Цель: не более одного `break`/`continue` на цикл.

**Локации (102):**
- `diesel/benchmarks/tpch/TpcHReferenceCalculator.java`:160, 197, 259, 268, 310, 354, 390, 429, 492, 544, 619, 679, 754, 766
- `diesel/QueryParser.java`:2111, 3370, 4737, 5526, 5536, 5580, 7056, 7075, 7105, 7120, 7595, 7767, 7827
- `diesel/Database.java`:4781, 5050, 5070, 5126, 5456
- `diesel/constraint/ConstraintValidator.java`:94, 104, 151, 176
- `diesel/expression/sql/CanonicalSqlRewriter.java`:93, 639, 715, 746
- `diesel/expression/sql/SqlExpressionParser.java`:355, 407, 867, 945
- `diesel/SelectQuery.java`:2030, 4560, 5644, 6264
- `diesel/storage/JsonlRowReader.java`:553, 671, 745
- `diesel/wal/WALSegment.java`:481, 748, 834
- `diesel/cache/CacheInvalidator.java`:88, 172
- `diesel/recovery/PointInTimeRecovery.java`:147, 202
- `diesel/replication/LogicalDecoder.java`:62, 75
- `diesel/setop/SetOperationParser.java`:242, 347
- `diesel/storage/avro/SchemaConflictResolver.java`:319, 389
- `diesel/Table.java`:2883, 5741
- `diesel/backup/BackupScheduler.java`:134
- `diesel/benchmarks/tpcc/TpcCWorkload.java`:370
- `diesel/CliRepl.java`:534
- `diesel/concurrency/LockManager.java`:136
- `diesel/cte/RecursiveCteIterator.java`:71
- `diesel/executor/vectorized/VectorizedExpression.java`:267
- `diesel/expression/ExpressionParser.java`:205
- `diesel/function/FunctionRegistry.java`:99
- `diesel/index/IndexOnlyScanExecutor.java`:38
- `diesel/InsertQuery.java`:334
- `diesel/materializedview/QueryRewriter.java`:64
- `diesel/net/SniSelector.java`:99
- `diesel/observability/PlanNode.java`:46
- `diesel/optimizer/CostEstimator.java`:124
- `diesel/optimizer/PlanFeedbackStore.java`:70
- `diesel/optimizer/PredicatePushDown.java`:19
- `diesel/optimizer/SubqueryUnnester.java`:37
- `diesel/PersistFlusher.java`:93
- `diesel/recovery/AnalysisPhase.java`:105
- `diesel/recovery/RedoPhase.java`:129
- `diesel/recovery/UndoPhase.java`:104
- `diesel/security/UserStore.java`:466
- `diesel/setop/SetOperationExecutor.java`:138
- `diesel/sharding/DistributedQueryPlanner.java`:253
- `diesel/storage/avro/AvroIntegrityChecker.java`:505
- `diesel/storage/DelimitedByteParser.java`:489
- `diesel/storage/json/JsonSchemaInference.java`:277
- `diesel/storage/page/AtomicFileWriter.java`:120
- `diesel/storage/page/BufferPool.java`:598
- `diesel/SubqueryParser.java`:1166
- `diesel/tx/CoordinatorLog.java`:144
- `diesel/types/ArrayType.java`:83
- `diesel/UndoLog.java`:655
- `diesel/VacuumManager.java`:362
- `diesel/wal/WALArchiver.java`:149
- `diesel/wal/WALManager.java`:558

**Примеры сообщений Sonar:**
- `Reduce the total number of break and continue statements in this loop to use at most one.` (102×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (102 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S135` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 102.

---

### Промпт 108. java:S1481 — Unused local variables should be removed

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **79** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 45 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 79 = 2.4% от 3,258; накопительно после промпта: 2,629 (80.7%) |
| Строка покрытия | 2,550 → 2,629 из 3,258 |

**Что не так:** Локальная переменная объявлена/инициализирована, но не используется.

**Как исправлять:**
1. Удалить объявление; если инициализация имеет побочный эффект — оставить вызов без переменной.

**Локации (79):**
- `src/test/java/diesel/wal/GroupCommitCoordinatorTest.java`:85, 86, 87, 88, 103, 104, 133, 134, 145
- `diesel/LibpqClientHandler.java`:230, 489, 492, 519, 522
- `diesel/wal/WALSegment.java`:435, 744, 745, 746, 756
- `src/test/java/diesel/checksum/CRC32CThroughputTest.java`:39, 44, 126, 131
- `src/test/java/diesel/logging/DieselSamplingTurboFilterTest.java`:142, 143, 144, 145
- `diesel/SelectQuery.java`:1237, 1238, 3735
- `diesel/partition/PartitionPruner.java`:128, 140
- `diesel/QueryParser.java`:2145, 5927
- `diesel/storage/avro/AvroRowStorage.java`:343, 344
- `src/test/java/diesel/checksum/CorruptionDetectionTest.java`:50, 71
- `src/test/java/diesel/net/libpq/PsqlCompatTest.java`:23, 40
- `src/test/java/diesel/replication/raft/BaseRaftTest.java`:214, 217
- `src/test/java/diesel/replication/raft/SplitBrainTest.java`:57, 301
- `src/test/java/diesel/replication/ReplicationSlotTest.java`:98, 191
- `src/test/java/diesel/storage/page/O_DIRECT_Performance_Test.java`:74, 191
- `src/test/java/diesel/WALReopenIndexAndLastLsnTest.java`:80, 131
- `diesel/backup/DumpTool.java`:22
- `diesel/backup/RestoreTool.java`:22
- `diesel/benchmarks/reports/BenchmarkReportGenerator.java`:70
- `diesel/benchmarks/tpcc/TpcCWorkload.java`:407
- `diesel/constraint/ConstraintValidator.java`:91
- `diesel/DatabaseServer.java`:1295
- `diesel/expression/sql/CanonicalSqlRewriter.java`:688
- `diesel/replication/FailoverManager.java`:200
- `diesel/storage/avro/AvroTypeMapper.java`:143
- `diesel/storage/avro/SchemaEvolutionManager.java`:416
- `diesel/storage/page/PageHeader.java`:164
- `diesel/wal/WALArchiver.java`:270
- `src/test/java/diesel/AvroSchemaTest.java`:519
- `src/test/java/diesel/DeadlockOverheadTest.java`:194
- `src/test/java/diesel/DefragTest.java`:207
- `src/test/java/diesel/executor/parallel/CpuBoundStaysPlatformTest.java`:24
- `src/test/java/diesel/ExpiredCertTest.java`:99
- `src/test/java/diesel/JsonlSchemaModeTest.java`:77
- `src/test/java/diesel/JsonlSchemaProjectionTest.java`:406
- `src/test/java/diesel/JsonlStorageTest.java`:213
- `src/test/java/diesel/net/messages/WireProtocolSecurityTest.java`:25
- `src/test/java/diesel/PerformanceTest.java`:121
- `src/test/java/diesel/recovery/RedoTest.java`:219
- `src/test/java/diesel/replication/raft/RaftQuorumTest.java`:222
- `src/test/java/diesel/storage/page/CheckpointArchivesSegmentsTest.java`:92
- `src/test/java/diesel/storage/page/CheckpointManagerTest.java`:247
- `src/test/java/diesel/StorageArrayRepresentationTest.java`:377
- `src/test/java/diesel/wal/WALReadAllIsAlreadySortedTest.java`:155
- `src/test/java/diesel/WALWriterThroughputTest.java`:154

**Примеры сообщений Sonar:**
- `Remove this unused "e1" local variable.` (4×)
- `Remove this unused "e2" local variable.` (3×)
- `Remove this unused "node" local variable.` (3×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (79 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1481` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 79.

---

### Промпт 109. java:S3077 — Non-primitive fields should not be "volatile"

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / BUG |
| Проблем в промпте | **78** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 29 |
| Оценка усилий | Средний |
| Покрытие | 78 = 2.4% от 3,258; накопительно после промпта: 2,707 (83.1%) |
| Строка покрытия | 2,629 → 2,707 из 3,258 |

**Что не так:** `volatile` на ссылочном поле не делает содержимое объекта потокобезопасным (составные операции/мутации не атомарны).

**Как исправлять:**
1. Заменить на потокобезопасный тип (`AtomicReference`, `ConcurrentHashMap`, `CopyOnWriteArrayList`, неизменяемые объекты) или синхронизацию.
2. Если поле — просто ссылка на неизменяемый конфиг, `volatile`/`final` достаточно — проверить по каждому кейсу и при необходимости `@SuppressWarnings` с комментарием.

**Локации (78):**
- `diesel/Database.java`:250, 273, 276, 277, 278, 279, 280, 281, 282, 286, 289, 290, 291, 292, 293, 294, 295, 296, 297, 298, 299, 301, 302, 303, 310, 315, 336, 338
- `diesel/Table.java`:193, 194, 199, 205, 225, 249, 251, 254, 256, 391, 486
- `diesel/DatabaseServer.java`:70, 72, 79, 81, 85, 87, 89
- `diesel/RecoveryManager.java`:66, 67, 68
- `diesel/concurrency/ConflictDetector.java`:61, 63
- `diesel/replication/WalReceiver.java`:73, 74
- `diesel/storage/JsonlBlockManager.java`:85, 88
- `diesel/wal/GroupCommitCoordinator.java`:69, 71
- `diesel/AlterTableCopyAlgorithm.java`:62
- `diesel/backup/BackupJob.java`:31
- `diesel/backup/BackupScheduler.java`:46
- `diesel/concurrency/LockManager.java`:49
- `diesel/concurrency/WaitForGraph.java`:23
- `diesel/executor/parallel/ParallelScanExecutor.java`:33
- `diesel/observability/MetricsHttpServer.java`:46
- `diesel/PersistFlusher.java`:26
- `diesel/security/tde/KeyRotationManager.java`:113
- `diesel/SelectQuery.java`:1197
- `diesel/storage/avro/AvroQueryExecutor.java`:51
- `diesel/storage/DelimitedIndexManager.java`:167
- `diesel/storage/JsonlIndexManager.java`:176
- `diesel/storage/page/BufferPool.java`:103
- `diesel/storage/page/BufferPoolFlusher.java`:42
- `diesel/storage/page/CheckpointManager.java`:58
- `diesel/storage/page/Page.java`:34
- `diesel/storage/page/PageManager.java`:73
- `diesel/TransactionTableSnapshot.java`:43
- `diesel/VacuumManager.java`:96
- `diesel/wal/AsyncWALWriter.java`:62

**Примеры сообщений Sonar:**
- `Use a thread-safe type; adding "volatile" is not enough to make this field thread-safe.` (74×)
- `Use an "AtomicReferenceArray" instead.` (4×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (78 проблем) пересканировать SonarQube и убедиться, что `rules=java:S3077` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 78.

---

### Промпт 110. java:S1128 — Unnecessary imports should be removed

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **73** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 43 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 73 = 2.2% от 3,258; накопительно после промпта: 2,780 (85.3%) |
| Строка покрытия | 2,707 → 2,780 из 3,258 |

**Что не так:** Неиспользуемый импорт.

**Как исправлять:**
1. Удалить импорт (IDE Organize Imports); осторожно с wildcard-импортами и аннотациями/статическими импортами.

**Локации (73):**
- `diesel/concurrency/SavepointManager.java`:9, 10, 11, 12, 13, 14, 15
- `diesel/LibpqServer.java`:5, 6, 7, 13, 14
- `diesel/replication/ReplicationApplyPipeline.java`:5, 6, 10, 11
- `diesel/backup/PhysicalBackup.java`:6, 7, 8
- `diesel/concurrency/DeadlockDetector.java`:6, 7, 15
- `diesel/storage/tablespace/TablespaceRegistry.java`:4, 16, 17
- `diesel/backup/DumpTool.java`:3, 5
- `diesel/backup/RestoreTool.java`:3, 5
- `diesel/benchmarks/tpch/TpcHDataGenerator.java`:3, 15
- `diesel/checksum/ChecksummedPage.java`:3, 10
- `diesel/executor/vectorized/BatchRows.java`:4, 6
- `diesel/optimizer/CteMaterializationPlanner.java`:4, 9
- `diesel/replication/LogicalDecoder.java`:6, 13
- `diesel/schema/SchemaVersionRegistry.java`:8, 15
- `diesel/storage/page/PageManager.java`:8, 20
- `diesel/storage/page/PageScrubber.java`:5, 10
- `diesel/TransactionTableSnapshot.java`:4, 6
- `diesel/AlterTableDropColumnQuery.java`:5
- `diesel/backup/PhysicalRestore.java`:6
- `diesel/benchmarks/tpcc/TpcCWorkload.java`:11
- `diesel/benchmarks/tpch/TpcHLatencyRunner.java`:3
- `diesel/checksum/CRC32C.java`:3
- `diesel/checksum/PageValidator.java`:4
- `diesel/CreatePublicationQuery.java`:5
- `diesel/CreateSubscriptionQuery.java`:6
- `diesel/Database.java`:182
- `diesel/executor/parallel/RangeSplitter.java`:5
- `diesel/expression/sql/CanonicalSqlRewriter.java`:6
- `diesel/expression/sql/SqlExpression.java`:4
- `diesel/net/messages/CompressionHandshakeResponseMessage.java`:7
- `diesel/net/messages/ExecutePreparedMessage.java`:8
- `diesel/net/messages/QueryResultMessage.java`:8
- `diesel/partition/ListPartition.java`:4
- `diesel/partition/RangePartition.java`:5
- `diesel/recovery/CheckpointRecord.java`:5
- `diesel/replication/Publication.java`:6
- `diesel/security/Authorizer.java`:3
- `diesel/security/PrivilegeCache.java`:4
- `diesel/security/rls/RlsApplier.java`:5
- `diesel/storage/page/CheckpointManagerMXBean.java`:3
- `diesel/storage/page/FileChannelIO.java`:6
- `diesel/wal/SavepointPayload.java`:9
- `diesel/window/WindowFrameEvaluator.java`:10

**Примеры сообщений Sonar:**
- `Remove this unused import 'java.util.Map'.` (4×)
- `Remove this unused import 'diesel.Database'.` (3×)
- `Remove this unused import 'java.nio.ByteBuffer'.` (3×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (73 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1128` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 73.

---

### Промпт 111. java:S1905 — Redundant casts should not be used

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **36** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 24 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 36 = 1.1% от 3,258; накопительно после промпта: 2,816 (86.4%) |
| Строка покрытия | 2,780 → 2,816 из 3,258 |

**Что не так:** Избыточное приведение типа (объект уже нужного типа).

**Как исправлять:**
1. Удалить cast; перекомпилировать, чтобы убедиться в отсутствии перегрузок, зависящих от приведения.

**Локации (36):**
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
- `diesel/index/bitmap/WahCompressor.java`:106
- `diesel/optimizer/RuntimeStats.java`:20
- `diesel/security/tde/RotationJournal.java`:129
- `diesel/SelectQuery.java`:3563
- `diesel/sequence/Sequence.java`:73
- `diesel/sharding/ShardPlacement.java`:55
- `diesel/storage/avro/AvroSecondaryIndex.java`:160
- `diesel/storage/avro/AvroSecondaryIndexManager.java`:563
- `diesel/storage/JsonlBlockManager.java`:299
- `diesel/storage/page/AdaptiveFlushStrategy.java`:74
- `diesel/storage/page/BufferPool.java`:676
- `diesel/storage/page/PageId.java`:24
- `diesel/Table.java`:1702
- `diesel/wal/WALEntry.java`:183

**Примеры сообщений Sonar:**
- `Remove this unnecessary cast to "long".` (23×)
- `Remove this unnecessary cast to "int".` (4×)
- `Remove this unnecessary cast to "Comparable".` (3×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (36 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1905` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 36.

---

### Промпт 112. java:S6353 — Regular expression quantifiers and character classes should be used concisely

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **35** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 11 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 35 = 1.1% от 3,258; накопительно после промпта: 2,851 (87.5%) |
| Строка покрытия | 2,816 → 2,851 из 3,258 |

**Что не так:** В regex используются многословные конструкции: `[0-9]`, `[a-zA-Z0-9_]`, `{1,}` вместо `\d`, `\w`, `+`.

**Как исправлять:**
1. Заменить `[0-9]` на `\d`, `[a-zA-Z0-9_]` на `\w` (проверить флаги Unicode), `{1,}` на `+`, `{0,1}` на `?`.
2. Проверить, что семантика для реальных входов не изменилась (тесты парсера).

**Локации (35):**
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
- `diesel/trigger/AfterTriggerExecutor.java`:17

**Примеры сообщений Sonar:**
- `Use concise character class syntax '\\d' instead of '[0-9]'.` (15×)
- `Use concise character class syntax '\\w' instead of '[A-Za-z0-9_]'.` (15×)
- `Use concise character class syntax '\\w' instead of '[a-zA-Z0-9_]'.` (5×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (35 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6353` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 35.

---

### Промпт 113. java:S1130 — Exceptions in "throws" clauses should not be superfluous

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **32** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 28 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 32 = 1.0% от 3,258; накопительно после промпта: 2,883 (88.5%) |
| Строка покрытия | 2,851 → 2,883 из 3,258 |

**Что не так:** В `throws` указано исключение, которое метод не может бросить.

**Как исправлять:**
1. Удалить лишнее исключение из `throws`; проверить Javadoc и вызывающих (убрать обработку недостижимого checked-исключения).

**Локации (32):**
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
- `diesel/storage/avro/AvroRangePartitioner.java`:663
- `diesel/storage/CsvRowReader.java`:167
- `diesel/storage/CsvRowWriter.java`:53
- `diesel/storage/page/CatalogSchema.java`:656
- `diesel/storage/TsvRowReader.java`:163
- `diesel/storage/TsvRowWriter.java`:61
- `diesel/wal/GroupCommitCoordinator.java`:162
- `diesel/wal/WALManager.java`:216
- `src/test/java/diesel/AuthHandshakeTest.java`:208
- `src/test/java/diesel/CipherAuditTest.java`:159
- `src/test/java/diesel/CsvIndexManagerTest.java`:311
- `src/test/java/diesel/DisableTlsTest.java`:100
- `src/test/java/diesel/FlusherThroughputTest.java`:33
- `src/test/java/diesel/MtlsRequestTest.java`:164
- `src/test/java/diesel/MtlsTest.java`:202
- `src/test/java/diesel/OomHandlingTest.java`:278
- `src/test/java/diesel/SniTest.java`:182
- `src/test/java/diesel/TlsConnectionTest.java`:188

**Примеры сообщений Sonar:**
- `Remove the declaration of thrown exception 'java.io.IOException', as it cannot be thrown from method's body.` (20×)
- `Remove the declaration of thrown exception 'java.lang.Exception', as it cannot be thrown from method's body.` (9×)
- `Remove the declaration of thrown exception 'diesel.storage.page.PageCorruptedException', as it cannot be thrown from method's body.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (32 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1130` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 32.

---

### Промпт 114. java:S6201 — Pattern Matching for "instanceof" operator should be used instead of simple "instanceof" + cast

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **32** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 14 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 32 = 1.0% от 3,258; накопительно после промпта: 2,915 (89.5%) |
| Строка покрытия | 2,883 → 2,915 из 3,258 |

**Что не так:** `if (x instanceof Foo) { Foo f = (Foo) x; ... }` заменяется pattern matching.

**Как исправлять:**
1. Заменить на `if (x instanceof Foo f) { ... }`; убрать дублирующий cast/переменную.

**Локации (32):**
- `diesel/Database.java`:8959, 8961, 8963, 8965, 8967, 8969
- `diesel/net/messages/ExecutePreparedMessage.java`:120, 123, 126, 129, 132
- `diesel/wal/WALWriter.java`:192, 194, 223, 230
- `diesel/logging/DieselJsonLayout.java`:114, 120, 186
- `diesel/DatabaseServer.java`:364, 998
- `diesel/ExplainQuery.java`:310, 313
- `diesel/LibpqClientHandler.java`:359, 537
- `diesel/partition/PartitionPruner.java`:93, 265
- `diesel/DumpAccess.java`:91
- `diesel/executor/parallel/PartialAggregate.java`:112
- `diesel/executor/vectorized/VectorizedExpression.java`:276
- `diesel/optimizer/Histogram.java`:36
- `diesel/storage/InMemoryRowStorage.java`:146
- `diesel/window/AggregateOverFunction.java`:112

**Примеры сообщений Sonar:**
- `Replace this instanceof check and cast with 'instanceof String string'` (5×)
- `Replace this instanceof check and cast with 'instanceof IOException ioexception'` (4×)
- `Replace this instanceof check and cast with 'instanceof Number number'` (4×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (32 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S6201` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 32.

---

### Промпт 115. java:S3400 — Methods should not return constants

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **26** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 5 |
| Оценка усилий | Низкий |
| Покрытие | 26 = 0.8% от 3,258; накопительно после промпта: 2,941 (90.3%) |
| Строка покрытия | 2,915 → 2,941 из 3,258 |

**Что не так:** Метод всегда возвращает константу — его можно заменить константой.

**Как исправлять:**
1. Заменить вызовы константой и удалить метод (или оставить метод только если это переопределение интерфейса — тогда `@Override`).

**Локации (26):**
- `diesel/benchmarks/tpch/TpcHQueries.java`:86, 112, 155, 183, 206, 235, 249, 292, 323, 353, 390, 418, 447, 470, 487, 505, 537, 556, 591, 629, 660, 697
- `diesel/concurrency/ThreadModeSelector.java`:46
- `diesel/Database.java`:8914
- `diesel/LibpqClientHandler.java`:257
- `diesel/UndoLog.java`:821

**Примеры сообщений Sonar:**
- `Remove this method and declare a constant for this value.` (26×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (26 проблем) пересканировать SonarQube и убедиться, что `rules=java:S3400` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 26.

---

### Промпт 116. java:S1450 — Private fields only used as local variables in methods should become local variables

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **25** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 8 |
| Оценка усилий | Средний |
| Покрытие | 25 = 0.8% от 3,258; накопительно после промпта: 2,966 (91.0%) |
| Строка покрытия | 2,941 → 2,966 из 3,258 |

**Что не так:** Приватное поле используется только как локальная переменная внутри методов — лишнее состояние объекта.

**Как исправлять:**
1. Удалить поле; передавать значение параметром/локальной переменной (или вернуть из вызывающего метода).
2. Проверить потокобезопасность/тесты.

**Локации (25):**
- `diesel/CliRepl.java`:167, 168, 169, 170, 171, 172, 173, 174, 175, 176, 177, 178
- `diesel/Database.java`:278, 279, 280
- `diesel/QueryOptimizer.java`:61, 232, 233
- `diesel/LibpqClientHandler.java`:31, 33
- `diesel/storage/avro/AvroMetrics.java`:115, 119
- `diesel/backup/BackupJob.java`:34
- `diesel/DatabaseServer.java`:81
- `diesel/storage/avro/AvroAuditLogger.java`:103

**Примеры сообщений Sonar:**
- `Remove the "alertLowCompressionRatio" field and declare it as a local variable in the relevant methods.` (1×)
- `Remove the "authenticated" field and declare it as a local variable in the relevant methods.` (1×)
- `Remove the "cacheSize" field and declare it as a local variable in the relevant methods.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (25 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1450` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 25.

---

### Промпт 117. java:S2184 — Math operands should be cast before assignment

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / BUG |
| Проблем в промпте | **12** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 8 |
| Оценка усилий | Низкий |
| Покрытие | 12 = 0.4% от 3,258; накопительно после промпта: 2,978 (91.4%) |
| Строка покрытия | 2,966 → 2,978 из 3,258 |

**Что не так:** Арифметика может переполниться до расширения типа.

**Как исправлять:**
1. Привести операнд до операции к целевому типу (`(long) a * b`) или использовать `*Exact`-методы.

**Локации (12):**
- `diesel/benchmarks/tpch/TpcHDataGenerator.java`:286, 288, 289, 290
- `diesel/benchmarks/tpcc/TpcCWorkload.java`:122, 322
- `diesel/AlterTableCopyAlgorithm.java`:176
- `diesel/storage/avro/AvroBloomFilter.java`:338
- `diesel/storage/InMemoryRowStorage.java`:146
- `diesel/storage/page/AtomicFileWriter.java`:132
- `diesel/wal/WALConfig.java`:66
- `diesel/wal/WALSegment.java`:826

**Примеры сообщений Sonar:**
- `Cast one of the operands of this addition operation to a "long".` (7×)
- `Cast one of the operands of this multiplication operation to a "long".` (3×)
- `Cast one of the operands of this subtraction operation to a "double".` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (12 проблем) пересканировать SonarQube и убедиться, что `rules=java:S2184` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 12.

---

### Промпт 118. java:S2065 — Fields in non-serializable classes should not be "transient"

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **12** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 12 = 0.4% от 3,258; накопительно после промпта: 2,990 (91.8%) |
| Строка покрытия | 2,978 → 2,990 из 3,258 |

**Что не так:** `transient` в классе без `Serializable` бессмыслен.

**Как исправлять:**
1. Удалить `transient` либо добавить `implements Serializable` (тогда проверить S1948).

**Локации (12):**
- `diesel/SelectQuery.java`:127, 128, 129, 130, 131, 132, 133, 174, 176, 177, 180, 1197

**Примеры сообщений Sonar:**
- `Remove the "transient" modifier from this field.` (12×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (12 проблем) пересканировать SonarQube и убедиться, что `rules=java:S2065` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 12.

---

### Промпт 119. java:S5411 — Avoid using boxed "Boolean" types directly in boolean expressions

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **12** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 6 |
| Оценка усилий | Низкий |
| Покрытие | 12 = 0.4% от 3,258; накопительно после промпта: 3,002 (92.1%) |
| Строка покрытия | 2,990 → 3,002 из 3,258 |

**Что не так:** `Boolean` в условии может дать NPE при `null`.

**Как исправлять:**
1. Использовать примитив `boolean` или `Boolean.TRUE.equals(x)`/`Objects.equals`.

**Локации (12):**
- `diesel/Database.java`:1709, 2235, 2341, 5036, 5106, 5120, 5144
- `diesel/executor/vectorized/DoubleColumn.java`:51
- `diesel/executor/vectorized/IntColumn.java`:51
- `diesel/executor/vectorized/LongColumn.java`:51
- `diesel/PreparedStatement.java`:158
- `diesel/SelectQuery.java`:2396

**Примеры сообщений Sonar:**
- `Use a primitive boolean expression here.` (12×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (12 проблем) пересканировать SonarQube и убедиться, что `rules=java:S5411` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 12.

---

### Промпт 120. java:S6878 — Use record pattern instead of explicit field access

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **12** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 12 = 0.4% от 3,258; накопительно после промпта: 3,014 (92.5%) |
| Строка покрытия | 3,002 → 3,014 из 3,258 |

**Что не так:** Ручное извлечение компонентов record после `instanceof` — можно записать короче.

**Как исправлять:**
1. Применить record pattern в `instanceof`/`switch` (Java 21).

**Локации (12):**
- `diesel/Table.java`:2606, 2614, 2616, 2623, 2625, 2627, 2629, 2635
- `diesel/expression/sql/SqlExpressionParser.java`:624, 627, 631, 636

**Примеры сообщений Sonar:**
- `Use the record pattern instead of this pattern match variable.` (12×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (12 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6878` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 12.

---

### Промпт 121. java:S1126 — Return of boolean expressions should not be wrapped into an "if-then-else" statement

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **11** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 8 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 11 = 0.3% от 3,258; накопительно после промпта: 3,025 (92.8%) |
| Строка покрытия | 3,014 → 3,025 из 3,258 |

**Что не так:** `if (c) return true; else return false;`.

**Как исправлять:**
1. Заменить на `return c;`.

**Локации (11):**
- `diesel/TupleVisibility.java`:101, 144, 245
- `diesel/SelectQuery.java`:2493, 5511
- `diesel/checksum/ChecksummedPage.java`:137
- `diesel/concurrency/Lock.java`:89
- `diesel/partition/PartitionExchange.java`:159
- `diesel/partition/RangePartition.java`:79
- `diesel/SqlLexer.java`:140
- `diesel/storage/DelimitedByteParser.java`:123

**Примеры сообщений Sonar:**
- `Replace this if-then-else statement by a single return statement.` (11×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (11 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1126` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 11.

---

### Промпт 122. java:S3626 — Jump statements should not be redundant

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **11** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 6 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 11 = 0.3% от 3,258; накопительно после промпта: 3,036 (93.2%) |
| Строка покрытия | 3,025 → 3,036 из 3,258 |

**Что не так:** Лишний `continue`/`return` в конце блока.

**Как исправлять:**
1. Удалить избыточный jump.

**Локации (11):**
- `diesel/storage/avro/AvroRowStorage.java`:410, 418, 426, 434, 442
- `diesel/wal/WALSegment.java`:791, 795
- `diesel/concurrency/LockManager.java`:258
- `diesel/expression/sql/CanonicalSqlRewriter.java`:732
- `diesel/replication/LogicalDecoder.java`:108
- `diesel/sharding/DistributedInsertPlanner.java`:116

**Примеры сообщений Sonar:**
- `Remove this redundant jump.` (11×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (11 проблем) пересканировать SonarQube и убедиться, что `rules=java:S3626` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 11.

---

### Промпт 123. java:S100 — Method names should comply with a naming convention

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **10** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 4 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 10 = 0.3% от 3,258; накопительно после промпта: 3,046 (93.5%) |
| Строка покрытия | 3,036 → 3,046 из 3,258 |

**Что не так:** Имя метода не camelCase.

**Как исправлять:**
1. Переименовать метод и обновить вызовы.

**Локации (10):**
- `diesel/storage/page/O_DIRECT_Natives.java`:23, 35, 43, 56, 69, 77, 86
- `diesel/storage/page/FallbackIO.java`:222
- `diesel/storage/page/FileChannelIO.java`:239
- `diesel/storage/page/O_DIRECT_IO.java`:298

**Примеры сообщений Sonar:**
- `Rename this method name to match the regular expression '^[a-z][a-zA-Z0-9]*$'.` (10×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (10 проблем) пересканировать SonarQube и убедиться, что `rules=java:S100` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 10.

---

### Промпт 124. java:S117 — Local variable and method parameter names should comply with a naming convention

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **10** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 6 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 10 = 0.3% от 3,258; накопительно после промпта: 3,056 (93.8%) |
| Строка покрытия | 3,046 → 3,056 из 3,258 |

**Что не так:** Имя локальной переменной/параметра не camelCase.

**Как исправлять:**
1. Переименовать через IDE Rename.

**Локации (10):**
- `diesel/storage/page/FileChannelIO.java`:55, 56, 57
- `src/test/java/diesel/partition/PartitionInsertTest.java`:233, 234, 235
- `diesel/checksum/CRC32C.java`:107
- `diesel/storage/page/O_DIRECT_IO.java`:63
- `diesel/storage/page/O_DIRECT_Natives.java`:35
- `src/test/java/diesel/storage/page/O_DIRECT_Integration_Test.java`:129

**Примеры сообщений Sonar:**
- `Rename this local variable to match the regular expression '^[a-z][a-zA-Z0-9]*$'.` (10×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (10 проблем) пересканировать SonarQube и убедиться, что `rules=java:S117` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 10.

---

### Промпт 125. java:S3599 — Double Brace Initialization should not be used

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / BUG |
| Проблем в промпте | **7** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий |
| Покрытие | 7 = 0.2% от 3,258; накопительно после промпта: 3,063 (94.0%) |
| Строка покрытия | 3,056 → 3,063 из 3,258 |

**Что не так:** Инициализация через двойные фигурные скобки создаёт анонимный подкласс (лишний класс, проблемы с equals/сериализацией).

**Как исправлять:**
1. Создать коллекцию обычным способом и заполнить `put`/`add`/`Map.of`/`List.of` или передать в конструктор.

**Локации (7):**
- `diesel/Table.java`:593, 676, 685, 2233, 2526, 4515
- `diesel/schema/SchemaVersionRegistry.java`:225

**Примеры сообщений Sonar:**
- `Use another way to initialize this instance.` (7×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (7 проблем) пересканировать SonarQube и убедиться, что `rules=java:S3599` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 7.

---

### Промпт 126. java:S1488 — Local variables should not be declared and then immediately returned or thrown

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **7** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 7 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 7 = 0.2% от 3,258; накопительно после промпта: 3,070 (94.2%) |
| Строка покрытия | 3,063 → 3,070 из 3,258 |

**Что не так:** Переменная создаётся только чтобы сразу быть возвращённой/брошенной.

**Как исправлять:**
1. Возвращать/бросать выражение напрямую; если нужен понятный промежуточный шаг — вынести в метод с именем.

**Локации (7):**
- `diesel/SelectQuery.java`:6251
- `diesel/types/JsonbValue.java`:112
- `src/test/java/diesel/checksum/CRC32CThroughputTest.java`:146
- `src/test/java/diesel/FlusherThroughputTest.java`:151
- `src/test/java/diesel/JsonlNullSemanticsTest.java`:44
- `src/test/java/diesel/replication/raft/BaseRaftTest.java`:96
- `src/test/java/diesel/WALBackpressureTest.java`:70

**Примеры сообщений Sonar:**
- `Immediately return this expression instead of assigning it to the temporary variable "durationMs".` (1×)
- `Immediately return this expression instead of assigning it to the temporary variable "entry".` (1×)
- `Immediately return this expression instead of assigning it to the temporary variable "node".` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (7 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1488` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 7.

---

### Промпт 127. java:S5842 — Repeated patterns in regular expressions should not match the empty string

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / BUG |
| Проблем в промпте | **6** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 1 |
| Оценка усилий | Средний |
| Покрытие | 6 = 0.2% от 3,258; накопительно после промпта: 3,076 (94.4%) |
| Строка покрытия | 3,070 → 3,076 из 3,258 |

**Что не так:** Повторяющийся подшаблон может совпасть с пустой строкой.

**Как исправлять:**
1. Переписать квантификатор так, чтобы повторение требовало хотя бы один символ; добавить тест на пустой вход.

**Локации (6):**
- `diesel/types/TypeOperatorSql.java`:10

**Примеры сообщений Sonar:**
- `Rework this part of the regex to not match the empty string.` (6×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (6 проблем) пересканировать SonarQube и убедиться, что `rules=java:S5842` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 6.

---

### Промпт 128. java:S2293 — The diamond operator ("<>") should be used

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **6** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 6 = 0.2% от 3,258; накопительно после промпта: 3,082 (94.6%) |
| Строка покрытия | 3,076 → 3,082 из 3,258 |

**Что не так:** Тип-аргумент указан дважды `new ArrayList<String>()` вместо `new ArrayList<>()`.

**Как исправлять:**
1. Заменить на diamond `<>`; для анонимных классов (до Java 9) diamond недоступен — учесть.

**Локации (6):**
- `diesel/Table.java`:5956, 5984, 5999
- `diesel/Database.java`:1099, 1219
- `diesel/wal/WALWriter.java`:441

**Примеры сообщений Sonar:**
- `Replace the type specification in this constructor call with the diamond operator ("<>").` (6×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (6 проблем) пересканировать SonarQube и убедиться, что `rules=java:S2293` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 6.

---

### Промпт 129. java:S3012 — Arrays and lists should not be copied using loops

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **6** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий |
| Покрытие | 6 = 0.2% от 3,258; накопительно после промпта: 3,088 (94.8%) |
| Строка покрытия | 3,082 → 3,088 из 3,258 |

**Что не так:** Ручное копирование массива/списка циклом.

**Как исправлять:**
1. Использовать `Arrays.copyOf`/`System.arraycopy`/`Collections.addAll`/`new ArrayList<>(src)`.

**Локации (6):**
- `diesel/storage/json/JsonPathResolver.java`:79, 89, 158, 168
- `diesel/AggregateFunctions.java`:525
- `diesel/storage/avro/AvroPrimaryKeyIndex.java`:538

**Примеры сообщений Sonar:**
- `Use "Arrays.copyOf", "Arrays.asList", "Collections.addAll" or "System.arraycopy" instead.` (6×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (6 проблем) пересканировать SonarQube и убедиться, что `rules=java:S3012` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 6.

---

### Промпт 130. java:S116 — Field names should comply with a naming convention

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **5** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 5 = 0.2% от 3,258; накопительно после промпта: 3,093 (94.9%) |
| Строка покрытия | 3,088 → 3,093 из 3,258 |

**Что не так:** Имя поля не соответствует соглашению (camelCase / UPPER_SNAKE для констант).

**Как исправлять:**
1. Переименовать поле и обновить использования.

**Локации (5):**
- `diesel/storage/page/FileChannelIO.java`:32, 33
- `src/test/java/diesel/AvroComplexTypeTest.java`:56, 57
- `diesel/storage/page/O_DIRECT_IO.java`:20

**Примеры сообщений Sonar:**
- `Rename this field "NESTED_READ" to match the regular expression '^[a-z][a-zA-Z0-9]*$'.` (1×)
- `Rename this field "NESTED_WRITE" to match the regular expression '^[a-z][a-zA-Z0-9]*$'.` (1×)
- `Rename this field "o_directIO" to match the regular expression '^[a-z][a-zA-Z0-9]*$'.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (5 проблем) пересканировать SonarQube и убедиться, что `rules=java:S116` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 5.

---

### Промпт 131. java:S2386 — Mutable fields should not be "public static"

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **5** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 5 |
| Оценка усилий | Низкий |
| Покрытие | 5 = 0.2% от 3,258; накопительно после промпта: 3,098 (95.1%) |
| Строка покрытия | 3,093 → 3,098 из 3,258 |

**Что не так:** Публичное статическое мутабельное поле.

**Как исправлять:**
1. Сделать private/protected + getter, либо неизменяемым (`final`, `List.copyOf`, unmodifiable).

**Локации (5):**
- `diesel/net/WireProtocol.java`:45
- `diesel/replication/ReplicationWire.java`:52
- `diesel/storage/avro/DeflateLevelConfig.java`:69
- `diesel/storage/avro/SnappyOptimizedCodec.java`:47
- `diesel/storage/page/PageConfig.java`:28

**Примеры сообщений Sonar:**
- `Make this member "protected".` (5×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (5 проблем) пересканировать SonarQube и убедиться, что `rules=java:S2386` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 5.

---

### Промпт 132. java:S1075 — URIs should not be hardcoded

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **4** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 4 |
| Оценка усилий | Низкий |
| Покрытие | 4 = 0.1% от 3,258; накопительно после промпта: 3,102 (95.2%) |
| Строка покрытия | 3,098 → 3,102 из 3,258 |

**Что не так:** Захардкоженный URI/путь.

**Как исправлять:**
1. Вынести в конфиг/параметр/константу с возможностью переопределения.

**Локации (4):**
- `diesel/observability/AdminApiHandler.java`:19
- `diesel/observability/HealthCheck.java`:38
- `diesel/observability/MetricsHttpServer.java`:36
- `diesel/storage/avro/AvroMetrics.java`:75

**Примеры сообщений Sonar:**
- `Refactor your code to get this URI from a customizable parameter.` (4×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (4 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1075` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 4.

---

### Промпт 133. java:S1157 — Case insensitive string comparisons should be made without intermediate upper or lower casing

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **4** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 4 = 0.1% от 3,258; накопительно после промпта: 3,106 (95.3%) |
| Строка покрытия | 3,102 → 3,106 из 3,258 |

**Что не так:** Сравнение через `toLowerCase()/toUpperCase()` + `equals()`.

**Как исправлять:**
1. Использовать `equalsIgnoreCase` или нормализацию с `Locale.ROOT`.

**Локации (4):**
- `diesel/CliRepl.java`:617, 618
- `diesel/QueryParser.java`:5384
- `diesel/SubqueryParser.java`:680

**Примеры сообщений Sonar:**
- `Replace these toUpperCase()/toLowerCase() and equals() calls with a single equalsIgnoreCase() call.` (4×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (4 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1157` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 4.

---

### Промпт 134. java:S1612 — Lambdas should be replaced with method references

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **4** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 4 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 4 = 0.1% от 3,258; накопительно после промпта: 3,110 (95.5%) |
| Строка покрытия | 3,106 → 3,110 из 3,258 |

**Что не так:** Лямбда-обёртка над существующим методом.

**Как исправлять:**
1. Заменить на method reference `Type::method`.

**Локации (4):**
- `diesel/AdminUiSupport.java`:606
- `diesel/BTreeIndex.java`:755
- `diesel/Database.java`:450
- `diesel/executor/parallel/AggregateMerger.java`:57

**Примеры сообщений Sonar:**
- `Replace this lambda with method reference 'activeTransactions::size'.` (1×)
- `Replace this lambda with method reference 'samples::putIfAbsent'.` (1×)
- `Replace this lambda with method reference 'Session::getToken'.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (4 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1612` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 4.

---

### Промпт 135. java:S2147 — Catches should be combined

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **4** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 4 = 0.1% от 3,258; накопительно после промпта: 3,114 (95.6%) |
| Строка покрытия | 3,110 → 3,114 из 3,258 |

**Что не так:** Дублирующиеся `catch`-блоки.

**Как исправлять:**
1. Объединить в multi-catch `catch (A | B e)`.

**Локации (4):**
- `diesel/Database.java`:1899, 2369
- `diesel/storage/json/GsonStreamParser.java`:105
- `diesel/wal/WALWriter.java`:228

**Примеры сообщений Sonar:**
- `Combine this catch with the one at line 103, which has the same body.` (1×)
- `Combine this catch with the one at line 1895, which has the same body.` (1×)
- `Combine this catch with the one at line 221, which has the same body.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (4 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S2147` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 4.

---

### Промпт 136. java:S2676 — "Math.abs" and negation should not be used on numbers that could be "MIN_VALUE"

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / BUG |
| Проблем в промпте | **3** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий |
| Покрытие | 3 = 0.1% от 3,258; накопительно после промпта: 3,117 (95.7%) |
| Строка покрытия | 3,114 → 3,117 из 3,258 |

**Что не так:** Возможное переполнение при `Math.abs`/отрицании MIN_VALUE.

**Как исправлять:**
1. Использовать `Math.absExact`/`negateExact` или проверку границ.

**Локации (3):**
- `diesel/partition/HashPartition.java`:79, 103
- `diesel/SubqueryParser.java`:623

**Примеры сообщений Sonar:**
- `Use the original value instead.` (3×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (3 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S2676` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 3.

---

### Промпт 137. java:S899 — Return values should not be ignored when they contain the operation status code

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / BUG |
| Проблем в промпте | **3** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий |
| Покрытие | 3 = 0.1% от 3,258; накопительно после промпта: 3,120 (95.8%) |
| Строка покрытия | 3,117 → 3,120 из 3,258 |

**Что не так:** Игнорируется статусный boolean-результат операции.

**Как исправлять:**
1. Проверить и обработать результат либо явно задокументировать намеренный пропуск.

**Локации (3):**
- `diesel/DatabaseServer.java`:1347
- `diesel/SelectQuery.java`:3203
- `diesel/storage/avro/AvroSecondaryIndexManager.java`:413

**Примеры сообщений Sonar:**
- `Do something with the "boolean" value returned by "await".` (1×)
- `Do something with the "boolean" value returned by "delete".` (1×)
- `Do something with the "boolean" value returned by "hasNext".` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (3 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S899` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 3.

---

### Промпт 138. java:S101 — Class names should comply with a naming convention

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **3** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 3 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 3 = 0.1% от 3,258; накопительно после промпта: 3,123 (95.9%) |
| Строка покрытия | 3,120 → 3,123 из 3,258 |

**Что не так:** Имя класса не PascalCase.

**Как исправлять:**
1. Переименовать класс и файл, обновить ссылки.

**Локации (3):**
- `diesel/storage/page/O_DIRECT_BufferPool.java`:14
- `diesel/storage/page/O_DIRECT_IO.java`:15
- `diesel/storage/page/O_DIRECT_Natives.java`:6

**Примеры сообщений Sonar:**
- `Rename this class name to match the regular expression '^[A-Z][a-zA-Z0-9]*$'.` (3×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (3 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S101` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 3.

---

### Промпт 139. java:S1155 — "Collection.isEmpty()" should be used to test for emptiness

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **3** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 3 = 0.1% от 3,258; накопительно после промпта: 3,126 (95.9%) |
| Строка покрытия | 3,123 → 3,126 из 3,258 |

**Что не так:** Проверка размера коллекции вместо `isEmpty()`.

**Как исправлять:**
1. Заменить на `isEmpty()`/`!isEmpty()`.

**Локации (3):**
- `diesel/ShowCreateTableQuery.java`:128, 154
- `diesel/CliRepl.java`:314

**Примеры сообщений Sonar:**
- `Use isEmpty() to check whether the collection is empty or not.` (3×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (3 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1155` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 3.

---

### Промпт 140. java:S2272 — "Iterator.next()" methods should throw "NoSuchElementException"

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / BUG |
| Проблем в промпте | **2** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 3,128 (96.0%) |
| Строка покрытия | 3,126 → 3,128 из 3,258 |

**Что не так:** `next()` не бросает `NoSuchElementException` при отсутствии элемента.

**Как исправлять:**
1. Проверять `hasNext()` и бросать `NoSuchElementException`.

**Локации (2):**
- `diesel/SelectQuery.java`:5537
- `diesel/storage/avro/AvroReadIterator.java`:46

**Примеры сообщений Sonar:**
- `Add a "NoSuchElementException" for iteration beyond the end of the collection.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S2272` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 141. java:S1125 — Boolean literals should not be redundant

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **2** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 3,130 (96.1%) |
| Строка покрытия | 3,128 → 3,130 из 3,258 |

**Что не так:** Лишние `true`/`false` в логических выражениях.

**Как исправлять:**
1. Упростить условие/возврат.

**Локации (2):**
- `diesel/setop/SetOperationParser.java`:62, 99

**Примеры сообщений Sonar:**
- `Remove the unnecessary boolean literal.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1125` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 142. java:S1220 — The default unnamed package should not be used

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **2** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 3,132 (96.1%) |
| Строка покрытия | 3,130 → 3,132 из 3,258 |

**Что не так:** Класс в пакете по умолчанию.

**Как исправлять:**
1. Перенести в именованный пакет.

**Локации (2):**
- `src/test/java/diesel/checksum/SimpleChecksumTest.java`:
- `src/test/java/diesel/TransactionDebugTest.java`:

**Примеры сообщений Sonar:**
- `Move this file to a named package.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1220` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 143. java:S1301 — "switch" statements should have at least 3 "case" clauses

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **2** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 3,134 (96.2%) |
| Строка покрытия | 3,132 → 3,134 из 3,258 |

**Что не так:** Маленький `switch` (1–2 ветки).

**Как исправлять:**
1. Заменить на `if/else`.

**Локации (2):**
- `diesel/Database.java`:5630
- `diesel/QueryParser.java`:8537

**Примеры сообщений Sonar:**
- `Replace this "switch" statement by "if" statements to increase readability.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1301` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 144. java:S1602 — Lambdas containing only one statement should not nest this statement in a block

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **2** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 3,136 (96.3%) |
| Строка покрытия | 3,134 → 3,136 из 3,258 |

**Что не так:** Лямбда с одним выражением в блоке `{ return ...; }`.

**Как исправлять:**
1. Убрать блок и `return`.

**Локации (2):**
- `diesel/BTreeIndex.java`:755
- `diesel/SyncReplicationCoordinator.java`:138

**Примеры сообщений Sonar:**
- `Remove useless curly braces around statement` (1×)
- `Remove useless curly braces around statement and then remove useless return keyword` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1602` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 145. java:S1640 — Maps with keys that are enum values should use the EnumMap implementation

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **2** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 3,138 (96.3%) |
| Строка покрытия | 3,136 → 3,138 из 3,258 |

**Что не так:** `HashMap<Enum, V>` вместо `EnumMap`.

**Как исправлять:**
1. Заменить на `new EnumMap<>(EnumType.class)`.

**Локации (2):**
- `diesel/net/messages/MessageCodecRegistry.java`:12
- `diesel/SubqueryResolver.java`:48

**Примеры сообщений Sonar:**
- `Convert this Map to an EnumMap.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1640` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 146. java:S1643 — Strings should not be concatenated using '+' in a loop

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **2** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 3,140 (96.4%) |
| Строка покрытия | 3,138 → 3,140 из 3,258 |

**Что не так:** Конкатенация строк в цикле через `+`.

**Как исправлять:**
1. Использовать `StringBuilder`/`StringJoiner`.

**Локации (2):**
- `diesel/storage/json/JsonPathResolver.java`:84, 163

**Примеры сообщений Sonar:**
- `Use a StringBuilder instead.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1643` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 147. java:S1659 — Multiple variables should not be declared on the same line

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **2** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 3,142 (96.4%) |
| Строка покрытия | 3,140 → 3,142 из 3,258 |

**Что не так:** Несколько объявлений переменных в одной строке.

**Как исправлять:**
1. Разделить объявления по строкам.

**Локации (2):**
- `diesel/storage/avro/AvroBackupManager.java`:441, 442

**Примеры сообщений Sonar:**
- `Declare "durationNanos" on a separate line.` (1×)
- `Declare "source" and all following declarations on a separate line.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S1659` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 148. java:S2094 — Classes should not be empty

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **2** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 3,144 (96.5%) |
| Строка покрытия | 3,142 → 3,144 из 3,258 |

**Что не так:** Пустой класс.

**Как исправлять:**
1. Удалить, сделать интерфейсом или наполнить.

**Локации (2):**
- `diesel/net/libpq/LibpqMessageDecoder.java`:282, 302

**Примеры сообщений Sonar:**
- `Remove this empty class, write its code or make it an "interface".` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S2094` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 149. java:S2160 — Subclasses that add fields to classes that override "equals" should also override "equals"

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **2** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 3,146 (96.6%) |
| Строка покрытия | 3,144 → 3,146 из 3,258 |

**Что не так:** Подкласс добавляет поля, но не переопределяет `equals`.

**Как исправлять:**
1. Переопределить `equals`/`hashCode` или использовать композицию.

**Локации (2):**
- `diesel/storage/JsonlBlockManager.java`:123
- `diesel/wal/WALManager.java`:763

**Примеры сообщений Sonar:**
- `Override the "equals" method in this class.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S2160` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 150. java:S2737 — "catch" clauses should do more than rethrow

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **2** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 3,148 (96.6%) |
| Строка покрытия | 3,146 → 3,148 из 3,258 |

**Что не так:** `catch`, который только перебрасывает исключение.

**Как исправлять:**
1. Удалить блок или добавить контекст/логирование.

**Локации (2):**
- `diesel/net/WireProtocol.java`:147
- `diesel/QueryParser.java`:8198

**Примеры сообщений Sonar:**
- `Add logic to this catch clause or eliminate it and rethrow the exception automatically.` (2×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S2737` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 151. java:S4276 — Functional Interfaces should be as specialised as possible

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **2** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий |
| Покрытие | 2 = 0.1% от 3,258; накопительно после промпта: 3,150 (96.7%) |
| Строка покрытия | 3,148 → 3,150 из 3,258 |

**Что не так:** Используется обобщённый функциональный интерфейс с боксом вместо примитивного.

**Как исправлять:**
1. Заменить на `ToIntFunction`/`ToLongFunction`/`ToDoubleFunction` и т.п.

**Локации (2):**
- `diesel/SqlParsingUtils.java`:162
- `diesel/storage/avro/RangePartitionStrategy.java`:159

**Примеры сообщений Sonar:**
- `Refactor this code to use the more specialised Functional Interface 'ToDoubleFunction<Object>'` (1×)
- `Refactor this code to use the more specialised Functional Interface 'UnaryOperator<String>'` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (2 проблемы) пересканировать SonarQube и убедиться, что `rules=java:S4276` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 2.

---

### Промпт 152. java:S1153 — "String.valueOf()" should not be appended to a "String"

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 3,151 (96.7%) |
| Строка покрытия | 3,150 → 3,151 из 3,258 |

**Что не так:** `append(String.valueOf(x))` избыточен.

**Как исправлять:**
1. Заменить на `append(x)` (учесть перегрузку для `char[]`).

**Локации (1):**
- `diesel/array/ArrayGinIndex.java`:141

**Примеры сообщений Sonar:**
- `Directly append the argument of String.valueOf().` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1153` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 153. java:S1165 — Exception classes should have final fields

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 3,152 (96.7%) |
| Строка покрытия | 3,151 → 3,152 из 3,258 |

**Что не так:** Не-final поле в классе исключения.

**Как исправлять:**
1. Сделать поле `final`.

**Локации (1):**
- `diesel/storage/avro/AvroDataValidator.java`:171

**Примеры сообщений Sonar:**
- `Make this "errors" field final.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1165` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 154. java:S1264 — A "while" loop should be used instead of a "for" loop

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 3,153 (96.8%) |
| Строка покрытия | 3,152 → 3,153 из 3,258 |

**Что не так:** `for` без инициализации/инкремента.

**Как исправлять:**
1. Заменить на `while`.

**Локации (1):**
- `diesel/QueryParser.java`:5116

**Примеры сообщений Sonar:**
- `Replace this "for" loop with a "while" loop.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S1264` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 155. java:S4034 — "Stream" call chains should be simplified when possible

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 3,154 (96.8%) |
| Строка покрытия | 3,153 → 3,154 из 3,258 |

**Что не так:** `filter(...).findAny().isPresent()` заменяется `anyMatch(...)`.

**Как исправлять:**
1. Упростить цепочку: `anyMatch`, `noneMatch`, `allMatch` или `count() == 0` → `isEmpty` для коллекций.

**Локации (1):**
- `diesel/backup/PhysicalRestore.java`:205

**Примеры сообщений Sonar:**
- `Replace this "filter().findAny().isPresent()" chain with "anyMatch()".` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S4034` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 156. java:S4201 — Null checks should not be used with "instanceof"

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 3,155 (96.8%) |
| Строка покрытия | 3,154 → 3,155 из 3,258 |

**Что не так:** `if (x != null && x instanceof Foo)` — проверка `null` избыточна.

**Как исправлять:**
1. Убрать проверку `null`; `instanceof` для `null` возвращает `false`.

**Локации (1):**
- `diesel/partition/RangePartition.java`:128

**Примеры сообщений Sonar:**
- `Remove this unnecessary null check; "instanceof" returns false for nulls.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S4201` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

### Промпт 157. java:S6205 — Switch arrow labels should not use redundant keywords

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **MINOR** / CODE_SMELL |
| Проблем в промпте | **1** |
| Фаза | 3 — MINOR |
| Файлов затронуто | 1 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 1 = 0.0% от 3,258; накопительно после промпта: 3,156 (96.9%) |
| Строка покрытия | 3,155 → 3,156 из 3,258 |

**Что не так:** В `case X -> { ... }` лишний блок/`yield` для одного выражения.

**Как исправлять:**
1. Убрать фигурные скобки и `yield`, оставить выражение.

**Локации (1):**
- `diesel/recovery/UndoPhase.java`:183

**Примеры сообщений Sonar:**
- `Remove this redundant block.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (1 проблема) пересканировать SonarQube и убедиться, что `rules=java:S6205` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 1.

---

## ℹ️ INFO — Фаза 4 (102 проблемы, 7 промптов)

### Промпт 158. java:S6539 — Classes should not depend on an excessive number of classes (aka Monster Class)

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **INFO** / CODE_SMELL |
| Проблем в промпте | **35** |
| Фаза | 4 — INFO |
| Файлов затронуто | 10 |
| Оценка усилий | Высокий |
| Покрытие | 35 = 1.1% от 3,258; накопительно после промпта: 3,191 (97.9%) |
| Строка покрытия | 3,156 → 3,191 из 3,258 |

**Что не так:** Класс зависит от слишком большого числа других классов — «монстр-класс» с множеством ответственностей.

**Как исправлять:**
1. Выделить вспомогательные классы/пакеты по ответственностям (например парсинг/планирование/исполнение).
2. Разбивать постепенно, оставляя публичный фасад и покрывая поведение тестами.
3. INFO-правило: делать после BLOCKER/CRITICAL/MAJOR.

**Локации (35):**
- `diesel/QueryParser.java`:121, 471, 487, 682, 723, 739, 789, 826, 887, 931, 961, 1002, 1019
- `diesel/SelectQuery.java`:109, 682, 717, 732, 747, 776, 791, 812, 933
- `diesel/Table.java`:164, 270, 920, 966, 2724
- `diesel/Database.java`:235, 3151
- `diesel/AdminUiSupport.java`:38
- `diesel/DatabaseClient.java`:65
- `diesel/DatabaseServer.java`:40
- `diesel/ExplainQuery.java`:29
- `diesel/QueryOptimizer.java`:39
- `diesel/storage/JsonlRowStorage.java`:108

**Примеры сообщений Sonar:**
- `Split this âMonster Classâ into smaller and more specialized ones to reduce its dependencies on other classes from 69 to the maximum authorized 20 or less.` (6×)
- `Split this âMonster Classâ into smaller and more specialized ones to reduce its dependencies on other classes from 81 to the maximum authorized 20 or less.` (3×)
- `Split this âMonster Classâ into smaller and more specialized ones to reduce its dependencies on other classes from 82 to the maximum authorized 20 or less.` (3×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (35 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6539` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 35.

---

### Промпт 159. java:S1133 — Deprecated code should be removed

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **INFO** / CODE_SMELL |
| Проблем в промпте | **16** |
| Фаза | 4 — INFO |
| Файлов затронуто | 4 |
| Оценка усилий | Средний |
| Покрытие | 16 = 0.5% от 3,258; накопительно после промпта: 3,207 (98.4%) |
| Строка покрытия | 3,191 → 3,207 из 3,258 |

**Что не так:** Устаревший код всё ещё присутствует.

**Как исправлять:**
1. Удалить после миграции вызовов или заменить на актуальный API.

**Локации (16):**
- `diesel/storage/CsvRowStorage.java`:435, 444, 454, 464, 474
- `diesel/storage/DelimitedIndexManager.java`:774, 799, 814, 824, 834
- `diesel/storage/TsvRowStorage.java`:408, 417, 427, 437, 447
- `diesel/partition/PartitionManager.java`:152

**Примеры сообщений Sonar:**
- `Do not forget to remove this deprecated code someday.` (16×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (16 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1133` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 16.

---

### Промпт 160. java:S6541 — Methods should not perform too many tasks (aka Brain method)

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **INFO** / CODE_SMELL |
| Проблем в промпте | **14** |
| Фаза | 4 — INFO |
| Файлов затронуто | 11 |
| Оценка усилий | Высокий |
| Покрытие | 14 = 0.4% от 3,258; накопительно после промпта: 3,221 (98.9%) |
| Строка покрытия | 3,207 → 3,221 из 3,258 |

**Что не так:** «Мозговой» метод: много строк, высокая сложность и вложенность — тяжело понимать и тестировать.

**Как исправлять:**
1. Разбить метод на фазы/шаги (extract method), выделить именованные подзадачи.
2. Связано с S3776: рефакторинг сложности закрывает оба правила.
3. INFO-правило: планировать вместе с S3776.

**Локации (14):**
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

**Примеры сообщений Sonar:**
- `A "Brain Method" was detected. Refactor it to reduce at least one of the following metrics: LOC from 105 to 64, Complexity from 21 to 14, Nesting Level from 4 to 2, Number of Variables from 20 to 6.` (1×)
- `A "Brain Method" was detected. Refactor it to reduce at least one of the following metrics: LOC from 105 to 64, Complexity from 23 to 14, Nesting Level from 5 to 2, Number of Variables from 22 to 6.` (1×)
- `A "Brain Method" was detected. Refactor it to reduce at least one of the following metrics: LOC from 125 to 64, Complexity from 35 to 14, Nesting Level from 5 to 2, Number of Variables from 25 to 6.` (1×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (14 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6541` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 14.

---

### Промпт 161. java:S1135 — Track uses of "TODO" tags

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **INFO** / CODE_SMELL |
| Проблем в промпте | **11** |
| Фаза | 4 — INFO |
| Файлов затронуто | 8 |
| Оценка усилий | Низкий |
| Покрытие | 11 = 0.3% от 3,258; накопительно после промпта: 3,232 (99.2%) |
| Строка покрытия | 3,221 → 3,232 из 3,258 |

**Что не так:** Незакрытый TODO.

**Как исправлять:**
1. Выполнить, удалить или оформить ссылкой на issue.

**Локации (11):**
- `diesel/SelectQuery.java`:1653, 1725, 1738
- `diesel/Database.java`:1130, 1255
- `diesel/DatabaseServer.java`:1026
- `diesel/logging/DieselLogConfig.java`:493
- `diesel/logging/DieselRedactionTurboFilter.java`:57
- `diesel/logging/DieselSamplingTurboFilter.java`:116
- `src/test/java/diesel/logging/DieselAsyncAppenderTest.java`:390
- `src/test/java/diesel/logging/DieselRedactionTurboFilterTest.java`:126

**Примеры сообщений Sonar:**
- `Complete the task associated to this TODO comment.` (11×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (11 проблем) пересканировать SonarQube и убедиться, что `rules=java:S1135` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 11.

---

### Промпт 162. java:S6208 — Comma-separated labels should be used in Switch with colon case

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **INFO** / CODE_SMELL |
| Проблем в промпте | **11** |
| Фаза | 4 — INFO |
| Файлов затронуто | 5 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 11 = 0.3% от 3,258; накопительно после промпта: 3,243 (99.5%) |
| Строка покрытия | 3,232 → 3,243 из 3,258 |

**Что не так:** Пустые `case A: case B:` можно записать компактнее `case A, B:`.

**Как исправлять:**
1. Объединить пустые метки через запятую; тело перенести в общую ветку.

**Локации (11):**
- `diesel/logging/DieselLogConfig.java`:255, 260, 267
- `diesel/storage/avro/AdaptiveCompressionManager.java`:473, 477
- `diesel/storage/avro/AvroCompressionConfig.java`:172, 176
- `diesel/storage/avro/AvroDataValidator.java`:687, 691
- `diesel/storage/avro/SchemaConflictResolver.java`:637, 642

**Примеры сообщений Sonar:**
- `Merge the previous cases into this one using comma-separated label.` (11×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (11 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6208` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 11.

---

### Промпт 163. java:S5786 — JUnit5 test classes and methods should have default package visibility

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **INFO** / CODE_SMELL |
| Проблем в промпте | **9** |
| Фаза | 4 — INFO |
| Файлов затронуто | 2 |
| Оценка усилий | Низкий (механическая/IDE-автозамена) |
| Покрытие | 9 = 0.3% от 3,258; накопительно после промпта: 3,252 (99.8%) |
| Строка покрытия | 3,243 → 3,252 из 3,258 |

**Что не так:** `public` у JUnit 5 теста избыточен.

**Как исправлять:**
1. Убрать `public`.

**Локации (9):**
- `src/test/java/diesel/net/messages/WireProtocolSecurityTest.java`:17, 20, 35, 55, 87, 107, 129, 149
- `src/test/java/diesel/replication/raft/SplitBrainTest.java`:23

**Примеры сообщений Sonar:**
- `Remove this 'public' modifier.` (9×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (9 проблем) пересканировать SonarQube и убедиться, что `rules=java:S5786` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 9.

---

### Промпт 164. java:S6548 — The Singleton design pattern should be used with care

| Параметр | Значение |
|----------|----------|
| Критичность / тип | **INFO** / CODE_SMELL |
| Проблем в промпте | **6** |
| Фаза | 4 — INFO |
| Файлов затронуто | 6 |
| Оценка усилий | Средний |
| Покрытие | 6 = 0.2% от 3,258; накопительно после промпта: 3,258 (100.0%) |
| Строка покрытия | 3,252 → 3,258 из 3,258 |

**Что не так:** Обнаружена реализация Singleton — сложно тестировать, глобальное состояние, проблемы с загрузкой классов.

**Как исправлять:**
1. Рассмотреть внедрение зависимости (DI) или передачу экземпляра явно.
2. Если singleton нужен — сделать инициализацию потокобезопасной (static holder / enum) и документировать.
3. INFO-правило: не блокер.

**Локации (6):**
- `diesel/observability/MetricsRegistry.java`:30
- `diesel/QueryOptimizer.java`:39
- `diesel/QueryProfiler.java`:42
- `diesel/storage/avro/AvroAuditLogger.java`:48
- `diesel/storage/avro/AvroMetrics.java`:54
- `diesel/trigger/TriggerPriorityComparator.java`:6

**Примеры сообщений Sonar:**
- `A Singleton implementation was detected. Make sure the use of the Singleton pattern is required and the implementation is the right one for the context.` (6×)

**Как проверить:** после правок выполнить `make compile`, затем профильные тесты; после завершения всего правила (6 проблем) пересканировать SonarQube и убедиться, что `rules=java:S6548` возвращает `total=0`. Для этого промпта ожидать уменьшение счётчика правила на 6.

---

## Финальная валидация (после всех промптов)

1. Запустить полный скан (`sonar-scanner` из раздела «Общие правила выполнения»).
2. Проверить: `api/issues/search?componentKeys=diesel&resolved=false` → `total=0`.
3. Проверить, что `api/measures/component?component=diesel&metricKeys=sqale_index,reliability_rating,coverage` показывает: sqale_index ↓, reliability_rating A (0 BUG), coverage > 0% (после подключения JaCoCo-отчёта).
4. Сформировать `analytics/sonar10.md` и `analytics/sonaranalytics10.md` с новыми метриками; обновить при необходимости этот план для остатка.

---

*Документ создан на основе данных sonar9.md / sonaranalytics9.md: 3,258 проблем, 155 правил, 164 промптов.*
