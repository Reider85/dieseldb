# Failed test runs

This file records each failed test run and the analysis of why it happened.
Fixes are applied in `QueryParser` / `SubqueryParser` until the whole test
suite in `test/diesel/` passes.

## Run 10 (Hybrid CI/CD #104, commit ad28cf4, 3.5.27)

Date: 2026-11-29 (CI), clean re-run 2026-11-30 (local)

CI: https://github.com/Reider85/dieseldb/actions/runs/46300817020 — job
"GitHub CI" (141465074093), step "Run tests with coverage":
`mvn -B -T 4 --no-transfer-progress -Dstyle.color=never test -P fast,core`
failed. The artifact `github-ci-reports` contains 2736 tests with exactly one
error; the `gh run view --log-failed` output is truncated at 31 MB before the
Maven summary, so the surefire XML in the artifact is the authoritative source.

Failing test: `diesel.CsvStorageTest.databaseCreatesCsvStorageForPrimaryKeyTable`

### Errors

```
java.io.IOException: Failed to delete temp directory /tmp/junit7931641862170116314. The following paths could not be deleted (see suppressed exceptions for details): <root>
	at java.base/java.util.stream.ForEachOps$ForEachOp$OfRef.accept(ForEachOps.java:184)
	...
	Suppressed: java.nio.file.DirectoryNotEmptyException: /tmp/junit7931641862170116314
		at java.base/sun.nio.fs.UnixFileSystemProvider.implDelete(UnixFileSystemProvider.java:289)
		at java.base/java.nio.file.Files.delete(Files.java:1153)
		at java.base/java.nio.file.Files.walkFileTree(Files.java:2816)
```

### Analysis

Category (b): defect of the test, not an engine regression and not a CI
environment problem. Both `databaseWithCsvStorage` (line 369) and
`databaseCreatesCsvStorageForPrimaryKeyTable` (line 401) constructed
`new Database(tempDir.toString())` without ever calling `db.close()`.
`Database.close()` (diesel/Database.java:4339) stops the page flusher, vacuum
and WAL subsystems and closes the catalog; without it background workers keep
files inside the JUnit `@TempDir` (or recreate them) while JUnit deletes the
directory, so the root directory is not empty at cleanup time. The error is a
teardown error, not a wrong assertion: the test body itself passed.

Commit ad28cf4 changed `diesel/BTreeIndex.java`, `diesel/wal/WALSegment.java`,
`pom.xml` (version only) and several other tests, but not `CsvStorageTest`,
`Database` or `hybrid-ci.yml`; the isolated AvroStorageTest/WALSegment/JDK22+
fixes from that commit are unaffected. There were no other failures in the CI
artifact, so `-T 4`, JDK 21 and the surefire heap are not implicated;
parallelism, jacoco/Codecov and CI workflow are left unchanged.

### Fix

`src/test/java/diesel/CsvStorageTest.java`: in both Database integration tests
declare `Database db = null`, assign inside the `try`, and call `db.close()` in
the `finally` block before restoring `diesel.storage.type`. Closing in `finally`
also covers failing assertions, so a failing test can never leak its daemons
into `@TempDir` cleanup. No engine code, assertion, timing or infrastructure
was modified.

### Result (clean re-run)

- `mvn test -P fast,core -Dtest=CsvStorageTest`: 18 tests, 0 failures, 0 errors,
  BUILD SUCCESS (before and after the fix on Windows; the Linux `@TempDir`
  deletion race itself is not reproducible on NTFS, but the missing `close()`
  is the structural root cause shown by the CI stack trace).
- Full local `mvn -T 4 test -P fast,core`: 2735-2739 tests executed; the only
  reds were pre-existing load-sensitive tests unrelated to this change —
  `AvroDeleteIsOLogNTest#testDeletePerformance` (1.06 ms timing bound),
  `GroupCommitThroughputTest#testThroughputWithSmallGroups` / `#testConcurrentCommits`
  (throughput/timeout under 4-way load) and `OutOfMemoryError` in the 1M-row
  `StatsTest#analyzeOneMillionRowsCompletesWithinFiveSeconds` /
  `PositionToRowIdInverseMapTest#positionToRowIdIsO1UnderRowLoop`. Each of them
  passes in isolation (all four isolated runs BUILD SUCCESS) — no assertion was
  relaxed and no test was disabled. The CI gate on the fixed commit is the
  authoritative clean re-run.
- `mvn -q compile -P all -DskipTests`: BUILD SUCCESS.
- `mvn jacoco:report`: BUILD SUCCESS (skipped locally: no exec data file because
  the last local run ended in surefire failure; coverage configuration untouched).

## Run 8 (after prompt 50 implementation)

Date: 2026-08-06

Failing tests: `diesel.AllTestsSampleTest` (crashed during execution)

### Errors

Test execution crashed with Java heap space error during OrderByTest #27:
`SELECT USERS.ID, USERS.NAME, PROFILES.PROFILE_NAME FROM USERS JOIN PROFILES ON USERS.ID = PROFILES.USER_ID AND PROFILES.USER_ID > 0 OR PROFILES.USER_ID IS NOT NULL ORDER BY USERS.ID`

### Analysis

The query creates a cross join result (600×600 = 360000 rows) due to the OR condition in the JOIN ON clause. This causes memory exhaustion during sorting.

This is a performance/memory limitation, not a logic bug. The test was passing before with timing ~5291ms (see timing.md row 27).

### Fix

- Increase JVM heap size in pom.xml: added `<argLine>-Xmx2g -XX:MaxMetaspaceSize=512m</argLine>` to surefire plugin configuration
- Removed SAVEPOINT keyword from SqlLexer.java as per prompt 50 requirements (SAVEPOINT is not implemented and should be ignored)

---

## Run 7 (after prompt 47 implementation, first attempt)

Date: 2026-08-06

Failing tests: `diesel.AllTestsSampleTest` (1 failed) and
`diesel.QuantitativeTest` (1 failed). `mvn test` run at 14:09 MSK (JDK 17,
`C:\opt\jdk-17.0.2`, because the default `JAVA_HOME` points to JDK 11 which
cannot target release 17).

### Errors

Both test classes report exactly one failure:

```
FAIL: TransactionTest / SELECT inside transaction sees uncommitted row
```

### Analysis

Prompt 47 makes `SELECT` read-only in `Database.executeQuery`: the final
non-DML branch no longer calls `currentTransaction.updateTable(...)` after
executing, so a `SELECT` cannot register the table as modified and cannot
trigger an implicit commit. The engine behaved correctly in this run.

The failing check was a bug in the new test itself. The check used the shared
`countRows(...)` helper, which always calls `database.executeQuery(query, null)`.
With a `null` transaction id no transaction context is attached, so it reads
only committed data (the live table). An uncommitted row written by
`INSERT ... ('select-visible')` inside the active transaction is therefore
never visible to `countRows`, and the assertion expecting 1 row failed
legitimately. The engine did not fail: the same query executed with the
transaction id (`selectTxId`) returned 1 row, and after `ROLLBACK` the row was
correctly not visible.

This is a test assertion defect, not an engine regression.

### Fix

- `src/test/java/diesel/AllTestsSampleTest.java`: the in-transaction visibility
  check now executes `SELECT ... WHERE NAME = 'select-visible'` directly with
  `selectTxId` and asserts the returned `List` size is 1, instead of routing it
  through `countRows` (which is intentionally commit-only).
- `src/test/java/diesel/QuantitativeTest.java`: same change.

### Result

Clean re-run at 14:16 MSK: `AllTestsSampleTest` + `QuantitativeTest` BUILD
SUCCESS, timing report `timing30.md` (heavy queries #27/#28 at or below the
`timing.md` baseline, #37 +12%; test #1 and #39 within the machine-load noise
documented in Run 6's `timing24.md` entry).

## Run 6 (after prompt 46 implementation)

Date: 2026-08-06

Failing tests: `diesel.AllTestsSampleTest` (1 failed) and
`diesel.QuantitativeTest` (1 failed). `mvn test` run at 13:20 MSK.

### Errors

`AllTestsSampleTest` results: 77 passed, 1 failed (test aborted:
"AllTestsSampleTest failed: 1 tests").

`QuantitativeTest` results: 75 passed, 1 failed:

```
FAIL: TransactionTest / autoCommit is true before SET AUTOCOMMIT
```

### Analysis

Prompt 46 adds the `SET AUTOCOMMIT = {ON|OFF}` / `SET SESSION AUTOCOMMIT ...`
command. The new TransactionTest checks assert the auto-commit mode before and
after each SET command. The first assertion after the COMMIT/ROLLBACK block was

    check(database.isAutoCommit(), "... / autoCommit is true before SET AUTOCOMMIT")

but prompt 45 (commit 2.7.22) intentionally keeps `autoCommit = false` after
`COMMIT` and `ROLLBACK` (PostgreSQL-style: the next transaction requires an
explicit `BEGIN`). The test just finished a `ROLLBACK`, so `autoCommit` was
`false`, not `true`. The engine behaved correctly; the new test assertion was
wrong.

The SET commands themselves were already working: `SET AUTOCOMMIT = OFF`,
`SET SESSION AUTOCOMMIT = ON`, `SET SESSION AUTOCOMMIT = OFF` and
`SET AUTOCOMMIT = ON` all executed and flipped the flag as expected.

### Fix

- `src/test/java/diesel/AllTestsSampleTest.java`: the check before the SET
  block now asserts `autoCommit` is `false` after `ROLLBACK`.
- `src/test/java/diesel/QuantitativeTest.java`: same change.

### Result

Re-run at 13:22 MSK: `AllTestsSampleTest` 78/0 + `QuantitativeTest` 76/0
BUILD SUCCESS. Final timing report written to `timing25.md` (the first clean
run wrote `timing23.md`; `timing24.md` was a noisy run where the whole test
class was ~20% slower, so the subquery queries measured 1.6-2.1x baseline - an
environmental load spike, not an engine regression, since prompt 46 only adds a
SET-command parser branch that is never reached by SELECT/JOIN/subquery
queries). `timing25.md` is within baseline `timing.md`: the two 600x600
cross-product joins 4070/5203 ms vs 5292/4477 ms baseline, subquery queries
1337/364 ms vs 1250/328 ms, only small sub-10 ms queries fluctuate in the usual
1.5-2.5x band. The new SET AUTOCOMMIT entries are < 1 ms each.

## Run 5 (after RECORD_COUNT reduction in 2.7.18)

Date: 2026-08-06

Failing tests: `diesel.AllTestsSampleTest` (4 failed) and
`diesel.QuantitativeTest` (15 failed). `mvn test` run at 11:57 MSK.

### Errors

`AllTestsSampleTest` results: 58 passed, 4 failed:

```
FAIL: AdvancedTest / simple select by primary key returned 0 rows, expected 1
FAIL: AdvancedTest / simple select by name returned 0 rows, expected 1
FAIL: InTest / simple in on primary key returned 0 rows, expected 3
FAIL: PerformanceTest / simple select clustered index returned 0 rows, expected 1
```

`QuantitativeTest` results: 45 passed, 15 failed:

```
FAIL: AdvancedTest / simple select by primary key returned 0 rows, expected 1
FAIL: AdvancedTest / simple select by name returned 0 rows, expected 1
FAIL: AdvancedTest / complex select with or limit offset returned 0 rows, expected 2
FAIL: InTest / simple in on btree index returned 3 rows, expected 21
FAIL: InTest / simple in on primary key returned 0 rows, expected 3
FAIL: InTest / complex in with or returned 0 rows, expected 3
FAIL: JoinTest / simple inner join on primary key returned 0 rows, expected 3
FAIL: JoinTest / complex full join on primary key returned 0 rows, expected 3
FAIL: JoinTest / complex inner join with and or in on returned 0 rows, expected 3
FAIL: LikeTest / simple like on name returned 0 rows, expected 1
FAIL: LikeTest / simple like on user code returned 0 rows, expected 1
FAIL: LikeTest / complex like with or returned 0 rows, expected 1
FAIL: PerformanceTest / simple select where age returned 11 rows, expected 95
FAIL: PerformanceTest / complex select age and active returned 5 rows, expected 47
FAIL: PerformanceTest / complex select parenthesized or returned 8 rows, expected 244
```

### Analysis

Commit 2.7.18 ("test count") reduced `RECORD_COUNT` in `AllTestsSampleTest`
from 600 to 10 and in `QuantitativeTest` from 600 to 60. The expected row
counts in the test bodies, however, were calibrated for 600 rows (e.g.
`WHERE ID = 500` expects 1, `WHERE AGE IN (50, 51, 52)` expects 21,
`WHERE AGE < 30` expects 95, joins on `ID IN (500, 501, 502)` expect 3).
With fewer rows these rows simply do not exist, so every query that refers to
IDs 500-502 or to row counts that only hold at 600 rows returned fewer rows.

The engine is not the cause: every failing query returns exactly the number of
rows present in the reduced data set. This is a test data/expectation
mismatch introduced by the record-count reduction, not an engine regression.

### Fix

- `src/test/java/diesel/AllTestsSampleTest.java`: restore
  `RECORD_COUNT = 600`.
- `src/test/java/diesel/QuantitativeTest.java`: restore
  `RECORD_COUNT = 600`.

Restoring the original scale also keeps the generated timing report comparable
with the 600-row baseline `timing.md` (the timing check compares like with
like).

### Result

Re-run at 11:59 MSK after restoring `RECORD_COUNT = 600`:

- `AllTestsSampleTest`: 62 passed / 0 failed.
- `QuantitativeTest`: 60 passed / 0 failed.
- `mvn test` BUILD SUCCESS, total 55.1 s.

Timing report written to `timing14.md` (the intermediate `timing12.md` came
from the broken 10-row run and `timing13.md` from a noisy first re-run; both
are kept for the record). `timing14.md` values are within normal run-to-run
variation vs the 600-row baseline `timing.md` and the previous good run
`timing11.md` (max ~1.3x on the large join/subquery queries; small sub-10 ms
queries fluctuate in the 1.5-2.5x band as they always have, in absolute terms
a few ms).

## Run 3 (after prompt 42 implementation)

Date: 2026-08-05

Failing tests: `diesel.AllTestsSampleTest` (12 failed) and
`diesel.QuantitativeTest` (12 failed).

### Error

```
SEVERE: Query execution failed: Cannot invoke "diesel.Database.getTable(String)"
because "database" is null
FAIL: AliasesTest / complex select min max avg with join and group by ...
FAIL: AliasesTest / complex select with multiple inner joins ...
FAIL: GroupByTest / complex group by join string date ...
FAIL: JoinTest / simple inner join on primary key ...
FAIL: JoinTest / simple inner join on non indexed field ...
FAIL: JoinTest / complex full join on primary key ...
FAIL: JoinTest / complex inner join with and or in on ...
FAIL: OrderByTest / complex join order by primary key ...
FAIL: OrderByTest / complex join order by non indexed ...
FAIL: SubqueriesTest / simple subquery in in clause ...
FAIL: SubqueriesTest / complex subquery in column where group by having ...
FAIL: SubqueriesTest / complex subquery in column inner join on ...
```

All 12 failures are SELECT queries with JOINs / subqueries, which call
`table.getDatabase()` (`SelectQuery.java:77` and `:680`) to resolve other
tables. The `database` reference was `null`.

### Analysis

Prompt 42 wraps auto-commit DML (INSERT / UPDATE / DELETE) in an implicit
transaction: begin (snapshot), execute, commit. The snapshot and the commit
rely on `Transaction.cloneTable` (`diesel/Transaction.java`), which deep-copies
a `Table` by Java serialization.

`Table.database` is declared `transient` (`Table.java:37`), so after
serialization + deserialization the clone has `database = null`.
`Table.readObject` (`Table.java:273`) rebuilds `indexes`, `sequences`,
`clusteredIndex`, `rowLocks` from non-transient metadata, but it does NOT
restore `database`. Only `Table.loadFromFile` re-attaches it afterwards
(`Table.java:591`).

The implicit-transaction commit put such a deserialized clone back into
`Database.tables`, so the next JOIN/subquery on that table observed
`getDatabase() == null` and threw the NPE.

### Fix

- `Table.java`: add `public void attachDatabase(Database database)` so the
  reference can be restored after cloning.
- `Transaction.cloneTable`: capture `table.getDatabase()` before serialization
  and re-attach it to the clone after deserialization. This fixes both the
  implicit auto-commit path (prompt 42) and the pre-existing latent bug for
  explicit `BEGIN`/`COMMIT` transactions, which also commit cloned tables.

## Run 4 (timing regression after prompt 42, fixed)

Date: 2026-08-05

Tests passed (`AllTestsSampleTest` 62/0, `QuantitativeTest` 60/0), but the
per-query DML timings grew 2-6x vs the baseline (`timing7.md`/`timing2.md`) and
the whole run slowed from ~20 s to ~125 s per test class:

- `timing9.md` (after the NPE fix): `insert alice` 14.93 ms (baseline ~4-6 ms),
  `update set null` 12.21 ms (baseline ~2 ms), full run 125.1 s / 121.5 s.

### Analysis

The implicit auto-commit transaction performed a full deep-clone of the table
per DML statement (`Transaction.cloneTable`, Java serialization) and wrote the
serialized `.table` file on every DML. With ~2400 setup INSERTs on growing
tables this became O(n^2)-ish and dominated the run time.

### Fix

- `Transaction.java`: add `registerModifiedTable(String, Table)` that stores the
  working table reference without deep-cloning.
- `Database.executeQuery`: the implicit auto-commit path now executes the DML on
  the live table, registers it, and persists only the CSV (`saveToFile`).
  A single-statement implicit transaction needs no snapshot isolation, and the
  serialized `.table` file is written by the explicit tests / `saveTablesToDisk`
  as before.

### Result (`timing11.md`)

- `AllTestsSampleTest`: 18.05 s, `QuantitativeTest`: 14.79 s, total 42.7 s.
- `insert alice` 5.06 ms (baseline 4.01), `insert flag true` 1.92 ms (baseline
  1.55), `update set null` 2.40 ms (baseline 2.01). All values within normal
  run-to-run variation vs `timing7.md`.

## Run 1 (before fixes)

Date: 2026-08-02

Failing test: `diesel.PerformanceTest`

Failing query:
`SELECT NAME, AGE, BALANCE FROM USERS WHERE AGE < 30 AND ACTIVE = TRUE`

Error:
```
SEVERE: Unknown column: USERS.TRUE, available columns: [USERSCORE, SCORE, ACTIVE, INITIAL, RANK, BIRTHDATE, LEVEL, BALANCE, NAME, PRECISION, LASTACTION, USER_CODE, ID, SESSION_ID, LASTLOGIN, AGE]
SEVERE: Failed to parse query: SELECT NAME, AGE, BALANCE FROM USERS WHERE AGE < 30 AND ACTIVE = TRUE, Error: Unknown column: USERS.TRUE
Exception in thread "main" java.lang.IllegalArgumentException: Unknown column: USERS.TRUE
```

### Analysis

The SQL boolean literals `TRUE` / `FALSE` are not recognized as literals in
`WHERE` conditions. In `QueryParser.parseComparisonCondition`
(`diesel/QueryParser.java`) the right-hand side of a comparison such as
`ACTIVE = TRUE` was matched by the generic "column name" pattern first, so
`TRUE` was treated as a column reference (`USERS.TRUE`) instead of a boolean
literal value, and column validation failed with `Unknown column: USERS.TRUE`.

The same defect exists in `SubqueryParser.parseSingleCondition`
(`diesel/SubqueryParser.java`).

This is a regression against prompt 4 from `prompt.md` (support `TRUE`,
`FALSE`, `NULL` literals; the identifier on the left must not be confused with
the literal on the right).

Additionally, `PerformanceTest` uses the `NOT` prefix (`NOT AGE = 30`,
`NOT ACTIVE = FALSE`). `NOT` was not handled by the condition tokenizer, so
those queries would fail as well once the literal issue was fixed.

### Fix

- `QueryParser.parseComparisonCondition`: recognize `TRUE`, `FALSE`, `NULL`
  as literals before falling back to column-name parsing. `TRUE`/`FALSE` are
  parsed as `Boolean` (validated against the column type); `NULL` becomes a
  `null` value.
- `QueryParser.tokenizeConditions` / `QueryParser.parseTokenizedConditions`:
  add `NOT` keyword token support that sets the negation flag for the next
  condition.
- `SubqueryParser.parseSingleCondition`: same literal handling as above.
- `SubqueryParser.tokenizeConditions` / `parseTokenizedConditions`: same `NOT`
  keyword support.

## Run 2 (after fixes + prompt 4 implementation)

Date: 2026-08-02

All tests in `test/diesel/` passed on the first attempt after implementing
prompt 4.

### Prompt 4 implementation summary

Prompt 4 from `prompt.md`: "������ ��������� ��������� `TRUE`, `FALSE`, `NULL`
� ������ � ������. � AST ��� ������ �������������� ��� ����������� ���������.
�������, ��� � ������� `WHERE flag = TRUE` ������������� `flag` ��
���������������� ��� �������."

Changes made:

- `SqlLexer` (`diesel/SqlLexer.java`):
  - Added `LITERAL` token type to `TokenType` enum.
  - Added `LITERALS` set containing `TRUE`, `FALSE`, `NULL`.
  - Removed `TRUE`, `FALSE`, `NULL` from `KEYWORDS` set.
  - Updated `tokenize()` to emit `LITERAL` tokens for `TRUE`/`FALSE`/`NULL`
    (case-insensitive), keeping them distinct from `KEYWORD` tokens so the
    statement-type detection in `parseWithLexer` is unaffected.

- `QueryParser` (`diesel/QueryParser.java`):
  - `parseComparisonCondition`: recognizes `TRUE`, `FALSE`, `NULL` as literal
    values before falling back to column-name parsing. `TRUE`/`FALSE` are
    parsed as `Boolean` (validated against the column type); `NULL` becomes a
    `null` value. The left-hand identifier (e.g. `flag` in `flag = TRUE`) is
    correctly treated as a column reference, not a literal.
  - `parseConditionValue`: handles `NULL` literal (returns `null`) and
    `TRUE`/`FALSE` (returns `Boolean`, validated against column type).
  - `tokenizeConditions` / `parseTokenizedConditions`: `NOT` keyword token
    support sets the negation flag for the next condition.

- `SubqueryParser` (`diesel/SubqueryParser.java`):
  - `parseSingleCondition`: same literal handling as `QueryParser`.
  - `tokenizeConditions` / `parseTokenizedConditions`: same `NOT` keyword
    support.

### Test results

| Test                  | Result |
|-----------------------|--------|
| PerformanceTest       | PASS   |
| AdvancedTest          | PASS   |
| AliasesTest           | PASS   |
| GroupByTest           | PASS   |
| InTest                | PASS   |
| JoinTest              | PASS   |
| LikeTest              | PASS   |
| OrderByTest           | PASS   |
| PersistenceTest       | PASS   |
| SubqueriesTest        | PASS   |

All 10 tests passed. No further attempts needed.

---

## Run 9 (prompt 54, after 2.7.32 changes)

Date: 2026-08-07

Failing tests: `TrueFalseNullTest / where not true and unknown keeps only false row`
in both `AllTestsSampleTest` and `QuantitativeTest` (105 passed, 1 failed each).

### Error

`SELECT ID, FLAG, COL FROM NULL_TEST WHERE NOT (AGE = 25 AND COL = NULL)` returned
0 rows, expected 1.

### Analysis

`QueryParser.tokenizeConditions` flattened balanced parentheses: the tokenizer
patterns have no grouped-condition token, so `(` and `)` were skipped and the
contents were tokenized as separate conditions. For `NOT (AGE = 25 AND COL = NULL)`
the `NOT` keyword token therefore negated only the first sub-condition, producing
`(NOT AGE = 25) AND COL = NULL`. The FALSE-AND-UNKNOWN row (AGE=30, COL='B') then
evaluated to `TRUE AND UNKNOWN = UNKNOWN` and was excluded, so 0 rows were returned
instead of 1. The three-valued logic engine itself was correct.

### Fix

`QueryParser.tokenizeConditions`: when the tokenizer hits a `(`, it now extracts
the whole balanced parenthesized group via `findMatchingParenthesis` (handles
nesting and quoted strings) and emits it as a single CONDITION token, so
`parseTokenizedConditions` creates a `Condition(subConditions)` and the `NOT`
keyword negates the whole group.

### Test results

AllTestsSampleTest 106/0 + QuantitativeTest 106/0 BUILD SUCCESS,
timing report timing18.md within baseline timing13.md.
