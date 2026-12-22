# SonarQube Analysis Results - DieselDB (Detailed Report)

**Date:** 2026-12-22 17:45
**Project:** dieseldb
**SonarQube Version:** 10.7.0.96327
**Scanner:** SonarScanner CLI 6.2.1.4610 (JAVA_HOME=JDK21)
**Java Version:** 21.0.11 Axiom JSC
**Analysis:** Live SonarQube server scan (localhost:9000)

## Summary Metrics

| Metric | Value |
|--------|-------|
| Lines of Code (ncloc) | 122694 |
| Files | 843 |
| Functions | 10467 |
| Classes | 1334 |
| Duplicated Lines Density | 3.3% |
| Comment Lines Density | 15.7% |
| Test Coverage | 0.0% |
| Tests | 1611 |
| Complexity | 31633 |
| Cognitive Complexity | 26816 |

## Issue Summary by Severity (open, unresolved)

| Severity | Count |
|----------|-------|
| BLOCKER | 11 |
| CRITICAL | 684 |
| MAJOR | 1753 |
| MINOR | 708 |
| INFO | 102 |

## Issue Summary by Type (open, unresolved)

| Type | Count |
|------|-------|
| BUG | 234 |
| CODE_SMELL | 3024 |
| VULNERABILITY | 0 |
| SECURITY_HOTSPOT | 0 |

## Issues by Severity and Type

| Severity/Type | BUG | CODE_SMELL | VULNERABILITY | SECURITY_HOTSPOT |
|---------------|-----|------------|---------------|------------------|
| BLOCKER | 6 | 5 | 0 | 0 |
| CRITICAL | 10 | 674 | 0 | 0 |
| MAJOR | 107 | 1646 | 0 | 0 |
| MINOR | 111 | 597 | 0 | 0 |
| INFO | 0 | 102 | 0 | 0 |

**Total open issues: 3258**

## Top 30 Rules by Count

| # | Rule | Type | Severity | Count |
|---|------|------|----------|-------|
| 1 | java:S3776 | CODE_SMELL | CRITICAL | 332 |
| 2 | java:S1192 | CODE_SMELL | CRITICAL | 271 |
| 3 | java:S106 | CODE_SMELL | MAJOR | 256 |
| 4 | java:S5869 | CODE_SMELL | MAJOR | 178 |
| 5 | java:S2925 | CODE_SMELL | MAJOR | 119 |
| 6 | java:S135 | CODE_SMELL | MINOR | 102 |
| 7 | java:S6206 | CODE_SMELL | MAJOR | 95 |
| 8 | java:S1068 | CODE_SMELL | MAJOR | 91 |
| 9 | java:S1481 | CODE_SMELL | MINOR | 79 |
| 10 | java:S3077 | BUG | MINOR | 78 |
| 11 | java:S1168 | CODE_SMELL | MAJOR | 77 |
| 12 | java:S127 | CODE_SMELL | MAJOR | 74 |
| 13 | java:S1128 | CODE_SMELL | MINOR | 73 |
| 14 | java:S1854 | CODE_SMELL | MAJOR | 72 |
| 15 | java:S1172 | CODE_SMELL | MAJOR | 70 |
| 16 | java:S6213 | CODE_SMELL | MAJOR | 69 |
| 17 | java:S107 | CODE_SMELL | MAJOR | 51 |
| 18 | java:S1141 | CODE_SMELL | MAJOR | 38 |
| 19 | java:S3358 | CODE_SMELL | MAJOR | 38 |
| 20 | java:S5843 | CODE_SMELL | MAJOR | 37 |
| 21 | java:S1905 | CODE_SMELL | MINOR | 36 |
| 22 | java:S6539 | CODE_SMELL | INFO | 35 |
| 23 | java:S6353 | CODE_SMELL | MINOR | 35 |
| 24 | java:S1117 | CODE_SMELL | MAJOR | 35 |
| 25 | java:S112 | CODE_SMELL | MAJOR | 32 |
| 26 | java:S6201 | CODE_SMELL | MINOR | 32 |
| 27 | java:S1130 | CODE_SMELL | MINOR | 32 |
| 28 | java:S2259 | BUG | MAJOR | 31 |
| 29 | java:S1948 | CODE_SMELL | CRITICAL | 30 |
| 30 | java:S125 | CODE_SMELL | MAJOR | 26 |

## Top 30 Files by Count

| File | Issues |
|------|--------|
| diesel/QueryParser.java | 345 |
| diesel/Database.java | 216 |
| diesel/SelectQuery.java | 154 |
| diesel/Table.java | 94 |
| diesel/backup/DieselRestore.java | 75 |
| diesel/benchmarks/tpch/TpcHReferenceCalculator.java | 67 |
| diesel/CliRepl.java | 54 |
| diesel/backup/DieselBackup.java | 40 |
| diesel/expression/sql/CanonicalSqlRewriter.java | 39 |
| diesel/LibpqClientHandler.java | 37 |
| diesel/types/TypeOperatorSql.java | 30 |
| diesel/replication/ReplicationApplyPipeline.java | 30 |
| diesel/DatabaseServer.java | 29 |
| diesel/benchmarks/tpch/TpcHQueries.java | 28 |
| diesel/backup/PhysicalRestore.java | 28 |
| diesel/SubqueryParser.java | 27 |
| diesel/wal/WALSegment.java | 25 |
| diesel/replication/LogicalDecoder.java | 23 |
| diesel/expression/sql/SqlExpressionParser.java | 21 |
| diesel/optimizer/SubqueryUnnester.java | 20 |
| src/test/java/diesel/wal/GroupCommitCoordinatorTest.java | 19 |
| diesel/sharding/DistributedQueryPlanner.java | 18 |
| diesel/UndoLog.java | 18 |
| diesel/setop/SetOperationParser.java | 18 |
| diesel/storage/page/PageHeader.java | 17 |
| diesel/storage/avro/AvroRowStorage.java | 17 |
| diesel/security/tde/WalCipher.java | 16 |
| diesel/storage/JsonlSchemaManager.java | 16 |
| diesel/storage/avro/AvroPrimaryKeyIndex.java | 16 |
| diesel/backup/RestoreTool.java | 14 |

## Detailed Issues by Rule

> Each block shows one rule: what's wrong, and example locations.

### java:S3776 - 332 occurrences

**Severity:** CRITICAL | **Type:** CODE_SMELL | **Found:** 332

**What's wrong:** Cognitive Complexity of methods should not be too high - Refactor this method to reduce its Cognitive Complexity from 16 to the 15 allowed.

**Example locations:**

- `diesel/benchmarks/reports/BenchmarkReportGenerator.java`:101
- `diesel/QueryParser.java`:1088, 2676, 3360, 5334, 8146
- `diesel/SelectQuery.java`:1356, 4915, 5132, 5479, 5558
- `diesel/window/AggregateOverFunction.java`:39
- `diesel/Database.java`:2100, 2162, 2462, 3194, 3337

### java:S1192 - 271 occurrences

**Severity:** CRITICAL | **Type:** CODE_SMELL | **Found:** 271

**What's wrong:** String literals should not be duplicated - Use already-defined constant 'DEFAULT_MODE' instead of duplicating its value here.

**Example locations:**

- `diesel/Database.java`:249, 2808, 3339, 5321, 6556
- `diesel/QueryOptimizer.java`:105, 110
- `diesel/ConfigLoader.java`:37, 42, 452, 732, 762
- `diesel/observability/AdminApiHandler.java`:21, 123
- `diesel/LibpqClientHandler.java`:176, 376, 405, 614, 635

### java:S106 - 256 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 256

**What's wrong:** Standard outputs should not be used directly to log anything - Replace this use of System.out by a logger.

**Example locations:**

- `diesel/backup/PhysicalBackup.java`:69, 70, 74, 93, 114
- `diesel/benchmarks/tpch/TpcHBenchmark.java`:38, 41, 46
- `diesel/benchmarks/BenchmarkRunner.java`:32, 34, 38
- `diesel/materializedview/MaterializedViewDeltaJournal.java`:100, 120, 178
- `diesel/materializedview/MaterializedViewRefreshScheduler.java`:39

### java:S5869 - 178 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 178

**What's wrong:** Character classes in regular expressions should not contain the same character twice - Remove duplicates in this character class.

**Example locations:**

- `diesel/bulk/BulkErrorHandler.java`:25
- `diesel/QueryParser.java`:284, 296, 304, 305, 306
- `diesel/SubqueryParser.java`:459, 1294, 1458
- `diesel/benchmarks/tpch/TpcHQueries.java`:70, 75
- `diesel/expression/sql/CanonicalSqlRewriter.java`:356, 558, 589

### java:S2925 - 119 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 119

**What's wrong:** "Thread.sleep" should not be used in tests - Remove this use of "Thread.sleep()".

**Example locations:**

- `src/test/java/diesel/StreamingReplTest.java`:189, 355, 367
- `src/test/java/diesel/concurrency/VirtualThreadMemoryTest.java`:54
- `src/test/java/diesel/PsqlCopyTest.java`:167
- `src/test/java/diesel/LowContentionBenchmark.java`:78, 81
- `src/test/java/diesel/NoWaitTest.java`:70

### java:S135 - 102 occurrences

**Severity:** MINOR | **Type:** CODE_SMELL | **Found:** 102

**What's wrong:** Loops should not contain more than a single "break" or "continue" statement - Reduce the total number of break and continue statements in this loop to use at most one.

**Example locations:**

- `diesel/cache/CacheInvalidator.java`:88, 172
- `diesel/recovery/RedoPhase.java`:129
- `diesel/recovery/UndoPhase.java`:104
- `diesel/Database.java`:4781, 5050, 5070, 5126, 5456
- `diesel/QueryParser.java`:3370, 5526, 5536, 5580, 7056

### java:S6206 - 95 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 95

**What's wrong:** Records should be used instead of ordinary classes when representing immutable data structure - Refactor this class declaration to use 'record SessionToken(UUID id, LocalDateTime issuedAt)'.

**Example locations:**

- `diesel/bulk/BulkLoadOptions.java`:13
- `diesel/cache/CacheKey.java`:12
- `diesel/sequence/SequenceFunctionSelectQuery.java`:12
- `diesel/benchmarks/tpch/TpcHDataset.java`:10
- `diesel/executor/vectorized/VectorizedAggregate.java`:19

### java:S1068 - 91 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 91

**What's wrong:** Unused "private" fields should be removed - Remove this unused "database" private field.

**Example locations:**

- `diesel/benchmarks/tpcc/TpcCWorkload.java`:52
- `diesel/Database.java`:278, 279, 280
- `diesel/QueryParser.java`:248, 250, 256
- `diesel/partition/PartitionManager.java`:17
- `diesel/partition/RangePartition.java`:16

### java:S1481 - 79 occurrences

**Severity:** MINOR | **Type:** CODE_SMELL | **Found:** 79

**What's wrong:** Unused local variables should be removed - Remove this unused "e1" local variable.

**Example locations:**

- `src/test/java/diesel/executor/parallel/CpuBoundStaysPlatformTest.java`:24
- `diesel/benchmarks/reports/BenchmarkReportGenerator.java`:70
- `diesel/expression/sql/CanonicalSqlRewriter.java`:688
- `diesel/benchmarks/tpcc/TpcCWorkload.java`:407
- `diesel/constraint/ConstraintValidator.java`:91

### java:S3077 - 78 occurrences

**Severity:** MINOR | **Type:** BUG | **Found:** 78

**What's wrong:** Non-primitive fields should not be "volatile" - Use a thread-safe type; adding "volatile" is not enough to make this field thread-safe.

**Example locations:**

- `diesel/Database.java`:250, 273, 277, 278, 286
- `diesel/concurrency/ConflictDetector.java`:61, 63
- `diesel/concurrency/LockManager.java`:49
- `diesel/backup/BackupJob.java`:31
- `diesel/Table.java`:249, 251, 254, 256, 486

### java:S1168 - 77 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 77

**What's wrong:** Empty arrays and collections should be returned instead of null - Return an empty collection instead of null.

**Example locations:**

- `diesel/BulkStatusQuery.java`:15
- `diesel/cache/QueryResultCache.java`:94, 99, 104
- `diesel/SelectQuery.java`:4427, 4448, 5300, 5315, 5637
- `diesel/security/tde/WalCipher.java`:114, 118, 122, 134, 150
- `diesel/security/tde/KmsMasterKeyProvider.java`:75

### java:S127 - 74 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 74

**What's wrong:** "for" loop stop conditions should be invariant - Refactor the code in order to not assign to this loop counter from within the loop body.

**Example locations:**

- `diesel/QueryParser.java`:2775, 2776, 2777, 2796, 3373
- `diesel/bulk/CopyDelimitedReader.java`:172, 191, 210, 214, 226
- `diesel/bulk/CopyDelimitedWriter.java`:91
- `diesel/bulk/CsvBulkReader.java`:151, 172
- `diesel/cache/CacheInvalidator.java`:76

### java:S1128 - 73 occurrences

**Severity:** MINOR | **Type:** CODE_SMELL | **Found:** 73

**What's wrong:** Unnecessary imports should be removed - Remove this unused import 'java.util.Map'.

**Example locations:**

- `diesel/benchmarks/tpch/TpcHDataGenerator.java`:3, 15
- `diesel/benchmarks/tpch/TpcHLatencyRunner.java`:3
- `diesel/expression/sql/CanonicalSqlRewriter.java`:6
- `diesel/expression/sql/SqlExpression.java`:4
- `diesel/benchmarks/tpcc/TpcCWorkload.java`:11

### java:S1854 - 72 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 72

**What's wrong:** Unused assignments should be removed - Remove this useless assignment to local variable "e1".

**Example locations:**

- `diesel/concurrency/LockManager.java`:257
- `diesel/constraint/ConstraintValidator.java`:91
- `diesel/QueryParser.java`:2145, 5927, 6509, 6599, 8561
- `diesel/partition/PartitionPruner.java`:128, 140
- `diesel/replication/FailoverManager.java`:200

### java:S1172 - 70 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 70

**What's wrong:** Unused method parameters should be removed - Remove this unused method parameter "tableName".

**Example locations:**

- `diesel/bulk/CopyToExecutor.java`:62
- `src/test/java/diesel/EnginePolicySwitchTest.java`:56
- `diesel/benchmarks/reports/BenchmarkReportGenerator.java`:59
- `diesel/benchmarks/tpch/TpcHDataGenerator.java`:158, 169
- `diesel/expression/sql/CanonicalSqlRewriter.java`:712

### java:S6213 - 69 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 69

**What's wrong:** Restricted Identifiers should not be used as Identifiers - Rename this variable to not match a restricted identifier.

**Example locations:**

- `diesel/storage/page/PageCipher.java`:178, 230, 241, 266, 270
- `diesel/bulk/CopyDelimitedReader.java`:80, 137, 182
- `diesel/bulk/AvroBulkReader.java`:33
- `diesel/bulk/CsvBulkReader.java`:65, 119, 161
- `diesel/backup/BackupJob.java`:72

### java:S107 - 51 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 51

**What's wrong:** Methods should not have too many parameters - Constructor has 8 parameters, which is greater than 7 authorized.

**Example locations:**

- `diesel/sequence/Sequence.java`:35
- `diesel/SelectQuery.java`:582, 638, 856, 868
- `diesel/CreateTableQuery.java`:81, 89, 97, 107, 119
- `diesel/Database.java`:1174, 1182, 1192, 1204
- `diesel/function/CreateFunctionQuery.java`:27, 34

### java:S1141 - 38 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 38

**What's wrong:** Try-catch blocks should not be nested - Extract this nested try block into a separate method.

**Example locations:**

- `diesel/Database.java`:382, 530, 1048, 3252, 8387
- `diesel/benchmarks/tpch/TpcHBenchmark.java`:35
- `diesel/tx/CoordinatorLog.java`:155, 163
- `diesel/tx/TwoPhaseCommitCoordinator.java`:52, 71
- `diesel/DatabaseServer.java`:406, 422, 433, 461

### java:S3358 - 38 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 38

**What's wrong:** Ternary operators should not be nested - Extract this nested ternary operation into an independent statement.

**Example locations:**

- `diesel/CopyQuery.java`:34
- `diesel/QueryParser.java`:5354, 5704, 5720, 6142, 7391
- `diesel/SelectQuery.java`:1566, 5973, 5977, 5981
- `diesel/executor/vectorized/VectorizedAggregate.java`:30, 243
- `diesel/Database.java`:4397, 5845, 5846, 5847, 5849

### java:S5843 - 37 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 37

**What's wrong:** Regular expressions should not be too complicated - Simplify this regular expression to reduce its complexity from 21 to the 20 allowed.

**Example locations:**

- `diesel/QueryParser.java`:286, 304, 340, 346, 3791
- `diesel/SubqueryResolver.java`:162, 264
- `diesel/expression/sql/CanonicalSqlRewriter.java`:18
- `diesel/sharding/ColocatedJoinChecker.java`:9
- `diesel/sharding/DistributedAggregate.java`:15

### java:S1905 - 36 occurrences

**Severity:** MINOR | **Type:** CODE_SMELL | **Found:** 36

**What's wrong:** Redundant casts should not be used - Remove this unnecessary cast to "long".

**Example locations:**

- `diesel/sequence/Sequence.java`:73
- `diesel/index/bitmap/WahCompressor.java`:106
- `diesel/optimizer/RuntimeStats.java`:20
- `diesel/security/tde/WalCipher.java`:49, 66, 120, 139, 162
- `diesel/security/tde/KeyRotationManager.java`:146, 187

### java:S6539 - 35 occurrences

**Severity:** INFO | **Type:** CODE_SMELL | **Found:** 35

**What's wrong:** Classes should not depend on an excessive number of classes (aka Monster Class) - Split this âMonster Classâ into smaller and more specialized ones to reduce its dependencies on other classes from 69 to the maximum authorized 20 or less.

**Example locations:**

- `diesel/Database.java`:235, 3151
- `diesel/QueryParser.java`:121, 471, 487, 682, 723
- `diesel/QueryOptimizer.java`:39
- `diesel/DatabaseServer.java`:40
- `diesel/AdminUiSupport.java`:38

### java:S6353 - 35 occurrences

**Severity:** MINOR | **Type:** CODE_SMELL | **Found:** 35

**What's wrong:** Regular expression quantifiers and character classes should be used concisely - Use concise character class syntax '\\w' instead of '[A-Za-z0-9_]'.

**Example locations:**

- `diesel/bulk/BulkErrorHandler.java`:25
- `diesel/AdminUiSupport.java`:41
- `diesel/observability/PlanNode.java`:15, 17, 19, 21
- `diesel/expression/sql/CanonicalSqlRewriter.java`:18, 85, 580
- `diesel/expression/sql/SqlExpressionParser.java`:21

### java:S1117 - 35 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 35

**What's wrong:** Local variables should not shadow class fields - Rename "tables" which hides the field declared at line 241.

**Example locations:**

- `src/test/java/diesel/RotationTest.java`:292
- `diesel/Database.java`:2056, 2163, 6160, 6598, 6684
- `diesel/Table.java`:1329, 1998, 2881, 3854, 3888
- `diesel/observability/AdminApiHandler.java`:60
- `diesel/cte/CommonTableExpression.java`:93

### java:S112 - 32 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 32

**What's wrong:** Generic exceptions should never be thrown - Define and throw a dedicated exception instead of using a generic one.

**Example locations:**

- `diesel/replication/raft/LogSegment.java`:299
- `diesel/replication/raft/RaftLog.java`:63, 292
- `diesel/replication/raft/RaftState.java`:62
- `diesel/replication/ReplicationApplyPipeline.java`:365
- `diesel/net/libpq/ScramSha256.java`:53, 153, 166, 178

### java:S6201 - 32 occurrences

**Severity:** MINOR | **Type:** CODE_SMELL | **Found:** 32

**What's wrong:** Pattern Matching for "instanceof" operator should be used instead of simple "instanceof" + cast - Replace this instanceof check and cast with 'instanceof String string'

**Example locations:**

- `diesel/executor/parallel/PartialAggregate.java`:112
- `diesel/executor/vectorized/VectorizedExpression.java`:276
- `diesel/window/AggregateOverFunction.java`:112
- `diesel/optimizer/Histogram.java`:36
- `diesel/ExplainQuery.java`:310, 313

### java:S1130 - 32 occurrences

**Severity:** MINOR | **Type:** CODE_SMELL | **Found:** 32

**What's wrong:** Exceptions in "throws" clauses should not be superfluous - Remove the declaration of thrown exception 'java.io.IOException', as it cannot be thrown from method's body.

**Example locations:**

- `diesel/bulk/CopyToExecutor.java`:62
- `diesel/LibpqClientHandler.java`:254
- `diesel/checksum/ChecksummedPage.java`:134
- `diesel/net/libpq/LibpqMessageDecoder.java`:58, 89, 112, 155, 178
- `diesel/backup/PitrManager.java`:122

### java:S2259 - 31 occurrences

**Severity:** MAJOR | **Type:** BUG | **Found:** 31

**What's wrong:** Null pointers should not be dereferenced - A "NullPointerException" could be thrown; "text()" can return null.

**Example locations:**

- `diesel/concurrency/TransactionRetry.java`:57
- `diesel/benchmarks/tpch/TpcHReferenceCalculator.java`:396, 525, 555, 594, 722
- `diesel/benchmarks/tpcc/TpcCAcidChecker.java`:51, 86, 97
- `diesel/benchmarks/tpcc/TpcCWorkload.java`:336, 339, 395
- `diesel/optimizer/RuntimeStatisticsCollector.java`:142

### java:S1948 - 30 occurrences

**Severity:** CRITICAL | **Type:** CODE_SMELL | **Found:** 30

**What's wrong:** Fields in a "Serializable" class should either be transient or serializable - Make "sequenceValues" private or transient.

**Example locations:**

- `diesel/Table.java`:922, 968, 970, 971, 972
- `diesel/wal/TruncatePayload.java`:71
- `diesel/function/SqlFunction.java`:34, 35
- `diesel/types/JsonbValue.java`:31
- `diesel/materializedview/MaterializedViewDeltaJournal.java`:42, 43

### java:S125 - 26 occurrences

**Severity:** MAJOR | **Type:** CODE_SMELL | **Found:** 26

**What's wrong:** Sections of code should not be commented out - This block of commented-out lines of code should be removed.

**Example locations:**

- `src/test/java/diesel/optimizer/EnableCboTest.java`:38
- `diesel/Database.java`:6606
- `src/test/java/diesel/SnapshotReadBenchmarkTest.java`:50
- `diesel/SelectQuery.java`:1365, 1493
- `src/test/java/diesel/logging/DieselAsyncAppenderTest.java`:298

## Quality Gate Status

| Condition | Status | Threshold | Actual |
|-----------|--------|-----------|--------|
| New Line Coverage | N/A | LT 80 | not evaluated (first analysis on server) |
| New Duplicated Lines Density | N/A | GT 3 | not evaluated (first analysis on server) |
| New Security Hotspots Reviewed | N/A | LT 100 | not evaluated (first analysis on server) |
| New Violations | N/A | GT 0 | not evaluated (first analysis on server) |
| **Overall Condition** | **OK** | - | - |

## Remediation Effort

- Estimated remediation effort (sqale_index): 33993 min (= 566.6 h)
- Debt ratio: 0.9%
- Reliability rating: E (5.0) - 234 bugs
- Security rating: A (1.0) - 0 vulnerabilities
- Maintainability rating: A (1.0) - 3024 code smells
- Security hotspots: 159 (0 reviewed)

## Evolution of Key Metrics (vs analytics/sonar8.md)

| Metric | Previous Value (sonar8) | Current Value | Change |
|--------|------------------------|---------------|--------|
| Lines of Code (ncloc) | 40,723 | 122,694 | +81971 (+201.3%) |
| Files | 177 | 843 | +666 (+376.3%) |
| Functions | 3,291 | 10,467 | +7176 (+218%) |
| Classes | 380 | 1,334 | +954 (+251.1%) |
| Duplicated Lines Density | 5.4 | 3.3 | -2.1 (-38.9%) |
| Comment Lines Density | 18.5 | 15.7 | -2.8 (-15.1%) |
| Test Coverage | 0.0 | 0.0 | 0 |
| Tests | 1,198 | 1,611 | +413 (+34.5%) |
| Complexity | 10,580 | 31,633 | +21053 (+199%) |
| Cognitive Complexity | 9,287 | 26,816 | +17529 (+188.7%) |
| BLOCKER Issues | 5 | 11 | +6 (+120%) |
| CRITICAL Issues | 205 | 684 | +479 (+233.7%) |
| MAJOR Issues | 542 | 1,753 | +1211 (+223.4%) |
| MINOR Issues | 167 | 708 | +541 (+324%) |
| INFO Issues | 45 | 102 | +57 (+126.7%) |
| **Total open issues** | 964 | 3,258 | +2294 (+238%) |

> **Note on scope change:** sonar8 scanned 177 main files (`diesel/`) and 148 test files (`src/test/java/`). sonar9 scanned 842 main files and 744 test files (1590 source files in total). The growth in metrics is driven by 3 months of accumulated features (2026-09-23 to 2026-12-22): WAL/MVCC, backup/restore, replication, sharding, window functions, benchmarks, security/TDE, etc. Quality Gate conditions were not evaluated in sonar9 because this is the first analysis stored in the current SonarQube server instance (no prior baseline for the clean-code period).

## Notes

- Analysis performed with SonarScanner CLI 6.2.1.4610 against the live SonarQube server 10.7.0.96327 (localhost:9000), using a freshly generated admin token.
- 3258 open issues reported (3024 code smells, 234 bugs, 0 vulnerabilities).
- 159 security hotspots are open and unreviewed; 0 vulnerabilities.
- Quality gate status is OK with 0 evaluated conditions (first analysis on this server instance; the built-in "Sonar way" gate defines 4 new-code conditions, but there is no previous analysis to compute a new-code period).
- Test Coverage stays at 0.0%: JaCoCo is configured in pom.xml, but no JaCoCo execution report was generated/fed to the scanner during this analysis.
- Top remediation targets: java:S3776 (332), java:S1192 (271), java:S106 (256), java:S5869 (178), java:S2925 (119).
- Highest-issue files: diesel/QueryParser.java (345), diesel/Database.java (216), diesel/SelectQuery.java (154).
