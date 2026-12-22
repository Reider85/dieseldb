# O2_PROMPTS2.md — second-pass O(n²)+ complexity remediation prompts for dieseldb

Repository: https://github.com/Reider85/dieseldb
Analysis base: `b3fead3` (3.6.67), 2026-12-22.
Scope: the whole `diesel/` source tree — 842 Java files, ~160,000 lines — including core query/DML, all storage backends, WAL/recovery/MVCC, page buffer, transactions/locking, replication, security, optimizer, materialized views, FTS and supporting modules.

This is the **second-pass** companion to `analytics/o2_prompts.md` (the first-pass audit had 65 prompts across MVCC, WAL, Buffer, CSV, TSV, JSONL and Avro).
At HEAD `b3fead3`, **58 of those 65 first-pass prompts are fixed**; **7 Avro prompts remain unfixed** and are carried forward in Section 3 with current line numbers and full prompt text. All other prompts below are **new** second-pass findings (47 prompts).

Total prompts in this file: **54** = 7 carry-over + 47 new.

Each prompt is self-contained and follows the same template as `o2_prompts.md`:

```
PROMPT-ID — TITLE
Severity: Critical | High | Medium | Low
Subsystem: <MVCC | WAL | Buffer | CSV | TSV | JSONL | Avro | Query | ...>
Files: <paths>
Method: <method / signature>
Lines: <range>
Pattern: <representative code snippet>
Complexity: <Big-O with variable definitions>
Root cause: <2-4 sentences>
Required changes: <numbered actionable steps>
Acceptance criteria: <verifiable results>
Test additions: <new tests or regressions to add>
```

---

## Table of Contents

1. [Executive Summary and Audit Method](#1-executive-summary-and-audit-method)
2. [Execution Conventions](#2-execution-conventions)
3. [Carry-over Prompts From `o2_prompts.md` (7)](#3-carry-over-prompts-from-o2_promptsmd-7)
   - [Avro-5](#avro-5--bucket-rows-by-target-sub-range-in-rangepartitionstrategyredistributerows)
   - [Avro-6](#avro-6--use-binary-search-in-avrorangepartitionerresolverangeforvalue)
   - [Avro-7](#avro-7--cache-the-parsed-manifest-of-best-in-avrorestoremanagerfindbestbackup)
   - [Avro-8](#avro-8--replace-oconstruct-duplicate-check-and-cache-enum-symbol-lookup)
   - [Avro-16](#avro-16--resolve-the-partition-column-once-in-avrohashpartitioner)
   - [Avro-17](#avro-17--resolve-the-partition-column-once-in-rangepartitionstrategy)
   - [Avro-18](#avro-18--run-detectcrash-once-for-batch-recovery-in-avrorecoverymanager)
4. [Query Engine and DML Prompts (17)](#4-query-engine-and-dml-prompts-17)
   - [JOIN-1](#join-1--never-downgrade-hash-eligible-equality-joins-to-block-nested-loop)
   - [BTree-1](#btree-1--replace-arraylist-posting-lists-in-btreeindex-with-o1-ordered-sets)
   - [BTree-2](#btree-2--stop-counting-the-whole-b-tree-on-every-parallel-range-search)
   - [TABLE-1](#table-1--eliminate-quadratic-clustered-table-insert-shifting-and-compact-on-insert)
   - [BULK-1](#bulk-1--route-bulk-insert--copy--bulkloadcsv-through-tablebulkinsert-or-a-bulk-window)
   - [UPSERT-1](#upsert-1--make-insert--on-conflict-use-index-lookup-instead-of-a-full-table-scan)
   - [COND-1](#cond-1--precompile-like-patterns-in-conditionevaluator-once-per-query)
   - [COND-2](#cond-2--cache-dotted-json-path-resolution-in-conditionevaluator)
   - [IN-1](#in-1--evaluate-in-lists-with-a-typed-hash-set-once-per-condition)
   - [VIEW-1](#view-1--stop-copying-each-row-into-a-treemap-per-viewrls-check)
   - [WIN-1](#win-1--fix-quadratic-window-range-frames-peer-scans-and-minmax-frame-evaluation)
   - [FK-1](#fk-1--make-foreign-key-parent-update-validation-ocu-not-ocu)
   - [PREP-1](#prep-1--build-prepared-sql-in-one-linear-pass-instead-of-replacefirst-per-parameter)
   - [MARKER-1](#marker-1--parse-sql-markers-once-per-query-not-once-per-row)
   - [SUBQ-1](#subq-1--cache-correlatedlateral-subquery-substitution-patterns-and-results)
   - [PARSE-1](#parse-1--remove-the-uppercase-copy-per-join-token-in-databaseextractjointables)
   - [PARSE-2](#parse-2--hoist-per-parse-regex-and-converter-map-rebuilds)
5. [Storage Engines and Buffer Pool Prompts (9)](#5-storage-engines-and-buffer-pool-prompts-9)
   - [Buffer-9](#buffer-9--remove-the-arraydeque-regression-in-lruevictionpolicy)
   - [CSV-8](#csv-8--split-csvtsv-lines-with-one-forward-scan)
   - [CSV-9](#csv-9--track-csv-quote-state-incrementally-across-multiline-records)
   - [JSONL-12](#jsonl-12--precompute-flattened-column-write-paths-in-jsonlrowwriter)
   - [JSONL-13](#jsonl-13--fix-quadratic-prefix-concatenation-and-static-index-rebuild-in-jsonpathresolver)
   - [Avro-20](#avro-20--maintain-an-o1-deleted-count-in-avrorowstorage)
   - [Avro-21](#avro-21--honour-bulk-mode-in-avrorowstorageinsertat-and-defer-index-shifts)
   - [Avro-22](#avro-22--replace-list-posting-lists-in-avrosecondaryindex)
   - [Avro-23](#avro-23--iterate-only-projected-columns-in-avroqueryexecutorconvertrecordtomap)
6. [Persistence, Transactions and Concurrency Prompts (7)](#6-persistence-transactions-and-concurrency-prompts-7)
   - [PERSIST-1](#persist-1--bulk-batch-commits-must-not-rewrite-the-whole-table-per-batch)
   - [UNDO-1](#undo-1--defer-ddl-undo-persistence-out-of-per-record-rollback-loops)
   - [ALTER-1](#alter-1--bulk-replay-the-dual-write-journal-instead-of-positional-addremove)
   - [SAVEPOINT-1](#savepoint-1--make-savepoint-bookkeeping-os-not-os²--osm)
   - [LOCK-1](#lock-1--index-lockmanager-resource-holders-by-txid)
   - [LOCK-2](#lock-2--avoid-quadratic-wait-for-graph-rebuild-and-pathindexof-in-deadlock-detection)
   - [TX-2](#tx-2--stop-scanning-activetransactions-per-table-lookup-policy-abort-and-horizon)
7. [Feature Module Prompts (14)](#7-feature-module-prompts-14)
   - [REPL-1](#repl-1--stop-rescanning-the-whole-wal-every-100-ms-in-logical-replication)
   - [REPL-2](#repl-2--make-streamingapplieradvanceappliedlsn-olog-t)
   - [REPL-3](#repl-3--replace-linear-segment-scans-in-raftlog)
   - [TRIG-1](#trig-1--cache-trigger-projection-asts-and-avoid-per-row-sql-reparse)
   - [JSONB-1](#jsonb-1--hoist-jsonb-literal-and-path-parsing-out-of-the-per-row-predicate)
   - [FTS-1](#fts-1--fix-quadratic-position-append-and-phrase-intersection-in-invertedindex)
   - [MASK-1](#mask-1--precompute-masking-policy-branches-and-column-lookups-per-result-set)
   - [SEC-1](#sec-1--replace-nested-full-table-scans-and-per-row-system-table-saves-in-rbac)
   - [SEC-2](#sec-2--make-audit-system-table-deletion-and-lookup-non-quadratic)
   - [MV-1](#mv-1--index-the-materialized-view-delta-journal-and-stop-reshaping-the-view-per-refresh)
   - [OPT-1](#opt-1--make-planfeedbackstore-eviction-and-runtime-history-trimming-non-quadratic)
   - [PART-1](#part-1--route-partitioned-rows-without-scanning-all-partitions-per-row)
   - [FUNC-1](#func-1--index-functionregistry-by-name-and-stop-recompiling-inlining-patterns-per-parameter)
   - [TVF-1](#tvf-1--build-table-returning-function-result-rows-without-rescanning-every-source-entry)
8. [Cross-cutting Recommendations and Suggested Order](#8-cross-cutting-recommendations-and-suggested-order)

---

## 1. Executive Summary and Audit Method

### 1.1 Method

The audit combined automated syntactic scanning of all `diesel/**/*.java` files with a manual read-only review split across four scopes:

1. **Query engine and DML** — `Database`, `SelectQuery`, `Table`, `InsertQuery`, `UpdateQuery`, `DeleteQuery`, `QueryParser`, `Subquery*`, `ConditionEvaluator`, joins, set operations, CTE, window, vectorized/parallel executor, optimizer.
2. **Storage and buffer pool** — `storage/` delimited/JSONL/Avro, `storage/json`, `storage/page`, `storage/tablespace`.
3. **WAL, recovery, MVCC, locking, transactions** — `wal/`, `recovery/`, `mvcc/`, `concurrency/`, `UndoLog`, transaction/commit/purge paths in `Database`.
4. **Feature modules** — replication/Raft, sharding, security/RLS/column masking/TDE, FTS, JSONB, arrays, views, materialized views, triggers, partitions, functions, cache, bulk, backup.

Only algorithmic complexity that grows super-linearly in a meaningful variable is listed (rows, columns, index entries, segments, transactions, locks, savepoints, policy rows, journal records, query parameters, etc.). Inherently quadratic operations that are only executed on small bounded sets, or intentionally nested-loop joins without equality keys, are not turned into remediation prompts. Fixed first-pass hotspots from `analytics/o2_prompts.md` are not re-reported (except the 7 still-unfixed Avro items).

### 1.2 Severity and distribution

| Group | Critical | High | Medium | Low | Total |
|---|---:|---:|---:|---:|---:|
| Carry-over from `analytics/o2_prompts.md` (Avro) | 0 | 0 | 7 | 0 | 7 |
| Query Engine and DML | 2 | 8 | 6 | 1 | 17 |
| Storage Engines and Buffer Pool | 0 | 4 | 5 | 0 | 9 |
| Persistence, Transactions and Concurrency | 0 | 1 | 6 | 0 | 7 |
| Feature Modules | 0 | 6 | 8 | 0 | 14 |
| **Total** | **2** | **19** | **32** | **1** | **54** |

### 1.3 Root-cause clusters

| Root cause | Prompts |
|---|---|
| Dense positional row-index maintenance (shifting rows / rekeying every index per row) | `TABLE-1`, `BULK-1`, `BTree-1`, `Avro-21`, `Avro-22` |
| Per-row re-derivation of query/plan artifacts (regex, JSON path, AST, schema index, config) | `COND-1`, `COND-2`, `IN-1`, `VIEW-1`, `WIN-1`, `MARKER-1`, `SUBQ-1`, `PREP-1`, `JSONB-1`, `TRIG-1`, `JSONL-12`, `JSONL-13`, `FTS-1`, `TVF-1` |
| Full table / file scan or rewrite repeated per row or per batch | `Avro-5`, `Avro-7`, `Avro-20`, `CSV-8`, `CSV-9`, `PERSIST-1`, `UNDO-1`, `SEC-1`, `SEC-2`, `MV-1`, `REPL-1`, `REPL-2`, `OPT-1`, `PARSE-1` |
| Linear data structures used for repeated lookup/removal | `BTree-1`, `BTree-2`, `Buffer-9`, `LOCK-1`, `LOCK-2`, `SAVEPOINT-1`, `TX-2`, `PART-1`, `FUNC-1`, `FK-1`, `UPSERT-1` |
| Algorithm/operator choice that turns an indexed lookup into a nested loop | `JOIN-1`, `WIN-1`, `FK-1` |
| Carry-over Avro hotspots (partition redistribution, boundary lookup, backup manifest, enum duplicate/lookup, partition column and crash scans) | `Avro-5`, `Avro-6`, `Avro-7`, `Avro-8`, `Avro-16`, `Avro-17`, `Avro-18` |

### 1.4 Highest-priority prompts

Implement first, in this order:

1. `JOIN-1` — every equality JOIN above 10k build rows currently degrades to an O(B×P) block nested loop.
2. `TABLE-1` and `BULK-1` — clustered-table single inserts and bulk loads are quadratic on tables with a clustered/primary-key index.
3. `Buffer-9` — a regression of the first-pass `Buffer-5` fix (`ArrayDeque.remove(Object)` is O(F) per pin).
4. `CSV-8` / `CSV-9` — quadratic delimited-file splitting and multi-line quote rescans on load.
5. `COND-1`, `COND-2`, `IN-1`, `WIN-1` — per-row condition/window work on every SELECT/UPDATE/DELETE scan.
6. `PERSIST-1` — bulk batch commits rewrite the whole table twice per batch.
7. `REPL-1` — logical replication rescans the whole WAL every 100 ms.
8. The 7 unfixed Avro carry-overs.

---

## 2. Execution Conventions

These conventions apply to all prompts in this document and are not repeated in each prompt:

- **Workflow:** follow `AGENTS.md` (pre-flight check, test depth by change type, update `PROMPT_STATUS.md` and `scripts/tia-mapping.txt` / `scripts/tag-mapping.tsv`, release via `make release`). A prompt that adds a new `diesel/*.java` class must add its TIA mapping line; a new test class must be mapped in `scripts/tag-mapping.tsv`.
- **Timing policy:** WAL/MVCC/recovery/page/storage-internal/feature-admin prompts skip `make timing-quick` unless the changed path is a SELECT/JOIN hot path. Query-path prompts run `make test` and `make timing-quick`; prompts whose text mentions JOIN / hash join / performance run `make check-profile` per `AGENTS.md` Step 6.
- **Test style:** prefer deterministic complexity proofs (operation counters, reflection-isolated counters, work ratios with calibrated bounds, structural assertions) over bare wall-clock assertions; when a wall bound is unavoidable, follow existing calibrated bounds (`< 2000 ms`, best-of-N, warm-up, `@Isolated` where needed). Do not add a `@Tag("flaky")` test unless the existing quarantine process in `AGENTS.md` applies.
- **Correctness first:** every change preserves SQL semantics (including MVCC visibility, transaction rollback, WAL/recovery, collation, CASE_INSENSITIVE behavior, type coercion and error messages). Tests must cover both the performance bound and the preserved semantics.
- **No direct `mvn` without `JAVA_HOME`:** use `make` targets or `scripts/mvn.ps1` / `scripts/make.ps1`; obey the `AGENTS.md` anti-hang timeouts.

---

## 3. Carry-over Prompts From `o2_prompts.md` (7)

The following prompts existed in `analytics/o2_prompts.md` but are still unfixed at `b3fead3`. They are repeated here in full with current line numbers so this document is self-contained.

---

### Avro-5 — Bucket rows by target sub-range in `RangePartitionStrategy.redistributeRows`

**Severity:** Medium (carry-over; still unfixed at `b3fead3`)
**Subsystem:** Avro
**Files:** `diesel/storage/avro/RangePartitionStrategy.java`
**Method:** `public RedistributionResult redistributeRows(String tableName, List<Map<String, Object>> rows, List<AvroRangePartitioner.RangeBoundary> subRanges, Set<Path> written)`
**Lines:** 63–101 (plus per-row helpers at 143–173, 191–198, 216–242)

**Pattern:**
```java
for (Map<String, Object> row : rows) {
    Object value = extractPartitionValue(row);              // O(row_size) scan
    Double numeric = toNumeric(value);                      // new HashMap + 9 lambdas per call
    AvroRangePartitioner.RangeBoundary targetSub = findTargetSubRange(numeric, subRanges); // O(subRanges)
    Path subDir = getPartitionDir(tableName, targetSub);    // reflection per row
    if (!written.contains(subDir)) {
        ...
        List<Map<String, Object>> existing = subStorage.scan();
        existing.add(row);
        subStorage.setRows(existing);
        subStorage.saveToFile(tableName);                  // writes whole partition
        written.add(subDir);
    } else {
        AvroRowStorage subStorage = newPartitionStorage(subDir.toString());
        subStorage.loadFromFile(tableName);                // reads whole partition
        List<Map<String, Object>> existing = subStorage.scan();
        existing.add(row);
        subStorage.setRows(existing);
        subStorage.saveToFile(tableName);                  // writes whole partition again
    }
}
```
**Complexity:** O(R × (S + P + partition_io)) where R = rows, S = sub-ranges, P = partition rows. When n rows land in one sub-range the else branch does 1 + 2 + ... + n row conversions and full-partition read/writes = O(R²) disk I/O and row work.
**Root cause:** Every row re-opens, deserializes, re-indexes (`setRows` rebuilds primary/secondary indexes) and rewrites its whole target partition. In addition, `toNumeric` allocates a `HashMap<Class<?>, Function<...>>` with nine lambdas per row and `getDataDir` does reflection (`AbstractRowStorage.class.getDeclaredMethod("resolveFilePath", String.class)`) per row.
**Required changes:**
1. Bucket rows by target sub-range directory in one pass:
   ```java
   Map<Path, List<Map<String, Object>>> buckets = new HashMap<>();
   for (Map<String, Object> row : rows) {
       Object value = extractPartitionValue(row);
       Double numeric = toNumeric(value);
       AvroRangePartitioner.RangeBoundary targetSub = findTargetSubRange(numeric, subRanges);
       buckets.computeIfAbsent(getPartitionDir(tableName, targetSub), k -> new ArrayList<>())
               .add(row);
   }
   ```
2. For each bucket: resolve the `AvroRowStorage` once, `loadFromFile` once if `written.contains(dir)` (or if existing partition dir exists), append all bucket rows with `existing.addAll(bucketRows)`, call `saveToFile` once, and `written.add(dir)`/`rangesCreated++` once.
3. Hoist `toNumeric`'s converter map to a `static final` map or a switch on `Number` subclasses; call `getDataDir` once per `redistributeRows` invocation and pass the resolved root down. Replace reflection with a package-private helper or protected method on `AbstractRowStorage`.
4. Replace `findTargetSubRange`'s linear scan with binary search/`floorEntry` once `subRanges` is ordered (see `Avro-6`).
5. Preserve error behavior: one failed bucket must still add the same "Failed to write row to sub-range ..." message (now per bucket/row as before) without aborting other buckets.
**Acceptance criteria:**
- `AvroRangePartitionerTest` and `AvroDatePartitionerTest` (or equivalent range partition tests) pass.
- New `RedistributeRowsIsORowsPlusPartitionsTest`: with R rows and one target sub-range, `saveToFile` is called once per target partition (not per row) and the number of `AvroRowStorage.setRows`/`loadFromFile` calls is O(buckets), not O(R).
- Resulting row contents and partition directory layout are byte/row identical to the old behavior (including `rangesCreated` and `errors`).
**Test additions:**
- `RedistributeRowsIsORowsPlusPartitionsTest` (instrumented `AvroRowStorage`/counter or subclass; assert ≤ one load/save per bucket).
- Extend existing range rebalancing correctness test with all-rows-in-one-range fixture.

---

### Avro-6 — Use binary search in `AvroRangePartitioner.resolveRangeForValue`

**Severity:** Medium (carry-over; still unfixed at `b3fead3`)
**Subsystem:** Avro
**Files:** `diesel/storage/avro/AvroRangePartitioner.java`
**Method:** `public RangeBoundary resolveRangeForValue(Object value)`
**Lines:** 207–218; also `addBoundary` 185–198, `setBoundaries` 172–184, `reindexBoundaries` helper

**Pattern:**
```java
public RangeBoundary resolveRangeForValue(Object value) {
    Double numeric = toNumeric(value);
    if (numeric == null) return null;
    for (RangeBoundary b : boundaries) {             // O(boundaries) per row
        if (numeric >= b.lowerInclusive() && numeric <= b.upperInclusive()) {
            return b;
        }
    }
    return null;
}
```
**Complexity:** O(rows × boundaries) when called per row (range routing/partitioning), O(B) per lookup with B = `boundaries.size()`.
**Root cause:** Every row lookup linearly scans all range boundaries. `boundaries` is a plain `ArrayList`; `setBoundaries` only sorts by `index()`, and `addBoundary` appends without maintaining lower-bound order, so binary search needs an ordering invariant first.
**Required changes:**
1. Maintain a lower-bound-sorted view (e.g., sort `boundaries` by `lowerInclusive()` in `setBoundaries`, `addBoundary`, and after `reindexBoundaries`, or rebuild a transient `TreeMap<Double, RangeBoundary>` keyed by `lowerInclusive()` whenever boundaries change).
2. Implement `resolveRangeForValue` using `floorEntry(numeric)` (verify `numeric <= entry.upperInclusive()`) or `Collections.binarySearch` over the sorted list comparing only `lowerInclusive` then checking the single candidate's `upperInclusive`. Handle gaps between boundaries returning `null` exactly as now.
3. Keep `getBoundaries()` returning boundaries in index order if callers/tests depend on `index()` order; do not change public record semantics.
**Acceptance criteria:**
- `AvroRangePartitionerTest` passes; boundary lookup over unsorted-input `addBoundary` calls and over generated ranges matches the old linear scan for edge values (lower, upper, gaps, nulls, NaN/unparseable values).
- New `ResolveRangeForValueIsOLogBoundariesTest`: instrumented comparator/counter proves ≤ ceil(log2(B)) + 1 boundary comparisons per lookup for B = 10⁴ and B = 10⁵ (not B comparisons); values in gaps return `null`.
**Test additions:**
- `ResolveRangeForValueIsOLogBoundariesTest` (comparator-counting boundaries or reflection-isolated timing-free counter).
- Extend `AvroRangePartitionerTest` with addBoundary-unsorted-then-resolve equivalence.

---

### Avro-7 — Cache the parsed manifest of `best` in `AvroRestoreManager.findBestBackup`

**Severity:** Medium (carry-over; still unfixed at `b3fead3`)
**Subsystem:** Avro
**Files:** `diesel/storage/avro/AvroRestoreManager.java`
**Method:** `private static File findBestBackup(File backupRoot, Instant pointInTime)`
**Lines:** 312–332

**Pattern:**
```java
File best = null;
for (File child : children) {
    ...
    AvroBackupManager.BackupManifest manifest = AvroBackupManager.readManifest(manifestFile);
    if (!manifest.startedAt().isAfter(pointInTime)
            && (best == null || manifest.startedAt().isAfter(
                    AvroBackupManager.readManifest(new File(best, AvroFileConstants.MANIFEST_FILE)).startedAt()))) {
        best = child;
    }
}
```
**Complexity:** O(B²) manifest file reads/deserializations for B backup directories (each new candidate re-reads `best`'s manifest from disk).
**Root cause:** The comparison compares against a freshly parsed manifest of the current `best` on every qualifying backup instead of keeping the parsed `best` manifest or its `startedAt` instant in a local variable.
**Required changes:**
1. Track `BackupManifest bestManifest = null` (or `Instant bestStartedAt`) alongside `File best`; compare `manifest.startedAt().isAfter(bestStartedAt)` and update both when choosing a new best.
2. Do not change the handling of unreadable manifests (warn + continue) or future-dated backups (`isAfter(pointInTime)`).
**Acceptance criteria:**
- `AvroRestoreManagerTest` passes; restore chooses the newest backup whose `startedAt` is not after `pointInTime`, with identical tie/error behavior.
- New `FindBestBackupIsOBackupsTest`: with 100 backup directories and instrumented manifest reader/counter, manifest parses ≤ B (not B²/2); test uses a sidecar counter or spyable helper.
**Test additions:**
- `FindBestBackupIsOBackupsTest`.
- Extend restore test for all-future/no-qualifying backups.

---

### Avro-8 — Replace O(construct) duplicate check and cache enum symbol lookup

**Severity:** Medium (carry-over; still unfixed at `b3fead3`, expanded to per-cell lookups)
**Subsystem:** Avro
**Files:** `diesel/storage/avro/AvroEnumHandler.java`
**Methods:** `createEnumSchema(String, List<String>, String)` (lines 53–68), `isValidSymbol(Schema, String)` (72–83), `canonicalSymbol(Schema, String)` (88–107)
**Lines:** 53–107; callers include `AvroRowStorage.fromAvroValue`/`toAvroValue` and `AvroUnionHandler.resolveBranchIndex`

**Pattern:**
```java
List<String> clean = new ArrayList<>(symbols.size());
for (String symbol : symbols) {
    ...
    if (clean.contains(symbol)) {              // O(S) inside O(S) loop -> O(S^2)
        throw new IllegalArgumentException("Duplicate enum symbol: " + symbol);
    }
    clean.add(symbol);
}
...
if (caseSensitive()) {
    return enumSchema.getEnumSymbols().contains(symbol); // O(S) per cell
}
for (String s : enumSchema.getEnumSymbols()) {           // O(S) per cell
    if (s.equalsIgnoreCase(symbol)) return true;
}
```
**Complexity:** O(S²) per enum schema creation; O(R × S) for R enum values during read/write/union resolution.
**Root cause:** Duplicate detection uses `ArrayList.contains`; every per-cell symbol validation/canonicalization rescans the schema's symbol list.
**Required changes:**
1. Use `LinkedHashSet<String> seen` in `createEnumSchema` (`if (!seen.add(symbol)) throw ...`), preserving original order via `new ArrayList<>(seen)`.
2. Build/cache per-`Schema` symbol lookup: `Map<String, String> exact` and (when case-insensitive) lowercase canonical map in a bounded/weak cache keyed by `Schema` (or a `ConcurrentHashMap<Schema, EnumLookup>`), with a cache-size guard; use it in `isValidSymbol` and `canonicalSymbol` for O(1) lookup.
3. Keep `caseSensitive()` config semantics; the cache key may include the config value if toggled at runtime (resolve both maps once).
**Acceptance criteria:**
- `AvroEnumHandlerTest` passes; duplicate detection preserves first-occurrence order; invalid/blank symbols and enum case-sensitivity behavior unchanged.
- New `CreateEnumSchemaIsOSymbolsTest` (10⁵ symbols completes within linear work / no `contains` count), and `EnumSymbolLookupIsO1Test` (ratio of lookup work at S=10 vs S=10⁴ is O(1) after warm-up).
**Test additions:**
- `CreateEnumSchemaIsOSymbolsTest`, `EnumSymbolLookupIsO1Test`.

---

### Avro-16 — Resolve the partition column once in `AvroHashPartitioner`

**Severity:** Medium (carry-over; still unfixed at `b3fead3`)
**Subsystem:** Avro
**Files:** `diesel/storage/avro/AvroHashPartitioner.java`
**Method:** `private Object extractPartitionValue(Map<String, Object> row)`
**Lines:** 431–441

**Pattern:**
```java
private Object extractPartitionValue(Map<String, Object> row) {
    if (config.getPartitionColumn().isEmpty()) return null;
    for (Map.Entry<String, Object> e : row.entrySet()) {        // O(row_size) per row
        if (e.getKey().equalsIgnoreCase(config.getPartitionColumn())) {
            return e.getValue();
        }
    }
    return null;
}
```
**Complexity:** O(rows × row_size) per `bucketize`/partition write; `config.getPartitionColumn()` is invoked repeatedly in the loop.
**Root cause:** The partition column name is not resolved to an actual row key once per operation; each row scans all entries with case-insensitive comparison.
**Required changes:**
1. In the partitioner constructor or first `bucketize`/write call, resolve the actual schema column key (case-insensitively) once and cache it (`partitionColumnKey`).
2. In `extractPartitionValue`, use `row.get(partitionColumnKey)` first; fall back to a `TreeMap<>(String.CASE_INSENSITIVE_ORDER)` / direct key map only when rows may have variant casing. Avoid rebuilding a map per row; if rows are schema-ordered `Map<String,Object>`, direct `.get` is O(1).
3. Ensure the column-name resolution is invalidated/recomputed if the partitioner is reused with a different row schema (or document that config is immutable per instance).
**Acceptance criteria:**
- `AvroHashPartitionerTest` passes; missing column returns `null`, case-insensitive column matching still works.
- New `ExtractPartitionValueIsO1Test`: with 10² columns, per-row lookup performs one column lookup/zero `entrySet` scans after the first call.
**Test additions:**
- `ExtractPartitionValueIsO1Test`.

---

### Avro-17 — Resolve the partition column once in `RangePartitionStrategy`

**Severity:** Medium (carry-over; still unfixed at `b3fead3`)
**Subsystem:** Avro
**Files:** `diesel/storage/avro/RangePartitionStrategy.java`
**Method:** `private Object extractPartitionValue(Map<String, Object> row)`
**Lines:** 204–214

**Pattern:** Identical to `Avro-16`:
```java
for (Map.Entry<String, Object> e : row.entrySet()) {
    if (e.getKey().equalsIgnoreCase(partitionColumn)) {
        return e.getValue();
    }
}
```
**Complexity:** O(rows × row_size) inside `redistributeRows` and `splitRange`/`mergeRanges`.
**Root cause:** Same as `Avro-16`; the strategy already receives the partition column in its constructor, so the actual key can be resolved once.
**Required changes:**
1. Apply the same resolution as `Avro-16`: cache a resolved case-insensitive key or direct row-key accessor on the strategy instance; avoid per-row `entrySet` scan.
2. Coordinate with `Avro-5`: the bucket pass should also hoist `getDataDir` and `toNumeric` as described there.
**Acceptance criteria:**
- `AvroRangePartitionerTest`, `AvroDatePartitionerTest` pass.
- New `RangeExtractPartitionValueIsO1Test`: with 10² columns, per-row lookup is O(1) after the first resolution.
**Test additions:**
- `RangeExtractPartitionValueIsO1Test`.

---

### Avro-18 — Run `detectCrash` once for batch recovery in `AvroRecoveryManager`

**Severity:** Medium (carry-over; still unfixed at `b3fead3`)
**Subsystem:** Avro
**Files:** `diesel/storage/avro/AvroRecoveryManager.java`
**Method:** `public FileRecovery recoverFile(File avroFile)` (lines 238–255) and callers that loop per file
**Lines:** 238–255; `recoverOnStartup` 185–220

**Pattern:**
```java
public FileRecovery recoverFile(File avroFile) {
    long t0 = System.nanoTime();
    CorruptedFile cf;
    try {
        List<CorruptedFile> found = detector.detectCrash(avroFile.getParentFile()).corruptedFiles()
                .stream().filter(c -> c.file().equals(avroFile))
                .toList();
        cf = found.isEmpty() ? null : found.get(0);
    } ...
    return recoverCorruptedFile(cf);
}
```
**Complexity:** O(F²) integrity scans when `recoverFile` is called for each of F files in a directory: `detectCrash(parent)` walks and validates every `.avro` file in the directory on every call.
**Root cause:** No batch entry point; each per-file call repeats whole-directory crash detection instead of reusing one `detectCrash` result.
**Required changes:**
1. Add `public List<FileRecovery> recoverFiles(List<File> avroFiles)` that calls `detector.detectCrash(...)` once per distinct parent directory (cache map `parent -> CrashDetectionReport`), then maps requested files to the matching `CorruptedFile` or a no-op `FileRecovery` (`RecoveryAction.NONE`).
2. Update callers that loop `recoverFile` to use `recoverFiles`; keep `recoverFile` as a single-file convenience that delegates or still works for one file.
3. Preserve warning/failure return shapes and statistics.
**Acceptance criteria:**
- `AvroRecoveryManagerTest`, `AvroRecoveryTest`, `AvroIntegrityCheckerTest` pass.
- New `RecoverFilesIsOFilesTest`: with 100 files, `detectCrash` is invoked at most once per parent directory (not 100 times); mixed intact/corrupted inputs return matching outcomes.
**Test additions:**
- `RecoverFilesIsOFilesTest`.

---

## 4. Query Engine and DML Prompts (17)

---

### JOIN-1 — Never downgrade hash-eligible equality joins to block nested loop

**Severity:** Critical
**Subsystem:** Query / Optimizer
**Files:** `diesel/SelectQuery.java`, `diesel/optimizer/AdaptiveJoinExecutor.java`, `diesel/ConfigLoader.java`
**Methods:** `SelectQuery.executeHashJoin`, `SelectQuery.shouldReplanToNestedLoop`, `SelectQuery.preferNestedLoopByStatistics`, `AdaptiveJoinExecutor.choose`
**Lines:** `SelectQuery.java:1809–1882` (executeHashJoin), `2057–2062` (replan), `3576–3620` (statistics decision); `AdaptiveJoinExecutor.java:41–49`; `ConfigLoader.java:474–489` (default threshold `10_000`)

**Pattern:**
```java
// SelectQuery.executeHashJoin
AdaptiveJoinExecutor.Decision decision = AdaptiveJoinExecutor.decide(
        countAdaptiveBuildSide(join, joinTable, ctx),
        ConfigLoader.getAdaptiveJoinHashThreshold());
if (decision.switchedToNestedLoop()) {
    ctx.forJoin(join, false, lastStream, null, null);
    return runBlockNestedLoopJoin(joinedRows, joinTable, ctx);
}

// AdaptiveJoinExecutor.choose
JoinAlgorithm algorithm = buildRows < threshold
        ? JoinAlgorithm.HASH : JoinAlgorithm.NESTED_LOOP;
return new Decision(algorithm, buildRows, threshold);
```
**Complexity:** For an equality join with B build rows and P probe rows, `HASH` is O(B + P) (or O(B + P) I/O for the partitioned spill path); the current branch makes it O(B × P) whenever `B >= threshold` (default 10,000). Two 100k-row tables become 10^10 comparisons. `shouldReplanToNestedLoop()` can also force O(B × P) after one adaptive deviation, and `preferNestedLoopByStatistics()` can select nested loop from a cost model even for equality joins when the cost estimate is off.
**Root cause:** `AdaptiveJoinExecutor.choose` treats "large build side" as a reason to abandon hashing (`buildRows >= threshold -> NESTED_LOOP`), which is the opposite of the memory-spill case. `executeHashJoin` runs this decision before the existing partitioned-hash-join budget check, so larger joins never reach the spill path. `countAdaptiveBuildSide` also materialises/iterates the build side just to count it, adding an O(B) pass per join.
**Required changes:**
1. In `AdaptiveJoinExecutor.choose`/`decide`, never return `NESTED_LOOP` for a hash-eligible equality join because the build side is large. Return `HASH`; let `SelectQuery` route oversized hash tables to `runPartitionedHashJoin` when estimated bytes/rows exceed `maxInMemoryRows`/`maxHashTableSizeBytes` (already implemented below the adaptive check).
2. Restrict `shouldReplanToNestedLoop()` so it cannot switch an equality-join plan to nested loop unless the join is not hash-eligible (no equality condition / CROSS / OR-without-specialized-hash) or a hard work cap is exceeded; otherwise re-plan to partitioned hash. Update `preferNestedLoopByStatistics` with a guard preserving hash for equality joins above a small build/probe crossing where HASH is asymptotically cheaper; keep the cost model only for tiny sides and non-equi joins.
3. Keep the `adaptive.join.hash.threshold` config key but redefine/document it as the hash-side bypass / minimum-hash threshold, or repurpose it as the hash-table build threshold; default must not force nested loop. Preserve metrics fields (`lastAdaptiveJoinDecision`, `lastJoinUsedPartitioning`) for `EXPLAIN`.
4. `countAdaptiveBuildSide`: count via existing table row-count/statistics when no prefiltered rows are materialized; only iterate when an actual prefiltered list exists, and reuse that list in `resolveHashJoinSideTables` instead of materializing twice.
5. Apply the same hash-preserving rule to outer join path (`executeOuterJoin`) if it shares the adaptive decision; preserve `CROSS APPLY`/`LATERAL`/non-equi behavior.
**Acceptance criteria:**
- All existing join tests pass; results/order of `INNER`, `LEFT`, `FULL`, `CROSS`, multi-join, OR-join, partitioned-spill, and adaptive-replan tests are unchanged.
- New `EqualityJoinAboveThresholdStaysHashTest`: with a low forced threshold (e.g. `-Dadaptive.join.hash.threshold=100`) and two tables of 1,000+ rows with equality `ON`, the plan/decision records HASH/partitioned hash (not nested loop), the produced rows match a reference, and an instrumented counter proves the result is not produced by a B×P pair scan. Verify `EXPLAIN` reports the hash/partitioned hash algorithm.
- New `HashJoinSpillPathAboveMemoryBudgetTest`: large build side reaches `runPartitionedHashJoin` rather than nested loop and returns identical rows.
**Test additions:**
- `EqualityJoinAboveThresholdStaysHashTest` (`@Tag("query")`).
- `HashJoinSpillPathAboveMemoryBudgetTest` (`@Tag("query-full")`).
- Update/keep existing adaptive join tests if they assert the old downgrade behavior.

---

### BTree-1 — Replace ArrayList posting lists in `BTreeIndex` with O(1) ordered sets

**Severity:** High
**Subsystem:** Query / Index
**Files:** `diesel/BTreeIndex.java`, `diesel/DeleteQuery.java`, `diesel/UpdateQuery.java`, `diesel/Table.java`, `diesel/UniqueIndex.java`, `diesel/CoveringBTreeIndex.java`, `diesel/CompositeBTreeIndex.java`
**Methods:** `BTreeIndex.insertNonFull`, `BTreeIndex.remove`, `BTreeIndex.search`, `DeleteQuery.tombstoneRow`, `UpdateQuery.applyPerRowUpdate`, `Table.updateIndicesAfterInsert`
**Lines:** `BTreeIndex.java:63–64, 140–144, 219–234, 287–299, 5002–5045 (Table); DeleteQuery.java:345–360; UpdateQuery.java:361–383`

**Pattern:**
```java
// BTreeIndex.Node
List<List<Integer>> rowIndices; // leaf: one ArrayList<Integer> per key
...
x.rowIndices.get(i).add(rowIndex);
...
List<Integer> indices = x.rowIndices.get(j);
if (indices.remove(Integer.valueOf(rowIndex))) { ... } // O(k) scan + shift
...
private List<Integer> search(Node x, Object key) {
    ...
    result.addAll(x.rowIndices.get(i)); // copies posting list per lookup
}
```
**Complexity:** With k rows having the same indexed key, `remove(key, rowIndex)` is O(k) (`ArrayList.remove(Object)`), `search(key)` is O(k) by necessity for result size but copies, and `Table/DeleteQuery` remove one entry per row per index: D deletes/updates on a low-cardinality key of size k = O(D × k), O(N²) when k ≈ N. `Table.updateIndicesAfterInsert` also calls `search(key)` + `contains(i - 1)` + `remove` + `insert` for every shifted row.
**Root cause:** The first-pass CSV-6/JSONL-4 fix switched storage posting lists to `LinkedHashSet`, but the engine-level `BTreeIndex` retained `ArrayList<Integer>` postings. Removing a row from a low-cardinality BTree index degrades to a linear scan and array shift; searching copies every hit.
**Required changes:**
1. Change leaf postings to a set with O(1)/O(log k) membership/removal. Recommended: `LinkedHashSet<Integer>` per key (insertion order preserved, O(1) add/remove), or `TreeSet<Integer>` if naturally ordered. Keep `Node` serialization compatible via a custom `writeObject/readObject` that writes/reads collections and tolerates the old `List` form (or bump the index serialization format with a clear migration).
2. Make `search(key)` return `List<Integer>` sorted ascending when the existing API/tests require row order (materialize from the set and sort only when needed); avoid `addAll` copying twice. `rangeSearch`/`rangeSearchLow`/`rangeSearchHigh` must produce the same ascending order and no duplicates.
3. `insertNonFull`: use `set.add(rowIndex)` O(1); `remove`: `set.remove(rowIndex)` O(1), remove the key only when empty; adjust `validateNode` for the new collection type.
4. In `DeleteQuery.tombstoneRow`/`UpdateQuery`: keep single-index-entry removal per row O(1) now; optionally batch deletions by collecting `(key,rowIndex)` across rows and removing per key to reduce lookups, but do not change MVCC semantics (dead unique-slot recycling, `evictDeadUniqueEntries`).
5. `Table.updateIndicesAfterInsert` must stop calling `search(name)` + `contains` per shifted row; implement a bulk `shiftRowIndexes(int fromRowIndex, int delta)` (or a `Table` batch shift) as described in `TABLE-1`. At minimum, for each index key shift via the index's internal range/ordered structure rather than `search()+remove()+insert()` per row.
6. `CoveringBTreeIndex` inherits BTree posting storage; `CompositeBTreeIndex` delegates to BTree and must keep composite key equality/range behavior.
**Acceptance criteria:**
- Existing index/BTree/join/delete/update tests pass; duplicate-key searches return all rows in ascending row order; unique index duplicate checks still work; serialization round-trip of an index with duplicate keys passes.
- New `BTreeRemoveIsO1Test` (ratio-bound work/operation count or wall bound with N=100k rows where one key has 50k postings: update/delete 1k rows must not depend on posting size; compare k≈50k vs k≈2 with a ratio bound). New `BTreeSearchOrderTest` (range/equality results sorted, no duplicates, after inserts/removes/compaction).
**Test additions:**
- `BTreeRemoveIsO1Test`, `BTreeSearchOrderTest` (`@Tag("query")` / `@Tag("storage")` as appropriate).
- Extend `IndexTest`/`BTreeIndexTest` serialization and duplicate-posting cases.

---

### BTree-2 — Stop counting the whole B-tree on every parallel range search

**Severity:** Medium
**Subsystem:** Query / Index
**Files:** `diesel/BTreeIndex.java`, `diesel/SelectQuery.java`
**Methods:** `BTreeIndex.rangeSearchParallel`, `rangeSearchLowParallel`, `rangeSearchHighParallel`, `estimateRangeSize`, `estimateRangeSizeLow`, `estimateRangeSizeHigh`, `countAllKeys`, `countKeysAbove`, `countKeysBelow`, `estimateBoundedRangeSize`
**Lines:** `BTreeIndex.java:503–543, 577–690`; callers `SelectQuery.java:5026–5044`

**Pattern:**
```java
public List<Integer> rangeSearchParallel(Object low, Object high) {
    long estimatedSize = estimateRangeSize(low, high); // <= countAllKeys(root) O(N)
    if (estimatedSize < parallelIndexScanThreshold) return rangeSearch(low, high);
    return executeParallelRangeSearch(low, high);
}
private long estimateRangeSizeLow(Object low) {
    if (low == null) return countAllKeys(root);
    return countKeysAbove(root, low); // full subtree traversal
}
```
**Complexity:** O(N) index-node traversal per range query (`<`, `<=`, `>`, `>=` with parallel index scan enabled) just to choose between sequential and parallel; O(N) extra work on top of the actual range result, and repeated per query. `countKeysAbove/Below` recursively counts all matching subtrees even when only needing a threshold comparison.
**Root cause:** There is no maintained total/subtree key count and no early exit at the parallel threshold; every `rangeSearch*Parallel` call performs a full traversal.
**Required changes:**
1. Maintain an entry/key count on `BTreeIndex` updated by `insert`, `remove`, `bulkLoad`, `readObject`/deserialization and clear; for `low == null && high == null` return it O(1). For partial bounds either maintain per-node subtree entry counts (updated on split/merge/insert/remove) or add an early-exit counter that stops once `> parallelIndexScanThreshold` (return threshold+1), making estimate O(log N + threshold).
2. Keep the exact `rangeSearch*` methods unchanged; only the estimator changes. Ensure `countAllKeys`/`countKeysAbove/Below` recursion is not called on the hot path after change (keep helpers for tests/diagnostics if useful).
3. Preserve threshold config behavior and parallel ordering.
**Acceptance criteria:**
- Existing parallel index scan tests pass; results/order identical to sequential `rangeSearch*`.
- New `RangeSearchEstimateIsOThresholdTest`: with 100k index entries and `parallelIndexScanThreshold` small, estimator node-visit counter ≤ O(log N + threshold) for bounded/unbounded ranges (not O(N)); full-index count returns exact count O(1).
**Test additions:**
- `RangeSearchEstimateIsOThresholdTest` (`@Tag("query")`).

---

### TABLE-1 — Eliminate quadratic clustered-table insert shifting and compact-on-insert

**Severity:** Critical
**Subsystem:** Query / Table
**Files:** `diesel/Table.java`, `diesel/BTreeClusteredIndex.java`, `diesel/UniqueIndex.java`, `diesel/HashIndex.java`, `diesel/BitmapIndexAdapter.java`, `diesel/CoveringBTreeIndex.java`, `diesel/CompositeBTreeIndex.java`
**Methods:** `Table.addRowWithIndex`, `addRowWithMVCC`, `restoreRow`, `insertIntoClusteredPosition`, `updateIndicesAfterInsert`, `getDeletedCount`, `compact`, `insertRowIntoIndexes`
**Lines:** `Table.java:4550–4607`, `4633–4691`, `4909–4924`, `5002–5048`, `3419–3445` (removeRow), `3502–3520` (`deletedRows.cardinality()`), `3546–3656` (compact); `BTreeIndex.java:219–234, 287–299`

**Pattern:**
```java
// addRow/addRowWithMVCC/restoreRow
if (hasClusteredIndex) {
    ...
    if (getDeletedCount() > 0) {
        compact();                    // full scan + storage.setRows + rebuildAllIndexes
    }
    rowIndex = insertIntoClusteredPosition(validatedRow, key);
}
...
// insertIntoClusteredPosition
rows.add(insertIndex, row);           // O(N) ArrayList shift
RowStorage.callWith(storage, s -> s.insertAt(insertIndex, row)); // storage shift / copy
clusteredIndex.insert(clusteredKey, insertIndex);
insertRowIntoIndexes(row, insertIndex);
updateIndicesAfterInsert(insertIndex);
...
// updateIndicesAfterInsert
for (int i = insertIndex + 1; i < rows.size(); i++) {
    Map<String, Object> row = rows.get(i);
    ...
    for (Map.Entry<String, Index> entry : indexes.entrySet()) {
        List<Integer> currentIndices = entry.getValue().search(key);
        if (currentIndices.contains(i - 1)) {
            entry.getValue().remove(key, i - 1);
            entry.getValue().insert(key, i);
        }
    }
}
```
`getDeletedCount()` is `deletedRows.cardinality()` (O(N/64) called on every clustered insert as well as DeleteQuery), and `compact()` runs inside the insert while tombstones exist, doing `storage.scan()`, `storage.setRows(newRows)`, `rebuildAllIndexes()` and MVCC remapping.
**Complexity:** One mid-table clustered insert is O((N − insertIndex) × M × (index search/remove/insert + posting-list cost)) = up to O(N·M·log N); N single-row inserts = O(N²·M·log N). `getDeletedCount()` adds O(N/64) per insert. Alternating delete/insert (or PITR commits with tombstones) triggers a full O(N log N) compact + index rebuild on each insert => O(N² log N). Bulk loaders (`BULK-1`) hit the same path per row.
**Root cause:** Row positions are dense array indexes; inserting into the sorted clustered position shifts every later row and the code re-keys every index entry one row at a time with `search/contains/remove/insert`. Compaction is opportunistically invoked from the insert path, multiplying the cost.
**Required changes:**
1. **O(1) deleted count:** add an `int deletedCount` maintained on `markDeleted`, tombstone restore/clear, `compact`, `fastTruncate`, `restoreTruncateSnapshot`, `replaceRowsAtomically`, `reloadFromStorage`, `applyMvDelta`, `restoreRowAfterUpdateUndo`/undo paths and deserialization; use it in `getDeletedCount()` and `DeleteQuery.updateIndexes`. Add tests for parity with `deletedRows.cardinality()` across all mutation paths.
2. **Do not call `compact()` from `addRow`/`addRowWithMVCC`/`restoreRow` (or any insert path).** Tombstones are already skipped by visibility and unique/dead-entry logic; compaction belongs to explicit VACUUM, `VacuumManager`, delete-threshold paths (`DeleteQuery.updateIndexes`), or load boundaries. Remove the `if (getDeletedCount() > 0) compact();` blocks and document the contract.
3. **Bulk suffix shift:** avoid per-row `search/contains/remove/insert` in `updateIndicesAfterInsert`. Add a bulk `Index.shiftPositions(int fromRowIndex, int delta)` (default no-op or iterate) implemented efficiently by each index type: `BTreeIndex`/unique postings iterate affected keys/entries once (using ordered `TreeSet`/range or sorted key iteration), `HashIndex` remaps posting positions once, `BitmapIndexAdapter` and `CoveringBTreeIndex` shift/move their per-row maps once; `Table.insertIntoClusteredPosition` calls it once per index after the new row is inserted. For `BTreeClusteredIndex`, shift the suffix via its key-sorted structure rather than searching each row's key.
4. **Clustered batch path:** route batch inserts/loads through `Table.bulkInsert` or a new `Table.bulkInsertPrepared(List<...>)` that sorts/merges once and rebuilds indexes once (see `BULK-1`). For single inserts, consider stable row IDs in index entries as a follow-up to remove positional shifts entirely; at minimum eliminate the extra log/posting factor and sort the input when possible.
5. Keep storage `insertAt` semantics for clustered storage; for bulk loads use `setRows`/bulk window (already in `Table.bulkInsert`) so storage index managers rebuild once. Ensure insertion ordering, sequence values and duplicate checking stay identical.
6. `Table.removeRow` tail `rowLocks` loop can remain for rare physical removes, but `compact()`/system-table callers should avoid repeated head removals (see `SEC-2`/`OPT-1`).
**Acceptance criteria:**
- Existing clustered/primary-key/unique/index tests and PITR/MVCC tests pass.
- New `ClusteredInsertIndexShiftIsLinearTest`: instrument each index's shift/insert/remove/search counters; inserting one row into the middle of N=10k rows calls `shiftPositions` once per index and performs O(N) total posting moves, not O(N × M × log N) searches; no `search()+contains()` per shifted row.
- New `InsertDoesNotCompactWithTombstonesTest`: table with tombstoned rows; inserting a row does not call `compact`/`rebuildAllIndexes` (counter or storage `setRows` spy), tombstones remain until vacuum/delete threshold, row visibility remains correct.
- New/updated `DeletedCountIsO1Test`: work counter proves `getDeletedCount()` is O(1) and matches cardinality across all tombstone paths.
- Measure `N` alternating delete/insert operations (N=5k) no longer scales quadratically in index work.
**Test additions:**
- `ClusteredInsertIndexShiftIsLinearTest`, `InsertDoesNotCompactWithTombstonesTest`, `DeletedCountIsO1Test` (`@Tag("query")` / `@Tag("storage")`).

---

### BULK-1 — Route Bulk INSERT / COPY / bulkLoadCSV through `Table.bulkInsert` or a bulk window

**Severity:** High
**Subsystem:** Query / Bulk Load
**Files:** `diesel/BulkLoader.java`, `diesel/InsertQuery.java`, `diesel/Table.java`, `diesel/Database.java`, `diesel/DumpAccess.java`, `diesel/bulk/CopyFromExecutor.java`
**Methods:** `BulkLoader.load`, `BulkLoader.insertSink`, `CopyFromExecutor.load`, `Table.insertFromCsv`, `Table.restoreRow`, `Database.bulkLoadCSV`, `DumpAccess.restoreRow`
**Lines:** `BulkLoader.java:25–64`; `Database.java:7818–7851` (`bulkLoadCSV`), `3356–3372` / `3399–3416` (COPY atomic load), `3194–3240` (bulk atomic context); `Table.java:5068–5114` (`bulkInsert`), `6077–6180` (`restoreRow`/`insertFromCsv`); `DumpAccess.java:61–67`

**Pattern:**
```java
// BulkLoader.load
while (reader.hasNext()) {
    Map<String, Object> raw = reader.next();
    InsertQuery.insertRow(table, InsertQuery.buildRowFromMap(table, raw)); // per row
    context.rowInserted();
}
// Table.beginBulkUpdate() only forwards to storage:
public void beginBulkUpdate() { if (storage != null) storage.beginBulkUpdate(); }
```
`insertRow` goes through `addRow`/`addRowWithMVCC`/`restoreRow`, which for a clustered table calls `insertIntoClusteredPosition`, shifts `ArrayList`/storage positions and re-keys indexes per row. `Database.bulkLoadCSV` loops `table.insertFromCsv(...) -> restoreRow(row)` and then calls `rebuildAllIndexes()` again; `DumpAccess.restoreRow` calls the same per-row path.
**Complexity:** K bulk rows into an existing/comparably sized table on a clustered/indexed table: O(K × (N + K) × M log(N+K)) => quadratic when K≈N, while `Table.bulkInsert` already implements an O((N+K) log(N+K)) sorted merge + one index rebuild. Bulk loader's `beginBulkUpdate` is only a storage-level hook; the in-memory `indicesDisabled`/`deferredIndexOps` bypass and the dense `ArrayList.add(insertIndex, ...)` shift remain active.
**Root cause:** Two bulk systems exist — the per-row `InsertQuery.insertRow` pipeline (with validation/triggers/WAL/RLS) and `Table.bulkInsert` (fast sorted append + single rebuild) — but BULK INSERT/COPY/test-fixture loaders always use the per-row path; the `beginBulkUpdate` API was mistakenly assumed to cover in-memory index maintenance.
**Required changes:**
1. Add a table-level bulk-session API that keeps per-row semantics while amortizing structural work. Either:
   - (a) extend `Table.bulkInsert` with a prepared-row hook that runs the same `InsertQuery` per-row validation/default/trigger/CHECK/RLS/FK/WAL/undo hooks and then merges validated rows once (preferred), or
   - (b) add `Table.beginBulkInsert()` / `Table.bulkAppend(Map)` / `Table.endBulkInsert()` that buffers validated rows and merges them into the row list/clustered order once, rebuilds all indexes once and rebuilds storage via `setRows` in one bulk window.
2. Wire `BulkLoader.load` and `BulkLoader.insertSink`/`CopyFromExecutor` to buffer rows in batches (configurable, default e.g. 4,096 rows; honor `BulkLoadOptions` batch semantics and ON ERROR = continue/stop). Run the exact per-row `InsertQuery` conversion/validation/trigger/constraint/sequence/RLS/WAL/undo behavior before merging. Preserve triggers/sequence assignment order for non-bulk cases; if rows are reordered only for clustered-key merge, document/verify that clustered order doesn't change observable row values or row IDs returned by `INSERT ... RETURNING`.
3. Update `Database.bulkLoadCSV` (test fixture hook) to parse all rows and call a batch `restoreRows(List<Map>)` (or `bulkInsert` after taking the same validation path) instead of `insertFromCsv -> restoreRow` per row followed by `rebuildAllIndexes`; `DumpAccess.restoreRow` may keep single-row API but backup/restore batch callers should use the batch entry.
4. `BulkLoadOptions` `disableIndexes=true` should actually disable in-memory engine index maintenance during the load (or use the buffer path); `beginBulkUpdate` remains for storage index managers. Ensure deferred `insertRowIntoIndexes`/`updateIndicesAfterInsert` are not run per row; one rebuild at end.
5. Preserve autocommit/batch commit semantics of `BulkBatchCommitter` (commit boundaries + rollback on error) — do not break `PERSIST-1` batch persistence semantics (fix persistence separately).
**Acceptance criteria:**
- Existing `BulkInsertTest`, `CopyFromTest`, `CopyToTest`, format bulk tests, trigger/constraint/RLS tests pass with identical row contents/results and rollback behavior.
- New `BulkInsertClusteredIsONLogNTest`: load 100k shuffled rows into a clustered table (with secondary + unique indexes); old path performs quadratic shifts/rekeys; new path completes with O((N+K) log(N+K)) structural work (count operations or calibrated ratio bound), correct PK order and indexes, restart/reload identical.
- New `BulkLoadDoesNotUsePerRowInsertPathTest`: instrument `Table.updateIndicesAfterInsert`/`insertIntoClusteredPosition` counters during BULK INSERT/COPY/test fixture; per-row path counter is 0 (or O(N) total merge, not O(K·N)); `Database.bulkLoadCSV` rebuilds indexes at most once.
**Test additions:**
- `BulkInsertClusteredIsONLogNTest`, `BulkLoadDoesNotUsePerRowInsertPathTest` (`@Tag("storage")` / `@Tag("large")` for big fixture).
- Extend `BulkInsertSqlTest`/`CopyFromTest` with clustered+indexed target tables.

---

### UPSERT-1 — Make `INSERT ... ON CONFLICT` use index lookup instead of a full table scan

**Severity:** High
**Subsystem:** DML
**Files:** `diesel/InsertQuery.java`, `diesel/Table.java`
**Method:** `InsertQuery.executeWithConflict`
**Lines:** `InsertQuery.java:314–350` (scan), `379–387` (`uniqueColumns`)

**Pattern:**
```java
List<Map<String, Object>> rows = table.getRows(); // full copy
int matchedIndex = -1;
Map<String, Object> matchedRow = null;
for (int rowIndex = 0; rowIndex < rows.size(); rowIndex++) {
    if (!table.isRowVisibleToReader(rowIndex)) continue;
    Map<String, Object> visibleRow = table.getVisibleRowForReader(rowIndex, rows.get(rowIndex));
    for (String column : conflictColumns) {
        Object key = candidate.get(column);
        if (key != null && Objects.equals(key, visibleRow.get(column))) {
            matchedIndex = rowIndex; matchedRow = visibleRow; break;
        }
    }
    if (matchedIndex >= 0) break;
}
```
**Complexity:** O(N) row materialization + scan per statement; N upserts = O(N²); even when a unique index exists on the conflict column, the index is bypassed. Extra cost from `table.getRows()` copying the whole table each time.
**Root cause:** `executeWithConflict` finds the conflicting row by brute force instead of querying the unique index (`Table.findRowsByValue` / `Index.search`). Conflict columns come from `uniqueColumns(table)` / `ON CONFLICT (col)` / constraint name, so the index usually exists; when the target is explicit and not indexed the user must get the proper SQL error (or validate uniqueness).
**Required changes:**
1. For each conflict column (or composite target), resolve the backing unique index/constraint; look up candidate rows through `table.findRowsByValue(column, key)` or direct `index.search(key)`. For a multi-column conflict target, intersect candidate row indexes rather than scanning.
2. Filter hits by `isRowVisibleToReader(rowIndex)` and build `visibleRow` via `getVisibleRowForReader(rowIndex, rows.get(rowIndex))` without materializing all rows. Choose the same first matching row order as the old scan when multiple visible hits are possible (sort candidate indexes ascending, or preserve deterministic order).
3. Handle `ON CONFLICT DO NOTHING` / `DO UPDATE` behavior, `RETURNING`, `lastAffectedRows`, dead unique slots (`blocksUniqueInsert`/`evictDeadUniqueEntries`) and MVCC tombstones exactly as before; if an explicit target column has no unique index, throw the same/appropriate error as current parser/executor expectations instead of scanning.
4. Composite unique indexes (if supported) should use `CompositeBTreeIndex.search(compositeKey)`; if not, validate target is single-column unique index.
**Acceptance criteria:**
- Existing upsert/conflict tests pass (insert, do nothing, do update, returning, partial duplicate, MVCC visibility).
- New `UpsertOnConflictIsOLogNTest`: 10k sequential upserts on unique PK/unique column; instrument `Table.getRows` / index search counters so each statement does ≤ O(log N) index lookup + O(1) row materialization (no `getRows` full scan); ratio/operation bound independent of N; duplicate-conflict and update paths verified.
**Test additions:**
- `UpsertOnConflictIsOLogNTest` (`@Tag("query")` / `@Tag("storage")`).

---

### COND-1 — Precompile LIKE patterns in `ConditionEvaluator` once per query

**Severity:** High
**Subsystem:** DML / Conditions
**Files:** `diesel/ConditionEvaluator.java`, `diesel/UpdateQuery.java`, `diesel/DeleteQuery.java`, `diesel/SelectQuery.java`, `diesel/ViewConditionEvaluator.java`
**Method:** `ConditionEvaluator.evaluateLikeCondition` (and callers' per-row `new JsonParserConfig.Builder().build()`)
**Lines:** `ConditionEvaluator.java:210–221`, `131–164`; `UpdateQuery.java:531–539`; `DeleteQuery.java:386–394`

**Pattern:**
```java
private boolean evaluateLikeCondition(Object rowValue, Object conditionValue, QueryParser.Condition condition) {
    if (!(rowValue instanceof String rowStr) || !(conditionValue instanceof String condStr)) { ... }
    String regex = QueryParser.convertLikePatternToRegex(condStr);
    boolean matches = rowStr.matches(regex);        // compiles a fresh Pattern per row
    return condition.operator == QueryParser.Operator.LIKE ? matches : !matches;
}
```
**Complexity:** O(R × P) regex-compilation + match work where R = scanned rows and P = LIKE pattern length; each row rebuilds the regex string and `String.matches` compiles a new `Pattern`. `ConditionEvaluator` is used by UPDATE/DELETE full scans and fallback condition evaluation; `SelectQuery.likeComparison` already caches patterns per query, but the DML evaluator does not.
**Root cause:** The LIKE→regex conversion/caching added in `SelectQuery` was not shared with `ConditionEvaluator`; each row in UPDATE/DELETE calls `convertLikePatternToRegex` + `String.matches`.
**Required changes:**
1. Compile the regex once per condition/query: add a per-query/per-condition `Pattern` cache (e.g. `IdentityHashMap<Condition, Pattern>` or a field on `Condition`/evaluation context), invalidated if the condition's value/pattern changes. Or share a prepared-condition object per statement in UpdateQuery/DeleteQuery.
2. Replace `rowStr.matches(regex)` with `pattern.matcher(rowStr).matches()`; keep LIKE semantics for `%`, `_`, escapes, case sensitivity, null/non-string error behavior (`IllegalArgumentException`).
3. Also hoist `new JsonParserConfig.Builder().build()` and collation maps out of per-row evaluation in `UpdateQuery`/`DeleteQuery`/`ViewConditionEvaluator` (single instance per statement/static immutable default) and pass them through.
4. Ensure plan cache reuse of `Condition` objects does not retain stale compiled patterns if `condition.value` can be substituted (e.g. correlated subqueries); include pattern string in cache key.
**Acceptance criteria:**
- Existing LIKE/UPDATE/DELETE/check/view tests pass; `%`/`_`/escape/case/NOT LIKE/null errors unchanged.
- New `LikeEvaluationCompilesOnceTest`: 10k-row UPDATE/DELETE `WHERE col LIKE 'prefix%middle_%'` compiles the pattern exactly once per condition (instrumented counter/factory) and performs O(R) matcher calls; ratio/operation proof.
**Test additions:**
- `LikeEvaluationCompilesOnceTest` (`@Tag("query")` / `@Tag("query-full")`).

---

### COND-2 — Cache dotted JSON path resolution in `ConditionEvaluator`

**Severity:** High
**Subsystem:** DML / Conditions
**Files:** `diesel/ConditionEvaluator.java`, `diesel/UpdateQuery.java`, `diesel/DeleteQuery.java`, `diesel/SelectQuery.java`
**Method:** `ConditionEvaluator.resolveRowValue`, `evaluateCondition3vl`; callers passing `JsonParserConfig`
**Lines:** `ConditionEvaluator.java:131–164`; `SelectQuery.java:6193–6255` (already has per-query `pathResolutionCache`, use as reference); `UpdateQuery.java:531–539`; `DeleteQuery.java:386–394`

**Pattern:**
```java
Object rowValue = resolveRowValue(row, condition.column, config);
...
if (columnKey.contains(".")) {
    List<String> columns = new ArrayList<>(row.keySet());
    TreeMap<String, Integer> indexByName = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    for (int i = 0; i < columns.size(); i++) indexByName.put(columns.get(i), i);
    JsonPathResolver.SchemaIndex schemaIndex = new JsonPathResolver.SchemaIndex(columns, indexByName);
    JsonPathResolver.ResolvedPath resolved = schemaIndex.resolve(columnKey);
    ...
}
```
**Complexity:** For R rows, C columns and Q dotted conditions: O(R × Q × C log C) allocations/work (new `ArrayList`, `TreeMap`, `SchemaIndex` per row per condition) instead of O(C log C + R × Q) once per query schema. With wide tables and JSON-path predicates this is quadratic when C grows with R. Additionally `JsonPathResolver.extract` reparses the JSON text per condition per row; cache parsed JSON per row/condition when multiple JSON predicates hit the same column.
**Root cause:** `SelectQuery` has `pathResolutionCache` built once per query, but `ConditionEvaluator` (used by UPDATE/DELETE and non-CBO paths) rebuilds the whole schema index from `row.keySet()` on every row. `new JsonParserConfig.Builder().build()` is also recreated per row by callers.
**Required changes:**
1. Resolve each dotted condition column once per statement/query: build a `JsonPathResolver.SchemaIndex` from the table's column list/schema (not per-row `row.keySet()`), cache `Map<String, ResolvedPath>` for the statement keyed by normalized condition column; fall back to the existing per-row resolution only for unknown/dynamic row shapes (e.g. joins with varying keys), and even then cache by column-key-set signature.
2. Pass the cached resolution into `resolveRowValue`; keep case-insensitive column matching and `JsonPathResolver.extract` semantics (object/array/scalar, nested JSON text). Use `JsonParserConfig` immutable instance created once (static default or per statement) and pass to `extract`.
3. Avoid rebuilding `List`/`TreeMap` per condition; if multiple conditions share a JSON column, parse the JSON text once per row and reuse the parsed `JsonbValue`/document for all paths on that row (or document if not feasible; at minimum avoid repeated schema construction).
4. Keep the existing `SelectQuery.pathResolutionCache` behavior (verify it uses table columns rather than per-row keys where possible); ensure `Condition` path resolution handles case-insensitive schema names and table-qualified prefixes.
**Acceptance criteria:**
- Existing JSON-path SELECT/UPDATE/DELETE/check tests pass; nested JSON path behavior (missing fields, arrays, scalars, case-insensitive columns) unchanged.
- New `DottedJsonConditionResolvesPathOnceTest`: 10k rows × 5 dotted JSON conditions over 100-column table triggers schema-index construction once per query/statement (instrumented `SchemaIndex`/resolution counter), not per row; ratio-bound proves independence from C×R allocations.
**Test additions:**
- `DottedJsonConditionResolvesPathOnceTest` (`@Tag("query")` / `@Tag("storage-jsonl")` as relevant).

---

### IN-1 — Evaluate IN lists with a typed hash set once per condition

**Severity:** High
**Subsystem:** DML / Conditions
**Files:** `diesel/SelectQuery.java`, `diesel/ConditionEvaluator.java`, `diesel/QueryParser.java`
**Methods:** `SelectQuery.evaluateInCondition`, `SelectQuery.resolveInValues`, `ConditionEvaluator.evaluateInCondition`, `QueryParser.Condition`
**Lines:** `SelectQuery.java:5767–5793`; `ConditionEvaluator.java:182–197`; `QueryParser.java:492–520` (`inValueSet`)

**Pattern:**
```java
// SelectQuery.evaluateInCondition
inResult = condition.inValueSet != null && condition.inValueSet.contains(value)
        || inValues.stream().anyMatch(v -> valuesEqual(v, value)); // streams whole list on every miss

// ConditionEvaluator.evaluateInCondition
for (Object value : condition.inValues) {
    Object convertedValue = convertConditionValue(value, condition.column, rowValue.getClass());
    if (valuesEqual(rowValue, convertedValue, caseInsensitive)) { inResult = true; break; }
}
```
**Complexity:** O(R × M) where R = rows scanned and M = number of IN-list literals (plus BigDecimal/type conversions per row per value). N rows × M values = quadratic when M scales with data; `SelectQuery` always allocates a stream and linearly re-checks on `inValueSet` miss; UPDATE/DELETE `ConditionEvaluator` does no set lookup at all.
**Root cause:** `QueryParser.Condition` builds a raw `HashSet<>(inValues)` at parse time, but row types differ from raw literals (e.g. `Integer` vs `Long`/`BigDecimal`, case-insensitive collation), so the fast path misses and falls back to a linear scan; DML evaluator never uses `inValueSet` and converts every literal per row. `IN (subquery)` also returns `List` and re-streams it per row.
**Required changes:**
1. Build a type-normalized lookup once per condition/query: obtain target column type (from `columnTypes`/condition/table), convert literal values once using the same conversion rules as `convertConditionValue`, and store both exact `Set<Object>` and (when column is CASE_INSENSITIVE) lowercased/equalsIgnoreCase set. Handle numbers via canonical normalized form (BigDecimal or numeric equals predicate) consistent with `valuesEqual`/`sameValue`; nulls and `NOT IN` three-valued logic must match SQL.
2. In `SelectQuery.evaluateInCondition`, if a normalized set exists use `contains` only (no fallback stream); only use the linear fallback for genuinely dynamic/untyped cases. For `NOT IN`, apply negation to the found boolean exactly as now.
3. In `ConditionEvaluator`, accept/receive the normalized set from `Condition`/caller and use O(1) lookup; if not precomputed, lazily cache per `(condition, targetType, caseInsensitive)` in a per-query context instead of per row. Avoid per-row `convertConditionValue` loops.
4. For `IN (SELECT ...)`: cache a `Set` alongside the cached list in `inSubQueryCache`/unnested grouped map; apply the same typed lookup; preserve `resolveInValues` subquery cache keys/behavior.
5. Keep parser/API compatibility for existing `Condition.inValueSet` consumers; add helper fields or methods rather than breaking serialization if Condition is serialized.
**Acceptance criteria:**
- Existing IN / NOT IN tests pass for Integer/Long/BigDecimal/Double/String/Date/Boolean/NULL, case-insensitive collations, `IN (NULL)`, `NOT IN`, subqueries, grouped conditions.
- New `InListEvaluationIsONTest`: 100k rows with 5,000 literal IN values performs one conversion/set build per condition and O(R) O(1) `contains` checks (no `stream().anyMatch`/per-row conversion); ratio-bound independent of M. Add test where `inValueSet` misses (numeric/type difference) to catch the current `||` fallback.
**Test additions:**
- `InListEvaluationIsONTest` (`@Tag("query")` / `@Tag("query-full")`).

---

### VIEW-1 — Stop copying each row into a TreeMap per View/RLS check

**Severity:** Medium
**Subsystem:** Security / Views
**Files:** `diesel/ViewConditionEvaluator.java`, `diesel/security/rls/RlsRowValidator.java`, `diesel/view/CheckOptionValidator.java`
**Method:** `ViewConditionEvaluator.satisfies`, `RlsRowValidator.validate`, `CheckOptionValidator.validate`
**Lines:** `ViewConditionEvaluator.java:17–35`; `RlsRowValidator.java:37–68`; `CheckOptionValidator.java:27–35`

**Pattern:**
```java
String key = table.getName() + '\0' + viewName + '\0' + where;
List<QueryParser.Condition> conditions = PARSED.computeIfAbsent(key, ...);
Map<String, Object> cased = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
if (row != null) {
    for (Map.Entry<String, Object> entry : row.entrySet()) {
        if (entry.getKey() != null) cased.put(entry.getKey(), entry.getValue());
    }
}
ThreeValuedLogic result = EVALUATOR.evaluateConditions3vl(cased, conditions,
        table.getColumnTypes(), table.getColumnCollations(), new JsonParserConfig.Builder().build());
```
**Complexity:** O(R × P × C log C) per result/insert/update where R = rows, P = number of matching RLS policies / view check expressions, C = row columns: each row-policy check copies the full row into a new `TreeMap` and builds a new `JsonParserConfig`; RLS validators call this per policy per row for INSERT/UPDATE and CHECK OPTION per row.
**Root cause:** `ViewConditionEvaluator` wanted case-insensitive column lookup and reused `ConditionEvaluator`, but implemented that by copying the row into a case-insensitive `TreeMap` on every call, and built a fresh `JsonParserConfig` each time. Conditions are already parsed/cached (`PARSED`).
**Required changes:**
1. Evaluate parsed conditions directly against the original row using a case-insensitive key lookup helper (try `row.get(column)`, then scan fallback / prebuilt column-name map for that table), without allocating/copying a TreeMap per row. If `ConditionEvaluator` needs a case-insensitive map, add an optional precomputed column-name→row-key map per table/schema or use a lightweight `AbstractMap` view over the row.
2. Use a shared immutable `JsonParserConfig` default (e.g. a static final) instead of `new Builder().build()` per call, and resolve collations once per table.
3. Precompute per armed RLS `Check` a prepared evaluator list (conditions + context) rather than re-parsing/stripping qualifiers per row; persist the cache keyed by table+view/policy+expression (PARSED already does parsing; store prepared `PreparedConditionSet`).
4. Preserve `satisfies` semantics for views, RLS, CHECK OPTION: null rows, qualified column names (`viewName.`/`tableName.` stripping), current user context, grouped conditions, `IN`/`LIKE` behavior.
**Acceptance criteria:**
- Existing RLS/view/CHECK OPTION tests pass.
- New `ViewConditionEvaluatorIsORowTest`: with a 200-column wide row and 5 policies, 10k evaluations allocate no per-call TreeMap/JsonParserConfig (counter/instrumentation or assertion via helper) and scale O(R × P × conditions) without C log C per call; equivalence check against old copy-based evaluation on representative conditions.
**Test additions:**
- `ViewConditionEvaluatorIsORowTest` (`@Tag("security")` / `@Tag("query")`).

---

### WIN-1 — Fix quadratic window RANGE frames, peer scans and MIN/MAX frame evaluation

**Severity:** High
**Subsystem:** Query / Window Functions
**Files:** `diesel/window/WindowFrameEvaluator.java`, `diesel/window/AggregateOverFunction.java`, `diesel/window/WindowFunctionEvaluator.java`
**Methods:** `WindowFrameEvaluator.lowerIndex`, `upperIndex`, `firstPeer`, `lastPeer`, `AggregateOverFunction.sample`, `extremum`
**Lines:** `WindowFrameEvaluator.java:122–158`; `AggregateOverFunction.java:82–105`

**Pattern:**
```java
private int lowerIndex(int rowIndex, List<Map<String, Object>> ordered, BigDecimal threshold) {
    for (int i = 0; i < ordered.size(); i++) {                 // O(P) per row
        int comparison = numericValue(ordered.get(i)).compareTo(threshold);
        if (ascendingOrder() ? comparison >= 0 : comparison <= 0) return i;
    }
    return ordered.size();
}
private int firstPeer(int rowIndex, List<Map<String, Object>> ordered) {
    Map<String, Object> current = ordered.get(rowIndex);
    int first = rowIndex;
    while (first > 0 && orderComparator.compare(ordered.get(first - 1), current) == 0) first--;
    return first;
}
...
private Object extremum(List<Map<String, Object>> ordered, int start, int end) {
    for (int i = start; i < end; i++) { ... }                 // scans frame per row
}
```
**Complexity:** Per partition P: RANGE `PRECEDING`/`FOLLOWING` bounds = O(P²) (scans entire partition per row); `CURRENT ROW` peer groups = O(P²) when all rows tie (firstPeer/lastPeer walk to ends per row); MIN/MAX window aggregate = O(P × frameLength) = O(P²) for default/moving frames; `sample()` used by AVG/SUM coercion also scans frame per row. SUM/AVG/COUNT already use prefix arrays O(P).
**Root cause:** Frame bounds and peer groups are recomputed linearly per row; only numeric prefix sums were optimized, leaving MIN/MAX/sample and RANGE/peer boundary discovery quadratic.
**Required changes:**
1. Precompute ordered-key values once per sorted partition and resolve `RANGE` bounds by binary search over the sorted order column (respecting asc/desc and numeric `BigDecimal` conversion), or use monotonic two-pointer bounds when the frame endpoint is monotonic (still O(P)). Handle `UNBOUNDED PRECEDING/FOLLOWING`, zero offset, gaps, and tie boundaries identically.
2. Precompute peer-group boundaries in one pass: arrays `peerStart[i]`, `peerEndExclusive[i]`; `rangeStart/End` for `CURRENT ROW` uses O(1) lookup instead of `firstPeer`/`lastPeer`.
3. Precompute MIN/MAX frame results in O(P): prefix/suffix arrays for default `UNBOUNDED PRECEDING..CURRENT ROW`; monotonic deque for sliding ROWS/RANGE windows with monotonic ends; segment tree/sparse table for arbitrary non-monotonic frames. Handle nulls (skip), strings/dates comparison with existing `compareWindowValues` semantics, and `COUNT`/`SUM`/`AVG` prefixes unchanged.
4. Precompute `sample()`/coercion metadata per prefix (e.g. first numeric type) instead of scanning frame per row; preserve BigDecimal integral coercion behavior.
5. Ensure `WindowSpec.sortSignature()` shared partition sorting remains; avoid extra sort per spec.
**Acceptance criteria:**
- Existing window tests pass; results match a reference naive window implementation on randomized frames (ROWS/RANGE, asc/desc, ties, nulls, empty partitions, offsets) for SUM/AVG/COUNT/MIN/MAX.
- New `WindowRangeFrameIsOPLogPTest`: P=10k partition with RANGE PRECEDING/FOLLOWING and duplicate keys: comparison/step counter O(P log P) or O(P), not O(P²); `firstPeer`/`lastPeer` no longer called per row.
- New `WindowMinMaxFrameIsOLinearTest`: MIN/MAX OVER default prefix frame and sliding ROWS frame P=20k performs O(P) element comparisons (operation counter or calibrated ratio), identical results.
**Test additions:**
- `WindowRangeFrameIsOPLogPTest`, `WindowMinMaxFrameIsOLinearTest` (`@Tag("query")`).

---

### FK-1 — Make foreign-key parent UPDATE validation O(C+U), not O(C×U)

**Severity:** High
**Subsystem:** Constraints
**Files:** `diesel/constraint/ConstraintValidator.java`
**Method:** `checkParentUpdate` (lines 143–204); also `checkParentDelete` (85–135)
**Lines:** 143–204, 85–135

**Pattern:**
```java
Map<Integer, Object> oldKeys = new HashMap<>();
for (int index : updatedRowIndexes) { oldKeys.put(index, valueOf(parentRow, fk.getParentColumn())); }
...
for (int i = 0; i < childRows.size(); i++) {            // C child rows
    Object childValue = valueOf(childRows.get(i), fk.getChildColumn());
    if (childValue == null) continue;
    for (Object oldKey : oldKeys.values()) {             // U old parent keys
        if (oldKey != null && sameValue(oldKey, childValue) && !sameValue(childValue, newKey)) {
            matchingValues.add(childValue); break;
        }
    }
}
```
**Complexity:** O(C × U) per parent-key UPDATE (C = child rows, U = updated parent rows); `sameValue` allocates `BigDecimal` for every numeric comparison, so N updates on a parent key with comparable child rows approaches O(N²). `checkParentDelete` scans all child rows and calls `parent.findRowsByValue` per row; parent has a unique index by FK validation, so this is O(C log P) plus repeated conversions, but can be rewritten as O(C + U) using the deleted parent key set.
**Root cause:** The inner loop linearly tests each child value against every old parent key instead of building a hash lookup of old keys once (with canonical numeric equivalence). `checkParentDelete` similarly asks the index per child row rather than intersecting two sets.
**Required changes:**
1. Build a canonical-key `Map<Object, ...>` / `Set` from `oldKeys.values()` once (null skipped). Use a canonicalizer equivalent to `sameValue`: numbers → `BigDecimal.stripTrailingZeros()` or compare canonical form (handle integral/decimal equality, `BigDecimal` scale, NaN/infinite as existing), strings/objects via equals. Preserve exact equality semantics of `sameValue` and skip when `childValue` equals `newKey`.
2. Iterate child rows once (C), lookup canonical child key in O(1), collect matching values in a deterministic order consistent with existing `HubSet`/LinkedHashSet behavior.
3. `checkParentDelete`: build a set of deleted parent-column values for `deletedRowIndexes` (visibility-aware), then scan child rows once and test membership; preserve self-referencing FK/deleted-set behavior and CASCADE/SET NULL decision. Fall back to existing `findRowsByValue` only if a value cannot be canonicalized cheaply.
4. Add/keep a cached equality canonicalizer helper (shared with `sameValue`) to avoid repeated `new BigDecimal` parsing.
**Acceptance criteria:**
- Existing FK/constraint/cascade tests pass (ON DELETE/UPDATE CASCADE, SET NULL, RESTRICT/NO ACTION, self-reference, composite/multiple FKs, null child keys, validated/unvalidated constraints, cross-type numeric equality).
- New `ForeignKeyParentUpdateIsOCTest`: 20k child rows, 10k updated parent rows, numeric key equality; work counter/comparison count is O(C+U) (not C×U), result/cascades identical to old reference; ratio test with C=U=10k vs 2k.
- Add `ForeignKeyParentDeleteUsesSetTest` for deleted-key set behavior incl. numeric equivalence and self-FK.
**Test additions:**
- `ForeignKeyParentUpdateIsOCTest`, `ForeignKeyParentDeleteUsesSetTest` (`@Tag("query")` / `@Tag("query-full")`).

---

### PREP-1 — Build prepared SQL in one linear pass instead of `replaceFirst` per parameter

**Severity:** Medium
**Subsystem:** Query / Prepared Statements
**Files:** `diesel/PreparedStatement.java`
**Methods:** `buildSql`, `buildSqlWith`, `countPlaceholders`, `execute`
**Lines:** 123–146, 163–171, 204–220

**Pattern:**
```java
private String buildSqlWith(List<Object> params) {
    String result = sqlTemplate;
    int paramIndex = 0;
    for (Object param : params) {
        if (paramIndex >= countPlaceholders()) break;        // O(L) each parameter
        result = result.replaceFirst("\\?", literal(param)); // regex compile + full scan/copy
        paramIndex++;
    }
    return result;
}
...
public Object execute(Database database, UUID transactionId) {
    Query<?> parsed = getParsedQuery(database);               // buildSql() #1
    return database.executeParsedPrepared(parsed, buildSql(), transactionId); // buildSql() #2
}
```
**Complexity:** O(P × L) per bind (P parameters, L template length): `countPlaceholders()` rescans the whole template per parameter and `String.replaceFirst` compiles/replaces/copies the entire string each time; `execute` builds the SQL twice. Grows quadratically with placeholder count and is paid on every execution.
**Root cause:** Template placeholders are not tokenized; substitution uses regex replacement in a loop and the placeholder count is recomputed per parameter.
**Required changes:**
1. Parse `sqlTemplate` once in the constructor (or lazily cached) into `String[] parts` split at unquoted `?` placeholders (respect single-quoted strings, `''` escapes, comments/identifiers if supported by SQL lexer; match existing placeholder semantics of `countPlaceholders` or intentionally improve). Store `placeholderCount`.
2. Implement `buildSqlWith` with one `StringBuilder` pass: append `parts[0]`, literal(param0), `parts[1]`, ... O(L + total literal size). Decide and preserve behavior for too few/too many parameters (current loop ignores extras beyond placeholder count; validate and keep tests/behavior consistent).
3. In `execute`, compute concrete SQL once, parse/cache it, and pass the same string to `executeParsedPrepared`; avoid double `buildSql()` and duplicate cache work.
4. Keep literal formatting identical (strings escaped `'`, null `NULL`, boolean TRUE/FALSE, char quoting) and cache thread-safety unchanged.
**Acceptance criteria:**
- Existing prepared statement tests pass (all parameter types, quotes/escaped quotes, cache hits, transactions, errors).
- New `PreparedSqlBuildIsOLinearTest`: template with 500+ placeholders; assert `charAt`/work count or best-of ratio is O(L+P) (not O(P×L)); `countPlaceholders` called zero times per build; `buildSql()` called once per `execute` (counter/spy).
**Test additions:**
- `PreparedSqlBuildIsOLinearTest` (`@Tag("query")`).

---

### MARKER-1 — Parse SQL markers once per query, not once per row

**Severity:** Medium
**Subsystem:** Query / Expressions
**Files:** `diesel/SelectQuery.java`, `diesel/expression/sql/SqlExpression.java`, `diesel/expression/sql/SqlEvalContext.java`
**Method:** `SelectQuery.attachSqlMarkers`
**Lines:** `SelectQuery.java:4498–4515`; callers per-row at 2254, 2268 and streaming paths

**Pattern:**
```java
private void attachSqlMarkers(Map<String, Object> row, boolean afterAggregation, Database database) {
    if (sqlMarkers.isEmpty() || row == null) return;
    SqlEvalContext ctx = new SqlEvalContext(database, transactionId, tableAliases);
    for (SqlMarker sqlMarker : sqlMarkers) {
        if (sqlMarker.afterAggregation() != afterAggregation || row.containsKey(sqlMarker.key())) continue;
        Object value = SqlExpression.parse(sqlMarker.expressionText()).evaluate(row, ctx);
        ...
    }
}
```
**Complexity:** O(R × K × E) parse work where R = result rows, K = SQL markers, E = expression length: every row re-parses each marker's expression (`SqlExpression.parse`), allocates a new `SqlEvalContext` per row; parsing is repeated even though marker expressions are constant per query. Equivalent to O(R × E) and wastes allocations on every SELECT.
**Root cause:** Marker ASTs are not compiled during query setup (`sqlMarkers` stores source text) and evaluated ad hoc in the per-row attachment hook.
**Required changes:**
1. Compile each `SqlMarker` expression once during query execution setup (constructor/`prepare`/before row loop) into a `PreparedMarker(marker, SqlExpression)` list (separate before/after aggregation lists to keep current `afterAggregation` filtering O(1)).
2. Reuse the compiled expression for every row; create `SqlEvalContext` once per query execution if it is immutable/stateless (otherwise per-row minimal object without re-parsing). Keep the existing "do not overwrite existing key" guard and debug-log-on-error behavior (preserve error swallowing log level).
3. Ensure markers used in WHERE/ORDER BY/projection and after aggregation evaluate in the same order and context (transactionId, tableAliases, Database current context).
4. If `SqlExpression.parse` result is thread-safe/immutable, share across executions with a bounded parse cache keyed by expression text; otherwise parse per execution once.
**Acceptance criteria:**
- Existing SQL-marker / SQL function / expression SELECT tests pass; results identical for markers before/after aggregation, aliases, joins, errors.
- New `SqlMarkerParsedOnceTest`: 10k rows with 3 markers calls `SqlExpression.parse` at most once per marker per query (instrument/spy helper) instead of R times; work ratio independent of R.
**Test additions:**
- `SqlMarkerParsedOnceTest` (`@Tag("query")`).

---

### SUBQ-1 — Cache correlated/lateral subquery substitution patterns and results

**Severity:** Medium
**Subsystem:** Query / Subqueries
**Files:** `diesel/SelectQuery.java`, `diesel/join/LateralJoinExecutor.java`, `diesel/join/OuterApplyExecutor.java`, `diesel/join/CrossApplyExecutor.java`
**Methods:** `substituteOuterReferences`, `substituteLateralReferences`, `resolveSubqueryRows`, `resolveInValues`, `evaluateScalarCondition`
**Lines:** `SelectQuery.java:6441–6492` (substitution), `2125–2143` (resolveSubqueryRows), callers 5820, 5881, 2313; join executors `LateralJoinExecutor.java:16–39`, `OuterApplyExecutor.java:20–69`

**Pattern:**
```java
private String substituteOuterReferences(String query, Map<String, Object> outerRow) {
    Matcher matcher = Pattern.compile("(?i)\\b([A-Za-z_]\\w*)\\.([A-Za-z_]\\w*)\\b").matcher(query);
    while (matcher.find()) {
        ...
        for (Map.Entry<String, Object> entry : outerRow.entrySet()) { // scan row per match
            if (entry.getKey().endsWith("." + column)) { ... }
        }
    }
}
private String substituteLateralReferences(String query, Map<String, Object> outerRow) {
    Matcher matcher = Pattern.compile(...).matcher(query);      // compiled per outer row
    Map<String, Object> byLowerCaseKey = new HashMap<>();
    for (Map.Entry<String, Object> entry : outerRow.entrySet()) byLowerCaseKey.put(entry.getKey().toLowerCase(...), ...);
    ...
}
```
`resolveSubqueryRows` calls `database.executeQuery(resolvedSql)` for every outer row with no memoization; correlated scalar/IN paths have caches, lateral/CROSS/OUTER APPLY do not.
**Complexity:** Per outer row: regex compilation O(query length), matcher scan per outer row × outer columns (entrySet scan per reference), lowercasing whole row map per row; repeated outer values re-execute the same subquery O(inner rows). O(R × (E + C)) substitution overhead plus O(R × inner_scan) for duplicate outer keys (memoizable to O(distinct keys × inner_scan)).
**Root cause:** Substitution helper compiles `Pattern` on every call and scans the entire outer row map per match; lateral join path lacks a result cache despite the scalar/`IN` caches precedent.
**Required changes:**
1. Make the identifier regex a `private static final Pattern` compiled once; use `matcher.appendReplacement` with precomputed alias/table lookup map.
2. Precompute per query or per outer row a direct lookup: outer row keys are known (`tableAlias + "." + column`); use `outerRow.get(table + "." + column)` O(1), then fall back to a lowercase-key map built once per row only if needed. Avoid `endsWith` scan per match.
3. Add a bounded cache for `resolveSubqueryRows` (and CROSS/OUTER LATERAL join executors) keyed by resolved SQL string, scoped per query execution, to skip duplicate subquery execution when multiple outer rows have identical substituted SQL; preserve ordering and row copies (defensive copy if result rows mutated).
4. Keep scalar subquery cache and `inSubQueryCache` semantics; ensure cache invalidation per query execution as existing caches are cleared in `prepare`.
**Acceptance criteria:**
- Existing subquery/lateral/apply/correlated tests pass; correlated scalar/IN/lateral results identical (including aggregates returning null, multiple outer refs, aliases).
- New `CorrelatedSubquerySubstitutionIsOLinearTest`: 10k outer rows with repeated correlation keys and aliases: `Pattern.compile` count is 0 per row (static), outer-row scan isn't O(matches × C), and lateral subquery executes once per distinct substituted SQL when cached; ratio/operation proof.
**Test additions:**
- `CorrelatedSubquerySubstitutionIsOLinearTest` (`@Tag("query")` / `@Tag("query-full")`).

---

### PARSE-1 — Remove the uppercase copy per JOIN token in `Database.extractJoinTables`

**Severity:** Medium
**Subsystem:** Query / Authorization table extraction
**Files:** `diesel/Database.java`
**Method:** `private void extractJoinTables(String remaining, Set<String> tables)`; caller `extractSelectTables` / `extractTablesFromQuery`
**Lines:** `Database.java:7435–7471`

**Pattern:**
```java
int pos = 0;
while ((pos = remaining.toUpperCase(Locale.ROOT).indexOf(" JOIN", pos)) != -1) {
    ...
    pos = tableEnd;
}
```
**Complexity:** O(J × L) per query where J = number of JOIN occurrences and L = remaining SQL length: every iteration allocates and scans a fresh uppercase copy of the whole SQL (from index 0) to find the next " JOIN".
**Root cause:** Case-insensitive search is implemented by uppercasing `remaining` inside the loop instead of once before it (or by using `regionMatches(true, ...)`).
**Required changes:**
1. Uppercase the SQL once: `String upper = remaining.toUpperCase(Locale.ROOT);` and use `upper.indexOf(" JOIN", pos)` in the loop; all existing substring/table-name extraction continues from `remaining` with the original casing.
2. Alternatively scan code-point positions with `String.regionMatches(true, pos, " JOIN", 0, 5)` / a small scanner respecting quotes so `JOIN` inside string literals/identifiers isn't treated as a clause; retain current behavior or improve parsing consistently with `extractSelectTables`.
3. Apply the same single-uppercase approach to other repeated `toUpperCase().indexOf` loops in table extraction if present.
**Acceptance criteria:**
- Existing authorization/table extraction tests pass; queries with subqueries, quoted identifiers, aliases, multiple joins (`INNER/LEFT/RIGHT/FULL/CROSS/LATERAL/APPLY`), and literals containing " join " extract the same table set.
- New `ExtractJoinTablesIsOLinearTest`: create a query with 500 JOINs and instrument/measure the public extraction path (package-private helper) so character work scales O(L) (not O(J × L)); compare table sets to expected.
**Test additions:**
- `ExtractJoinTablesIsOLinearTest` (`@Tag("query")`, `@Tag("security")` if auth path tested).

---

### PARSE-2 — Hoist per-parse regex and converter-map rebuilds

**Severity:** Low
**Subsystem:** Query / Parser
**Files:** `diesel/SubqueryParser.java`, `diesel/SubqueryResolver.java`, `diesel/QueryParser.java`
**Methods:** `SubqueryParser.tokenizeConditions`, `SubqueryParser.buildTokenizationPatterns`, `findBestTokenMatch`; `SubqueryResolver.isAggregatePattern`, `isColumnPattern`, `parseNumericOrBoolean`; `QueryParser` outer-parenthesis stripping
**Lines:** `SubqueryParser.java:1156–1244`; `SubqueryResolver.java:161–169, 190–212`; `QueryParser.java:2007–2013`

**Pattern:**
```java
// SubqueryParser (per condition parse)
Pattern[] patterns = buildTokenizationPatterns(); // compiles ~12 Pattern objects every call
...
// SubqueryResolver (per select item / literal)
Pattern.compile("(?i)^(COUNT|SUM|...)\\s*\\(").matcher(...); // compile per item
Map<Class<?>, Object> map = new HashMap<>(); // 9 literal converter entries built per literal
...
// QueryParser outer paren strip
while (trimmed.startsWith("(") && trimmed.endsWith(")")) {
    trimmed = toUpperCasePreservingQuotedIdentifiers(trimmed.substring(1, ...).trim()); // re-uppercases substring per nesting level
}
```
**Complexity:** Per parsed query/derived table: O(L × P) pattern compilation/scans and O(nesting × L) uppercase copying even though patterns/converters are constant; not row-scaled, but repeated for every prepared execution/derived-table/subquery parse. Listed as Low because input lengths are bounded by query size; still avoidable per-query overhead.
**Root cause:** Constant `Pattern`s and converter tables are constructed inside parsing methods instead of `private static final` fields; parenthesis stripping repeatedly copies/uppercases substrings.
**Required changes:**
1. Hoist all `Pattern` constructions in `SubqueryParser`/`SubqueryResolver` (and QueryParser helpers) to `private static final Pattern` fields, index by token kind in an immutable array/map built once.
2. Hoist `parseNumericOrBoolean` converter dispatch to a `static final` map or a switch on target types; avoid per-literal map allocation.
3. Rewrite outer-parenthesis stripping as a single left-to-right scan tracking quote/depth/paren balance, returning the stripped substring without repeated `substring`/uppercasing; preserve exact whitespace/case rules.
4. Preserve parsing semantics, error messages and accepted SQL forms.
**Acceptance criteria:**
- Existing parser/subquery/prepared-select tests pass; parsed SQL AST/output identical for nested parens, quoted strings, function calls, numeric/boolean literals.
- New `ParserPatternHoistTest` (or existing parser tests extended): pattern compile/alloc counters show zero `Pattern.compile` calls in hot parse paths after class init for typical subquery condition parsing; outer-paren depth-50 parse scales linearly.
**Test additions:**
- `ParserPatternHoistTest` (`@Tag("query")`).

---

## 5. Storage Engines and Buffer Pool Prompts (9)

---

### Buffer-9 — Remove the ArrayDeque regression in `LruEvictionPolicy`

**Severity:** High
**Subsystem:** Buffer
**Files:** `diesel/storage/page/LruEvictionPolicy.java`, `diesel/storage/page/BufferPool.java`
**Methods:** `LruEvictionPolicy.onPinned`, `onUnpinned`, `pollEvictable`, `clear`; callers `BufferPool.pin/unpin`
**Lines:** `LruEvictionPolicy.java:48–123` (especially 57–64, 82–88, 98–113)

**Pattern:**
```java
private final HashMap<PageId, Node> nodes = new HashMap<>();
private Node head, tail;                       // O(1) doubly linked queue
private final ArrayDeque<PageId> unpinnedQueue = new ArrayDeque<>(); // duplicate queue!

void onPinned(PageId pageId) {
    Node node = nodes.remove(pageId);
    if (node != null) {
        detach(node);
        unpinnedQueue.remove(pageId);          // ArrayDeque.remove(Object) = O(F) scan + shift
    }
}

void onUnpinned(PageId pageId) {
    Node existing = nodes.get(pageId);
    if (existing != null) { moveToTail(existing); return; } // does NOT re-add to unpinnedQueue
    ...
    unpinnedQueue.addLast(pageId);
}

PageId pollEvictable(Predicate<PageId> evictable) {
    while (!unpinnedQueue.isEmpty()) {
        PageId candidate = unpinnedQueue.poll();
        if (nodes.containsKey(candidate) && evictable.test(candidate)) { ... remove ... return candidate; }
        // else: drops stale entry; if predicate false, node remains in nodes without queue entry
    }
    return null;
}
```
**Complexity:** O(F) per `onPinned` (F = eviction policy capacity / number of unpinned frames, default tens of thousands) because `ArrayDeque.remove(Object)` scans from the head and compacts the array by shifting; pin/unpin churn is O(F²). Additionally a candidate rejected by `evictable.test` is dropped from `unpinnedQueue` but left linked in `nodes`; `onUnpinned` on that existing node only `moveToTail` and never re-enqueues it, so it can become permanently invisible to eviction.
**Root cause:** A first-pass `Buffer-5` doubly-linked list was later augmented with a redundant `ArrayDeque` copy for "O(1) eviction", reintroducing O(F) removal on pin and creating a stale-node desync between the two structures. The linked list itself already gives O(1) eviction from `head`.
**Required changes:**
1. Delete `unpinnedQueue` entirely. Use only `nodes` + intrusive `head/tail` doubly-linked list (`appendTail`, `detach`, `moveToTail`) that already tracks unpinned pages only.
2. `onPinned(pageId)`: `Node n = nodes.remove(pageId); if (n != null) detach(n);` — O(1), no queue removal.
3. `pollEvictable(predicate)`: walk from `head` (least recently released) while skipping nodes for which `predicate` is false **without unlinking** them or dropping their `nodes` entry; when a node passes, detach + `nodes.remove` + return. If the list contains only non-evictable nodes, return `null` preserving order for later calls. Keep worst-case O(number of skipped candidates) and O(1) when head qualifies (no duplicate queue).
4. Ensure `clear()` resets `nodes/head/tail`; `onUnpinned` existing node still moves to tail and remains reachable in the single list; document order semantics (release-time recency).
5. Verify `BufferPool` fail-evict restore calls `onUnpinned` and retains eviction eligibility; no other queue API depends on `unpinnedQueue`.
**Acceptance criteria:**
- Existing `BufferPool`/`LruEvictionPolicy`/fail-evict tests pass, including the `EvictionUnderPinnedHeadTest` ratio test and failed-flush restore retry.
- New `EvictionPinUnpinIsO1Test`: count node operations/predicate calls; 50k frames with many pinned/unpinned cycles has O(1) operations per pin/unpin (ratio independent of F), unlike ArrayDeque removal; a candidate skipped by predicate stays in the list and is selected later when it becomes evictable (stale-node regression test).
**Test additions:**
- `EvictionPinUnpinIsO1Test` (`@Tag("storage")`), extend `EvictionUnderPinnedHeadTest` with stale-candidate case.

---

### CSV-8 — Split CSV/TSV lines with one forward scan

**Severity:** High
**Subsystem:** CSV / TSV (shared)
**Files:** `diesel/storage/DelimitedContent.java`, `diesel/storage/DelimitedByteParser.java`
**Methods:** `DelimitedContent.splitLines`; duplicate inline loop in `DelimitedByteParser.parseViaLegacy`
**Lines:** `DelimitedContent.java:68–104`; `DelimitedByteParser.java:432–449`

**Pattern:**
```java
while (start <= len) {
    int nl = text.indexOf('\n', start);
    int cr = text.indexOf('\r', start);
    ...
    if (nl < 0) next = cr; else if (cr < 0) next = nl; else next = Math.min(nl, cr);
    lines.add(text.substring(start, next));
    start = next + 1; // or next+2 for CRLF
}
```
**Complexity:** O(L × N) characters where N = file length and L = line count. For LF-only files every line search for `indexOf('\r', start)` scans to EOF; for CR-only files `indexOf('\n', start)` does the same. A multi-MB normal Linux CSV becomes quadratic in line count. This is on the standard CSV/TSV load path via `DelimitedContent.readAllArrays`/`splitLines` and legacy fallback `parseViaLegacy`.
**Root cause:** Two independent `indexOf` calls from each line start are used to find the next of `\n`/`\r`; the missing terminator type is rescanned to end-of-file for every line.
**Required changes:**
1. Rewrite one shared helper (e.g. `DelimitedContent.splitLines`) to perform a single forward pass over the text or maintain both next-terminator positions incrementally:
   - Keep `nextNl = text.indexOf('\n', start)` and `nextCr = text.indexOf('\r', start)` at most once per terminator type; after consuming a terminator, search only for the *same* type from the new start (or advance a cursor and inspect chars in a tight loop).
   - Handle `\n`, `\r\n`, lone `\r`, mixed terminator files, empty lines, trailing terminator (no phantom line), and unterminated final line exactly like `BufferedReader.readLine`.
2. Replace the duplicated inline splitting loop in `DelimitedByteParser.parseViaLegacy` with a call to the same helper (or delete it by using `DelimitedContent.splitLines`).
3. Do not alter byte decoding or charset error behavior.
**Acceptance criteria:**
- Existing CSV/TSV reader/storage/charset/compression tests pass; line splitting matches `BufferedReader.readLine` on LF-only, CRLF, CR-only, mixed, empty, trailing-terminator, and no-terminator fixtures.
- New `DelimitedSplitLinesIsOLinearTest`: 200k-line LF-only file and CR-only file: work counter / calibrated ratio shows O(N + L) not O(L×N) (old path scans missing terminator to EOF each line; new path touches each char once); `parseViaLegacy` shares the fixed helper.
**Test additions:**
- `DelimitedSplitLinesIsOLinearTest` (`@Tag("storage")`, `@StorageType({"csv","tsv"})`).

---

### CSV-9 — Track CSV quote state incrementally across multiline records

**Severity:** High
**Subsystem:** CSV / TSV / COPY / BULK (shared)
**Files:** `diesel/storage/DelimitedByteParser.java`, `diesel/bulk/CsvBulkReader.java`, `diesel/bulk/CopyDelimitedReader.java`, `diesel/bulk/CopyDelimitedWriter.java`
**Methods:** `DelimitedByteParser.parseDataLines` (quoted branch), `CsvBulkReader.readLogicalRecord`/`quoteToggles`, `CopyDelimitedReader.readLogicalRecord`/`quoteToggles`, `CopyDelimitedWriter.formatValue` (writer escapes via `StringBuilder.insert`)
**Lines:** `DelimitedByteParser.java:513–532`; `CsvBulkReader.java:110–159`; `CopyDelimitedReader.java:129–180`; `CopyDelimitedWriter.java:77–83`

**Pattern:**
```java
StringBuilder record = new StringBuilder(line);
while (quoteToggles(record.toString()) % 2 != 0) {   // copies+scans entire record per line
    String continuation = readPhysicalLine();
    if (continuation == null) break;
    record.append('\n').append(continuation);
}
...
// DelimitedByteParser.parseDataLines
StringBuilder sb = new StringBuilder(lineStr);
boolean inQuotes = CsvRowReader.endsInsideQuotes(sb.toString());
while (inQuotes && hasTerminator) {
    ... sb.append('\n').append(more);
    inQuotes = CsvRowReader.endsInsideQuotes(sb.toString()); // O(accumulated) each line
}
// CopyDelimitedWriter.formatValue
while ((index = indexOfUnescaped(quoted, ...)) >= 0) {
    quoted.insert(index, options.escape()); index += 2; // shift whole tail per escaped quote
}
```
**Complexity:** For an L-line quoted field of per-line length l: O(L² × l) character copies/scans (each continuation reserializes and rescans the growing record from index 0); writer with Q quote characters in a field of length l: O(Q × l) due to `StringBuilder.insert` shifting the tail. Both are quadratic in field size and hit CSV/COPY/BULK loads.
**Root cause:** Quote parity is recomputed from the whole accumulated string per line instead of carrying an incremental quote state over newly appended text; the writer inserts escape characters in place instead of building an escaped output buffer in one pass.
**Required changes:**
1. Introduce an incremental quote-parity scanner (`scanQuoteState(CharSequence/L byte[], start, end, boolean inQuotes, char quote)`) that scans only the newly appended line/segment and returns updated `inQuotes`/parity; call it once per line in all three readers (`CsvBulkReader`, `CopyDelimitedReader`, `DelimitedByteParser.parseDataLines`, and any other `quoteToggles(...toString())` loop).
2. Handle doubled quotes (`""`) inside quoted fields across line boundaries (the scanner must inspect adjacent chars within the same line; a quote at end-of-line followed by quote at start-of-next-line should be handled according to CSV rules as existing code did—verify tests), embedded `\r\n`/`\n`, and unterminated quotes.
3. `CopyDelimitedWriter.formatValue`: one-pass `StringBuilder` that appends characters, emitting the escape/duplicated quote when needed, instead of `insert` at increasing indexes; preserve `QUOTE`/`ESCAPE`/doubling options, nulls, header behavior.
4. Optionally share one helper in `DelimitedRowReader`/`CsvRowReader` for quote scanning to avoid duplication.
**Acceptance criteria:**
- Existing CSV/TSV/COPY/BULK tests pass for embedded newlines, embedded quotes, doubled quotes, empty fields, null token, custom delimiters/quote/escape; round-trip COPY TO → COPY FROM preserved.
- New `MultilineQuotedFieldIsOLinearTest`: a field spanning 10k lines and a field with 10k quote characters: character-scan/copy counter or best-of ratio shows O(total length) (not O(L²)); both CsvBulkReader and CopyDelimitedReader and DelimitedByteParser fast/legacy paths tested.
**Test additions:**
- `MultilineQuotedFieldIsOLinearTest` (`@Tag("storage")`, `@StorageType({"csv","tsv"})`), plus COPY/BULK variants in core tests.

---

### JSONL-12 — Precompute flattened column write paths in `JsonlRowWriter`

**Severity:** Medium
**Subsystem:** JSONL
**Files:** `diesel/storage/JsonlRowWriter.java`
**Methods:** `writeRow(Object[], boolean[])`, `writeRow(Map, boolean)`, `insertNested`, `tokenizePath`
**Lines:** `JsonlRowWriter.java:100–183` (writeRow paths), `265–267` (`insertNested` call), `321–339` (`tokenizePath`)

**Pattern:**
```java
// per row in FLATTEN mode
for (int i = 0; i < columns.size(); i++) {
    ...
    insertNested(nested, columns.get(i), unwrapNested(i, value));
}
...
private static void insertNested(Map<String, Object> root, String column, Object value) {
    insert(root, tokenizePath(column), 0, value);
}
private static List<PathToken> tokenizePath(String column) {
    for (String segment : column.split("\\.")) {       // regex split per column per row
        int open = segment.lastIndexOf('[');
        if (open > 0 && segment.endsWith("]")) {
            if (index.matches("\\d+")) { ... }         // Pattern.compile per segment per row
        }
    }
}
```
**Complexity:** O(R × C × L) plus regex compilation per row where R = saved rows, C = schema columns, L = path segments (`user.items[0].name`); flatten-mode full-file save repeats path parsing for every row although column names are fixed for the writer's lifetime.
**Root cause:** Column paths are tokenized inside `insertNested` on every row instead of once per column schema in the writer constructor.
**Required changes:**
1. In the `JsonlRowWriter` constructor, precompute `List<List<PathToken>> columnPaths` (or `PathToken[][]`) for every column using `tokenizePath` once, replacing `segment.split("\\.")` and `matches("\\d+")` with a linear scanner (no regex, parse integer indices directly).
2. Change `insertNested`/`insert` to accept precomputed tokens (`insert(root, columnPaths[i], 0, value)`), keeping token semantics (dot fields, `name[index]`, nested arrays/maps, invalid index fallback behavior). Keep `PathToken` immutable/record and reuse.
3. Ensure both `writeRow(Object[])` and `writeRow(Map, ...)`/compact array paths use the same precomputed table; `ensureSize` and deterministic schema-order construction unchanged.
4. Preserve output for FLATTEN and non-FLATTEN modes, including absent-field `present[]` flags and nested JSON holding columns.
**Acceptance criteria:**
- Existing JSONL writer/load-mode/round-trip/flatten tests pass (nested paths, array indices, absent fields, nested JSON string capture).
- New `JsonlRowWriterPrecomputesPathsTest`: 100 flattened columns × 10k rows: zero `split`/`Pattern`/`matches` calls per row after construction (instrument/spy or reflection counters), output byte/row-identical to old implementation on a fixture; ratio/work scales linearly with R.
**Test additions:**
- `JsonlRowWriterPrecomputesPathsTest` (`@Tag("storage")`, `@StorageType("jsonl")`).

---

### JSONL-13 — Fix quadratic prefix concatenation and static index rebuild in `JsonPathResolver`

**Severity:** Medium
**Subsystem:** JSONL / JSON paths
**Files:** `diesel/storage/json/JsonPathResolver.java`
**Methods:** `SchemaIndex.resolve`, `JsonPathResolver.resolve(Collection<String>, String)`, `resolveQualified`
**Lines:** `JsonPathResolver.java:62–112` (`SchemaIndex.resolve`), `138–174` (static `resolve`)

**Pattern:**
```java
String[] parts = path.split("\\.");
String fullJoined = parts[0];
Integer idx = indexByName.get(fullJoined);
...
for (int prefix = parts.length; prefix > 1; prefix--) {
    fullJoined = fullJoined + "." + parts[prefix - 1]; // O(L^2) chars + reversed suffix construction
    idx = indexByName.get(fullJoined);
    ...
}
...
public static ResolvedPath resolve(Collection<String> columns, String path) {
    List<String> orderedColumns = new ArrayList<>(columns);           // rebuilt per call
    TreeMap<String, Integer> index = new TreeMap<>(CASE_INSENSITIVE_ORDER);
    for (...) index.putIfAbsent(...);                                 // O(C log C) per path resolve
    ...
}
```
**Complexity:** Per path resolution: O(L²) char copies for L dot segments due to repeated string concatenation (and the loop builds prefixes from the end: for `a.b.c` it tests `a.c`, then `a.c.b` instead of `a.b`, `a.b.c`, which can miss legitimate multi-segment schema column prefixes). The static `resolve(columns, path)` additionally rebuilds a `List` + `TreeMap` of all C columns O(C log C) on every call, while `SchemaIndex.resolve` is meant to reuse a prebuilt index.
**Root cause:** The prefix cache was written backwards (suffix concatenation) and the collection overload bypasses `SchemaIndex`. This is both a quadratic/allocation issue and a correctness issue for columns whose names contain multiple dots.
**Required changes:**
1. Fix prefix construction to scan left-to-right: build `parts[0]`, then append `.parts[1]` ... using a single `StringBuilder` or `path.substring(0, endPos)` (no intermediate concatenation copies); track the longest prefix that matches `indexByName`, then return `(index, orderedColumns[index], remaining segments)`; if none matches return `UNRESOLVED`. Preserve exact-name precedence, case-insensitive map, and `null`/blank path behavior.
2. Make `resolveQualified` use the same logic; ensure table-qualified path fallback (drop first segment) still works.
3. For the static `resolve(Collection, String)`: keep it only as a convenience delegating to a newly built `SchemaIndex` and document that hot callers must reuse `SchemaIndex`; audit callers in `Jsonl*`, `SelectQuery`, `ConditionEvaluator`, projection code and convert repeated per-row calls to a single `SchemaIndex` built per schema/query. Do not change return types.
4. Add regression fixtures for column names with multiple dots and for the old reversed-prefix trap (e.g. columns `a.b`, `a.c`; path `a.b.x` must resolve `a.b` + `[x]`).
**Acceptance criteria:**
- Existing JSON path resolution, JSONL projection/flatten, JSONB extraction tests pass; new multi-dot-prefix cases resolve the longest correct column prefix.
- New `JsonPathResolverIsOLinearPrefixTest`: path with L=100 segments avoids quadratic char copy/work (operation/length ratio or counter); new `StaticResolveReusesSchemaIndexTest` or caller audit proves hot paths do not call static `resolve` per row/condition (instrument/call counter or code test via repeated query with wide schema).
**Test additions:**
- `JsonPathResolverIsOLinearPrefixTest`, `JsonPathResolverPrefixCorrectnessTest` (`@Tag("query")` / `@Tag("storage-jsonl")`).

---

### Avro-20 — Maintain an O(1) deleted count in `AvroRowStorage`

**Severity:** Medium
**Subsystem:** Avro
**Files:** `diesel/storage/avro/AvroRowStorage.java`
**Methods:** `delete`, `checkCompaction`, `compact`, `setRows`, `getRowCount`, `scan`, `saveToFile`
**Lines:** `AvroRowStorage.java:197–216` (`scan`/`getRowCount`), `277–335` (`delete`/`checkCompaction`/`compact`), `455–475` (`saveToFile` tombstone compaction), `489–515` (`setRows`/`loadFromFile` reset)

**Pattern:**
```java
public synchronized void delete(int rowIndex) {
    ...
    deletedRows.set(rowIndex);
    syncIndexDelete(rowIndex);
    ...
    checkCompaction();                            // calls deletedRows.cardinality()
}
private synchronized void checkCompaction() {
    int deletedCount = deletedRows.cardinality(); // O(R/64) on every delete
    ...
}
public synchronized int getRowCount() {
    return rows.size() - deletedRows.cardinality(); // O(R/64) per call
}
public synchronized List<Map<String,Object>> scan() {
    List<...> result = new ArrayList<>(rows.size() - deletedRows.cardinality());
    ...
}
```
`compact()` and `saveToFile()` also call `deletedRows.cardinality()`; `delete` ignores `bulkDepth` for the compaction check.
**Complexity:** `BitSet.cardinality()` is O(R/64) words in Java; performing it on every delete/checkCompaction makes R deletes O(R²/64) (and repeated `getRowCount`/`scan` calls O(R/64) each). In bulk mode (`bulkDepth > 0`) the per-delete check still runs and can trigger O(R log R) compaction mid-batch.
**Root cause:** The tombstone count is derived from the `BitSet` cardinality on demand instead of maintained incrementally (`deletedRows` has only set/get/clear points in the class).
**Required changes:**
1. Add `private int deletedCount;` updated in `delete` (set only if not already deleted—guard duplicate delete), on clear/`setRows`/`compact`/`loadFromFile` reset and in any other `deletedRows` mutation path (`saveToFile` compaction, rollback/restore paths). Keep `deletedRows` as source of truth bitmask; add an assertion in tests that `deletedCount == deletedRows.cardinality()`.
2. Use `deletedCount` in `getRowCount`, `scan` pre-sizing, `checkCompaction`, `compact`, `saveToFile` and any `checkCompaction` callers. Skip `checkCompaction()` while `bulkDepth > 0`; run it once when `endBulkUpdate()` finishes.
3. Return exact old behavior: duplicate `delete` of same row should not increment count; threshold `totalRows >= 100 && deletedCount >= totalRows * 0.25` unchanged; compaction resets count to 0; `getRowCount()` exact.
**Acceptance criteria:**
- Existing Avro storage/compaction/tombstone/query tests pass.
- New `AvroDeletedCountIsO1Test`: 100k rows, alternating deletes and `getRowCount` calls; operation counter or ratio proves `deletedCount` used (no `cardinality()` call per delete) and count matches `cardinality()` after churn, duplicate deletes, load, compact, restore; bulk-mode deletes do not compact per row.
**Test additions:**
- `AvroDeletedCountIsO1Test` (`@Tag("storage")`, `@StorageType("avro")`).

---

### Avro-21 — Honour bulk mode in `AvroRowStorage.insertAt` and defer index shifts

**Severity:** Medium
**Subsystem:** Avro
**Files:** `diesel/storage/avro/AvroRowStorage.java`, `diesel/storage/avro/AvroPrimaryKeyIndex.java`, `diesel/storage/avro/AvroSecondaryIndexManager.java`
**Methods:** `AvroRowStorage.insertAt`, `beginBulkUpdate`/`endBulkUpdate` (inherited/overridden), `AvroPrimaryKeyIndex.shiftPositions`, `AvroSecondaryIndexManager.shiftPositions`
**Lines:** `AvroRowStorage.java:231–259`, bulk methods around inherited `AbstractRowStorage`/`AvroRowStorage` bulk fields, `AvroRowStorage.java:49–51` (`bulkDepth`)

**Pattern:**
```java
if (rowIndex == rows.size()) { ... append path ... }
else {
    rows.add(rowIndex, arr);              // O(R) shift
    syncIndexInsert(arr, rowIndex);       // no-op when bulkDepth > 0
    if (primaryKeyIndex != null && primaryKeyIndex.isEnabled()) {
        primaryKeyIndex.shiftPositions(rowIndex, 1); // NOT guarded by bulkDepth
        primaryKeyIndex.insert(arr, rowIndex);
    }
    secondaryIndexManager.shiftPositions(rowIndex, 1); // NOT guarded by bulkDepth
    secondaryIndexManager.syncOnInsert(row, rowIndex);
}
```
**Complexity:** Per mid-table `insertAt` during a bulk batch: primary `shiftPositions` snapshots/removes/reinserts the affected `positionToKey` subMap O(k log n), secondary manager shifts every index key O(total index entries), `rows.add` O(R): O(R log R) per row, O(R² log R) for R positional inserts. `syncIndex*` hooks skip when `bulkDepth > 0`, but the direct `shiftPositions`/`insert` calls bypass that guard.
**Root cause:** The o2 Avro-12 implementation added tombstones for delete and bulk hooks for `syncIndex*`, but `insertAt` still performs eager positional shifts for PK/secondary indexes and `rows.add` instead of deferring to end-of-bulk rebuild. Bulk mode should rebuild once at `endBulkUpdate`.
**Required changes:**
1. Guard primary/secondary `shiftPositions` and direct `insert` calls in `insertAt` with `if (bulkDepth == 0)`; inside a bulk window record the insertion (or rely on the final `rows` list) and rebuild primary/secondary indexes once in `endBulkUpdate()` using existing `primaryKeyIndex.buildIndex(rows)` and `secondaryIndexManager.rebuildAllIndexesFromArrays(rows)` (or incremental rebuild path). Ensure `beginBulkUpdate`/`endBulkUpdate` are overridden/implemented for AvroRowStorage with `bulkDepth++/--` (if inherited only increments storage base, wire the same counter used by syncIndex hooks).
2. Non-bulk `insertAt` behavior must stay semantically correct with tombstones (deletedRows positions stable); when bulk ends with tombstones present, compaction/validation semantics must be preserved (rebuild indexes for live rows/positions).
3. Avoid duplicate `syncIndexInsert` vs `secondaryIndexManager.syncOnInsert` work; ensure `secondaryIndexManager.shiftPositions` uses the fixed postings from `Avro-22`.
4. Keep `insertAt` API and results (`setRows`/load/index lookups) identical.
**Acceptance criteria:**
- Existing Avro insertAt/tombstone/bulk tests pass; primary/secondary/PK lookup and range search are correct after a bulk batch with mid-table inserts and deletes.
- New `AvroBulkInsertAtDefersShiftsTest`: 5k mid-table `insertAt` calls in a bulk window: counter shows zero `shiftPositions`/index rebuild calls per row and one rebuild at end; non-bulk insertAt still updates indexes; work ratio per batch independent of per-row shifting (compare with old path).
**Test additions:**
- `AvroBulkInsertAtDefersShiftsTest` (`@Tag("storage")`, `@StorageType("avro")`).

---

### Avro-22 — Replace List posting lists in `AvroSecondaryIndex`

**Severity:** High
**Subsystem:** Avro
**Files:** `diesel/storage/avro/AvroSecondaryIndex.java`, `diesel/storage/avro/AvroSecondaryIndexManager.java`
**Methods:** `AvroSecondaryIndex.insert`, `remove`, `shiftPositions`, `search`, `rangeSearch`, `saveToFile`/serialization
**Lines:** `AvroSecondaryIndex.java:69–120` (posting lists and shift), `160–300` (search/range); `AvroSecondaryIndexManager.java:240–290` (sync update/delete)

**Pattern:**
```java
indexMap.compute(key, (k, existing) -> {
    List<Integer> rows = existing != null ? existing : new ArrayList<>();
    int position = Collections.binarySearch(rows, rowIndex);
    if (position < 0) rows.add(-(position + 1), rowIndex); // O(k) array insert/shift
    return rows;
});
...
indexMap.computeIfPresent(key, (k, rows) -> {
    int position = Collections.binarySearch(rows, rowIndex);
    if (position >= 0) rows.remove(position);              // O(k) array shift
    return rows.isEmpty() ? null : rows;
});
public void shiftPositions(int rowIndex, int delta) {
    for (List<Integer> rows : indexMap.values()) { ... }    // scans every key in index
}
```
**Complexity:** With k rows sharing one indexed key (low-cardinality secondary index), `insert`/`remove` are O(log k) search + O(k) array insertion/removal => O(R²) over R updates/deletes on such a key. `shiftPositions` iterates every key and its suffix per mid-table insert => O(total index entries) per insert. This is the same defect already fixed for CSV-6 and JSONL-4 in the first pass, but Avro still uses `List<Integer>`.
**Root cause:** Posting lists use sorted `ArrayList<Integer>`; unlike delimited/JSONL managers they were not converted to `LinkedHashSet`/ordered set. `shiftPositions` is called per row by `AvroRowStorage.insertAt` (also see `Avro-21`) and by bulk/sync paths.
**Required changes:**
1. Store sorted/ordered postings as `NavigableSet<Integer>`/`ConcurrentSkipListSet<Integer>` or `TreeSet<Integer>` per key (inside `ConcurrentSkipListMap<Object, NavigableSet<Integer>>`); `insert` = set.add O(log k), `remove` = set.remove O(log k), `search`/`rangeSearch` iterate/copy sorted set. Serialization: existing sidecar format writes/reads `List<Integer>`; preserve wire compatibility by converting set→list on write and list→set on read (or bump with migration; first-pass precedent keeps JSONL sidecar List).
2. `shiftPositions`: during `bulkDepth > 0` skip entirely (defer to end bulk rebuild per `Avro-21`); for single-row shift, avoid scanning/dense-shifting when possible—either keep an offset/rebuild strategy or iterate index entries once and adjust sets (remove/add affected positions); ensure order/dedup after shift. Document that non-bulk mid-table positional shift remains O(entries) (inherent for dense positional index) but batch paths and delete/update remove operations become O(log k).
3. `AvroSecondaryIndexManager.syncOnUpdate` must remove old key from set and insert new key in O(log k); verify rangeSearch inclusive/exclusive and composite indexes (composite path may use `CompositeKey` in same map).
4. Keep ConcurrentSkipListMap thread-safety and iteration semantics; update any code assuming `List<Integer>` return types (search returns `List<Integer>` / `Collection`).
**Acceptance criteria:**
- Existing Avro secondary index/index-manager/query/range tests pass; index sidecar reload compatibility with old files (if format preserved) verified; duplicate row indexes never occur.
- New `AvroSecondaryIndexRemoveIsOLogKTest`: low-cardinality key with k=50k postings vs k=2, 1k updates/deletes: remove/insert cost ratio independent of k within log factor (operation counter or calibrated ratio), no O(k) array shifts; range/search results sorted identical.
**Test additions:**
- `AvroSecondaryIndexRemoveIsOLogKTest`, extend `AvroShiftPositionsIsOAffectedTest` and sidecar round-trip tests (`@Tag("storage")`, `@StorageType("avro")`).

---

### Avro-23 — Iterate only projected columns in `AvroQueryExecutor.convertRecordToMap`

**Severity:** Medium
**Subsystem:** Avro / Query
**Files:** `diesel/storage/avro/AvroQueryExecutor.java`, `diesel/storage/avro/AvroSchemaIndex.java`
**Methods:** `convertRecordToMap`, `readWithProjection`, `readWithPushdown`, `readFull`
**Lines:** `AvroQueryExecutor.java:242–288` (convertRecordToMap), callers ~200–242

**Pattern:**
```java
private static Map<String, Object> convertRecordToMap(GenericRecord avroRecord,
        List<String> allColumns, Map<String, Class<?>> columnTypes, AvroSchemaIndex schemaIndex) {
    Map<String, Object> map = new LinkedHashMap<>(
            Math.max(schemaIndex.getPosition("dummy") != null ? schemaIndex.getPosition("dummy") + 1 : 4, 4));
    for (String col : allColumns) {                  // C_all columns per row even for projection P
        Integer pos = schemaIndex.getPosition(col);
        if (pos != null) { ... avroRecord.get(pos) ... }
    }
    return map;
}
```
**Complexity:** O(R × C_all) per query even when projection/pushdown requests only P columns (P ≪ C_all): every row iterates all columns, does a schema-index lookup and map toString("dummy") probe; projected reads are intended O(R × P) plus schema lookup.
**Root cause:** `readWithProjection`/`readWithPushdown` pass their requested list as `allColumns` but `convertRecordToMap` still resolves column metadata per row; the "dummy" capacity probe is itself a per-row schema lookup. No precomputed projection spec `(column, position, targetType)` exists across rows.
**Required changes:**
1. Build a `ProjectionSpec` once per reader/query/schema: ordered list of `(name, position, targetClass)` resolved via `AvroSchemaIndex.forSchema(...)`; cache per `Schema` in a bounded map when reading multiple records/schemas (fall back to per-schema spec if schema changes).
2. Change `convertRecordToMap` to iterate only the spec entries: `Object val = avroRecord.get(pos[ i ])`, reuse `fieldSchema`/logicaltype/scale precomputed in spec (avoid per-row `schemaIndex.getField(col)` and union branch scan for Decimal scale), and size `LinkedHashMap` to `spec.size()` (no dummy probe). Keep `LinkedHashMap` insertion order matching current projected column order and null/Utf8/ByteBuffer/Decimal conversions exact.
3. Pass the spec from `readWithProjection`, `readWithPushdown`, `readFull`; pushdown limit/row-count semantics unchanged.
4. If a record's schema differs from the spec schema (evolved schema), resolve/build a new spec and use it; do not use stale positions.
**Acceptance criteria:**
- Existing Avro query/executor/projection/pushdown/decimal/union tests pass; projected result maps have identical keys/order/types/values.
- New `ConvertRecordToMapIsOProjectionTest`: 200 schema columns, projection of 2 columns, 10k records: per-row column getter/lookup counter or ratio scales with P=2 (not C_all=200); Decimal/ByteBuffer/Utf8 values remain correct; no `getPosition("dummy")` per row.
**Test additions:**
- `ConvertRecordToMapIsOProjectionTest` (`@Tag("storage")`, `@StorageType("avro")`).

---

## 6. Persistence, Transactions and Concurrency Prompts (7)

---

### PERSIST-1 — Bulk batch commits must not rewrite the whole table per batch

**Severity:** High
**Subsystem:** Persistence / Bulk Load
**Files:** `diesel/Database.java`, `diesel/bulk/BulkBatchCommitter.java`, `diesel/BulkLoader.java`, `diesel/bulk/CopyFromExecutor.java`
**Methods:** `Database.executeAtomicLoad` (batch committer action), `Database.executeCommit`, `Database.persistModifiedTables`
**Lines:** `Database.java:3194–3240` (batch committer setup), `3224–3239` (commit callback), `3590–3630` (`executeCommit` → `persistModifiedTables(..., true)`), `7072–7089` (`persistModifiedTables`)

**Pattern:**
```java
if (implicit && options.batchSize() > 0) {
    context.committer = new BulkBatchCommitter(options.batchSize(), () -> {
        Transaction current = context.transaction;
        if (current == null || !current.isActive()) return;
        executeCommit(current, current.getTransactionId()); // -> persistModifiedTables(modTables, true)
        ...
        context.transaction = beginInternalTransaction();
        ...
    });
}
// executeCommit:
persistModifiedTables(currentTransaction.getModifiedTables(), true);
// persistModifiedTables:
for (Map.Entry<String, Table> entry : modifiedTables.entrySet()) {
    if (writeSerialized) {
        modifiedTable.saveToFile(tableName);          // whole CSV/TSV/JSONL/Avro rewrite
        modifiedTable.saveToSerializedFile(tableName); // whole object graph serialize again
    } else {
        modifiedTable.saveToFileDebounced(tableName);
    }
}
```
**Complexity:** For N rows loaded with batch size B: K = N/B commits; the target table grows to N rows; each batch commit rewrites the whole table via `saveToFile` + `saveToSerializedFile` (O(current table size)), so total I/O/serialization = Σ_{k=1..K} O(k·B) = O(N²/B) (plus double serialization format). With WAL enabled every batch also logs BEGIN/COMMIT, yet still pays full table persistence. For a 1M-row COPY with B=1000 this is ~500M row serializations.
**Root cause:** `BulkBatchCommitter` calls `executeCommit`, which unconditionally persists all modified tables synchronously in both formats on every batch; batch loading was added for progress/visibility without a bulk-aware persistence strategy.
**Required changes:**
1. Give `executeAtomicLoad` a bulk persistence mode: batch commits publish committed table state in memory and write WAL COMMIT/records for durability, but do **not** call synchronous `saveToFile`/`saveToSerializedFile` per batch. Persist modified tables once (both formats if required by config) after the final trailing commit in `executeAtomicLoad`.
2. Preserve crash/restart semantics: with WAL enabled, batch commits must remain recoverable via WAL redo (verify recovery replays batch transactions and final table state); with WAL disabled, document that per-batch durability relies on the final load flush (or coalesce debounced `saveToFileDebounced` once after load if durability semantics require a best-effort flush, never synchronous full rewrites per batch). If batch commit visibility to other transactions is required, keep MVCC commit status (`markCommitted`, `TxStatusTracker`, visibility) and in-memory publish per batch as now; only disk rewrite is deferred.
3. Ensure error/on-error=continue/rollback semantics preserve earlier batches: if a later batch fails in explicit/implicit mode, previously committed batches remain committed and the final flush persists them; update `executeAtomicLoad` finally/abort paths accordingly (avoid losing in-memory state, persist once on failure path too if any batch committed).
4. Consider format-level append/incremental journaling for CSV/TSV/JSONL/Avro as a follow-up; not required for correctness if WAL/coalesced flush is used, but avoid re-serializing the same full `rows` list twice (CSV + serialized) per batch.
**Acceptance criteria:**
- Existing bulk batch/on-error/rollback/progress tests pass; TPC/bulk load row counts and results identical; restart/reopen after successful load and after failure-in-later-batch sees exactly the committed batches (with WAL and without WAL per documented contract).
- New `BulkBatchCommitPersistenceIsOCoalescedTest`: instrument `Table.saveToFile`/`saveToSerializedFile` counters while loading 100k rows with batch size 1000; save calls ≤ O(1) per table at end (not K=N/B per-batch whole-table saves); in-memory batch visibility/commit metrics (`BulkBatchCommitter.commits()`) still equals expected batch count; work/time scales linearly with N for fixed B.
**Test additions:**
- `BulkBatchCommitPersistenceIsOCoalescedTest` (`@Tag("query-full")` / `@Tag("storage")`).
- Extend `CopyFromTest`/`BulkInsertPerformanceTest`/`ProgressTest` with restart/persistence assertions.

---

### UNDO-1 — Defer DDL undo persistence out of per-record rollback loops

**Severity:** Medium
**Subsystem:** Transaction / Undo
**Files:** `diesel/UndoLog.java`, `diesel/Table.java`, `diesel/Database.java`
**Methods:** `UndoLog.DropIndexUndo.apply`, `UndoLog.TruncateUndo.apply`, `UndoLog.rollback`, `UndoLog.rollbackToMarker`, `Database.executeRollback`
**Lines:** `UndoLog.java:328–334`, `372–376`; rollback loops in `UndoLog` (~430–600), `Database.executeRollback` (~3900–3990)

**Pattern:**
```java
@Override
public void apply(Table table) {
    table.restoreIndexState(snapshot);
    table.saveToFile(table.getName());               // full table persistence
    table.saveToSerializedFile(table.getName());     // second full serialization
}
...
@Override
public void apply(Table table) {
    table.restoreTruncateSnapshot(snapshot);
    table.saveToFile(table.getName());
    table.saveToSerializedFile(table.getName());
}
```
**Complexity:** D DDL undo records in one transaction rollback × N rows per table: O(D × N) serialization/file rewrite inside the per-record undo loop. If multiple DROP INDEX/TRUNCATE undo records affect the same table (or several large tables), rollback rewrites big tables once per record.
**Root cause:** `DropIndexUndo.apply` and `TruncateUndo.apply` persist the whole table immediately during record replay, rather than letting the database persist each touched table once after `rollback`/`rollbackToMarker` completes.
**Required changes:**
1. Make undo `apply` methods mutate only in-memory table state (restore snapshot/rows/indexes) and mark the table persist-dirty; remove `saveToFile`/`saveToSerializedFile` from per-record `apply`.
2. In `Database.executeRollback` / `executeRollbackToSavepoint` (or `UndoLog.rollback` via a callback returning touched tables), persist each touched table once after replay: `saveToFile` + `saveToSerializedFile` if the normal commit/persist contract requires both, or coalesce with existing persist pipeline (`markAlterPersistDirty`/debounced save) while preserving durable rollback semantics expected by tests.
3. Keep rollback-to-savepoint behavior: savepoint rollback must persist restored tables and not lose prior transaction changes; ensure sequence/constraint/catalog snapshots restored.
4. Do not change nontransactional (autocommit) TRUNCATE/DROP persistence behavior outside undo.
**Acceptance criteria:**
- Existing transaction/truncate/drop-index/savepoint/recovery tests pass; reopen after rollback sees restored rows/indexes/schema.
- New `DdlRollbackPersistsOnceTest`: transaction with multiple `DROP INDEX`/`TRUNCATE` operations on the same table and rollback: instrument `saveToFile`/`saveToSerializedFile`; each touched table persisted once per rollback (not once per undo record); works for ROLLBACK and ROLLBACK TO SAVEPOINT; crash/reopen test confirms restored state.
**Test additions:**
- `DdlRollbackPersistsOnceTest` (`@Tag("query-full")` / `@Tag("storage")`).

---

### ALTER-1 — Bulk replay the dual-write journal instead of positional add/remove

**Severity:** Medium
**Subsystem:** DDL / Online ALTER
**Files:** `diesel/AlterTableCopyAlgorithm.java`, `diesel/Table.java`, `diesel/DualWriteCoordinator.java`
**Methods:** `AlterTableCopyAlgorithm.finalizePhase`, `Table.applyAlterEvent`, `Table.alterInsertRaw`, `Table.removeRow`
**Lines:** `AlterTableCopyAlgorithm.java:197–238`; `Table.java:2594–2645` (`applyAlterEvent`, `alterInsertRaw`), `3419–3445` (`removeRow`)

**Pattern:**
```java
// finalizePhase, holding table write lock
for (DualWriteCoordinator.Event event : pending) {
    shadow.applyAlterEvent(event);
}
...
// Table.applyAlterEvent
if (event instanceof InsertEvent e) {
    alterInsertRaw(e.index(), alterStripRow(e.row())); // rows.add(index, row)
} else if (event instanceof DeleteEvent e) { ... } else if (event instanceof RemoveEvent e) {
    removeRow(e.index()); // rows.remove(index), rowLocks tail loop
}
```
**Complexity:** V journaled events replayed against N baseline rows in `ALTER TABLE ... ALGORITHM=COPY` finalization: each non-tail `rows.add(index,...)`/`removeRow(index)` is O(N) in `ArrayList`, so V concurrent events = O(V × N) worst (ordinary monotonic tail appends are O(1)); `removeRow` also clears row lock map tail O(N). `alterInsertRaw`/RemoveEvent during online ALTER with heavy concurrent inserts/deletes can turn finalize into quadratic work while holding the table write lock.
**Root cause:** The journal replay applies each positional event to `ArrayList` at its recorded index using dense array shifts; the shadow table also does not maintain index structures during replay.
**Required changes:**
1. Replay journal events into a batch-friendly structure: collect inserts/removes in arrival order (or sort/group by index with an order-statistic overlay), build a final index→row array in one O(N + V) pass for insert/remove patterns, or use a gap buffer / order-statistic tree to apply positions O(log N) then materialize once. Must preserve sequential-replay semantics when multiple events reference shifted positions: events' indexes refer to live table positions at event time; verify by constructing a reference sequential replay and matching exactly (document event index semantics; if events store positions relative to live table at time, an order-statistic tree/rope preserves them; if they are already absolute/current-index at seal, adjust accordingly).
2. For events that are pure tail inserts/updates/deletes, fast-path append/update in O(1); for `UpdateEvent`/`MetaPutEvent`/`MetaRemoveEvent`/`UncommittedStateEvent` avoid row shifts (already O(1) map/list set). For `TombstoneEvent` use markDeleted O(1) rather than physical remove if semantics permit; finalize behavior must match `DualWriteCoordinator` replay contract.
3. Rebuild any shadow index/row metadata once after merge if needed; do not call `Table.removeRow`'s O(N) `rowLocks` cleanup per event.
4. Keep `applyAlterEvent` behavior for direct/single event callers (tests) or route them through the same batch helper.
**Acceptance criteria:**
- Existing `AlterDualWriteTest`, `CopyAlgorithmTest`, online ALTER/rollback/concurrent read-write tests pass; final row list/order, row metadata, tombstones and dropped-column stripping identical to sequential replay reference.
- New `AlterCopyJournalReplayIsOLinearTest`: baseline N=10k rows, V=5k concurrent insert/remove events at mid-table positions; shadow apply work/counter or calibrated ratio is O(N+V) (not O(V×N)); compare final rows to a simple reference sequential replay; hold-table-lock duration is reduced.
**Test additions:**
- `AlterCopyJournalReplayIsOLinearTest` (`@Tag("query-full")` / `@Tag("storage")`).

---

### SAVEPOINT-1 — Make savepoint bookkeeping O(S), not O(S²) / O(S·M)

**Severity:** Medium
**Subsystem:** Transactions / Savepoints
**Files:** `diesel/concurrency/NestedSavepointStack.java`, `diesel/Transaction.java`, `diesel/concurrency/SavepointManager.java`, `diesel/Database.java`
**Methods:** `NestedSavepointStack.push`, `rollbackTo`, `release`, `releaseRecursive`; `Transaction.snapshotBookkeeping`, `restoreBookkeeping`
**Lines:** `NestedSavepointStack.java:46–52`, `121–135`; `Transaction.java:306–338`; callers `Database.executeSavepoint`/`rollbackToSavepoint`

**Pattern:**
```java
// NestedSavepointStack.push
nameToSavepoint.entrySet().removeIf(entry -> entry.getKey().equalsIgnoreCase(name)); // O(S)
long parentSequence = sequenceToSavepoint.isEmpty() ? -1L :
        sequenceToSavepoint.values().stream().mapToLong(Savepoint::getSequence).max().orElse(-1L); // O(S)
// releaseRecursive
List<Savepoint> children = sequenceToSavepoint.values().stream()
        .filter(s -> s.getParentSequence() == savepoint.getSequence()).toList(); // O(S) per level
...
// Transaction.snapshotBookkeeping (called on every SAVEPOINT and bulk statement marker)
for (Map.Entry<String, Set<Integer>> entry : modifiedRows.entrySet()) {
    modifiedCopy.put(entry.getKey(), Collections.unmodifiableSet(new HashSet<>(entry.getValue()))); // O(M)
}
```
**Complexity:** S savepoints in one transaction: `push` scans all savepoints/names O(S) each => O(S²); `releaseRecursive` scans all savepoints per node O(S²) in nested chains; `Transaction.snapshotBookkeeping` copies every modified/deleted row index set O(M) per savepoint => O(S × M), quadratic when both grow; `restoreBookkeeping` also O(M) copies. Large transactions with many savepoints/row changes hit O(S² + S·M).
**Root cause:** Stack metadata is recomputed by scanning maps instead of tracking a stack top/last sequence/parent-child links; transaction bookkeeping snapshots deep-copy all sets on every savepoint instead of using an undo/marker or persistent/copy-on-write structure.
**Required changes:**
1. `NestedSavepointStack`: track `lastSequence`/current top and parent-child adjacency (or observe savepoint nesting is linear: parentSequence of a new savepoint is `nextSequence - 1`; releasing a savepoint removes it and all descendants, which are all sequences > target only if nested strictly; maintain parent map/children lists to be safe). `push` duplicate-name removal O(1) via `nameToSavepoint.remove(name.toUpperCase())` (and remove corresponding sequence entry). `releaseRecursive` traverse children via `Map<Long, List<Long>>` or ordered tail range once O(number released), no full scans per level. `rollbackTo` O(k) removed entries.
2. `Transaction.snapshotBookkeeping`/`restoreBookkeeping`: replace full-set deep copies per savepoint with a marker/delta approach. Since `modifiedRows`/`deletedRows` only grow during a transaction (until rollback/savepoint restore), record per-savepoint operation log of added `(table,rowIndex)` entries (or reference counts/undo log) and on rollback-to remove entries added after marker; ensure sets remain thread-safe (`ConcurrentHashMap.newKeySet`). Alternatively use persistent immutable sets / copy-on-write snapshots shared when unchanged between savepoints (so many savepoints without intervening mutations cost O(1) per savepoint). Must preserve statement-level rollback markers used by bulk/DML (`Database` `bookkeeping` snapshot) and existing semantics when rows modified before and after savepoint; add tests for duplicate modifications.
3. Update `Savepoint` record fields if needed (parent sequence already exists); preserve public API (`size`, `isEmpty`, `findByName`, rollback invalidated list order) and test assertions.
**Acceptance criteria:**
- Existing savepoint/nested savepoint/transaction rollback tests pass; nested release/rollback semantics (duplicate names, nested children, invalidated list order, modified/deleted rows after rollback) unchanged.
- New `NestedSavepointStackIsOSPerOpTest`: 1000 nested savepoints push/release: scan/operation counter O(S) total (not O(S²)); `TransactionSavepointBookkeepingIsOChangesTest`: 500 savepoints with 10k modified rows: snapshot/restore work proportional to changes since savepoint / O(1) unaffected sets, not S×M; correctness compared with a reference set snapshot model.
**Test additions:**
- `NestedSavepointStackIsOSPerOpTest`, `TransactionSavepointBookkeepingIsOChangesTest` (`@Tag("concurrency")` / `@Tag("query")`).

---

### LOCK-1 — Index `LockManager` resource holders by txid

**Severity:** Medium
**Subsystem:** Concurrency / Locks
**Files:** `diesel/concurrency/LockManager.java`
**Methods:** `ResourceState.getLockForTx`, `getHeldModes`, `addLock`, `replaceLock`, `removeLocksForTx`, `LockManager.acquire`, `tryAcquire`, `canUpgrade`, `release`
**Lines:** `LockManager.java:180–181` (`acquire` existing lock path), `318–342` (`ResourceState`/`release`), `349–360` (`getWaitForEdges`/holder loops), `510–547` (`canUpgrade`/holder removal)

**Pattern:**
```java
// ResourceState
List<Lock> holders = ...; // or CopyOnWrite/ArrayList
Lock getLockForTx(long txid) {
    for (Lock lock : holders) { if (lock.getTxid() == txid) return lock; }
    return null;
}
List<LockMode> getHeldModes() {
    List<LockMode> modes = new ArrayList<>();
    for (Lock lock : holders) modes.add(lock.getMode());
    return modes;
}
boolean canUpgrade(LockMode current, LockMode requested, List<Lock> holders, long txid) { // scans holders
    ...
}
void removeLocksForTx(long txid) { holders.removeIf(lock -> lock.getTxid() == txid); } // O(H)
```
**Complexity:** Resource with H concurrent holders (e.g., table shared locks by T transactions): each acquire/tryAcquire/release/upgrade scans all holders, allocates/copies mode lists => O(H) per lock operation, O(T²) across T concurrent transactions on one table/resource. `getHeldModes` also allocates a list on every compatibility check.
**Root cause:** ResourceState stores holders as a list and answers per-tx lookup/compatibility/removal by linear scans instead of a txid→Lock map plus mode counts/bitmask.
**Required changes:**
1. Represent `ResourceState` holders as `Map<Long, Lock>` (`LinkedHashMap`/`ConcurrentHashMap` depending on lock discipline) updated by `addLock`/`replaceLock`/remove; `getLockForTx` O(1); `removeLocksForTx` O(1) per held lock via `txResources` map (iterate held resource names for txid, remove from each state; no `removeIf` scan).
2. Maintain mode counts (e.g., `int[] modeCounts` indexed by `LockMode.ordinal()` or a bitmask) updated on add/replace/remove; `canUpgrade`/`LockCompatibility.isCompatibleWithAll` checks use counts/modes without building `List<LockMode>`. Keep `getHeldModes()` for diagnostics if needed but avoid calling it on hot path.
3. `conflictingHolders(resource, mode, txid)` (used by policies/wait-for graph) should iterate only incompatible mode buckets/txids; at minimum avoid allocating lists per call; preserve lock fairness/upgrade rules and timeout/deadlock behavior exactly.
4. Keep waiter notifications, `woundedTx`, deadlock detector integration and metrics unchanged.
**Acceptance criteria:**
- Existing lock/concurrency/deadlock/timeout tests pass; read/write compatibility, upgrade and fairness behavior unchanged.
- New `LockManagerSharedHolderIsO1Test` (`@Tag("concurrency")`): T=1000 transaction lock holders on one resource, acquire/tryAcquire/release a shared lock: holder iteration/comparison counter O(1) per operation (not O(H)); upgrade/conflict decisions correct against reference.
**Test additions:**
- `LockManagerSharedHolderIsO1Test` (`@Tag("concurrency")`, `@Isolated` if measuring wall work).

---

### LOCK-2 — Avoid quadratic wait-for graph rebuild and `path.indexOf` in deadlock detection

**Severity:** Medium
**Subsystem:** Concurrency / Deadlock Detection
**Files:** `diesel/concurrency/LockManager.java`, `diesel/concurrency/WaitForGraph.java`, `diesel/concurrency/DeadlockDetector.java`
**Methods:** `LockManager.getWaitForEdges`, `WaitForGraph.rebuild`, `WaitForGraph.findCycle`, `WaitForGraph.dfsFindCycle`
**Lines:** `LockManager.java:420–441` (getWaitForEdges); `WaitForGraph.java:33–55` (rebuild), `66–150` (findCycle/dfsFindCycle); `DeadlockDetector.java:90–140` (detectAndResolve)

**Pattern:**
```java
// LockManager.getWaitForEdges
for (ResourceState state : ...) {
    synchronized (state) {
        for (Waiter waiter : state.waiters) {
            for (Lock holder : state.holders) {             // W x H per resource
                if (holder.getTxid() != waiter.txid
                        && !LockCompatibility.isCompatible(holder.getMode(), waiter.mode)) {
                    edges.computeIfAbsent(waiter.txid, ...).add(holder.getTxid());
                }
            }
        }
    }
}
// WaitForGraph.dfsFindCycle
int cycleStart = path.indexOf(neighbor);                    // O(path) per GRAY edge
List<Long> neighborsList = new ArrayList<>(neighbors);      // copy per node visit
...
// DeadlockDetector: every 500ms -> graph.rebuild(edges) copies all edge sets
```
**Complexity:** Per deadlock-detection pass: `getWaitForEdges` is O(Σ_r W_r × H_r) worst O(L²) over resources/locks and takes each state lock; `WaitForGraph.rebuild` copies every edge set O(E); `dfsFindCycle` uses `LinkedList.indexOf` O(V) per examined GRAY edge => O(V×E) worst plus `ArrayList` copies per node. Runs periodically (default 500 ms) and in `detectAndResolveOnce` tests.
**Root cause:** Conflict edges are recomputed as Cartesian waiter×holder products every tick even though lock mode compatibility is mode-bucketed; cycle reconstruction scans the path list linearly per back edge; graph rebuild deep-copies edge sets each pass.
**Required changes:**
1. `getWaitForEdges`: compute conflicting holders using mode buckets/counts from `LOCK-1` (only incompatible modes; e.g., shared waiters only conflict with exclusive holders). Skip resources with no waiters and avoid allocating lists; optionally maintain incremental per-resource wait edges updated on acquire/addWaiter/remove/release and expose cached snapshot with a version; ensure no stale edges after timeouts/wounds.
2. `WaitForGraph`: `rebuild` can take ownership of the freshly built map or shallow-copy per-vertex sets only if needed; avoid copying inner sets if `getWaitForEdges` returns fresh immutable snapshots. `dfsFindCycle` maintain `Map<Long, Integer> pathPosition` (or an array/stack-backed map) so `path.indexOf` is O(1) at cycle detection; iterate the adjacency set directly using an iterator/DFS frame instead of allocating `new ArrayList<>(neighbors)` per visit; skip pushing already BLACK nodes; keep returned cycle order identical.
3. `DeadlockDetector`: run full detection less often or incrementally when no waits changed (`LockManager` wait-for graph version); preserve existing scheduled behavior/config and victim selection. Keep synchronization/lock ordering safe (no deadlock holding locks while acquiring other states in conflicting order).
**Acceptance criteria:**
- Existing deadlock/NoDeadlock/WaitForGraph/DeadlockDetector tests pass; cycle detection returns a valid cycle and victim selection unchanged.
- New `WaitForGraphCycleIsOLinearTest`: graph V=5k nodes path + back edge: cycle detection work O(V+E) (no `path.indexOf` / path scans; instrument counter or timing-free structural helper), all cycle members returned in correct order.
- New `GetWaitForEdgesSkipsCompatibleHoldersTest`: resource with 1000 shared holders + 1000 shared waiters (no conflicts) produces no X-wait edges with near-zero compatibility edge work; a conflicting exclusive holder yields exact expected edges; verify incremental/cached snapshot equals full rebuild reference.
**Test additions:**
- `WaitForGraphCycleIsOLinearTest`, `GetWaitForEdgesSkipsCompatibleHoldersTest` (`@Tag("concurrency")`).

---

### TX-2 — Stop scanning `activeTransactions` per table lookup, policy abort and horizon

**Severity:** Medium
**Subsystem:** Transactions / MVCC
**Files:** `diesel/Database.java`
**Methods:** `getTableForQuery`, `abortHolderByTxid`, `computeVacuumHorizonCsn`; transaction lifecycle in `beginTransaction`, `executeCommit`, `executeRollback`, `registerModifiedTable`/`updateTable`
**Lines:** `Database.java:7097–7121` (`getTableForQuery` READ_UNCOMMITTED scan), `8369–8379` (`abortHolderByTxid`), `8426–8434` (`computeVacuumHorizonCsn`); lifecycle calls `3510–3530`, `3590–3640`, `3880–3990`

**Pattern:**
```java
// getTableForQuery (READ_UNCOMMITTED)
for (Transaction otherTransaction : activeTransactions.values()) {
    if (otherTransaction != currentTransaction && otherTransaction.isActive()) {
        Table otherModifiedTable = otherTransaction.getModifiedTables().get(tableName);
        if (otherModifiedTable != null) return otherModifiedTable;
    }
}
// abortHolderByTxid
for (Transaction candidate : activeTransactions.values()) {
    if (candidate.getTxid() == holderTxid && candidate.isActive()) { holder = candidate; break; }
}
// computeVacuumHorizonCsn
for (Transaction transaction : activeTransactions.values()) {
    if (transaction.isActive() && !transaction.isBatchMode()) {
        horizon = Math.min(horizon, transaction.getSnapshotCsn());
    }
}
```
**Complexity:** T active transactions: every `getTableForQuery` for a READ_UNCOMMITTED transaction (each DML/statement/cursor/open) is O(T) => O(T × operations); `abortHolderByTxid` O(T) per wound-wait policy decision => O(T×W); `computeVacuumHorizonCsn` O(T) per compaction/horizon check. Drops to O(1)/O(log T) with indexes.
**Root cause:** `activeTransactions` is keyed by session `UUID`, and there is no secondary index by txid, table name or snapshotCsn minimum; lookup paths iterate all active transactions instead.
**Required changes:**
1. Maintain `ConcurrentHashMap<Long, Transaction> txByTxid` populated when txid is assigned (`executeBeginTransaction`), removed on commit/rollback/abort/inactive transitions; `abortHolderByTxid` uses `txByTxid.get(holderTxid)` plus active check O(1). Handle `txid == 0`/internal transactions and `activeTransactions` removal paths consistently.
2. Maintain per-table ownership index for READ_UNCOMMITTED visibility: `ConcurrentHashMap<String, Set<Transaction>>` or ordered deque/list of transactions that have a modified table copy for that table, updated when `updateTable`/`registerModifiedTable` adds a modified table and removed on transaction end/table drop. `getTableForQuery` looks up only that table's active modifiers (O(1)/O(k) modifiers, not O(T)); preserve current "first other active transaction with modified copy" behavior or document deterministic selection if multiple; tests should verify. Be careful with `Transaction` modifiedTables cleared on rollback/commit and dropTable (`updateTable(name, null)`).
3. `computeVacuumHorizonCsn`: maintain a `TreeMap<Long, Integer>` multiset (or min-heap with lazy deletion) of active non-batch transactions' `snapshotCsn`; insert on begin/activation, remove on commit/rollback/deactivate/batch-mode transition; return `firstKey` or `Long.MAX_VALUE` O(1)/O(log T). If batch mode is set after begin, update set accordingly. Keep same horizon semantics including no active transactions and active batch transactions excluded.
4. Ensure cleanup on all transaction lifecycle paths (`executeCommit`, `executeRollback`, statement rollback, WAL begin failure, `dropTable`, `close`, prepared transactions if registered) so indexes cannot leak/stale-block visibility.
**Acceptance criteria:**
- Existing MVCC/isolation/read-uncommitted/SSI/deadlock-prevention/timeout/vacuum tests pass; READ_UNCOMMITTED sees other transaction's modified copy exactly as before; vacuum horizon dyadic tests unchanged.
- New `ActiveTransactionIndexesAreO1Test` (`@Tag("concurrency")`): instrument map iteration counters with T=1000 active transactions: `abortHolderByTxid` and `getTableForQuery` touch O(1) map entries (not all T), `computeVacuumHorizonCsn` O(1)/O(log T); lifecycle cleanup leaves indexes empty after commit/rollback/failure paths.
**Test additions:**
- `ActiveTransactionIndexesAreO1Test` (`@Tag("concurrency")` / `@Tag("query")`).

---

## 7. Feature Module Prompts (14)

---

### REPL-1 — Stop rescanning the whole WAL every 100 ms in logical replication

**Severity:** High
**Subsystem:** Replication
**Files:** `diesel/replication/ReplicationApplyPipeline.java`, `diesel/replication/LogicalDecoder.java`, `diesel/wal/WALManager.java`
**Methods:** `ReplicationApplyPipeline.applyChanges`, `LogicalDecoder.decode`, `decodeWALEntry`, `decodeUpdate`, `extractRowData`, `extractTableName`
**Lines:** `ReplicationApplyPipeline.java:54–61`, `92–103`; `LogicalDecoder.java:42–110`, `136–184`, `195–253`

**Pattern:**
```java
// ReplicationApplyPipeline (every 100 ms)
executor.scheduleAtFixedRate(() -> { applyChanges(); }, 0, 100, TimeUnit.MILLISECONDS);
...
List<LogicalChangeRecord> changes = logicalDecoder.decode(startLsn + 1, 100);
// LogicalDecoder.decode
for (WALSegment segment : segments.values()) {      // scans ALL segments from first
    List<WALEntry> entries = segment.readAll();      // full decode every poll
    for (WALEntry entry : entries) {
        if (entry.getLsn() < startLsn) continue;     // skips old entries one by one
        ...
    }
}
// decodeUpdate
Map<String, Object> before = extractRowData(entry, true);   // DmlPayload.deserialize #1
Map<String, Object> after  = extractRowData(entry, false);  // DmlPayload.deserialize #2
return new LogicalChangeRecord(extractTableName(entry), ...); // #3 deserialize!
```
**Complexity:** Per scheduled poll (10×/s per subscription): O(total WAL size) segment reads/decodes and O(old entries) skipping; over time as WAL grows this is O(Polls × WAL) — quadratic in WAL lifetime. Per UPDATE entry, the before/after images and table name are deserialized three times (`DmlPayload.deserialize` each), and INSERT/DELETE decode twice (data + table name). Multiple subscriptions each have their own decoder rescan.
**Root cause:** `LogicalDecoder` keeps no segment/entry cursor and scans all segments from the first one on every `decode`, using `readAll()` and filtering `< startLsn` in Java; payload deserialization is duplicated across helpers.
**Required changes:**
1. Persist a decoder cursor per subscription/decoder: next LSN plus (segment number, entry offset/index) and use `WALManager`'s `lsnToSegment`/`readRange` or `floorEntry(startLsn)` to begin at the containing segment only; skip/discard entries before `startLsn` without decoding them, and read only newly appended segments/entries (for live segments retain last read offset/size or cache last decoded entries keyed by segment+size; invalidate on truncation/rotation).
2. Decode each WAL entry once: deserialize each available image (`beforeImage`/`afterImage`) into a single `DmlPayload` per image, derive table name/row index/values from that payload; remove `extractTableName` re-deserialize and avoid `extractRowData` second pass for UPDATE (both images needed semantically, but each once).
3. Do not emit `System.out.println("DEBUG: ...")` per entry/poll on the hot path; use guarded logger.debug or remove noisy debug output (preserve error logging behavior).
4. If WAL retention prunes segments behind the cursor, handle missing/truncated segments safely (restart from oldest available or error as per protocol) and keep `tableLsnMap/currentLsn` tracking consistent.
5. Keep `LogicalChangeRecord` content/order and publication filtering identical; consider caching decoded entries across subscriptions sharing the same WAL manager if needed.
**Acceptance criteria:**
- Existing replication/logical decoding/subscription tests pass; decoded inserts/updates/deletes match previous output and publication filtering.
- New `LogicalDecoderCursorIsOChangedEntriesTest`: with 50k historical entries in 20 segments and 10 decode polls where only 100 new entries arrive, segment-read/entry-decode counters are O(new entries), not O(total WAL); old entries are never deserialized; UPDATE deserializes each existing payload once (counter ≤2 for before+after).
- Add stress/regression test with rotation/prune between polls and repeated polling loop (`ReplicationApplyPipelineDoesNotRescanOldSegmentsTest`).
**Test additions:**
- `LogicalDecoderCursorIsOChangedEntriesTest`, `ReplicationApplyPipelineDoesNotRescanOldSegmentsTest` (`@Tag("network")` / `@Tag("storage")` as appropriate).

---

### REPL-2 — Make `StreamingApplier.advanceAppliedLsn` O(log T)

**Severity:** Medium
**Subsystem:** Replication / Hot Standby
**Files:** `diesel/replication/StreamingApplier.java`
**Method:** `advanceAppliedLsn` (called from `apply` at lines 118, 142, 152, 158)
**Lines:** `StreamingApplier.java:280–291`; callers 110–165

**Pattern:**
```java
private void advanceAppliedLsn() {
    long blockedBy = Long.MAX_VALUE;
    for (List<WALEntry> entries : pending.values()) {  // all in-flight transactions
        if (!entries.isEmpty()) {
            blockedBy = Math.min(blockedBy, entries.get(0).getLsn());
        }
    }
    long candidate = blockedBy == Long.MAX_VALUE ? highestSeenLsn : blockedBy - 1;
    if (candidate > appliedLsn) appliedLsn = candidate;
}
```
**Complexity:** O(E × T) where E = streamed WAL entries and T = concurrent in-flight transactions buffered in `pending`; `apply` calls `advanceAppliedLsn` on every DML/COMMIT/ABORT/other entry while many long transactions stay open, so 10k in-flight tx × 1M entries = quadratic work.
**Root cause:** The resume watermark needs the minimum first-LSN over all open transactions, but the code recomputes it by scanning all pending buffers on every entry instead of maintaining an ordered index.
**Required changes:**
1. Maintain a `TreeMap<Long, Long>` (or min-heap with lazy deletion) from each pending transaction's first buffered DML LSN to txid, updated when `pending.computeIfAbsent(txid, ...)` creates a non-empty buffer and removed on `pending.remove(txid)` (COMMIT/ABORT) and on failure-restore; `advanceAppliedLsn` reads `firstEntry().getKey()` O(1)/O(log T).
2. Preserve rollback-on-commit-failure restoration (`pending.put(txid, buffered)`): reinsert the same first LSN entry; handle `abortedTransactions`/skipped overlap entries and transaction replays (same txid receiving more DML after first) without changing the first LSN; ensure `highestSeenLsn`/`appliedLsn` semantics identical for empty/pending cases.
3. Keep methods synchronized as currently; update counters/metrics unchanged.
**Acceptance criteria:**
- Existing hot-standby/streaming apply/reconnect tests pass; appliedLsn stays blocked at first buffered transaction until all earlier txns commit/abort, resumes after; failed COMMIT restore retries and does not advance prematurely.
- New `StreamingApplierAdvanceIsOLogTTest`: 10k open transactions receiving interleaved entries; counter or work ratio shows `advanceAppliedLsn` O(1)/O(log T) per entry (not T scan); mixed commit/abort/retry/reconnect semantics verified against a reference model.
**Test additions:**
- `StreamingApplierAdvanceIsOLogTTest` (`@Tag("network")` / `@Tag("storage")`).

---

### REPL-3 — Replace linear segment scans in `RaftLog`

**Severity:** Medium
**Subsystem:** Replication / Raft
**Files:** `diesel/replication/raft/RaftLog.java`, `diesel/replication/raft/LogSegment.java`
**Methods:** `RaftLog.getEntry`, `getEntries`, `getCurrentSegment`, `createSegment`, `findSegment`, `compact`; `LogSegment.getEntries`
**Lines:** `RaftLog.java:137–156` (`getEntries`), `378–390` (`getCurrentSegment`), `396–401` (`createSegment`), `416–423` (`findSegment`); `LogSegment.java:161–181` (`getEntries`)

**Pattern:**
```java
// RaftLog.getEntries
while (currentIndex <= lastIndex && count < maxCount) {
    RaftLogEntry entry = getEntry(currentIndex); // getEntry -> findSegment(index)
    ...
}
private LogSegment findSegment(long index) {
    for (LogSegment segment : segments.values()) {   // linear over segments per lookup
        if (index >= segment.getFirstIndex() && index <= segment.getLastIndex()) return segment;
    }
    return null;
}
private LogSegment getCurrentSegment() {
    LogSegment lastSegment = segments.get(segments.keySet().stream().max(Long::compare).orElse(0L));
    ...
}
// LogSegment.getEntries
entries.get(currentIndex) per index (TreeMap per entry)
```
**Complexity:** `getEntry`/`getEntries`: O(S) segments per entry -> O(R × S) for an R-entry range catch-up (segments with entries), plus per-index TreeMap lookup. Append uses `getCurrentSegment` with `keySet().stream().max` O(S) per append, and `createSegment` repeats it. With many segments and AppendEntries catch-up this becomes quadratic in segment count.
**Root cause:** `segments` is a `TreeMap<Long, LogSegment>` keyed by monotonically assigned segment ID, but lookups iterate values instead of using ordered segment ranges; current segment is found by streaming all keys; `LogSegment` entry range iterates one key at a time.
**Required changes:**
1. Maintain a `NavigableMap<Long, LogSegment> segmentsByFirstIndex` keyed by `firstIndex` (updated on load/create/compact/delete; firstIndex monotonic) or make segment lookup use the existing map's ordering with a floorEntry on an index-keyed map. `findSegment(index)` = `floorEntry(index)` then check `index <= segment.getLastIndex()`, O(log S).
2. Track `lastSegment`/`nextSegmentId` fields (updated on load/create/compact) so `getCurrentSegment` and `createSegment` are O(1) (no stream over keyset); preserve segment rotation logic.
3. `RaftLog.getEntries` and `LogSegment.getEntries`: locate starting segment once, then iterate segment entry ranges directly (`LogSegment.subMap`/range query returning entries in one operation) across segments; avoid per-entry `getEntry`/`findSegment` calls. Keep missing/truncated entry behavior identical (skip nulls, stop at lastIndex/maxCount).
4. Update `compact`/`cleanupOldSegments`/`loadLogSegments` to keep the secondary map and last-segment fields consistent; preserve segment IDs/state file format.
**Acceptance criteria:**
- Existing Raft log/node/tests pass; entries returned in identical order/content; segment rotation/compaction/load after restart unchanged.
- New `RaftLogRangeIsOSegmentsPlusEntriesTest`: 100 segments × 100 entries: range fetch of 100 entries touches O(log S + entries) segments/probes (not K × S); 10k appends with rotation do not call `max`/scan all segment keys; correctness after compact/restart.
**Test additions:**
- `RaftLogRangeIsOSegmentsPlusEntriesTest` (`@Tag("network")` / `@Tag("concurrency")`).

---

### TRIG-1 — Cache trigger projection ASTs and avoid per-row SQL reparse

**Severity:** High
**Subsystem:** Triggers
**Files:** `diesel/trigger/TriggerExecutor.java`, `diesel/trigger/AfterTriggerExecutor.java`, `diesel/trigger/TriggerManager.java`, `diesel/TriggerDmlBridge.java`
**Methods:** `TriggerExecutor.project`, `resolveColumn`; `AfterTriggerExecutor.fire`, `bindReferences`, `resolveColumn`; trigger lookup `TriggerManager.forTable`
**Lines:** `TriggerExecutor.java:60–126`, `128–140`; `AfterTriggerExecutor.java:43–99`; `TriggerManager.java:~28–75`

**Pattern:**
```java
// TriggerExecutor.project, called for every affected row and each BEFORE trigger
Map<String, Class<?>> columnTypes = new LinkedHashMap<>(table.getColumnTypes()); // copy per row
...
Matcher matcher = OLD_REFERENCE.matcher(projection);
...
for (String item : splitTopLevel(projection)) {
    ...
    Expression expression = new ExpressionParser(columnTypes,
            TriggerDmlBridge.defaultLiteralParser(), true).parse(itemMatcher.group(1).trim(), type);
    Object value = expression.evaluate(bindings, null, context);
}
private static String resolveColumn(Map<String, Class<?>> columnTypes, String name) {
    for (String column : columnTypes.keySet()) {     // linear scan per reference
        if (column.equalsIgnoreCase(candidate)) return column;
    }
}
// AfterTriggerExecutor.fire, per row and trigger
String body = bindReferences(trigger, event, columnTypes, oldRow, newRow); // regex + row lookup
TriggerExecutor.runInBody(() -> database.executeQuery(body, null));       // parse + plan per row
```
**Complexity:** Per affected row R, per matching trigger T, per projection/body item E: `ExpressionParser.parse` for BEFORE projections and full SQL parse/plan for AFTER triggers, O(columns) column lookup scans, O(columns) map copy, O(bodyLength) regex per row => O(R × T × E × parseCost) — effectively quadratic when trigger body/columns and row count grow. AFTER trigger SQL has unique literals per row, so the query/plan cache misses on every row.
**Root cause:** BEFORE trigger projection bodies are re-parsed per row; AFTER trigger bodies are string-substituted and executed as fresh SQL per row; column name resolution scans the column map; trigger selection/filtering also re-runs per row.
**Required changes:**
1. Compile BEFORE trigger projections once per trigger (plus schema version/column-type map): cache a `PreparedProjection` containing parsed `Expression` ASTs, target column/type metadata, canonical column names for `OLD.`/`NEW.` references and alias mapping; invalidate/cache key includes trigger name/body hash and table schema version (or store in `TriggerManager` alongside the trigger and drop on schema change/reload).
2. Precompute case-insensitive column lookup map once per table schema (`Map<String,String> canonicalColumns` with uppercase/lowercase keys) and use it in `TriggerExecutor.resolveColumn`/`AfterTriggerExecutor.resolveColumn`; avoid copying `table.getColumnTypes()` per row.
3. AFTER triggers: eliminate per-row full SQL parse/plan: parse the trigger body once into a parameterized/template statement (or AST) with `OLD`/`NEW` references represented as bind parameters, then execute with bound row values through the same Database/transaction context and security checks as `executeQuery`; if full parameterization is not feasible, cache parsed query/plan by canonical SQL shape with placeholders and bind literals. Also avoid regex re-binding per row by precomputing the body's reference positions/segments. Preserve side effects, statement order, nested-trigger recursion guard (`TriggerExecutor.inBody`), error propagation and transaction behavior.
4. TriggerManager: index triggers by `(table, timing, event, level)` (or cache filtered/sorted list per table/event) so per-row lookup does not filter/sort all triggers each time; preserve trigger priority ordering. Statement-level triggers continue to fire once per statement.
5. Watch schema changes (ALTER DROP/ADD column) and trigger DDL to invalidate prepared projection/body caches; fall back to current parsing if cache misses/invalid.
**Acceptance criteria:**
- Existing trigger tests pass: BEFORE projection OLD/NEW, aliases, defaults, type coercion, multiple/priority-ordered triggers, AFTER insert/update/delete effects, statement-level triggers, recursive trigger guard, schema change/recreate trigger.
- New `TriggerProjectionParsedOnceTest`: 10k rows × BEFORE trigger with multiple projection items: `ExpressionParser.parse`/column-scan counters O(trigger count), not O(rows); results identical to reference.
- New `AfterTriggerDoesNotReparsePerRowTest`: 5k row updates fire AFTER trigger; query parse/plan counter is O(1) per trigger (or canonical plan cache hits), column scans 0 per row; effects and transaction rollback identical.
**Test additions:**
- `TriggerProjectionParsedOnceTest`, `AfterTriggerDoesNotReparsePerRowTest` (`@Tag("query")` / `@Tag("query-full")`).

---

### JSONB-1 — Hoist JSONB literal and path parsing out of the per-row predicate

**Severity:** Medium
**Subsystem:** JSONB
**Files:** `diesel/jsonb/JsonbPredicate.java`, `diesel/SelectQuery.java`
**Methods:** `JsonbPredicate.matches`, `ginProbe`; caller `SelectQuery.matchesActiveJsonb`, `jsonbProjections`
**Lines:** `JsonbPredicate.java:64–132`; `SelectQuery.java:4460–4500` (matchesActiveJsonb caller)

**Pattern:**
```java
public boolean matches(Object value) {
    ...
    if (kind == Kind.ARRAY_OVERLAP || ...) {
        List<Object> right = ArrayType.parse(literal);      // parse literal per row
        ...
    }
    if (!(value instanceof CharSequence text)) return false;
    JsonbValue document = JsonbValue.parse(text.toString()); // parse doc per row
    return switch (kind) {
        case CONTAINS -> document.contains(JsonbValue.parse(literal)); // parse literal per row
        case EXTRACT_EQUALS -> literal.equals(document.extract(path))
                || JsonbValue.ofLiteral(literal).text().equals(document.extract(path)); // 2 extracts + parse
        ...
    };
}
public Object ginProbe() {
    ...
    String joined = String.join(".", path);                 // built per call
    ...
}
```
**Complexity:** O(R × (docSize + literalSize + pathLength)) per predicate per row: every row re-parses the constant literal (`JsonbValue.parse`/`ArrayType.parse`/`JsonbValue.ofLiteral`) and `EXTRACT_EQUALS` extracts the same path twice, joins path per call; `JsonbPredicate.ginProbe` repeats parses if called for pushdown. Multiple predicates on the same JSONB column reparse the same document per row and per predicate.
**Root cause:** `JsonbPredicate` stores only raw literal/path strings and reparses/derives constant operands inside `matches`; `matchesActiveJsonb` loops predicates per row without sharing document parse.
**Required changes:**
1. Precompute/derive immutable per-kind operands once per predicate (lazily in constructor or transient cache with `serialVersionUID` compatibility): parsed `JsonbValue`/array for `CONTAINS`/`ARRAY_*`, `JsonbValue.ofLiteral(literal).text()` expected strings for `EXTRACT_EQUALS`, pre-joined path string and path lists immutable, parsed INET/BIT literal/expected once; make caches `transient` and rebuild on `readObject`/first use if `JsonbPredicate` is serialized.
2. `matches`: parse the row document once per call; for `EXTRACT_EQUALS` extract once and compare against both expected forms; reuse precomputed array/bit operands. Preserve `null`/non-string value behavior (currently returns false for non-CharSequence for JSON kinds), invalid JSON behavior (returns false on parse error), and error semantics for invalid literals at use time.
3. In `SelectQuery.matchesActiveJsonb`, group predicates by column and parse each row's JSON text once per column (pass a parsed document/cache map into `predicate.matchesParsed(...)` or add a per-row map), avoiding repeated parse across predicates; for predicates pushed to GIN index, use precomputed `ginProbe` operands.
4. Keep predicate equality/serialization and `describe()` output unchanged.
**Acceptance criteria:**
- Existing JSONB operator/GIN/index/query tests pass for `@>`, `?`, `->`, `->>`, `&&`, array/inet/bit operators, invalid JSON/literals, nulls, projections.
- New `JsonbPredicateParsesLiteralOnceTest`: 10k rows with a 5-predicate `WHERE` over a JSONB column: literal/path parsing counters are O(predicate count), row document parsed once per predicate/column (or once per row per column with grouping); ratio/work independent of R for literal parse; correctness against reference parse-per-row implementation.
**Test additions:**
- `JsonbPredicateParsesLiteralOnceTest` (`@Tag("query")` / `@Tag("query-full")`).

---

### FTS-1 — Fix quadratic position append and phrase intersection in `InvertedIndex`

**Severity:** High
**Subsystem:** Full-Text Search
**Files:** `diesel/fts/InvertedIndex.java`, `diesel/fts/FullTextIndex.java`, `diesel/FtsIndexAdapter.java`, `diesel/SelectQuery.java`
**Methods:** `InvertedIndex.add`, `appendPosition`, `evaluatePhrase`, `matchesPhraseAt`, `matchesDocumentPhrase`, `containsPosition`; FTS fallback `SelectQuery.matchesActiveFts`
**Lines:** `InvertedIndex.java:70–79` (add/merge), `163–202` (phrase), `233–268` (containsPosition/matchesDocumentPhrase); `SelectQuery.java:4460–4490` (matchesActiveFts)

**Pattern:**
```java
// add: for every occurrence of a term in a document
rows.merge(rowId, new int[]{lexeme.position()}, InvertedIndex::appendPosition);
private static int[] appendPosition(int[] existing, int[] added) {
    int[] result = new int[existing.length + added.length]; // copies all previous positions
    System.arraycopy(existing, 0, result, 0, existing.length);
    System.arraycopy(added, 0, result, existing.length, added.length);
    return result;
}
// phrase: per starting position linear scan of positions
for (int position : startingPositions) {
    if (containsPosition(positions, position + i)) { ... } // linear int[] scan
}
// matchesActiveFts fallback:
candidate.matcher.matches(text.toString(), candidate.query) // tokenizes whole text per row
```
**Complexity:** Adding a document with a term occurring k times copies 1+2+...+k ints = O(k²) per term (e.g. repeated stopwords/terms in a large text); phrase matching for P starting positions × T terms scanning positions linearly = O(P²·T) per candidate document; `matchesActiveFts` on non-pushed paths tokenizes the entire document text per row per predicate (`InvertedIndex.matches` builds full positions map + `matchesDocument`).
**Root cause:** `appendPosition` grows an `int[]` one occurrence at a time; phrase check uses linear scans instead of sorted two-pointer/binary search; fallback predicate re-tokenizes documents per query row instead of using the FTS postings.
**Required changes:**
1. Replace one-element `appendPosition` with per-document bulk accumulation: in `InvertedIndex.add`, group all lexeme positions of one `add` call by term into growable buffers (or an `IntArrayList`-like internal class / `Map<String, List<Integer>>` per document) and merge once with existing `int[]` for that `rowId` (exponential growth if merging multiple calls); positions remain sorted ascending. Keep `postings` serializable format (`Map<String, Map<Integer, int[]>>`) and tokenize once per add.
2. Phrase matching: `containsPosition` uses `Arrays.binarySearch` (positions sorted) or two-pointer merge across terms; `matchesPhraseAt`/`matchesDocumentPhrase` two-pointer over sorted position arrays/lists; `evaluatePhrase` intersections via sorted sets; preserve phrase exact adjacency semantics and result ordering/no duplicates.
3. Fallback FTS predicate (`matchesActiveFts` / temporary index): when a full-text index exists, use its postings for candidate filtering instead of per-row tokenization where possible; otherwise cache per-row tokenized positions once per query/column/predicate group; avoid rebuilding temporary `InvertedIndex` for every query if table has an index (use adapter), and reuse tokenization across predicates on the same row.
4. Keep tokenizer/stemmer/language/stopword behavior and BM25/relevance scoring semantics unchanged; maintain serialized index compatibility (write/read int[] as before).
**Acceptance criteria:**
- Existing FTS index/tokenizer/phrase/relevance/query tests pass; phrase/AND/OR/NOT results and ordering identical to reference; serialized index reload produces same search results.
- New `FtsAddIsOFrequencyTest`: document with 20k occurrences of one term inserted into index: array-copy/element-write counter or calibrated ratio is O(k log k)/O(k), not O(k²); repeated add for same row merges correctly sorted.
- New `FtsPhraseIsOPLogPTest`: phrase query over posting list with thousands positions per term: position comparisons O(P log P) or O(P), not O(P²); `matches(Document, Phrase)` same result as naive reference.
**Test additions:**
- `FtsAddIsOFrequencyTest`, `FtsPhraseIsOPLogPTest` (`@Tag("query")` / `@Tag("storage")` as applicable).

---

### MASK-1 — Precompute masking policy branches and column lookups per result set

**Severity:** High
**Subsystem:** Security / Column Masking
**Files:** `diesel/security/column/MaskingPolicy.java`, `diesel/security/column/MaskingApplier.java`, `diesel/security/column/MaskingPolicyRegistry.java`
**Methods:** `MaskingApplier.apply`, `MaskingPolicy.apply`, `matches`, `resolve`, `rowValue`, `sameValue`
**Lines:** `MaskingApplier.java:37–56`; `MaskingPolicy.java:134–177` (plus constructor parsing 44–88)

**Pattern:**
```java
// MaskingApplier.apply: per result row
Map<String, Object> copy = new LinkedHashMap<>();
for (Map.Entry<?, ?> entry : source.entrySet()) copy.put(String.valueOf(entry.getKey()), entry.getValue());
for (String key : new ArrayList<>(copy.keySet())) {
    List<MaskingPolicy> policies = registry.policiesFor(table, unqualify(key));
    for (MaskingPolicy policy : policies) copy.put(key, policy.apply(copy, user));
    ...
}
// MaskingPolicy.matches/resolve: per policy branch per row
Matcher matcher = COMPARISON.matcher(condition);      // regex match per row
...
if (CURRENT_USER.matcher(value).matches()) ...       // regex per token
if (NUMBER.matcher(String.valueOf(left)).matches() && NUMBER.matcher(...).matches()) ... // per comparison
...
private Object rowValue(Map<String, Object> row, String columnName) {
    String expected = upper(unqualify(columnName));
    for (Map.Entry<String, Object> entry : row.entrySet()) { // scan whole row per operand
        if (expected.equals(upper(unqualify(entry.getKey())))) return entry.getValue();
    }
    return null;
}
```
**Complexity:** Per SELECT result with R rows, K output columns, P masking policies, B branches, row width K: `MaskingApplier` copies every row map even if no policy matches; per policy evaluation runs regex matches per branch/token (`COMPARISON`, `CURRENT_USER`, `NUMBER`), `sameValue` parses BigDecimal strings per comparison, and `rowValue` linearly scans all row entries per operand/replacement — O(R × K × P × B × K) worst case; wide masked tables become quadratic in columns.
**Root cause:** Policy expressions are stored as parsed branch strings but re-matched by regex on every branch/token per row; row column lookup is a linear `entrySet` scan; `MaskingApplier` looks up policies per key per row and copies rows even when unaffected.
**Required changes:**
1. At `MaskingPolicy` construction, compile each branch into a structured condition/replacement plan: parse comparison once into `Operand` kinds (`LITERAL`, `CURRENT_USER`, `COLUMN(name canonical normalized)`); parse `CURRENT_USER`/NULL/literal/quoted once; precompute numeric-ness/parseability of literal operands instead of regex per row. Keep expression text/API unchanged.
2. In `MaskingApplier.apply`: resolve `table` once (already done) and build a `Map<String, List<MaskingPolicy>> policiesByNormalizedColumn` for the output columns once per call/query; for each row, determine affected keys first; if none, add original row/reference without copying; if affected, build copy once (or `LinkedHashMap` copy only then), and apply policies using a per-row case-insensitive column lookup prepared once (or direct `row.get` with precomputed canonical key map from result row keys) instead of scanning `entrySet` per operand. Preserve policy evaluation order/column iteration order and chaining semantics when policies mask same row columns.
3. Precompute a per-policy `canonicalColumnLookup` map or resolve `rowValue` directly from the copied map using normalized key lookup (e.g. `TreeMap<>(CASE_INSENSITIVE_ORDER)` only if needed / cache key→actualKey per row shape); avoid per-operand uppercase/unqualify scans.
4. Keep numeric comparison semantics (`BigDecimal` compare for numeric strings, `=`/`<>`/`!=`, string equality), branch order, ELSE/default `***`, `current_user()`/`user` substitution, multi-policy behavior and projection/aliasing exactly; ensure masking applies after RLS and before result cache as existing call sites do.
**Acceptance criteria:**
- Existing masking policy tests pass (branch ordering, ELSE, DEFAULT_MASK, `current_user()`, numeric equivalent, case-insensitive column/key, multiple policies/columns, cached result re-masking).
- New `MaskingApplierIsOPolicyTimesRowsTest`: wide row (200 columns), 10 masking policies, 10k result rows: `rowValue` entrySet scans and regex branch matches per policy are 0/O(1) per branch (counters or instrumented helpers); unaffected rows not copied; work scales O(R × affected columns × branches), not O(R × K²); compare output to old reference implementation.
**Test additions:**
- `MaskingApplierIsOPolicyTimesRowsTest` (`@Tag("security")`).

---

### SEC-1 — Replace nested full-table scans and per-row system-table saves in RBAC

**Severity:** High
**Subsystem:** Security / RBAC
**Files:** `diesel/security/UserStore.java`, `diesel/security/Authorizer.java`, `diesel/security/PrivilegeCache.java`, `diesel/Database.java`
**Methods:** `UserStore.rolesOfUser`, `privilegesOfRole`, `findUser`, `findRole`, `grantPrivilege`, `revokePrivilege`, `deleteUser`, `deleteRole`; `Authorizer.getCachedPrivileges`, `PrivilegeCache.hasAnyColumnPrivilege`; `Database.SystemTableBackend.readAll/appendRow/updateRow/deleteRow`
**Lines:** `UserStore.java:240–265` (deleteUser/deleteRole), `337–347` (findRole), `360–393` (findUser/rolesOfUser), `503–520` (privilegesOfRole), `440–485` (grant/revoke scans); `Authorizer.java:120–160`; `PrivilegeCache.java:85–91`; `Database.java:6440–6510` (SystemTableBackend)

**Pattern:**
```java
// UserStore.rolesOfUser: scan grants, and for each matching grant re-read ALL roles
for (Map<String, Object> grant : backend.readAll(USER_ROLES)) {
    if (!userId.equals(grant.get("USER_ID"))) continue;
    for (Map<String, Object> roleRow : backend.readAll(ROLES)) { // full table copy per grant
        if (roleId.equals(roleRow.get("ID"))) { roles.add(roleFromRow(roleRow)); break; }
    }
}
// UserStore.deleteRole
for (Map<String, Object> row : new ArrayList<>(backend.readAll(PRIVILEGES))) {
    if (roleId.equals(row.get("ROLE_ID")))
        backend.deleteRow(PRIVILEGES, String.valueOf(row.get("ID"))); // scan+save whole table per row
}
// Authorizer.getCachedPrivileges -> for each role: privilegesOfRole(role) -> full findRole + PRIVILEGES scan
// PrivilegeCache.hasAnyColumnPrivilege
String prefix = action.name() + "|" + normalizeTableName(tableName) + "|";
return grantedPrivileges.stream().anyMatch(entry -> entry.startsWith(prefix)); // O(P) per query
// Database.SystemTableBackend.updateRow/deleteRow
List<Map<String,Object>> current = table.getRows();
for (int i = 0; i < current.size(); i++) { if (Objects.equals(id, ...)) { ...; table.saveToFile(tableName); return; } }
```
**Complexity:** `rolesOfUser`: O(U + G × R) full table reads/scans (G = user grants, R = roles); `privilegesOfRole`: O(R + P); Authorizer cache rebuild on every new session/grant bump does this per role; `deleteUser/deleteRole`: each matching grant/privilege row invokes `SystemTableBackend.deleteRow` which re-reads `getRows()` and rewrites/saves the entire table file => O(M × N) (potentially O(N²)) per delete; `SystemTableBackend.updateRow/deleteRow` per call scans rows linearly and saves; `PrivilegeCache.hasAnyColumnPrivilege` streams all granted privileges per `Authorizer.check` (every query), O(P) per query. Also `appendRow` saves full table per row for some admin operations.
**Root cause:** System tables are treated as small flat lists and read/rewritten per lookup; no snapshot maps/indices, no batch backend operations, and PrivilegeCache stores only flat strings rather than per-action/table prefix indexes.
**Required changes:**
1. Add single-pass snapshot helpers in `UserStore`: read each needed table once per operation into `Map<String, rowById>`, group maps (`userId→grants`, `roleId→privileges`, name→id) and derive roles/privileges without nested `readAll`; or cache snapshots keyed by `UserStore` change counter (invalidate on every mutation and backend change; `getChangeCounter()` already exists for external versioning). `findUser/findRole/grantPrivilege/revokePrivilege` use these maps; avoid `decodeColumns(...).stream().sorted()` allocations inside scan loops where possible (compare canonical encoded columns directly or cache decode).
2. Extend `UserStoreBackend` with batch operations (`deleteRows(table, Collection<String> ids)`, `updateRows`, `appendRows`) and implement batch in `SystemTableBackend`/`AuditTableBackend`; `deleteUser/deleteRole` collect matching IDs once and call batch delete once (or perform a single pass mutation + save once). SystemTableBackend single-row update/delete should look up by ID using `Table.findRowsByValue("ID", id)` / index or a single scan, not full `getRows()` copy per call, and avoid `saveToFile` per row inside batch loops.
3. `PrivilegeCache`: in addition to `Set<String> grantedPrivileges`, store per-action/per-table indexes (e.g. `Map<String, Set<String>>` or `Set<String>` table keys + `Set<String>` column prefixes keyed by `ACTION|TABLE`), so `hasAnyColumnPrivilege` is O(1) without streaming the whole privilege set; preserve `hasPrivilege`, database-wide `ACTION|`/`ACTION|*`, wildcard legacy semantics and case normalization. `Authorizer.getCachedPrivileges` can build the cache from one UserStore snapshot call per role; still rebuild on version bump.
4. Keep authorization decisions/order identical (must-change-password, ADMIN, active role, column privileges). Ensure direct backend mutations bump version/invalidate snapshots (tests may use mock backend; define invalidation contract). Batch saves should maintain persistence and rollback expectations for admin statements.
**Acceptance criteria:**
- Existing user/role/grant/revoke/RLS-authorization/session tests pass; admin UI/UserStore tests green; authorization behavior/errors unchanged.
- New `UserStoreLookupIsOSnapshotTest`: 1k users/roles/grants: `rolesOfUser`/`privilegesOfRole` read each table O(1) times (not per grant), work scales linearly with rows; `deleteRole` with 500 privileges performs ≤ 2 table saves/one batch delete (counter), not 500 scans/saves.
- New `PrivilegeCacheColumnCheckIsO1Test`: 10k column grants: `hasAnyColumnPrivilege` per query O(1)/does not stream set; result identical for table-wide, column, database-wide, wildcard, ADMIN.
**Test additions:**
- `UserStoreLookupIsOSnapshotTest`, `PrivilegeCacheColumnCheckIsO1Test`, `SystemTableBatchDeleteTest` (`@Tag("security")` / `@Tag("network")` for server paths).

---

### SEC-2 — Make audit system-table deletion and lookup non-quadratic

**Severity:** Medium
**Subsystem:** Security / Audit & System Tables
**Files:** `diesel/Database.java`, `diesel/security/AuditLogger.java`
**Methods:** `Database.AuditTableBackend.deleteRows`, `AuditTableBackend.readAll`, `AuditTableBackend.appendBatch`, `Database.SystemTableBackend.updateRow/deleteRow`, `AuditLogger.runRetention`
**Lines:** `Database.java:6414–6452` (`AuditTableBackend`), `6440–6510` (`SystemTableBackend`), `8490–8560` (system slot/table row loops); `AuditLogger.java:300–330` (`runRetention`)

**Pattern:**
```java
// AuditTableBackend.deleteRows
List<Map<String, Object>> current = table.getRows();       // full copy
for (int i = current.size() - 1; i >= 0; i--) {
    if (ids.contains(String.valueOf(current.get(i).get("ID")))) { // ids is ArrayList -> O(E)
        table.removeRow(i);                                  // ArrayList.remove + rowLocks tail loop O(R)
    }
}
table.saveToFile(AUDIT);
// AuditLogger.runRetention reads ALL rows, builds ids ArrayList, calls backend.deleteRows(ids)
```
**Complexity:** `AuditTableBackend.deleteRows`: O(R × E) `ids.contains` (E expired IDs, R audit rows) plus each `table.removeRow(i)` shifts `rows`/`storage` and clears `rowLocks` tail O(R) for every removed row => O(E × R) / O(R²) when many rows expire; `table.saveToFile` writes whole table after deletions (one write, but cost O(R)). `AuditTableBackend.readAll`/`getRows` copies all rows; `AuditLogger.runRetention` scans all rows to find expired (linear, expected) but builds an `ArrayList` of IDs. `SystemTableBackend.updateRow/deleteRow` linear scan + `saveToFile` per operation (also see `SEC-1`), and slot/system table removal loops in `Database` call `removeRow` on found row (single removal O(N) tail lock clear).
**Root cause:** Deletion loops use a linear `List.contains` membership test and physical head/middle `removeRow` per deleted row instead of a hash set and batch deletion/compaction; system table backends have no batch/keyed operations.
**Required changes:**
1. In `AuditTableBackend.deleteRows`: build `HashSet<String> expiredIds = new HashSet<>(ids)`; iterate `current`/row mirror and either mark rows for deletion via a single batch pass or remove indexes descending after collecting matching indexes, then compact/storage replace once; avoid `removeRow` per match (or add `Table.removeRows(Collection<Integer>)` that removes descending/compacts once and clears row lock map once). Save once; if using markDeleted+compact ensure audit table MVCC/visibility unaffected.
2. `AuditTableBackend.readAll`/`runRetention`: avoid unnecessary full copies where possible (use snapshot/row mirror), and let backend prune with a predicate/batch API instead of materializing ID list; preserve archive format/cutoff logic and statistics.
3. `SystemTableBackend`: reuse batch/keyed lookup from `SEC-1`; single-row update/delete locate by ID without `getRows()` copy (table index/PK or single scan) and save once; add batch delete/update support.
4. Audit retention should remain O(R + E) time and one table save; no `ids.contains` list scans.
**Acceptance criteria:**
- Existing audit/retention/archive/system-table tests pass; retained/archived rows, cutoff boundary and archive file content identical.
- New `AuditRetentionDeleteIsONTest`: 20k audit rows, 5k expired IDs; membership/removal counter shows O(R + E) (HashSet + batch remove), not O(R×E)/O(R²); `saveToFile` called once; row count/remaining rows match reference.
- Add regression for system table single-row update/delete save count/lookup path if changed.
**Test additions:**
- `AuditRetentionDeleteIsONTest` (`@Tag("security")` / `@Tag("query-full")`).

---

### MV-1 — Index the materialized-view delta journal and stop reshaping the view per refresh

**Severity:** High
**Subsystem:** Materialized Views
**Files:** `diesel/materializedview/MaterializedViewDeltaJournal.java`, `diesel/materializedview/QueryRewriter.java`, `diesel/IncrementalRefresher.java`, `diesel/Database.java`
**Methods:** `MaterializedViewDeltaJournal.pending`, `hasPending`, `latestSeq`, `append`, `prune`; `QueryRewriter.rewrite`; `Database.isMaterializedViewUsable`, `recordMaterializedViewDeltas`; `IncrementalRefresher.refresh`
**Lines:** `MaterializedViewDeltaJournal.java:100–200` (append/pending/hasPending/latestSeq/prune); `QueryRewriter.java:39–90`; `Database.java:4016–4020` (isMaterializedViewUsable), `5034–5105` (record deltas); `IncrementalRefresher.java:48–115`

**Pattern:**
```java
// MaterializedViewDeltaJournal.pending: scans every record for every view check/refresh
public synchronized List<Record> pending(Set<String> sourceTables, long afterSeq) {
    for (Record record : records) {
        if (record.getSeq() > afterSeq && sourceTables.contains(record.getTable().toUpperCase(...))) result.add(record);
    }
}
public synchronized boolean hasPending(...) { return !pending(...).isEmpty(); } // allocates + scans all
public synchronized long latestSeq(...) { for (Record record : records) ... }  // scans all
// QueryRewriter.rewrite: for each view -> usable.test -> hasPending scan
// IncrementalRefresher.refresh
List<Record> pending = journal.pending(...); // scan
...
if (!insertsOnly) {
    List<Map<String, Object>> currentRows = viewTable.rowMirror();
    for (int i = 0; i < currentRows.size(); i++) { indexByKey.putIfAbsent(key(row, viewColumns), i); } // full view scan
}
...
long cursor = journal.latestSeq(definition.getSourceTables()); // scans journal again
// Database.recordMaterializedViewDeltas
for (Integer rowIndex : entry.getValue()) journal.append(...); // one serialize + disk append per row
```
**Complexity:** Every SELECT through `QueryRewriter.rewrite` loops all views and calls `isMaterializedViewUsable` → `hasPending` → `pending` scans all journal records and allocates a list: O(Queries × Views × JournalRecords). Each incremental refresh scans journal at least twice (`pending` + `latestSeq`), and non-insert-only refresh scans all view rows to rebuild `indexByKey` O(ViewRows); commits append each modified row separately (serialize + open/write/close file per row).
**Root cause:** The delta journal is stored as one flat `List<Record>` and scanned linearly for every lookup; `pending` allocates even for boolean checks; `latestSeq` rescans; incremental refresher rebuilds the view key index from scratch on every update/delete delta; per-row appends perform per-row file serialization/write.
**Required changes:**
1. Index journal records by table and sequence: maintain per-table ordered structures (`NavigableMap<Long, List<Record>>` or `Map<String, ArrayDeque<Record>>` sorted by global sequence) plus per-table `lastSeq`; `pending(sourceTables, afterSeq)` collects only records with seq > afterSeq from each listed table (merge sorted, cap/iterate); `hasPending` checks tails without allocating; `latestSeq` returns max cached per-table lastSeq O(|tables|); `prune(safeSeq)` removes prefixes per table and persists once; maintain persisted append format load compatibility. Keep `records`/order semantics for tests if exposed.
2. Batch journal appends: add `appendBatch(Collection<Record>)`; `Database.recordMaterializedViewDeltas` collects all records for a commit (modified/deleted rows across watched tables) and writes once (serialize all rows into one `StringBuilder`/byte buffer, single file append); `recordAutoCommitDeltas` similarly batches inserted tail rows. Keep durability/logging errors behavior.
3. `QueryRewriter`: cache normalized SQL / eligibility metadata on `MaterializedViewDefinition` (invalidate when definition SQL changes) or precompute per definition at registration; avoid re-normalizing `definition.getSelectSql()` and SQL parsing per view per query; `usable.test` uses O(tables) indexed `hasPending`; only iterate views whose source table matches the query's parsed source table (index views by source table).
4. `IncrementalRefresher.refresh`: avoid full `viewTable.rowMirror()` scan per refresh: locate affected rows by key via view primary key/unique index or maintain a key→rowIndex map between refreshes (updated after `applyMvDelta` / view replacement; invalidate if view changed externally). If index map must be built, build once per view and update incrementally, or use `findRowsByValue` for the changed keys. Also reuse the same pending record list for cursor/latestSeq (don't rescan journal after applying); set lastRefreshCsn from max seq of processed records rather than `latestSeq` full scan. Preserve concurrent refresh shadow logic and delta semantics for insert/update/delete, compaction/`applyMvDelta` alignment.
5. `MaterializedViewDeltaJournal.prune` rewritten file persists all records: keep as-is but avoid quadratic string concat in rebuild (`StringBuilder` already) and call only when needed; optional incremental file rewrite not required.
**Acceptance criteria:**
- Existing materialized view tests pass (create/refresh/rules ON COMMIT/EVERY/manual/concurrent, deltas insert/update/delete, fallback full refresh, journal persistence/reload/prune).
- New `MaterializedViewJournalLookupIsOChangedTest`: 20k journal records across 3 tables, 5 views, repeated SELECT usability checks and `hasPending`/`latestSeq`: record visits/allocation O(number of source tables + changed tail), not O(all records); `pending` returns only > cursor and matching tables.
- New `IncrementalRefreshDoesNotScanFullViewTest`: 50k-row view, 1 changed row refresh: no full `rowMirror`/view scan (counter) when key index/cache available; result/state identical; batch commit appends all rows in one write (`append` file-open counter O(commits), not rows).
**Test additions:**
- `MaterializedViewJournalLookupIsOChangedTest`, `IncrementalRefreshDoesNotScanFullViewTest` (`@Tag("query-full")` / `@Tag("storage")`).

---

### OPT-1 — Make PlanFeedbackStore eviction and runtime history trimming non-quadratic

**Severity:** Medium
**Subsystem:** Optimizer / Observability
**Files:** `diesel/optimizer/PlanFeedbackStore.java`, `diesel/optimizer/RuntimeStatisticsCollector.java`, `diesel/Table.java`
**Methods:** `PlanFeedbackStore.learn`, `prune`, `flush`; `RuntimeStatisticsCollector.persist`; `Table.removeRow`
**Lines:** `PlanFeedbackStore.java:65–95` (learn), `196–240` (prune/flush); `RuntimeStatisticsCollector.java:114–133` (persist/removeRow(0) loop); `Table.java:3419–3445` (removeRow)

**Pattern:**
```java
// PlanFeedbackStore.learn calls prune(now) after every instrumented SELECT
private void prune(long now) {
    for (Key key : entries.keySet()) if (entries.get(key).expired(now, decayDays)) expired.add(key);
    for (Key key : expired) entries.remove(key);
    while (entries.size() > max) {
        Key oldest = null;
        for (Key key : entries.keySet()) {               // O(E) scan per eviction
            if (oldest == null || entries.get(key).recordedAtMillis()
                    < entries.get(oldest).recordedAtMillis()) oldest = key;
        }
        entries.remove(oldest);                           // K evictions => O(K * E)
    }
}
// RuntimeStatisticsCollector.persist
while (maxRows > 0 && history.getLiveRowCount() > maxRows) {
    history.removeRow(0);                                // rows.remove(0) + rowLocks tail loop O(H) each
}
```
**Complexity:** `PlanFeedbackStore.prune` (called on every SELECT when plan feedback enabled, and per `RuntimeStatisticsCollector.process`/EXPLAIN ANALYZE) scans all E entries for expiry per call and evicts excess entries with a full E scan per removed entry => O(E + K×E) per learn, worst O(E²) when shrinking below max; `RuntimeStatisticsCollector.persist` calls `Table.removeRow(0)` S times, each O(H) `ArrayList.remove(0)` plus O(H) `rowLocks` tail cleanup => O(S×H) per samples batch (history default max rows can be large); `flush` rewrites all entries rows on EXPLAIN ANALYZE/close.
**Root cause:** Bounded maps are pruned by linear min-search per eviction; history trimming uses head physical removal in a loop instead of a batch trim.
**Required changes:**
1. Replace `entries` eviction with a structure supporting O(log E) or O(1) oldest/expired removal: e.g. `LinkedHashMap` insertion-order is insufficient because a key can be updated (`learn` puts same key with new timestamp), so use a `PriorityQueue<(recordedAt, Key)>` with lazy stale-entry deletion plus `ConcurrentHashMap`/synchronized map, or a `TreeMap<Long, Set<Key>>`/`NavigableMap` keyed by timestamp; or collect retained entries in one O(E log E) pass if max exceeded (at least not O(K×E)). Track expiry lazily on lookup/learn with heap; avoid full-key scan on every SELECT (prune only when size > max or periodic). Ensure thread safety (`learn` may be called from concurrent queries; `entries` currently ConcurrentHashMap; added structures synchronized or ConcurrentSkipListMap).
2. `RuntimeStatisticsCollector.persist`: trim history in one batch: compute `excess = history.getLiveRowCount() - maxRows` (if > 0), remove the first `excess` rows with a single `Table.removeLeadingRows(excess)`/`trimHistory(excess)` that uses one `subList(0,excess).clear()`/arraycopy and clears rowLocks for shifted range once, storage setRows or mark tombstone+compact once; append samples using batch/compact rows; ensure history row count after trim == maxRows. `Table.removeRow` tail `rowLocks` cleanup can be optimized to clear only keys >= index without scanning full tail? At minimum batch trim avoids repeated calls; preserve `removeRow` semantics for other callers.
3. `PlanFeedbackStore.flush` (EXPLAIN ANALYZE/close) rebuilding all rows: keep behavior but avoid per-row maps? Use current `toRow` and one replace/save; optionally throttle or only flush on explicit/close if semantics allowed — do not break tests expecting EXPLAIN ANALYZE persisted feedback.
4. Preserve feedback key/factor/decay/max semantics, history table columns/reset and statistics output.
**Acceptance criteria:**
- Existing optimizer/plan-feedback/runtime-stats tests pass; eviction retains exactly the newest `max` by `recordedAtMillis`, expired entries dropped, correction factors unchanged; history trims to configured max while preserving most recent samples.
- New `PlanFeedbackPruneIsOLogETest`: max entries small (e.g. 10) and E=1000 with learn loop: eviction scans/steps O(E log E) or O(K log E), not O(K×E); verify retained set equals reference.
- New `RuntimeStatsHistoryTrimIsOBatchTest`: persist 10k samples with `maxRows=100`: `Table.removeRow`/head-removal counter is 1 batch trim (not thousands) and work O(H) per persist; remaining rows match reference last 100.
**Test additions:**
- `PlanFeedbackPruneIsOLogETest`, `RuntimeStatsHistoryTrimIsOBatchTest` (`@Tag("query")` / `@Tag("perf")` if config).

---

### PART-1 — Route partitioned rows without scanning all partitions per row

**Severity:** Medium
**Subsystem:** Partitioning
**Files:** `diesel/partition/PartitionManager.java`, `diesel/partition/Subpartition.java`, `diesel/partition/HashPartition.java`, `diesel/partition/ListPartition.java`, `diesel/partition/RangePartition.java`, `diesel/executor/parallel/PartitionAwareParallelScan.java`
**Methods:** `PartitionManager.findPartition`, `routeInsert`; `Subpartition.findSubpartition`/`findPartition`; `PartitionAwareParallelScan.resolvePartition`, `scan`
**Lines:** `PartitionManager.java:74–112`; `Subpartition.java:69–80`; `PartitionAwareParallelScan.java:59–68`, `118–137`

**Pattern:**
```java
// PartitionManager.findPartition
Object partitionValue = rowValues.get(partitionColumn);
for (Partition partition : partitions) {             // every partition per row
    if (partition.containsValue(partitionValue)) return partition;
}
// PartitionAwareParallelScan.resolvePartition
for (Map.Entry<String, Object> entry : row.entrySet()) { // O(columns) per row
    if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(column)) { value = entry.getValue(); break; }
}
Map<String, Object> keyed = new HashMap<>();         // allocation per row
keyed.put(column, value);
return manager.findPartition(keyed);
```
**Complexity:** Insert routing (`routeInsert`/`findPartition`) is O(R × P) where R rows routed and P partitions (each partition check may be range compare/list set/hash modulo; `HashPartition.containsValue` recomputes modulo for every partition); `PartitionAwareParallelScan.resolvePartition` adds O(R × C) row column scan + one `HashMap` allocation per row. For partitioned bulk insert or parallel scan with many partitions this is quadratic in P/R.
**Root cause:** Partition selection linearly scans the partition list for every row and rebuilds a row map/looks up column name each time; partitions are immutable-ish value tests that could be indexed.
**Required changes:**
1. Build routing indexes in `PartitionManager` (rebuilt whenever partitions/subpartitions are added/removed/reordered; add a version/rebuild hook): LIST → `Map<Object, Partition>` for first-match semantics (preserve overlapping lists first-wins by iterating partitions once into `putIfAbsent`; null values handled as ListPartition does until default), HASH → direct `HashPartition.getPartitionForValue(value, totalPartitions)`/array/map `partitionNumber→Partition` O(1), RANGE → sorted bounds array/binary search over inclusive lower/exclusive upper (respect null bounds/Comparators/ClassCastException behavior), default partition separate. Provide `findPartitionValue(Object value)` API; `findPartition(Map)` extracts value and delegates.
2. `Subpartition.findPartition`/`findSubpartition` use the same indexed structure or delegate to child PartitionManager routing.
3. `PartitionAwareParallelScan.resolvePartition`: resolve the partition column's actual row key once per table/scan (case-insensitive map/precomputed key), read `row.get(columnKey)` directly (fallback only if absent), and call `findPartitionValue(value)`; no `HashMap` allocation per row, no entrySet scan. Preserve null/default/error behavior.
4. Ensure dynamic partition operations (`ALTER TABLE ADD/DROP/EXCHANGE PARTITION`, partition manager refcounts) invalidate/rebuild routing indexes; preserve `getPartitions()` list order/semantics.
**Acceptance criteria:**
- Existing partition/pruning/exchange/parallel scan tests pass; routing results identical to old linear scan for overlapping LIST entries, nulls, hash `Math.abs(hashCode()) % P` edge cases (including `Integer.MIN_VALUE` behavior matching old formula), range gaps/boundaries/default, subpartitions.
- New `PartitionRoutingIsO1Test`: 10k rows routed into 1k LIST/HASH/RANGE partitions: `containsValue`/partition probe counter O(1) per row (or O(log P) range), not O(P); parallel scan has zero row-entrySet scans/HashMap allocations per row; ratio test.
**Test additions:**
- `PartitionRoutingIsO1Test`, `PartitionAwareParallelScanUsesDirectColumnTest` (`@Tag("query")` / `@Tag("storage")`).

---

### FUNC-1 — Index `FunctionRegistry` by name and stop recompiling inlining patterns per parameter

**Severity:** Medium
**Subsystem:** Functions
**Files:** `diesel/function/FunctionRegistry.java`, `diesel/function/FunctionInliningRewriter.java`
**Methods:** `FunctionRegistry.hasFunction`, `resolve`, `remove`, `register`, `clear`; `FunctionInliningRewriter.renderExpression`
**Lines:** `FunctionRegistry.java:12–74`; `FunctionInliningRewriter.java:35–47`

**Pattern:**
```java
// FunctionRegistry.hasFunction: scans every function/overload
if (functions.values().stream().flatMap(List::stream)
        .anyMatch(fn -> SqlFunction.nameKey(fn.getName()).equals(key))) return true;
// resolve fallback: nested loops over all functions * overloads
for (List<SqlFunction> overloads : functions.values()) {
    for (SqlFunction candidate : overloads) {
        if (!SqlFunction.nameKey(candidate.getName()).equals(...) || !isCompatible(...)) continue;
        ...
    }
}
// FunctionInliningRewriter.renderExpression
for (int i = 0; i < names.size(); i++) {
    Matcher identifier = Pattern.compile("\\b" + Pattern.quote(names.get(i)) + "\\b",
            Pattern.CASE_INSENSITIVE).matcher(expression);   // compile per parameter
    expression = identifier.replaceAll(Matcher.quoteReplacement(replacement)); // full-body scan per param
}
```
**Complexity:** `hasFunction`/`resolve`/`remove` are O(F × O) per call (F distinct signatures/entries, O overloads per name) and run from `QueryParser`/function-call resolution on query parsing; `renderExpression` is O(P × L × regex)` per inline substitution (P parameters, L body length) and allocates a `Pattern` per parameter per call; inlining may be re-evaluated per query/parse. When many user functions/overloads exist, lookup/parse work becomes quadratic in registry size.
**Root cause:** `FunctionRegistry` keys `functions` by full signature (`SqlFunction.key`) and asks name-key questions by scanning all entries; inlining builds regexes per parameter on every call instead of precomputing or single-pass token substitution.
**Required changes:**
1. Add `ConcurrentHashMap<String, List<SqlFunction>> byNameKey` (normalized name → overloads) maintained atomically by `register`/`remove`/`clear`/`markDropped` (use `compute` and immutable `List.copyOf`); `hasFunction` = `byNameKey.containsKey(key)` or droppedNames; `resolve` first exact signature map, then `byNameKey.get(nameKey)` compatibility check over overloads; `remove` uses exact key then name index; handle concurrent registration/removal snapshot semantics.
2. `FunctionInliningRewriter.renderExpression`: precompute one `Pattern` per parameter in `SqlFunction`/reWriter cache keyed by parameter-name list, or parse expression identifiers once and replace matching parameter tokens in a single `StringBuilder` pass (respect quoted strings/case-insensitivity, don't replace parameter names inside literals; preserve existing replacement/quoting behavior and substitution ordering). Cache per-function compiled pattern set/body if immutable.
3. Ensure SQL function name normalization (`SqlFunction.nameKey`/quoted identifiers) and overload resolution order/errors identical; update `getAllFunctions`/`getDroppedNames` semantics.
**Acceptance criteria:**
- Existing function/overload/inlining/table-function tests pass; overload resolution picks the same function and errors for ambiguous/missing/type-mismatch cases.
- New `FunctionRegistryLookupIsOOverloadsTest`: 5k functions/overloads: `hasFunction`/`resolve` does not stream all functions (probe/counter O(1) name lookup + matching overloads); register/remove maintain name index consistently under repeated operations.
- New `FunctionInliningSinglePassTest`: function with 50 params and long body: pattern compile count 0 after warmup and single body scan per render; output identical to reference.
**Test additions:**
- `FunctionRegistryLookupIsOOverloadsTest`, `FunctionInliningSinglePassTest` (`@Tag("query")`).

---

### TVF-1 — Build table-returning function result rows without rescanning every source entry

**Severity:** Medium
**Subsystem:** Functions / Table-returning functions
**Files:** `diesel/function/TableReturningFunction.java`
**Method:** `buildTable` (lines 100–125); caller `materialize`
**Lines:** `TableReturningFunction.java:100–125`; `evaluateBody` ~127–160

**Pattern:**
```java
for (Map<String, Object> source : rows) {
    Map<String, Object> row = new LinkedHashMap<>();
    for (SqlFunction.ReturnColumn column : returnColumns) {
        Object value = source.get(column.name());
        for (Map.Entry<String, Object> entry : source.entrySet()) { // always runs, even if exact hit
            if (entry.getKey().equalsIgnoreCase(column.name())) {
                value = entry.getValue();
                break;
            }
        }
        row.put(column.name(), FunctionTypes.coerce(value, column.type()));
    }
    table.addRow(row);
}
```
**Complexity:** Per result row × return column × source row entries: O(R × C × E) (C = return columns, E = source map size; `evaluateBody` builds sources with exact column names, so the inner scan is pure overhead) — quadratic when columns grow; also one `LinkedHashMap` per row + per-cell type coercion; `table.addRow` per row on clustered/indexed table inherits `TABLE-1`/`BULK-1` issues.
**Root cause:** The exact `source.get(column.name())` result is ignored and unconditionally overridden by a case-insensitive linear `entrySet` scan; row construction is per-column map-based instead of positional/precomputed.
**Required changes:**
1. Resolve each return column's value with O(1): use `source.get(name)` first and only fall back to a case-insensitive lookup if absent; for multiple return columns, build a lower/case-insensitive lookup map once per source row (or once per table result if column casing known) instead of scanning `entrySet` per column. If `evaluateBody` guarantees exact return-column names, document and skip fallback in that path; keep public API accepting Maps with arbitrary casing correct.
2. Precompute `List<ReturnColumn>` metadata/type coercion plans; build output `LinkedHashMap` with capacity; use batch insert path into result `Table` (or `addRow` once per batch with indexes deferred) to avoid per-row clustered/index rekey; preserve result table schema/column order/types and row values.
3. `evaluateBody`: avoid unnecessary per-row re-parsing/string keys already cached; ensure `String.valueOf(row.values())` duplicate signature for UNION distinct uses a stable canonical representation; no semantic change to UNION ALL/distinct.
**Acceptance criteria:**
- Existing table-returning function tests pass (column order/types, UNION ALL/distinct, coercion, missing/extra case-varied fields).
- New `TableFunctionMaterializationIsOColumnsTest`: 100 return columns × 10k source rows: `entrySet` iteration counter is 0 per output column (or O(rows) total for missing-key fallback only); work scales O(R × C) not O(R × C × E); clustered target insertion uses bulk path (no per-row `updateIndicesAfterInsert` quadratic).
**Test additions:**
- `TableFunctionMaterializationIsOColumnsTest` (`@Tag("query")`).

---

## 8. Cross-cutting Recommendations and Suggested Order

### 8.1 Common engineering guidance

1. **One prompt per branch/PR.** Keep each change reviewable and vertical: code + tests + TIA/tag mappings + `PROMPT_STATUS.md` note. Do not mix unrelated prompts in one commit unless explicitly requested.
2. **Prefer deterministic complexity proofs in tests.** Use operation counters/call counters/reflection-isolated probes or calibrated ratio bounds rather than fragile absolute wall-clock assertions. Where a wall bound is used, follow existing repo patterns (`@Isolated`, best-of-N with warmup, generous bounds, `@Tag("large")`/`@Tag("perf")` as needed).
3. **Preserve semantics first.** For each prompt check MVCC visibility/commit/rollback, WAL/recovery, savepoints, transaction rollback of DML, trigger/RLS/FK/CHECK order, CASE_INSENSITIVE collations, type coercion/errors, and storage format compatibility. Do not trade correctness for an easy linear bound.
4. **Mapping and profile gates.** Add `scripts/tia-mapping.txt` lines for any new `diesel/*.java` file; add `scripts/tag-mapping.tsv` entries for new test classes; run `make compile` + targeted tests, then the profile test depth required by `AGENTS.md`. Storage-format prompts run `make test-storage-<format>` / `make all-tests-all-storages` where applicable; query-path prompts run `make test` + `make timing-quick`; prompts mentioning JOIN/hash join/performance run `make check-profile` (unless no `ProfileMain` is available, per `AGENTS.md`).
5. **Docs/config updates.** Config keys retained with changed semantics (`adaptive.join.hash.threshold`) must update `config.properties`/Javadoc explanations; new config keys (e.g. bulk row batch size if added) must be documented in `config.properties` and `ConfigLoader` tests.
6. **Avoid chasing inherent complexity.** Do not rewrite:
   - nested-loop joins for genuinely non-equi/CROSS joins,
   - the bounded `JoinOrderEnumerator` DP (`MAX_TABLES = 8`),
   - recursive-descent expression/SQL parsing into a new parser unless a prompt explicitly requires a parse-time optimization,
   - single O(N) statement row materializations (`getRows`/`getLiveRows` once per query) or O(N) scans that are already asymptotically required by reading all rows.

### 8.2 Suggested implementation phases

**Phase 0 — Critical regressions and hot-path wins (do first):**

1. `Buffer-9` (restore O(1) LRU eviction; remove duplicate ArrayDeque).
2. `JOIN-1` (stop forcing equality joins above 10k into nested loop).
3. `TABLE-1` (deleted-count O(1), remove compact-on-insert, bulk suffix shift API) + `Avro-20` (Avro deleted count).
4. `CSV-8` / `CSV-9` (linear line splitting and incremental quote state).
5. `BULK-1` + `PERSIST-1` (bulk loader path and batch persistence).
6. `COND-1`, `COND-2`, `IN-1`, `WIN-1`.
7. The 7 Avro carry-overs (`Avro-5/6/7/8/16/17/18`).

**Phase 1 — Storage/index structures:**

8. `BTree-1`, `BTree-2`, `UPSERT-1`, `Avro-21`, `Avro-22`, `Avro-23`, `JSONL-12`, `JSONL-13`.

**Phase 2 — Query/DML/parse consistency:**

9. `VIEW-1`, `FK-1`, `PREP-1`, `MARKER-1`, `SUBQ-1`, `PARSE-1`, `PARSE-2`.

**Phase 3 — Transactions/persistence/features:**

10. `SAVEPOINT-1`, `LOCK-1`, `LOCK-2`, `TX-2`, `UNDO-1`, `ALTER-1`.
11. `REPL-1`, `REPL-2`, `REPL-3`, `TRIG-1`, `JSONB-1`, `FTS-1`, `MASK-1`, `SEC-1`, `SEC-2`, `MV-1`, `OPT-1`, `PART-1`, `FUNC-1`, `TVF-1`.

### 8.3 Dependencies and notes

- `TABLE-1`'s `Index.shiftRowIndexes` API is reused by `BTree-1` and `Avro-21`/`Avro-22`; implement the interface first (or keep method default so implementations compile independently). `BULK-1` depends on a bulk table session; `PERSIST-1` is independent of table indexing (do not conflate persistence with row layout).
- `COND-1`/`COND-2`/`IN-1` share a per-query condition-evaluation context; implement a small `ConditionEvalContext` (prepared patterns, resolved JSON paths, typed IN sets, JsonParserConfig/collations) once and wire `UpdateQuery`/`DeleteQuery`/`SelectQuery`/`ViewConditionEvaluator` to it. This avoids four separate caches and preserves behavior for plan-cached `Condition` objects.
- `SEC-1`'s batch backend operations are reused by `SEC-2`; implement `UserStoreBackend` batch methods first, then audit/system table backends. Keep `UserStore.changeCounter` invalidation coordinated with `Authorizer`/`PrivilegeCache`.
- `LOCK-1` mode counts/maps feed `LOCK-2` wait-for edge generation; implement `LOCK-1` first. `REPL-1` can reuse `WALManager`'s first-pass `lsnToSegment`/`readAllCached`/`readRange` APIs.
- All carry-over Avro prompts are independent and can run in parallel with Phase 0/1.
- After each batch, run focused tests (`make test-one` or profile-scoped Maven), then one full batch gate; do not re-run the whole fast suite after each individual fix (see `AGENTS.md` batching guidance).

