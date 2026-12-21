| 75 | P5-075 | Parquet: ParquetMigrationTool + миграционный план (закрытие Roadmap_Parquet_Stage1.md) | 12b | HIGH | — |
| 76 | P6-001 | Disk-spill framework: sort, hash-агрегация, GROUP BY | 13 | HIGH | S/B |
| 77 | P6-002 | OFFSET без LIMIT: потоковая пагинация + keyset pagination | 13 | HIGH | S/B |
| 78 | P6-003 | Серверные курсоры и chunked fetch больших результатов | 13 | HIGH | S |
| 79 | P6-004 | Менеджер idle-сессий: keepalive, eviction, лимиты соединений | 13 | HIGH | S |
| 80 | P6-005 | Fail-fast валидация конфигурации на старте | 13 | HIGH | S |
| 81 | P6-006 | Graceful shutdown: drain + checkpoint + fsync | 13 | HIGH | S |
| 82 | P6-007 | Автовакуум-демон: bloat control | 14 | HIGH | S/B |
| 83 | P6-008 | Валидация WAL-сегментов при recovery | 14 | HIGH | S |
| 84 | P6-009 | Автоматический checkpoint по объему WAL и времени | 14 | HIGH | S |
| 85 | P6-010 | Автоматический restore-drill (проверка бэкапов) | 14 | HIGH | S |
| 86 | P6-011 | Statement/transaction timeout enforcement | 14 | HIGH | S |
| 87 | P6-012 | Отмена запросов по протоколу (Cancel API) | 14 | HIGH | S |
| 88 | P6-013 | Наблюдаемость блокировок: pg_locks-подобный обзор | 15 | HIGH | S |
| 89 | P6-014 | Memory pressure guard: adaptive eviction и отказ вместо OOM | 15 | HIGH | S |
| 90 | P6-015 | Health-проверки глубины: disk, WAL backlog, replication lag | 15 | HIGH | S |
| 91 | P6-016 | OpenTelemetry-трейсинг запросов | 15 | HIGH | — |
| 92 | P6-017 | Slow-query log v2: план, бинды, redaction, ring buffer | 15 | HIGH | S |
| 93 | P6-018 | Полнота Prometheus-метрик: p50/p95/p99, кэши, WAL, cache hit ratio | 15 | HIGH | S |
| 94 | P6-019 | Brute-force protection и жизненный цикл сессий | 16 | HIGH | S |
| 95 | P6-020 | Audit log durability: async + rotation + hash-chain | 16 | HIGH | S |
| 96 | P6-021 | Онлайн-ALTER hardening: progress, lock timeout, cancel | 16 | HIGH | S |
| 97 | P6-022 | Multi-page catalog | 16 | HIGH | S |
| 98 | P6-023 | Parallel sort / top-N ORDER BY + LIMIT pushdown в индекс | 17 | HIGH | B |
| 99 | P6-024 | Stats-aware plan cache: invalidation и feedback loop | 17 | HIGH | B |
| 100 | P6-025 | Parse-cache prepared statements + protocol batching | 17 | HIGH | B |
| 101 | P6-026 | Детерминизация CI: virtual clock, flake-quarantine, timing-профиль | 18 | HIGH | S |
