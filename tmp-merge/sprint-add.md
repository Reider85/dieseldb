### Sprint 12b (P5-075): закрытие Roadmap_Parquet_Stage1.md
- ParquetMigrationTool (пакетная миграция CSV→Parquet + валидация + миграционный план)

### Sprint 13 (P6-001..006): ресурсы, протокол, жизненный цикл
- Disk-spill framework → keyset пагинация → серверные курсоры → idle-сессии → fail-fast конфиг → graceful shutdown

### Sprint 14 (P6-007..012): движок и надежность
- Автовакуум → WAL-валидация → авт-checkpoint → restore-drill → таймауты → Cancel API

### Sprint 15 (P6-013..018): наблюдаемость
- SHOW LOCKS → memory pressure guard → health-глубина → OTel-трейсинг → slow-query log v2 → Prometheus-полнота

### Sprint 16 (P6-019..022): безопасность и схема
- Brute-force/сессии → audit hash-chain → онлайн-ALTER hardening → multi-page catalog

### Sprint 17 (P6-023..025): скорость
- Top-N/parallel sort → stats-aware plan cache → parse-cache + protocol batching

### Sprint 18 (P6-026): CI
- Детерминизация: virtual clock, flake-quarantine, timing-профиль

