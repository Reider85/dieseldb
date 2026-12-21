# -*- coding: utf-8 -*-
"""Серверная сборка analytics/prompt5.md v1.2.
Гвардия: sha256 всех входов и выхода; при любом расхождении — exit без записи."""
import io, sys, hashlib, glob

SHA = {
    "analytics/prompt5.md": "84994c613f42b42072abe88d68a1969debfb5e87a3f7d7d5e3666e2eb7a40959",
    "tmp-merge/p6-block-1.md": "f91659e2fcb95b172ef3d6a221b9aee61c881a1eeef21eb134849fb5b453408e",
    "tmp-merge/p6-block-2.md": "6a2a524830da719647c16fa9841174b51935d91e45673bd19fee4631b869b992",
    "tmp-merge/p6-rows.md": "8e632a92194c6d89e1e9dae29259c9ad840a912fdbd9f6bab77bf68fbabf7970",
    "tmp-merge/sprint-add.md": "f3b8259f042f6e5e2dd69c7b67be6c065fc0d0524e9ccba36bb54b67b0908d83",
    "tmp-merge/dep-add.md": "25eea199a7a59fa4c6ec6daa6a8b88563e3f761a95d8e1c3af04a2f889e310f3",
    "tmp-merge/notincl-line.md": "dae134812714ecde9498e211e9e721b423dbed30389a88b16d67561fc64d3c3a",
}
EXPECTED_OUT = "85ceb670dffa5e40f2c18d19c96430b4247eeeec98f97b95b04fb1d72e38020c"
DST = "analytics/prompt5.md"

for path, want in SHA.items():
    got = hashlib.sha256(open(path, "rb").read()).hexdigest()
    print(f"  sha {path}: {'OK' if got == want else 'MISMATCH ' + got}")
    if got != want:
        sys.exit(1)

block = (io.open("tmp-merge/p6-block-1.md", encoding="utf-8").read() +
         io.open("tmp-merge/p6-block-2.md", encoding="utf-8").read())
rows = io.open("tmp-merge/p6-rows.md", encoding="utf-8").read()
sprint_add = io.open("tmp-merge/sprint-add.md", encoding="utf-8").read()
dep_add = io.open("tmp-merge/dep-add.md", encoding="utf-8").read()
notincl = io.open("tmp-merge/notincl-line.md", encoding="utf-8").read()
p5 = io.open("analytics/prompt5.md", encoding="utf-8").read()

fail = []

def rep(old, new, tag):
    global p5
    if old not in p5:
        fail.append(tag)
        return
    p5 = p5.replace(old, new, 1)

# 1. Шапка
rep("> **Версия:** 1.1", "> **Версия:** 1.2", "ver")
rep("> **Дата:** 2026-12-20",
    "> **Дата:** 2026-12-21 (v1.2: +серия P6 P6-001..026 (Sprint 13–18) + P5-075 — закрытие Roadmap_Parquet_Stage1.md)", "date")
rep("> **Цель:** закрыть",
    "> **Цель:** (v1.2) + серия P6 — production-readiness/надежность/скорость вне объёма P5-001..074 (Sprint 13–18) — и закрыть непокрытые пункты `Roadmap_Parquet_Stage1.md` (P5-075). Исходная цель: закрыть", "goal")
rep("> **Организация:** сквозная нумерация 1..N (ID-неймспейс `P5-xxx`). Один промпт = один PR/коммит. Внутри серии каждый следующий промпт зависит от предыдущего.",
    "> **Организация:** сквозная нумерация 1..101 (ID-неймспейсы `P5-xxx` и `P6-xxx`; P6 — серия production-readiness со спринтами 13–18). Один промпт = один PR/коммит. Внутри серий Arrow/Parquet каждый следующий промпт зависит от предыдущего.", "org")
rep("> **Связь с AGENTS.md:**",
    "> - `Roadmap_Parquet_Stage1.md` (Варианты 1–5 + миграционный план): непокрытые пункты закрыты P5-075; QueryCache (Вариант 2), bitmap-индексы (Вариант 5), Materialized Views — уже реализованы в коде.\n"
    "> - История flaky-инцидентов CI 3.6.50/3.6.53/3.6.56/3.6.62 — источник P6-026.\n"
    "> **Связь с AGENTS.md:**", "src")

# 2. Строки сводной таблицы после строки P5-074
rep("| 74 | P5-074 | Parquet: storage-профили + кросс-формат конверсия | 12 | HIGH | — |",
    "| 74 | P5-074 | Parquet: storage-профили + кросс-формат конверсия | 12 | HIGH | — |\n" + rows.rstrip("\n"), "rows")

# 3. §0а примечание
rep("Parquet-серия (P5-065..074) сознательно не входит в 80/20-списки: это новая формат-серия после Arrow (Sprint 12); переоценка возможна после замеров P5-070/071.",
    "Parquet-серия (P5-065..074) сознательно не входит в 80/20-списки: это новая формат-серия после Arrow (Sprint 12); переоценка возможна после замеров P5-070/071.\n\n"
    "Серия P6 (номера 76..101) также вне списков §0а — у неё собственный 80/20-сплит (см. вводную Этапа 13).", "0a")

# 4. Большой блок (Этап 12b + P5-075 + Этап 13 + тела P6-001..026 + таблица KNOWN_LIMITATIONS)
rep("## План спринтов (сводка)", block + "## План спринтов (сводка)", "block")

# 5. План спринтов: дополнения + правка порядка
rep("**Порядок исполнения (80/20, §0а):**", sprint_add + "**Порядок исполнения (80/20, §0а):**", "sprint")
rep("затем спринты 2..12 по порядку таблицы.",
    "затем спринты 2..12b по порядку таблицы; далее серия P6 — сначала её список «Стабильность» (P6-006/008/010/009/014/003/011/012), затем «Скорость» (P6-001/002/023/024/025/007), затем остальные по порядку (наблюдаемость → безопасность/схема → CI).", "order")

# 6. Правила и риски: правило 1
rep("Внутри серий держать порядок: Arrow 20→29, Parquet 65→74 (каждый — зависимость предыдущего).",
    "Внутри серий держать порядок: Arrow 20→29, Parquet 65→74 (каждый — зависимость предыдущего). Серия P6 исполняется по своему 80/20-правилу (см. вводную Этапа 13).", "rules")

# 7. Карта зависимостей
rep("- Sprint 11 (P5-057..064, SQL-типы из TYPES.md)", dep_add + "- Sprint 11 (P5-057..064, SQL-типы из TYPES.md)", "deps")

# 8. Не включено: строка после Vectorized-интероп
rep("- Vectorized-интероп Parquet (аналог P5-025 для Arrow) — вне серии: Parquet-путь сначала в row-исполнителе; решение — по замерам Sprint 12.",
    "- Vectorized-интероп Parquet (аналог P5-025 для Arrow) — вне серии: Parquet-путь сначала в row-исполнителе; решение — по замерам Sprint 12.\n" + notincl.rstrip("\n"), "notinc")

if fail:
    print("FAILED anchors:", ", ".join(fail))
    sys.exit(1)

out_bytes = p5.encode("utf-8")
got = hashlib.sha256(out_bytes).hexdigest()
if got != EXPECTED_OUT:
    print(f"OUTPUT MISMATCH: {got} != {EXPECTED_OUT}, len={len(p5)}")
    sys.exit(1)
io.open(DST, "wb").write(out_bytes)
print(f"written {DST}: {len(p5)} chars, sha256 OK")
