# services/analyzer_guards.py
# CrossWatch - Analyzer view of sync guards from the latest run per pair
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from typing import Any

from cw_platform.orchestrator._guards import pair_scope


def last_run_guards(pairs: Iterable[Mapping[str, Any]], conn: Any = None) -> list[dict[str, Any]]:
    if conn is None:
        from cw_platform.event_archive.db import get_conn

        conn = get_conn()
    if conn is None:
        return []
    out: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for pair in pairs:
        if not isinstance(pair, Mapping) or pair.get("enabled") is False:
            continue
        pair_id, scope = str(pair.get("id") or "").strip(), pair_scope(pair)
        if not pair_id or not scope or (pair_id, scope) in seen:
            continue
        seen.add((pair_id, scope))
        try:
            rows = conn.execute(
                "SELECT feature, run_id, updated_at, guards FROM pair_guard_state WHERE pair_id=? AND scope_key=? ORDER BY feature",
                (pair_id, scope),
            ).fetchall()
        except Exception:
            continue
        for row in rows:
            try:
                guards = json.loads(row["guards"] or "[]")
            except (TypeError, ValueError):
                continue
            for guard in guards if isinstance(guards, list) else []:
                if isinstance(guard, Mapping):
                    out.append({**guard, "pair_id": pair_id, "run_id": str(row["run_id"]), "at": int(row["updated_at"] or 0)})
    return out
