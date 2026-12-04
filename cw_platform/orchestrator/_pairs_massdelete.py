# cw_platform/orchestration/_massdelete.py
# Mass delete protection for the orchestrator.
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations
from typing import Any

from ._guards import guard_titles

def maybe_block_mass_delete(
    rem_list: list[dict[str, Any]],
    baseline_size: int,
    *,
    allow_mass_delete: bool,
    suspect_ratio: float,
    emit,
    dbg,
    dst_name: str,
    feature: str,
    dst_instance: str | None = None,
    target: str | None = None,
) -> list[dict[str, Any]]:
    try:
        if allow_mass_delete or not rem_list:
            return rem_list

        ratio = suspect_ratio if suspect_ratio > 0 else 0.10
        threshold = int(baseline_size * ratio)

        if len(rem_list) > max(threshold, 0):
            try:
                emit(
                    "mass_delete:blocked",
                    dst=dst_name,
                    feature=feature,
                    attempted=len(rem_list),
                    baseline=baseline_size,
                    threshold=threshold,
                    titles=guard_titles(rem_list),
                    instance=dst_instance,
                    target=target,
                )
            except Exception:
                pass
            try:
                dbg(
                    "mass_delete.block",
                    dst=dst_name,
                    feature=feature,
                    attempted=len(rem_list),
                    baseline=baseline_size,
                    threshold=threshold,
                )
            except Exception:
                pass
            return []
    except Exception:
        return rem_list

    return rem_list

_maybe_block_mass_delete = maybe_block_mass_delete
