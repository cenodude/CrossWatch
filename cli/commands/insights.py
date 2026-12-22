# /cli/commands/insights.py
# CrossWatch - CLI insights, statistics and activity commands
# Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import time
from typing import Any

import typer

from .._context import Ctx
from .._errors import CLIError
from .._util import as_dict, error_text, fmt_ts, rows_from_payload

activity_app = typer.Typer(help="The recent activity log.", no_args_is_help=True)


def _rows(payload: Any, *keys: str) -> list[dict[str, Any]]:
    return rows_from_payload(payload, *keys)


def _flat_kv(payload: dict[str, Any]) -> list[tuple[str, Any]]:
    return [(key, value) for key, value in payload.items() if not isinstance(value, (dict, list))]


STATS_COLUMNS = [
    ("FEATURE", "feature"),
    ("NOW", "now"),
    ("7 DAYS", "week"),
    ("30 DAYS", "month"),
    ("LAST SYNC", lambda r: "  ".join(f"{sign}{n}" for sign, n in zip("+-~", r.get("last") or []) if n) or "-"),
]

ACTIVITY_COLUMNS = [
    ("WHEN", lambda r: fmt_ts(r.get("ts") or r.get("watched_at") or r.get("created_at"))),
    ("TITLE", lambda r: str(r.get("title") or "-")[:44]),
    ("TYPE", lambda r: str(r.get("type") or r.get("media_type") or "-")),
    ("PROVIDER", lambda r: str(r.get("provider") or "-")),
    ("STATUS", lambda r: str(r.get("status") or r.get("action") or "-")),
]


@activity_app.command("recent")
def activity_recent(
    ctx: typer.Context,
    limit: int = typer.Option(20, "--limit", "-n", help="Maximum rows."),
) -> None:
    """Show what happened recently."""
    state: Ctx = ctx.obj
    payload = state.get("/api/activity/recent", params={"limit": limit})
    if state.out.json_mode:
        state.out.data(payload)
        return
    rows = _rows(payload, "items", "activity", "recent")
    state.out.records(rows, ACTIVITY_COLUMNS, title="Recent activity", empty="Nothing recorded.")


@activity_app.command("history")
def activity_history(
    ctx: typer.Context,
    limit: int = typer.Option(50, "--limit", "-n", help="Maximum rows."),
    offset: int = typer.Option(0, "--offset", help="Skip this many rows."),
    media_type: str = typer.Option("all", "--type", "-t", help="movie, episode or all."),
    status: str = typer.Option("all", "--status", help="Status filter."),
    query: str = typer.Option("", "--search", "-q", help="Free text filter."),
) -> None:
    """Show the activity history."""
    state: Ctx = ctx.obj
    params: dict[str, Any] = {"limit": limit, "offset": offset, "media_type": media_type, "status": status}
    if query.strip():
        params["q"] = query.strip()
    payload = state.get("/api/activity/history", params=params)
    if state.out.json_mode:
        state.out.data(payload)
        return
    rows = _rows(payload, "items", "history")
    state.out.records(rows, ACTIVITY_COLUMNS, title=f"History ({len(rows)})", empty="Nothing recorded.")


@activity_app.command("clear")
def activity_clear(
    ctx: typer.Context,
    yes: bool = typer.Option(False, "--yes", "-y", help="Do not ask for confirmation."),
) -> None:
    """Clear the activity history."""
    state: Ctx = ctx.obj
    state.require_service("Clearing activity history")
    if not yes and not typer.confirm("Clear the activity history?", default=False):
        raise CLIError("Cancelled", exit_code=0)
    result = as_dict(state.delete("/api/activity/history"))
    if result.get("ok") is False:
        raise CLIError(error_text(result, "Clear rejected"))
    if state.out.json_mode:
        state.out.data(result or {"ok": True})
        return
    state.out.success("Activity history cleared.")


def register(app: typer.Typer) -> None:
    app.add_typer(activity_app, name="activity")

    @app.command("insights")
    def insights_cmd(
        ctx: typer.Context,
        history: int = typer.Option(3, "--history", help="How many past runs to include."),
    ) -> None:
        """Show the insights the dashboard is built from."""
        state: Ctx = ctx.obj
        payload = as_dict(state.get("/api/insights", params={"history": history}))
        if state.out.json_mode:
            state.out.data(payload)
            return
        state.out.kv(_flat_kv(payload), title="Insights")
        for key, value in payload.items():
            block = as_dict(value)
            if block and all(not isinstance(v, (dict, list)) for v in block.values()):
                state.out.print()
                state.out.kv(_flat_kv(block), title=key)

    @app.command("stats")
    def stats_cmd(ctx: typer.Context) -> None:
        """Show titles changed per feature over the last 7 and 30 days."""
        state: Ctx = ctx.obj
        tz = -(time.altzone if time.localtime().tm_isdst > 0 else time.timezone) // 60
        params = {"history": 0, "activity": 1, "tz": tz, "day": (int(time.time()) + tz * 60) // 86400}
        payload = as_dict(state.get("/api/insights", params=params))
        activity = as_dict(payload.get("activity"))
        if state.out.json_mode:
            state.out.data(activity)
            return
        features = as_dict(payload.get("features"))
        rows = [
            {"feature": name, "now": as_dict(features.get(name)).get("now"), **as_dict(lane)}
            for name, lane in as_dict(activity.get("features")).items()
        ]
        state.out.records(rows, STATS_COLUMNS, title="Statistics", empty="No sync activity recorded.")
