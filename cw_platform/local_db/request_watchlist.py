# cw_platform/local_db/request_watchlist.py
# CrossWatch - Watchlist titles the download rule already looked at, per account
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

import json
import sqlite3
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

from .db import get_conn
from .schema import ID_KEYS

OLD, NEW, GO, WAIT, DONE, FAILED, SKIP = "old", "new", "go", "wait", "done", "failed", "skip"
OPEN = (NEW, GO, WAIT)
OFF = "off"
COPY = "copy"
READY = "ok"
PAGE = 500
MOVIES = ("movie", "movies", "film")
SHOWS = ("show", "shows", "series", "tv")
_KINDS = ",".join(f"'{name}'" for name in (*MOVIES, *SHOWS, "anime"))
_WANTED = f"lower(b.media_type) IN ({_KINDS})"
_KIND = f"CASE WHEN lower(b.media_type) IN ({','.join(repr(name) for name in MOVIES)}) THEN 'movie' WHEN lower(b.media_type)='anime' THEN 'anime' ELSE 'show' END"
_NUMBER = "MAX(0,CAST(COALESCE(b.ids_{0},'') AS INTEGER))"
_COLUMNS = "account,item,kind,tmdb,tvdb,imdb,state,reason,title,year,ids,at,gone"
_TITLE = "kind || CASE WHEN tmdb>0 THEN 't'||tmdb WHEN tvdb>0 THEN 'v'||tvdb WHEN imdb<>'' THEN 'i'||imdb ELSE 'k'||item END"
Row = dict[str, Any]


def _open(base: str | Path) -> sqlite3.Connection:
    conn = get_conn(base)
    if conn is None:
        raise RuntimeError("Local database is unavailable")
    return conn


def _marks(values: Sequence[Any] | Collection[Any]) -> str:
    return ",".join("?" * len(values))


def _row(row: sqlite3.Row) -> Row:
    out = {name: row[name] for name in _COLUMNS.split(",")}
    out["ids"] = json.loads(row["ids"]) if row["ids"] else {}
    return out


def states(base: str | Path, provider: str, instance: str, scopes: Sequence[str]) -> dict[str, int]:
    if not scopes:
        return {}
    rows = _open(base).execute(f"SELECT pair_scope,id FROM pair_feature_state WHERE feature='watchlist' AND provider=? AND instance=? AND pair_scope IN ({_marks(scopes)})", (provider, instance, *scopes))
    return {str(row[0]): int(row[1]) for row in rows}


def signal(base: str | Path, scopes: Sequence[str]) -> str:
    if not scopes:
        return ""
    rows = _open(base).execute(f"SELECT id,updated_at FROM pair_feature_state WHERE feature='watchlist' AND pair_scope IN ({_marks(scopes)}) ORDER BY id", tuple(scopes))
    return ",".join(f"{row[0]}:{row[1]}" for row in rows)


def size(base: str | Path, sources: Collection[int]) -> int:
    if not sources:
        return 0
    return int(_open(base).execute(f"SELECT COUNT(DISTINCT b.item_key) FROM pair_baseline_items b WHERE b.provider_state_id IN ({_marks(sources)}) AND {_WANTED}", tuple(sources)).fetchone()[0])


def started(base: str | Path) -> dict[str, int]:
    return {str(row[0]): int(row[1]) for row in _open(base).execute("SELECT account,marker FROM request_watchlist_accounts")}


def begin(base: str | Path, account: str, sources: Collection[int], now: int) -> int:
    conn = _open(base)
    with conn:
        conn.execute("DELETE FROM request_watchlist WHERE account=?", (account,))
        found = conn.execute(f"""INSERT OR IGNORE INTO request_watchlist({_COLUMNS})
            SELECT ?,b.item_key,{_KIND},CASE WHEN lower(b.media_type)='anime' THEN 0 ELSE {_NUMBER.format("tmdb")} END,{_NUMBER.format("tvdb")},COALESCE(b.ids_imdb,''),?,'','',0,'',?,0
            FROM pair_baseline_items b WHERE b.provider_state_id IN ({_marks(sources)}) AND {_WANTED}""", (account, OLD, now, *sources)).rowcount
        conn.execute("INSERT OR REPLACE INTO request_watchlist_accounts(account,since,marker) VALUES(?,?,0)", (account, now))
    return max(0, found)


def keep(base: str | Path, accounts: Collection[str]) -> None:
    conn = _open(base)
    where, values = (f" WHERE account NOT IN ({_marks(accounts)})", tuple(accounts)) if accounts else ("", ())
    if conn.execute(f"SELECT 1 FROM request_watchlist_accounts{where} LIMIT 1", values).fetchone() is None and conn.execute(f"SELECT 1 FROM request_watchlist{where} LIMIT 1", values).fetchone() is None:
        return
    with conn:
        conn.execute(f"DELETE FROM request_watchlist{where}", values)
        conn.execute(f"DELETE FROM request_watchlist_accounts{where}", values)


def left(base: str | Path, account: str, sources: Collection[int], marker: int) -> None:
    conn = _open(base)
    here = f"EXISTS(SELECT 1 FROM pair_baseline_items b WHERE b.provider_state_id IN ({_marks(sources)}) AND b.item_key=request_watchlist.item)"
    if not sources or not size(base, sources):
        return
    with conn:
        conn.execute(f"UPDATE request_watchlist SET gone=0 WHERE account=? AND gone>0 AND {here}", (account, *sources))
        conn.execute(f"DELETE FROM request_watchlist WHERE account=? AND gone>0 AND gone<? AND NOT {here}", (account, marker, *sources))
        conn.execute(f"UPDATE request_watchlist SET gone=? WHERE account=? AND gone=0 AND NOT {here}", (marker, account, *sources))
        conn.execute("UPDATE request_watchlist_accounts SET marker=? WHERE account=?", (marker, account))


def drop(base: str | Path, account: str, kinds: Collection[str]) -> None:
    conn = _open(base)
    chosen = (*kinds, "anime")
    with conn:
        conn.execute(
            f"UPDATE request_watchlist SET state=?,reason=?,title='',ids='' WHERE state IN ({_marks(OPEN)}) AND state<>'old' AND account=? AND kind NOT IN ({_marks(chosen)})",
            (OLD, OFF, *OPEN, account, *chosen),
        )


def same(base: str | Path, row: Mapping[str, Any]) -> list[Row]:
    conn, found = _open(base), {}
    kinds = ("movie", "show", "anime") if row["kind"] == "anime" else (row["kind"], "anime")
    for name, real in (("tmdb", "tmdb>0"), ("tvdb", "tvdb>0"), ("imdb", "imdb<>''")):
        if not row[name] or (name == "tmdb" and row["kind"] == "anime"):
            continue
        for other in conn.execute(f"SELECT {_COLUMNS} FROM request_watchlist WHERE {name}=? AND {real} AND kind IN ({_marks(kinds)})", (row[name], *kinds)):
            found[(other["account"], other["item"])] = _row(other)
    return list(found.values())


def _fresh(conn: sqlite3.Connection, account: str, source: int, after: str) -> list[sqlite3.Row]:
    ids = ",".join(f"b.ids_{name}" for name in ID_KEYS)
    return conn.execute(f"""SELECT b.item_key,{_KIND} AS kind,b.title,b.year,{ids} FROM pair_baseline_items b
        WHERE b.provider_state_id=? AND b.item_key>? AND {_WANTED} AND NOT EXISTS(SELECT 1 FROM request_watchlist w WHERE w.account=? AND w.item=b.item_key)
        ORDER BY b.item_key LIMIT ?""", (source, after, account, PAGE)).fetchall()


def _number(value: Any) -> int:
    text = str(value or "").strip()
    return int(text) if text.isascii() and text.isdigit() else 0


def _known(base: str | Path, account: str, row: Row) -> str:
    states_here = {other["state"] for other in same(base, row) if other["account"] == account and other["item"] != row["item"]}
    return next((state for state in (DONE, OLD, SKIP, FAILED) if state in states_here), SKIP if states_here else "")


def take(base: str | Path, account: str, sources: Iterable[int], kinds: Collection[str], now: int) -> int:
    conn, total = _open(base), 0
    for source in sources:
        after = ""
        while rows := _fresh(conn, account, source, after):
            after = str(rows[-1]["item_key"])
            batch: list[tuple[Any, ...]] = []
            for raw in rows:
                ids = {name: str(raw[f"ids_{name}"]) for name in ID_KEYS if raw[f"ids_{name}"] not in (None, "")}
                kind = str(raw["kind"])
                row = {"account": account, "item": str(raw["item_key"]), "kind": kind, "tmdb": 0 if kind == "anime" else _number(ids.get("tmdb")), "tvdb": _number(ids.get("tvdb")), "imdb": ids.get("imdb", "")}
                known = _known(base, account, row)
                state, reason = (known, COPY) if known else (NEW, "") if kind in kinds or kind == "anime" else (OLD, OFF)
                complete = kind == "movie" and row["tmdb"] or kind == "show" and row["tmdb"] and row["tvdb"]
                text = "" if complete or state != NEW else json.dumps(ids, separators=(",", ":"))
                batch.append((account, row["item"], kind, row["tmdb"], row["tvdb"], row["imdb"], state, reason, str(raw["title"] or "") if state == NEW else "", _number(raw["year"]), text, now, 0))
                total += state == NEW
            with conn:
                conn.executemany(f"INSERT OR IGNORE INTO request_watchlist({_COLUMNS}) VALUES({_marks(_COLUMNS.split(','))})", batch)
    return total


def fresh(base: str | Path) -> Iterator[list[Row]]:
    conn, after = _open(base), ("", "")
    while rows := conn.execute(f"SELECT {_COLUMNS} FROM request_watchlist WHERE state='new' AND state<>'old' AND gone=0 AND (account,item)>(?,?) ORDER BY account,item LIMIT ?", (*after, PAGE)).fetchall():
        after = (rows[-1]["account"], rows[-1]["item"])
        yield [_row(row) for row in rows]


def write(base: str | Path, rows: Iterable[Mapping[str, Any]], was: Collection[str] = OPEN) -> None:
    conn = _open(base)
    with conn:
        conn.executemany(
            f"UPDATE request_watchlist SET kind=?,tmdb=?,tvdb=?,imdb=?,state=?,reason=? WHERE account=? AND item=? AND state IN ({_marks(was)})",
            [(row["kind"], row["tmdb"], row["tvdb"], row["imdb"], row["state"], row["reason"], row["account"], row["item"], *was) for row in rows],
        )


def postpone(base: str | Path, rows: Iterable[Mapping[str, Any]], now: int) -> None:
    conn = _open(base)
    with conn:
        conn.executemany("UPDATE request_watchlist SET tried=? WHERE account=? AND item=?", [(now, row["account"], row["item"]) for row in rows])


def release(base: str | Path, ask_over: int, pending: Mapping[str, int]) -> None:
    conn = _open(base)
    ready = "state='new' AND state<>'old' AND gone=0 AND reason=?"
    with conn:
        for account, count in conn.execute(f"SELECT account,COUNT(DISTINCT {_TITLE}) FROM request_watchlist WHERE {ready} GROUP BY account", (READY,)).fetchall():
            if pending.get(account) and count + pending[account] > ask_over:
                continue
            conn.execute(f"UPDATE request_watchlist SET state=?,reason='' WHERE {ready} AND account=?", (WAIT if count > ask_over else GO, READY, account))


def turns(base: str | Path, limit: int) -> list[Row]:
    rows = _open(base).execute(f"""SELECT {_COLUMNS} FROM (SELECT *,ROW_NUMBER() OVER (PARTITION BY account ORDER BY tried,at,item) AS turn FROM request_watchlist WHERE state='go' AND state<>'old' AND gone=0)
        ORDER BY turn,account LIMIT ?""", (limit,))
    return [_row(row) for row in rows.fetchall()]


def listed(base: str | Path, wanted: str, limit: int) -> list[Row]:
    rows = _open(base).execute(f"SELECT {_COLUMNS} FROM request_watchlist WHERE state=? AND state<>'old' AND gone=0 AND reason NOT IN ('{OFF}','{COPY}') ORDER BY at DESC,account,item LIMIT ?", (wanted, limit))
    return [_row(row) for row in rows.fetchall()]


def counts(base: str | Path) -> dict[str, int]:
    rows = _open(base).execute(f"SELECT state,COUNT(DISTINCT {_TITLE}) FROM request_watchlist WHERE state IN ('go','wait') AND state<>'old' AND gone=0 GROUP BY state")
    found = {str(row[0]): int(row[1]) for row in rows}
    return {GO: found.get(GO, 0), WAIT: found.get(WAIT, 0)}


def find(base: str | Path, account: str, item: str) -> Row | None:
    row = _open(base).execute(f"SELECT {_COLUMNS} FROM request_watchlist WHERE account=? AND item=?", (account, item)).fetchone()
    return _row(row) if row is not None else None


def answer(base: str | Path, state: str, reason: str) -> int:
    conn = _open(base)
    with conn:
        count = counts(base)[WAIT]
        conn.execute("UPDATE request_watchlist SET state=?,reason=? WHERE state='wait' AND state<>'old'", (state, reason))
    return count
