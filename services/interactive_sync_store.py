# services/interactive_sync_store.py
# CrossWatch - Paged Interactive Sync Review Storage
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from collections.abc import MutableMapping
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import weakref

from cw_platform.ignored_items import REASON as USER_IGNORED, RESULT as IGNORED
from cw_platform.library_presence import REASON as NOT_IN_LIBRARY
from cw_platform.reason_catalog import OUTCOMES

IGNORED_CONFLICT = "ignored_conflict"
HIDDEN_RESULTS = (NOT_IN_LIBRARY, IGNORED, IGNORED_CONFLICT)
INFO_RESULTS = ("skipped", *HIDDEN_RESULTS)
REASON_LENGTH = 80
REASON_LIMIT = 50
IGNORED_TEXT = OUTCOMES[USER_IGNORED]


class ReviewRows(MutableMapping):
    def __init__(self, store, kind):
        self.store = weakref.proxy(store)
        self.kind = kind

    def __getitem__(self, key):
        with self.store.lock:
            row = self.store.db.execute("SELECT payload FROM review WHERE id=? AND kind=?", (key, self.kind)).fetchone()
        if row is None:
            raise KeyError(key)
        return json.loads(row[0])

    def __setitem__(self, key, value):
        self.store.put(key, value, self.kind)

    def __delitem__(self, key):
        with self.store.lock:
            if not self.store.db.execute("DELETE FROM review WHERE id=? AND kind=?", (key, self.kind)).rowcount:
                raise KeyError(key)

    def __iter__(self):
        with self.store.lock:
            cursor = self.store.db.execute("SELECT id FROM review WHERE kind=? ORDER BY seq", (self.kind,))
            while batch := cursor.fetchmany(256):
                yield from (row[0] for row in batch)

    def __len__(self):
        with self.store.lock:
            return self.store.db.execute("SELECT COUNT(*) FROM review WHERE kind=?", (self.kind,)).fetchone()[0]

    def has_open(self):
        marks = ",".join("?" * len(INFO_RESULTS))
        with self.store.lock:
            return bool(self.store.db.execute(
                f"SELECT EXISTS(SELECT 1 FROM review WHERE kind=? AND result NOT IN ({marks}))",
                (self.kind, *INFO_RESULTS)).fetchone()[0])


class ReviewStore:
    def __init__(self, path=None):
        owner = path is None
        if owner:
            descriptor, path = tempfile.mkstemp(prefix="cw-sync-review-", suffix=".sqlite")
            os.close(descriptor)
        self.path = Path(path)
        self.lock = threading.RLock()
        self.db = sqlite3.connect(self.path, check_same_thread=False)
        self.cleanup = weakref.finalize(self, self._cleanup, self.db, self.path if owner else None)
        self.db.execute("PRAGMA journal_mode=OFF")
        self.db.execute("PRAGMA synchronous=OFF")
        self.db.execute("PRAGMA cache_size=-2048")
        self.db.execute("PRAGMA temp_store=FILE")
        if owner:
            self.db.execute("CREATE TABLE review (seq INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL, kind TEXT NOT NULL, feature TEXT NOT NULL, result TEXT NOT NULL, selectable INTEGER NOT NULL, selected INTEGER NOT NULL, search TEXT NOT NULL, payload TEXT NOT NULL, reason TEXT NOT NULL)")
        self.rows = ReviewRows(self, "change")
        self.conflicts = ReviewRows(self, "conflict")
        self.counts = dict(changes=0, conflicts=0, attention=0, selected=0, removals=0)
        self.features = []
        self.selectable_count = 0
        if owner:
            self.db.execute("CREATE TABLE report_issues (id TEXT PRIMARY KEY, provider TEXT NOT NULL, feature TEXT NOT NULL, result TEXT NOT NULL, operation TEXT NOT NULL, provisional INTEGER NOT NULL, search TEXT NOT NULL, payload TEXT NOT NULL)")

    def clear_report_issues(self, provider=None, feature=None, operation=None):
        with self.lock:
            if provider is None:
                self.db.execute("DELETE FROM report_issues")
            else:
                self.db.execute("DELETE FROM report_issues WHERE provider=? AND feature=? AND operation=? AND provisional=1", (provider, feature, operation))

    def put_report_issue(self, key, row, provisional=False):
        payload = json.dumps(row, ensure_ascii=False, default=str)
        with self.lock:
            self.db.execute("INSERT OR REPLACE INTO report_issues VALUES(?,?,?,?,?,?,?,?)",
                            (key, row["provider"], row["feature"], row["result"], row["operation"], int(provisional), payload.casefold(), payload))

    def report_page(self, *, offset=0, limit=75, feature="", result="", q=""):
        where, args = self.where(feature, result, q)
        with self.lock:
            total = self.db.execute(f"SELECT COUNT(*) FROM report_issues WHERE {where}", args).fetchone()[0]
            limit = max(1, min(200, int(limit)))
            offset = max(0, min(int(offset), ((total - 1) // limit) * limit)) if total else 0
            rows = self.db.execute(f"SELECT payload FROM report_issues WHERE {where} ORDER BY rowid LIMIT ? OFFSET ?", [*args, limit, offset]).fetchall()
        return dict(items=[json.loads(row[0]) for row in rows], total=total, offset=offset, limit=limit)

    def put(self, key, value, kind):
        result = "conflict" if kind == "conflict" else value["result"]
        item = value.get("item") or value.get("left") or {}
        search = " ".join(str(item.get(k) or "") for k in ("title", "series_title", "year", "season", "episode"))
        search += " " + str(value.get("key") or "") + " " + json.dumps(item.get("ids") or {}, ensure_ascii=False)
        selectable = bool(value.get("selectable")) and kind == "change"
        reason = str(value.get("reason_label") or value.get("reason") or "") if kind == "change" and result != value.get("operation") else ""
        reason = reason if len(reason) <= REASON_LENGTH else ""
        payload = json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str)
        with self.lock:
            self.db.execute("INSERT INTO review(id,kind,feature,result,selectable,selected,search,payload,reason) VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET payload=excluded.payload,search=excluded.search,reason=excluded.reason",
                            (key, kind, value["feature"], result, selectable, selectable and result != "unresolved", search.casefold(), payload, reason))

    def finish(self, previous=None, *, select_new=False):
        with self.lock:
            self.db.commit()
            if previous is not None:
                with previous.lock:
                    previous.db.commit()
                self.db.execute("ATTACH DATABASE ? AS previous", (str(previous.path),))
                try:
                    self.db.execute("UPDATE review SET selected=selectable AND COALESCE((SELECT CASE WHEN old.result=? THEN review.selected ELSE old.selected END FROM previous.review old WHERE old.id=review.id), selected AND ?)", (IGNORED, select_new))
                    self.db.commit()
                finally:
                    self.db.execute("DETACH DATABASE previous")
            self.db.execute("CREATE INDEX IF NOT EXISTS review_filter ON review(feature,result,seq)")
            self.db.execute("CREATE INDEX IF NOT EXISTS review_result ON review(result,seq)")
            self.db.execute("CREATE INDEX IF NOT EXISTS review_selection ON review(selected,id)")
            self.db.execute("CREATE INDEX IF NOT EXISTS review_reason ON review(reason,result,feature) WHERE reason!=''")
            self.db.commit()
            self._count()

    def _count(self):
        with self.lock:
            groups = self.db.execute("SELECT kind,result,COUNT(*),SUM(selected),SUM(selectable) FROM review GROUP BY kind,result").fetchall()
            self.counts = dict(changes=0, conflicts=0, attention=0, selected=0, not_in_library=0, ignored=0, skipped=0, removals=0)
            self.selectable_count = 0
            for kind, result, count, selected, selectable in groups:
                if result == NOT_IN_LIBRARY:
                    self.counts["not_in_library"] += count
                    continue
                if result in ("skipped", IGNORED):
                    self.counts[result] += count
                    continue
                if result == IGNORED_CONFLICT:
                    continue
                self.counts["conflicts" if kind == "conflict" else "changes"] += count
                self.counts["selected"] += selected
                self.selectable_count += selectable
                if result in ("unresolved", "blocked"):
                    self.counts["attention"] += count
                if result == "remove":
                    self.counts["removals"] += count
            self.features = [r[0] for r in self.db.execute("SELECT DISTINCT feature FROM review ORDER BY feature")]

    @staticmethod
    def where(feature="", result="", q="", reason=""):
        clauses, args = ["1=1"], []
        for name, value in (("feature", feature), ("result", result), ("reason", reason)):
            if value:
                clauses.append(f"{name}=?")
                args.append(value)
        if not result:
            clauses.append(f"result NOT IN ({','.join('?' * len(HIDDEN_RESULTS))})")
            args.extend(HIDDEN_RESULTS)
        if q:
            clauses.append("instr(search,?)>0")
            args.append(q.casefold())
        return " AND ".join(clauses), args

    def reasons(self, *, feature="", result="", q=""):
        where, args = self.where(feature, result, q)
        with self.lock:
            found = self.db.execute(f"SELECT reason,COUNT(*) FROM review WHERE reason!='' AND {where} GROUP BY reason ORDER BY COUNT(*) DESC,reason LIMIT ?", (*args, REASON_LIMIT)).fetchall()
        return [dict(reason=reason, count=count) for reason, count in found]

    def page(self, *, offset=0, limit=75, feature="", result="", q="", reason="", selected_only=False, editable_only=False):
        where, args = self.where(feature, result, q, reason)
        if selected_only:
            where += " AND selected=1"
        if editable_only:
            where += " AND kind='change' AND feature!='playlists' AND json_extract(payload,'$.operation') IN ('add','update')"
            where += " AND json_extract(payload,'$.item._cw_status_mapping') IS NULL"
        with self.lock:
            if not feature and not result and not q and not reason and not selected_only and not editable_only:
                total = self.counts["changes"] + self.counts["conflicts"] + self.counts.get("skipped", 0)
                selectable, selected = self.selectable_count, self.counts["selected"]
            else:
                total, selectable, selected = self.db.execute(f"SELECT COUNT(*),COALESCE(SUM(selectable),0),COALESCE(SUM(selected),0) FROM review WHERE {where}", args).fetchone()
            offset = min(offset, max(0, ((total - 1) // limit) * limit))
            rows = self.db.execute(f"SELECT payload,kind,selected FROM review WHERE {where} ORDER BY seq LIMIT ? OFFSET ?", (*args, limit, offset)).fetchall()
        items = []
        for payload, kind, chosen in rows:
            row = json.loads(payload)
            row.pop("ignored_was", None)
            row["selected"] = bool(chosen)
            if kind == "conflict":
                row.update(result="conflict", item=row["left"], selectable=False)
            if row["feature"] == "playlists":
                for field in ("item", "before", "left", "right"):
                    if isinstance(row.get(field), dict):
                        for order in ("target_order", "current_order"):
                            values = row[field].pop(order, None)
                            if values is not None:
                                row[field][order + "_count"] = len(values)
            items.append(row)
        return dict(items=items, total=total, selectable=selectable, selected=selected, offset=offset, limit=limit,
                    reasons=self.reasons(feature=feature, result=result, q=q))

    def snapshot(self):
        snapshot = ReviewStore()
        try:
            with self.lock:
                self.db.commit()
                self.db.backup(snapshot.db)
            return snapshot
        except BaseException:
            snapshot.close()
            raise

    def export_rows(self, *, scope="all", feature="", result="", q="", reason=""):
        where, args = self.where(feature, result, q, reason) if scope == "filtered" else ("1=1", [])
        with self.lock:
            cursor = self.db.execute(f"SELECT payload,kind,selected FROM review WHERE {where} ORDER BY seq", args)
            while batch := cursor.fetchmany(256):
                for payload, kind, chosen in batch:
                    row = json.loads(payload)
                    row.pop("ignored_was", None)
                    row["selected"] = bool(chosen)
                    if kind == "conflict":
                        row.update(result=IGNORED if "ignored_id" in row else "conflict", item=row["left"], selectable=False)
                    yield row

    def result_counts(self):
        with self.lock:
            return dict(self.db.execute("SELECT result,COUNT(*) FROM review GROUP BY result").fetchall())

    def select(self, selected, *, ids=None, feature="", result="", q="", reason=""):
        where, args = self.where(feature, result, q, reason)
        with self.lock:
            if ids is not None:
                placeholders = ",".join("?" for _ in ids)
                found = self.db.execute(f"SELECT COUNT(*) FROM review WHERE selectable=1 AND id IN ({placeholders})", ids).fetchone()[0]
                if found != len(set(ids)):
                    raise ValueError("Select valid changes from this review")
                where += f" AND id IN ({placeholders})"
                args.extend(ids)
            changed = self.db.execute(f"UPDATE review SET selected=? WHERE selectable=1 AND selected!=? AND {where}", (selected, selected, *args)).rowcount
            self.db.commit()
            self.counts["selected"] += changed if selected else -changed

    def chosen_rows(self, *, ids=None, feature="", result="", q="", reason=""):
        with self.lock:
            if ids is not None:
                found = self.db.execute(f"SELECT payload,kind FROM review WHERE result NOT IN (?,?) AND id IN ({','.join('?' * len(ids))}) ORDER BY seq",
                                        (IGNORED, IGNORED_CONFLICT, *ids)).fetchall()
                if len(found) != len(set(ids)):
                    raise ValueError("Select valid changes from this review")
            else:
                where, args = self.where(feature, result, q, reason)
                found = self.db.execute(f"SELECT payload,kind FROM review WHERE selected=1 AND {where} ORDER BY seq", args).fetchall()
        for payload, kind in found:
            row = json.loads(payload)
            yield {**row, "item": row["left"], "provider": row["target"], "instance": None, "source_instance": None} if kind == "conflict" else row

    def ignore(self, rule_for):
        changed = []
        with self.lock:
            cursor = self.db.execute("SELECT id,kind,payload,result,selectable,selected,reason FROM review WHERE result NOT IN (?,?)", (IGNORED, IGNORED_CONFLICT))
            while batch := cursor.fetchmany(512):
                for key, kind, payload, result, selectable, selected, reason in batch:
                    row = json.loads(payload)
                    rules = [rule_for(row["feature"], row.get(name)) for name in (("left", "right") if kind == "conflict" else ("item",))]
                    rule = next((found for found in rules if found is not None), None)
                    if rule is None:
                        continue
                    was = dict(result=result, selectable=selectable, selected=selected, reason=reason, payload=row)
                    shown = {**row, "result": IGNORED, "selectable": False, "ignored_id": rule, "reason": USER_IGNORED, "reason_code": USER_IGNORED,
                             "reason_label": IGNORED_TEXT[0], "explanation": IGNORED_TEXT[1], "ignored_was": was}
                    for name in ("reason_origin", "previous_attempt", "match_details"):
                        shown.pop(name, None)
                    changed.append((IGNORED if kind == "change" else IGNORED_CONFLICT, json.dumps(shown, ensure_ascii=False, separators=(",", ":"), default=str), key))
            self.db.executemany("UPDATE review SET result=?,selectable=0,selected=0,reason='',payload=? WHERE id=?", changed)
            self.db.commit()
            self._count()
        return len(changed)

    def restore(self, ids):
        wanted, changed = set(ids), []
        with self.lock:
            for key, payload in self.db.execute("SELECT id,payload FROM review WHERE result IN (?,?)", (IGNORED, IGNORED_CONFLICT)).fetchall():
                row = json.loads(payload)
                if row.get("ignored_id") not in wanted:
                    continue
                was = row.get("ignored_was")
                if was is None:
                    return False
                changed.append((was["result"], was["selectable"], was["selected"], was["reason"], json.dumps(was["payload"], ensure_ascii=False, separators=(",", ":")), key))
            self.db.executemany("UPDATE review SET result=?,selectable=?,selected=?,reason=?,payload=? WHERE id=?", changed)
            self.db.commit()
            self._count()
        return True

    def selected_ids(self):
        with self.lock:
            return {r[0] for r in self.db.execute("SELECT id FROM review WHERE selected=1")}

    def select_corrected(self, corrections):
        with self.lock:
            for correction in corrections:
                rows = self.db.execute(
                    "SELECT id FROM review WHERE kind='change' AND selectable=1 AND result IN ('add','update') "
                    "AND feature=? AND json_extract(payload,'$.key')=? "
                    "AND json_extract(payload,'$.source')=? AND json_extract(payload,'$.source_instance')=? "
                    "AND json_extract(payload,'$.provider')=? AND json_extract(payload,'$.instance')=?",
                    correction["identity"],
                ).fetchall()
                if len(rows) == 1:
                    self.select(correction["selected"], ids=[rows[0][0]])

    def recheck_details(self, previous, missing, *, limit=5):
        from itertools import islice

        details = []
        identity = ("key", "source", "source_instance", "provider", "instance", "scope", "operation")
        with self.lock:
            for rid in islice(iter(missing), limit):
                old = previous.rows.get(rid)
                if old is None:
                    continue
                where = " AND ".join(f"json_extract(payload,'$.{field}') IS ?" for field in identity)
                rows = self.db.execute(f"SELECT payload FROM review WHERE kind='change' AND feature=? AND {where} LIMIT 2",
                                       (old["feature"], *(old.get(field) for field in identity))).fetchall()
                entry = dict(key=old["key"], feature=old["feature"], provider=old["provider"], instance=old["instance"],
                             operation=old["operation"], reason="unavailable" if not rows else "ambiguous", fields=[])
                if len(rows) == 1:
                    current = json.loads(rows[0][0])
                    changed = []

                    def compare(left, right, path):
                        if len(changed) >= 20:
                            return
                        if isinstance(left, dict) and isinstance(right, dict):
                            for field in sorted(left.keys() | right.keys()):
                                child = f"{path}.{field}" if path else field
                                if field not in left or field not in right:
                                    if len(changed) < 20:
                                        changed.append(child)
                                else:
                                    compare(left[field], right[field], child)
                        elif json.dumps(left, sort_keys=True) != json.dumps(right, sort_keys=True):
                            changed.append(path)

                    for field in ("item", "before", "destination_label", "selectable", "reason"):
                        compare(old.get(field), current.get(field), field)
                    entry.update(reason="changed", fields=changed)
                details.append(entry)
        return details

    def close(self):
        with self.lock:
            self.cleanup()

    @staticmethod
    def _cleanup(db, path):
        db.close()
        if path is not None:
            path.unlink(missing_ok=True)
