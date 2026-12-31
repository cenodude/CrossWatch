# cw_platform/orchestrator/_episode_groups.py
# CrossWatch - History episode groups in ordinary and interactive synchronization
# Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
from __future__ import annotations

from ..episode_identity import conflicts, not_ignored, summary
from ..episode_groups import check_corrections, endpoint, plan_group, tokens, validate_groups, watched
from ..history_events import history_event_key, split_history_event_key
from ..id_map import canonical_key
from ..local_db import episode_groups as storage
from ..local_db.manual_policy import load_policy
from ..local_db.ttl_dedupe import clear_namespace, once_per_ttl
from ._interactive import fingerprint
from ._specials import specials_excluded
from ._pairs_utils import filter_manual_block, merge_manual_adds


def note_identity_conflicts(ctx, feature, indexes, adds, blocks, *, announce=False, ignored=None):
    if feature != "history":
        return
    views = [{key: item for key, item in merge_manual_adds(index, extra).items() if str(key).lower() not in blocked}
             for index, extra, blocked in zip(indexes, adds, blocks)]
    found = conflicts(*views)
    rows = not_ignored(found, ignored)
    scope = getattr(ctx.state_store, "pair_scope", None)
    review = getattr(ctx, "interactive", None)
    if announce and scope and review is None:
        base, namespace = ctx.state_store.base_path, f"history_identity:{scope}"
        if not found:
            clear_namespace(base, namespace)
        elif rows and all([once_per_ttl(base, namespace, known, ttl_seconds=315360000)
                           for known in {fingerprint(sorted(key for key, _, _ in part)) for part in (found, rows)}]):
            ctx.emit_info(f"[!] History: {summary(rows)}")
            ctx.emit("history:episode_identity", feature=feature, count=len(rows), reason=summary(rows))
    if not rows:
        return
    ctx.emit("debug", msg="history.episode_identity_conflict", feature=feature, count=len(rows))
    if review is not None:
        review.notices.append(dict(event="history:episode_identity", feature="history", reason=summary(rows), provider=""))


COMBINE_BLOCKED = ("Plays can't be combined on a pair with History rewatches. "
                   "Map the combined episode on the source side, or disable History rewatches.")


GROUP_IGNORED = "An episode in this group is ignored for this pair."


def _is_ignored(episode, ignored):
    return bool(ignored) and ignored.rule_for({"type": "episode", **episode}) is not None


def group_ignored(group, ignored):
    sides = [group[side]["episodes"] for side in ("source", "target")]
    size = max(map(len, sides))
    return any(len(side) == size and all(_is_ignored(episode, ignored) for episode in side) for side in sides)


def _reason(group, order, feature, fcfg, blocks, blocked, ignored=None):
    if any(_is_ignored(episode, ignored) for side in ("source", "target") for episode in group[side]["episodes"]):
        return GROUP_IGNORED
    if any(len(filter_manual_block(group[side]["episodes"], set((blocks or [(), ()])[index]))) != len(group[side]["episodes"])
           for side, index in zip(("source", "target"), order)):
        return "An episode in this group is blocked for this pair."
    if specials_excluded(feature, fcfg) and any(ep["season"] == 0 for side in ("source", "target") for ep in group[side]["episodes"]):
        return "This group includes specials excluded by the pair."
    return blocked


def _same_show(left, right):
    mine = {(key, str(value).lower()) for key, value in left["episodes"][0]["show_ids"].items()}
    return bool(mine & {(key, str(value).lower()) for key, value in right["episodes"][0]["show_ids"].items()})


class HistoryGroups:
    def __init__(self, ctx, feature, endpoints, indexes, *, reverse=False, blocked="", fcfg=None, blocks=None, translate=False, ignored=None):
        self.ctx = ctx
        self.endpoints = endpoints
        self.ignored = ignored
        self.groups = []
        self.kept = [{}, {}]
        self.adds = [[], []]
        self.states = {}
        self.deferred = set()
        self.tokens = [set(), set()]
        self.translate = bool(translate)
        self.writable = not blocked and not self.translate
        self.rules = {}
        self.guard = set()
        self.made = {}
        self.collided = set()
        self.held = set()
        self.viewing_blocks = {str(key).lower() for key in (blocks or [(), ()])[0]}
        self.scope = getattr(ctx.state_store, "pair_scope", None)
        pair_id = getattr(ctx.state_store, "mapping_pair_id", "")
        if feature != "history" or not pair_id or not self.scope:
            return
        policy = load_policy(ctx.state_store.base_path)
        raw = ((policy.get("pairs") or {}).get(pair_id) or {}).get("episode_groups") or []
        self.groups = validate_groups(raw)
        if not self.groups:
            return
        check_corrections(policy, pair_id, self.groups, viewings=False)
        if self.translate:
            self._translation(feature, fcfg, blocks, indexes)
            return
        for group in self.groups:
            for side in ("source", "target"):
                if endpoint(group[side]) not in endpoints:
                    raise ValueError("Episode group provider instances no longer match this sync pair")
                self.tokens[endpoints.index(endpoint(group[side]))].update(
                    token for episode in group[side]["episodes"] for token in tokens(episode))
        lookups = [{}, {}]
        for index, items in enumerate(indexes):
            for key, item in items.items():
                shared = self.tokens[index] & tokens(item)
                if shared:
                    self.kept[index][key] = item
                    for token in shared:
                        lookups[index].setdefault(token, {})[key] = item
        previous = storage.load(ctx.state_store.base_path, self.scope)
        for group in self.groups:
            sides = [endpoint(group[side]) for side in ("source", "target")]
            if set(sides) != set(endpoints):
                raise ValueError("Episode group provider instances no longer match this sync pair")
            order = [endpoints.index(side) for side in sides]
            current = {side: {key: item for episode in group[side]["episodes"] for token in tokens(episode)
                              for key, item in lookups[index].get(token, {}).items()}
                       for side, index in zip(("source", "target"), order)}
            signature = fingerprint({side: dict(endpoint=endpoint(group[side]), episodes=sorted(
                sorted(tokens(episode)) for episode in group[side]["episodes"])) for side in ("source", "target")})
            old = previous.get(group["id"]) or {}
            if old.get("mapping") != signature:
                old = {}
            group_blocked = _reason(group, order, feature, fcfg, blocks, blocked, self.ignored)
            planned, state, reason = plan_group(group, current, old, reverse=True, blocked=group_blocked)
            self.states[group["id"]] = {**state, "mapping": signature}
            if group_blocked:
                self.deferred.add(group["id"])
                self.states[group["id"]] = old
            for side, index in zip(("source", "target"), order):
                if reverse or index == 1:
                    self.adds[index].extend(planned[side])
            if group_ignored(group, self.ignored):
                continue
            if reason:
                ctx.emit("writes:skipped", feature="history", reason=f"{group['name']}: {reason}",
                         episode_group=group["id"], count=1)
            review = getattr(ctx, "interactive", None)
            single = all(len(group[side]["episodes"]) == 1 for side in ("source", "target"))
            if review is not None and (reason or not single or any(planned.values())):
                counts = " / ".join(f"{group[side]['provider']}: {sum(state['coverage'][side])}/{len(state['coverage'][side])} parts watched"
                                    for side in ("source", "target"))
                review.notices.append(dict(event="history:episode_group", feature="history",
                                           reason=f"{group['name']} — {reason or counts}", provider=""))

    def _translation(self, feature, fcfg, blocks, indexes):
        for group in self.groups:
            sides = {endpoint(group[side]): side for side in ("source", "target")}
            if set(sides) != set(self.endpoints):
                raise ValueError("Episode group provider instances no longer match this sync pair")
            here, there = sides[self.endpoints[0]], sides[self.endpoints[1]]
            order = [self.endpoints.index(endpoint(group[side])) for side in ("source", "target")]
            reason = _reason(group, order, feature, fcfg, blocks, "", self.ignored)
            if not reason and len(group[here]["episodes"]) > 1:
                reason = COMBINE_BLOCKED
            members = [{token for episode in group[side]["episodes"] for token in tokens(episode)} for side in (here, there)]
            self.tokens[0].update(members[0])
            if reason:
                self.tokens[1].update(members[1])
                if group_ignored(group, self.ignored):
                    continue
                self.ctx.emit("writes:skipped", feature="history", reason=f"{group['name']}: {reason}",
                              episode_group=group["id"], count=1)
                review = getattr(self.ctx, "interactive", None)
                if review is not None:
                    review.notices.append(dict(event="history:episode_group", feature="history",
                                               reason=f"{group['name']} — {reason}", provider=""))
                continue
            self.rules.update(dict.fromkeys(members[0], (members[0], group, there, _same_show(group[here], group[there]))))
            self.guard.update(members[1])
        self.guard.update(self.tokens[1])
        for index, items in enumerate(indexes):
            for key, item in items.items():
                if self.tokens[index] & tokens(item):
                    self.kept[index][key] = item

    def _translated(self, key, item, rule):
        group, there, same = rule[1:]
        event = split_history_event_key(key)
        for episode in group[there]["episodes"]:
            show_ids = {**(item.get("show_ids") or {}), **episode["show_ids"]} if same else dict(episode["show_ids"])
            row = {"type": "episode", "show_ids": show_ids, "season": episode["season"], "episode": episode["episode"]}
            row.update({field: item[field] for field in ("series_title", "series_year", "watched_at", "last_watched_at",
                                                         "watched", "_cw_watched_state") if item.get(field) is not None})
            base = canonical_key(row)
            target = f"{base}@{event[1]}" if event and base else history_event_key(row)
            if target:
                yield target, row

    def contains(self, index, item):
        return bool(self.tokens[index] & tokens(item))

    def strip(self, index, items):
        if not self.groups:
            return items
        if not self.translate:
            return {key: item for key, item in items.items() if not self.contains(index, item)}
        out, grouped, made = {}, [], set()
        for key, item in items.items():
            shared = self.tokens[index] & tokens(item)
            if not shared:
                out[key] = item
            elif index == 0:
                grouped.append((key, item, shared))
        for key, item, shared in grouped:
            rule = next((self.rules[token] for token in sorted(shared) if token in self.rules), None)
            for target, row in self._translated(key, item, rule) if rule else ():
                if target in out:
                    if target not in made:
                        self.collided.add(target.lower())
                    continue
                out[target] = row
                made.add(target)
                self.made[target.lower()] = rule[1]["name"]
                if str(key).lower() in self.viewing_blocks:
                    self.held.add(target.lower())
        return out

    def ordinary(self, index, items):
        if not self.groups:
            return items
        if not self.translate:
            return [item for item in items if not self.contains(index, item)]
        out = []
        for item in items:
            event = str(item.get("_cw_event_key") or "").lower()
            name = self.made.get(event)
            if event in self.held:
                continue
            if name:
                out.append({**item, "_cw_episode_group": name})
            elif not ((self.guard if index else self.tokens[0]) & tokens(item)):
                out.append(item)
        return out

    def removals(self, index, items):
        if self.translate:
            return [item for item in items if not self.contains(index, item)]
        return self.ordinary(index, items)

    def unblocked(self, items, blocks):
        grouped = [item for item in items if item.get("_cw_episode_group")]
        return filter_manual_block([item for item in items if not item.get("_cw_episode_group")], blocks) + grouped

    def restore(self, index, items):
        if not self.groups:
            return items
        if not self.translate:
            return {**self.strip(index, items), **self.kept[index]}
        made = set(self.made) - self.collided if index == 0 else set()
        return {**{key: item for key, item in items.items()
                   if str(key).lower() not in made and not self.contains(index, item)}, **self.kept[index]}

    def commit(self, indexes):
        if not self.groups or not self.writable:
            return
        seen = [{token for item in index.values() if watched(item) for token in tokens(item)} for index in indexes]
        for group in self.groups:
            if group["id"] in self.deferred:
                continue
            state = self.states[group["id"]]
            states = {side: [bool(tokens(episode) & seen[self.endpoints.index(endpoint(group[side]))]) for episode in group[side]["episodes"]]
                      for side in ("source", "target")}
            state["coverage"] = states
            if all(all(values) for values in states.values()) or not any(any(values) for values in states.values()):
                state["held"] = False
        storage.save(self.ctx.state_store.base_path, self.scope, self.states)
