/* assets/js/requests/model.js */
/* CrossWatch - My requests page data */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import { leftNow } from "../downloads/model.js";

const RANK = { downloading: 0, importing: 1, queued: 2, paused: 3, delayed: 4 };
const HAVE = ["available", "partly_available"];

export const titleKey = (media) => `${media.type}:${media.tmdb || `tvdb${media.tvdb}`}`;

export function progressOf(entry, now) {
  const { left, seconds } = leftNow(entry, now);
  return { percent: entry.size ? Math.max(0, Math.min(100, ((entry.size - left) * 100) / entry.size)) : 0, seconds };
}

export function keepSeen(before, after, now) {
  const known = new Map((before || []).map((row) => [row.id, row]));
  return after.map((row) => {
    const old = known.get(row.id);
    return { ...row, seenAt: old && old.left === row.left && old.state === row.state ? old.seenAt : now };
  });
}

function placeOf(row, live, seen) {
  if (live && live.state !== "problem") return "coming";
  if (live) return "wrong";
  if (row.state === "not_requested" || row.state === "not_monitored") return "wrong";
  if (HAVE.includes(row.state) && row.have) {
    if (!seen || seen.left) return "ready";
    if (row.state === "partly_available") return "looking";
    return row.more ? "soon" : "done";
  }
  return row.state === "waiting" ? "soon" : "looking";
}

export function arrange(rows, live, seen) {
  const groups = new Map();
  for (const row of rows) {
    const key = `${row.server}|${titleKey(row.media)}`;
    if (!groups.has(key)) groups.set(key, { key, rows: [] });
    groups.get(key).rows.push(row);
  }
  const out = { coming: [], wrong: [], ready: [], soon: [], looking: [], done: [] };
  const order = ["coming", "wrong", "ready", "looking", "soon", "done"];
  for (const { key, rows: asked } of groups.values()) {
    const places = asked.map((row) => ({ row, live: live.get(row.id), seen: seen.get(row.id), place: placeOf(row, live.get(row.id), seen.get(row.id)) }));
    places.sort((a, b) => order.indexOf(a.place) - order.indexOf(b.place) || (RANK[a.live?.state] ?? 9) - (RANK[b.live?.state] ?? 9) || b.row.asked_at - a.row.asked_at);
    const best = places[0];
    out[best.place].push({ key, ...best, media: best.row.media, server: best.row.server, ids: asked.map((row) => row.id), owners: [...new Set(asked.map((row) => row.owner))], asked: Math.max(...asked.map((row) => row.asked_at)) });
  }
  out.coming.sort((a, b) => RANK[a.live.state] - RANK[b.live.state] || (a.live.seconds || Infinity) - (b.live.seconds || Infinity) || b.asked - a.asked);
  out.ready.sort((a, b) => (b.row.done_at || b.asked) - (a.row.done_at || a.asked));
  out.soon.sort((a, b) => (a.row.date || "9").localeCompare(b.row.date || "9") || b.asked - a.asked);
  for (const name of ["wrong", "looking", "done"]) out[name].sort((a, b) => b.asked - a.asked);
  return out;
}

export const partOf = (group) => group.seen?.season != null ? { season: group.seen.season, episode: group.seen.episode }
  : group.live?.episodes?.[0] || (group.row.episodes[0] ? { season: group.row.episodes[0][0], episode: group.row.episodes[0][1] } : group.row.seasons.length ? { season: group.row.seasons[0] } : null);

export function hero(groups, lead, today, dayOf = (at) => at.slice(0, 10)) {
  const coming = groups.coming.find((group) => group.key === lead) || groups.coming[0];
  if (coming) return { kind: "coming", group: coming };
  if (groups.ready.length) return { kind: "ready", group: groups.ready[0] };
  const soon = groups.soon.find((group) => group.row.date && dayOf(group.row.date) >= today);
  if (soon) return { kind: "soon", group: soon };
  return groups.looking.length ? { kind: "looking", group: groups.looking[0] } : null;
}

export function notAsked(items, rows, kinds) {
  const asked = new Set(rows.filter((row) => row.mine).map((row) => titleKey(row.media)));
  return items.filter((item) => kinds.has(item.type) && !asked.has(titleKey(item)));
}

export function haveOf(rows) {
  const out = new Map();
  for (const row of rows) {
    const key = titleKey(row.media);
    if (out.get(key) !== "available") out.set(key, HAVE.includes(row.state) ? row.state : out.get(key) || "");
  }
  return out;
}

export function spotlight(popular, wanted, most = 8) {
  return (popular.length ? [...popular].sort((a, b) => a.rank - b.rank) : wanted).slice(0, most);
}
