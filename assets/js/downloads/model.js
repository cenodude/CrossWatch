/* assets/js/downloads/model.js */
/* CrossWatch - Downloads page data across all connected servers */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

export const DAYS = 14;
const RECENT_DAYS = 30;
const LOW_SHARE = 0.05;
const LOW_BYTES = 20 * 1024 ** 3;
const LOW_SHARE_BYTES = 100 * 1024 ** 3;
const HOUR = 3600;
const ARRIVES_WITHIN = 48 * HOUR * 1000;

const sum = (rows, key) => rows.reduce((total, row) => total + (Number(row[key]) || 0), 0);
const pad = (value) => String(value).padStart(2, "0");

export const firstType = (servers) => !servers.length || servers.some((server) => server.media_type === "movie") ? "movie" : "show";
export const mediaKey = (media) => media?.tmdb ? `${media.type}:${media.tmdb}` : media?.item_id ? `${media.type}#${media.item_id}` : "";

const plain = (text) => String(text || "").normalize("NFD").replace(/\p{M}/gu, "").toLowerCase();

export function matcher(query) {
  const words = plain(query).split(/\s+/).filter(Boolean);
  return (...texts) => {
    const text = plain(texts.join(" "));
    return words.every((word) => text.includes(word));
  };
}

export function isoDay(at = new Date()) {
  return `${at.getFullYear()}-${pad(at.getMonth() + 1)}-${pad(at.getDate())}`;
}

export function dayAfter(day, count) {
  const at = new Date(`${day}T12:00:00`);
  at.setDate(at.getDate() + count);
  return isoDay(at);
}

export function leftNow(transfer, now) {
  if (transfer.state !== "downloading" || !transfer.speed) return { left: transfer.left, seconds: transfer.seconds };
  const passed = Math.max(0, (now - (transfer.seenAt || now)) / 1000);
  const floor = Math.min(transfer.left, transfer.size * 0.01);
  const left = Math.max(floor, transfer.left - transfer.speed * passed);
  return { left, seconds: Math.max(left ? 1 : 0, Math.round(left / transfer.speed)) };
}

export function keepSamples(before, after, now) {
  const known = new Map((before || []).map((row) => [row.key, row]));
  return after.map((row) => {
    const old = known.get(row.key);
    const same = old && old.left === row.left && old.state === row.state;
    return { ...row, seenAt: same ? old.seenAt : now };
  });
}

export function groupTransfers(servers, queues) {
  const groups = new Map();
  for (const server of servers) {
    for (const transfer of queues.get(server.id)?.transfers || []) {
      if (transfer.problem) continue;
      const title = mediaKey(transfer.media);
      const key = `${server.id}|${title || transfer.key}`;
      if (!groups.has(key)) groups.set(key, { key, server, media: transfer.media, transfers: [], episodes: [] });
      const group = groups.get(key);
      group.transfers.push(transfer);
      for (const part of transfer.episodes || []) {
        if (!group.episodes.some((row) => row.season === part.season && row.episode === part.episode)) group.episodes.push(part);
      }
    }
  }
  const rank = { downloading: 0, importing: 1, queued: 2, paused: 3, delayed: 4 };
  const out = [...groups.values()].map((group) => {
    group.transfers.sort((a, b) => (rank[a.state] ?? 5) - (rank[b.state] ?? 5) || (a.seconds || Infinity) - (b.seconds || Infinity));
    group.episodes.sort((a, b) => a.season - b.season || a.episode - b.episode);
    group.state = group.transfers[0].state;
    group.size = sum(group.transfers, "size");
    return group;
  });
  return out.sort((a, b) => (rank[a.state] ?? 5) - (rank[b.state] ?? 5) || groupProgress(a, 0).seconds - groupProgress(b, 0).seconds);
}

export function groupProgress(group, now) {
  const rows = group.transfers.map((transfer) => ({ transfer, ...(now ? leftNow(transfer, now) : { left: transfer.left, seconds: transfer.seconds }) }));
  const size = sum(group.transfers, "size");
  const left = sum(rows, "left");
  return {
    percent: size ? Math.max(0, Math.min(100, ((size - left) * 100) / size)) : 0,
    seconds: Math.max(0, ...rows.map((row) => row.seconds || 0)),
    speed: sum(group.transfers, "speed"),
    left,
  };
}

export function problems(servers, queues) {
  const order = { retry: 0, remove: 1 };
  return servers.flatMap((server) => (queues.get(server.id)?.transfers || []).filter((row) => row.problem).map((transfer) => ({ server, transfer })))
    .sort((a, b) => (order[a.transfer.problem.fix] ?? 2) - (order[b.transfer.problem.fix] ?? 2));
}

export function arrivals(servers, found, { now = Date.now(), watched = false } = {}) {
  const groups = new Map();
  const seen = new Set();
  let hidden = 0;
  for (const server of servers) {
    for (const row of found.get(server.id)?.arrivals || []) {
      const at = Date.parse(row.at) || 0;
      const { media } = row;
      const title = mediaKey(media);
      const part = `${title}|${media.season ?? ""}|${media.episode ?? ""}`;
      if (!title || seen.has(part) || now - at > RECENT_DAYS * 86400000) continue;
      seen.add(part);
      if (row.watched && !watched) { hidden += 1; continue; }
      if (!groups.has(title)) groups.set(title, { key: title, server, media, at, quality: row.quality, episodes: [], watched: true });
      const group = groups.get(title);
      if (at > group.at) Object.assign(group, { at, quality: row.quality });
      group.watched = group.watched && !!row.watched;
      if (media.type === "show" && media.episode) group.episodes.push({ season: media.season, episode: media.episode, title: media.episode_title });
    }
  }
  for (const group of groups.values()) group.episodes.sort((a, b) => a.season - b.season || a.episode - b.episode);
  return { groups: [...groups.values()].sort((a, b) => b.at - a.at), hidden };
}

export function newArrivals(before, found) {
  return new Map([...found].filter(([id]) => before.has(id)).map(([id, data]) => [id, { arrivals: data.arrivals.filter((row) => !before.get(id).has(row.id)) }]));
}

export function upcomingDays(servers, found, today, dayOf = (at) => at.slice(0, 10)) {
  const days = Array.from({ length: DAYS }, (_, index) => ({ day: dayAfter(today, index), rows: [] }));
  const at = new Map(days.map((entry) => [entry.day, entry]));
  const seen = new Set();
  for (const server of servers) {
    for (const row of found.get(server.id)?.upcoming || []) {
      const entry = at.get(row.step === "episode" ? dayOf(row.at) : row.at.slice(0, 10));
      const once = `${row.step}|${mediaKey(row.media)}|${row.media.season ?? ""}|${row.media.episode ?? ""}|${entry?.day}`;
      if (!entry || seen.has(once)) continue;
      seen.add(once);
      const same = row.step === "episode" && entry.rows.find((one) => one.step === "episode" && mediaKey(one.media) === mediaKey(row.media));
      if (same) {
        same.count += 1;
        same.have = same.have && row.have;
        same.episodes.push(row.media);
      } else entry.rows.push({ ...row, server, count: 1, episodes: [row.media] });
    }
  }
  for (const entry of days) entry.rows.sort((a, b) => (a.step === "episode") - (b.step === "episode") || String(a.at).localeCompare(String(b.at)) || a.media.title.localeCompare(b.media.title));
  return days;
}

export function ahead(days, limit) {
  const found = new Map();
  for (const { day, rows } of days) {
    for (const row of rows) if (!row.have && row.step !== "cinema" && !found.has(mediaKey(row.media))) found.set(mediaKey(row.media), { ...row, day });
  }
  return [...found.values()].slice(0, limit);
}

export function disks(servers, states, queues) {
  const out = [];
  for (const server of servers) {
    const coming = (queues.get(server.id)?.transfers || []).filter((row) => ["downloading", "queued", "paused"].includes(row.state));
    const rows = states.get(server.id)?.storage || [];
    for (const row of rows) {
      const same = out.find((one) => one.total && one.total === row.total && Math.abs(one.free - row.free) <= Math.max(1, row.total * 0.002));
      const entry = same || { path: row.path, total: row.total, free: row.free, reachable: true, folders: [], servers: [], coming: 0 };
      if (!same) out.push(entry);
      entry.reachable = entry.reachable && row.reachable;
      entry.folders.push(...row.folders.filter((folder) => !entry.folders.includes(folder)));
      if (!entry.servers.includes(server)) entry.servers.push(server);
      if (rows.length === 1) entry.coming += sum(coming, "left");
    }
  }
  for (const entry of out) {
    entry.full = entry.reachable && entry.coming > entry.free;
    entry.low = entry.reachable && (entry.full || entry.free < LOW_BYTES || (entry.free < LOW_SHARE_BYTES && entry.total > 0 && entry.free / entry.total < LOW_SHARE));
  }
  return out;
}

export function nextUp(shows, servers, queues) {
  const busy = comingItems(servers, queues);
  return (shows || []).map((show) => ({ ...show, episodes: show.episodes.filter((part) => !busy.has(`${show.server}|${part.id}`)) }))
    .filter((show) => show.episodes.length);
}

export function comingItems(servers, queues) {
  return new Set(servers.flatMap((server) => (queues.get(server.id)?.transfers || []).flatMap((row) => (row.items || []).map((id) => `${server.id}|${id}`))));
}

const ORDER = {
  newest: (a, b) => String(b.media.date || "").localeCompare(String(a.media.date || "")),
  oldest: (a, b) => (a.media.date || "9").localeCompare(b.media.date || "9"),
  title: (a, b) => String(a.media.title).localeCompare(String(b.media.title)),
};

export function groupMissing(rows, coming = new Set(), order = "") {
  const groups = new Map();
  for (const { server, item, page = 1 } of rows) {
    const key = `${server.id}|${mediaKey(item.media) || item.id}`;
    if (!groups.has(key)) groups.set(key, { key, server, media: item.media, why: item.why, page, items: [], coming: 0 });
    const group = groups.get(key);
    group.why = group.why || item.why;
    if (group.items.some((one) => one.id === item.id)) continue;
    const busy = coming.has(`${server.id}|${item.id}`);
    group.items.push({ ...item, busy });
    group.coming += Number(busy);
  }
  for (const group of groups.values()) group.items.sort((a, b) => (a.media.season || 0) - (b.media.season || 0) || (a.media.episode || 0) - (b.media.episode || 0));
  return [...groups.values()].sort((a, b) => a.page - b.page || (ORDER[order]?.(a, b) ?? 0));
}

export function groupActivity(rows) {
  const out = [];
  for (const row of [...rows].sort((a, b) => b.at.localeCompare(a.at))) {
    const last = out.at(-1);
    const same = last && last.server === row.server && last.event === row.event && mediaKey(last.media) && mediaKey(last.media) === mediaKey(row.media)
      && Date.parse(last.at) - Date.parse(row.at) < HOUR * 1000 && (row.event !== "failed" || last.reason === row.reason);
    if (same) {
      if (row.media.episode && !last.episodes.some((part) => part.season === row.media.season && part.episode === row.media.episode)) last.episodes.push(row.media);
    } else out.push({ ...row, episodes: row.media.episode ? [row.media] : [] });
  }
  for (const row of out) row.episodes.sort((a, b) => a.season - b.season || a.episode - b.episode);
  return out;
}

export function joinArrivals(rows) {
  const parts = (row) => row.episodes.map((part) => `${part.season}.${part.episode}`);
  const done = rows.filter((row) => row.event === "imported" && mediaKey(row.media)).map((row) => ({ row, at: Date.parse(row.at), parts: new Set(parts(row)) }));
  return rows.filter((row) => {
    if (row.event !== "grabbed") return true;
    const at = Date.parse(row.at);
    return !done.some((one) => one.row.server === row.server && mediaKey(one.row.media) === mediaKey(row.media) && one.at >= at && one.at - at < ARRIVES_WITHIN && parts(row).every((part) => one.parts.has(part)));
  });
}

export function groupLog(rows) {
  const out = [];
  const single = (row) => row.media.type === "show" && row.media.episode && !(row.media.count > 1);
  for (const row of rows) {
    const last = out.at(-1);
    if (last?.episodes.length && single(row) && ["rule", "outcome", "kind", "instance"].every((name) => last[name] === row[name])
      && mediaKey(last.media) && mediaKey(last.media) === mediaKey(row.media) && Math.abs(last.at - row.at) < HOUR) last.episodes.push(row.media);
    else out.push({ ...row, episodes: single(row) ? [row.media] : [] });
  }
  for (const row of out) row.episodes.sort((a, b) => a.season - b.season || a.episode - b.episode);
  return out;
}

export function episodeRange(parts) {
  if (!parts.length) return null;
  const [first, last] = [parts[0], parts.at(-1)];
  const season = parts.every((part) => part.season === first.season) ? first.season : null;
  const unbroken = season != null && last.episode - first.episode === parts.length - 1;
  return { first, last, season, unbroken, count: parts.length };
}

export function shortRange(parts) {
  const rows = [...parts].sort((a, b) => a.season - b.season || a.episode - b.episode);
  const range = episodeRange(rows);
  if (!range) return "";
  if (range.count === 1) return `S${range.first.season}.E${range.first.episode}`;
  if (range.unbroken) return `S${range.season}.E${range.first.episode}-E${range.last.episode}`;
  return range.season != null ? `S${range.season}` : `S${range.first.season}-S${range.last.season}`;
}
