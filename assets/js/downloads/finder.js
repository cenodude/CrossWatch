/* assets/js/downloads/finder.js */
/* CrossWatch - Follows running searches until they found something or not */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

const FIRST = 2500;
const EVERY = 4000;
const GIVE_UP = 15 * 60000;
const MISSES = 4;

const pause = (time) => new Promise((resolve) => setTimeout(resolve, time));

export function createFinder({ read, settled, coming, change, alive = () => true, first = FIRST, every = EVERY }) {
  const marks = new Map();

  function mark(job, group, state) {
    if (marks.get(group.key)?.job === job) marks.set(group.key, { job, state, found: group.found.size, total: group.items.length, quality: group.quality });
  }

  function take(groups, part, rows) {
    for (const row of rows) {
      const item = `${part.server}|${row.id}`;
      for (const group of groups) {
        if (!group.items.includes(item)) continue;
        group.found.add(item);
        group.quality ||= row.quality;
      }
    }
  }

  async function follow(parts, wanted) {
    const job = Symbol("search");
    const groups = wanted.map((group) => ({ ...group, found: new Set(), quality: "" }));
    const open = parts.map((part) => ({ ...part, misses: 0 }));
    const until = Date.now() + GIVE_UP;
    let broken = !open.length;
    for (const group of groups) { marks.set(group.key, { job }); mark(job, group, "searching"); }
    change();
    await pause(first);
    while (open.length && alive() && Date.now() < until) {
      await Promise.all([...open].map(async (part) => {
        const data = await read(part);
        if (data.ok) {
          part.misses = 0;
          take(groups, part, data.found);
          broken ||= data.broken;
          if (data.done) open.splice(open.indexOf(part), 1);
          return;
        }
        part.misses += 1;
        if (part.misses < MISSES) return;
        broken = true;
        open.splice(open.indexOf(part), 1);
      }));
      for (const group of groups) if (group.found.size === group.items.length) mark(job, group, "found");
      if (alive()) change();
      if (open.length) await pause(every);
    }
    if (!alive()) return null;
    await settled();
    if (!alive()) return null;
    broken ||= open.length > 0;
    for (const group of groups) {
      for (const item of coming(group)) group.found.add(item);
      mark(job, group, group.found.size ? "found" : broken ? "broken" : "none");
    }
    change();
    return { groups, found: groups.filter((group) => group.found.size).length, broken };
  }

  return { marks, follow };
}

export function searchParts(results) {
  return (results || []).filter((row) => row.ok && row.search?.commands?.length).map((row) => ({ server: row.server || `${row.provider}:${row.instance}`, ...row.search }));
}
