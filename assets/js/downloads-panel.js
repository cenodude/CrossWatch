/* assets/js/downloads-panel.js */
/* CrossWatch - Radarr and Sonarr downloads tab for a single title */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const P = (key, vars) => T(`library.downloads.panel.${key}`, vars);
  const D = (key, vars) => T(`library.downloads.${key}`, vars);
  const X = (key, vars) => D(`delete.${key}`, vars);
  const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch]));
  const icon = (name) => `<span class="material-symbols-rounded" aria-hidden="true">${esc(name)}</span>`;
  const FIRST_RELEASES = 12;
  const FIRST_TRANSFERS = 2;
  const RELOAD_AFTER = 1500;
  const hide = "this.style.display='none'";
  const fallback = "this.onerror=null;this.src='/assets/img/placeholder_poster.svg?v=2'";
  const QUEUE_AFTER = 7000;
  const refOf = (row) => `${String(row.kind).toUpperCase()}:${row.instance}`;
  const shown = (row) => (row.seasons || []).filter((season) => season.episodes > 0 || season.available > 0);

  function sizeText(bytes) {
    const gb = (Number(bytes) || 0) / 1024 ** 3;
    if (gb <= 0) return "";
    const say = (value, digits, unit) => `${new Intl.NumberFormat((window.CW?.I18n || window.__cwI18n)?.locale || undefined, { maximumFractionDigits: digits }).format(value)} ${unit}`;
    if (gb >= 1024) return say(gb / 1024, 1, "TB");
    return gb >= 1 ? say(gb, gb >= 100 ? 0 : 1, "GB") : say(Math.max(1, gb * 1024), 0, "MB");
  }

  const button = (act, symbol, label, data = {}, { cls = "", text = false, busy = false } = {}) => {
    const attrs = Object.entries(data).map(([key, value]) => ` data-dl-${key}="${esc(value)}"`).join("");
    return `<button type="button" class="cw-mm-btn${text ? "" : " is-icon"}${cls ? ` ${cls}` : ""}" data-dl-act="${act}"${attrs}${busy ? " disabled" : ""} title="${esc(label)}" aria-label="${esc(label)}">${icon(busy ? "progress_activity" : symbol)}${text ? `<span>${esc(label)}</span>` : ""}</button>`;
  };

  function create({ type, tmdb, item, date, render, admin, canRequest, openDialog, refresh, art, focus = null }) {
    const movie = type === "movie";
    const scope = window.CW?.ProfileViewAs?.scope || String;
    const open = new Map();
    const busy = new Set();
    const profiles = new Map();
    let rows = null;
    let failed = false;
    let picker = null;
    let picks = 0;
    let allTransfers = false;
    let wanted = focus;
    let alive = true;

    const keyOf = (ref, season) => `${ref}|${season}`;
    const rowOf = (ref) => (rows || []).find((row) => refOf(row) === ref);
    const query = (path, values) => fetch(scope(`/api/requests/${path}?${new URLSearchParams({ tmdb, ...values })}`), { credentials: "same-origin", cache: "no-store" }).then((res) => res.json()).catch(() => null);
    const toast = (text, ok = true) => window.CW.ItemActions.say(text, ok);
    async function reread() {
      const read = alive;
      await (read ? refresh() : query("title", { media_type: type }));
      window.dispatchEvent(new CustomEvent("cw:downloads-changed", { detail: { type, tmdb: String(tmdb), read } }));
    }

    async function loadSeason(ref) {
      const view = open.get(ref);
      if (!view) return;
      const turn = view.turn = (view.turn || 0) + 1;
      const data = await query("episodes", { server: ref, season: view.season });
      if (!alive || open.get(ref) !== view || turn !== view.turn) return;
      if (data?.ok) Object.assign(view, { episodes: data.episodes || [], error: "" });
      else if (!view.episodes) view.error = data?.error || "unreachable";
      await render();
    }

    async function openSeason(ref, season, show = false) {
      const view = { ref, season };
      open.set(ref, view);
      await loadSeason(ref);
      if (show && alive && open.get(ref) === view) [...document.querySelectorAll(".cw-dlp-season.is-open")].find((node) => node.dataset.mmKey === keyOf(ref, season))?.scrollIntoView({ block: "nearest" });
    }

    function update(next, error = false) {
      failed = error && !next;
      if (!next || next === rows) return;
      const before = rows;
      rows = next;
      for (const view of open.values()) {
        const mark = (list) => {
          const row = (list || []).find((entry) => refOf(entry) === view.ref);
          const season = (row?.seasons || []).find((entry) => entry.number === view.season);
          return JSON.stringify([season?.available, season?.monitored, row?.monitored, (row?.downloads || []).map((entry) => entry.episodes)]);
        };
        if (before && mark(before) !== mark(rows)) void loadSeason(view.ref);
      }
      if (wanted && !movie && wanted.season != null) {
        const at = wanted;
        wanted = null;
        for (const row of rows) {
          if (shown(row).some((season) => season.number === at.season) && !open.has(refOf(row))) void openSeason(refOf(row), at.season);
        }
      }
      if (admin) for (const row of rows) if (row.item_id && !profiles.has(refOf(row))) void loadProfiles(refOf(row));
    }

    async function loadProfiles(ref) {
      profiles.set(ref, []);
      const data = await query("options", { server: ref });
      if (!alive) return;
      if (!data?.ok) { profiles.delete(ref); return; }
      profiles.set(ref, data.options?.quality_profiles || []);
      render();
    }

    function lead(row) {
      const info = window.CW.ItemActions.downloadState(row, movie);
      const seasons = shown(row).filter((season) => season.number > 0);
      const missing = seasons.some((season) => season.monitored && season.wanted > season.available);
      const sum = (key) => seasons.reduce((total, season) => total + (Number(season[key]) || 0), 0);
      const total = sum("episodes");
      const counted = !movie && row.item_id && total ? D("episodes", { done: sum("available"), count: total }) : "";
      const text = counted && row.state !== "not_monitored" ? counted : info.state === "downloading" && !info.stuck ? D("panel.downloading") : info.text;
      return { ...info, text, missing, counted: counted && counted !== text ? counted : "" };
    }

    function facts(row, info) {
      const parts = movie
        ? [row.quality, sizeText(row.size), row.added ? P("added", { date: date(row.added) }) : ""]
        : [info.counted, sizeText(row.size), row.added ? P("added", { date: date(row.added) }) : ""];
      const list = parts.filter(Boolean);
      return (list.length ? `<p class="cw-dlp-facts">${list.map((text) => `<span>${esc(text)}</span>`).join("")}</p>` : "") + (info.note ? `<p class="cw-dlp-facts">${esc(info.note)}</p>` : "");
    }

    function timeline(row) {
      if (!movie || !row.item_id) return "";
      const today = new Date().toISOString().slice(0, 10);
      const releases = [["stepCinema", "theaters", row.cinema], ["stepDigital", "devices", row.digital], ["stepDisc", "album", row.physical]]
        .filter(([, , day]) => day).sort((a, b) => a[2].localeCompare(b[2]));
      const steps = releases.map(([key, symbol, day]) => ({ symbol, label: P(key), text: date(day), done: day <= today }));
      const have = row.state === "available";
      const file = { symbol: have ? "download_done" : row.state === "downloading" ? "downloading" : "download", label: T("profile.calendar.download.have"), text: have && row.downloaded ? date(row.downloaded) : "", done: have };
      steps.splice(have ? releases.filter(([, , day]) => day <= (row.downloaded || today)).length : steps.length, 0, file);
      if (steps.length < 2) return "";
      const at = have ? steps.indexOf(file) : steps.findLastIndex((step) => step.done);
      return `<ol class="cw-dlp-timeline">${steps.map((step, index) => `<li class="${step.done ? "is-done" : ""}${step.done && steps[index + 1]?.done ? " is-past" : ""}"${index === at ? ' aria-current="step"' : ""}><span class="cw-dlp-dot">${icon(step.symbol)}</span><strong>${esc(step.label)}</strong><span class="cw-dlp-sub">${esc(step.text)}</span></li>`).join("")}</ol>`;
    }

    const moreButton = (what, label, data = {}, cls = "") => button("more", "more_horiz", `${label}: ${P("more")}`, { what, ...data }, { cls: `cw-dlp-more${cls ? ` ${cls}` : ""}` }).replace("<button ", '<button aria-haspopup="menu" ');

    function headActions(row, info) {
      const ref = refOf(row);
      const out = [];
      if (canRequest && !row.item_id && info.can) out.push(button("dialog", "download", D("action"), { ref }, { text: true, cls: "is-primary" }));
      if (canRequest && row.item_id) {
        const working = busy.has(`search|${ref}||`);
        if (movie && info.can) out.push(button("search", row.monitored ? "search" : "download", row.monitored ? P("searchAgain") : D("action"), { ref }, { text: true, cls: "is-primary", busy: working }));
        else if (!movie) {
          if (row.monitored && row.state !== "not_monitored") {
            if (info.missing) out.push(button("search", "search", P("searchMissing"), { ref }, { text: true, cls: "is-primary", busy: working }));
          } else if (info.can) out.push(button("dialog", "download", D("action"), { ref }, { text: true, cls: "is-primary" }));
        }
      }
      if (admin && row.item_id) out.push(moreButton("title", row.label, { ref }));
      return out.join("");
    }

    function transferCard({ row, entry }) {
      const ref = refOf(row);
      const info = window.CW.ItemActions.downloadState({ state: "downloading", downloads: [{ ...entry, stuck: false }] }, movie);
      const count = entry.episodes?.length || 0;
      const one = count < 2 && entry.episode ? entry.episode : null;
      const season = one ? one.season : entry.seasons?.length === 1 ? entry.seasons[0] : null;
      const name = movie ? item().title : one ? `S${one.season}.E${one.number}${one.title ? ` – ${one.title}` : ""}` : [season == null ? "" : seasonName(season), count ? T("profile.media.count.episode", { count }) : ""].filter(Boolean).join(", ") || item().title;
      const first = entry.episode;
      const picture = (first && art.still(first.season, first)) || art.backdrop();
      const percent = Number(entry.percent) || 0;
      const working = busy.has(`cancel|${ref}|${entry.id}`);
      const tools = admin && entry.id ? `${entry.fix === "retry" ? button("retry", "autorenew", P("retry"), { ref, id: entry.id }, { text: true, cls: "is-primary", busy: working }) : ""}${moreButton("transfer", name, { ref, id: entry.id })}` : "";
      const state = [entry.stuck ? D("stuck") : P("now"), rows.length > 1 ? row.label : ""].filter(Boolean).join(" · ");
      return `<li class="cw-dlp-now${entry.stuck ? " is-stuck" : ""}" data-mm-key="${esc(`${ref}|${entry.id || entry.name || name}`)}"><span class="cw-dlp-now-art"><img src="${esc(picture)}" alt="" decoding="async" onerror="${hide}"></span><div class="cw-dlp-now-body"><span class="cw-dlp-now-state">${icon(entry.stuck ? "error" : "downloading")}${esc(state)}</span><strong>${esc(name)}</strong>${entry.name ? `<span class="cw-dlp-sub">${esc(entry.name)}</span>` : ""}${entry.problem ? `<p>${esc(entry.problem)}</p>` : ""}<div class="cw-dlp-now-foot"><div><b>${esc(entry.stuck ? D("percent", { percent }) : info.text)}</b><span class="cw-dlp-track" role="progressbar" aria-label="${esc(name)}" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${percent}"><i style="width:${percent}%"></i></span></div>${tools ? `<div class="cw-dlp-tools">${tools}</div>` : ""}</div></div></li>`;
    }

    function transfers() {
      const list = rows.flatMap((row) => (row.downloads || []).map((entry) => ({ row, entry }))).sort((a, b) => Number(b.entry.stuck) - Number(a.entry.stuck) || b.entry.percent - a.entry.percent);
      if (!list.length) return "";
      const some = allTransfers ? list : list.slice(0, FIRST_TRANSFERS);
      return `<div class="cw-dlp-live"><ul class="cw-dlp-transfers">${some.map(transferCard).join("")}</ul>${some.length < list.length ? button("transfers-all", "expand_more", P("showAll", { count: list.length }), {}, { text: true }) : ""}</div>`;
    }

    function releaseList(key) {
      if (picker?.key !== key) return "";
      const name = rowOf(picker.ref)?.label || "";
      let body;
      if (!picker.rows && !picker.error) body = `<p class="cw-mm-muted" role="status">${esc(P("releasesLoading"))}</p>`;
      else if (picker.error) body = `<p class="cw-mm-muted" role="status">${esc(window.CW.ItemActions.downloadError(picker.error, name))}</p>${button("releases-again", "refresh", T("profile.media.tryAgain"), {}, { text: true })}`;
      else if (!picker.rows.length) body = `<p class="cw-mm-muted" role="status">${esc(P("releasesNone"))}</p>`;
      else {
        const list = picker.all ? picker.rows : picker.rows.slice(0, FIRST_RELEASES);
        body = `<ul class="cw-dlp-releases">${list.map((row, index) => {
          const about = [row.quality, sizeText(row.size), P("age", { count: row.age_days }), row.indexer, row.seeders == null ? "" : P("seeders", { count: row.seeders })].filter(Boolean);
          return `<li class="${row.rejected ? "is-skipped" : ""}" data-mm-key="${esc(`${row.indexer_id}|${row.guid}`)}"><div><strong>${esc(row.title)}</strong><span class="cw-dlp-sub">${about.map((text) => `<span>${esc(text)}</span>`).join("")}</span>${row.rejected ? `<p>${esc(P("skips", { name, reason: row.reasons.join(". ") }))}</p>` : ""}</div>${button("grab", "download", P("grab"), { index }, { busy: busy.has(`grab|${index}`) })}</li>`;
        }).join("")}</ul>${list.length < picker.rows.length ? button("releases-all", "expand_more", P("showAll", { count: picker.rows.length }), {}, { text: true }) : ""}`;
      }
      return `<section class="cw-dlp-picker" aria-label="${esc(P("pickRelease"))}"><div class="cw-dlp-picker-head"><strong>${esc(P("pickRelease"))}</strong>${button("releases-close", "close", T("common.actions.close"), {}, { cls: "cw-dlp-quiet" })}</div>${body}</section>`;
    }

    function episodeHtml(row, season, entry) {
      const ref = refOf(row);
      const transfer = (row.downloads || []).find((one) => (one.episodes || []).includes(entry.id));
      const state = transfer ? "downloading" : entry.state;
      const have = state === "available";
      const text = { available: sizeText(entry.size), downloading: transfer?.stuck ? D("stuck") : D("panel.downloading"), missing: D("missing"), requested: P("notAired"), not_monitored: D("notMonitored") }[state] || "";
      const label = `S${season}.E${entry.number}`;
      const key = `${ref}|${season}|${entry.id}`;
      const picture = art.still(season, entry);
      const get = canRequest && (state === "missing" || state === "not_monitored") ? button("episode", "download", D("action"), { ref, season, id: entry.id }, { text: true, cls: "cw-dlp-get", busy: busy.has(`search|${key}`) }).replace(`aria-label="${esc(D("action"))}"`, `aria-label="${esc(`${label}: ${D("action")}`)}"`) : "";
      const badge = have ? `<span class="cw-dlp-badge">${icon("check")}${esc(entry.quality || D("available"))}</span>` : transfer ? `<span class="cw-dlp-badge">${icon("downloading")}${esc(D("percent", { percent: transfer.percent || 0 }))}</span>` : state === "requested" ? `<span class="cw-dlp-badge">${icon("schedule")}${esc(date(entry.date) || P("notAired"))}</span>` : "";
      const focused = focus?.season === season && focus?.episode === entry.number;
      return `<li class="cw-dlp-episode is-${state === "available" ? "have" : esc(state)}${focused ? " is-focus" : ""}" data-mm-key="${esc(key)}"${focused ? ' aria-current="true"' : ""}><div class="cw-dlp-still">${picture ? `<img src="${esc(picture)}" alt="" loading="lazy" decoding="async" onerror="${hide}">` : ""}<b aria-hidden="true">${esc(entry.number)}</b>${badge}${get}${transfer ? `<span class="cw-dlp-track"><i style="width:${Number(transfer.percent) || 0}%"></i></span>` : ""}</div><div class="cw-dlp-episode-text"><strong>${esc(entry.number)}. ${esc(entry.title)}</strong><span class="cw-dlp-sub">${[entry.date && state !== "requested" ? date(entry.date) : "", text].filter(Boolean).map((part) => `<span>${esc(part)}</span>`).join("")}</span></div>${admin ? moreButton("episode", label, { ref, season, id: entry.id }, "cw-dlp-quiet") : ""}</li>${picker?.key === key ? `<li class="cw-dlp-wide" data-mm-key="${esc(`${key}|picker`)}">${releaseList(key)}</li>` : ""}`;
    }

    const seasonName = (number) => (number ? T("profile.media.seasonN", { n: String(number) }) : T("profile.media.specials"));

    function seasonParts(row, season) {
      const total = Math.max(season.episodes, season.available);
      const full = season.available >= total;
      const on = season.monitored && row.monitored;
      const coming = (row.downloads || []).some((entry) => (entry.seasons || []).includes(season.number));
      return { total, full, on, coming, useful: !full && (!on || season.wanted > season.available), percent: total ? Math.round((season.available / total) * 100) : 0 };
    }

    function coverHtml(row, season) {
      const ref = refOf(row);
      const { total, full, percent, coming } = seasonParts(row, season);
      const src = esc(art.cover(season.number));
      const active = open.get(ref)?.season === season.number;
      const look = full ? " is-full" : percent ? "" : " is-none";
      return `<li data-mm-key="${esc(`cover|${keyOf(ref, season.number)}`)}"><button type="button" class="cw-dlp-cover${look}${active ? " is-open" : ""}" data-dl-act="season" data-dl-ref="${esc(ref)}" data-dl-season="${season.number}" aria-expanded="${active}"><span class="cw-dlp-cover-art"><img src="${src}" alt="" loading="lazy" decoding="async" onerror="${fallback}"><span class="cw-dlp-fill" style="clip-path:inset(${100 - percent}% 0 0)"><img src="${src}" alt="" loading="lazy" decoding="async" onerror="${fallback}"></span>${full || coming ? `<span class="cw-dlp-cover-mark">${icon(full ? "check" : "downloading")}</span>` : ""}</span><strong>${esc(seasonName(season.number))}</strong><span class="cw-dlp-sub">${esc(D("episodes", { done: season.available, count: total }))}</span></button></li>`;
    }

    function seasonHtml(row) {
      const ref = refOf(row);
      const view = open.get(ref);
      const season = view && shown(row).find((entry) => entry.number === view.season);
      if (!season) return "";
      const key = keyOf(ref, season.number);
      const { full, on, coming, useful } = seasonParts(row, season);
      const text = [sizeText(season.size), coming ? D("panel.downloading") : !full && !on ? D("notMonitored") : ""].filter(Boolean);
      const body = view.error
        ? `<p class="cw-mm-muted">${esc(P("episodesFailed"))}</p>${button("season-again", "refresh", T("profile.media.tryAgain"), { ref, season: season.number }, { text: true })}`
        : !view.episodes ? `<p class="cw-mm-muted" role="status">${esc(T("profile.media.loadingEpisodes"))}</p>`
        : `<ol class="cw-dlp-episodes">${view.episodes.map((entry) => episodeHtml(row, season.number, entry)).join("")}</ol>`;
      const get = canRequest && useful ? button("season-get", on ? "search" : "download", on ? P("searchMissing") : D("action"), { ref, season: season.number }, { text: true, busy: busy.has(`search|${key}|`) }) : "";
      return `<section class="cw-dlp-season is-open" data-mm-key="${esc(key)}" aria-label="${esc(seasonName(season.number))}"><div class="cw-dlp-season-head"><div><h5>${esc(seasonName(season.number))}</h5>${text.length ? `<span class="cw-dlp-sub">${text.map((part) => `<span>${esc(part)}</span>`).join("")}</span>` : ""}</div><div class="cw-dlp-tools">${get}${admin ? moreButton("season", seasonName(season.number), { ref, season: season.number }) : ""}</div></div>${releaseList(`${key}|`)}${body}</section>`;
    }

    function block(row) {
      const ref = refOf(row);
      const info = lead(row);
      const logo = window.CW?.ProviderMeta?.logoPath?.(row.kind) || "";
      const seasons = movie || !row.item_id ? [] : shown(row).sort((a, b) => (a.number === 0) - (b.number === 0) || a.number - b.number);
      const hint = row.state === "unavailable" ? window.CW.ItemActions.downloadError(row.error, row.label) : row.setup_needed && !row.item_id ? D("errors.setup", { name: row.label }) : "";
      return `<section class="cw-dlp-server" data-mm-key="${esc(ref)}" aria-label="${esc(row.label)}"><div class="cw-dlp-head"><span class="cw-dlp-logo">${logo ? `<img src="${esc(logo)}" alt="">` : icon("download")}</span><div><span class="cw-dlp-sub">${esc(row.label)}</span><h4>${esc(info.text)}</h4>${facts(row, info)}</div><div class="cw-dlp-tools">${headActions(row, info)}</div></div>${hint ? `<p class="cw-mm-muted">${esc(hint)}</p>` : ""}${timeline(row)}${releaseList(`${ref}||`)}${seasons.length ? `<ol class="cw-dlp-covers">${seasons.map((season) => coverHtml(row, season)).join("")}</ol>${seasonHtml(row)}` : ""}</section>`;
    }

    function openMore(node, row) {
      const { dlWhat: what, dlRef: ref, dlSeason, dlId } = node.dataset;
      const season = dlSeason == null ? null : Number(dlSeason);
      const id = dlId == null ? null : Number(dlId);
      const say = (label, symbol, run, extra = {}) => ({ label, icon: symbol, run, ...extra });
      const monitor = (on) => say(P(on ? "monitorStop" : "monitorStart"), on ? "bookmark_remove" : "bookmark_add", () => void setMonitored(row, !on, season, id));
      const release = say(P("pickRelease"), "manage_search", () => { picker = null; void pickRelease(ref, season, id); });
      let entries;
      if (what === "transfer") {
        const helps = (row.downloads || []).find((entry) => entry.id === id)?.fix === "retry";
        entries = [...(helps ? [] : [say(P("retry"), "autorenew", () => void stopTransfer(row, id, true))]), say(P("cancel"), "close", () => void stopTransfer(row, id, false), { danger: true })];
      } else if (what === "episode") {
        const entry = open.get(ref)?.episodes?.find((one) => one.id === id);
        entries = [release, monitor(!!entry?.monitored && row.monitored)];
      } else if (what === "season") {
        const entry = shown(row).find((one) => one.number === season);
        entries = [release, monitor(!!entry?.monitored && row.monitored)];
      } else {
        const list = profiles.get(ref) || [];
        const current = list.find((entry) => entry.id === row.profile_id);
        const pick = () => setTimeout(() => {
          const anchor = node.isConnected ? node : document.querySelector(`[data-dl-act="more"][data-dl-what="title"][data-dl-ref="${ref}"]`);
          if (anchor) window.CW.CardActions.open(anchor, list.map((entry) => say(entry.name, entry.id === row.profile_id ? "check" : "high_quality", () => void setQuality(row, entry.id))), { title: P("quality") });
        }, 0);
        entries = [...(movie ? [release] : []), ...(list.length ? [say(`${P("quality")}${current ? `: ${current.name}` : ""}`, "high_quality", pick)] : []), monitor(!!row.monitored)];
      }
      const erasable = what === "title" ? (movie ? row.state === "available" : shown(row).some((one) => one.available > 0))
        : what === "season" ? shown(row).some((one) => one.number === season && one.available > 0)
        : what === "episode" && open.get(ref)?.episodes?.some((one) => one.id === id && one.state === "available");
      if (erasable) entries.push(say(X(what === "episode" || movie ? "file" : "files"), "delete", () => void erase(row, "delete_files", season, id), { danger: true }));
      if (what === "title") entries.push(say(X("from", { name: row.label }), "remove_circle", () => void erase(row, "remove"), { danger: true }));
      window.CW.CardActions.open(node, entries, { title: node.getAttribute("aria-label").slice(0, -(P("more").length + 2)) });
    }

    function html() {
      if (!rows) return `<div class="cw-mm-empty" role="status">${esc(failed ? P("failed") : P("checking"))}</div>${failed ? button("again", "refresh", T("profile.media.tryAgain"), {}, { text: true }) : ""}`;
      return `<div class="cw-dlp">${transfers()}${rows.map(block).join("")}</div>`;
    }

    async function send(path, body, key, row) {
      if (busy.has(key)) return null;
      busy.add(key);
      render();
      let data = null;
      try {
        const res = await fetch(scope(`/api/requests/${path}`), { method: "POST", credentials: "same-origin", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
        data = await res.json().catch(() => null);
      } catch {}
      busy.delete(key);
      const result = data?.results?.[0] || data || { ok: false, reason: "unconfirmed" };
      const name = row?.label || "";
      if (!result.ok) toast((["rejected", "server_error"].includes(result.reason) && result.message) || window.CW.ItemActions.downloadError(result.reason || result.error, name), false);
      if (alive) render();
      return result;
    }

    const follow = (ref, result) => void window.CW.ItemActions.followSearch?.([{ ...result, server: ref }], { title: item().title || "", type, tmdb });

    async function refreshSeason(ref, season, wait = 0) {
      if (wait) await new Promise((resolve) => setTimeout(resolve, wait));
      if (alive && open.get(ref)?.season === season) await loadSeason(ref);
    }

    async function search(ref, { season = null, id = 0 } = {}) {
      const row = rowOf(ref);
      const title = item();
      const key = `search|${ref}|${season ?? ""}|${id || ""}`;
      const result = id
        ? await send("episodes", { episodes: [{ server: ref, id }] }, key, row)
        : await send("add", { media_type: type, tmdb, title: title.title || "", year: Number(title.year) || null, servers: [{ server: ref, op: "search", ...(season == null ? {} : { seasons: [season] }) }] }, key, row);
      if (!result?.ok) return;
      toast(result.searching ? P("searching") : result.reason === "available" ? D("result.alreadyDone") : result.reason === "not_released" || season != null ? P("whenAired") : D("result.already"));
      if (result.searching) follow(ref, result);
      void reread();
      if (season != null) void refreshSeason(ref, season, RELOAD_AFTER);
    }

    const manage = (row, key, body) => send("manage", { server: refOf(row), media_type: type, tmdb, ...body }, key, row);

    async function setMonitored(row, on, season, id) {
      const ref = refOf(row);
      const result = await manage(row, `monitor|${ref}|${[season, id].filter((value) => value != null).join("|")}`, { op: "monitor", monitored: on, ...(id != null ? { episodes: [Number(id)] } : season != null ? { seasons: [Number(season)] } : {}) });
      if (!result?.ok) return;
      toast(P(on ? "monitorOn" : "monitorOff"));
      void reread();
      if (season != null) void refreshSeason(ref, Number(season));
    }

    async function stopTransfer(row, id, again) {
      const message = P(again ? "retryAsk" : "cancelAsk");
      const title = P(again ? "retry" : "cancel");
      const sure = window.CW?.MobileUI?.confirm ? await window.CW.MobileUI.confirm({ title, message, confirmLabel: title }) : window.confirm(message);
      if (!sure || !alive) return;
      const result = await manage(row, `cancel|${refOf(row)}|${id}`, { op: again ? "retry" : "cancel", id });
      if (result?.ok) toast(again ? P("searching") : P("cancelled"));
      if (result?.ok && again) follow(refOf(row), result);
      if (!result) return;
      void reread();
      setTimeout(() => alive && refresh(), RELOAD_AFTER);
    }

    async function erase(row, op, season = null, id = null) {
      const ref = refOf(row);
      const entry = id == null ? null : open.get(ref)?.episodes?.find((one) => one.id === id);
      const part = season == null ? null : shown(row).find((one) => one.number === season);
      const name = [item().title, entry ? `S${season}.E${entry.number}` : part ? seasonName(season) : ""].filter(Boolean).join(", ");
      const together = entry?.file ? open.get(ref).episodes.filter((one) => one.file === entry.file && one.id !== id).map((one) => one.number) : [];
      const chosen = await window.CW.ItemActions.askDelete({
        op, title: name, name: row.label, files: !movie && !entry, size: sizeText((entry || part || row).size),
        more: together.length ? X("together", { episodes: together.join(", ") }) : "",
      });
      if (!chosen || !alive) return;
      const scope = entry ? { episodes: [id] } : part ? { seasons: [season] } : { whole: true };
      const result = await manage(row, `erase|${ref}`, { op, ...(op === "remove" ? chosen : scope) });
      if (!result) return;
      if (result.ok) {
        toast(X(op === "remove" ? "removed" : "deleted", { count: 1, n: "1", name: row.label }));
        if (op === "remove") open.delete(ref);
      }
      void reread();
      if (season != null) void refreshSeason(ref, season);
    }

    async function pickRelease(ref, season, id) {
      const key = `${ref}|${season ?? ""}|${id ?? ""}`;
      if (picker?.key === key && !picker.error) { picker = null; render(); return; }
      const turn = ++picks;
      const view = { key, ref, season, id };
      const show = async () => {
        await render();
        if (alive && picker === view) document.querySelector(".cw-dlp-picker")?.scrollIntoView({ block: "nearest" });
      };
      picker = view;
      void show();
      const data = await query("releases", { server: ref, media_type: type, ...(season != null ? { season } : {}), ...(id != null ? { episode: id } : {}) });
      if (!alive || turn !== picks || picker !== view) return;
      if (data?.ok) picker.rows = data.releases || [];
      else picker.error = data?.error || "unreachable";
      void show();
    }

    async function grab(index) {
      const chosen = picker;
      const release = chosen?.rows?.[index];
      const row = rowOf(chosen?.ref);
      if (!release || !row) return;
      const part = chosen.id == null ? null : open.get(chosen.ref)?.episodes?.find((one) => one.id === chosen.id);
      const result = await manage(row, `grab|${index}`, { op: "grab", id: release.indexer_id, guid: release.guid, ...(part ? { season: chosen.season, episode: part.number } : {}) });
      if (!result?.ok) return;
      if (picker === chosen) picker = null;
      toast(P("sent"));
      void reread();
      setTimeout(() => alive && refresh(), QUEUE_AFTER);
      render();
    }

    async function setQuality(row, id) {
      if (id === row.profile_id) return;
      const result = await manage(row, `quality|${refOf(row)}`, { op: "quality", id });
      if (!result?.ok) return;
      row.profile_id = id;
      toast(P("qualitySaved"));
      void reread();
    }

    function click(node) {
      const { dlAct: act, dlRef: ref, dlSeason, dlId, dlIndex } = node.dataset;
      const season = dlSeason == null ? null : Number(dlSeason);
      const row = rowOf(ref);
      if (act === "again") return void reread();
      if (act === "season") {
        if (open.get(ref)?.season === season) open.delete(ref);
        else void openSeason(ref, season, true);
        picker = null;
        return render();
      }
      if (act === "season-again") { void openSeason(ref, season, true); return render(); }
      if (act === "transfers-all") { allTransfers = true; return render(); }
      if (act === "releases-again") return void pickRelease(picker.ref, picker.season, picker.id);
      if (act === "releases-close") { picker = null; return render(); }
      if (act === "releases-all") { picker.all = true; return render(); }
      if (act === "grab") return void grab(Number(dlIndex));
      if (!row) return undefined;
      if (act === "dialog") return openDialog(ref);
      if (act === "search") return void search(ref);
      if (act === "season-get") return void search(ref, { season });
      if (act === "episode") return void search(ref, { season, id: Number(dlId) });
      if (act === "more") return openMore(node, row);
      if (act === "retry") return void stopTransfer(row, Number(dlId), true);
      return undefined;
    }

    return { html, update, click, close: () => { alive = false; } };
  }

  (window.CW ||= {}).DownloadsPanel = { create };
})();
