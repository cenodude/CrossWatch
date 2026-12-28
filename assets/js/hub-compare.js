/* assets/js/hub-compare.js */
/* CrossWatch - Hub Compare tab with list, covers and side by side views of accounts */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude */
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch]));
  const icon = (name) => `<span class="material-symbols-rounded" aria-hidden="true">${esc(name)}</span>`;
  const SOURCES = { history: "profile.history.title", ratings: "profile.ratings.title", watchlist: "common.media.watchlist", collection: "profile.tabs.collection" };
  const REVIEWABLE = new Set(["history", "ratings", "watchlist"]);
  const VIEWS = ["list", "grid", "slider"];
  const SHOWS = [["different", "difference", "profile.compare.different"], ["same", "done_all", "profile.compare.same"], ["all", "apps", "profile.types.all"]];
  const TYPES = [["movie", "movie", "common.media.movies"], ["show", "tv", "common.media.shows"], ["season", "calendar_view_week", "common.media.seasons"], ["episode", "live_tv", "common.media.episodes"], ["anime", "animation", "common.media.anime"]];
  const KIND_ICONS = { fewer: "format_list_numbered", plays: "replay", date: "calendar_month", score: "star_half", quality: "high_quality", missing: "cloud_off", same: "done_all" };
  const PAGE_SIZES = [24, 48, 96];
  const PREFS_KEY = "cw.hub.compare";
  const DEFAULTS = { accounts: [], kinds: { fewer: true, plays: true, date: true, score: true, quality: true, missing: true }, dates: "day", exact: false, servers: true, group: true };
  const TITLE_CACHE = 24;
  const SEASONS_SHOWN = 5;
  const BLOCKS_MAX = 60;
  const RANGES_MAX = 6;
  const ROOM = { start: 350, startColumn: 122, rest: 370, column: 152, slim: 56 };
  const PAIRS_SHOWN = 6;
  const LEFT_OUT_SHOWN = 60;
  const AUTO_ACCOUNTS = 4;
  const SETTLE_MS = 3000;
  const KEYS_MAX = 1000;
  const chunks = (list) => Array.from({ length: Math.ceil(list.length / KEYS_MAX) }, (_, at) => list.slice(at * KEYS_MAX, (at + 1) * KEYS_MAX));

  function create(deps) {
    const q = (name) => document.getElementById(`profile-compare-${name}`);
    const panel = () => document.getElementById("profile-panel-compare");
    const side = () => window.CW?.HubSide || null;
    const active = () => !!panel()?.classList.contains("active");
    const prefs = (() => {
      try {
        const saved = JSON.parse(window.localStorage?.getItem(PREFS_KEY) || "{}");
        return saved && typeof saved === "object" ? saved : {};
      } catch {
        return {};
      }
    })();
    const state = {
      ready: false, loaded: false, seq: 0, source: "", show: "", type: "all", kind: "", missing: "", sort: "", search: "", view: "list",
      page: 1, pageSize: PAGE_SIZES.includes(Number(prefs.pageSize)) ? Number(prefs.pageSize) : 48, pageCount: 1, total: 0,
      accounts: null, sides: [], pair: null, split: 50, settings: null, endpoints: [], columns: [], items: [], counts: {}, kinds: {}, types: {}, groups: {},
      version: "", query: "", signature: "", selected: new Map(), picked: "", titles: new Map(), pairs: null, pairsKey: "", allSeasons: "", timer: 0, saving: Promise.resolve(),
    };
    deps.paging.setup(state, prefs);

    const refOf = (row) => `${String(row?.provider || "").toUpperCase()}:${String(row?.instance || "default")}`;
    const canChange = () => deps.canWrite() && !!window.CW?.ItemActions;
    const personal = () => !deps.viewingAs();
    const slider = () => state.view === "slider";
    const units = () => (state.source === "history" ? "units" : "titles");
    const find = (ref) => state.endpoints.find((row) => refOf(row) === ref) || state.columns.find((row) => refOf(row) === ref) || null;

    function nameOf(row) {
      const name = deps.providerLabel(row?.provider) || String(row?.provider || "");
      const main = String(row?.instance || "default") === "default";
      const twins = state.endpoints.filter((other) => other.provider === row?.provider).length > 1;
      const sub = String(row?.label || "").trim() || (main ? (twins ? T("common.labels.default") : "") : deps.instanceLabel(row.provider, row.instance));
      return { name, sub, full: sub ? `${name} · ${sub}` : name };
    }

    const logo = (row, cls = "cw-compare-logo") => {
      const src = deps.providerLogo(row.provider);
      return src ? `<img class="${cls}" src="${esc(src)}" alt="" loading="lazy">` : `<span class="${cls}" aria-hidden="true">${esc(String(row.provider || "").slice(0, 2))}</span>`;
    };

    const chip = (row) => `<span class="cw-compare-chip">${logo(row)}</span>`;
    const accountCopy = (row, extra = "") => {
      const { name, sub } = nameOf(row);
      return `<span class="cw-compare-name"><b>${esc(name)}</b>${sub ? `<span>${esc(sub)}</span>` : ""}${extra ? `<small>${esc(extra)}</small>` : ""}</span>`;
    };

    const totalText = (row) => (state.source === "history" ? T("profile.compare.watched", { count: Number(row.units) || 0 })
      : state.source === "ratings" ? T("profile.nouns.rating", { count: Number(row.titles) || 0 })
        : T("profile.nouns.title", { count: Number(row.titles) || 0 }));

    const kindLabel = (kind) => T(kind === "fewer" ? (state.source === "collection" ? "profile.compare.kinds.fewerEpisodes" : "profile.compare.kinds.fewer") : `profile.compare.kinds.${kind}`);

    function groupLabel(group) {
      const [name, place] = String(group || "").split(":");
      if (name === "only") return T("profile.compare.onlyOn", { name: nameOf(state.columns[Number(place)] || {}).full });
      return name === "same" ? T("profile.compare.sameGroup") : kindLabel(name);
    }

    const groupIcon = (group) => (String(group).startsWith("only") ? "person" : KIND_ICONS[group] || "difference");

    async function request(path, { method = "GET", body = null } = {}) {
      const res = await fetch(deps.scopeUrl(path), {
        method, credentials: "same-origin", cache: "no-store", ...(body ? { headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) } : {}),
      });
      const data = await res.json().catch(() => null);
      if (!res.ok || !data || data.ok === false) throw new Error(data?.error || T("common.status.failed"));
      return data;
    }

    function save(changes) {
      if (!personal()) return Promise.resolve();
      state.saving = state.saving.catch(() => {}).then(() => request("/api/profile/compare/settings", { method: "PUT", body: changes }));
      state.saving.then((data) => { state.settings = data.settings; }, (error) => deps.toast(error.message, true));
      return state.saving;
    }

    function savePrefs() {
      try { window.localStorage?.setItem(PREFS_KEY, JSON.stringify({ pageSize: state.desktopPageSize, mobilePageSize: state.mobilePageSize })); } catch {}
    }

    function wantedAccounts() {
      if (slider()) return state.sides;
      return state.accounts || [];
    }

    function params(extra = {}) {
      const query = new URLSearchParams();
      const add = (name, value) => { if (value) query.set(name, value); };
      add("source", state.source);
      if (state.ready) add("view", state.view);
      add("accounts", wantedAccounts().join(","));
      if (state.type !== "all") query.set("type", state.type);
      add("show", state.show);
      add("kind", state.kind);
      add("missing", state.missing);
      add("search", state.search.trim());
      add("sort", state.sort);
      query.set("page", String(state.page));
      query.set("page_size", String(state.pageSize));
      for (const [name, value] of Object.entries(extra)) query.set(name, value);
      return query;
    }

    function cellText(cell) {
      const ratings = state.source === "ratings";
      if (cell.state === "unfit") return { main: "–", note: "", full: T("profile.compare.cannotHold") };
      if (cell.state !== "held") return { main: T(ratings ? "profile.compare.notRated" : "profile.side.notOn"), note: cell.state === "reviewed" ? T("profile.compare.reviewed") : "" };
      if (ratings) {
        const gap = Number(cell.delta) || 0;
        return { main: `${cell.rating ?? "–"} / 10`, note: gap ? T(gap < 0 ? "profile.compare.lower" : "profile.compare.higher", { value: deps.number(Math.abs(gap)) }) : "" };
      }
      if (cell.of != null) {
        const lost = cell.of - cell.have;
        const note = lost > 0 ? T("profile.compare.fewer", { count: lost })
          : cell.dates ? T("profile.compare.otherDates", { count: cell.dates })
            : cell.diff.includes("quality") ? T("profile.compare.otherQuality")
              : cell.plays > cell.have ? T("profile.nouns.play", { count: cell.plays })
                : T("common.media.episodes");
        return { main: T("profile.compare.haveOf", { have: cell.have, total: cell.of }), note };
      }
      if (state.source === "history") {
        const main = cell.epoch ? deps.day(cell.epoch) : T("profile.records.noDate");
        const note = cell.diff.includes("plays") ? T("profile.compare.playsOf", { plays: cell.plays, total: cell.most })
          : cell.diff.includes("date") ? T("profile.compare.otherDate")
            : cell.plays ? T("profile.nouns.play", { count: cell.plays }) : "";
        return { main, note };
      }
      const quality = cell.quality || {};
      const { picture, format } = deps.quality(quality);
      return { main: picture || format || T("profile.side.on"), note: cell.diff.includes("quality") ? T("profile.compare.otherQuality") : picture ? format : "" };
    }

    function cellShort(cell) {
      if (cell.state === "unfit") return "–";
      if (cell.state !== "held") return icon(cell.state === "reviewed" ? "notifications_off" : "close");
      if (cell.rating != null) return esc(String(cell.rating));
      if (cell.of != null) return cell.have === cell.of && cell.dates ? icon("calendar_month") : deps.number(cell.have);
      if (state.source === "history") return cell.diff.includes("date") && !cell.diff.includes("plays") ? icon("calendar_month") : `${deps.number(cell.plays || 1)}×`;
      return cell.quality ? esc(deps.quality(cell.quality).picture) || icon("check") : icon("check");
    }

    function cellGap(cell) {
      if (cell.state !== "held") return cellShort(cell);
      if (!cell.diff.length) return "";
      const { main, note } = cellText(cell);
      return esc((cell.of != null ? cell.have === cell.of : cell.diff.includes("plays")) ? note : main);
    }

    const cellClass = (cell) => (cell.state === "held" ? (cell.diff.length ? " is-diff" : "") : cell.diff.length ? " is-gone" : " is-quiet");
    const fixable = (cell) => canChange() && cell.state !== "unfit" && cell.state !== "reviewed" && (cell.diff.includes("missing") || cell.diff.includes("fewer"));

    function cellHtml(cell, slot, short = false) {
      const row = state.columns[slot];
      const { main, note, full } = cellText(cell);
      const name = nameOf(row).full;
      const label = `${name}: ${[full || main, note].filter(Boolean).join(", ")}`;
      const gap = short ? cellGap(cell) : "";
      const body = short ? `${chip(row)}${gap ? `<strong>${gap}</strong>` : ""}` : `${chip(row)}<strong>${esc(main)}</strong>${note ? `<small>${esc(note)}</small>` : ""}${cell.diff.length ? "" : `<span class="cw-compare-mark" aria-hidden="true">${cell.state === "held" ? icon("check") : cellShort(cell)}</span>`}`;
      if (!fixable(cell)) return `<span class="cw-compare-cell${cellClass(cell)}" title="${esc(label)}">${body}</span>`;
      const act = `${label}. ${T("profile.compare.addTo", { name })}`;
      return `<button type="button" class="cw-compare-cell${cellClass(cell)}" data-compare-add="${esc(refOf(row))}" title="${esc(act)}" aria-label="${esc(act)}" aria-haspopup="dialog">${body}<span class="cw-compare-plus">${icon("add")}</span></button>`;
    }

    function selectBox(item) {
      if (!personal()) return "";
      return `<label class="cw-tl-select" title="${TH("common.selection.select")}"><input type="checkbox" data-compare-select-item="${esc(item.key)}"${state.selected.has(item.key) ? " checked" : ""} aria-label="${TH("common.selection.select")}">${icon("check")}</label>`;
    }

    const menuButton = (item) => deps.cardActionsButton("data-compare-actions", T("profile.cards.actionsFor", { title: deps.titleOf(item) }));
    const openAttrs = (item) => `type="button" data-profile-poster-key="${esc(deps.storePosterItem(item))}" aria-label="${TH("profile.cards.showDetailsFor", { title: deps.titleOf(item) })}"`;
    const selectedClass = (item) => (state.selected.has(item.key) ? " is-selected" : "");
    const code = (item) => (item.episode != null ? `S${String(item.season).padStart(2, "0")}E${String(item.episode).padStart(2, "0")}` : item.season != null ? T("common.media.seasonN", { n: String(item.season) }) : "");

    function row(item) {
      const part = code(item);
      return `<article class="cw-hist-row cw-tl-row cw-mrow cw-compare-row${selectedClass(item)}" data-compare-key="${esc(item.key)}">
          <button class="cw-hist-cell cw-hist-cell--art cw-tl-open" ${openAttrs(item)}>${deps.rowPoster(item)}</button>
          <span class="cw-hist-cell cw-hist-cell--title">${selectBox(item)}<span class="cw-tl-title-stack"><span class="cw-tl-title-line"><strong>${esc(deps.titleOf(item))}</strong>${part ? `<span class="cw-collection-pill">${esc(part)}</span>` : ""}</span>${deps.rowMeta(item)}</span></span>
          <span class="cw-compare-cells">${item.cells.map((cell, slot) => cellHtml(cell, slot)).join("")}</span>
          ${menuButton(item)}
        </article>`;
    }

    function card(item) {
      const part = code(item);
      const usual = item.cells.find((cell) => cell.state === "held" && !cell.diff.length);
      return `<article class="cw-hist-card cw-tl-card cw-compare-card${selectedClass(item)}" data-compare-key="${esc(item.key)}">
          <button class="cw-hist-art cw-tl-open" ${openAttrs(item)}>${deps.cardArt(item)}${usual ? `<span class="cw-hist-time">${esc(cellText(usual).main)}</span>` : ""}${part ? `<span class="cw-hist-episode">${esc(part)}</span>` : ""}</button>
          ${selectBox(item)}
          <span class="cw-hist-info"><strong class="cw-hist-name">${esc(deps.titleOf(item))}</strong><span class="cw-hist-meta">${esc(deps.subtitle(item))}</span>
            <span class="cw-hist-coverage"><span class="cw-compare-cells">${item.cells.map((cell, slot) => cellHtml(cell, slot, true)).join("")}</span>${menuButton(item)}</span></span>
        </article>`;
    }

    function cover(item, slot) {
      const cell = item.cells[slot];
      const held = cell.state === "held";
      const { main, note, full } = cellText(cell);
      const label = `${deps.titleOf(item)}${code(item) ? ` ${code(item)}` : ""} · ${nameOf(state.columns[slot]).full}: ${[full || main, note].filter(Boolean).join(", ")}`;
      const badge = held && (cell.diff.length || cell.rating != null) ? `<span class="cw-compare-badge${cell.diff.length ? " is-diff" : ""}">${cellShort(cell)}</span>` : "";
      return `<article class="cw-compare-cover${held ? "" : " is-gone"}" data-compare-key="${esc(item.key)}"><button type="button" data-profile-poster-key="${esc(item.posterKey)}" title="${esc(label)}" aria-label="${esc(label)}"${slot === 0 ? ' tabindex="-1"' : ""}>${deps.rowPoster(item)}<span class="cw-compare-cover-name">${esc(deps.titleOf(item))}</span>${badge}</button></article>`;
    }

    function headHtml() {
      const columns = state.columns.map((account) => `<button type="button" class="cw-compare-col" data-compare-column="${esc(refOf(account))}" title="${esc(nameOf(account).full)}" aria-haspopup="menu" aria-expanded="false">${chip(account)}${accountCopy(account, totalText(account))}</button>`).join("");
      return `<div class="cw-compare-head"><b>${TH(SOURCES[state.source] || SOURCES.history)}</b>${columns}<span></span></div>`;
    }

    function grouped(render, wrap) {
      if (state.settings?.group === false) return wrap(state.items.map(render).join(""));
      const filtered = state.kind || state.missing;
      const groups = [];
      for (const item of state.items) {
        if (groups.at(-1)?.name === item.group) groups.at(-1).items.push(item);
        else groups.push({ name: item.group, items: [item] });
      }
      return groups.map((group) => `<section class="cw-compare-group"><div class="cw-hist-day-head">${icon(groupIcon(group.name))}<h3>${esc(groupLabel(group.name))}</h3>${filtered ? "" : `<span class="cw-hist-day-count">${TH("profile.nouns.title", { count: Number(state.groups[group.name]) || group.items.length })}</span>`}</div>${wrap(group.items.map(render).join(""))}</section>`).join("");
    }

    function sideButton(slot) {
      const account = state.columns[slot];
      return `<button type="button" class="cw-compare-side" data-compare-side="${slot}" aria-haspopup="menu" aria-expanded="false" title="${TH("profile.compare.pickAccount")}">${chip(account)}${accountCopy(account, totalText(account))}${icon("expand_more")}</button>`;
    }

    function sliderHtml() {
      for (const item of state.items) item.posterKey = deps.storePosterItem(item);
      const walls = [1, 0].map((slot) => `<div class="cw-compare-wall${slot ? "" : " is-top"}"${slot ? "" : ' aria-hidden="true"'}>${state.items.map((item) => cover(item, slot)).join("")}</div>`).join("");
      return `<div class="cw-compare-sides">${sideButton(0)}<button type="button" class="cw-btn" data-compare-swap title="${TH("profile.compare.swap")}" aria-label="${TH("profile.compare.swap")}">${icon("swap_horiz")}</button>${sideButton(1)}</div>
        <div class="cw-compare-stage" style="--split:${state.split}%">${walls}<div class="cw-compare-handle" role="slider" tabindex="0" aria-valuemin="0" aria-valuemax="100" aria-label="${TH("profile.compare.sideBySide")}"><span>${icon("drag_indicator")}</span></div></div>`;
    }

    function emptyHtml() {
      if (state.endpoints.length < 2) return deps.empty(T("profile.compare.needTwo"), "compare");
      if (state.search.trim()) return deps.empty(T("profile.compare.noMatch"), "search_off");
      if (state.show === "different" && !state.kind && !state.missing && state.counts.all) return deps.empty(T("profile.compare.allSame"), "done_all");
      return deps.empty(T("profile.compare.noTitles"), "compare");
    }

    function paint() {
      const host = q("list");
      if (!host) return;
      deps.images.release(host);
      host.dataset.view = state.view;
      host.style.setProperty("--n", String(Math.max(1, state.columns.length)));
      if (!state.items.length) host.innerHTML = `${slider() && state.columns.length === 2 ? `<div class="cw-compare-sides">${sideButton(0)}<span></span>${sideButton(1)}</div>` : ""}${emptyHtml()}`;
      else if (slider()) host.innerHTML = sliderHtml();
      else if (state.view === "grid") host.innerHTML = grouped(card, (html) => `<div class="cw-hist-day-body">${html}</div>`);
      else host.innerHTML = `${headHtml()}<div class="cw-compare-body">${grouped(row, (html) => `<div class="cw-compare-rows">${html}</div>`)}</div>`;
      state.slim = "";
      deps.images.observe(host);
      setSplit(state.split);
      fit();
      syncSelection();
    }

    function fit() {
      const host = q("list");
      const room = host?.clientWidth || 0;
      if (!room) return;
      const count = state.columns.length;
      const tight = state.view === "list" && state.items.length > 0 && !deps.narrow.matches && room < ROOM.start + count * ROOM.startColumn;
      const slim = [];
      const over = () => ROOM.rest + (count - slim.length) * ROOM.column + slim.length * ROOM.slim > room;
      for (let slot = count - 1; tight && slot >= 0 && over(); slot -= 1) if (state.items.every((item) => !item.cells[slot].diff.length)) slim.push(slot);
      if (over()) slim.pop();
      host.classList.toggle("is-wide", tight && over());
      host.style.setProperty("--room", `${room}px`);
      const key = slim.join();
      if (key === state.slim) return;
      state.slim = key;
      if (key) host.style.setProperty("--cmp-cols", state.columns.map((_account, slot) => (slim.includes(slot) ? "44px" : "var(--cmp-col)")).join(" "));
      else host.style.removeProperty("--cmp-cols");
      for (const line of host.querySelectorAll(".cw-compare-body .cw-compare-cells")) [...line.children].forEach((cell, slot) => cell.classList.toggle("is-slim", slim.includes(slot)));
      host.querySelectorAll(".cw-compare-col").forEach((column, slot) => column.classList.toggle("is-slim", slim.includes(slot)));
    }

    function follow(event) {
      const other = { "cw-compare-body": ".cw-compare-head", "cw-compare-head": ".cw-compare-body" }[event.target.className];
      const node = other && q("list").querySelector(other);
      if (node) node.scrollLeft = event.target.scrollLeft;
    }

    function setSplit(value) {
      const stage = q("list")?.querySelector(".cw-compare-stage");
      state.split = Math.max(0, Math.min(100, value));
      if (!stage) return;
      stage.style.setProperty("--split", `${state.split}%`);
      const handle = stage.querySelector(".cw-compare-handle");
      handle.setAttribute("aria-valuenow", String(Math.round(state.split)));
      handle.setAttribute("aria-valuetext", `${nameOf(state.columns[0]).full} ${Math.round(state.split)}%, ${nameOf(state.columns[1]).full} ${Math.round(100 - state.split)}%`);
    }

    function reveal() {
      if (window.matchMedia("(prefers-reduced-motion: reduce)").matches) return setSplit(50);
      const from = performance.now();
      const step = (now) => {
        if (!slider() || !active() || state.dragging) return;
        const part = Math.min(1, (now - from) / 700);
        setSplit(100 - 50 * (1 - (1 - part) ** 3));
        if (part < 1) requestAnimationFrame(step);
      };
      setSplit(100);
      requestAnimationFrame(step);
    }

    function renderMetrics() {
      const host = q("metrics");
      if (!host) return;
      const { all = 0, same = 0, different = 0 } = state.counts;
      const tile = (value, label, show = "") => {
        const on = show && !state.kind && !state.missing && state.show === show;
        return `<${show ? "button" : "span"} class="cw-hub-records-stat${on ? " active" : ""}"${show ? ` type="button" data-compare-show="${show}" aria-pressed="${!!on}"` : ""}><strong>${esc(value)}</strong><span>${esc(label)}</span></${show ? "button" : "span"}>`;
      };
      host.innerHTML = [
        tile(deps.number(different), T("profile.compare.different"), "different"),
        tile(deps.number(same), T("profile.compare.same"), "same"),
        tile(all ? `${Math.floor((same / all) * 100)}%` : "–", T("profile.compare.match")),
        tile(deps.number(state.columns.length), T("profile.side.accounts")),
      ].join("");
    }

    function renderChips() {
      const amounts = { different: state.counts.different, same: state.counts.same, all: state.counts.all };
      const shows = q("shows");
      if (shows) shows.innerHTML = SHOWS.map(([key, symbol, label]) => {
        const on = state.show === key && !state.kind && !state.missing;
        return `<button type="button" class="${on ? "active" : ""}" data-compare-show="${key}" aria-pressed="${on}">${icon(symbol)}<span>${TH(label)}</span><strong>${deps.number(Number(amounts[key]) || 0)}</strong></button>`;
      }).join("");
      const types = q("types");
      if (!types) return;
      const known = TYPES.filter(([key]) => Number(state.types[key]) > 0 || state.type === key);
      types.parentElement.hidden = known.length < 2;
      types.innerHTML = [["all", "apps", "profile.types.all"], ...known].map(([key, symbol, label]) => `<button type="button" class="${state.type === key ? "active" : ""}" data-compare-type="${key}" aria-pressed="${state.type === key}">${icon(symbol)}<span>${TH(label)}</span>${key === "all" ? "" : `<strong>${deps.number(Number(state.types[key]) || 0)}</strong>`}</button>`).join("");
    }

    const filterValue = () => (state.missing ? `missing:${state.missing}` : state.kind ? `kind:${state.kind}` : "");

    function renderSelects() {
      const select = q("kind");
      if (select) {
        const option = (value, label, amount, symbol, provider = "") => `<option value="${esc(value)}" data-symbol="${symbol}"${provider ? ` data-provider="${esc(provider)}"` : ""}>${esc(label)}${amount == null ? "" : ` (${deps.number(amount)})`}</option>`;
        const kinds = Object.entries(state.kinds).filter(([kind, amount]) => kind !== "missing" && (Number(amount) > 0 || state.kind === kind));
        const gaps = state.columns.filter((account) => Number(account.missing) > 0 || state.missing === refOf(account));
        const html = [
          option("", T("profile.compare.allDifferences"), null, "difference"),
          ...kinds.map(([kind, amount]) => option(`kind:${kind}`, kindLabel(kind), Number(amount) || 0, KIND_ICONS[kind])),
          ...gaps.map((account) => option(`missing:${refOf(account)}`, T("profile.side.missingOn", { name: nameOf(account).full }), Number(account.missing) || 0, "cloud_off", account.provider)),
        ].join("");
        if (select.dataset.signature !== html) {
          select.dataset.signature = html;
          select.innerHTML = html;
        }
        select.value = filterValue();
      }
      const sort = q("sort");
      if (sort) sort.value = state.sort || "difference";
      const sortIcons = { difference: "difference", recent: "schedule", title: "sort_by_alpha", year: "calendar_today" };
      const enhance = (node, options) => node && window.CW?.IconSelect?.enhance?.(node, { className: "cw-profile-collection-select", menuClassName: "cw-profile-collection-menu", menuMinWidth: 230, getOptionData: options });
      enhance(select, (_value, node) => {
        const src = node?.dataset?.provider ? deps.providerLogo(node.dataset.provider) : "";
        return { label: node?.textContent?.trim() || "", icons: [src ? { src, alt: "" } : { symbol: node?.dataset?.symbol || "difference" }] };
      });
      enhance(sort, (value, node) => ({ label: node?.textContent?.trim() || "", icons: [{ symbol: sortIcons[value] || "sort" }] }));
    }

    function renderControls() {
      const host = panel();
      if (!host) return;
      host.dataset.source = state.source || "history";
      host.querySelectorAll("[data-timeline-source]").forEach((button) => {
        const on = button.dataset.timelineSource === state.source;
        button.classList.toggle("active", on);
        button.setAttribute("aria-selected", String(on));
      });
      host.querySelectorAll("[data-compare-view]").forEach((button) => {
        const on = button.dataset.compareView === state.view;
        button.classList.toggle("active", on);
        button.setAttribute("aria-pressed", String(on));
      });
      renderMetrics();
      renderChips();
      renderSelects();
    }

    function renderPager() {
      const footer = q("footer");
      if (!footer) return;
      footer.hidden = !state.total;
      const start = (state.page - 1) * state.pageSize;
      const label = q("page-label");
      if (label) label.textContent = state.total ? T("profile.records.showingRange", { start: start + 1, end: Math.min(start + state.pageSize, state.total), total: state.total }) : "";
      const pages = q("pages");
      if (!pages) return;
      const step = (target, symbol, title, disabled) => `<button type="button" data-compare-page="${target}" title="${esc(title)}" aria-label="${esc(title)}"${disabled ? " disabled" : ""}>${icon(symbol)}</button>`;
      const numbers = deps.pageNumbers(state.page, state.pageCount).map((entry) => (entry === "gap" ? '<span class="cw-collection-gap" aria-hidden="true">…</span>'
        : `<button type="button" class="${entry === state.page ? "active" : ""}" data-compare-page="${entry}"${entry === state.page ? ' aria-current="page" disabled' : ""}>${deps.number(entry)}</button>`)).join("");
      pages.innerHTML = step(state.page - 1, "chevron_left", T("common.paging.previous"), state.page <= 1) + numbers + step(state.page + 1, "chevron_right", T("common.paging.next"), state.page >= state.pageCount);
    }

    function apply(data) {
      const first = !state.ready;
      state.settings = data.settings || state.settings || DEFAULTS;
      if (first) {
        state.ready = true;
        if (VIEWS.includes(state.settings.view)) state.view = state.settings.view;
        state.sort = state.settings.sort;
        if (state.settings.sides?.length === 2) state.pair = state.settings.sides;
      }
      state.source = data.source;
      state.show = data.show;
      state.endpoints = data.endpoints || [];
      state.columns = data.accounts || [];
      for (const item of data.items || []) item.present = state.columns.filter((_account, slot) => item.cells[slot].state === "held").map(({ provider, instance }) => ({ provider, instance }));
      if (slider()) state.sides = state.columns.slice(0, 2).map(refOf);
      if (state.missing && !state.columns.some((account) => refOf(account) === state.missing)) state.missing = "";
      Object.assign(state, {
        items: data.items || [], counts: data.counts || {}, kinds: data.kinds || {}, types: data.types || {}, groups: data.groups || {},
        total: Number(data.total) || 0, page: Number(data.page) || 1, pageCount: Number(data.page_count) || 1, loaded: true,
      });
      const signature = JSON.stringify([data.items, data.accounts, data.groups, state.settings.group, state.view, state.source, canChange(), deps.stamp()]);
      const same = state.signature === signature && !!q("list")?.childElementCount;
      state.signature = signature;
      renderControls();
      renderPager();
      if (same) syncSelection();
      else paint();
      side()?.listChanged("compare", String(data.version || ""), state.source);
      if (state.search) deps.pickSearch();
      panel()?.dispatchEvent(new CustomEvent("cw:records-loaded"));
      if (slider() && state.columns.length > 2) void load({ quiet: true });
      if (first && state.view === "slider" && state.items.length) reveal();
      void loadPairs();
    }

    function settle(settling) {
      clearTimeout(state.timer);
      if (settling) state.timer = setTimeout(() => { if (active() && !document.hidden) void load({ quiet: true }); }, SETTLE_MS);
    }

    async function load({ reset = false, quiet = false, scroll = false } = {}) {
      if (reset) state.page = 1;
      const seq = ++state.seq;
      clearTimeout(state.timer);
      const query = params();
      const text = query.toString();
      const search = query.get("search") || "";
      if (state.version && state.query === text && state.loaded) query.set("known", state.version);
      const host = q("list");
      if (!quiet && !state.loaded && host) host.innerHTML = `<div class="cw-hist-day-body">${deps.skeleton("collectionRow", 6)}</div>`;
      host?.setAttribute("aria-busy", "true");
      try {
        const data = await deps.api(`/api/profile/compare?${query}`, { viewCache: false });
        if (seq !== state.seq) return;
        if (!data.not_modified) {
          state.version = String(data.version || "");
          apply(data);
          const answered = params();
          if (search) answered.set("search", search);
          else answered.delete("search");
          state.query = answered.toString();
        } else {
          renderSelects();
          syncSelection();
          void loadPairs();
        }
        settle(data.settling);
        if (scroll) panel()?.scrollIntoView({ block: "start", behavior: "smooth" });
      } catch (error) {
        if (seq !== state.seq || error?.name === "AbortError") return;
        if (!state.loaded && host) host.innerHTML = deps.empty(T("profile.compare.loadFailed"), "error");
        else deps.toast(error.message || T("profile.compare.loadFailed"), true);
      } finally {
        if (seq === state.seq) host?.removeAttribute("aria-busy");
      }
    }

    const reload = () => load({ quiet: true });

    async function loadPairs() {
      if (state.endpoints.length < 3 || !active()) return;
      const refs = (state.accounts || state.settings.accounts).join(",");
      const key = [state.source, state.type, refs, state.version].join("|");
      if (state.pairsKey === key) return;
      state.pairsKey = key;
      const query = new URLSearchParams({ source: state.source, accounts: refs, type: state.type });
      const data = await request(`/api/profile/compare/match?${query}`).catch(() => null);
      if (state.pairsKey !== key) return;
      state.pairs = data?.pairs || null;
      if (!data) state.pairsKey = "";
      side()?.render();
    }

    function setView(view) {
      if (!VIEWS.includes(view) || view === state.view) return;
      const before = slider();
      state.view = view;
      state.selected.clear();
      if (view === "slider" && state.sides.length < 2) state.sides = state.columns.slice(0, 2).map(refOf);
      void save({ view, ...(view === "slider" ? { sides: state.pair || state.sides } : {}) });
      if (before === slider()) {
        state.signature = "";
        renderControls();
        paint();
        side()?.listChanged("compare", state.version, state.source);
        return;
      }
      state.missing = "";
      void load({ reset: true, quiet: true }).then(() => { if (slider() && state.items.length) reveal(); });
    }

    function setSource(source) {
      if (!SOURCES[source] || (source === state.source && state.loaded)) return;
      Object.assign(state, { source, type: "all", kind: "", missing: "", pairs: null, pairsKey: "", sides: state.pair ? [...state.pair] : state.sides });
      state.selected.clear();
      if (state.loaded) void save({ source });
      writeHash();
      renderControls();
      void load({ reset: true, quiet: state.loaded });
    }

    function setShow(show) {
      Object.assign(state, { show, kind: "", missing: "" });
      void save({ show });
      void load({ reset: true, quiet: true });
    }

    function setFilter(value) {
      const text = String(value || "");
      state.kind = text.startsWith("kind:") ? text.slice(5) : "";
      state.missing = text.startsWith("missing:") ? text.slice(8) : "";
      if (state.kind || state.missing) state.show = "different";
      void load({ reset: true, quiet: true });
    }

    function keepElsewhere(refs) {
      const here = new Set(state.endpoints.map(refOf));
      return [...refs, ...(state.accounts || state.settings?.accounts || []).filter((ref) => !here.has(ref))];
    }

    function setAccounts(refs) {
      if (refs.length < 2) return void deps.toast(T("profile.compare.needTwo"), true);
      state.accounts = keepElsewhere(refs);
      if (!refs.includes(state.missing)) state.missing = "";
      void save({ accounts: state.accounts });
      void load({ reset: true, quiet: true });
    }

    function toggleAccount(ref) {
      if (slider()) return setSides([state.sides[0], ref]);
      const chosen = state.columns.map(refOf);
      setAccounts(chosen.includes(ref) ? chosen.filter((value) => value !== ref) : [...chosen, ref]);
    }

    function setSides(refs) {
      if (refs.length !== 2 || refs[0] === refs[1]) return;
      state.sides = state.pair = refs;
      state.missing = "";
      void save({ sides: refs });
      void load({ reset: true, quiet: true });
    }

    function pickSide(button) {
      const slot = Number(button.dataset.compareSide);
      deps.openCardActions(button, state.endpoints.map((account) => {
        const ref = refOf(account);
        return { label: nameOf(account).full, logos: [{ src: deps.providerLogo(account.provider), name: nameOf(account).full }], icon: state.sides[slot] === ref ? "check" : "account_circle", run: () => {
          const next = [...state.sides];
          if (next[1 - slot] === ref) next.reverse();
          else next[slot] = ref;
          setSides(next);
        } };
      }), { title: T("profile.compare.pickAccount") });
    }

    function openColumn(button) {
      const refs = state.columns.map(refOf);
      const ref = button.dataset.compareColumn;
      const at = refs.indexOf(ref);
      const account = state.columns[at];
      const move = (step) => {
        const next = [...refs];
        [next[at], next[at + step]] = [next[at + step], next[at]];
        setAccounts(next);
      };
      deps.openCardActions(button, [
        ...(Number(account.missing) > 0 ? [{ label: T("profile.side.missingOn", { name: nameOf(account).full }), icon: "cloud_off", run: () => setFilter(`missing:${ref}`) }] : []),
        { label: T("profile.compare.moveLeft"), icon: "arrow_back", disabled: at === 0, run: () => move(-1) },
        { label: T("profile.compare.moveRight"), icon: "arrow_forward", disabled: at === refs.length - 1, run: () => move(1) },
        { label: T("profile.compare.hideAccount"), icon: "visibility_off", disabled: refs.length < 3, run: () => setAccounts(refs.filter((value) => value !== ref)) },
        ...(personal() ? [{ label: T("profile.compare.settings"), icon: "tune", run: openSettings }] : []),
      ], { title: nameOf(account).full });
    }

    async function entriesFor(keys, refs, review = false) {
      const entries = [], done = [];
      for (const part of chunks(keys)) {
        const data = await request("/api/profile/compare/rows", { method: "POST", body: { source: state.source, keys: part, accounts: refs, shown: state.columns.map(refOf), review } });
        const over = data.total > data.entries.length || entries.length + data.entries.length > KEYS_MAX;
        entries.push(...data.entries.slice(0, KEYS_MAX - entries.length));
        if (over) return { entries, done, more: true };
        done.push(...part);
      }
      return { entries, done, more: false };
    }

    async function copyTo(keys, ref = "", capped = false) {
      if (!canChange() || !keys.length) return;
      const refs = ref ? [ref] : state.columns.map(refOf);
      try {
        const data = await entriesFor(keys, refs);
        if (!data.entries.length) return void deps.toast(T("profile.compare.nothingMissing"), false, { tone: "info" });
        if (data.more || capped) deps.toast(T("profile.selection.firstResults", { count: data.entries.length }), false, { tone: "info" });
        deps.copyInQuickAdd({
          kind: state.source, entries: data.entries, missing: ref, straight: !!ref, knows: (target) => !!find(refOf(target)),
          refresh: async () => (await entriesFor(keys, refs)).entries,
          clearSelection: () => { state.selected.clear(); syncSelection(); },
          reload,
        });
      } catch (error) {
        deps.toast(error.message, true);
      }
    }

    async function markReviewed(keys) {
      if (!canChange() || !REVIEWABLE.has(state.source)) return;
      try {
        const data = await entriesFor(keys, state.missing ? [state.missing] : state.columns.map(refOf), true);
        const rows = data.entries.map((entry) => String(entry.key || "")).filter(Boolean);
        if (!rows.length) return void deps.toast(T("profile.review.done", { count: 0 }), false, { tone: "info" });
        await deps.reviewGaps({ kind: state.source, keys: rows, endpoint: state.missing, reload: () => {
          if (data.more) deps.toast(T("profile.selection.firstResults", { count: rows.length }), false, { tone: "info" });
          data.done.forEach((key) => state.selected.delete(key));
          syncSelection();
          return reload();
        } });
      } catch (error) {
        deps.toast(error.message, true);
      }
    }

    async function putBack(keys) {
      try {
        let count = 0;
        for (const part of chunks(keys)) count += Number((await request("/api/profile/compare/left-out", { method: "POST", body: { put_back: part } })).count) || 0;
        deps.toast(T("profile.compare.putBackDone", { count }));
        state.pairsKey = "";
        await reload();
        return true;
      } catch (error) {
        deps.toast(error.message, true);
        return false;
      }
    }

    async function leaveOut(keys) {
      if (!personal() || !keys.length) return;
      const added = [], done = [];
      let failed = null;
      try {
        for (const part of chunks(keys)) {
          added.push(...(await request("/api/profile/compare/left-out", { method: "POST", body: { source: state.source, keys: part } })).keys);
          done.push(...part);
        }
      } catch (error) {
        failed = error;
      }
      if (failed) deps.toast(failed.message === "too_many_titles" ? T("profile.compare.leftOutFull") : failed.message, true);
      else deps.toast(T("profile.compare.leftOutDone", { count: added.length }), false, added.length ? { action: { label: T("common.actions.undo"), run: () => void putBack(added) } } : {});
      if (!done.length) return;
      done.forEach((key) => state.selected.delete(key));
      state.pairsKey = "";
      side()?.release?.(done);
      await reload();
    }

    function openMenu(button) {
      const node = button.closest("[data-compare-key]");
      const item = state.items.find((entry) => entry.key === node?.dataset.compareKey);
      if (!item) return;
      const held = item.present;
      const whole = item.cells.find((cell) => cell.of != null);
      const own = item.cells.find((cell) => cell.rating != null);
      const hubItem = {
        ...item, key: "", missing: [], coverage_comparable: false,
        ...(state.source === "history" && whole ? { episodes_watched: Math.max(...item.cells.map((cell) => Number(cell.have) || 0)) } : {}),
        ...(own ? { rating: own.rating } : {}), ...(state.source === "history" && !whole ? { sort_epoch: Math.max(...item.cells.map((cell) => Number(cell.epoch) || 0)) } : {}),
        ...(state.source === "collection" ? { sources_by_provider: held.reduce((out, ref) => ({ ...out, [ref.provider.toLowerCase()]: [...(out[ref.provider.toLowerCase()] || []), ref.instance] }), {}) } : {}),
      };
      const after = () => { deps.invalidate(); side()?.refresh(); return reload(); };
      const entries = deps.hubCardEntries(state.source, hubItem, node, { reload: after, anchor: button });
      const gaps = state.columns.filter((_account, slot) => fixable(item.cells[slot]));
      const extra = [
        ...gaps.map((account) => ({ label: T("profile.compare.addTo", { name: nameOf(account).full }), icon: "library_add", run: () => void copyTo([item.key], refOf(account)) })),
        ...(REVIEWABLE.has(state.source) && canChange() && item.cells.some((cell) => cell.reviewable) ? [{ label: T("profile.review.markShort"), icon: "notifications_off", run: () => void markReviewed([item.key]) }] : []),
        ...(personal() ? [{ label: T("profile.compare.leaveOut"), icon: "visibility_off", run: () => void leaveOut([item.key]) }] : []),
      ];
      const at = entries.findIndex((entry) => entry.danger);
      entries.splice(at < 0 ? entries.length : at, 0, ...extra);
      deps.openCardActions(button, entries, { title: deps.titleOf(item), subtitle: code(item) });
    }

    const pickSignature = () => params({ page: "1", page_size: "1" }).toString();

    function syncSelection() {
      if (!state.selected.size) state.picked = "";
      const host = q("list");
      host?.querySelectorAll("article[data-compare-key]").forEach((node) => {
        const on = state.selected.has(node.dataset.compareKey);
        node.classList.toggle("is-selected", on);
        const box = node.querySelector("[data-compare-select-item]");
        if (box) box.checked = on;
      });
      host?.classList.toggle("has-selection", state.selected.size > 0);
      panel()?.dispatchEvent(new CustomEvent("cw:records-selection"));
      const bar = q("bulk");
      if (!bar) return;
      bar.hidden = !state.selected.size;
      bar.querySelector("[data-compare-copy]").hidden = !canChange();
      bar.querySelector("[data-compare-review]").hidden = !canChange() || !REVIEWABLE.has(state.source);
      if (state.selected.size) bar.querySelector("[data-compare-count]").textContent = deps.number(state.selected.size);
      window.CW?.SelectionBar?.update(bar, state.selected.size);
    }

    async function select(mode) {
      if (mode === "none") state.selected.clear();
      if (mode === "visible") state.items.forEach((item) => state.selected.set(item.key, true));
      if (mode === "all") {
        try {
          const data = await request(`/api/profile/compare?${params({ page: "1", page_size: "1", include_keys: "true" })}`);
          (data.keys || []).forEach((key) => state.selected.set(key, true));
          state.picked = pickSignature();
          if (Number(data.total) > (data.keys || []).length) deps.toast(T("profile.selection.firstResults", { count: data.keys.length }), false, { tone: "info" });
        } catch (error) {
          deps.toast(error.message || T("profile.selection.selectAllFailed"), true);
        }
      }
      syncSelection();
    }

    function clearFilters() {
      Object.assign(state, { type: "all", kind: "", missing: "", sort: "difference" });
      void save({ sort: "difference" });
      void load({ reset: true, quiet: true });
    }

    function pairRows() {
      const pairs = (state.pairs || []).filter((pair) => pair.total > 0).map((pair) => ({ ...pair, part: Math.floor((pair.same / pair.total) * 100) })).sort((a, b) => b.part - a.part);
      return pairs.slice(0, PAIRS_SHOWN).map((pair) => {
        const names = `${nameOf(pair.left).full} ↔ ${nameOf(pair.right).full}`;
        const label = T("profile.compare.pairSame", { left: nameOf(pair.left).full, right: nameOf(pair.right).full, same: pair.same, total: pair.total });
        return `<li class="cw-compare-pair"><button type="button" class="cw-side-card" data-compare-pair="${esc(`${refOf(pair.left)}|${refOf(pair.right)}`)}" title="${esc(label)}" aria-label="${esc(label)}"><span class="cw-compare-pair-logos">${chip(pair.left)}${chip(pair.right)}</span><span class="cw-side-card-name"><span>${esc(names)}</span><span class="cw-side-track"><i style="width:${pair.part}%"></i></span></span><b>${pair.part}%</b></button></li>`;
      }).join("");
    }

    function model() {
      if (!state.loaded) return { accounts: [], attention: [] };
      const on = new Map(state.columns.map((account) => [refOf(account), account]));
      const locked = on.size < 3 || slider();
      const rows = pairRows();
      return {
        accounts: state.endpoints.map((account) => {
          const ref = refOf(account);
          const shown = on.get(ref);
          return { provider: account.provider, label: nameOf(account).full, count: Number((shown || account)[units()]) || 0, value: ref, active: !!shown, locked: !!shown && locked, missing: shown ? Number(shown.missing) || 0 : null, missingValue: ref, missingActive: state.missing === ref };
        }),
        attentionTitle: T("profile.side.differences"),
        attention: Object.entries(state.kinds).filter(([kind]) => kind !== "missing").map(([kind, amount]) => ({ icon: KIND_ICONS[kind], label: kindLabel(kind), count: Number(amount) || 0, filter: "kind", value: kind, active: state.kind === kind })),
        extra: rows ? [{ id: "pairs", title: T("profile.compare.pairs"), html: `<ul class="cw-side-list">${rows}</ul>` }] : [],
      };
    }

    async function loadTitle(key, cacheKey) {
      const entry = { data: null, failed: false };
      state.titles.set(cacheKey, entry);
      while (state.titles.size > TITLE_CACHE) state.titles.delete(state.titles.keys().next().value);
      const query = new URLSearchParams({ key, source: state.source, accounts: state.columns.map(refOf).join(",") });
      entry.data = await request(`/api/profile/compare/title?${query}`).catch(() => null);
      entry.failed = !entry.data;
      if (entry.failed) setTimeout(() => state.titles.delete(cacheKey), 5000);
      side()?.render();
    }

    function ranges(list) {
      const out = [];
      for (const value of [...list].sort((a, b) => a - b)) {
        const last = out.at(-1);
        if (last && value === last[1] + 1) last[1] = value;
        else out.push([value, value]);
      }
      const text = out.slice(0, RANGES_MAX).map(([from, to]) => (from === to ? String(from) : `${from}–${to}`)).join(", ");
      return out.length > RANGES_MAX ? `${text}…` : text;
    }

    const seasonName = (season) => (Number(season) === 0 ? T("profile.media.specials") : T("common.media.seasonN", { n: String(season) }));

    function seasonHtml(entry) {
      const lines = state.columns.map((account, slot) => {
        const cells = entry.episodes.map((episode) => ({ episode: episode.episode, cell: episode.cells[slot] }));
        const held = cells.filter(({ cell }) => cell.state === "held").length;
        const gone = cells.filter(({ cell }) => cell.state !== "held" && cell.diff.length);
        const other = cells.filter(({ cell }) => cell.state === "held" && cell.diff.length);
        const blocks = cells.length > BLOCKS_MAX ? "" : `<span class="cw-compare-blocks">${cells.map(({ episode, cell }) => {
          const { main, note, full } = cellText(cell);
          return `<i class="${cell.state !== "held" ? (cell.diff.length ? "is-gone" : "is-none") : cell.diff.length ? "is-other" : ""}" title="${esc(`${T("common.media.episodeN", { n: String(episode) })}: ${[full || main, note].filter(Boolean).join(", ")}`)}"></i>`;
        }).join("")}</span>`;
        const text = [gone.length ? T("profile.compare.episodesGone", { list: ranges(gone.map((row) => row.episode)) }) : "", other.length ? T(state.source === "collection" ? "profile.compare.episodesQuality" : state.source === "history" && other.every(({ cell }) => cell.diff.includes("plays")) ? "profile.compare.episodesPlays" : "profile.compare.episodesDate", { list: ranges(other.map((row) => row.episode)) }) : ""].filter(Boolean).join(" · ");
        return `<div class="cw-compare-line${gone.length || other.length ? " is-diff" : ""}" title="${esc(nameOf(account).full)}">${chip(account)}<span class="cw-compare-line-body">${blocks}${text ? `<small>${esc(text)}</small>` : blocks || held < cells.length ? "" : `<small>${TH("profile.compare.complete")}</small>`}</span><b>${deps.number(held)}/${deps.number(cells.length)}</b></div>`;
      }).join("");
      return `<div class="cw-compare-season"><h4>${esc(seasonName(entry.season))}<small>${TH("profile.compare.episodes", { count: entry.episodes.length })}</small></h4>${lines}</div>`;
    }

    function titleHtml(now) {
      const item = state.items.find((entry) => entry.key === now.key);
      if (!item) return "";
      const facts = `<div class="cw-compare-facts">${item.cells.map((cell, slot) => {
        const { main, note } = cellText(cell);
        const account = state.columns[slot];
        const fix = fixable(cell) ? `<button type="button" class="cw-side-icon" data-compare-add="${esc(refOf(account))}" title="${TH("profile.compare.addTo", { name: nameOf(account).full })}" aria-label="${TH("profile.compare.addTo", { name: nameOf(account).full })}" aria-haspopup="dialog">${icon("add")}</button>` : "";
        return `<div class="cw-compare-fact${cell.diff.length ? " is-diff" : ""}">${chip(account)}${accountCopy(account)}<span class="cw-compare-value"><b>${esc(main)}</b>${note ? `<small>${esc(note)}</small>` : ""}</span>${fix}</div>`;
      }).join("")}</div>`;
      let seasons = "";
      if (item.cells.some((cell) => cell.of != null)) {
        const cacheKey = [state.version, state.source, state.columns.map(refOf).join(","), item.key].join("|");
        const entry = state.titles.get(cacheKey);
        if (!entry) void loadTitle(item.key, cacheKey);
        if (!entry?.data) seasons = `<p class="cw-side-note" role="status">${TH(entry?.failed ? "common.status.failed" : "common.status.loading")}</p>`;
        else {
          const other = entry.data.seasons.filter((season) => !season.same);
          const same = entry.data.seasons.filter((season) => season.same);
          const open = state.allSeasons === item.key;
          seasons = (open ? other : other.slice(0, SEASONS_SHOWN)).map(seasonHtml).join("")
            + (other.length > SEASONS_SHOWN ? `<button type="button" class="cw-btn cw-side-more" data-compare-seasons aria-expanded="${open}">${open ? TH("tracker.ui.showLess") : TH("profile.side.showMore", { count: other.length - SEASONS_SHOWN })}</button>` : "")
            + (same.length ? `<p class="cw-side-note">${esc(other.length ? T("profile.compare.seasonsSame", { count: same.length, list: ranges(same.map((season) => Number(season.season))) }) : T("profile.compare.allSeasonsSame"))}</p>` : "");
        }
      }
      const leave = personal() ? `<button type="button" class="cw-btn" data-compare-leave-one>${icon("visibility_off")}<span>${TH("profile.compare.leaveOut")}</span></button>` : "";
      return `<section class="cw-side-section cw-compare-title"><h3><span>${esc(groupLabel(item.group))}</span></h3>${facts}${seasons}${leave}</section>`;
    }

    function sideClick(event, key) {
      const target = event.target;
      const pair = target.closest("[data-compare-pair]");
      if (pair) {
        const refs = pair.dataset.comparePair.split("|");
        return () => {
          if (slider()) return setSides(refs);
          state.sides = state.pair = refs;
          setView("slider");
        };
      }
      const add = target.closest("[data-compare-add]");
      if (add) return () => void copyTo([key], add.dataset.compareAdd);
      if (target.closest("[data-compare-leave-one]")) return () => void leaveOut([key]);
      if (target.closest("[data-compare-seasons]")) {
        state.allSeasons = state.allSeasons === key ? "" : key;
        side()?.render();
        return true;
      }
      return null;
    }

    function sideFilter(kind, value, raw) {
      if (kind === "provider") toggleAccount(raw);
      else if (kind === "missing") setFilter(value ? `missing:${value}` : "");
      else if (kind === "kind") setFilter(value ? `kind:${value}` : "");
    }

    async function copyMissing(ref) {
      if (!canChange() || !ref) return;
      try {
        const data = await request(`/api/profile/compare?${params({ show: "different", missing: ref, page: "1", page_size: "1", include_keys: "true" })}`);
        await copyTo(data.keys || [], ref, Number(data.total) > (data.keys || []).length);
      } catch (error) {
        deps.toast(error.message, true);
      }
    }

    let draft = null;

    function option(type, name, label, checked, value = "") {
      return `<label class="pf-option"><input type="${type}" name="compare-${name}"${value ? ` value="${esc(value)}"` : ""}${checked ? " checked" : ""}><span>${esc(label)}</span></label>`;
    }

    function renderSettings() {
      const host = q("options");
      if (!host || !draft) return;
      const rows = draft.order.map((ref, at) => {
        const account = find(ref);
        const { name, sub, full } = nameOf(account);
        const move = (step, symbol, label, disabled) => `<button type="button" class="cw-side-icon" data-compare-move="${step}" data-ref="${esc(ref)}" title="${TH(label, { name: full })}" aria-label="${TH(label, { name: full })}"${disabled ? " disabled" : ""}>${icon(symbol)}</button>`;
        return `<div class="cw-compare-choice"><label class="pf-option"><input type="checkbox" data-compare-pick="${esc(ref)}"${draft.on.has(ref) ? " checked" : ""}>${chip(account)}<span class="cw-compare-name"><b>${esc(name)}</b>${sub ? `<span>${esc(sub)}</span>` : ""}</span></label><span>${move(-1, "arrow_upward", "profile.compare.moveUpNamed", at === 0)}${move(1, "arrow_downward", "profile.compare.moveDownNamed", at === draft.order.length - 1)}</span></div>`;
      }).join("");
      const section = (title, body) => `<section class="pf-section"><h3>${esc(title)}</h3>${body}</section>`;
      const options = (html) => `<div class="pf-options">${html}</div>`;
      const left = state.settings?.left_out || [];
      const titles = left.slice(-LEFT_OUT_SHOWN).reverse().map((entry) => `<button type="button" class="cw-btn" data-compare-put="${esc(entry.key)}" title="${TH("profile.compare.putBack", { title: entry.title })}" aria-label="${TH("profile.compare.putBack", { title: entry.title })}">${icon("undo")}<span>${esc([entry.title, code(entry) || entry.year].filter(Boolean).join(" · "))}</span></button>`).join("");
      host.innerHTML = section(T("profile.side.accounts"), `<div class="cw-compare-choices">${rows}</div>`)
        + section(T("profile.compare.counts"), options(["fewer", "plays", "date", "score", "quality", "missing"].map((kind) => option("checkbox", "kind", T(`profile.compare.kinds.${kind}`), draft.kinds[kind], kind)).join("")))
        + section(T("profile.compare.dates"), options(["day", "week", "month"].map((value) => option("radio", "dates", T(`profile.compare.datesIn.${value}`), draft.dates === value, value)).join("")))
        + section(T("common.labels.other"), options(option("checkbox", "exact", T("profile.compare.exact"), draft.exact) + option("checkbox", "servers", T("profile.compare.servers"), draft.servers) + option("checkbox", "group", T("profile.compare.group"), draft.group)))
        + (left.length ? section(T("profile.compare.leftOut", { count: left.length }), `<div class="cw-compare-left">${titles}${left.length > 1 ? `<button type="button" class="cw-btn" data-compare-put-all>${icon("settings_backup_restore")}<span>${TH("profile.compare.putAllBack")}</span></button>` : ""}</div>`) : "");
    }

    function automatic() {
      const best = [...state.endpoints].sort((a, b) => Number(b.titles) - Number(a.titles)).slice(0, AUTO_ACCOUNTS);
      return state.endpoints.filter((account) => best.includes(account)).map(refOf);
    }

    function fill(settings) {
      const known = state.endpoints.map(refOf);
      const chosen = settings.accounts.filter((ref) => known.includes(ref));
      const on = chosen.length >= 2 ? chosen : automatic();
      draft = { touched: settings === DEFAULTS, auto: !settings.accounts.length, order: [...on, ...known.filter((ref) => !on.includes(ref))], on: new Set(on), kinds: { ...DEFAULTS.kinds, ...settings.kinds }, dates: settings.dates, exact: !!settings.exact, servers: settings.servers !== false, group: settings.group !== false };
      renderSettings();
    }

    function openSettings() {
      const dialog = q("dialog");
      if (!dialog || !personal() || !state.settings) return;
      q("error").textContent = "";
      fill({ ...state.settings, accounts: state.accounts || state.settings.accounts });
      if (!dialog.open && !window.CW?.MobileUI?.openDialog(dialog)) dialog.showModal();
      q("dialog-title")?.focus({ preventScroll: true });
    }

    async function saveSettings(event) {
      event.preventDefault();
      const picked = draft.order.filter((ref) => draft.on.has(ref));
      if (draft.touched && picked.length < 2 && state.endpoints.length > 1) {
        q("error").textContent = T("profile.compare.needTwo");
        return;
      }
      const submit = q("dialog").querySelector('[type="submit"]');
      submit.disabled = true;
      try {
        const { kinds, dates, exact, servers, group } = draft;
        const data = await save({ ...(draft.touched ? { accounts: draft.auto ? [] : keepElsewhere(picked) } : {}), kinds, dates, exact, servers, group });
        state.settings = data.settings;
        state.accounts = null;
        state.pairsKey = "";
        q("dialog").close();
        submit.disabled = false;
        await load({ reset: true, quiet: true });
        deps.toast(T("profile.compare.saved"));
      } catch (error) {
        q("error").textContent = error.message || T("common.status.failed");
      } finally {
        submit.disabled = false;
      }
    }

    function wireSettings() {
      const dialog = q("dialog");
      if (!dialog) return;
      dialog.querySelector("form").addEventListener("submit", (event) => void saveSettings(event));
      dialog.addEventListener("change", (event) => {
        const input = event.target;
        if (input.dataset.comparePick) {
          if (input.checked) draft.on.add(input.dataset.comparePick);
          else draft.on.delete(input.dataset.comparePick);
          Object.assign(draft, { auto: false, touched: true });
          q("error").textContent = "";
        } else if (input.name === "compare-kind") draft.kinds[input.value] = input.checked;
        else if (input.name === "compare-dates") draft.dates = input.value;
        else if (input.name) draft[input.name.replace("compare-", "")] = input.checked;
      });
      dialog.addEventListener("click", (event) => {
        const target = event.target;
        if (target.closest("[data-compare-cancel]")) return void dialog.close();
        if (target.closest("[data-compare-reset]")) return void fill(DEFAULTS);
        const move = target.closest("[data-compare-move]");
        if (move) {
          const at = draft.order.indexOf(move.dataset.ref);
          const to = at + Number(move.dataset.compareMove);
          [draft.order[at], draft.order[to]] = [draft.order[to], draft.order[at]];
          Object.assign(draft, { auto: false, touched: true });
          renderSettings();
          const again = dialog.querySelector(`[data-compare-move="${move.dataset.compareMove}"][data-ref="${CSS.escape(move.dataset.ref)}"]`);
          (again?.disabled ? again.parentElement.querySelector("button:not([disabled])") : again)?.focus();
          return;
        }
        const put = target.closest("[data-compare-put]");
        const all = target.closest("[data-compare-put-all]");
        if (!put && !all) return;
        const keys = all ? state.settings.left_out.map((entry) => entry.key) : [put.dataset.comparePut];
        void putBack(keys).then((done) => { if (done) renderSettings(); });
      });
    }

    function wireSlider(host) {
      const at = (event) => {
        const box = host.querySelector(".cw-compare-stage").getBoundingClientRect();
        setSplit(((event.clientX - box.left) / box.width) * 100);
      };
      host.addEventListener("pointerdown", (event) => {
        const handle = event.target.closest(".cw-compare-handle");
        if (!handle || event.button !== 0) return;
        event.preventDefault();
        state.dragging = true;
        handle.setPointerCapture(event.pointerId);
        handle.focus({ preventScroll: true });
        handle.addEventListener("pointermove", at);
        const stop = () => {
          state.dragging = false;
          handle.removeEventListener("pointermove", at);
        };
        handle.addEventListener("lostpointercapture", stop, { once: true });
      });
      host.addEventListener("keydown", (event) => {
        if (!event.target.closest?.(".cw-compare-handle")) return;
        const step = event.shiftKey ? 10 : 2;
        const next = { ArrowLeft: state.split - step, ArrowDown: state.split - step, ArrowRight: state.split + step, ArrowUp: state.split + step, Home: 0, End: 100 }[event.key];
        if (next == null) return;
        event.preventDefault();
        setSplit(next);
      });
    }

    function onClick(event) {
      const target = event.target;
      const hit = (name) => target.closest?.(`[data-compare-${name}]`);
      const source = target.closest?.("[data-timeline-source]");
      if (source) return setSource(source.dataset.timelineSource);
      const view = hit("view");
      if (view) return setView(view.dataset.compareView);
      const show = hit("show");
      if (show) return setShow(show.dataset.compareShow);
      const type = hit("type");
      if (type) {
        state.type = type.dataset.compareType;
        return void load({ reset: true, quiet: true });
      }
      const add = hit("add");
      if (add) return void copyTo([add.closest("[data-compare-key]").dataset.compareKey], add.dataset.compareAdd);
      const menu = hit("actions");
      if (menu) return openMenu(menu);
      const column = hit("column");
      if (column) return openColumn(column);
      const place = hit("side");
      if (place) return pickSide(place);
      if (hit("swap")) return setSides([...state.sides].reverse());
      const pick = hit("select");
      if (pick) return void select(pick.dataset.compareSelect);
      if (hit("copy")) return void copyTo([...state.selected.keys()], state.missing);
      if (hit("review")) return void markReviewed([...state.selected.keys()]);
      if (hit("leave")) return void leaveOut([...state.selected.keys()]);
      const page = hit("page");
      if (!page || page.disabled) return;
      state.page = Math.max(1, Math.min(state.pageCount, Number(page.dataset.comparePage) || 1));
      void load({ quiet: true, scroll: true });
    }

    function writeHash() {
      if (!active() || !state.source) return;
      const now = String(window.location.hash || "");
      if (now && !/^#\/?compare(?:[/?]|$)/i.test(now)) return;
      const next = `#compare/${state.source}`;
      if (now === next) return;
      try { window.history.replaceState(window.history.state, "", `${window.location.pathname}${window.location.search}${next}`); } catch {}
    }

    function sourceFromHash() {
      const parts = String(window.location.hash || "").replace(/^#\/?/, "").split("?")[0].split("/");
      return parts[0].toLowerCase() === "compare" && panel()?.querySelector(`[data-timeline-source="${CSS.escape(parts[1] || "")}"]`) ? parts[1] : "";
    }

    function open({ fromHash = false } = {}) {
      const wanted = fromHash ? sourceFromHash() : "";
      const link = deps.takeSearch();
      if (link) {
        Object.assign(state, { search: link, show: "all", kind: "", missing: "", type: "all", page: 1 });
        if (q("search")) q("search").value = link;
      }
      if (wanted && wanted !== state.source) return setSource(wanted);
      if (state.loaded) writeHash();
      void load({ quiet: state.loaded, reset: !!link }).then(writeHash);
    }

    function wire() {
      const host = panel();
      if (!host) return;
      side()?.register("compare", {
        feature: () => "", toggles: true, item: (key) => state.items.find((item) => item.key === key), model, filter: sideFilter, canCopy: canChange,
        copyMissing: (ref) => void copyMissing(ref), reload, title: titleHtml, click: sideClick,
        removeKind: () => ({ ratings: "rating", watchlist: "watchlist", collection: "collection" }[state.source] || "history"),
      });
      deps.onTools({
        clear: clearFilters,
        all: { total: () => state.total, selected: () => state.selected.size, all: () => state.picked === pickSignature(), ready: () => personal() && !slider() && state.total > 0, searching: () => !!state.search.trim(), run: () => select("all"), clear: () => select("none") },
      });
      host.addEventListener("click", onClick);
      host.addEventListener("change", (event) => {
        const box = event.target.closest("[data-compare-select-item]");
        if (!box) return;
        if (box.checked) state.selected.set(box.dataset.compareSelectItem, true);
        else state.selected.delete(box.dataset.compareSelectItem);
        syncSelection();
      });
      q("kind")?.addEventListener("change", (event) => setFilter(event.target.value));
      q("sort")?.addEventListener("change", (event) => {
        state.sort = event.target.value;
        void save({ sort: state.sort });
        void load({ reset: true, quiet: true });
      });
      let typing = 0;
      q("search")?.addEventListener("input", (event) => {
        state.search = event.target.value || "";
        clearTimeout(typing);
        typing = setTimeout(() => void load({ reset: true, quiet: true }), 220);
      });
      deps.paging.wire(q("page-size"), state, PAGE_SIZES, savePrefs, () => void load({ quiet: true }));
      new ResizeObserver(fit).observe(q("list"));
      q("list").addEventListener("scroll", follow, { capture: true, passive: true });
      wireSlider(q("list"));
      wireSettings();
      renderControls();
    }

    return { wire, open, refresh: reload, openSettings };
  }

  (window.CW ||= {}).HubCompare = { create };
})();
