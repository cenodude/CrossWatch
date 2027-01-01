/* assets/js/item-actions.js */
/* CrossWatch - add and remove one title on providers from its provider icons */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const PLURAL_KEYS = { record: "record", "resume point": "resumePoint", account: "account", play: "play" };
  const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch]));
  const icon = (name) => `<span class="material-symbols-rounded" aria-hidden="true">${esc(name)}</span>`;
  const FEATURES = {
    watchlist: { noun: T("library.actions.noun.watchlist"), present: T("library.actions.present.watchlist"), missing: T("library.actions.missing.watchlist"), undo: true },
    history: { noun: T("library.actions.noun.history"), present: T("library.actions.present.history"), missing: T("library.actions.missing.history"), undo: false },
    ratings: { noun: T("library.actions.noun.ratings"), present: T("library.actions.present.ratings"), missing: T("library.actions.missing.ratings"), undo: true },
    collection: { noun: T("library.actions.noun.collection"), present: T("library.actions.present.collection"), missing: T("library.actions.missing.collection"), undo: true },
    progress: { noun: T("library.actions.noun.resumePoint"), present: T("library.actions.present.progress"), missing: T("library.actions.missing.progress"), undo: false },
  };
  const FEATURE_ICONS = { watchlist: "bookmark", history: "history", ratings: "star", collection: "video_library", progress: "resume" };
  const ARM_MS = 4200;
  const OK_MS = 900;
  const LIVE_GROUP = 20;
  const ID_KEYS = ["tmdb", "imdb", "tvdb", "trakt", "simkl", "anilist", "mal"];
  const targetCache = new Map();
  let seq = 0;
  let removeChain = Promise.resolve();
  const removeBatches = new Map();

  const refKey = (ref) => `${String(ref?.provider || "").toUpperCase()}:${String(ref?.instance || "default") || "default"}`;
  const cleanRef = (ref) => ({ provider: String(ref?.provider || "").toUpperCase(), instance: String(ref?.instance || "default") || "default" });
  const providerName = (provider) => window.CW?.ProviderMeta?.label?.(provider) || String(provider || "");
  const providerLogo = (provider) => window.CW?.ProviderMeta?.logoPath?.(provider) || "";
  const plural = (count, word) => T(`library.actions.count.${PLURAL_KEYS[word] || word}`, {count: Number(count) || 0});
  const listNames = (names) => (names.length <= 1 ? names.join("") : `${names.slice(0, -1).join(", ")} ${T("library.actions.and")} ${names[names.length - 1]}`);

  function canWrite() {
    if (window.CW?.ProfileViewAs?.active) return false;
    const data = document.documentElement?.dataset || {};
    return data.cwRole !== "user" || data.cwPermWrite === "on";
  }

  async function request(url, body, ms = 180000) {
    const controller = typeof AbortController === "function" ? new AbortController() : null;
    const timer = controller ? window.setTimeout(() => controller.abort("timeout"), ms) : 0;
    const init = body === undefined
      ? { cache: "no-store", credentials: "same-origin", signal: controller?.signal }
      : { method: "POST", cache: "no-store", credentials: "same-origin", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body), signal: controller?.signal };
    try {
      const res = await fetch(url, init);
      const data = await res.json().catch(() => ({}));
      if (!res.ok) throw new Error((typeof data?.detail === "string" && data.detail) || data?.message || data?.error || T("library.actions.requestFailed", {status: String(res.status)}));
      return data;
    } catch (e) {
      if (e?.name === "AbortError") throw new Error(T("library.actions.slow"));
      throw e;
    } finally {
      if (timer) window.clearTimeout(timer);
    }
  }

  function refLabel(ref, list = []) {
    const row = list.find((entry) => refKey(entry) === refKey(ref));
    if (row?.display) return row.display;
    return window.CW?.ProviderMeta?.placeLabel?.(ref.provider, ref.instance) || providerName(ref.provider);
  }

  function scalarIds(raw) {
    const out = {};
    for (const [key, value] of Object.entries(raw && typeof raw === "object" ? raw : {})) {
      if (value != null && value !== "" && typeof value !== "object") out[key] = value;
    }
    return out;
  }

  function identity(item) {
    const out = {};
    for (const field of ["type", "title", "year", "season", "episode"]) {
      if (item?.[field] != null && item[field] !== "") out[field] = item[field];
    }
    if (out.type === "tv") out.type = "show";
    const ids = scalarIds(item?.ids);
    for (const key of ID_KEYS) {
      if (ids[key] == null && item?.[key] != null && item[key] !== "" && typeof item[key] !== "object") ids[key] = item[key];
    }
    const showIds = { ...scalarIds(item?.ids?.show_ids), ...scalarIds(item?.show_ids) };
    if (Object.keys(ids).length) out.ids = ids;
    if (Object.keys(showIds).length) out.show_ids = showIds;
    return out;
  }

  const FOCUSABLE = "button:not([disabled]),input:not([disabled]),select:not([disabled]),textarea:not([disabled]),a[href],[tabindex]:not([tabindex='-1'])";

  function trapTab(event, container) {
    if (event.key !== "Tab" || !container) return;
    const nodes = [...container.querySelectorAll(FOCUSABLE)].filter((node) => node.offsetParent !== null || node === document.activeElement);
    if (!nodes.length) {
      event.preventDefault();
      container.focus?.({ preventScroll: true });
      return;
    }
    const first = nodes[0];
    const last = nodes[nodes.length - 1];
    const active = document.activeElement;
    if (!container.contains(active)) {
      event.preventDefault();
      (event.shiftKey ? last : first).focus({ preventScroll: true });
    } else if (event.shiftKey && (active === first || active === container)) {
      event.preventDefault();
      last.focus({ preventScroll: true });
    } else if (!event.shiftKey && active === last) {
      event.preventDefault();
      first.focus({ preventScroll: true });
    }
  }

  const isoFromEpoch = (epoch) => new Date(Number(epoch) * 1000).toISOString().replace(/\.\d{3}Z$/, "Z");
  const noonIso = (date) => `${String(date).slice(0, 10)}T12:00:00Z`;
  const exactIso = (date, time) => {
    if (!date || !time) return "";
    const at = new Date(`${String(date).slice(0, 10)}T${time.length === 5 ? `${time}:00` : time}`);
    return Number.isFinite(at.getTime()) ? at.toISOString().replace(/\.\d{3}Z$/, "Z") : "";
  };
  const fmtDate = (epoch) => {
    const date = new Date(Number(epoch) * 1000);
    const format = window.CW?.ProfileDateTime?.format;
    const options = { day: "numeric", month: "short", year: "numeric" };
    return typeof format === "function" ? format(date, options) : date.toLocaleDateString((window.CW?.I18n || window.__cwI18n)?.locale, options);
  };

  async function sendAdd(feature, ref, payload, name, rewatch = false) {
    const data = await request("/api/editor/send", {
      kind: feature,
      items: [payload],
      providers: [cleanRef(ref)],
      ...(rewatch ? { rewatch: true } : {}),
    });
    const row = (Array.isArray(data?.results) ? data.results : [])[0] || {};
    const excluded = Array.isArray(row.excluded) ? row.excluded[0]?.reason : "";
    if (excluded === "unknown_watch_date_unsupported") return { ok: false, skipped: true, error: T("library.actions.err.unknownDate", {name}) };
    if (excluded === "unknown_rewatch_unsupported") return { ok: false, skipped: true, error: T("library.actions.err.unknownRewatch", {name}) };
    if (excluded === "already_watched") return { ok: false, skipped: true, error: T("library.actions.err.watchedTitle", {name}) };
    if (row.error === "rewatch_not_supported") return { ok: false, skipped: true, error: T("library.actions.keepsOne", {name}) };
    if (row.error === "undated_not_supported") return { ok: false, skipped: true, error: T("library.actions.needsDate", {name}) };
    if (row.error === "undated_rewatch_not_supported") return { ok: false, skipped: true, error: T("library.actions.alreadyWatched", {name}) };
    if (row.error === "provider_not_allowed") return { ok: false, error: T("library.actions.err.notAllowed", {name}) };
    if (row.error === "unsupported_rating") return { ok: false, error: T("library.actions.err.score", {name}) };
    if (row.error) return { ok: false, error: T(`library.actions.err.${feature === "history" && row.error === "send_failed" ? "notConfirmed" : "notUpdated"}`, {name}) };
    const result = row.result || {};
    if (Number(result.confirmed) > 0) return { ok: true };
    if (Number(result.unresolved) > 0) return { ok: false, error: T("library.actions.err.noMatch", {name}) };
    if (Number(result.errors) > 0) return { ok: false, error: T("library.actions.err.returned", {name}) };
    if (Number(result.skipped) > 0) return { ok: true, note: "already there" };
    return row.ok ? { ok: true } : { ok: false, error: T("library.actions.err.notConfirmed", {name}) };
  }

  function queued(job) {
    const run = removeChain.then(job, job);
    removeChain = run.catch(() => {});
    return run;
  }

  function partResult(result, name, total) {
    const done = Number(result.removed) || 0;
    if (total < 2 || !done || !(Number(result.unresolved) > 0 || Number(result.errors) > 0)) return null;
    return partly(name, done, total);
  }

  const partly = (name, done, total) => ({ ok: false, error: T("library.actions.err.removedPart", {name, done: String(done), total: String(total)}) });

  function directResult(row, name, total = 1) {
    if (row.error === "needs_live_match") return null;
    const result = row.result || {};
    const part = partResult(result, name, total);
    if (part) return part;
    if (row.error === "provider_not_allowed") return { ok: false, error: T("library.actions.err.notAllowed", {name}) };
    if (row.error) return { ok: false, error: T("library.actions.err.removalFailed", {name}) };
    if (Number(result.removed) > 0) return { ok: true };
    if (Number(result.unresolved) > 0) return { ok: false, error: T("library.actions.err.notFound", {name}) };
    if (Number(result.skipped) > 0) return { ok: false, skipped: true, error: T("library.actions.err.cannotRemoveType", {name}) };
    return { ok: false, error: T("library.actions.err.removalNotConfirmed", {name}) };
  }

  function sendResult(row, name, total = 1) {
    const result = row.result || {};
    const part = partResult(result, name, total);
    if (part) return part;
    if (row.error) return { ok: false, error: T("library.actions.err.removalFailed", {name}) };
    if (Number(result.removed) > 0) return { ok: true };
    if (result.reason === "original_has_rewatches") return { ok: false, error: T("library.actions.err.originalHasRewatches", {name}) };
    if (Number(result.unresolved) > 0) return { ok: false, error: T("library.actions.err.stillReports", {name}) };
    if (Number(result.skipped) > 0) return { ok: true, note: "already gone" };
    return { ok: false, error: T("library.actions.err.removalNotConfirmed", {name}) };
  }

  function resultsFor(data, entries) {
    const rows = Array.isArray(data?.results) ? data.results : [];
    return entries.map((entry, index) => rows.find((row) => row?.provider && refKey(row) === refKey(entry.ref)) || (rows[index]?.provider ? {} : rows[index]) || {});
  }

  async function removeLive({ feature, items, entries }) {
    const refs = entries.map((entry) => entry.ref);
    const preview = await request("/api/editor/send/preview", { kind: feature, items, live_check: refs, only: refs }, 60000);
    const found = new Set((Array.isArray(preview?.providers) ? preview.providers : []).map(refKey));
    const results = new Map();
    const counts = new Map();
    const send = entries.filter((entry) => found.has(refKey(entry.ref)));
    const gone = entries.filter((entry) => !found.has(refKey(entry.ref)));
    if (gone.length) {
      const cleared = await request("/api/editor/send", { kind: feature, operation: "remove", direct: true, leftovers: true, providers: gone.map((entry) => entry.ref), items })
        .then((data) => resultsFor(data, gone), () => []);
      gone.forEach((entry, index) => counts.set(entry, Number(cleared[index]?.result?.removed) || 0));
      gone.forEach((entry, index) => results.set(entry, Number(cleared[index]?.result?.removed) > 0 ? { ok: true, note: "already gone" } : {
        ok: false,
        error: preview?.empty_reason === "pair_baseline_unavailable"
          ? T("library.actions.runPairsFirst")
          : T("library.actions.err.noRecord", {name: entry.name, noun: FEATURES[feature]?.noun || feature}),
      }));
    }
    if (send.length) {
      const sent = resultsFor(await request("/api/editor/send", {
        kind: feature,
        operation: "remove",
        confirmed: true,
        preview_id: preview.preview_id,
        providers: send.map((entry) => entry.ref),
        items,
        live_check: refs,
        only: refs,
      }), send);
      send.forEach((entry, index) => {
        counts.set(entry, Number(sent[index].result?.removed) || 0);
        results.set(entry, sendResult(sent[index], entry.name, items.length));
      });
    }
    return { results, counts };
  }

  async function removeBatch({ feature, items, entries }) {
    const settle = (entry, result) => {
      if (entry.done) return;
      entry.done = true;
      entry.resolve(result);
    };
    try {
      const direct = resultsFor(await request("/api/editor/send", { kind: feature, operation: "remove", direct: true, providers: entries.map((entry) => entry.ref), items }), entries);
      const live = [];
      entries.forEach((entry, index) => {
        const result = directResult(direct[index], entry.name, items.length);
        if (result) settle(entry, result);
        else live.push(entry);
      });
      if (!live.length) return;
      const worst = new Map();
      const removed = new Map();
      const byTitle = (entry) => feature === "history" && entry.ref.provider !== "KODI";
      for (const [rows, size] of [[live.filter(byTitle), LIVE_GROUP], [live.filter((entry) => !byTitle(entry)), items.length]]) {
        for (let start = 0; rows.length && start < items.length; start += size) {
          const { results, counts } = await removeLive({ feature, items: items.slice(start, start + size), entries: rows });
          for (const [entry, count] of counts) removed.set(entry, (removed.get(entry) || 0) + count);
          for (const [entry, result] of results) if (!worst.has(entry) || (worst.get(entry).ok && !result.ok)) worst.set(entry, result);
        }
      }
      for (const entry of live) {
        const result = worst.get(entry);
        settle(entry, !result.ok && items.length > 1 && removed.get(entry) ? partly(entry.name, removed.get(entry), items.length) : result);
      }
    } catch (e) {
      for (const entry of entries) {
        if (entry.done) continue;
        entry.done = true;
        entry.reject(e);
      }
    }
  }

  function editorRemove(feature, ref, rows, name) {
    const items = [].concat(rows);
    return new Promise((resolve, reject) => {
      const id = `${feature}\u0000${JSON.stringify(items)}`;
      let batch = removeBatches.get(id);
      if (!batch) {
        batch = { feature, items, entries: [] };
        removeBatches.set(id, batch);
        window.setTimeout(() => {
          removeBatches.delete(id);
          void queued(() => removeBatch(batch));
        }, 0);
      }
      batch.entries.push({ ref: cleanRef(ref), name, resolve, reject });
    });
  }

  function addTask(feature, ref, item, name, extra = {}) {
    const payload = { ...identity(item), ...extra.fields };
    return { ref: cleanRef(ref), play: extra.play, op: "add", name, once: feature === "history", exec: () => sendAdd(feature, ref, payload, name, !!extra.rewatch) };
  }

  function removeTask(feature, ref, item, name, extra = {}) {
    const items = [].concat(item).map((row) => ({ ...(row.key ? { key: row.key } : {}), ...identity(row) }));
    const exec = () => editorRemove(feature, cleanRef(ref), items, name);
    return { ref: cleanRef(ref), play: extra.play, scope: extra.scope, op: "remove", name, exec };
  }

  function progressTask(action, ref, record, name) {
    const url = action === "mark_watched" ? "/api/playback_progress/actions/mark_watched" : "/api/playback_progress/actions/remove";
    const exec = async () => {
      if (!record) return { ok: false, error: T("library.actions.err.noResume", {name}) };
      const data = await request(url, { provider: record.provider, instance_id: record.instance_id, remote_id: record.remote_id, canonical_key: record.canonical_key, record });
      return data?.ok ? { ok: true } : { ok: false, error: data?.message || T("library.actions.err.notConfirmed", {name}) };
    };
    return { ref: cleanRef(ref), op: action, name, once: action === "mark_watched", exec };
  }

  const toast = (() => {
    let el = null;
    let timer = 0;
    let current = 0;

    function ensure() {
      if (el) return el;
      el = document.createElement("div");
      el.className = "cw-ia-toast cw-page-item-actions";
      el.setAttribute("role", "status");
      el.setAttribute("aria-live", "polite");
      el.hidden = true;
      document.body.appendChild(el);
      el.addEventListener("click", (event) => {
        const button = event.target?.closest?.("[data-ia-toast]");
        if (!button) return;
        const action = el.__actions?.[button.dataset.iaToast];
        if (button.dataset.iaToast === "close") hide();
        else if (action) {
          hide();
          action();
        }
      });
      return el;
    }

    function hide() {
      window.clearTimeout(timer);
      if (el) el.hidden = true;
    }

    function show(id, { tone = "work", text = "", pct = 0, actions = {} }) {
      const node = ensure();
      current = id;
      window.clearTimeout(timer);
      node.__actions = actions;
      node.dataset.tone = tone;
      const symbol = tone === "work" ? "progress_activity" : tone === "ok" ? "check_circle" : "error";
      const buttons = [
        actions.retry ? `<button type="button" data-ia-toast="retry">${esc(actions.retryLabel || T("library.actions.retry"))}</button>` : "",
        actions.undo ? `<button type="button" data-ia-toast="undo">${icon("undo")}${TH("library.actions.undo")}</button>` : "",
        tone !== "work" ? `<button type="button" class="cw-ia-toast-close" data-ia-toast="close" aria-label="${TH("library.actions.dismiss")}">${icon("close")}</button>` : "",
      ].join("");
      const bar = tone === "work" ? `<span class="cw-ia-toast-bar is-progress" style="width:${Math.max(4, Math.min(100, pct))}%"></span>` : `<span class="cw-ia-toast-bar is-timer${tone === "bad" ? " is-long" : ""}"></span>`;
      node.innerHTML = `<span class="cw-ia-toast-icon${tone === "work" ? " is-spinning" : ""}">${icon(symbol)}</span><span class="cw-ia-toast-text">${esc(text)}</span>${buttons}${bar}`;
      node.hidden = false;
      if (tone !== "work") timer = window.setTimeout(() => { if (current === id) hide(); }, tone === "bad" ? 10000 : 6000);
    }

    return { show, hide, get current() { return current; } };
  })();

  function chipNodes(job, task) {
    const scope = task.scope || job.scope;
    const scopes = (typeof scope === "function" ? scope() : [scope]).filter(Boolean);
    const selector = `[data-ia-ref="${CSS.escape(refKey(task.ref))}"]${task.play != null ? `[data-ia-play="${CSS.escape(String(task.play))}"]` : ""}`;
    return scopes.flatMap((scope) => [...(scope.querySelectorAll?.(selector) || [])]);
  }

  function mark(job, task, phase, message = "") {
    for (const node of chipNodes(job, task)) {
      if (!node.dataset.iaTitle) node.dataset.iaTitle = node.getAttribute("title") || "";
      node.dataset.iaState = phase;
      if (phase === "work") {
        node.setAttribute("aria-busy", "true");
        node.setAttribute("title", `${task.name}: sending…`);
      } else {
        node.removeAttribute("aria-busy");
        node.setAttribute("title", phase === "fail" ? `${task.name}: ${message}` : node.dataset.iaTitle);
      }
      if (phase === "ok") {
        window.setTimeout(() => {
          if (node.dataset.iaState === "ok") delete node.dataset.iaState;
        }, OK_MS);
      }
    }
  }

  async function run(job) {
    const tasks = (job.tasks || []).filter(Boolean);
    if (!tasks.length) return { ok: [], failed: [] };
    const id = ++seq;
    const total = tasks.length;
    let done = 0;
    const ok = [];
    const failed = [];
    const progress = () => toast.show(id, { tone: "work", text: `${job.working} ${done}/${total}`, pct: ((done + 0.35) / total) * 100 });
    tasks.forEach((task) => mark(job, task, "work"));
    progress();
    await Promise.all(tasks.map(async (task) => {
      let result;
      try {
        result = await task.exec();
      } catch (e) {
        result = { ok: false, error: e?.message || T("library.actions.requestFailedShort") };
      }
      done += 1;
      (result.ok ? ok : failed).push({ task, result });
      mark(job, task, result.ok ? "ok" : "fail", result.error || "");
      if (done < total && toast.current === id) progress();
    }));
    const names = (rows) => listNames([...new Set(rows.map((row) => row.task.name))]);
    let text;
    if (!failed.length) text = job.done(ok.map((row) => row.task));
    else if (!ok.length) text = failed.length === 1 ? failed[0].result.error : T("library.actions.failedOn", {names: names(failed)});
    else text = T("library.actions.partial", {done: String(ok.length), total: String(total), names: names(failed)});
    const actions = {};
    const retry = failed.filter((row) => !row.result.skipped && !row.task.once).map((row) => row.task);
    if (retry.length) {
      actions.retry = () => void run({ ...job, tasks: retry });
      actions.retryLabel = retry.length === 1 ? T("library.actions.retryName", {name: retry[0].name}) : T("library.actions.retry");
    }
    if (ok.length && typeof job.undo === "function") {
      const undoJob = job.undo(ok.map((row) => row.task));
      if (undoJob) actions.undo = () => void run(undoJob);
    }
    if (toast.current === id) toast.show(id, { tone: failed.length ? "bad" : "ok", text, actions });
    if (ok.length) {
      try {
        window.dispatchEvent(new CustomEvent("cw:item-changed", { detail: { feature: job.feature, item: job.item || null } }));
      } catch {}
      try {
        await job.onChanged?.();
      } catch {}
    }
    return { ok, failed };
  }

  const count = (tasks, single) => {
    const accounts = new Set(tasks.map((task) => refKey(task.ref)));
    return accounts.size === 1 ? tasks[0].name : single(accounts.size);
  };

  function singlePlayKey(play, ref, target) {
    const entry = (play?.present || []).find((row) => refKey(row) === refKey(ref));
    if (!entry?.key || !target?.rewatch_read || !target?.rewatch_write) return "";
    if (entry.event) return entry.key;
    return Number(entry.epoch) > 0 && !target.first_watch_wipes ? `${entry.key}@${Number(entry.epoch)}` : "";
  }

  const clearsAllPlays = (play, ref, target) => !singlePlayKey(play, ref, target);

  function playItem(base, play, ref, target) {
    const single = singlePlayKey(play, ref, target);
    const merged = { ...base, ...identity(play) };
    if (single) return { ...merged, key: single };
    const { key, ...rest } = merged;
    return rest;
  }

  function removeItems({ feature, item, entries, onChanged }) {
    const tasks = (entries || []).map((entry) => removeTask(feature, entry.ref, entry.item, entry.name));
    return run({
      feature,
      item,
      scope: () => [],
      onChanged,
      tasks,
      working: T("library.actions.job.removingFrom", {target: count(tasks, (n) => T("library.actions.count.provider", {count: n}))}),
      done: (okTasks) => T("library.actions.job.removedFrom", {target: count(okTasks, (n) => T("library.actions.count.provider", {count: n}))}),
      undo: FEATURES[feature]?.undo ? (okTasks) => restoreJob({ feature, item, onChanged }, (entries || []).filter((entry, index) => okTasks.includes(tasks[index]))) : null,
    });
  }

  function trackerTask(tracker, items) {
    const ref = { provider: "CROSSWATCH", instance: tracker.instance };
    const task = { ref: cleanRef(ref), op: "remove", name: tracker.name, account: tracker.name };
    task.exec = () => queued(async () => {
      try {
        const data = await request("/api/tracker/titles/delete", { provider_instance: tracker.instance, items, expected: tracker.total });
        task.batch = data.batch;
        return { ok: true };
      } catch (e) {
        if (e?.message === "titles_changed") return { ok: false, skipped: true, error: T("library.actions.err.titlesChanged", {name: tracker.name}) };
        if (e?.message === "sync_running") return { ok: false, error: T("tracker.errors.syncRunning") };
        return { ok: false, error: T("library.actions.err.removalFailed", {name: tracker.name}) };
      }
    });
    return task;
  }

  function removeEverything({ item = null, items, trackers = [], groups = [], onChanged }) {
    const tasks = trackers.map((tracker) => trackerTask(tracker, items.map((row) => identity(row))));
    for (const { feature, entries } of groups) {
      const accounts = new Map();
      for (const entry of entries) {
        const key = refKey(entry.ref);
        if (!accounts.has(key)) accounts.set(key, { ref: entry.ref, name: entry.name, items: [] });
        accounts.get(key).items.push(entry.item);
      }
      for (const row of accounts.values()) tasks.push({ ...removeTask(feature, row.ref, row.items, `${row.name} ${FEATURES[feature].noun}`), account: row.name });
    }
    const target = (rows) => {
      const names = [...new Map(rows.map((task) => [refKey(task.ref), task.account])).values()];
      return names.length === 1 ? names[0] : T("library.actions.count.account", {count: names.length});
    };
    return run({
      feature: "everything",
      item,
      scope: () => [],
      onChanged,
      tasks,
      working: T("library.actions.job.removingFrom", {target: target(tasks)}),
      done: (okTasks) => T("library.actions.job.removedFrom", {target: target(okTasks)}),
      undo: (okTasks) => {
        const back = okTasks.filter((task) => task.batch);
        if (!back.length) return null;
        return {
          feature: "everything",
          item,
          scope: () => [],
          onChanged,
          tasks: back.map((task) => ({
            ref: task.ref,
            op: "add",
            name: task.name,
            account: task.account,
            exec: () => queued(() => request("/api/tracker/undo", { provider_instance: task.ref.instance, batch: task.batch }).then(() => ({ ok: true }), () => ({ ok: false, error: T("library.actions.err.restoreFailed", {name: task.name}) }))),
          })),
          working: T("library.actions.job.restoring", {target: target(back)}),
          done: (rows) => T("library.actions.job.restored", {target: target(rows)}),
        };
      },
    });
  }

  function restoreJob({ feature, item, onChanged }, entries) {
    const kept = feature === "ratings" ? entries.filter((entry) => entry.rating != null) : entries;
    if (!kept.length) return null;
    const tasks = kept.map((entry) => addTask(feature, entry.ref, entry.item, entry.name, feature === "ratings" ? { fields: { rating: entry.rating } } : {}));
    return {
      feature,
      item,
      scope: () => [],
      onChanged,
      tasks,
      working: T(`library.actions.job.${feature === "ratings" ? "ratingOn" : "addingTo"}`, {target: count(tasks, (n) => T("library.actions.count.provider", {count: n}))}),
      done: (okTasks) => T(`library.actions.job.${feature === "ratings" ? "ratedOn" : "addedTo"}`, {target: count(okTasks, (n) => T("library.actions.count.provider", {count: n}))}),
    };
  }

  function addJob(ctx, refs, list, options = {}) {
    const { feature, item } = ctx;
    const fields = options.fields || {};
    const tasks = refs.map((ref) => addTask(feature, ref, item, refLabel(ref, list), { fields: options.fieldsFor ? options.fieldsFor(ref) : fields, rewatch: options.rewatchFor?.(ref), play: options.play }));
    const verbKey = feature === "ratings" ? "ratingOn" : feature === "history" ? "addingWatch" : "addingTo";
    return {
      feature,
      item,
      scope: ctx.scope,
      onChanged: ctx.onChanged,
      tasks,
      working: T(`library.actions.job.${verbKey}`, {target: count(tasks, (n) => T("library.actions.count.provider", {count: n}))}),
      done: options.done || ((okTasks) => T(`library.actions.job.${feature === "ratings" ? "ratedOn" : feature === "history" ? "watchAdded" : "addedTo"}`, {target: count(okTasks, (n) => T("library.actions.count.provider", {count: n}))})),
      undo: FEATURES[feature]?.undo && !options.noUndo ? (okTasks) => removeJob(ctx, okTasks.map((task) => task.ref), list, { noUndo: true, play: options.play }) : null,
    };
  }

  function removeJob(ctx, refs, list, options = {}) {
    const { feature, item } = ctx;
    const tasks = refs.map((ref) => removeTask(feature, ref, options.itemFor ? options.itemFor(ref) : item, refLabel(ref, list), { play: options.play }));
    return {
      feature,
      item,
      scope: ctx.scope,
      onChanged: ctx.onChanged,
      tasks,
      working: T("library.actions.job.removingFrom", {target: count(tasks, (n) => T("library.actions.count.provider", {count: n}))}),
      done: options.done || ((okTasks) => T("library.actions.job.removedFrom", {target: count(okTasks, (n) => T("library.actions.count.provider", {count: n}))})),
      undo: FEATURES[feature]?.undo && !options.noUndo
        ? (okTasks) => addJob(ctx, okTasks.map((task) => task.ref), list, {
          noUndo: true,
          fieldsFor: feature === "ratings" ? (ref) => ({ rating: ratingOf(ctx, ref) }) : null,
        })
        : null,
    };
  }

  function ratingOf(ctx, ref) {
    const hit = (ctx.refs?.present || []).find((entry) => refKey(entry) === refKey(ref));
    const value = Number(hit?.rating ?? ctx.rating);
    return Number.isFinite(value) && value >= 0.5 && value <= 10 ? value : null;
  }

  const REASONS = {
    read_only: T("library.actions.reason.readOnly"),
    anime_only: T("library.actions.reason.animeOnly"),
    type_not_supported: T("library.actions.reason.type"),
    provider_unavailable: T("library.actions.reason.unavailable"),
  };
  const accountName = (ref, list = []) => {
    const row = list.find((entry) => refKey(entry) === refKey(ref));
    if (row?.instance_label) return row.instance_label;
    return !ref.instance || ref.instance === "default" ? T("library.actions.default") : ref.instance;
  };
  const logoHtml = (provider, cls = "cw-ia-logo") => {
    const logo = providerLogo(provider);
    return `<span class="${cls}">${logo ? `<img src="${esc(logo)}" alt="">` : `<b>${esc(providerName(provider).slice(0, 2))}</b>`}</span>`;
  };

  function targetQuery(item) {
    const type = String(item?.type || "").toLowerCase();
    const ids = identity(item).ids || {};
    const anime = type === "anime" || ["anilist", "mal", "kitsu"].some((key) => ids[key] != null && ids[key] !== "");
    const page = document.documentElement?.dataset?.cwPage;
    const profile = window.CW?.ProfileViewAs?.id || (page === "profile" ? "" : window.CW?.OverviewProfile?.id) || "";
    return { media_type: type === "tv" ? "show" : type, anime, user_profile: profile };
  }

  function targets(feature, query = {}) {
    const params = new URLSearchParams({ kind: feature });
    if (query.media_type) params.set("media_type", query.media_type);
    if (query.anime) params.set("anime", "true");
    if (query.user_profile) params.set("user_profile", query.user_profile);
    const key = params.toString();
    if (!targetCache.has(key)) {
      const pending = request(`/api/editor/send/item-targets?${key}`)
        .then((data) => ({
          rows: (Array.isArray(data?.providers) ? data.providers : []).map((row) => ({ ...row, ...cleanRef(row) })),
          hidden: (Array.isArray(data?.hidden) ? data.hidden : []).map((row) => ({ ...row, ...cleanRef(row) })),
          others: (Array.isArray(data?.others) ? data.others : []).map((row) => ({ ...row, ...cleanRef(row) })),
          hasPair: data?.has_pair !== false,
        }))
        .catch(() => {
          targetCache.delete(key);
          return { rows: [], hidden: [], others: [], hasPair: true };
        });
      targetCache.set(key, pending);
    }
    return targetCache.get(key);
  }

  const menu = (() => {
    let el = null;
    let ctx = null;
    let list = [];
    let hidden = [];
    let others = [];
    let armedUntil = 0;
    let armedRow = "";
    let armTimer = 0;
    let score = 0;
    let lastFocus = null;
    let when = "now";
    let customDate = "";
    let customTime = "";

    const isNarrow = () => !!window.matchMedia?.("(max-width: 560px)")?.matches;
    const writable = (ref) => list.some((row) => refKey(row) === refKey(ref));
    const isOther = (ref) => others.some((row) => refKey(row) === refKey(ref));
    const missingRefs = () => (ctx.refs.missing || []).map(cleanRef).filter((ref) => writable(ref) && !isOther(ref));
    const pairNote = () => T("library.actions.notInPair", {noun: FEATURES[ctx.feature].noun});
    const hiddenReason = (ref) => {
      const row = hidden.find((entry) => refKey(entry) === refKey(ref));
      return row ? REASONS[row.reason] || T("library.actions.cannotChange") : "";
    };
    const progressRows = () => (Array.isArray(ctx?.progressRows) ? ctx.progressRows : []);
    const focusRow = () => progressRows().find((row) => row.rid === ctx?.focusRow) || null;
    const rowAllows = (row, kind) => !!(kind === "mark_watched" ? row?.record?.can_mark_watched : row?.record?.can_remove_progress);
    const isArmed = (key) => Date.now() < armedUntil && armedRow === key;

    function ensure() {
      if (el) return el;
      el = document.createElement("div");
      el.className = "cw-ia-pop cw-page-item-actions";
      el.setAttribute("role", "dialog");
      el.hidden = true;
      document.body.appendChild(el);
      el.addEventListener("click", onClick);
      el.addEventListener("pointerover", event => {
        const star = event.target.closest("[data-ia-score]");
        if (star && !star.disabled) previewScore(Number(star.dataset.iaScore));
      });
      el.addEventListener("pointerout", event => {
        if (event.target.closest(".cw-ia-rating-choices") && !event.relatedTarget?.closest?.(".cw-ia-rating-choices")) previewScore(score);
      });
      el.addEventListener("focusin", event => {
        const star = event.target.closest("[data-ia-score]");
        if (star && !star.disabled) previewScore(Number(star.dataset.iaScore));
      });
      el.addEventListener("focusout", event => {
        if (event.target.closest(".cw-ia-rating-choices") && !event.relatedTarget?.closest?.(".cw-ia-rating-choices")) previewScore(score);
      });
      el.addEventListener("keydown", event => {
        const star = event.target.closest("[data-ia-score]");
        if (!star) return;
        const values = scoreScale().values;
        const index = values.indexOf(Number(star.dataset.iaScore));
        const next = event.key === "ArrowRight" || event.key === "ArrowUp" ? values[Math.min(values.length - 1, index + 1)]
          : event.key === "ArrowLeft" || event.key === "ArrowDown" ? values[Math.max(0, index - 1)]
          : event.key === "Home" ? values[0] : event.key === "End" ? values.at(-1) : null;
        if (next === null) return;
        event.preventDefault();
        el.querySelector(`[data-ia-score="${next}"]`)?.focus();
      });
      el.addEventListener("change", (event) => {
        if (!event.target?.matches?.("[data-ia-act=date],[data-ia-act=time]")) return;
        if (event.target.matches("[data-ia-act=time]")) {
          customTime = String(event.target.value || "");
          el.querySelectorAll("[data-ia-act=add-one],[data-ia-act=add-all]").forEach((button) => { button.disabled = !dateReady(); });
          return;
        }
        customDate = String(event.target.value || "");
        render();
      });
      document.addEventListener("pointerdown", (event) => {
        if (el.hidden || el.contains(event.target) || ctx?.anchor?.contains?.(event.target)) return;
        close(false);
      }, true);
      document.addEventListener("keydown", (event) => {
        if (el.hidden) return;
        if (event.key === "Tab") {
          if (el.classList.contains("is-sheet") || el.contains(document.activeElement)) trapTab(event, el);
          return;
        }
        if (event.key !== "Escape") return;
        event.preventDefault();
        event.stopPropagation();
        close(true);
      }, true);
      window.addEventListener("resize", () => {
        if (!el.hidden) place();
      });
      document.addEventListener("scroll", (event) => {
        if (!el.hidden && !el.contains(event.target)) close(false);
      }, true);
      return el;
    }

    function close(restoreFocus) {
      if (!el || el.hidden) return;
      el.hidden = true;
      window.clearTimeout(armTimer);
      armedUntil = 0;
      armedRow = "";
      ctx?.anchor?.classList?.remove("is-ia-open");
      if (restoreFocus && lastFocus?.isConnected) lastFocus.focus({ preventScroll: true });
      ctx = null;
    }

    function place() {
      const anchor = ctx?.anchor;
      if (!anchor?.isConnected) return close(false);
      el.classList.toggle("is-sheet", isNarrow());
      if (isNarrow()) {
        el.style.left = "";
        el.style.top = "";
        return;
      }
      const rect = anchor.getBoundingClientRect();
      const width = el.offsetWidth;
      const height = el.offsetHeight;
      const gap = 8;
      let left = Math.min(Math.max(12, rect.left), window.innerWidth - width - 12);
      let top = rect.bottom + gap;
      if (top + height > window.innerHeight - 12 && rect.top - gap - height > 12) top = rect.top - gap - height;
      left = Math.max(12, left);
      el.style.left = `${Math.round(left)}px`;
      el.style.top = `${Math.round(Math.max(12, top))}px`;
    }

    function arm(key) {
      armedRow = key;
      armedUntil = Date.now() + ARM_MS;
      window.clearTimeout(armTimer);
      armTimer = window.setTimeout(() => {
        armedUntil = 0;
        armedRow = "";
        render();
      }, ARM_MS);
      render();
    }

    const item = (action, symbol, label, tone = "", extra = "") => `<button type="button" class="cw-ia-item${tone ? ` is-${tone}` : ""}" data-ia-act="${action}"${extra}>${icon(symbol)}<span>${esc(label)}</span></button>`;
    const section = (label) => `<div class="cw-ia-section">${esc(label)}</div>`;
    const scoreScale = () => scaleFor(ctx?.focus);

    function scaleFor(ref) {
      const scale = list.find(row => refKey(row) === refKey(ref))?.rating_scale;
      return Array.isArray(scale?.values) ? scale : {values:[],max:10,display_factor:1,unavailable:true};
    }

    function projectedScore(value, scale) {
      if (value == null) return null;
      if (scale.bands) return scale.bands.find(band => value >= band.min && value < band.max)?.value ?? null;
      if (scale.round_step) return Math.max(scale.values[0], Math.min(scale.values.at(-1), Math.floor(value / scale.round_step + 0.5) * scale.round_step));
      return value;
    }

    function selectableScore(value, scale) {
      if (!scale.values.length || value == null) return null;
      const projected = projectedScore(value, scale) ?? value;
      return scale.values.includes(projected) ? projected : scale.values.reduce((best, choice) => {
        const distance = Math.abs(choice - projected) - Math.abs(best - projected);
        return distance < 0 || (distance === 0 && choice > best) ? choice : best;
      });
    }

    function scoreText(value, scale = scoreScale()) {
      const projected = projectedScore(value, scale);
      return projected == null ? T("library.actions.notRated") : scale.labels?.[projected] || `${projected * scale.display_factor}/${scale.max}`;
    }

    const ratingWord = (value) => { const n = Number(value) * 2; return value != null && Number.isInteger(n) && n >= 1 && n <= 20 ? T(`tracker.rate.l${n}`) : ""; };

    function ratingStars() {
      const scale = scoreScale();
      if (scale.unavailable) return '<p class="cw-ia-note">' + TH("library.actions.ratingUnavailable") + '</p>';
      const half = scale.values.some(value => !Number.isInteger(value * scale.display_factor));
      const label = value => value == null ? T("library.actions.notRated") : scale.labels?.[value] || `${value * scale.display_factor}`;
      const slots = half && !scale.labels ? Array.from({length: 20}, (_, i) => (i + 1) / 2) : scale.values;
      const buttons = slots.map(value => `<button type="button" class="${scale.labels ? "cw-ia-seg" : "cw-ia-star"}${half && Number.isInteger(value) ? " is-right" : ""}${(scale.labels ? value === score : value <= score) ? " is-lit" : ""}${value === score ? " is-on" : ""}" data-ia-act="score" data-ia-score="${value}"${scale.values.includes(value) ? "" : " disabled"} aria-label="${scale.labels ? esc(label(value)) : TH("library.actions.rateOutOf", {value: String(label(value)), max: String(scale.max)})}" aria-pressed="${value === score}">${scale.labels ? esc(label(value)) : icon("star")}</button>`).join("");
      return `<div class="cw-ia-score"><div class="cw-ia-score-summary"><span data-ia-score-word>${esc((!scale.labels && ratingWord(score)) || T("library.actions.yourScore"))}</span><strong><b data-ia-score-value>${esc(label(score))}</b>${scale.labels || score == null ? "" : `<small>/${scale.max}</small>`}</strong></div><div class="cw-ia-rating-choices ${scale.labels ? "cw-ia-segs" : `cw-ia-stars${half ? "" : " is-whole"}`}" style="--ia-score-count:${scale.values.length}" role="group" aria-label="${TH("library.actions.yourRating")}">${buttons}</div></div>`;
    }

    function previewScore(value) {
      const scale = scoreScale();
      el.querySelectorAll("[data-ia-score]").forEach(button => {
        button.classList.toggle("is-lit", scale.labels ? Number(button.dataset.iaScore) === value : Number(button.dataset.iaScore) <= value);
        if (scale.labels) button.classList.toggle("is-on", Number(button.dataset.iaScore) === value);
      });
      const label = el.querySelector("[data-ia-score-value]");
      if (label) label.textContent = value == null ? T("library.actions.notRated") : scale.labels?.[value] || String(value * scale.display_factor);
      const word = el.querySelector("[data-ia-score-word]");
      if (word) word.textContent = (!scale.labels && ratingWord(value)) || T("library.actions.yourScore");
    }

    function head(symbol, title, sub, logoProvider = "") {
      const mark = logoProvider ? logoHtml(logoProvider) : `<span class="cw-ia-logo is-icon">${icon(symbol)}</span>`;
      return `<div class="cw-ia-head">${mark}<span class="cw-ia-head-copy"><strong>${esc(title)}</strong>${sub ? `<small>${esc(sub)}</small>` : ""}</span></div>`;
    }

    function links() {
      const out = [];
      if (ctx.feature === "history" && typeof ctx.openHistory === "function") out.push(item("history", "history", T("library.actions.historyRewatches"), "accent"));
      if (typeof ctx.openDetails === "function") out.push(item("details", "dashboard", T("library.actions.openDetails"), "accent"));
      return out.length ? `<div class="cw-ia-list">${out.join("")}</div>` : "";
    }

    function addLabel(target, here = false) {
      if (ctx.feature === "history" && here) return when === "copy" ? T("library.actions.copyWatchHere", {date: fmtDate(ctx.epoch)}) : T("library.actions.markWatchedHere");
      if (ctx.feature === "history") return when === "copy" ? T("library.actions.copyWatch", {date: fmtDate(ctx.epoch), target}) : T("library.actions.markWatchedOn", {target});
      if (ctx.feature === "collection") return here ? T("library.actions.addCollectionHere") : T("library.actions.addCollection", {target});
      return here ? T("library.actions.addWatchlistHere") : T("library.actions.addWatchlist", {target});
    }

    function removeLabel() {
      if (ctx.feature === "ratings") return T("library.actions.removeRatingHere");
      if (ctx.feature === "history") return T("library.actions.removeAllHere");
      if (ctx.feature === "collection") return T("library.actions.removeCollectionHere");
      return T("library.actions.removeWatchlistHere");
    }

    const dateReady = () => ctx.feature !== "history" || when !== "custom" || (/^\d{4}-\d{2}-\d{2}$/.test(customDate) && !(Date.parse(exactIso(customDate, customTime)) > Date.now()));

    function whenHtml() {
      if (ctx.feature !== "history") return "";
      if (ctx.focus && list.find((row) => refKey(row) === refKey(ctx.focus))?.dated_write === false) {
        when = "now";
        return `<p class="cw-ia-note">${TH("library.actions.noDates")}</p>`;
      }
      const options = [...(ctx.epoch ? [["copy", T("library.actions.sameDate"), T("library.actions.sameDateHint", {date: fmtDate(ctx.epoch)})]] : []), ["now", T("library.actions.now"), T("library.actions.watchedNow")],
        ...(ctx.releaseDate ? [["release", T("library.actions.release"), T("library.actions.onReleaseDate", {date: ctx.releaseDate})]] : []), ["custom", T("library.actions.pickDate"), T("library.actions.pickWatchDate")]];
      const segs = options.map(([value, label, title]) => `<button type="button" role="radio" aria-checked="${when === value}" class="cw-ia-seg${when === value ? " is-on" : ""}" data-ia-act="when" data-ia-when="${value}" title="${esc(title)}">${esc(label)}</button>`).join("");
      const date = when === "custom" ? `<div class="cw-ia-datetime"><label class="cw-ia-date"><span>${TH("library.actions.watchedOn")}</span><input type="date" data-ia-act="date" value="${esc(customDate)}" max="${esc(new Date().toISOString().slice(0, 10))}"></label><label class="cw-ia-date"><span>${TH("library.quickAdd.timeAt")}</span><input type="time" step="1" data-ia-act="time" value="${esc(customTime)}"></label></div>` : "";
      return `<div class="cw-ia-when"><div class="cw-ia-segs" role="radiogroup" aria-label="${TH("library.actions.whenWatched")}">${segs}</div>${date}</div>`;
    }

    function focusHtml() {
      const { feature, focus, refs } = ctx;
      const present = (refs.present || []).some((ref) => refKey(ref) === refKey(focus));
      const name = providerName(focus.provider);
      const rating = present && feature === "ratings" ? ratingOf(ctx, focus) : null;
      const sub = feature === "ratings" ? "" : present ? FEATURES[feature].present : FEATURES[feature].missing;
      const top = head("", `${name} · ${accountName(focus, list)}`, sub, focus.provider);
      const body = [];
      const unpaired = list.some((row) => refKey(row) === refKey(focus) && row.in_pair === false);
      const undated = feature === "history" && list.find((row) => refKey(row) === refKey(focus))?.dated_write === false;
      if (!writable(focus)) {
        body.push(`<p class="cw-ia-note">${icon("lock")}${esc(hiddenReason(focus) || T("library.actions.notYours"))}</p>`);
      } else if (present) {
        if (feature === "ratings") {
          body.push(ratingStars());
        }
        const armed = isArmed("one");
        body.push(item("remove-one", armed ? "warning" : "delete", armed ? T("library.actions.clickRemoveAll") : removeLabel(), "danger"));
      } else {
        if (feature === "ratings") body.push(ratingStars());
        if (!undated) {
          body.push(whenHtml());
          if (feature !== "ratings") body.push(item("add-one", "add", addLabel(name, true), "accent", dateReady() ? "" : " disabled"));
        }
      }
      if (unpaired) body.push(`<p class="cw-ia-note">${icon("info")}${esc(pairNote())}</p>`);
      return `${top}<div class="cw-ia-list">${body.join("")}</div>${links()}`;
    }

    function coverageHtml() {
      const { feature, refs } = ctx;
      const present = (refs.present || []).map((ref) => ({ ...ref, ...cleanRef(ref) }));
      const missing = missingRefs();
      const total = present.length + missing.length;
      const title = !total ? ctx.item?.title || T("library.actions.title") : !missing.length ? (feature === "history" ? T("library.actions.watchedEvery") : T("library.actions.onEvery")) : T("library.actions.onOf", {present: String(present.length), total: String(total)});
      const sub = !total ? (hidden.length ? "" : pairNote()) : missing.length ? T("library.actions.missingOn", {names: listNames(missing.map((ref) => providerName(ref.provider)))}) : FEATURES[feature].present;
      const rows = [...present.map((ref) => ({ ref, on: true })), ...missing.map((ref) => ({ ref, on: false }))].map(({ ref, on }) => {
        const key = refKey(ref);
        const canWrite = writable(ref);
        const rating = on && feature === "ratings" ? ratingOf(ctx, ref) : null;
        const pill = on ? `<span class="cw-ia-pill is-on">${esc(rating != null ? scoreText(rating, scaleFor(ref)) : T("library.actions.on"))}</span>` : `<span class="cw-ia-pill is-off">${TH("library.actions.missingPill")}</span>`;
        const armed = isArmed(`row:${key}`);
        const action = !canWrite
          ? `<span class="cw-ia-lock" title="${esc(hiddenReason(ref) || T("library.actions.notYours"))}">${icon("lock")}</span>`
          : on
            ? `<button type="button" class="cw-ia-link is-danger${armed ? " is-armed" : ""}" data-ia-act="row" data-ia-ref="${esc(key)}" data-ia-on="1">${armed ? TH("library.actions.confirm") : T("library.actions.remove")}</button>`
            : `<button type="button" class="cw-ia-link" data-ia-act="${feature === "ratings" ? "choose-rating" : "row"}" data-ia-ref="${esc(key)}" data-ia-on="0"${feature === "ratings" && scaleFor(ref).unavailable ? " disabled" : ""}>${TH(feature === "ratings" ? "library.actions.chooseRating" : "library.actions.add")}</button>`;
        return `<div class="cw-ia-row${on ? " is-on" : ""}">${logoHtml(ref.provider)}<span class="cw-ia-row-copy"><strong>${esc(providerName(ref.provider))}</strong><small>${esc(accountName(ref, list))}</small></span>${pill}${action}</div>`;
      }).join("");
      const removable = present.filter(writable);
      const foot = [];
      if (missing.length && feature !== "ratings") foot.push(`<button type="button" class="cw-ia-btn is-primary" data-ia-act="add-all"${dateReady() ? "" : " disabled"}>${esc(missing.length === 1 ? addLabel(providerName(missing[0].provider)).replace(/ (watchlist|collection)$/, "") : T("library.actions.addMissing", {count: missing.length}))}</button>`);
      if (removable.length > 1) {
        const armed = isArmed("all");
        foot.push(`<button type="button" class="cw-ia-btn is-danger${armed ? " is-armed" : ""}" data-ia-act="remove-all">${esc(armed ? T("library.actions.clickConfirm") : T("library.actions.removeFromAll"))}</button>`);
      }
      const presentKeys = new Set(present.map(refKey));
      const extra = others.map(cleanRef).filter((ref) => !presentKeys.has(refKey(ref)));
      const extraRows = extra.map((ref) => {
        const key = refKey(ref);
        const action = `<button type="button" class="cw-ia-link" data-ia-act="${feature === "ratings" ? "choose-rating" : "row"}" data-ia-ref="${esc(key)}" data-ia-on="0"${feature === "ratings" && scaleFor(ref).unavailable ? " disabled" : ""}>${TH(feature === "ratings" ? "library.actions.chooseRating" : "library.actions.add")}</button>`;
        return `<div class="cw-ia-row">${logoHtml(ref.provider)}<span class="cw-ia-row-copy"><strong>${esc(providerName(ref.provider))}</strong><small>${esc(accountName(ref, list))}</small></span><span class="cw-ia-pill is-off">${TH("library.actions.notSyncedPill")}</span>${action}</div>`;
      }).join("");
      const empty = !rows && !extraRows ? `<p class="cw-ia-note">${icon("info")}${TH("library.actions.noneCanHold")}</p>` : "";
      return `${head(FEATURE_ICONS[feature], title, sub)}${missing.length || extra.length ? whenHtml() : ""}${rows || empty ? `${section(T("library.actions.yourAccounts"))}<div class="cw-ia-rows">${rows || empty}</div>` : ""}${extraRows ? `${section(T("library.actions.otherAccounts"))}<div class="cw-ia-rows">${extraRows}</div><p class="cw-ia-note">${icon("info")}${TH("library.actions.otherNote")}</p>` : ""}${links()}${foot.length ? `<div class="cw-ia-foot">${foot.join("")}</div>` : ""}`;
    }

    function progressHtml() {
      const row = focusRow();
      if (ctx.focusRow != null) {
        if (!row) return `${head("resume", T("library.actions.resumePoint"), T("library.actions.resumeGone"))}`;
        const body = [];
        if (rowAllows(row, "mark_watched")) body.push(item("pg-watched-one", "check_circle", T("library.actions.markWatched"), "accent"));
        if (rowAllows(row, "remove")) body.push(item("pg-clear-one", "delete", T("library.actions.removeResume"), "danger"));
        if (!body.length) body.push(`<p class="cw-ia-note">${icon("lock")}${TH("library.actions.noChanges", {name: row.provider_label})}</p>`);
        return `${head("", row.label, `${Math.round(Number(row.record?.progress_percent) || 0)}% watched`, row.provider)}<div class="cw-ia-list">${body.join("")}</div>`;
      }
      const rows = progressRows();
      const list2 = rows.map((entry) => {
        const pct = Math.round(Number(entry.record?.progress_percent) || 0);
        const actions = [
          rowAllows(entry, "mark_watched") ? `<button type="button" class="cw-ia-link" data-ia-act="pg-watched-row" data-ia-rid="${esc(entry.rid)}">${TH("library.actions.watched")}</button>` : "",
          rowAllows(entry, "remove") ? `<button type="button" class="cw-ia-link is-danger" data-ia-act="pg-clear-row" data-ia-rid="${esc(entry.rid)}">${TH("library.actions.remove")}</button>` : "",
        ].join("");
        return `<div class="cw-ia-row is-on">${logoHtml(entry.provider)}<span class="cw-ia-row-copy"><strong>${esc(entry.label)}</strong><small>${esc(`${pct}% watched`)}</small></span>${actions || `<span class="cw-ia-lock">${icon("lock")}</span>`}</div>`;
      }).join("");
      const clearable = rows.filter((entry) => rowAllows(entry, "remove"));
      const watchable = rows.filter((entry) => rowAllows(entry, "mark_watched"));
      const foot = [];
      if (watchable.length > 1) foot.push(`<button type="button" class="cw-ia-btn is-primary" data-ia-act="pg-watched-all">${TH("library.actions.markAllWatched")}</button>`);
      if (clearable.length > 1) {
        const armed = isArmed("all");
        foot.push(`<button type="button" class="cw-ia-btn is-danger${armed ? " is-armed" : ""}" data-ia-act="pg-clear-all">${esc(armed ? T("library.actions.clickConfirm") : T("library.actions.removeAll"))}</button>`);
      }
      return `${head("resume", plural(rows.length, "resume point"), listNames([...new Set(rows.map((entry) => entry.provider_label))]))}${section(T("library.actions.resumePoints"))}<div class="cw-ia-rows">${list2}</div>${foot.length ? `<div class="cw-ia-foot">${foot.join("")}</div>` : ""}`;
    }

    function render() {
      if (!ctx || !el) return;
      el.setAttribute("aria-label", `${ctx.item?.title || T("library.actions.title")} ${FEATURES[ctx.feature]?.noun || ""}`);
      if (list.loading) {
        el.innerHTML = `${head("progress_activity", T("library.actions.checkingAccounts"), ctx.item?.title || "")}`;
      } else if (ctx.feature === "progress") {
        el.innerHTML = progressHtml();
      } else {
        el.innerHTML = ctx.focus ? focusHtml() : coverageHtml();
      }
      place();
    }

    function runProgress(current, kind, rows) {
      close(true);
      const tasks = rows.map((row) => ({ ...progressTask(kind, row, row.record, row.label), play: row.rid }));
      const many = (items) => (items.length === 1 ? items[0].name : plural(items.length, "resume point"));
      void run({
        feature: "progress",
        item: current.item,
        scope: current.scope,
        onChanged: current.onChanged,
        tasks,
        working: T(kind === "mark_watched" ? "library.actions.job.markingWatched" : "library.actions.job.removing", {target: many(tasks)}),
        done: (okTasks) => T(kind === "mark_watched" ? "library.actions.job.markedWatched" : "library.actions.job.removed", {target: many(okTasks)}),
      });
    }

    function onClick(event) {
      const button = event.target?.closest?.("[data-ia-act]");
      if (!button || button.disabled || !ctx) return;
      const action = button.dataset.iaAct;
      const current = ctx;
      if (action.startsWith("pg-")) {
        const kind = action.includes("watched") ? "mark_watched" : "remove";
        if (action.endsWith("-one")) return runProgress(current, kind, [focusRow()].filter(Boolean));
        if (action.endsWith("-row")) return runProgress(current, kind, progressRows().filter((row) => row.rid === button.dataset.iaRid));
        const rows = progressRows().filter((row) => rowAllows(row, kind));
        if (kind === "remove" && !isArmed("all")) return arm("all");
        return runProgress(current, kind, rows);
      }
      if (action === "when") {
        when = button.dataset.iaWhen || "now";
        if (when === "custom" && !customDate) customDate = new Date().toISOString().slice(0, 10);
        render();
        return;
      }
      if (action === "score") {
        if (!scoreScale().values.includes(Number(button.dataset.iaScore))) return;
        score = Number(button.dataset.iaScore);
        if (current.focus && writable(current.focus)) {
          const present = (current.refs.present || []).some(ref => refKey(ref) === refKey(current.focus));
          const unchanged = present && score === projectedScore(ratingOf(current, current.focus), scoreScale());
          close(true);
          if (!unchanged) void run(addJob(current, [current.focus], list, { fields: { rating: score }, noUndo: true }));
          return;
        }
        render();
        el.querySelector(`[data-ia-score="${score}"]`)?.focus({ preventScroll: true });
        return;
      }
      if (action === "history") {
        close(false);
        current.openHistory();
        return;
      }
      if (action === "details") {
        close(false);
        current.openDetails();
        return;
      }
      const addOptions = () => {
        if (current.feature === "history") {
          const watched = when === "copy" ? isoFromEpoch(current.epoch) : when === "release" ? noonIso(current.releaseDate) : when === "custom" ? exactIso(customDate, customTime) || noonIso(customDate) : new Date().toISOString().replace(/\.\d{3}Z$/, "Z");
          return { fields: { watched_at: watched } };
        }
        if (current.feature === "collection") return { fields: { collected_at: new Date().toISOString() } };
        return {};
      };
      const all = [...(current.refs.present || []), ...(current.refs.missing || []), ...others].map(cleanRef);
      if (action === "choose-rating") {
        const ref = all.find(entry => refKey(entry) === button.dataset.iaRef);
        if (!ref || !writable(ref)) return;
        ctx.focus = ref;
        const scale = scoreScale();
        score = selectableScore(score ?? ratingOf(ctx, ref) ?? 8, scale);
        render();
        el.querySelector(`[data-ia-score="${score}"]`)?.focus();
        return;
      }
      if (action === "row") {
        const ref = all.find((entry) => refKey(entry) === button.dataset.iaRef);
        if (!ref || !writable(ref)) return;
        if (button.dataset.iaOn === "1") {
          if (current.feature === "history" && !isArmed(`row:${refKey(ref)}`)) return arm(`row:${refKey(ref)}`);
          close(true);
          void run(removeJob(current, [ref], list));
        } else {
          close(true);
          void run(addJob(current, [ref], list, addOptions()));
        }
        return;
      }
      if (action === "add-one") {
        close(true);
        void run(addJob(current, [current.focus], list, addOptions()));
        return;
      }
      if (action === "add-all") {
        const refs = missingRefs();
        close(true);
        void run(addJob(current, refs, list, addOptions()));
        return;
      }
      if (action === "remove-one") {
        if (current.feature === "history" && !isArmed("one")) return arm("one");
        close(true);
        void run(removeJob(current, [current.focus], list));
        return;
      }
      if (action === "remove-all") {
        if (!isArmed("all")) return arm("all");
        close(true);
        void run(removeJob(current, (current.refs.present || []).map(cleanRef).filter(writable), list));
      }
    }

    async function open(options) {
      if (!canWrite()) return false;
      ensure();
      if (!options.focus && openWhole(options)) {
        close(false);
        return true;
      }
      const sameAnchor = ctx?.anchor === options.anchor && !el.hidden;
      close(false);
      if (sameAnchor) return true;
      ctx = { ...options, refs: { present: (options.refs?.present || []).map((ref) => ({ ...ref, ...cleanRef(ref) })), missing: (options.refs?.missing || []).map(cleanRef) } };
      ctx.focus = options.focus ? cleanRef(options.focus) : null;
      lastFocus = options.anchor;
      when = options.feature === "history" && Number(options.epoch) ? "copy" : "now";
      customDate = "";
      customTime = "";
      armedUntil = 0;
      armedRow = "";
      score = ratingOf(ctx, ctx.focus || {}) || ratingOf({ rating: options.rating }, {}) || 8;
      list = Object.assign([], { loading: true });
      hidden = [];
      others = [];
      options.anchor?.classList?.add("is-ia-open");
      el.hidden = false;
      render();
      const token = ctx;
      const query = targetQuery(options.item);
      if (options.feature === "progress") {
        list = [];
      } else {
        const result = await targets(options.feature, query);
        if (ctx !== token) return true;
        list = [...result.rows, ...result.others];
        hidden = result.hidden;
        others = result.others;
        const seen = new Set([...ctx.refs.present, ...ctx.refs.missing].map(refKey));
        ctx.refs.missing = [...ctx.refs.missing, ...result.rows.filter((row) => !seen.has(refKey(row))).map(cleanRef)];
      }
      if (ctx.feature === "ratings") {
        const scale = scoreScale();
        const saved = ctx.focus ? ratingOf(ctx, ctx.focus) : null;
        score = selectableScore(saved ?? score, scale);
      }
      render();
      (el.querySelector(`[data-ia-score="${score}"]`) || el.querySelector("button,input"))?.focus({ preventScroll: true });
      return true;
    }

    return { open, close };
  })();

  function openWhole(options) {
    const chosen = options.add ? { pickAccounts: true } : { itemAccounts: options.refs?.present || [] };
    if (options.feature === "ratings") return openQuickAdd({ ...options, ...chosen, mode: "rate" });
    if (!["history", "watchlist", "collection"].includes(options.feature)) return false;
    const missing = options.refs?.missing || [];
    const add = !!options.add || missing.length > 0;
    return openQuickAdd({ ...options, ...chosen, mode: "", action: options.feature, ...(options.feature === "history" && !add ? { start: "details" } : {}), direct: add, accounts: options.add ? [] : missing, sameEpoch: add && options.feature === "history" ? options.epoch : 0 });
  }

  function openQuickAdd(options = {}) {
    if (!canWrite() || typeof window.openManualWatchedModal !== "function") return false;
    const item = identity(options.item);
    const rate = options.mode === "rate";
    const remove = options.mode === "remove";
    const accounts = (options.accounts || []).map(cleanRef);
    const itemAccounts = (options.itemAccounts || []).map(cleanRef);
    const sameEpoch = Number(options.sameEpoch) || 0;
    const type = String(item.type || "movie");
    const child = type === "episode" || type === "season";
    const tmdb = String((child ? item.show_ids?.tmdb : item.ids?.tmdb) || options.item?.tmdb || "");
    if (!tmdb) return false;
    const rating = Number(options.rating);
    void window.openManualWatchedModal({
      mode: rate ? "rate" : remove ? "remove" : "manage",
      action: rate ? "rating" : options.action || "history",
      item: { tmdb, type: type === "movie" ? "movie" : "show", title: item.title || options.item?.title || "", year: item.year || options.item?.year || "" },
      ...(child ? { season: Number(options.item.season) } : {}),
      ...(type === "episode" ? { episode: Number(options.item.episode) } : {}),
      ...(rate && options.rating != null && Number.isFinite(rating) ? { rating } : {}),
      ...(remove && options.removeKind ? { removeKind: options.removeKind } : {}),
      ...(remove && Number(options.removeEpoch) > 0 ? { removeEpoch: Number(options.removeEpoch) } : {}),
      ...(options.direct || options.start ? { direct: true } : {}),
      ...(options.start ? { start: options.start } : {}),
      ...(accounts.length ? { accounts } : {}),
      ...(!accounts.length && !remove && itemAccounts.length ? { itemAccounts } : {}),
      ...(options.pickAccounts ? { pickAccounts: true } : {}),
      ...(options.direct && sameEpoch ? { sameEpoch } : {}),
      ...(options.download ? { download: String(options.download) } : {}),
      onSaved: options.onChanged,
    });
    return true;
  }

  function openDownload({ type = "movie", server = "" } = {}) {
    if (!canWrite() || typeof window.openManualWatchedModal !== "function") return false;
    void window.openManualWatchedModal({ action: "download", queryType: type === "show" ? "show" : "movie", ...(server ? { download: String(server) } : {}) });
    return true;
  }

  const downloadTypeReads = new Map();
  window.addEventListener?.("auth-changed", () => {
    const again = downloadTypeReads.size > 0;
    downloadTypeReads.clear();
    if (again) void downloadTypes();
  });

  let knownDownloadTypes = [];

  window.addEventListener?.("auth-changed", () => {
    const entries = document.querySelectorAll('#tab-downloads, [data-cw-profile-menu-action="requests"]');
    if (entries.length) void downloadTypes().then((types) => entries.forEach((entry) => entry.toggleAttribute("hidden", !types.length)));
  });

  const canDownload = (type) => knownDownloadTypes.includes(type === "movie" ? "movie" : "show");

  function downloadTypes() {
    const url = (window.CW?.ProfileViewAs?.scope || String)("/api/requests/servers");
    if (!downloadTypeReads.has(url)) {
      downloadTypeReads.set(url, fetch(url, { cache: "no-store", credentials: "same-origin" })
        .then((res) => (res.ok ? res.json() : {}))
        .then((data) => (knownDownloadTypes = Array.isArray(data?.media_types) ? data.media_types : []))
        .catch(() => { downloadTypeReads.delete(url); return []; }));
    }
    return downloadTypeReads.get(url);
  }

  function timeLeft(value) {
    const match = /^(?:(\d+)\.)?(\d+):(\d+):(\d+)/.exec(String(value || ""));
    if (!match) return 0;
    const [days, hours, minutes, seconds] = match.slice(1).map((part) => Number(part) || 0);
    return days * 1440 + hours * 60 + minutes + (seconds ? 1 : 0);
  }

  const DOWNLOAD_ERRORS = {
    setup: ["root_folder_required", "root_folder_missing", "quality_profile_required", "quality_profile_missing", "tag_missing", "language_profile_missing"],
    unknownTitle: ["no_tmdb_id", "no_tvdb_id", "title_not_found", "not_on_server", "episode_missing"],
    season: ["season_missing", "season_required"],
    unconfirmed: ["unconfirmed"],
    notAllowed: ["not_assigned", "not_configured", "wrong_media_type", "admin_required"],
    gone: ["download_gone", "release_gone", "title_changed", "no_files"],
    stillMonitored: ["still_monitored"],
    notSearched: ["not_searched"],
    refused: ["rejected"],
  };

  function downloadState(row, movie) {
    const state = String(row?.state || "");
    const say = (key, vars) => T(`library.downloads.${key}`, vars);
    if (state === "unavailable") return { state, text: say(DOWNLOAD_ERRORS.unknownTitle.includes(row.error) ? "unknown" : "unavailable"), can: false, on: false };
    if (state === "not_requested") return { state, text: say(row.setup_needed ? "setupNeeded" : "notAdded"), can: !row.setup_needed, on: false };
    const seasons = (row?.seasons || []).filter((season) => season.number > 0 && season.episodes > 0);
    const full = seasons.filter((season) => season.available >= season.episodes).length;
    const can = movie ? state === "not_monitored" || (state === "requested" && row.released !== false) : full < seasons.length || !seasons.length;
    if (state === "downloading") {
      const downloads = row.downloads || [];
      const percent = Math.round(downloads.reduce((sum, entry) => sum + (Number(entry.percent) || 0), 0) / Math.max(1, downloads.length));
      if (downloads.some((entry) => entry.stuck)) return { state, text: say("stuck"), can, on: false, stuck: true, problem: downloads.map((entry) => entry.problem).find(Boolean) || "" };
      const minutes = Math.max(0, ...downloads.map((entry) => timeLeft(entry.time_left)));
      const time = minutes >= 60 ? T("profile.media.hoursMinutes", { h: Math.floor(minutes / 60), m: minutes % 60 }) : T("profile.media.minutes", { m: minutes });
      return { state, text: minutes ? say("percentLeft", { percent, time }) : say("percent", { percent }), can, on: true };
    }
    if (state === "available" || state === "partly_available") {
      const some = seasons.filter((season) => season.available > 0).length;
      const part = state === "available" ? some : full;
      if (!movie && part < seasons.length) {
        if (part) return { state, text: say("seasons", { done: part, count: seasons.length }), can, on: true, ...(row.dropped ? { note: say("dropped") } : {}) };
        const sum = (key) => seasons.reduce((total, season) => total + Number(season[key] || 0), 0);
        return { state, text: say("episodes", { done: sum("available"), count: sum("episodes") }), can, on: true };
      }
      return { state, text: say("available"), can, on: true };
    }
    if (state === "requested") return { state, text: say(movie && row.released === false ? "waiting" : "missing"), can, on: false };
    return { state, text: say("notMonitored"), can, on: false, ...(row.dropped ? { note: say("dropped") } : {}) };
  }

  const DOWNLOAD_LABELS = {
    available: ["download_done", "profile.calendar.download.have"],
    partly_available: ["incomplete_circle", "library.downloads.partly"],
    requested: ["cloud_download", "library.downloads.missing"],
    waiting: ["schedule", "library.downloads.waiting"],
    not_monitored: ["search_off", "library.downloads.notMonitored"],
  };

  function downloadLabel(item) {
    const [name, label] = DOWNLOAD_LABELS[item?.download] || [];
    if (!name) return "";
    const text = esc(T(label));
    return `<span class="cw-dl-label" data-download="${esc(item.download)}" title="${item.type === "movie" ? "Radarr" : "Sonarr"}: ${text}"><span class="material-symbols-rounded" aria-hidden="true">${name}</span><span>${text}</span></span>`;
  }

  async function downloadHeld({ type = "", tmdb = "" } = {}) {
    if (!tmdb || !canDownload(type)) return null;
    const url = `/api/requests/title?media_type=${type === "movie" ? "movie" : "show"}&tmdb=${encodeURIComponent(tmdb)}&saved=1`;
    const data = await fetch((window.CW?.ProfileViewAs?.scope || String)(url), { cache: "no-store", credentials: "same-origin" }).then((res) => (res.ok ? res.json() : null)).catch(() => null);
    const state = data?.saved;
    if (state !== "partly_available" && !(state === "available" && data.everywhere)) return null;
    const [icon, label] = DOWNLOAD_LABELS[state];
    return { state, icon, label: T(label) };
  }

  const notOnText = (kinds) => T(kinds.length > 1 ? "library.downloads.notOnBoth" : "library.downloads.notOn", { name: kinds[0] === "movie" ? "Radarr" : "Sonarr" });

  async function askDelete({ op, title, count = 1, n = String(count), name, size = "", more = "", files = false }) {
    const say = (key, vars) => T(`library.downloads.delete.${key}`, { count, n, title, name, size, ...vars });
    const many = title == null;
    const remove = op === "remove";
    const label = remove ? say("from") : say(many || files ? "files" : "file");
    const about = remove ? say(many ? "askRemoveMany" : "askRemove") : say(many ? "askMany" : files ? "askFiles" : "askFile");
    const message = [size ? about : about.replace(/\s*(\(\)|（）)/, ""), more, say("final")].filter(Boolean).join("\n\n");
    const checks = remove ? [...(size ? [{ name: "files", label: say("alsoFiles") }] : []), { name: "block", label: say("noLists"), checked: true }] : [];
    const found = window.CW?.MobileUI?.confirm ? await window.CW.MobileUI.confirm({ title: label, message, confirmLabel: remove ? T("common.mobile.remove") : label, checks }) : window.confirm(message);
    return found ? { files: false, block: false, ...(remove ? found : {}) } : null;
  }

  const downloadError = (code, name) => T(`library.downloads.errors.${Object.keys(DOWNLOAD_ERRORS).find((key) => DOWNLOAD_ERRORS[key].includes(code)) || "unreachable"}`, { name });

  const say = (text, ok = true) => (window.cxToast ? window.cxToast(text, ok) : toast.show(Symbol("say"), { tone: ok ? "ok" : "bad", text }));

  async function followSearch(results, { title = "", type = "", tmdb = "" } = {}) {
    if (!(results || []).some((row) => row.ok && row.search?.items?.length)) return null;
    const { createFinder, searchParts } = await import(`/assets/js/downloads/finder.js?v=${encodeURIComponent(window.APP_VERSION || "")}`).catch(() => ({}));
    if (!createFinder) return null;
    const parts = searchParts(results);
    const read = async ({ server, commands, items, since, whole }) => {
      const query = new URLSearchParams({ server, commands: commands.join(), items: items.join(), since, whole: String(!!whole) });
      return fetch(`/api/requests/mine/search?${query}`, { credentials: "same-origin", cache: "no-store" }).then((res) => res.json()).catch(() => ({ ok: false }));
    };
    const settled = async () => window.dispatchEvent(new CustomEvent("cw:downloads-changed", { detail: { type, tmdb: String(tmdb) } }));
    const result = await createFinder({ read, settled, coming: () => [], change: () => {} }).follow(parts, [{ key: "search", title, items: parts.flatMap((part) => part.items.map((item) => `${part.server}|${item}`)) }]);
    if (result) say(T(`library.downloads.page.${result.found ? "foundOne" : result.broken ? "brokenOne" : "foundNone"}`, { title }), !result.broken || !!result.found);
    return result;
  }

  const sayUndo = (text, undo) => toast.show(Symbol("undo"), { tone: "ok", text, actions: { undo } });

  (window.CW ||= {}).ItemActions = { sayUndo, canWrite, openMenu: menu.open, closeMenu: menu.close, openHistory: openQuickAdd, openDownload, targets, targetQuery, removeItems, removeEverything, playItem, clearsAllPlays, downloadTypes, canDownload, downloadState, downloadLabel, downloadHeld, notOnText, downloadError, followSearch, say, askDelete };
})();
