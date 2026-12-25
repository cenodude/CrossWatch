/* assets/js/syncbar.js */
/* refactored */
/* SyncBar UI component for showing sync progress in the header. */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(() => {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const Anch = Object.freeze({ start0: 0, preStart: 35, preEnd: 57, postEnd: 67, applyEnd: 97, done: 100 });
  const clamp = (n, lo = 0, hi = 100) => Math.max(lo, Math.min(hi, Math.round(n)));
  const POST_DONE_GRACE_MS = 20000;
  const AGE_REFRESH_MS = 30000;
  const REPLAY_BURST_MS = 500;
  const ETA_MIN_SECONDS = 10;
  const FEAT_ICONS = { watchlist: "movie", ratings: "star", history: "play_arrow", progress: "timelapse", playlists: "queue_music", collection: "inventory_2" };
  const ESCAPES = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };
  const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (char) => ESCAPES[char]);
  const instanceLabel = (provider, instance) => {
    const id = String(instance || "default").trim() || "default";
    if (id.toLowerCase() === "default") return "";
    return String(window.CW?.ProviderMeta?.instanceLabel?.(provider, id) || "").trim() || id;
  };
  const endpointHTML = (provider, instance) => {
    const brand = window.CW?.ProviderMeta?.brandInfo?.(provider) || {};
    const name = brand.label || provider;
    const inst = instanceLabel(provider, instance);
    const mark = brand.icon ? `<img src="${esc(brand.icon)}" width="16" height="16" alt="">` : `<b>${esc(name)}</b>`;
    const tone = brand.tone?.solid ? ` style="--sync-brand:${esc(brand.tone.solid)}"` : "";
    return `<span class="sb-pair-end"${tone}>${mark}${inst ? `<span>${esc(inst)}</span>` : ""}</span>`;
  };
  const pairHTML = (pair, number) => {
    if (!pair) return "";
    const ends = [pair.src && endpointHTML(pair.src, pair.srcInstance), pair.dst && endpointHTML(pair.dst, pair.dstInstance)].filter(Boolean);
    const route = ends.length ? `<span class="sb-pair-route">${ends.join(`<span class="cw-route-arrow${pair.two ? " is-two" : ""}" aria-hidden="true"></span>`)}</span>` : "";
    const label = pair.feat ? window.CW?.FeatureMeta?.label?.(pair.feat) || pair.feat : "";
    const feat = pair.feat ? `<span class="sb-pair-feat" data-feat="${esc(pair.feat)}"><span class="material-symbols-rounded" aria-hidden="true">${FEAT_ICONS[pair.feat] || "sync"}</span>${esc(label)}</span>` : "";
    return `${number ? `<span class="sb-pair-num" aria-hidden="true">${number}</span>` : ""}${route}${feat}`;
  };
  const paintPair = (node, pair, text) => {
    const number = text && pair?.pairId ? window.CW?.pairNumber?.(pair.pairId) || 0 : 0;
    const signature = `${number}|${text}`;
    if (node.dataset.pair === signature) return;
    node.dataset.pair = signature;
    node.innerHTML = text ? pairHTML(pair, number) : "";
    if (text) node.setAttribute("aria-label", number ? T("dashboard.syncbar.pairLabel", { n: number, pair: text }) : text);
    else node.removeAttribute("aria-label");
    node.classList.remove("is-swap");
    if (!text) return;
    void node.offsetWidth;
    node.classList.add("is-swap");
  };
  const WRITE_VERBS = { add: "dashboard.syncbar.write.add", update: "dashboard.syncbar.write.update", remove: "dashboard.syncbar.write.remove" };
  const writeOp = (d) => (String(d.event || "").match(/^apply:(add|update|remove):/) || [])[1] || "";
  const writeState = (d, prev) => {
    const now = Date.now();
    const done = +d.done || 0;
    const burst = !!prev && now - prev.seen < REPLAY_BURST_MS;
    return {
      op: writeOp(d) || prev?.op || "",
      dst: d.dst || prev?.dst || "",
      feature: d.feature || prev?.feature || "",
      total: +(d.total ?? d.count ?? prev?.total) || 0,
      done,
      seen: now,
      at: !prev || burst ? now : prev.at,
      base: !prev || burst ? done : prev.base
    };
  };
  const timeLeft = (w) => {
    const seconds = (Date.now() - w.at) / 1000;
    if (!w.total || w.done >= w.total || w.done <= w.base || seconds < ETA_MIN_SECONDS) return "";
    const remaining = (w.total - w.done) * seconds / (w.done - w.base);
    return remaining < 60 ? T("dashboard.syncbar.underMinute") : T("dashboard.syncbar.minutesLeft", { count: Math.round(remaining / 60) });
  };
  const readLabel = (d) => [
    window.CW?.ProviderMeta?.label?.(d.provider || d.dst) || d.provider || d.dst || "",
    +d.total > 0 ? T("dashboard.syncbar.progressOf", { done: +d.done || 0, total: +d.total }) : ""
  ].filter(Boolean).join(" · ");
  const writeLabel = (w) => [
    T(WRITE_VERBS[w.op] || "dashboard.syncbar.write.generic"),
    w.total ? T("dashboard.syncbar.progressOf", { done: w.done, total: w.total }) : "",
    timeLeft(w)
  ].filter(Boolean).join(" · ");
  const asEpochSec = (v) => {
    if (v == null || v === "") return 0;
    const n = typeof v === "number" ? v : Date.parse(v);
    if (!Number.isFinite(n) || n <= 0) return 0;
    return Math.floor(n > 1e12 ? n / 1000 : n);
  };

  const PhaseAgg = {
    snap: { done: 0, total: 0, started: false, finished: false },
    apply: { done: 0, total: 0, progress: 0, started: false, finished: false }
  };

  const SnapAgg = {
    buckets: Object.create(null),
    reset() { this.buckets = Object.create(null); },
    update(d) {
      const k = `${(d.dst || "ALL").toUpperCase()}:${(d.feature || "all").toLowerCase()}`;
      this.buckets[k] = { done: +(d.done || 0), total: +(d.total || 0), final: !!d.final };
      let tot = 0;
      let don = 0;
      let allFinal = true;
      for (const v of Object.values(this.buckets)) {
        const dn = Math.min(+v.done || 0, +v.total || 0);
        don += dn;
        tot += (+v.total || 0);
        allFinal = allFinal && (!!v.final || dn >= (+v.total || 0));
      }
      PhaseAgg.snap.total = tot;
      PhaseAgg.snap.done = don;
      PhaseAgg.snap.started = tot > 0;
      PhaseAgg.snap.finished = allFinal && tot > 0 && don >= tot;
    }
  };

  const phaseIdx = (tl) => tl?.done ? 3 : tl?.post ? 2 : tl?.pre ? 1 : tl?.start ? 0 : -1;
  const asPctFromTimeline = (tl, allowDone = false) => ((allowDone && tl?.done) ? Anch.done : tl?.post ? Anch.postEnd : tl?.pre ? Anch.preStart : tl?.start ? Anch.start0 : 0);
  const pctFromPhase = () => {
    const sTot = PhaseAgg.snap.total | 0;
    const sDone = PhaseAgg.snap.done | 0;
    const aTot = PhaseAgg.apply.total | 0;
    const snapPct = sTot > 0 ? (Anch.preStart + (Anch.preEnd - Anch.preStart) * Math.max(0, Math.min(1, sDone / sTot))) : null;
    const appPct = aTot > 0
      ? (Anch.postEnd + (Anch.applyEnd - Anch.postEnd) * Math.max(0, Math.min(1, PhaseAgg.apply.progress)))
      : null;
    return appPct != null ? clamp(appPct) : snapPct != null ? clamp(snapPct) : null;
  };

  class SyncBar {
    constructor({ el, heading, onStart, onStop } = {}) {
      this.el = el || document.getElementById("ux-progress");
      this.heading = heading || document.getElementById("sync-heading") || document.createElement("div");
      this._dom = null;
      this.timeline = { start: false, pre: false, post: false, done: false };
      this._pctMemo = 0;
      this._phaseMemo = -1;
      this._holdAtTen = false;
      this._optimistic = false;
      this._lastPhaseAt = Date.now();
      this._lastEventTs = Date.now();
      this._onStart = onStart;
      this._onStop = onStop;
      this._runKey = null;
      this._pairText = "";
      this._pairMeta = null;
      this._writing = null;
      this._reading = "";
      this._streamArmed = false;
      this._pendingDone = false;
      this._pendingDoneTimer = null;
      this._doneAt = 0;
      this._successExit0Seen = false;
      this._exitCode = null;
      this._hadError = false;
      this._last = undefined;
      this._nextRun = "";
      this._pairCount = null;
      this._ageTimer = null;
      this.render();
    }

    _runKeyOf(s) { return s?.run_id || s?.run_uuid || s?.raw_started_ts || (s?.started_at ? Date.parse(s.started_at) : null) || null; }
    lastEvent() { return this._lastEventTs; }
    isRunning() { return !!(this._running || (this.timeline.start && !this.timeline.done)); }
    isWaiting() { return !!this._waiting; }
    isRunBusy() { return !!this._runBusy || this.isRunning(); }
    lastRun() { return this._last; }
    state() { return { timeline: { ...this.timeline }, running: this.isRunning() }; }
    _stamp() { this._lastEventTs = Date.now(); }
    _afterUpdate(scheduleDone = false) {
      this._stamp();
      if (scheduleDone && this._pendingDone) this._scheduleDone();
      this.render();
    }
    _finishState({ done = true, error = false, exitCode = null } = {}) {
      clearTimeout(this._pendingDoneTimer);
      this._pendingDone = false;
      this._doneAt = 0;
      this._writing = null;
      this._reading = "";
      this.timeline = { start: true, pre: true, post: true, done };
      this._running = false;
      this._streamArmed = false;
      this._hadError = error;
      this._exitCode = exitCode;
      this._successExit0Seen = !error && exitCode === 0;
      try { this._onStop?.(); } catch {}
      this._afterUpdate();
    }
    _touchApply(d, fn) {
      if (!this._streamArmed && !this._pendingDone) return;
      this._reopenForLateWork();
      this._maybePair(d);
      fn(d || {});
      this.timeline.post = true;
      this._afterUpdate(true);
    }

    reset() {
      clearTimeout(this._pendingDoneTimer);
      Object.assign(this, {
        _pendingDone: false,
        _waiting: false,
        _runBusy: false,
        _doneAt: 0,
        _pctMemo: 0,
        _phaseMemo: -1,
        _holdAtTen: false,
        _pairText: "",
        _pairMeta: null,
        _writing: null,
        _reading: "",
        _streamArmed: false,
        _successExit0Seen: false,
        _exitCode: null,
        _hadError: false
      });
      PhaseAgg.snap = { done: 0, total: 0, started: false, finished: false };
      PhaseAgg.apply = { done: 0, total: 0, progress: 0, started: false, finished: false };
      SnapAgg.reset();
      this.timeline = { start: false, pre: false, post: false, done: false };
      this.render();
    }

    markInit() {
      if (this.timeline.start && !this.timeline.done) {
        this._running = true;
        this._streamArmed = true;
        this._lastEventTs = Date.now();
        return;
      }
      this.reset();
      this._last = undefined;
      this._optimistic = true;
      this._holdAtTen = true;
      this._streamArmed = true;
      this.timeline = { start: true, pre: false, post: false, done: false };
      this._afterUpdate();
      this._onStart?.();
    }

    forgetRun() {
      this._last = undefined;
      this._pairCount = null;
      this.reset();
    }

    setNextRun(text) {
      if (this._nextRun === (text || "")) return;
      this._nextRun = text || "";
      this.render();
    }

    setPairCount(count) {
      if (this._pairCount === count) return;
      this._pairCount = count;
      this.render();
    }

    _rememberRun(sum) {
      const exitCode = sum.exit_code != null ? Number(sum.exit_code) : null;
      const finishedAt = asEpochSec(sum.finished_at);
      if (exitCode == null && !finishedAt) {
        if (!this.isRunning()) this._last = null;
        return;
      }
      const number = (value) => Math.max(0, Number(value) || 0);
      const lanes = Object.values(sum.features || {});
      const total = (field) => (lanes.length ? lanes.reduce((all, lane) => all + number(lane?.[field]), 0) : number(sum[`${field}_last`]));
      const known = sum.details_available !== false && (lanes.length > 0 || sum.added_last != null);
      const guards = Array.isArray(sum.guards) ? sum.guards.filter((g) => g && typeof g === "object") : [];
      const last = {
        exitCode,
        finishedAt,
        guards,
        cancelled: !!sum.cancelled,
        runId: String(sum.run_id || ""),
        errors: number(sum.errors),
        unresolved: number(sum.unresolved),
        changes: known ? total("added") + total("removed") + total("updated") : null
      };
      last.attention = !last.cancelled && (!!exitCode || last.errors > 0 || last.unresolved > 0 || guards.length > 0);
      this._last = last;
    }

    _activityText() {
      return this._waiting ? T("dashboard.syncbar.queued")
        : this._pendingDone ? T("dashboard.syncbar.wrappingUp")
        : this._writing ? writeLabel(this._writing)
        : this._reading ? T("dashboard.syncbar.reading", { target: this._reading })
        : this.timeline.post ? T("dashboard.syncbar.applying")
        : this.timeline.pre ? T("dashboard.syncbar.scanning")
        : T("dashboard.syncbar.preparing");
    }

    _settledText() {
      const last = this._last;
      const parts = [];
      if (last?.cancelled) parts.push(T("dashboard.sync.cancelledPartial"));
      else if (last?.exitCode) parts.push(T("dashboard.syncbar.failedCode", { code: String(last.exitCode) }));
      else if (this._hadError) parts.push(T("dashboard.syncbar.failed"));
      if (last) {
        const age = last.finishedAt ? window.relTimeFromEpoch?.(last.finishedAt) || "" : "";
        if (age) parts.push(T("dashboard.syncbar.lastSync", { time: age }));
        if (last.changes != null) parts.push(last.changes ? T("dashboard.syncbar.changes", { count: last.changes }) : T("dashboard.syncbar.noChanges"));
        if (last.errors) parts.push(T("dashboard.syncbar.errors", { count: last.errors }));
      } else if (last === null && this._pairCount != null) {
        parts.push(this._pairCount ? T("dashboard.syncbar.pairs", { count: this._pairCount }) : T("dashboard.sync.noEnabledPairs"));
      }
      if (this._nextRun && last !== undefined) parts.push(T("dashboard.banner.nextRun", { time: this._nextRun }));
      return parts.join(" · ");
    }

    setPair(d) {
      this._pairMeta = this._pairData((d && (d.pair || d)) || {});
      this._pairText = this._pairMeta.text;
      this._reading = "";
      this.render();
    }

    _pairData(d) {
      if (!d) return { src: "", dst: "", feat: "", text: "", srcInstance: "", dstInstance: "", two: false, pairId: "" };
      const src = (d.src || d.a || d.provider_src || d.source || d.src_name || "").toString().trim().toUpperCase();
      const dst = (d.dst || d.b || d.provider_dst || d.target || d.dst_name || "").toString().trim().toUpperCase();
      const feat = (d.feature || d.lane || d.kind || "").toString().trim().toLowerCase();
      const parts = [];
      const endpoint = (provider, instance) => provider + (instance && instance !== "default" ? ` · ${window.CW?.ProviderMeta?.instanceLabel?.(provider, instance) || instance}` : "");
      if (src || dst) parts.push([endpoint(src, d.src_instance), endpoint(dst, d.dst_instance)].filter(Boolean).join(d.mode === "two-way" || d.a ? " <-> " : " -> "));
      if (feat) parts.push(feat);
      return { src, dst, feat, text: parts.join(" - "), srcInstance: d.src_instance || "", dstInstance: d.dst_instance || "", two: d.mode === "two-way" || !!d.a, pairId: String(d.pair_id || "") };
    }

    _pairString(d) {
      return this._pairData(d).text;
    }

    _maybePair(d) {
      if (!this._streamArmed) return;
      const pair = this._pairData(d);
      if (pair.text && (pair.src || !this._pairMeta?.src)) {
        if (!pair.pairId && this._pairMeta?.pairId && pair.src === this._pairMeta.src && pair.dst === this._pairMeta.dst) pair.pairId = this._pairMeta.pairId;
        this._pairMeta = pair;
        this._pairText = pair.text;
      }
    }

    success() {
      this._finishState({ exitCode: 0 });
    }

    fail(code = 1) {
      this._finishState({ error: true, exitCode: code });
    }

    _reopenForLateWork() {
      if (this.timeline.done && !this._pendingDone && !this._successExit0Seen) {
        this.timeline.done = false;
        this._pendingDone = true;
        this._doneAt = this._doneAt || Date.now();
        this._streamArmed = true;
      }
    }

    _scheduleDone(delay = 900) {
      this._pendingDone = true;
      clearTimeout(this._pendingDoneTimer);
      this._pendingDoneTimer = setTimeout(() => {
        const now = Date.now();
        const elapsed = now - (this._doneAt || now);
        const quietFor = now - (this._lastEventTs || 0);
        if (elapsed < POST_DONE_GRACE_MS || quietFor < delay) return this._scheduleDone(delay);
        this._finishState();
      }, delay);
    }

    snap(d) {
      if (!this._streamArmed && !this._pendingDone) return;
      this._reopenForLateWork();
      this._holdAtTen = false;
      this._maybePair(d);
      SnapAgg.update(d || {});
      this._reading = readLabel(d || {});
      this.timeline.pre = true;
      this._afterUpdate(true);
    }

    snapStart(d) {
      if (!this._streamArmed && !this._pendingDone) return;
      this._reopenForLateWork();
      this._holdAtTen = false;
      this._reading = readLabel(d || {});
      this.timeline.pre = true;
      this._afterUpdate(true);
    }

    applyStart(d) {
      this._touchApply(d, (x) => {
        this._reading = "";
        this._writing = writeState(x);
      });
    }

    applyProg(d) {
      this._touchApply(d, (x) => {
        this._writing = writeState(x, this._writing);
      });
    }

    applyDone(d) {
      this._touchApply(d, () => {
        this._writing = null;
      });
    }

    done() {
      this._running = false;
      this._writing = null;
      this._reading = "";
      this.timeline = { start: true, pre: true, post: true, done: false };
      this._doneAt = Date.now();
      this._stamp();
      this._scheduleDone();
      this.render();
    }

    error() {
      this._finishState({ error: true, exitCode: 1 });
    }

    fromSummary(sum) {
      const prevRunning = this.isRunning();
      const prevTL = { ...this.timeline };
      if (!sum) return { running: prevRunning, justStarted: false, justFinished: false };

      const key = this._runKeyOf(sum);
      const running = sum?.running === true || sum?.state === "running";
      if (!running) this._rememberRun(sum);
      if (!running && !this.timeline.start && !this.timeline.pre && !this.timeline.post && !this.timeline.done
        && (sum?.exit_code != null || sum?.finished || sum?.end || sum?.state === "idle")) {
        this.reset();
        return { running: false, justStarted: false, justFinished: false };
      }

      const mappedRaw = {
        start: !!(sum?.timeline?.start || sum?.timeline?.started || sum?.timeline?.[0] || sum?.started),
        pre: !!(sum?.timeline?.pre || sum?.timeline?.discovery || sum?.timeline?.discovering || sum?.timeline?.[1]),
        post: !!(sum?.timeline?.post || sum?.timeline?.syncing || sum?.timeline?.apply || sum?.timeline?.[2]),
        done: !!(sum?.timeline?.done || sum?.timeline?.finished || sum?.timeline?.complete || sum?.timeline?.[3])
      };
      let mapped = { ...mappedRaw };
      if (sum?.phase) {
        const p = String(sum.phase).toLowerCase();
        if (p === "snapshot") mapped.pre = true;
        if (p === "apply" || p === "sync" || p === "syncing") mapped.post = true;
      }
      const exitCode = sum?.exit_code != null ? Number(sum.exit_code) : null;
      this._runBusy = !!sum.run_busy;
      this._waiting = !!sum.waiting;

      if (exitCode != null) {
        if (exitCode === 0) this.success();
        else this.fail(exitCode);
        return { running: false, justStarted: false, justFinished: true };
      }

      if (key && key !== this._runKey) {
        this._runKey = key;
        this.markInit();
      }
      this._runBusy = !!sum.run_busy;
      this._waiting = !!sum.waiting;
      if (this._waiting && !mapped.pre && !mapped.post) {
        this._holdAtTen = false;
        this._pctMemo = 0;
      }
      this._streamArmed = !!(running || (mapped.start && !mapped.done) || this._pendingDone);
      if (running && Object.hasOwn(sum, "current_pair")) {
        this._pairMeta = this._pairData(sum.current_pair);
        this._pairText = this._pairMeta.text;
      }

      const ph = sum?._phase || {};
      if (ph.snapshot && PhaseAgg.snap.total === 0) {
        PhaseAgg.snap.total = +ph.snapshot.total || 0;
        PhaseAgg.snap.done = +ph.snapshot.done || 0;
        PhaseAgg.snap.started = PhaseAgg.snap.total > 0;
        PhaseAgg.snap.finished = !!ph.snapshot.final || (PhaseAgg.snap.total > 0 && PhaseAgg.snap.done >= PhaseAgg.snap.total);
      }
      if (ph.apply && !(this._waiting && !mapped.pre && !mapped.post)) {
        PhaseAgg.apply.total = +ph.apply.total || 0;
        PhaseAgg.apply.done = +ph.apply.done || 0;
        PhaseAgg.apply.progress = Math.max(PhaseAgg.apply.progress, +ph.apply.progress || 0);
        PhaseAgg.apply.started = PhaseAgg.apply.total > 0;
        PhaseAgg.apply.finished = !!ph.apply.final || (PhaseAgg.apply.total > 0 && PhaseAgg.apply.done >= PhaseAgg.apply.total);
      }

      this._running = running;
      const clampTL = (next) => (phaseIdx(next) < phaseIdx(this.timeline)) ? this.timeline : next;
      mapped = clampTL(mapped);
      if (mapped.start !== prevTL.start || mapped.pre !== prevTL.pre || mapped.post !== prevTL.post || mapped.done !== prevTL.done) {
        this._lastPhaseAt = Date.now();
      }
      this.timeline = mapped;

      const logicalDone = (PhaseAgg.snap.finished && (PhaseAgg.apply.finished || PhaseAgg.apply.total === 0));
      const nowInProgress = running || (this.timeline.start && !this.timeline.done);
      const wasInProgress = prevRunning || (prevTL.start && !prevTL.done) || this._optimistic;
      const justFinished = wasInProgress && !nowInProgress && (this.timeline.done || logicalDone);

      if (!nowInProgress && !this._pendingDone && (sum.exit_code != null || this.timeline.done)) this._streamArmed = false;

      this._lastEventTs = Date.now();
      this.render();
      return { running: nowInProgress, justStarted: (!prevRunning && nowInProgress), justFinished };
    }

    updateTimeline(tl) {
      const clampTL = (next) => (phaseIdx(next) < phaseIdx(this.timeline)) ? this.timeline : next;
      this.timeline = clampTL({ start: !!tl.start, pre: !!tl.pre, post: !!tl.post, done: !!tl.done });
      this.render();
    }

    updatePct(p) {
      if (typeof p === "number") {
        this._pctMemo = Math.max(this._pctMemo, clamp(p));
        this.render();
      }
    }

    _trackAge(active) {
      if (active && !this._ageTimer) this._ageTimer = setInterval(() => this.render(), AGE_REFRESH_MS);
      else if (!active && this._ageTimer) {
        clearInterval(this._ageTimer);
        this._ageTimer = null;
      }
    }

    _ensureDom() {
      const host = this.el;
      if (!host) return null;
      let dom = this._dom;
      if (dom && host.contains(dom.rail) && host.contains(dom.steps)) return dom;

      host.innerHTML = "";
      const heading = this.heading;
      heading.innerHTML = "";
      const title = document.createElement("h2");
      title.className = "sb-title";
      title.setAttribute("aria-live", "polite");
      const line = document.createElement("div");
      line.className = "sb-line";
      const detail = document.createElement("p");
      detail.className = "sb-detail";
      const note = document.createElement("div");
      note.className = "sb-note hide";
      const guardNote = document.createElement("button");
      guardNote.type = "button";
      guardNote.className = "sb-note sb-guard-note hide";
      guardNote.onclick = () => {
        window.openEvents?.({ runId: this._last?.runId || "", domain: "sync", mode: "raw", eventType: "guard_triggered", visibility: "all" });
      };
      line.append(detail, guardNote, note);
      heading.append(title, line);

      const rail = document.createElement("div");
      rail.className = "sb-rail";
      const fill = document.createElement("div");
      fill.className = "sb-fill";
      const fly = document.createElement("div");
      fly.className = "sb-fly hide";
      fly.setAttribute("role", "img");
      const steps = document.createElement("div");
      steps.className = "sb-steps";
      [[T("dashboard.progress.phase.start"), "start"], [T("dashboard.progress.phase.discovering"), "discovering"], [T("dashboard.progress.phase.syncing"), "syncing"], [T("dashboard.progress.phase.done"), "done"]].forEach(([txt, key]) => {
        const s = document.createElement("span");
        s.textContent = txt;
        s.dataset.step = key;
        steps.appendChild(s);
      });
      rail.append(fill, fly);
      const mobile = document.createElement("div");
      mobile.className = "sb-mobile";
      mobile.innerHTML = '<div class="sb-mobile-hero"><div class="sb-mobile-ring" aria-hidden="true"><div class="sb-mobile-ring-core"><span class="sb-mobile-symbol material-symbols-rounded">sync</span><strong class="sb-mobile-percent"></strong></div></div><div class="sb-mobile-copy"><span class="sb-mobile-eyebrow">' + TH("dashboard.syncbar.eyebrow") + '</span><strong class="sb-mobile-title"></strong><p class="sb-mobile-detail"></p></div></div><div class="sb-mobile-timeline"><span data-step="start">' + TH("dashboard.progress.phase.start") + '</span><span data-step="discovering">' + TH("dashboard.syncbar.stepDiscover") + '</span><span data-step="syncing">' + TH("dashboard.syncbar.stepSync") + '</span><span data-step="done">' + TH("dashboard.progress.phase.done") + '</span></div>';
      host.append(mobile, rail, steps);
      dom = { title, detail, note, guardNote, rail, fill, fly, steps, mobile };
      this._dom = dom;
      return dom;
    }

    render() {
      const host = this.el;
      if (!host) return;
      const dom = this._ensureDom();
      if (!dom) return;
      const { title, detail, note: noteEl, guardNote, rail, fill, fly, steps } = dom;
      paintPair(fly, this._pairMeta, this._pairText || "");

      const allowDone = !!this._successExit0Seen;
      const logicalDone = (PhaseAgg.snap.finished && (PhaseAgg.apply.finished || PhaseAgg.apply.total === 0));
      const hardDone = allowDone && (!this._pendingDone) && (this.timeline.done || logicalDone);

      const byPhases = pctFromPhase();
      let base = byPhases;

      if (hardDone) {
        base = Anch.done;
      } else {
        if (base == null || (this.timeline.post && !PhaseAgg.apply.started)) base = asPctFromTimeline(this.timeline, allowDone);
        if (this._holdAtTen && !PhaseAgg.snap.started) base = Math.max(base, 10);
        base = Math.min(base, Anch.applyEnd);
      }

      const idx = phaseIdx(this.timeline);
      if (idx < this._phaseMemo) base = this._pctMemo;
      if (idx > this._phaseMemo) this._phaseMemo = idx;

      this._pctMemo = Math.max(this._pctMemo, clamp(base));
      fill.style.width = this._pctMemo + "%";

      const isRunning = this.isRunning();
      const shouldFlow = isRunning && !hardDone;
      const currentStep = hardDone ? "done" : this.timeline.post ? "syncing" : this.timeline.pre ? "discovering" : this.timeline.start ? "start" : "";
      const active = isRunning && !hardDone && !this._hadError;
      const last = this._last;
      const health = active ? "running" : this._hadError || last?.attention ? "error" : last && !last.cancelled ? "done" : "idle";
      const statusKey = this._waiting ? "waiting" : this._pendingDone ? "finalizing" : this.timeline.post ? "syncing" : this.timeline.pre ? "discovering" : "starting";
      const titleText = active ? T(`dashboard.syncbar.status.${statusKey}`)
        : health === "error" ? T("dashboard.sync.attention")
        : health === "done" ? T("dashboard.syncbar.upToDate")
        : last === undefined ? T("dashboard.syncbar.checking")
        : T("dashboard.syncbar.ready");
      const detailText = active ? this._activityText() : this._settledText();
      this._trackAge(!active && !!last?.finishedAt);

      if (title.textContent !== titleText) title.textContent = titleText;
      detail.textContent = detailText;
      host.classList.toggle("is-idle", !active);
      const mobile = dom.mobile;
      mobile.dataset.state = health;
      mobile.style.setProperty("--sb-mobile-progress", `${health === "done" || health === "error" ? 100 : this._pctMemo}%`);
      mobile.querySelector(".sb-mobile-title").textContent = titleText;
      mobile.querySelector(".sb-mobile-detail").textContent = active && statusKey === "starting" ? T("dashboard.syncbar.preparing") : detailText;
      let mobilePair = mobile.querySelector(".sb-mobile-pair");
      if (!mobilePair) {
        mobilePair = document.createElement("p");
        mobilePair.className = "sb-mobile-pair";
        mobilePair.setAttribute("role", "img");
        mobile.querySelector(".sb-mobile-detail").before(mobilePair);
      }
      paintPair(mobilePair, this._pairMeta, active ? this._pairText || "" : "");
      mobile.querySelector(".sb-mobile-percent").textContent = active ? `${this._pctMemo}%` : "";
      mobile.querySelector(".sb-mobile-symbol").textContent = health === "error" ? "priority_high" : health === "done" ? "check" : "sync";

      const unresolved = last?.unresolved || 0;
      const showNote = unresolved > 0 && !active;
      if (noteEl) {
        noteEl.classList.toggle("hide", !showNote);
        if (showNote) {
          noteEl.textContent = T("dashboard.syncbar.unresolved", { count: unresolved });
          noteEl.title = T("dashboard.syncbar.unresolvedTip", { count: unresolved });
        }
      }
      const guards = last?.guards || [];
      const showGuards = guards.length > 0 && !active;
      if (guardNote) {
        guardNote.classList.toggle("hide", !showGuards);
        if (showGuards) {
          const SG = window.CW?.SyncGuards;
          const lines = SG ? guards.map((g) => [SG.text(g), SG.setting(g)].filter(Boolean).join(" ")) : [];
          guardNote.textContent = T("sync.guards.pill", { count: guards.length });
          guardNote.title = [...lines, T("sync.guards.pillTip")].join("\n");
          guardNote.setAttribute("aria-label", guardNote.title);
        }
      }

      rail.classList.toggle("running", isRunning && !this.timeline.done);
      rail.classList.toggle("indet", shouldFlow);
      rail.classList.toggle("apply", PhaseAgg.apply.started && !PhaseAgg.apply.finished);
      rail.classList.toggle("starting", isRunning && !(this.timeline.pre || this.timeline.post));
      rail.classList.toggle("finishing", !isRunning && !this.timeline.done && (logicalDone || this._pendingDone));
      rail.classList.toggle("error", this._hadError);

      for (const step of [...steps.children, ...mobile.querySelectorAll("[data-step]")]) {
        const key = step.dataset.step || "";
        const doneState = key === "start" ? !!this.timeline.start
          : key === "discovering" ? !!this.timeline.pre
          : key === "syncing" ? !!this.timeline.post
          : key === "done" ? hardDone
          : false;
        step.classList.toggle("done", doneState);
        step.classList.toggle("current", key === currentStep);
      }

      const railW = rail.getBoundingClientRect().width || rail.clientWidth || 1;
      const half = fly.getBoundingClientRect().width / 2;
      fly.style.left = Math.max(half, Math.min(railW - half, railW * this._pctMemo / 100)) + "px";
      fly.classList.toggle("hide", !(active && this._pairText));
    }
  }

  window.SyncBar = SyncBar;
})();
