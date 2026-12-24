// assets/auth/auth.crosswatch.js
// CrossWatch - Local Tracker authentication UI
// Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch)
(function (w, d) {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const Shared = w.CW && w.CW.AuthShared;
  if (!Shared) return;

  const $ = (id) => d.getElementById(id);
  const q = (sel, root = d) => root.querySelector(sel);
  const txt = (v) => String(v ?? "").trim();
  const truth = (v, fallback = true) => {
    if (v == null || v === "") return !!fallback;
    if (typeof v === "boolean") return v;
    return ["1", "true", "yes", "on", "enabled"].includes(txt(v).toLowerCase());
  };
  const intOr = (v, fallback) => {
    const n = parseInt(txt(v), 10);
    return Number.isFinite(n) ? Math.max(0, n) : fallback;
  };

  const profile = Shared.createProfileAdapter({
    provider: "crosswatch",
    configKey: "crosswatch",
    label: "CrossWatch",
    sectionId: "sec-crosswatch",
    selectId: "crosswatch_instance",
    storageKey: "cw.ui.crosswatch.auth.instance.v1",
    instanceProvider: "crosswatch",
    title: T("connections.auth.cw.selectInstance"),
  });

  function selectedInstance() {
    return profile?.getInstance?.() || "default";
  }

  function selectedBlock(cfg) {
    const root = cfg?.crosswatch && typeof cfg.crosswatch === "object" ? cfg.crosswatch : {};
    const inst = selectedInstance();
    if (inst === "default") return { base: root, block: root, merged: { ...root } };
    const insts = root.instances && typeof root.instances === "object" ? root.instances : {};
    const block = insts[inst] && typeof insts[inst] === "object" ? insts[inst] : {};
    return { base: root, block, merged: { ...root, instances: undefined, ...block } };
  }

  function setVal(id, value) {
    const el = $(id);
    if (!el) return;
    el.value = value == null ? "" : String(value);
    try { el.dispatchEvent(new Event("change", { bubbles: true })); } catch {}
    el.dataset.loaded = "1";
    el.dataset.touched = "";
  }

  function setSelect(id, value) {
    const el = $(id);
    if (!el) return;
    el.value = String(value);
    try { w.CW?.IconSelect?.refresh?.(el); } catch {}
    el.dataset.loaded = "1";
    el.dataset.touched = "";
  }

  function snapshotLabel(name) {
    try {
      if (typeof w.formatCwSnapshotLabel === "function") return w.formatCwSnapshotLabel(name);
    } catch {}
    return name || "";
  }

  async function loadSnapshotOptions() {
    const wanted = {
      watchlist: txt($("cw_tracker_restore_watchlist")?.dataset?.wanted) || "latest",
      history: txt($("cw_tracker_restore_history")?.dataset?.wanted) || "latest",
      ratings: txt($("cw_tracker_restore_ratings")?.dataset?.wanted) || "latest",
      progress: txt($("cw_tracker_restore_progress")?.dataset?.wanted) || "latest",
      collection: txt($("cw_tracker_restore_collection")?.dataset?.wanted) || "latest",
    };
    const groups = { watchlist: [], history: [], ratings: [], progress: [], collection: [] };
    try {
      const res = await fetch(`/api/maintenance/crosswatch-tracker/restore-points?provider_instance=${encodeURIComponent(selectedInstance())}`, { cache: "no-store" });
      const data = res.ok ? await res.json().catch(() => ({})) : {};
      const points = data?.restore_points && typeof data.restore_points === "object" ? data.restore_points : {};
      Object.keys(groups).forEach((feature) => {
        if (Array.isArray(points[feature])) groups[feature] = points[feature].map(txt).filter(Boolean);
      });
    } catch {}
    Object.keys(groups).forEach((feature) => groups[feature].sort());
    const ids = {
      watchlist: "cw_tracker_restore_watchlist",
      history: "cw_tracker_restore_history",
      ratings: "cw_tracker_restore_ratings",
      progress: "cw_tracker_restore_progress",
      collection: "cw_tracker_restore_collection",
    };
    Object.entries(ids).forEach(([feature, id]) => {
      const sel = $(id);
      if (!sel) return;
      sel.innerHTML = "";
      const latest = d.createElement("option");
      latest.value = "latest";
      latest.textContent = T("connections.auth.cw.latest");
      sel.appendChild(latest);
      groups[feature].forEach((name) => {
        const opt = d.createElement("option");
        opt.value = name;
        opt.textContent = snapshotLabel(name);
        sel.appendChild(opt);
      });
      sel.value = groups[feature].includes(wanted[feature]) ? wanted[feature] : "latest";
      sel.dataset.loaded = "1";
      sel.dataset.touched = "";
    });
  }

  function setAuthStatus(text = T("connections.auth.connected"), ok = true) {
    const msg = $("cw_tracker_auth_msg");
    if (!msg) return;
    msg.textContent = text;
    msg.classList.toggle("hidden", !text);
    msg.classList.toggle("warn", !ok);
    msg.classList.toggle("ok", ok);
    msg.removeAttribute("aria-hidden");
  }

  function syncResumeOption() {
    const automatic = $("cw_tracker_automatic_status"), resume = $("cw_tracker_resume_status");
    if (automatic && resume) resume.disabled = !automatic.checked;
  }

  async function hydrate() {
    const cfg = await fetch(`/api/config?ts=${Date.now()}`, { cache: "no-store" }).then((r) => r.json()).catch(() => ({}));
    const inst = selectedInstance();
    const { block, merged } = selectedBlock(cfg || {});
    for (const key of ["automatic_status", "resume_status", "month_review", "wrapped"]) {
      const el = $(`cw_tracker_${key}`);
      if (el) { el.checked = truth(block[key], key !== "resume_status"); el.dataset.loaded = "1"; el.dataset.touched = ""; }
    }
    syncResumeOption();
    setVal("cw_tracker_label", txt(block.label).slice(0, 12));
    setVal("cw_tracker_retention_days", intOr(merged.retention_days, 30));
    setSelect("cw_tracker_auto_snapshot", truth(merged.auto_snapshot, true) ? "true" : "false");
    setVal("cw_tracker_max_snapshots", intOr(merged.max_snapshots, 14));
    ["watchlist", "history", "ratings", "progress", "collection"].forEach((feature) => {
      const sel = $(`cw_tracker_restore_${feature}`);
      if (sel) sel.dataset.wanted = txt(merged[`restore_${feature}`]) || "latest";
    });
    if ((merged || {}).connected === true) setAuthStatus(T("connections.auth.connected"), true);
    else setAuthStatus("", true);
    await loadSnapshotOptions();
    try { w.CW?.ProvidersUI?.refreshAuthPresentation?.(false); } catch {}
  }

  function wireFields() {
    [
      "cw_tracker_retention_days", "cw_tracker_auto_snapshot", "cw_tracker_max_snapshots", "cw_tracker_label",
      "cw_tracker_automatic_status", "cw_tracker_resume_status", "cw_tracker_month_review", "cw_tracker_wrapped",
      "cw_tracker_restore_watchlist", "cw_tracker_restore_history", "cw_tracker_restore_ratings", "cw_tracker_restore_progress", "cw_tracker_restore_collection"
    ].forEach((id) => {
      const el = $(id);
      if (!el || el.__cwTrackerWired) return;
      el.__cwTrackerWired = true;
      el.addEventListener("input", () => {
        el.dataset.touched = "1";
        if (id === "cw_tracker_label" && el.value.length > 12) el.value = el.value.slice(0, 12);
      });
      el.addEventListener("change", () => {
        el.dataset.touched = "1";
        if (id === "cw_tracker_automatic_status") syncResumeOption();
      });
    });
    const connect = $("cw_crosswatch_connect");
    if (connect && !connect.__cwTrackerWired) {
      connect.__cwTrackerWired = true;
      connect.addEventListener("click", async () => {
        const inst = selectedInstance();
        connect.disabled = true;
        connect.setAttribute("aria-busy", "true");
        try {
          const res = await fetch(`/api/crosswatch/connect?instance=${encodeURIComponent(inst)}`, { method: "POST", cache: "no-store" });
          const data = await res.json().catch(() => ({}));
          if (!res.ok || data?.ok === false) {
            setAuthStatus(T("connections.auth.connectionFailed"), false);
            Shared.showConnectionWarning?.(data?.error || T("connections.auth.cw.connectFailed"));
            return;
          }
          setAuthStatus(T("connections.auth.connected"), true);
          try { w.invalidateConfigCache?.(); } catch {}
          try { d.dispatchEvent(new CustomEvent("config-saved", { bubbles: true })); } catch {}
          try { w.dispatchEvent(new CustomEvent("auth-changed")); } catch {}
          await hydrate().catch(() => {});
        } catch {
          setAuthStatus(T("connections.auth.connectionFailed"), false);
          Shared.showConnectionWarning?.(T("connections.auth.cw.connectFailed"));
        } finally {
          connect.disabled = false;
          connect.removeAttribute("aria-busy");
        }
      });
    }
    const del = $("cw_crosswatch_disconnect");
    if (del && !del.__cwTrackerWired) {
      del.__cwTrackerWired = true;
      del.addEventListener("click", async () => {
        if (selectedInstance() !== "default") {
          Shared.showConnectionWarning?.(T("connections.auth.cw.useTrash"));
          return;
        }
        try {
          const res = await fetch("/api/crosswatch/disconnect", { method: "POST", cache: "no-store" });
          const data = await res.json().catch(() => ({}));
          if (!res.ok || data?.ok === false) {
            const msg = data?.error === "profiles_exist"
              ? T("connections.auth.cw.removeExtra")
              : data?.message || data?.error || T("connections.auth.cw.deleteFailed");
            Shared.showConnectionWarning?.(msg);
            return;
          }
          try { w.invalidateConfigCache?.(); } catch {}
          try { d.dispatchEvent(new CustomEvent("config-saved", { bubbles: true })); } catch {}
          try { w.dispatchEvent(new CustomEvent("auth-changed")); } catch {}
          setTimeout(() => w.CW?.ProvidersUI?.refreshAuthPresentation?.(true), 250);
        } catch (e) {
          Shared.showConnectionWarning?.(T("connections.auth.cw.deleteFailed"));
        }
      });
    }
  }

  function ensureUI() {
    profile?.ensureUI?.(hydrate);
    wireFields();
  }

  function init() {
    ensureUI();
    hydrate().catch(() => {});
  }

  if (d.readyState === "loading") d.addEventListener("DOMContentLoaded", init, { once: true });
  else init();

  d.addEventListener("cw-auth-profile-created", (ev) => {
    if (String(ev?.detail?.provider || "").toLowerCase() !== "crosswatch") return;
    hydrate().catch(() => {});
  }, true);

  w.cwAuth = w.cwAuth || {};
  w.cwAuth.crosswatch = w.cwAuth.crosswatch || {};
  w.cwAuth.crosswatch.init = init;
  w.cwAuth.crosswatch.rehydrate = hydrate;
  w.cwAuth.crosswatch.profile = profile;
})(window, document);
