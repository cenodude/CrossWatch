/* assets/helpers/profile-datetime.js */
/* CrossWatch - Profile date and time display */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude */
(function () {
  const seeded = window.document?.documentElement?.dataset || {};
  let preferences = { timezone: seeded.cwTimezone || "auto", time_format: seeded.cwTimeFormat || "auto", date_format: seeded.cwDateFormat || "auto", week_start: seeded.cwWeekStart || "auto" };
  const dateOrders = { dmy: ["day", "month", "year"], mdy: ["month", "day", "year"], ymd: ["year", "month", "day"] };
  let resolvedZone = "";
  const cache = new Map();
  const locale = () => (window.CW?.I18n || window.__cwI18n)?.locale || navigator.language || window.__CW_LOCALE || undefined;
  const timeZone = () => {
    if (resolvedZone) return resolvedZone;
    const name = preferences.timezone;
    try {
      resolvedZone = new Intl.DateTimeFormat(undefined, name && name !== "auto" ? { timeZone: name } : {}).resolvedOptions().timeZone || "UTC";
    } catch {
      resolvedZone = new Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";
    }
    return resolvedZone;
  };
  const native = (settings, language) => {
    const key = JSON.stringify([language, settings]);
    if (!cache.has(key)) {
      try {
        cache.set(key, new Intl.DateTimeFormat(language, settings));
      } catch {
        cache.set(key, new Intl.DateTimeFormat(undefined, settings));
      }
    }
    return cache.get(key);
  };
  const reorder = (parts, order) => {
    const at = (type) => parts.findIndex((part) => part.type === type);
    if (at("day") < 0 || at("month") < 0) return parts;
    const present = order.filter((type) => at(type) >= 0);
    const natural = [...present].sort((a, b) => at(a) - at(b));
    if (natural.join() === present.join()) return parts;
    const positions = present.map(at);
    const start = Math.min(...positions);
    let end = Math.max(...positions);
    const after = parts[end + 1];
    const suffix = after?.type === "literal" && /^[^\s,]/.test(after.value) ? after.value.replace(/^\S+/, "") : null;
    const numeric = /^\d+$/.test(parts[at("month")].value);
    const iso = numeric && order[0] === "year";
    const separator = numeric ? (iso ? "-" : "/") : " ";
    const segment = [];
    present.forEach((type, index) => {
      if (index) segment.push({ type: "literal", value: !numeric && order[0] === "month" && type === "year" ? ", " : separator });
      const value = parts[at(type)].value;
      segment.push({ type, value: iso && type !== "year" ? value.padStart(2, "0") : value });
    });
    if (suffix !== null) {
      end += 1;
      const spacer = suffix || (parts[end + 1] ? " " : "");
      if (spacer) segment.push({ type: "literal", value: spacer });
    }
    return [...parts.slice(0, start), ...segment, ...parts.slice(end + 1)];
  };
  const ordered = (base, order) => ({
    formatToParts: (date) => reorder(base.formatToParts(date), order),
    format: (date) => reorder(base.formatToParts(date), order).map((part) => part.value).join(""),
    resolvedOptions: () => base.resolvedOptions(),
  });
  const formatter = (options = {}, language = locale()) => {
    const settings = { timeZone: timeZone(), ...options };
    if (settings.hour || settings.timeStyle) {
      if (preferences.time_format === "12h") settings.hour12 = true;
      if (preferences.time_format === "24h") settings.hourCycle = "h23";
    }
    const base = native(settings, language);
    const order = dateOrders[preferences.date_format];
    if (!order || !(settings.day || settings.dateStyle)) return base;
    const key = JSON.stringify([preferences.date_format, language, settings]);
    if (!cache.has(key)) cache.set(key, ordered(base, order));
    return cache.get(key);
  };
  const dayKey = (epoch) => {
    if (!epoch) return "";
    const parts = native({ timeZone: timeZone(), year: "numeric", month: "2-digit", day: "2-digit" }, "en-US").formatToParts(new Date(epoch * 1000));
    const values = Object.fromEntries(parts.map(({ type, value }) => [type, value]));
    return `${values.year}-${values.month}-${values.day}`;
  };
  const firstDay = () => {
    if (preferences.week_start === "monday") return 1;
    if (preferences.week_start === "sunday") return 0;
    try {
      const info = new Intl.Locale(locale() || "en");
      const week = typeof info.getWeekInfo === "function" ? info.getWeekInfo() : info.weekInfo;
      const day = Number(week?.firstDay);
      return day >= 1 && day <= 7 ? day % 7 : 1;
    } catch {
      return 1;
    }
  };
  const escape = (value) => String(value).replace(/[&<>"]/g, (mark) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;" }[mark]));
  const html = (date, options = {}) => {
    const parts = formatter({ ...options, second: "2-digit" }).formatToParts(date);
    const at = parts.findIndex((part) => part.type === "second");
    if (at < 0) return escape(parts.map((part) => part.value).join(""));
    const from = parts[at - 1]?.type === "literal" ? at - 1 : at;
    const text = (list) => escape(list.map((part) => part.value).join(""));
    return `${text(parts.slice(0, from))}<span class="cw-time-sec">${text(parts.slice(from, at + 1))}</span>${text(parts.slice(at + 1))}`;
  };
  window.CW = window.CW || {};
  window.CW.ProfileDateTime = {
    html,
    configure(value) { preferences = value || {}; resolvedZone = ""; cache.clear(); },
    timeZone,
    formatter,
    format: (date, options) => formatter(options).format(date),
    dayKey,
    firstDay,
    monthKey: (epoch) => dayKey(epoch).slice(0, 7),
  };
})();
