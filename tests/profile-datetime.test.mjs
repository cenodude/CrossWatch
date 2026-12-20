/* tests/profile-datetime.test.mjs */
/* CrossWatch - Profile display timezone and clock tests */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import vm from "node:vm";
import './i18n-vm-setup.mjs';

const source = readFileSync(new URL("../assets/helpers/profile-datetime.js", import.meta.url), "utf8");
const pageSource = readFileSync(new URL("../assets/js/profile-page.js", import.meta.url), "utf8");
const options = { hour: "2-digit", minute: "2-digit" };
function helper(language = "en-US", dataset = null, uiLocale = null) {
  const context = { window: { ...(dataset ? { document: { documentElement: { dataset } } } : {}), ...(uiLocale ? { CW: { I18n: { locale: uiLocale } } } : {}) }, navigator: { language }, Intl };
  vm.runInNewContext(source, context);
  return context.window.CW.ProfileDateTime;
}

test("auto follows the browser locale and timezone", () => {
  const api = helper();
  const date = new Date("2026-09-01T00:30:00Z");
  assert.equal(api.timeZone(), new Intl.DateTimeFormat().resolvedOptions().timeZone);
  assert.equal(api.format(date, options), new Intl.DateTimeFormat("en-US", options).format(date));
});

test("12-hour and 24-hour clocks preserve the instant and format midnight as 00", () => {
  const api = helper();
  const date = new Date("2026-09-01T00:30:00Z");
  api.configure({ timezone: "UTC", time_format: "12h" });
  assert.equal(api.format(date, options), "12:30 AM");
  api.configure({ timezone: "UTC", time_format: "24h" });
  assert.equal(api.format(date, options), "00:30");
  assert.equal(date.toISOString(), "2026-09-01T00:30:00.000Z");
});

test("pages without the profile view use the clock and zone the server put on the page", () => {
  const api = helper("en-US", { cwTimezone: "UTC", cwTimeFormat: "24h" });
  const date = new Date("2026-11-29T18:36:00Z");
  assert.equal(api.timeZone(), "UTC");
  assert.equal(api.format(date, options), "18:36");
});

test("day and month keys follow the chosen zone across year boundaries", () => {
  const api = helper();
  const epoch = Date.parse("2026-01-01T00:30:00Z") / 1000;
  api.configure({ timezone: "America/Los_Angeles" });
  assert.equal(api.dayKey(epoch), "2025-12-31");
  assert.equal(api.monthKey(epoch), "2025-12");
  api.configure({ timezone: "Asia/Kathmandu", time_format: "24h" });
  assert.equal(api.dayKey(epoch), "2026-01-01");
  assert.equal(api.format(new Date(epoch * 1000), options), "06:15");
});

test("named zones apply daylight saving for each timestamp", () => {
  const api = helper();
  api.configure({ timezone: "Europe/Amsterdam", time_format: "24h" });
  assert.equal(api.format(new Date("2026-03-29T00:30:00Z"), options), "01:30");
  assert.equal(api.format(new Date("2026-03-29T01:30:00Z"), options), "03:30");
  assert.equal(api.format(new Date("2026-10-25T00:30:00Z"), options), "02:30");
  assert.equal(api.format(new Date("2026-10-25T01:30:00Z"), options), "02:30");
});

test("date-only labels can retain their calendar date and invalid zones fall back", () => {
  const api = helper();
  api.configure({ timezone: "America/Los_Angeles" });
  assert.equal(api.format(new Date("2026-01-01T00:00:00Z"), { timeZone: "UTC", year: "numeric", month: "2-digit", day: "2-digit" }), "01/01/2026");
  api.configure({ timezone: "Invalid/Zone" });
  assert.equal(api.timeZone(), new Intl.DateTimeFormat().resolvedOptions().timeZone);
});

test("date format reorders day, month and year without changing month names or times", () => {
  const api = helper();
  const date = new Date("2026-12-08T18:30:00Z");
  const short = { timeZone: "UTC", day: "numeric", month: "short", year: "numeric" };
  const numeric = { timeZone: "UTC", day: "numeric", month: "numeric", year: "numeric" };
  api.configure({ timezone: "UTC", time_format: "24h", date_format: "auto" });
  assert.equal(api.format(date, short), "Dec 8, 2026");
  api.configure({ timezone: "UTC", time_format: "24h", date_format: "dmy" });
  assert.equal(api.format(date, short), "8 Dec 2026");
  assert.equal(api.format(date, numeric), "8/12/2026");
  assert.equal(api.format(date, { ...short, hour: "2-digit", minute: "2-digit" }), "8 Dec 2026, 18:30");
  assert.equal(api.format(date, { timeZone: "UTC", day: "numeric", month: "short" }), "8 Dec");
  assert.equal(api.format(date, { timeZone: "UTC", month: "long", year: "numeric" }), "December 2026");
  api.configure({ timezone: "UTC", date_format: "ymd" });
  assert.equal(api.format(date, numeric), "2026-12-08");
  assert.equal(api.format(date, short), "2026 Dec 8");
  api.configure({ timezone: "UTC", date_format: "mdy" });
  assert.equal(api.format(date, numeric), "12/8/2026");
  assert.equal(api.dayKey(Date.parse("2026-12-08T18:30:00Z") / 1000), "2026-12-08");
});

test("date format keeps the UI language and leaves matching orders untouched", () => {
  const api = helper("de-DE", null, "de-DE");
  const date = new Date("2026-12-08T18:30:00Z");
  const short = { timeZone: "UTC", day: "numeric", month: "short", year: "numeric" };
  api.configure({ timezone: "UTC", date_format: "dmy" });
  assert.equal(api.format(date, short), new Intl.DateTimeFormat("de-DE", short).format(date));
  api.configure({ timezone: "UTC", date_format: "mdy" });
  assert.equal(api.format(date, short), "Dez. 8, 2026");
  const chinese = helper("zh-CN", null, "zh-CN");
  chinese.configure({ timezone: "UTC", date_format: "dmy" });
  assert.equal(chinese.format(date, short), "8/12/2026");
  assert.equal(chinese.format(date, { timeZone: "UTC", dateStyle: "full" }), "8/12/2026 星期二");
});

test("pages without the profile view use the date format the server put on the page", () => {
  const api = helper("en-US", { cwTimezone: "UTC", cwDateFormat: "dmy" });
  assert.equal(api.format(new Date("2026-12-08T00:00:00Z"), { timeZone: "UTC", day: "2-digit", month: "2-digit", year: "numeric" }), "08/12/2026");
});

test("week start follows the saved choice and otherwise the UI language", () => {
  const english = helper("en-GB", null, "en");
  english.configure({ week_start: "monday" });
  assert.equal(english.firstDay(), 1);
  english.configure({ week_start: "sunday" });
  assert.equal(english.firstDay(), 0);
  english.configure({ week_start: "auto" });
  const info = new Intl.Locale("en");
  const week = typeof info.getWeekInfo === "function" ? info.getWeekInfo() : info.weekInfo;
  assert.equal(english.firstDay(), week ? week.firstDay % 7 : 1);
  assert.equal(helper("en-US", { cwWeekStart: "monday" }, "en").firstDay(), 1);
});

test("timezone search ignores case and underscores while retaining the saved selection", () => {
  const zone = { value: "UTC", innerHTML: "" };
  const search = { value: "new york" };
  const status = { hidden: true, textContent: "" };
  const elements = { "#profile-pref-timezone": zone, "#profile-timezone-search": search, "#profile-timezone-results": status };
  const context = {
    $: (selector) => elements[selector],
    esc: (value) => value,
    profileTimezoneNames: ["America/New_York", "Europe/Amsterdam", "UTC"],
  };
  vm.createContext(context);
  vm.runInContext(pageSource.slice(pageSource.indexOf("  function renderTimezoneOptions("), pageSource.indexOf("  function renderPreferences(")), context);
  vm.runInContext("renderTimezoneOptions()", context);
  assert.match(zone.innerHTML, /America\/New_York/);
  assert.doesNotMatch(zone.innerHTML, /Europe\/Amsterdam/);
  assert.match(zone.innerHTML, /value="auto"/);
  assert.match(zone.innerHTML, /value="UTC"/);
  assert.equal(zone.value, "UTC");
  assert.equal(status.textContent, "1 matching timezone");
  search.value = "NEW_YORK";
  vm.runInContext("renderTimezoneOptions()", context);
  assert.match(zone.innerHTML, /America\/New_York/);
  search.value = "no such zone";
  vm.runInContext("renderTimezoneOptions()", context);
  assert.equal(zone.value, "UTC");
  assert.match(status.textContent, /No matching timezones/);
  search.value = "";
  vm.runInContext("renderTimezoneOptions()", context);
  assert.match(zone.innerHTML, /Europe\/Amsterdam/);
  assert.equal(status.hidden, true);
});

function preferenceForm({ fail = false } = {}) {
  const elements = Object.fromEntries(["playing-card", "quick-add", "timezone", "time-format", "date-format", "week-start"].map((key) => {
    const id = `profile-pref-${key}`;
    return [`#${id}`, { id, checked: true, value: "auto", disabled: false, handlers: {}, addEventListener(event, handler) { this.handlers[event] = handler; } }];
  }));
  const requests = [];
  let reloads = 0;
  let refreshes = 0;
  const context = {
    $: (selector) => elements[selector],
    profile: { preferences: { timezone: "auto", time_format: "auto" } },
    api: async (url, options) => {
      requests.push(JSON.parse(options.body));
      if (fail) throw new Error("Save failed");
      return { user: { preferences: requests.at(-1).preferences } };
    },
    renderProfile: (data) => { context.profile = data.user; },
    renderPreferences: (user) => { elements["#profile-pref-timezone"].value = user.preferences.timezone; },
    toast() {},
    refreshTimeDisplays() { refreshes += 1; },
    window: { location: { reload() { reloads += 1; } } },
  };
  vm.createContext(context);
  const displayPrefs = pageSource.slice(pageSource.indexOf("  const WIDGET_DISPLAY_PREFS ="), pageSource.indexOf("  function renderPreferences("));
  vm.runInContext(displayPrefs + pageSource.slice(pageSource.indexOf("  function wirePreferences()"), pageSource.indexOf("  let nowTimer =")) + "\nwirePreferences();", context);
  return { elements, requests, get reloads() { return reloads; }, get refreshes() { return refreshes; } };
}

test("timezone arrow-key changes save once on blur and unchanged blur does nothing", async () => {
  const form = preferenceForm();
  const zone = form.elements["#profile-pref-timezone"];
  await zone.handlers.blur();
  assert.equal(form.requests.length, 0);
  for (const value of ["UTC", "Europe/Amsterdam", "Europe/Berlin"]) {
    zone.value = value;
    await zone.handlers.change?.();
  }
  assert.equal(form.requests.length, 0);
  assert.equal(form.refreshes, 0);
  assert.equal(form.reloads, 0);
  await zone.handlers.blur();
  assert.equal(form.requests.length, 1);
  assert.equal(form.requests[0].preferences.timezone, "Europe/Berlin");
  assert.equal(form.refreshes, 1);
  assert.equal(form.reloads, 0);
  await zone.handlers.blur();
  assert.equal(form.requests.length, 1);
});

test("failed timezone blur save restores the selection without refreshing", async () => {
  const form = preferenceForm({ fail: true });
  const zone = form.elements["#profile-pref-timezone"];
  zone.value = "UTC";
  zone.disabled = true;
  await zone.handlers.blur();
  assert.equal(form.requests.length, 0);
  zone.disabled = false;
  await zone.handlers.blur();
  assert.equal(zone.value, "auto");
  assert.equal(zone.disabled, false);
  assert.equal(form.refreshes, 0);
  assert.equal(form.reloads, 0);
  await zone.handlers.blur();
  assert.equal(form.requests.length, 1);
});

test("other preferences still save on change", async () => {
  const form = preferenceForm();
  const toggle = form.elements["#profile-pref-quick-add"];
  toggle.checked = false;
  await toggle.handlers.change();
  assert.equal(form.requests[0].preferences.quick_add, false);
  assert.equal(form.refreshes, 0);
  assert.equal(form.reloads, 0);
  const format = form.elements["#profile-pref-time-format"];
  format.value = "24h";
  await format.handlers.change();
  assert.equal(form.requests[1].preferences.time_format, "24h");
  assert.equal(form.refreshes, 1);
  assert.equal(form.reloads, 0);
  const dateFormat = form.elements["#profile-pref-date-format"];
  dateFormat.value = "dmy";
  await dateFormat.handlers.change();
  assert.equal(form.requests[2].preferences.date_format, "dmy");
  assert.equal(form.requests[2].preferences.time_format, "24h");
  assert.equal(form.refreshes, 2);
  const weekStart = form.elements["#profile-pref-week-start"];
  weekStart.value = "monday";
  await weekStart.handlers.change();
  assert.equal(form.requests[3].preferences.week_start, "monday");
  assert.equal(form.requests[3].preferences.date_format, "dmy");
});
