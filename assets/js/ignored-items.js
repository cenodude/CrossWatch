/* assets/js/ignored-items.js */
/* CrossWatch - Asking what to ignore, and the message with Undo afterwards */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
const I18N = () => globalThis.window?.CW?.I18n || globalThis.window?.__cwI18n;
const T = (key, vars) => I18N()?.t?.(`common.ignored.${key}`, vars) ?? key;

const PARTS = ["season", "episode"];
const SHOWS = ["show", "anime"];
const STATE_CHANGES = ["tag_dropped", "rewatch_reset", "hide_continue_watching"];

export const accountName = (provider, instance) => window.CW?.ProviderMeta?.placeLabel?.(provider, instance)
  || (String(instance || "default") === "default" ? provider : `${provider} · ${instance}`);

export function itemTitle(item) {
  const name = item?.series_title || item?.show_title || item?.title || "";
  if (!PARTS.includes(item?.type)) return name;
  const code = `S${String(item.season ?? 0).padStart(2, "0")}${item.type === "episode" ? `E${String(item.episode ?? 0).padStart(2, "0")}` : ""}`;
  return [name, code].filter(Boolean).join(" · ");
}

export const hasShow = item => SHOWS.includes(item?.type) || PARTS.includes(item?.type) && !!(item.series_title || item.show_title || Object.keys(item.show_ids || {}).length);

const FIELDS = ["type", "title", "year", "season", "episode", "part", "ids", "show_ids", "series_title", "show_title", "watched_at", "last_watched_at", "watched",
  "history_id", "_trakt_history_id", "_simkl_history_id", "_plex_history_id", "_wetrakr_history_id", "watched_id", "play_id", "provider_event_id", "_cw_status_mapping"];
export const ruleItem = item => Object.fromEntries(FIELDS.filter(name => item?.[name] != null).map(name => [name, item[name]]));

export function whatOptions(rows, { many = rows.length > 1, feature = "" } = {}) {
  const history = many ? feature === "history" : rows[0]?.feature === "history";
  const single = history && (many || ["movie", "episode"].includes(rows[0]?.item?.type) && !STATE_CHANGES.includes(rows[0]?.operation) && !rows[0]?.item?._cw_status_mapping);
  const options = [{ value: "here", label: T(single ? many ? "watches" : "watch" : "here") }];
  if (many) return [...options, { value: "item", label: T("items") }, { value: "show", label: T("shows") }];
  const item = rows[0]?.item;
  if (item?.type === "episode" || item?.type === "movie") options.push({ value: "item", label: T(item.type) });
  if (hasShow(item)) options.push({ value: "show", label: T("show") });
  return options;
}

export async function askIgnore({ title, what, where = [] }) {
  const choices = [{ name: "what", label: T("what"), options: what }, ...(where.length ? [{ name: "where", label: T("where"), options: where }] : [])];
  return (await window.CW.MobileUI.confirm({ title, message: "", confirmLabel: T("action"), danger: false, choices })) || null;
}

export function covers(rule, scopeLabel = "") {
  const what = rule.feature === "playlists" ? "" : rule.kind === "show" ? T("show") : rule.kind === "watch" ? T("watch") : rule.feature ? T("here") : "";
  const where = rule.feature === "playlists" ? T("everywhere") : rule.pair_id ? scopeLabel || T("pair") : T("account", { account: accountName(rule.provider, rule.instance) });
  return [what, where].filter(Boolean).join(" · ");
}

export function ignoredMessage(count, undo) {
  const text = T("done", { count });
  if (undo && window.CW?.ItemActions?.sayUndo) window.CW.ItemActions.sayUndo(text, undo);
  else window.cxToast?.(text);
}

export const undoneMessage = count => window.cxToast?.(T("undone", { count }));

export async function postIgnored(path, payload) {
  const response = await fetch(`/api/editor/${path}`, { method: "POST", credentials: "same-origin", headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload) });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(typeof data.detail === "string" ? data.detail : T("failed"));
  return data;
}

export async function undoIgnored(payload) {
  const data = await postIgnored("ignored/undo", payload);
  undoneMessage(data.undone);
  return data;
}
