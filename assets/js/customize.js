/* assets/js/customize.js */
/* CrossWatch - Customize page for the Hub, the Sync page and phone navigation */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const esc = (value) => String(value ?? "").replace(/[&<>"]/g, (m) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[m]));
  const card = document.getElementById("settings-customize");
  const layout = window.CW?.UILayout;
  if (!card || !layout?.ready) return;

  const parse = (value, fallback) => { try { return JSON.parse(value) || fallback; } catch { return fallback; } };
  const blocks = parse(card.dataset.blocks, {});
  const presets = parse(card.dataset.presets, {});
  const choices = parse(card.dataset.choices, {});
  const looks = parse(card.dataset.looks, {});
  const PAGES = { hub: ["hub_tabs", "hub_overview", "hub_discover", "hub_upnext", "hub_playback"], sync: ["sync_phone", "sync_lanes", "sync_widgets"] };
  const PARTS = { overview: "hub_overview", discover: "hub_discover", upnext: "hub_upnext", playback: "hub_playback" };
  const LABELS = ["default", "both", "icons"];
  const icon = (name) => `<span class="material-symbols-rounded" aria-hidden="true">${esc(name)}</span>`;
  const user = document.querySelector(".cw-profile-shell")?.dataset.username || "default";
  const emptyBlocks = new Set(parse(localStorage.getItem(`cw.hub.empty.${user}`), []));
  const preview = card.querySelector(".cw-cust-preview");
  const nav = card.querySelector("[data-cust-nav]");
  const lookHost = card.querySelector("[data-cust-looks]");
  let device = layout.device();
  let page = "hub";
  let open = device === "phone" ? "" : "overview";
  let covers = {};
  let dragged = null;
  let trying = "";
  let peek = "";
  let tryTimer = 0;
  let changed = "";

  const toast = (...args) => window.CW?.ProfilePage?.toast?.(...args);
  const other = () => (device === "phone" ? "desktop" : "phone");
  const deviceName = (name) => T(`profile.customize.${name}`);
  const state = (surface, name = device) => layout.get(name, surface);
  const surfacesOn = (name) => PAGES[page].filter((surface) => layout.get(name, surface) && blocks[surface]?.length);
  const canOpen = (name) => !!blocks[PARTS[name]]?.length && (name === "overview" || (blocks.hub_tabs.some((block) => block.key === name) && !layout.hidden("hub_tabs", name, device)));
  const opened = () => (canOpen(open) ? open : "");
  const scrolls = (surface) => Object.values(PARTS).includes(surface);
  const rowsIn = (list) => [...list.querySelectorAll(":scope > [data-key]")];
  const resultsOff = () => device === "phone" && layout.hidden("sync_phone", "results", "phone");
  const copyable = () => surfacesOn(device).filter((surface) => layout.get(other(), surface) && !(surface === "sync_lanes" && resultsOff()));
  const sorted = (surface, name = device) => {
    const order = layout.order(surface, name);
    return [...(blocks[surface] || [])].sort((a, b) => order.indexOf(a.key) - order.indexOf(b.key));
  };
  const shown = (surface) => sorted(surface).filter((block) => !layout.hidden(surface, block.key, device));
  const snapshot = (name, keys) => ({ [name]: Object.fromEntries(keys.map((key) => [key, JSON.parse(JSON.stringify(state(key, name)))])) });

  function save(change, message = "", undo = null) {
    const done = layout.save(change).catch(() => toast(T("profile.customize.saveFailed"), true));
    if (message) toast(message, false, undo ? { action: { label: T("common.actions.undo"), run: () => save(undo) } } : {});
    return done;
  }

  function keepFocus(draw) {
    const node = card.contains(document.activeElement) ? document.activeElement : null;
    const list = node?.closest("[data-cust-list]")?.dataset.custList;
    const key = node?.closest("[data-key]")?.dataset.key;
    const spot = key ? [...node.closest("[data-key]").querySelectorAll("button")].indexOf(node) : -1;
    const mark = [...(node?.attributes || [])].find((item) => item.name.startsWith("data-cust-"));
    const field = node && [...nav.children].indexOf(node.closest(".cw-cust-field"));
    draw();
    if (!node || node.isConnected) return;
    const area = key ? card.querySelector(`[data-cust-list="${list}"] > [data-key="${CSS.escape(key)}"]`) : mark ? card : nav.children[field];
    const target = (mark && area?.querySelector(`[${mark.name}="${CSS.escape(mark.value)}"]:not(:disabled)`)) || (mark?.name === "data-cust-move" && area?.querySelector("[data-cust-move]:not(:disabled)")) || (!mark && area?.querySelectorAll("button")[spot]) || area?.querySelector("button:not(:disabled),input:not(:disabled)");
    target?.focus({ preventScroll: true });
  }

  function place(surface, key, target, after) {
    if (!target || key === target) return;
    const order = layout.order(surface, device).filter((item) => item !== key);
    order.splice(order.indexOf(target) + (after ? 1 : 0), 0, key);
    if (scrolls(surface)) changed = key;
    void save({ [device]: { [surface]: { order } } });
  }

  const choiceName = (field, value, size) => T(field === "style" ? `profile.customize.style.${value}` : field === "size" ? `profile.customize.size.${value}` : value === "posters" ? "profile.customize.view.posters" : size === "large" ? "profile.customize.view.media" : "profile.customize.short.grid");

  function choiceHtml(surface, block) {
    if (device === "phone" || !choices[surface]) return "";
    const saved = state(surface);
    const fields = Object.entries(choices[surface]).filter(([field]) => saved[field]?.[block.key]);
    if (!fields.length) return "";
    return `<span class="cw-cust-picks">${fields.map(([field, values]) => `<select class="cw-set-input" data-cust-pick="${field}" aria-label="${esc(T(`profile.customize.${field}Named`, { name: T(block.label) }))}">${values.map((value) => `<option value="${value}"${saved[field][block.key] === value ? " selected" : ""}>${esc(choiceName(field, value, saved.size?.[block.key]))}</option>`).join("")}</select>`).join("")}</span>`;
  }

  function nameHtml(key, label, symbol, note = "") {
    const text = (small) => `<span class="cw-cust-name"><strong>${TH(label)}</strong>${small ? `<small>${small}</small>` : ""}</span>`;
    if (!canOpen(key)) return icon(symbol) + text(note);
    const on = key === opened();
    const count = TH("profile.customize.count", { shown: shown(PARTS[key]).length, total: blocks[PARTS[key]].length });
    return `<button type="button" class="cw-cust-open" data-cust-open="${key}" aria-expanded="${on}"${on ? ` aria-controls="customize-${key}"` : ""}>${icon(symbol)}${text(count)}${icon(on ? "expand_less" : "expand_more")}</button>`;
  }

  function rowHtml(surface, block, index, count) {
    const name = T(block.label);
    const on = !layout.hidden(surface, block.key, device);
    const note = surface === "hub_overview" && emptyBlocks.has(block.key) ? TH("profile.customize.empty") : "";
    const show = `<label class="cw-set-toggle"><input type="checkbox" role="switch" data-cust-show aria-label="${esc(name)}"${on ? " checked" : ""}><span class="cw-set-switch" aria-hidden="true"></span></label>`;
    if (surface === "sync_phone") return `<li class="cw-cust-row is-plain${on ? "" : " is-off"}" data-key="${esc(block.key)}">${icon(block.icon)}<span class="cw-cust-name"><strong>${esc(name)}</strong></span>${show}</li>`;
    return `<li class="cw-cust-row${on ? "" : " is-off"}" data-key="${esc(block.key)}">
      <span class="cw-cust-grip" data-cust-grip>${icon("drag_indicator")}</span>
      ${nameHtml(surface === "hub_tabs" ? block.key : "", block.label, block.icon, note)}${choiceHtml(surface, block)}
      <button type="button" class="cw-cust-move" data-cust-move="-1" title="${TH("profile.customize.moveUp")}" aria-label="${esc(T("profile.customize.moveUpNamed", { name }))}"${index ? "" : " disabled"}>${icon("arrow_upward")}</button>
      <button type="button" class="cw-cust-move" data-cust-move="1" title="${TH("profile.customize.moveDown")}" aria-label="${esc(T("profile.customize.moveDownNamed", { name }))}"${index < count - 1 ? "" : " disabled"}>${icon("arrow_downward")}</button>
      ${show}
    </li>`;
  }

  function listHtml(surface) {
    const rows = sorted(surface);
    return rows.map((block, index) => rowHtml(surface, block, index, rows.length) + (surface === "hub_tabs" ? partHtml(block.key, block.label) : "")).join("");
  }

  function partHtml(key, label) {
    if (key !== opened()) return "";
    return `<li class="cw-cust-part" id="customize-${key}">${key === "overview" ? presetsHtml() : ""}${stylesHtml(PARTS[key])}<ol data-cust-list="${PARTS[key]}" aria-label="${TH(label)}">${listHtml(PARTS[key])}</ol></li>`;
  }

  const enhance = (host) => host.querySelectorAll("select").forEach((select) => window.CW?.IconSelect?.enhance?.(select, { className: "cw-plain-select" }));

  function renderTabs() {
    const label = "profile.tabs.overview";
    card.querySelector('[data-cust-list="hub_tabs"]').innerHTML = `<li class="cw-cust-row is-fixed">${nameHtml("overview", label, "space_dashboard")}</li>${partHtml("overview", label)}${listHtml("hub_tabs")}`;
    enhance(card.querySelector('[data-cust-list="hub_tabs"]'));
  }

  function renderList(surface) {
    const host = card.querySelector(`[data-cust-list="${surface}"]`);
    host.innerHTML = listHtml(surface);
    enhance(host);
  }

  const presetKeys = (name) => (presets[name] || []).filter((key) => blocks.hub_overview.some((block) => block.key === key));
  const frameBlocks = (keys) => keys.map((key) => {
    const block = blocks.hub_overview.find((item) => item.key === key);
    return `<i data-w="${esc(block.width)}"></i>`;
  }).join("");

  function presetsHtml() {
    const current = shown("hub_overview").map((block) => block.key).join();
    const buttons = Object.keys(presets).map((name) => {
      const keys = presetKeys(name);
      return `<button type="button" data-cust-preset="${esc(name)}" aria-pressed="${keys.join() === current}"><span class="cw-cust-mini" data-device="${device}" aria-hidden="true">${frameBlocks(keys)}</span><span>${TH(`profile.customize.preset.${name}`)}</span></button>`;
    }).join("");
    return `<div class="cw-cust-presets" role="group" aria-label="${TH("profile.customize.presets")}">${buttons}</div>`;
  }

  function segHtml(name, values, current, label) {
    return `<div class="cw-cust-field"><span id="cust-${name}">${label}</span><div class="cw-cust-choice" role="group" aria-labelledby="cust-${name}">${values.map(([value, text]) => `<button type="button" data-cust-${name}="${value}" aria-pressed="${value === current}">${text}</button>`).join("")}</div></div>`;
  }

  const styled = (surface) => blocks[surface].filter((block) => state(surface, "desktop")?.style?.[block.key]);
  const styleFor = (surface, key, value) => (surface === "hub_overview" && value === "default" ? layout.defaults(surface).style[key] : value);

  function stylesHtml(surface) {
    const list = device === "phone" ? [] : styled(surface);
    if (!list.length) return "";
    const values = choices[surface].style;
    const current = values.find((value) => list.every((block) => state(surface).style[block.key] === styleFor(surface, block.key, value)));
    return segHtml("style", values.map((value) => [value, TH(`profile.customize.style.${value}`)]), current || "", TH("profile.customize.style.title"));
  }

  const lookTabs = (name) => ({ covers: ["watchlist", "history", "ratings", "collection"], discover: ["discover"] }[name] || ["playback"]).filter((key) => blocks.hub_tabs.some((block) => block.key === key) && !layout.hidden("hub_tabs", key, "phone"));

  const lookShown = (name) => name === "overview" || lookTabs(name).length > 0 || (name === "discover" && shown("hub_overview").some((block) => block.key === name));

  function renderLooks() {
    const saved = state("phone_look", "phone");
    if (!saved) return;
    const text = { covers: "profile.customize.look.covers", playback: "profile.overview.continueWatching", overview: "profile.customize.look.overview", discover: "profile.discover.title" };
    const option = (value) => (/^\d$/.test(value) ? value : TH(value === "posters" ? "profile.customize.view.posters" : `profile.customize.style.${value}`));
    lookHost.innerHTML = Object.entries(looks).filter(([name]) => lookShown(name)).map(([name, values]) => segHtml(`look-${name}`, values.map((value) => [value, option(value)]), saved[name], TH(text[name]))).join("");
  }

  const shortcuts = () => window.CW?.PhoneNav?.current?.() || ["", "", ""];

  function renderNav() {
    const phoneNav = window.CW?.PhoneNav;
    const picked = shortcuts();
    const labels = state("phone_nav", "phone").labels;
    const choices = phoneNav?.choices || [];
    const selects = choices.length > 1 ? picked.map((value, index) => `<div class="cw-cust-field"><label for="cust-shortcut-${index}">${TH("navigation.mobile.shortcutLabel", { n: String(index + 1) })}</label><select id="cust-shortcut-${index}" class="cw-set-input" data-cust-shortcut="${index}">${index ? `<option value="">${TH("navigation.mobile.noShortcut")}</option>` : ""}${choices.map(([route, , label]) => `<option value="${esc(route)}"${route === value ? " selected" : ""}${route !== value && picked.includes(route) ? " disabled" : ""}>${esc(label)}</option>`).join("")}</select></div>`).join("") : "";
    nav.innerHTML = `${selects}<div class="cw-cust-field"><span id="cust-labels">${TH("profile.customize.labels.title")}</span><div class="cw-cust-choice" role="group" aria-labelledby="cust-labels">${LABELS.map((value) => `<button type="button" data-cust-labels="${value}" aria-pressed="${value === labels}">${TH(`profile.customize.labels.${value}`)}</button>`).join("")}</div></div>`;
    enhance(nav);
  }

  const calm = window.matchMedia("(prefers-reduced-motion: reduce)");
  const MOVE = { duration: 280, easing: "cubic-bezier(.2,.8,.2,1)" };
  const HIDDEN = { opacity: 0, transform: "scale(.96)" };

  function previewKeys(surface) {
    if (dragged?.list.dataset.custList === surface) return rowsIn(dragged.list).map((row) => row.dataset.key).filter((key) => !layout.hidden(surface, key, device));
    if (trying && surface === "hub_overview") return presetKeys(trying);
    return shown(surface).map((block) => block.key);
  }

  const previewList = (surface) => previewKeys(surface).map((key) => blocks[surface].find((block) => block.key === key));

  function arrange(host, items, animate, spot = "") {
    const old = new Map([...host.children].filter((node) => !node.classList.contains("is-leaving")).map((node) => [node.dataset.pv, node]));
    const box = () => host.getBoundingClientRect();
    const from = box();
    const before = new Map([...old].map(([key, node]) => [key, node.getBoundingClientRect()]));
    const scrolled = host.scrollTop;
    const nodes = items.map(({ key, width, html }) => {
      const node = old.get(key) || document.createElement("div");
      if (node.__html !== html) { node.innerHTML = html; node.__html = html; }
      node.dataset.pv = key;
      if (width) node.dataset.w = width;
      node.getAnimations().forEach((motion) => motion.cancel());
      return node;
    });
    const keep = new Set(nodes);
    const gone = [...old.values()].filter((node) => !keep.has(node));
    if (nodes.some((node, index) => host.children[index] !== node)) host.prepend(...nodes);
    gone.forEach((node) => {
      if (!animate) return node.remove();
      const rect = before.get(node.dataset.pv);
      node.classList.add("is-leaving");
      Object.assign(node.style, { left: `${rect.left - from.left - host.clientLeft}px`, top: `${rect.top - from.top - host.clientTop + scrolled}px`, width: `${rect.width}px`, height: `${rect.height}px` });
      node.animate([{ opacity: 1, transform: "none" }, HIDDEN], { duration: 180, easing: MOVE.easing, fill: "forwards" }).finished.then(() => node.remove(), () => node.remove());
    });
    const target = spot && [...nodes, ...gone].find((node) => node.dataset.pv === spot);
    if (target && host.scrollHeight > host.clientHeight) host.scrollTop = Math.max(0, target.offsetTop - (host.clientHeight - target.offsetHeight) / 2);
    if (!animate) return;
    const now = box();
    nodes.forEach((node) => {
      const start = before.get(node.dataset.pv);
      if (!start) return void node.animate([HIDDEN, { opacity: 1, transform: "none" }], MOVE);
      const end = node.getBoundingClientRect();
      const x = start.left - from.left - (end.left - now.left);
      const y = start.top - from.top - (end.top - now.top);
      if (Math.abs(x) > 0.5 || Math.abs(y) > 0.5) node.animate([{ transform: `translate(${x}px,${y}px)` }, { transform: "none" }], MOVE);
    });
  }

  function previewArt(block, size = "", view = "", style = "default") {
    const items = covers[block.key] || [];
    const image = (index) => (items[index] ? `<img src="${esc(items[index].src)}" alt="" decoding="async">` : "<i></i>");
    const some = (count, draw) => Array.from({ length: items.length ? Math.min(count, items.length) : count }, (_, index) => draw(index)).join("");
    const text = "<span class=\"cw-cust-pv-text\"><i></i><i></i></span>";
    const bar = (index) => (block.key === "continue" ? `<u><i style="width:${Math.round(items[index]?.progress ?? 55 - index * 10)}%"></i></u>` : "");
    if (style === "posters") return some(4, (index) => `<span class="cw-cust-pv-cover">${image(index)}${bar(index)}</span>`);
    if (style === "compact") return `<span class="cw-cust-pv-rows" data-size="${block.key === "watchlist" ? "small" : "wide"}">${Array.from({ length: block.key === "watchlist" ? 4 : 6 }, (_, index) => `<span>${block.key === "airing" ? "" : items.length ? image(index % items.length) : "<i></i>"}${text}</span>`).join("")}</span>`;
    if (style === "artwork") {
      const count = { continue: 4, upnext: 3, airing: 5, discover: 5, watchlist: 9 }[block.key];
      return Array.from({ length: count }, (_, index) => `<span>${items.length ? image(index % items.length) : "<i></i>"}${bar(index)}</span>`).join("");
    }
    if (view === "posters") return `<span class="cw-cust-pv-posters">${some({ small: 3, wide: 5, large: 8 }[size], image)}</span>`;
    if (size === "large") return some(4, (index) => `<span class="cw-cust-pv-card">${image(index)}</span>`);
    if (size) return `<span class="cw-cust-pv-rows" data-size="${size}">${some(size === "wide" ? 6 : 3, (index) => `<span>${image(index)}${text}</span>`)}</span>`;
    if (block.key === "continue") return some(4, (index) => `<span class="cw-cust-pv-card">${image(index)}<u><i style="width:${Math.round(items[index]?.progress ?? 55 - index * 10)}%"></i></u></span>`);
    if (["upnext", "discover"].includes(block.key)) return some(4, (index) => `<span class="cw-cust-pv-card">${image(index)}</span>`);
    if (block.key === "airing") return `<span class="cw-cust-pv-day is-today">${image(0)}</span>${"<span class=\"cw-cust-pv-day\"></span>".repeat(7)}`;
    if (block.key === "watchlist") return `<span class="cw-cust-pv-poster">${image(0)}</span>${text}<span class="cw-cust-pv-fan">${some(4, image)}</span>`;
    if (block.key === "activity") return `<span class="cw-cust-pv-lines">${"<i></i>".repeat(4)}</span><span class="cw-cust-pv-fan">${some(4, image)}</span>`;
    return `<span class="cw-cust-pv-rows">${some(3, (index) => `<span>${image(index)}${text}</span>`)}</span>`;
  }

  function styleOf(block) {
    if (device !== "phone") return state("hub_overview").style?.[block.key] || "default";
    const look = state("phone_look");
    if (look?.overview === "posters" && state("hub_overview", "desktop").style?.[block.key]) return "posters";
    return block.key === "discover" ? look?.discover || "artwork" : "default";
  }

  const previewBlock = (block, style = styleOf(block)) => ({ key: block.key, width: style === "artwork" ? "full" : block.width, html: `<span class="cw-cust-pv-name">${icon(block.icon)}<b>${TH(block.label)}</b></span><span class="cw-cust-pv-art" data-art="${esc(block.key)}" data-style="${style}">${previewArt(block, "", "", style)}</span>` });

  function discoverArt(key, index) {
    const from = (items) => (at) => (items?.length ? `<img src="${esc(items[(at + index) % items.length].src)}" alt="" decoding="async">` : "<i></i>");
    const [wide, small] = [from(covers.discover), from(covers.titles)];
    const some = (count, draw) => Array.from({ length: count }, (_, at) => draw(at)).join("");
    const text = '<span class="cw-cust-pv-text"><i></i><i></i></span>';
    const style = key === "spotlight" ? "artwork" : device === "phone" ? state("phone_look").discover : state("hub_discover").style[key];
    if (style === "compact") return [style, `<span class="cw-cust-pv-rows" data-size="wide">${some(6, (at) => `<span>${small(at)}${text}</span>`)}</span>`];
    if (style !== "artwork") return [style, some(4, (at) => `<span class="cw-cust-pv-card">${wide(at)}</span>`)];
    const back = `<span class="cw-cust-pv-back">${wide(0)}</span>${text}`;
    const row = (from, count) => `<span class="cw-cust-pv-row">${some(count, (at) => small(at + from))}</span>`;
    return [style, {
      spotlight: () => back + row(0, 4),
      linked: () => back + row(1, 5),
      trending: () => some(7, (at) => `<span><b>${at + 1}</b>${small(at)}</span>`),
    }[key]?.() || some({ popular: 4, soon: 7 }[key] || 6, (at) => `<span>${(key === "soon" && (at || device === "phone")) || (key === "new" && at === 3) ? small(at) : wide(at)}</span>`)];
  }

  function previewSection(surface, block, index) {
    if (surface === "hub_discover") {
      const [style, art] = discoverArt(block.key, index);
      return { key: block.key, width: "full", html: `<span class="cw-cust-pv-name">${icon(block.icon)}<b>${TH(block.label)}</b></span><span class="cw-cust-pv-art" data-art="disc-${esc(block.key)}" data-style="${style}">${art}</span>` };
    }
    const items = covers[surface === "hub_upnext" ? "upnext" : "continue"] || [];
    const item = (at) => items[(at + index) % (items.length || 1)];
    const image = (at) => (item(at) ? `<img src="${esc(item(at).src)}" alt="" decoding="async">` : "<i></i>");
    const some = (count, draw) => Array.from({ length: count }, (_, at) => draw(at)).join("");
    const bar = (at) => (surface === "hub_playback" ? `<u><i style="width:${block.key === "almost" ? 94 : 62 - at * 12}%"></i></u>` : "");
    const art = block.key === "planner" ? `<span class="cw-cust-pv-lineup">${"<i></i>".repeat(4)}</span>`
      : ["hold", "stalled", "forgotten"].includes(block.key) || (surface === "hub_playback" && device === "phone" && state("phone_look")?.playback === "compact") ? `<span class="cw-cust-pv-rows" data-size="wide">${some(2, (at) => `<span>${image(at)}<span class="cw-cust-pv-text"><i></i><i></i></span></span>`)}</span>`
        : some(block.key === "live" ? 1 : 4, (at) => `<span class="cw-cust-pv-card">${image(at)}${bar(at)}</span>`);
    return { key: block.key, width: "full", html: `<span class="cw-cust-pv-name">${icon(block.icon)}<b>${TH(block.label)}</b></span><span class="cw-cust-pv-art">${art}</span>` };
  }

  function previewCovers() {
    const items = covers.watchlist?.length ? covers.watchlist : covers.history || [];
    const count = Number(state("phone_look").covers);
    return { key: "covers", width: "full", html: `<span class="cw-cust-pv-covers" style="--n:${count}">${Array.from({ length: count * (count > 2 ? 4 : 5) }, (_, index) => `<span>${items.length ? `<img src="${esc(items[index % items.length].src)}" alt="" decoding="async">` : "<i></i>"}</span>`).join("")}</span>` };
  }

  const previewTab = (tab) => ({ key: tab.key, html: `${icon(tab.icon)}<b>${TH(tab.label)}</b>` });

  const previewLane = (block) => ({ key: block.key, width: state("sync_lanes").size[block.key], html: `<span class="cw-cust-pv-name">${icon(block.icon)}<b>${TH(block.label)}</b></span><span class="cw-cust-pv-lines"><i></i><i></i></span>` });

  function widgetColumns(sizes) {
    const spans = sizes.filter((size) => size !== "large").map((size) => (size === "wide" ? 3 : 2));
    return spans.length > 1 ? Math.min(6, spans.reduce((sum, span) => sum + span, 0)) : 6;
  }

  function previewWidget(block) {
    const { size, view } = state("sync_widgets");
    return { ...previewBlock(block), width: size[block.key], html: `<span class="cw-cust-pv-name">${icon(block.icon)}<b>${TH(block.label)}</b></span><span class="cw-cust-pv-art">${previewArt(block, size[block.key], view[block.key])}</span>` };
  }

  function renderSyncPreview(frame, animate) {
    const phone = device === "phone";
    const [card, stats, widgets] = ["card-sync", "stats", "widgets"].map((name) => frame.querySelector(`.cw-cust-pv-${name}`));
    const lanes = card.querySelector(".cw-cust-pv-lanes");
    arrange(lanes, (resultsOff() ? [] : previewList("sync_lanes")).map(previewLane), animate);
    const tiles = phone && layout.hidden("sync_phone", "statistics", "phone") ? [] : [{ key: "statistics", html: "<i></i>".repeat(phone ? 6 : 8) }];
    arrange(stats.querySelector(".cw-cust-pv-tiles"), tiles, animate);
    if (phone) return;
    const list = previewList("sync_widgets");
    widgets.style.setProperty("--cols", String(widgetColumns(list.map((block) => state("sync_widgets").size[block.key]))));
    arrange(widgets, list.map(previewWidget), animate);
  }

  const SYNC_FRAME = () => `<div class="cw-cust-pv-top"><div class="cw-cust-pv-card-box cw-cust-pv-card-sync"><span class="cw-cust-pv-name">${icon("sync")}<b>${TH("navigation.tabs.main")}</b></span><div class="cw-cust-pv-lanes"></div><span class="cw-cust-pv-keys"><i></i><i></i><i></i></span></div><div class="cw-cust-pv-card-box cw-cust-pv-stats"><span class="cw-cust-pv-name">${icon("bar_chart")}<b>${TH("dashboard.stats.title")}</b></span><span class="cw-cust-pv-bars">${"<i></i>".repeat(12)}</span><div class="cw-cust-pv-tiles"></div></div></div>${device === "phone" ? "" : '<div class="cw-cust-pv-widgets"></div>'}`;

  function previewBar() {
    const phoneNav = window.CW?.PhoneNav;
    const items = [...(phoneNav?.fixed || []), ...shortcuts().map((route) => (phoneNav?.choices || []).find((item) => item[0] === route)).filter(Boolean), ["", "menu", T("navigation.mobile.more")], ["", "account_circle", ""]];
    return items.map(([, symbol, label, short]) => `<span>${icon(symbol)}${label ? `<b>${esc(short || label)}</b>` : ""}</span>`).join("");
  }

  function renderPreview(spot = "") {
    const phone = device === "phone";
    const labels = phone ? state("phone_nav", "phone").labels : "both";
    const same = preview.dataset.device === device && preview.dataset.page === page && !!preview.firstElementChild;
    if (!same) {
      preview.dataset.device = device;
      preview.dataset.page = page;
      const body = page === "sync" ? SYNC_FRAME() : '<div class="cw-cust-pv-tabs"></div><div class="cw-cust-pv-blocks"></div>';
      preview.innerHTML = `<div class="cw-cust-frame">${body}${phone ? '<div class="cw-cust-pv-bar"></div>' : ""}</div>`;
    }
    const frame = preview.firstElementChild;
    const [tabs, list, bar] = ["tabs", "blocks", "bar"].map((name) => frame.querySelector(`.cw-cust-pv-${name}`));
    const animate = same && !calm.matches && !document.hidden;
    const still = tabs?.dataset.labels === labels;
    for (const node of [tabs, bar]) if (node) node.dataset.labels = labels;
    if (bar) bar.innerHTML = previewBar();
    if (page === "sync") return renderSyncPreview(frame, animate);
    arrange(tabs, [{ key: "overview", label: "profile.tabs.overview", icon: "space_dashboard" }, ...previewList("hub_tabs")].map(previewTab), animate && still);
    const active = (peek && lookTabs(peek)[0]) || opened() || "overview";
    for (const node of tabs.children) node.classList.toggle("is-on", node.dataset.pv === active);
    if (peek === "covers") return arrange(list, [previewCovers()], animate);
    const surface = PARTS[active];
    const items = active === "overview" ? previewList(surface).filter((block) => !emptyBlocks.has(block.key)).map((block) => previewBlock(block)) : previewList(surface).map((block) => previewSection(surface, block, blocks[surface].indexOf(block)));
    arrange(list, items, animate, spot);
  }

  function tryPreset(name) {
    clearTimeout(tryTimer);
    if (name === trying) return;
    trying = name;
    renderPreview(previewKeys("hub_overview")[0]);
  }

  const render = () => keepFocus(draw);

  function draw() {
    card.querySelectorAll("[data-cust-device]").forEach((button) => button.setAttribute("aria-pressed", String(button.dataset.custDevice === device)));
    card.querySelectorAll("[data-cust-page]").forEach((button) => button.setAttribute("aria-pressed", String(button.dataset.custPage === page)));
    card.querySelectorAll("[data-cust-for]").forEach((section) => { section.hidden = section.dataset.custFor !== page || (section.dataset.custOn || device) !== device; });
    if (page === "sync") card.querySelector("#customize-lanes").hidden = resultsOff();
    const copyButton = card.querySelector("[data-cust-copy]");
    copyButton.textContent = T(`profile.customize.copyTo.${other()}`);
    copyButton.hidden = !copyable().length;
    if (page === "sync") surfacesOn(device).forEach(renderList);
    else renderTabs();
    if (page === "hub" && device === "phone") {
      renderLooks();
      renderNav();
    }
    renderPreview(changed);
    changed = "";
  }

  function applyPreset(name) {
    const undo = snapshot(device, ["hub_overview"]);
    const all = layout.order("hub_overview", device);
    const order = [...presets[name], ...all.filter((key) => !presets[name].includes(key))];
    void save({ [device]: { hub_overview: { order, hidden: all.filter((key) => !presets[name].includes(key)) } } }, T("profile.customize.applied", { name: T(`profile.customize.preset.${name}`) }), undo);
  }

  function reset() {
    const names = surfacesOn(device);
    const nav = page === "hub" && device === "phone";
    const undo = snapshot(device, nav ? [...names, "phone_nav", "phone_look"] : names);
    const defaults = Object.fromEntries(names.map((surface) => [surface, layout.defaults(surface)]));
    const where = card.querySelector(`[data-cust-page="${page}"]`)?.textContent.trim();
    void save({ [device]: nav ? { ...defaults, phone_nav: { shortcuts: [], labels: "default" }, phone_look: layout.looks() } : defaults }, T("profile.customize.resetDone", { device: where ? `${where} (${deviceName(device)})` : deviceName(device) }), undo);
  }

  function copy() {
    const target = other();
    const names = copyable();
    const undo = snapshot(target, names);
    const change = Object.fromEntries(names.map((surface) => [surface, { order: [...state(surface).order], hidden: [...state(surface).hidden] }]));
    void save({ [target]: change }, T(`profile.customize.copied.${target}`), undo);
  }

  function inPlace(selector, change) {
    const top = () => card.querySelector(selector)?.getBoundingClientRect().top || 0;
    const before = top();
    change();
    window.scrollBy({ top: top() - before, behavior: "instant" });
  }

  function toggle(button) {
    const key = button.dataset.custOpen;
    inPlace(`[data-cust-open="${key}"]`, () => {
      open = opened() === key ? "" : key;
      trying = "";
      render();
    });
  }

  function follow() {
    const part = location.hash.match(/^#customize-(\w+)$/)?.[1];
    if (!part) return;
    if (part === "nav") device = "phone";
    page = ["sync", "lanes", "widgets"].includes(part) && card.querySelector("[data-cust-page]") ? "sync" : "hub";
    if (part in PARTS) open = part;
    render();
    const target = document.getElementById(`customize-${part}`);
    (target?.getClientRects().length ? target : card).scrollIntoView({ block: "start" });
  }

  card.addEventListener("click", (event) => {
    const button = event.target.closest("button");
    if (!button) return;
    const row = button.closest("[data-key]");
    const look = Object.keys(looks).find((name) => button.hasAttribute(`data-cust-look-${name}`));
    peek = look && look !== "overview" ? look : "";
    if (look === "overview") open = "overview";
    if (look) {
      void save({ phone: { phone_look: { [look]: button.getAttribute(`data-cust-look-${look}`) } } });
    } else if (button.dataset.custStyle) {
      const surface = PARTS[opened()];
      void save({ desktop: { [surface]: { style: Object.fromEntries(styled(surface).map((block) => [block.key, styleFor(surface, block.key, button.dataset.custStyle)])) } } });
    } else if (button.dataset.custDevice) {
      device = button.dataset.custDevice;
      trying = "";
      render();
    } else if (button.dataset.custPage) {
      page = button.dataset.custPage;
      trying = "";
      render();
    } else if (button.dataset.custOpen) {
      toggle(button);
    } else if (button.dataset.custMove) {
      const surface = button.closest("[data-cust-list]").dataset.custList;
      const keys = sorted(surface).map((block) => block.key);
      const step = Number(button.dataset.custMove);
      const key = row.dataset.key;
      place(surface, key, keys[keys.indexOf(key) + step], step > 0);
    } else if (button.dataset.custPreset) {
      applyPreset(button.dataset.custPreset);
    } else if (button.dataset.custLabels) {
      void save({ phone: { phone_nav: { labels: button.dataset.custLabels } } });
    } else if (button.matches("[data-cust-copy]")) copy();
    else if (button.matches("[data-cust-reset]")) reset();
  });

  card.addEventListener("change", (event) => {
    const input = event.target;
    peek = "";
    if (input.matches("[data-cust-show]")) {
      const surface = input.closest("[data-cust-list]").dataset.custList;
      const key = input.closest("[data-key]").dataset.key;
      const hidden = state(surface).hidden.filter((item) => item !== key);
      if (scrolls(surface)) changed = key;
      void save({ [device]: { [surface]: { hidden: input.checked ? hidden : [...hidden, key] } } });
    } else if (input.matches("[data-cust-pick]")) {
      const surface = input.closest("[data-cust-list]").dataset.custList;
      if (scrolls(surface)) changed = input.closest("[data-key]").dataset.key;
      void save({ [device]: { [surface]: { [input.dataset.custPick]: { [input.closest("[data-key]").dataset.key]: input.value } } } });
    } else if (input.matches("[data-cust-shortcut]")) {
      const picked = shortcuts();
      picked[Number(input.dataset.custShortcut)] = input.value;
      void save({ phone: { phone_nav: { shortcuts: picked } } });
    }
  });

  const stopTrying = () => {
    if (!trying) return;
    clearTimeout(tryTimer);
    tryTimer = setTimeout(() => {
      if (!card.querySelector(".cw-cust-presets:hover,.cw-cust-presets :focus-visible")) tryPreset("");
    }, 120);
  };
  card.addEventListener("pointerover", (event) => {
    const button = event.target.closest("[data-cust-preset]");
    if (button && event.pointerType === "mouse") tryPreset(button.dataset.custPreset);
    else if (!event.target.closest(".cw-cust-presets")) stopTrying();
  });
  card.addEventListener("pointerleave", stopTrying);
  card.addEventListener("focusin", (event) => {
    if (event.target.matches("[data-cust-preset]:focus-visible")) tryPreset(event.target.dataset.custPreset);
  });
  card.addEventListener("focusout", stopTrying);

  card.addEventListener("pointerdown", (event) => {
    const grip = event.target.closest("[data-cust-grip]");
    if (grip && event.pointerType === "mouse") grip.closest("[data-key]").draggable = true;
  });
  card.addEventListener("pointerup", (event) => { event.target.closest?.("[data-key]")?.removeAttribute("draggable"); });
  card.addEventListener("dragstart", (event) => {
    const row = event.target.closest?.("[data-key]");
    if (!row?.draggable) return;
    dragged = { key: row.dataset.key, list: row.parentElement };
    event.dataTransfer.effectAllowed = "move";
    event.dataTransfer.setData("text/plain", row.dataset.key);
    row.classList.add("is-dragging");
    setTimeout(() => {
      if (dragged) inPlace(".is-dragging", () => dragged.list.classList.add("is-sorting"));
    });
  });
  card.addEventListener("dragover", (event) => {
    if (!dragged || !dragged.list.contains(event.target)) return;
    event.preventDefault();
    const row = event.target.closest("[data-key]");
    const active = dragged.list.querySelector(".is-dragging");
    if (!row || !active || row === active || row.parentElement !== dragged.list) return;
    const box = row.getBoundingClientRect();
    if (event.clientY > box.top + box.height / 2) row.after(active);
    else row.before(active);
    renderPreview(scrolls(dragged.list.dataset.custList) ? dragged.key : "");
  });
  card.addEventListener("drop", (event) => {
    if (!dragged || !dragged.list.contains(event.target)) return;
    event.preventDefault();
    const surface = dragged.list.dataset.custList;
    const rows = rowsIn(dragged.list).map((row) => row.dataset.key);
    const at = rows.indexOf(dragged.key);
    const before = sorted(surface).map((block) => block.key).indexOf(dragged.key);
    if (at !== before) place(surface, dragged.key, at ? rows[at - 1] : rows[1], at > 0);
  });
  card.addEventListener("dragend", () => {
    if (!dragged) return;
    const { key, list } = dragged;
    dragged = null;
    inPlace(`[data-cust-list="${list.dataset.custList}"] > [data-key="${CSS.escape(key)}"]`, () => {
      list.classList.remove("is-sorting");
      render();
    });
  });

  window.addEventListener("cw:layout-changed", (event) => {
    if (!dragged && event.detail.source !== "device") render();
  });
  const loadCovers = () => {
    if (!window.CW?.ProfilePage) return;
    covers = window.CW.ProfilePage.covers();
    renderPreview();
  };
  document.addEventListener("cw:profile-page-ready", loadCovers);
  window.addEventListener("cw:auth-state-changed", loadCovers);
  if (window.CW?.ProfilePage) covers = window.CW.ProfilePage.covers();
  document.addEventListener("cw-mobile-navigation-ready", render);
  window.addEventListener("hashchange", follow);
  render();
  follow();
})();
