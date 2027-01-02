/* assets/js/hub-discover.js */
/* CrossWatch - Hub Discover tab and the Discover row on Overview */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude */
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch]));
  const icon = (name) => `<span class="material-symbols-rounded" aria-hidden="true">${esc(name)}</span>`;
  const BLANK = "/assets/img/placeholder_poster.svg?v=2";
  const ROWS = ["spotlight", "new", "linked", "trending", "popular", "soon"];
  const PERSONAL = new Set(["spotlight", "new", "linked"]);
  const TYPES = [["all", "apps", "profile.types.all"], ["movie", "movie", "common.media.movies"], ["show", "tv", "common.media.shows"]];
  const STAGE_MAX = 6;
  const MOSAIC_MIN = 5;
  const COMPACT_MAX = 12;
  const RANKED_MAX = 10;
  const OVERVIEW_COUNTS = { artwork: 5, default: 4, compact: 6, posters: 12 };
  const PHONE_LANE = 12;
  const DAY = 86400000;

  function create(deps) {
    const panel = () => document.getElementById("profile-panel-discover");
    const host = () => document.getElementById("profile-discover-rows");
    const row = () => document.getElementById("profile-discover-row");
    const active = () => !!panel()?.classList.contains("active");
    const calm = window.matchMedia("(prefers-reduced-motion: reduce)");
    const state = { lists: null, picks: null, failed: { lists: false, picks: false }, type: "all", seed: 0, stage: 0, held: false, soon: 0, hidden: 0, gone: new Map(), jobs: new Map(), scope: "", sent: Promise.resolve() };
    const tokenOf = (item) => `${item.type}:${item.tmdb}`;
    const mediaOf = (item) => ({ type: item.type, tmdb: item.tmdb, ids: { tmdb: item.tmdb }, title: item.title, year: item.year || "", overview: item.overview || "", vote_average: item.score || 0 });
    const keep = (items) => (items || []).filter((item) => !state.gone.has(tokenOf(item)) && (state.type === "all" || item.type === state.type));
    const kindOf = (item) => T(item.type === "movie" ? "common.media.movie" : "common.media.show");
    const scoreHtml = (item) => (item.score > 0 && item.votes >= 20 ? `<span class="cw-disc-score" title="${TH("profile.media.tmdbScore")}">${icon("star")}${esc(item.score.toFixed(1))}</span>` : "");
    const facts = (item, genres = 1) => [item.year, item.genres?.length ? item.genres.slice(0, genres).join(", ") : kindOf(item)].filter(Boolean).map(esc);
    const metaHtml = (item, genres) => `<span>${facts(item, genres).join(" · ")}</span>${scoreHtml(item)}`;
    const logoHtml = (item) => deps.logo(item.tmdb, item.type === "show");
    const wideArt = (item, size) => (item.backdrop ? deps.wide(mediaOf(item), size) : deps.poster(mediaOf(item), "w780"));
    const cover = (item, size = "w342") => deps.poster(mediaOf(item), size);
    const locale = () => window.__CW_LOCALE || document.documentElement.lang || undefined;
    const upper = (text) => text.charAt(0).toLocaleUpperCase(locale()) + text.slice(1);
    const dayOf = (item) => new Date(`${item.date}T00:00:00`);

    function soonDate(item) {
      const date = dayOf(item);
      if (Number.isNaN(date.getTime())) return null;
      const today = new Date();
      today.setHours(0, 0, 0, 0);
      const days = Math.round((date - today) / DAY);
      const part = (options) => new Intl.DateTimeFormat(locale(), options).format(date);
      return {
        day: String(date.getDate()), month: part({ month: "short" }), full: part({ day: "numeric", month: "long", year: "numeric" }), short: part({ day: "numeric", month: "short" }),
        away: upper(days < 31 ? new Intl.RelativeTimeFormat(locale(), { numeric: "auto" }).format(days, "day") : new Intl.RelativeTimeFormat(locale(), { numeric: "auto" }).format(Math.round(days / 30.4), "month")),
      };
    }

    const markOf = (item) => (item.watched ? ["check_circle", "common.media.watched"] : item.listed ? ["bookmark", "library.actions.present.watchlist"] : null);

    function marks(item) {
      const mark = markOf(item);
      return mark ? `<span class="cw-disc-mark" title="${TH(mark[1])}">${icon(mark[0])}</span>` : "";
    }

    const menuHtml = () => deps.cardActionsButton("data-disc-menu");
    const attrs = (item) => `data-profile-poster-key="${esc(deps.store(mediaOf(item)))}" data-disc="${esc(tokenOf(item))}"`;
    const label = (item, ...more) => esc([item.title, item.year, ...more, markOf(item) && T(markOf(item)[1])].filter(Boolean).join(", "));
    const image = (src, more = "") => `<img src="${esc(src)}" alt="" draggable="false" loading="lazy" decoding="async"${more} onerror="this.onerror=null;this.src='${BLANK}'">`;

    function artCard(item, { shape = "", size = "w780", sub = metaHtml(item), lead = "" } = {}) {
      const tall = shape === "tall";
      return `<article class="cw-ov-card cw-disc-card${shape ? ` is-${shape}` : ""}" ${attrs(item)}>
        <button class="cw-ov-open" type="button" aria-label="${label(item)}">
          <span class="cw-ov-art">${image(tall ? cover(item, "w500") : wideArt(item, size))}</span>${lead}
          ${tall ? "" : `<span class="cw-ov-copy">${logoHtml(item)}<strong class="cw-ov-title">${esc(item.title)}</strong><small>${sub}</small></span>`}
          ${marks(item)}</button>${menuHtml()}
      </article>`;
    }

    function coverCard(item, { lead = "", sub = "", cls = "" } = {}) {
      return `<article class="cw-ov-card cw-disc-cover${cls}" ${attrs(item)}>${lead}
        <button class="cw-ov-open" type="button" aria-label="${label(item, sub)}"><span class="cw-ov-art">${image(cover(item))}</span>${marks(item)}</button>${menuHtml()}
      </article>`;
    }

    function plainCard(item, { note = "" } = {}) {
      return `<article class="cw-cw-card cw-disc-plain" ${attrs(item)}>
        <button class="cw-cw-open" type="button" aria-label="${label(item, note)}">
          <span class="cw-cw-art">${image(wideArt(item, "w500"))}${note ? `<span class="cw-cw-remaining">${esc(note)}</span>` : ""}
            <span class="cw-cw-copy">${logoHtml(item)}<span class="cw-cw-title">${esc(item.title)}</span></span></span>
          <span class="cw-cw-foot"><span>${facts(item).join(" · ")}</span>${scoreHtml(item)}</span>
          ${marks(item)}</button>${menuHtml()}
      </article>`;
    }

    function rowCard(item, { note = "", rank = 0 } = {}) {
      return `<article class="cw-ov-card is-tall cw-disc-line" ${attrs(item)}>
        <button class="cw-ov-open" type="button" aria-label="${label(item, note)}">${rank ? `<span class="cw-disc-line-rank">${rank}</span>` : ""}
          <span class="cw-ov-art">${image(cover(item, "w185"))}</span>
          <span class="cw-ov-copy"><strong class="cw-ov-title">${esc(item.title)}</strong><small>${[...facts(item, 2), kindOf(item)].filter((text, index, all) => all.indexOf(text) === index).join(" · ")}</small></span>
          <span class="cw-ov-end">${note ? `<span>${esc(note)}</span>` : scoreHtml(item)}</span>
        </button>${menuHtml()}
      </article>`;
    }

    const noteOf = (key, item) => (key === "soon" ? soonDate(item)?.short || "" : "");
    const lane = (cls, html, cards = "artwork") => `<div class="cw-disc-lane ${cls}" data-disc-lane data-cards="${cards}">${html}</div>`;

    function mosaic(items) {
      const shapes = ["big", "", "", "tall", "", ""];
      const over = items.length % 6;
      const list = items.length > MOSAIC_MIN && (over === 2 || over === 5) ? items.slice(0, -1) : items;
      return lane("is-mosaic", list.map((item, index) => artCard(item, { shape: shapes[index % 6], size: index % 6 ? "w780" : "w1280" })).join(""));
    }

    function trendingArt(items) {
      const list = state.type === "all" ? items.slice(0, RANKED_MAX * 2) : items.slice(0, RANKED_MAX);
      return lane("is-ranked", list.map((item, index) => coverCard(item, { cls: " cw-disc-ranked", lead: `<span class="cw-disc-rank" data-digits="${String(index + 1).length}" aria-hidden="true">${index + 1}</span>`, sub: String(index + 1) })).join(""), "covers");
    }

    function soonPanel(item, on) {
      const when = soonDate(item);
      return `<article class="cw-ov-card cw-disc-panel${on ? " is-on" : ""}" ${attrs(item)}>
        <button class="cw-ov-open" type="button" aria-label="${label(item, when?.full)}">
          <span class="cw-ov-art">${image(cover(item, "w500"))}<img class="cw-disc-wide" ${on ? "src" : "data-src"}="${esc(wideArt(item, "w1280"))}" alt="" draggable="false" decoding="async" onload="this.classList.add('is-loaded')" onerror="this.remove()"></span>
          ${when ? `<span class="cw-disc-date"><b>${esc(when.day)}</b><span>${esc(when.month)}</span></span>` : ""}
          <span class="cw-ov-copy">${logoHtml(item)}<strong class="cw-ov-title">${esc(item.title)}</strong><small>${[when?.away, ...(item.genres?.length ? item.genres.slice(0, 2) : [kindOf(item)])].filter(Boolean).map(esc).join(" · ")}</small>${item.overview ? `<span class="cw-disc-words">${esc(item.overview)}</span>` : ""}</span>
          ${marks(item)}</button>${menuHtml()}
      </article>`;
    }

    function stripCount(items) {
      const width = host()?.clientWidth || 1200;
      return Math.min(items.length, Math.max(4, Math.min(9, Math.floor((width - 560) / 116) + 1)));
    }

    function soonArt(items) {
      if (deps.narrow.matches) return lane("is-soon", items.map((item) => soonPanel(item, false)).join(""));
      const count = stripCount(items);
      const start = Math.max(0, Math.min(state.soon, items.length - count));
      return `<div class="cw-disc-strip" data-cards="artwork" data-disc-strip="${start}" data-disc-left="${Math.max(0, items.length - count - start)}">${items.slice(start, start + count).map((item, index) => soonPanel(item, !index)).join("")}</div>`;
    }

    const seeds = () => (state.picks?.linked || []).map((group) => ({ ...group, items: keep(group.items) })).filter((group) => group.items.length);

    function linkedArt(groups) {
      const at = Math.min(state.seed, groups.length - 1);
      const { seed, items } = groups[at];
      return `<div class="cw-disc-scene">
        <div class="cw-disc-scene-art" aria-hidden="true"><img src="${esc(deps.wide(mediaOf(seed), "w1280"))}" alt="" decoding="async" onerror="this.remove()"></div>
        <div class="cw-disc-scene-side">
          <button class="cw-disc-scene-title" type="button" ${attrs(seed)} aria-label="${esc(T("profile.hero.showDetails", { title: seed.title }))}">${logoHtml(seed)}<strong>${esc(seed.title)}</strong></button>
          ${groups.length > 1 ? `<div class="cw-disc-seeds" role="group" aria-label="${TH("profile.discover.because")}">${groups.map((group, index) => `<button type="button" data-disc-seed="${index}" aria-pressed="${index === at}" title="${esc(group.seed.title)}" aria-label="${esc(group.seed.title)}">${image(cover(group.seed, "w185"))}</button>`).join("")}</div>` : ""}
        </div>
        ${lane("is-covers", items.map((item) => coverCard(item)).join(""), "covers")}
      </div>`;
    }

    const stageItems = () => {
      const fresh = keep(state.picks?.new).filter((item) => item.backdrop && item.overview);
      const list = fresh.length ? fresh : keep(state.lists?.trending).filter((item) => item.backdrop && item.overview && !item.watched);
      return list.slice(0, STAGE_MAX);
    };

    function stageCopy(item) {
      const trending = !state.picks?.new?.length;
      const why = item.because ? T("profile.discover.becauseTitle", { title: item.because.title }) : T(trending ? "profile.overview.trendingTitle" : state.picks.personal ? "profile.discover.new" : "profile.discover.newReleases");
      const tip = (key) => `title="${TH(key)}" aria-label="${TH(key)}"`;
      return `<div class="cw-disc-stage-copy" ${attrs(item)}>
        <h2>${logoHtml(item)}<strong>${esc(item.title)}</strong></h2>
        <p class="cw-disc-stage-why">${esc(why)}</p>
        <p class="cw-disc-stage-meta">${[item.year, kindOf(item), ...(item.genres || []).slice(0, 2)].filter(Boolean).map((text) => `<span>${esc(text)}</span>`).join("")}${scoreHtml(item)}</p>
        <p class="cw-disc-stage-words">${esc(item.overview)}</p>
        <div class="cw-disc-stage-actions">
          ${deps.canAdd() ? `<button class="cw-disc-btn is-main" type="button" data-disc-add>${icon(item.listed ? "bookmark" : "bookmark_add")}<span>${TH(item.listed ? "library.actions.present.watchlist" : "profile.media.addWatchlist")}</span></button>` : ""}
          ${window.CW?.Trailer ? `<button class="cw-disc-btn" type="button" data-disc-trailer>${icon("play_arrow")}<span>${TH("profile.media.trailer")}</span></button>` : ""}
          <button class="cw-disc-btn" type="button" data-disc-details>${icon("info")}<span>${TH("profile.media.details")}</span></button>
          ${deps.viewingAs() ? "" : `<button class="cw-disc-btn is-icon" type="button" data-disc-hide ${tip("profile.discover.notInterested")}>${icon("thumb_down")}</button>`}
        </div>
      </div>`;
    }

    const stageImage = (item) => `<span><img src="${esc(deps.hero(mediaOf(item)))}" alt="" decoding="async" fetchpriority="high"></span>`;

    function stageArt(items) {
      const at = Math.min(state.stage, items.length - 1);
      return `<div class="cw-disc-stage${state.held ? " is-held" : ""}" data-disc-stage${items.length > 1 ? " data-no-swipe" : ""}>
        <div class="cw-disc-stage-art" aria-hidden="true">${stageImage(items[at])}</div>
        ${stageCopy(items[at])}
        ${items.length > 1 ? `<div class="cw-disc-stage-rail" role="group" aria-label="${TH("profile.discover.spotlight")}">${items.map((item, index) => `<button type="button" data-disc-pick="${index}" aria-pressed="${index === at}" title="${esc(item.title)}" aria-label="${esc(item.title)}">${image(cover(item, "w185"))}<i></i></button>`).join("")}</div>` : ""}
      </div>`;
    }

    function showStage(index, byUser = false) {
      const stage = host()?.querySelector("[data-disc-stage]");
      const items = stageItems();
      const item = items[index];
      if (!stage || !item) return;
      if (byUser) {
        state.held = true;
        stage.classList.add("is-held");
      }
      if (index === state.stage && byUser) return;
      state.stage = index;
      const art = stage.querySelector(".cw-disc-stage-art");
      art.insertAdjacentHTML("beforeend", stageImage(item));
      const next = art.lastElementChild;
      const old = [...art.children].filter((node) => node !== next);
      next.classList.add("is-coming");
      const settle = () => {
        if (!next.isConnected) return;
        next.classList.remove("is-coming");
        setTimeout(() => old.forEach((node) => node.remove()), calm.matches ? 0 : 800);
      };
      next.querySelector("img").decode().then(settle, settle);
      const copy = stage.querySelector(".cw-disc-stage-copy");
      deps.release(copy);
      copy.outerHTML = stageCopy(item);
      stage.querySelector(".cw-disc-stage-copy").classList.add("is-in");
      stage.querySelectorAll("[data-disc-pick]").forEach((button) => button.setAttribute("aria-pressed", String(Number(button.dataset.discPick) === index)));
    }

    const plain = (key, items) => lane("is-plain", items.map((item) => plainCard(item, { note: noteOf(key, item) })).join(""), "plain");
    const compact = (key, items) => `<div class="cw-disc-list" data-cards="compact">${items.slice(0, COMPACT_MAX).map((item, index) => rowCard(item, { note: noteOf(key, item), rank: key === "trending" ? index + 1 : 0 })).join("")}</div>`;
    const ART = {
      new: mosaic, trending: trendingArt, soon: soonArt,
      popular: (items) => lane("is-wide", items.map((item) => artCard(item)).join("")),
    };

    function itemsOf(key) {
      if (key === "spotlight") return stageItems();
      if (key === "linked") return seeds();
      if (key !== "new") return keep(state.lists?.[key]);
      const fresh = keep(state.picks?.new);
      const top = deps.off().includes("spotlight") ? [] : stageItems().map(tokenOf);
      const rest = fresh.filter((item) => !top.includes(tokenOf(item)));
      return rest.length >= MOSAIC_MIN ? rest : fresh;
    }

    function bodyHtml(key, style, items) {
      if (key === "spotlight") return stageArt(items);
      if (key !== "linked") return style === "artwork" ? ART[key](items) : style === "compact" ? compact(key, items) : plain(key, items);
      if (style === "artwork") return linkedArt(items);
      const group = items[Math.min(state.seed, items.length - 1)];
      return style === "compact" ? compact(key, group.items) : plain(key, group.items);
    }

    const waiting = (key) => (PERSONAL.has(key) ? !state.picks && !state.failed.picks : !state.lists && !state.failed.lists);
    const SKELETONS = { spotlight: 1, new: 11, linked: 1, trending: 10, popular: 6, soon: 8 };
    const skeletonHtml = (key, style) => (key === "spotlight" ? '<div class="cw-disc-stage cw-disc-skel"></div>'
      : style === "compact" ? `<div class="cw-disc-list">${deps.skeleton(6)}</div>`
        : key === "linked" && style === "artwork" ? '<div class="cw-disc-scene cw-disc-skel"></div>'
          : `<div class="cw-disc-wait" data-shape="${style === "artwork" ? key : "plain"}">${'<span class="cw-disc-skel"></span>'.repeat(style === "artwork" ? SKELETONS[key] : 5)}</div>`);

    function titleHtml(key) {
      if (key === "new") return TH(state.picks && !state.picks.personal ? "profile.discover.newReleases" : "profile.discover.new");
      if (key === "linked") {
        const groups = seeds();
        const group = groups[Math.min(state.seed, groups.length - 1)];
        return group && deps.style("linked") !== "artwork" ? TH("profile.discover.becauseTitle", { title: group.seed.title }) : TH("profile.discover.because");
      }
      return TH({ trending: "profile.overview.trendingTitle", popular: "profile.discover.popular", soon: "profile.discover.soon" }[key]);
    }

    function headHtml(key) {
      if (key === "spotlight") return "";
      const step = (way, symbol, text) => `<button type="button" class="cw-btn" data-disc-step="${way}" title="${TH(text)}" aria-label="${TH(text)}" disabled>${icon(symbol)}</button>`;
      return `<div class="cw-hub-section-head"><h2>${titleHtml(key)}</h2><span class="cw-hub-section-actions">${key === "linked" && deps.style(key) !== "artwork" && seeds().length > 1 ? `<button type="button" class="cw-btn" data-disc-next-seed title="${TH("common.gestures.next")}" aria-label="${TH("common.gestures.next")}">${icon("cached")}</button>` : ""}<span class="cw-disc-steps" data-disc-steps hidden>${step(-1, "chevron_left", "common.paging.previous")}${step(1, "chevron_right", "common.paging.next")}</span></span></div>`;
    }

    const seen = new IntersectionObserver((entries) => {
      for (const entry of entries) {
        if (!entry.isIntersecting) continue;
        seen.unobserve(entry.target);
        entry.target.dataset.near = "1";
        fill(entry.target);
      }
    }, { rootMargin: "400px 0px" });
    const onStage = new IntersectionObserver((entries) => {
      for (const entry of entries) entry.target.classList.toggle("is-away", entry.intersectionRatio < 0.35);
    }, { threshold: [0, 0.35, 0.7] });

    function syncSteps(section) {
      const steps = section.querySelector("[data-disc-steps]");
      const scroller = section.querySelector("[data-disc-lane]");
      const strip = section.querySelector("[data-disc-strip]");
      if (!steps) return;
      const room = scroller ? scroller.scrollWidth - scroller.clientWidth : 0;
      const [before, after] = strip ? [Number(strip.dataset.discStrip) > 0, Number(strip.dataset.discLeft) > 0] : [!!scroller && Math.abs(scroller.scrollLeft) > 4, !!scroller && Math.abs(scroller.scrollLeft) < room - 4];
      steps.hidden = strip ? !before && !after : room <= 4;
      const [previous, next] = steps.querySelectorAll("button");
      previous.disabled = !before;
      next.disabled = !after;
    }

    function fill(section, force = false) {
      const key = section.dataset.discRow;
      const style = section.dataset.style;
      const items = itemsOf(key);
      const signature = JSON.stringify([style, items, key === "linked" ? state.seed : key === "soon" ? [state.soon, deps.narrow.matches || stripCount(items)] : key === "spotlight" ? [state.picks?.personal, deps.canAdd()] : 0]);
      if (!force && section.__signature === signature) return;
      const body = section.querySelector("[data-disc-body]");
      const left = section.__signature ? body.querySelector("[data-disc-lane]")?.scrollLeft || 0 : 0;
      section.__signature = signature;
      deps.release(body);
      const stage = body.querySelector("[data-disc-stage]");
      if (stage) onStage.unobserve(stage);
      body.innerHTML = bodyHtml(key, style, items);
      const scroller = body.querySelector("[data-disc-lane]");
      if (scroller && left) scroller.scrollLeft = left;
      scroller?.addEventListener("scroll", () => syncSteps(section), { passive: true });
      if (body.querySelector("[data-disc-stage]")) onStage.observe(body.querySelector("[data-disc-stage]"));
      syncSteps(section);
    }

    function paint() {
      const root = host();
      if (!root || !active()) return;
      const off = deps.off();
      const keys = deps.order(ROWS).filter((key) => !off.includes(key) && (waiting(key) || itemsOf(key).length));
      const sections = new Map([...root.children].map((node) => [node.dataset.discRow, node]));
      for (const [key, node] of sections) {
        if (keys.includes(key)) continue;
        seen.unobserve(node);
        deps.release(node);
        node.remove();
      }
      let last = null;
      for (const key of keys) {
        const style = key === "spotlight" ? "artwork" : deps.style(key);
        let node = sections.get(key);
        if (!node) {
          node = document.createElement("section");
          node.className = "cw-disc-row";
          node.dataset.discRow = key;
          node.innerHTML = `${headHtml(key)}<div data-disc-body></div>`;
        }
        if (last ? last.nextElementSibling !== node : root.firstElementChild !== node) {
          if (last) last.after(node);
          else root.prepend(node);
        }
        last = node;
        const pending = waiting(key);
        const fresh = node.dataset.style !== style || node.dataset.pending !== String(pending);
        node.dataset.style = style;
        node.dataset.pending = String(pending);
        const title = node.querySelector("h2");
        if (key !== "spotlight" && title) {
          const head = headHtml(key);
          if (node.__head !== head) {
            node.querySelector(".cw-hub-section-head").outerHTML = head;
            node.__head = head;
          }
        }
        if (fresh) {
          node.__signature = "";
          deps.release(node.querySelector("[data-disc-body]"));
          node.querySelector("[data-disc-body]").innerHTML = skeletonHtml(key, style);
          node.querySelector("[data-disc-body]").inert = true;
        }
        if (pending) continue;
        node.querySelector("[data-disc-body]").inert = false;
        if (node.dataset.near) fill(node);
        else seen.observe(node);
        syncSteps(node);
      }
      panel().toggleAttribute("data-over", keys[0] === "spotlight");
      const none = panel().querySelector("[data-disc-none]");
      none.hidden = keys.length > 0;
      if (!keys.length) none.innerHTML = deps.empty(T(everything().length ? "profile.discover.nothing" : "profile.discover.unavailable"), "explore");
      paintHidden();
    }

    function paintHidden() {
      const button = panel()?.querySelector("[data-disc-hidden]");
      if (!button) return;
      button.hidden = !state.hidden || deps.viewingAs();
      button.querySelector("span:last-child").textContent = T("profile.discover.hiddenCount", { count: state.hidden });
    }

    function paintTypes() {
      const types = panel()?.querySelector("[data-disc-types]");
      if (types) types.innerHTML = TYPES.map(([value, symbol, text]) => `<button type="button" class="${value === state.type ? "active" : ""}" data-disc-type="${value}" aria-pressed="${value === state.type}">${icon(symbol)}<span>${TH(text)}</span></button>`).join("");
    }

    function paintRow() {
      const box = row();
      const block = box?.closest("[data-lay]");
      if (!block) return;
      const style = deps.rowStyle();
      const all = state.picks || state.failed.picks;
      const source = state.picks?.new?.length ? state.picks.new : (state.lists?.trending || []).filter((item) => !item.watched);
      const items = source.filter((item) => !state.gone.has(tokenOf(item)));
      const narrow = deps.narrow.matches;
      const list = items.slice(0, narrow && style !== "compact" ? PHONE_LANE : OVERVIEW_COUNTS[style]);
      const pending = !all || (!state.picks?.new?.length && !state.lists && !state.failed.lists);
      block.toggleAttribute("data-empty", !pending && !list.length);
      const heading = block.querySelector("[data-disc-heading]");
      if (heading) heading.textContent = T(!state.picks || state.picks.personal ? "profile.discover.new" : state.picks.new.length ? "profile.discover.newReleases" : "profile.overview.trendingTitle");
      const signature = JSON.stringify([style, narrow, pending, list]);
      if (box.__signature === signature) return;
      box.__signature = signature;
      deps.release(box);
      box.className = style === "compact" ? "cw-disc-list" : `cw-disc-front${narrow || style !== "artwork" ? " cw-disc-lane" : ""}${style === "default" ? " is-plain" : ""}`;
      box.dataset.cards = style === "default" ? "plain" : style;
      if (pending) box.innerHTML = style === "compact" ? deps.skeleton(4) : '<span class="cw-disc-skel"></span>'.repeat(style === "artwork" ? 5 : 4);
      else if (style === "artwork") box.innerHTML = list.map((item, index) => artCard(item, { shape: index || narrow ? "" : "big", size: index ? "w780" : "w1280", sub: index || narrow || !item.because ? metaHtml(item) : `<span>${esc(T("profile.discover.becauseTitle", { title: item.because.title }))}</span>` })).join("");
      else if (style === "posters") box.innerHTML = list.map((item) => coverCard(item)).join("");
      else box.innerHTML = list.map((item) => (style === "compact" ? rowCard(item) : plainCard(item))).join("");
    }

    const repaint = () => {
      paint();
      paintRow();
    };

    function read(name, path) {
      const scope = state.scope;
      const running = state.jobs.get(path);
      if (running) return running;
      const job = deps.api(path).then((data) => {
        if (scope !== state.scope) return;
        if (!data?.ok || data.available === false) throw new Error(data?.error || "");
        state.failed[name] = false;
        if (name === "lists") {
          state.lists = data;
          state.hidden = Number(data.hidden) || 0;
        } else {
          state.picks = data;
          if (data.stale) void read("picks", "/api/profile/discover/picks?refresh=1");
        }
        repaint();
      }).catch(() => {
        if (scope !== state.scope) return;
        state.failed[name] = true;
        repaint();
      }).finally(() => { if (state.jobs.get(path) === job) state.jobs.delete(path); });
      state.jobs.set(path, job);
      return job;
    }

    function checkScope() {
      const scope = deps.scope();
      if (scope === state.scope) return;
      Object.assign(state, { scope, lists: null, picks: null, failed: { lists: false, picks: false }, seed: 0, stage: 0, soon: 0, hidden: 0 });
      state.gone.clear();
      state.jobs.clear();
    }

    const readPicks = () => read("picks", "/api/profile/discover/picks");
    const readLists = () => read("lists", "/api/profile/discover");

    async function load() {
      checkScope();
      await state.sent;
      await Promise.all([readPicks(), readLists()]);
    }

    async function wireSwipe() {
      if (state.swipe || !deps.narrow.matches) return;
      state.swipe = true;
      const { wireStageSwipe } = await import(`/assets/js/downloads/swipe.js?v=${encodeURIComponent(window.APP_VERSION || "")}`);
      wireStageSwipe(host(), (way) => {
        const count = stageItems().length;
        if (count > 1) showStage((state.stage + way + count) % count, true);
      });
    }

    function open() {
      checkScope();
      void wireSwipe();
      paintTypes();
      paint();
      void load();
    }

    async function overview() {
      if (!row()) return;
      checkScope();
      paintRow();
      await state.sent;
      await readPicks();
      if (!state.picks?.new?.length) await readLists();
    }

    const everything = () => [...(state.picks?.new || []), ...(state.picks?.linked || []).flatMap((group) => group.items), ...["trending", "popular", "soon"].flatMap((key) => state.lists?.[key] || [])];
    const find = (token) => [...everything(), ...(state.picks?.linked || []).map((group) => group.seed)].find((item) => tokenOf(item) === token);
    const itemFrom = (node) => find(node?.closest("[data-disc]")?.dataset.disc || "");

    const send = (item, hidden) => {
      const job = state.sent.catch(() => {}).then(() => deps.post("/api/profile/discover/hidden", { type: item.type, tmdb: item.tmdb, title: item.title, year: item.year || 0, hidden }, { keepalive: true }));
      state.sent = job.catch(() => {});
      return job;
    };

    function hide(item) {
      if (!item) return;
      const token = tokenOf(item);
      const nodes = [...document.querySelectorAll(`:is(#profile-discover-rows,#profile-discover-row) article[data-disc="${CSS.escape(token)}"]`)];
      const focus = nodes.find((node) => node.contains(document.activeElement) && node.checkVisibility());
      const near = (focus?.nextElementSibling || focus?.previousElementSibling)?.dataset.disc;
      const where = focus?.closest("[data-disc-row]")?.dataset.discRow;
      const leave = () => {
        state.gone.set(token, item);
        state.hidden += 1;
        state.stage = Math.max(0, Math.min(state.stage, stageItems().length - 1));
        repaint();
        if (near) (where ? host()?.querySelector(`[data-disc-row="${where}"]`) : row())?.querySelector(`[data-disc="${CSS.escape(near)}"] button`)?.focus({ preventScroll: true });
      };
      if (calm.matches || !nodes.length) leave();
      else Promise.allSettled(nodes.map((node) => node.animate([{ opacity: 1, transform: "none" }, { opacity: 0, transform: "scale(.94)" }], { duration: 180, easing: "cubic-bezier(.2,.8,.2,1)", fill: "forwards" }).finished)).then(leave);
      const back = () => {
        if (!state.gone.delete(token)) return;
        state.hidden = Math.max(0, state.hidden - 1);
        repaint();
      };
      const undo = () => {
        back();
        send(item, false).then(() => (find(token) ? null : load()), () => deps.toast(T("common.status.failed"), true));
      };
      deps.toast(T("profile.discover.hiddenDone", { title: item.title }), false, { action: { label: T("common.actions.undo"), run: undo } });
      send(item, true).catch((error) => {
        back();
        deps.toast(error?.message || T("common.status.failed"), true);
      });
    }

    function openMenu(button) {
      const item = itemFrom(button);
      if (!item) return;
      const media = mediaOf(item);
      deps.openCardActions(button, [
        { label: T("profile.cards.viewDetails"), icon: "info", run: () => deps.openItem(media) },
        ...(window.CW?.Trailer ? [{ label: T("profile.media.trailer"), icon: "play_arrow", run: () => void trailer(item) }] : []),
        ...(deps.canAdd() && !item.listed ? [{ label: T("profile.media.addWatchlist"), icon: "bookmark_add", run: () => deps.add(media) }] : []),
        ...(deps.canAdd() ? deps.downloadEntry(media) : []),
        ...(deps.viewingAs() ? [] : [{ label: T("profile.discover.notInterested"), icon: "thumb_down", run: () => hide(item) }]),
      ], { title: item.title, subtitle: facts(item, 2).length ? [item.year, ...(item.genres || []).slice(0, 2)].filter(Boolean).join(" · ") : "" });
    }

    async function trailer(item) {
      const media = mediaOf(item);
      const meta = await window.CW?.Meta?.get?.(media, "detail");
      await window.CW.Trailer.openFor(media, meta);
    }

    async function openHidden() {
      const dialog = document.createElement("dialog");
      dialog.className = "cw-hub-tool-dialog cw-disc-dialog";
      dialog.setAttribute("aria-labelledby", "cw-disc-hidden-title");
      dialog.innerHTML = `<form method="dialog" class="cw-tool"><header class="cw-tool-head"><span class="cw-tool-icon">${icon("thumb_down")}</span><span class="cw-tool-titles"><h2 id="cw-disc-hidden-title" tabindex="-1">${TH("profile.discover.notInterested")}</h2></span><button class="cw-tool-close" value="cancel" aria-label="${TH("common.actions.close")}" title="${TH("common.actions.close")}">${icon("close")}</button></header><div class="cw-tool-body"><div class="cw-disc-hidden" data-cards="compact">${deps.skeleton(4)}</div></div></form>`;
      const list = dialog.querySelector(".cw-disc-hidden");
      let changed = false;
      let items = [];
      const draw = () => {
        list.innerHTML = items.length ? items.map((item) => `<div class="cw-disc-hidden-row"><span class="cw-ov-art">${image(cover(item, "w185"))}</span><span class="cw-ov-copy"><strong class="cw-ov-title">${esc(item.title)}</strong><small>${[item.year, kindOf(item)].filter(Boolean).map(esc).join(" · ")}</small></span><button type="button" class="cw-btn" data-disc-back="${esc(tokenOf(item))}">${icon("undo")}${TH("profile.discover.putBack")}</button></div>`).join("") : deps.empty(T("profile.discover.nothingHidden"), "thumb_down", true);
      };
      const settle = () => {
        state.hidden = items.length;
        draw();
        repaint();
      };
      list.addEventListener("click", (event) => {
        const token = event.target.closest("[data-disc-back]")?.dataset.discBack;
        const index = items.findIndex((entry) => tokenOf(entry) === token);
        if (index < 0) return;
        const item = items[index];
        items.splice(index, 1);
        state.gone.delete(token);
        changed = true;
        settle();
        (list.querySelectorAll("[data-disc-back]")[Math.min(index, items.length - 1)] || dialog.querySelector(".cw-tool-close")).focus();
        send(item, false).catch((error) => {
          items.splice(index, 0, item);
          state.gone.set(token, item);
          settle();
          deps.toast(error?.message || T("common.status.failed"), true);
        });
      });
      dialog.addEventListener("click", (event) => { if (event.target === dialog) dialog.close(); });
      dialog.addEventListener("close", () => {
        dialog.remove();
        panel()?.querySelector("[data-disc-hidden]:not([hidden])")?.focus({ preventScroll: true });
        if (changed) void load();
      });
      document.body.append(dialog);
      dialog.showModal();
      try {
        await state.sent;
        items = (await deps.api("/api/profile/discover/hidden")).items || [];
        draw();
      } catch (error) {
        list.innerHTML = deps.empty(error?.message || T("common.status.failed"), "error", true);
      }
    }

    function step(button) {
      const section = button.closest("[data-disc-row]");
      const way = Number(button.dataset.discStep);
      const scroller = section.querySelector("[data-disc-lane]");
      const strip = section.querySelector("[data-disc-strip]");
      if (strip) {
        const count = strip.children.length;
        state.soon = Math.max(0, Math.min(Number(strip.dataset.discStrip) + way * (count - 1), Number(strip.dataset.discStrip) + Number(strip.dataset.discLeft)));
        fill(section);
        section.querySelector("[data-disc-strip]").classList.add(way > 0 ? "is-next" : "is-previous");
      } else {
        const sign = getComputedStyle(scroller).direction === "rtl" ? -1 : 1;
        scroller?.scrollBy({ left: way * sign * scroller.clientWidth * 0.86, behavior: calm.matches ? "auto" : "smooth" });
      }
    }

    function spread(target) {
      const node = target?.closest?.(".cw-disc-strip>.cw-disc-panel");
      if (!node || node.classList.contains("is-on")) return;
      const wide = node.querySelector("img[data-src]");
      if (wide) {
        wide.src = wide.dataset.src;
        wide.removeAttribute("data-src");
      }
      for (const other of node.parentElement.children) other.classList.toggle("is-on", other === node);
    }

    function setSeed(index) {
      const groups = seeds();
      state.seed = (index + groups.length) % groups.length;
      const section = host().querySelector('[data-disc-row="linked"]');
      const focus = section.contains(document.activeElement);
      paint();
      const body = section.querySelector("[data-disc-body]");
      body.querySelector("[data-disc-lane]")?.scrollTo({ left: 0 });
      body.firstElementChild?.classList.add("is-in");
      if (focus) section.querySelector(`[data-disc-seed="${state.seed}"],[data-disc-next-seed]`)?.focus({ preventScroll: true });
    }

    function onClick(event) {
      const on = (selector) => event.target.closest?.(selector);
      const take = (run) => {
        event.preventDefault();
        event.stopPropagation();
        run();
      };
      const menu = on("[data-disc-menu]");
      if (menu) return take(() => openMenu(menu));
      const item = on(".cw-disc-stage-copy button") && itemFrom(event.target);
      if (item) {
        if (on("[data-disc-add]")) return take(() => deps.add(mediaOf(item)));
        if (on("[data-disc-trailer]")) return take(() => void trailer(item));
        if (on("[data-disc-hide]")) return take(() => hide(item));
      }
      if (on(".cw-disc-stage-copy") && !on("[data-disc-details],.cw-disc-stage-copy h2")) return event.stopPropagation();
      const pick = on("[data-disc-pick]");
      if (pick) return take(() => showStage(Number(pick.dataset.discPick), true));
      const seed = on("[data-disc-seed]");
      if (seed) return take(() => setSeed(Number(seed.dataset.discSeed)));
      if (on("[data-disc-next-seed]")) return take(() => setSeed(state.seed + 1));
      const arrow = on("[data-disc-step]");
      if (arrow) return take(() => step(arrow));
      const type = on("[data-disc-type]");
      if (type) {
        return take(() => {
          Object.assign(state, { type: type.dataset.discType, stage: 0, seed: 0, soon: 0 });
          paintTypes();
          paint();
          host().querySelectorAll("[data-disc-lane]").forEach((node) => { node.scrollLeft = 0; });
          panel().querySelector(`[data-disc-type="${state.type}"]`)?.focus({ preventScroll: true });
        });
      }
      if (on("[data-disc-hidden]")) return take(() => void openHidden());
    }

    function wire() {
      panel()?.addEventListener("click", onClick);
      row()?.addEventListener("click", onClick);
      panel()?.addEventListener("pointerover", (event) => { if (event.pointerType === "mouse") spread(event.target); });
      panel()?.addEventListener("focusin", (event) => { if (event.target.matches?.(":focus-visible")) spread(event.target); });
      panel()?.addEventListener("animationend", (event) => {
        if (event.animationName !== "cw-disc-run" || state.held) return;
        showStage((state.stage + 1) % stageItems().length);
      });
      let width = 0;
      if (host()) new ResizeObserver(([entry]) => {
        const next = Math.round(entry.contentRect.width);
        if (!next || next === width) return;
        width = next;
        host().querySelectorAll('[data-disc-row="soon"][data-near]').forEach((node) => { if (!waiting("soon")) fill(node); });
        host().querySelectorAll("[data-disc-row]").forEach(syncSteps);
      }).observe(host());
      deps.narrow.addEventListener("change", repaint);
      window.addEventListener("cw:layout-changed", repaint);
    }

    return { wire, open, refresh: load, overview };
  }

  (window.CW ||= {}).HubDiscover = { create };
})();
