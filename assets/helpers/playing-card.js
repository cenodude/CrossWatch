/* assets/helpers/playing-card.js */
/* Shared Playing Card renderer: one card, per-variant regions */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const PLACEHOLDER_POSTER = "/assets/img/placeholder_poster.svg?v=2";
  const TEMPLATE = `
    <div class="pc-inner">
      <a class="pc-poster-link" target="_blank" rel="noopener noreferrer">
        <img class="pc-poster" src="${PLACEHOLDER_POSTER}" alt="">
      </a>
      <div class="pc-body">
        <div class="pc-title-row">
          <div class="pc-title">${TH("library.card.nowPlaying")}</div>
          <div class="pc-title-actions">
            <div class="pc-nav" hidden>
              <button class="pc-nav-btn pc-prev" type="button" aria-label="${TH("library.card.prev")}"><span class="material-symbols-rounded">chevron_left</span></button>
              <span class="pc-nav-count">1 / 1</span>
              <button class="pc-nav-btn pc-next" type="button" aria-label="${TH("library.card.next")}"><span class="material-symbols-rounded">chevron_right</span></button>
            </div>
          </div>
        </div>
        <div class="pc-meta"></div>
        <div class="pc-overview-wrap">
          <div class="pc-overview"></div>
          <button class="pc-overview-more" type="button" aria-expanded="false" hidden>${TH("library.card.more")}</button>
        </div>
      </div>
      <div class="pc-stats">
        <div class="pc-progress-wrap">
          <div class="pc-progress-labels">
            <span class="pc-progress-pct"></span>
            <span class="pc-progress-end">
              <span class="pc-progress-time"></span>
              <button class="pc-close" type="button" title="${TH("library.card.minimize")}" aria-label="${TH("library.card.minimizeCard")}"><span class="material-symbols-rounded" aria-hidden="true">minimize</span></button>
            </span>
          </div>
          <div class="pc-progress-bg"><div class="pc-progress"></div></div>
        </div>
        <div class="pc-stats-bottom">
          <div class="pc-info-block pc-information-block">
            <div class="pc-info-label">${TH("library.card.information")}</div>
            <div class="pc-information-rows"></div>
          </div>
          <div class="pc-rating-stack">
            <div class="pc-info-block pc-rating-block">
              <div class="pc-info-label">${TH("library.card.tmdbRating")}</div>
              <div class="pc-info-value"><span class="material-symbols-rounded pc-info-icon" aria-hidden="true">star</span><span class="pc-rating">--</span></div>
              <div class="pc-rating-votes pc-info-note">${TH("library.card.ratingUnavailable")}</div>
            </div>
            <div class="pc-status-head"><span class="material-symbols-rounded pc-status-icon" aria-hidden="true">play_arrow</span><div class="pc-status">${TH("library.card.nowPlaying")}</div></div>
            <div class="pc-sources"></div>
          </div>
        </div>
        <div class="pc-actions">
          <div class="pc-links"></div>
          <button class="pc-trailer" type="button">${TH("library.card.trailer")}</button>
        </div>
      </div>
    </div>
`;

  const SCROBBLE_TEMPLATE = `
    <div class="pc-inner">
      <a class="pc-poster-link" target="_blank" rel="noopener noreferrer">
        <img class="pc-poster" src="${PLACEHOLDER_POSTER}" alt="">
        <div class="pc-title">${TH("library.card.nowPlaying")}</div>
      </a>
      <div class="pc-body">
        <div class="pc-head">
          <div class="pc-state"><div class="pc-status"></div><span class="pc-mobile-route"></span><button class="pc-route-line" type="button" aria-expanded="false" aria-haspopup="dialog" hidden><span class="pc-route-line-text"></span><span class="pc-route-line-more"></span></button></div>
          <div class="pc-title-actions">
            <div class="pc-nav" hidden>
              <button class="pc-nav-btn pc-prev" type="button" aria-label="${TH("library.card.prev")}"><span class="material-symbols-rounded" aria-hidden="true">chevron_left</span></button>
              <span class="pc-nav-count">1 / 1</span><span class="pc-nav-label">streams</span>
              <button class="pc-nav-btn pc-next" type="button" aria-label="${TH("library.card.next")}"><span class="material-symbols-rounded" aria-hidden="true">chevron_right</span></button>
            </div>
            <button class="pc-close" type="button" aria-label="${TH("library.card.minimizeCard")}"><span class="material-symbols-rounded" aria-hidden="true">remove</span></button>
          </div>
        </div>
        <div class="pc-routes"><div class="pc-route-list"></div><button class="pc-route-toggle" type="button" aria-expanded="false" aria-haspopup="dialog"></button></div>
        <button class="pc-mobile-toggle" type="button" aria-expanded="false"><span class="pc-mobile-title"></span><img class="pc-mobile-logo" alt="" decoding="async" hidden></button>
        <div class="pc-summary"><div class="pc-show-title"><span class="pc-show-title-text"></span><img class="pc-show-logo" alt="" decoding="async" hidden></div><div class="pc-heading"></div><div class="pc-meta"></div><div class="pc-mobile-rating"><span class="material-symbols-rounded" aria-hidden="true">star</span><span class="pc-mobile-score"></span></div></div>
        <div class="pc-genres"></div>
        <div class="pc-overview-wrap"><div class="pc-overview"></div><button class="pc-overview-more" type="button" aria-expanded="false" hidden>${TH("library.card.more")}</button></div>
        <div class="pc-stats-bottom">
          <div class="pc-info-block pc-rating-block"><div class="pc-info-label">TMDB rating</div><div class="pc-info-value"><span class="material-symbols-rounded pc-info-icon" aria-hidden="true">star</span><span class="pc-rating">--</span><span class="pc-rating-scale">/ 10</span></div><div class="pc-rating-votes pc-info-note"></div></div>
          <div class="pc-info-block pc-information-block"><div class="pc-information-rows"></div></div>
        </div>
        <div class="pc-transport"><div class="pc-status-ring"><span class="material-symbols-rounded pc-status-icon" aria-hidden="true">play_arrow</span></div><div class="pc-progress-wrap"><div class="pc-progress-labels"><span class="pc-progress-pct"></span><span class="pc-progress-time"></span><span class="pc-mobile-time"></span></div><div class="pc-progress-bg" role="progressbar" aria-label="${TH("library.card.progress")}" aria-valuemin="0" aria-valuemax="100"><div class="pc-progress"></div></div></div></div>
        <button class="pc-mobile-collapse" type="button">${TH("library.card.showLess")}<span class="material-symbols-rounded" aria-hidden="true">expand_less</span></button>
        <div class="pc-actions" hidden><div class="pc-sources"></div><div class="pc-links"></div><button class="pc-trailer" type="button">${TH("library.card.trailer")}</button></div>
      </div>
    </div>
    <div class="pc-route-menu" role="dialog" aria-label="${TH("library.card.routesMenu")}" hidden><div class="pc-route-menu-head"><span>${TH("library.card.routesMenu")}</span><button class="pc-route-menu-close" type="button" aria-label="${TH("library.card.closeRoutes")}"><span class="material-symbols-rounded" aria-hidden="true">close</span></button></div><div class="pc-route-options"></div></div>
  `;


  const runtimeLabel = (mins) => {
    const m = Number(mins) || 0;
    if (!m) return "";
    const h = Math.floor(m / 60);
    const mm = m % 60;
    return h ? `${h}h ${mm ? `${mm}m` : ""}` : `${mm}m`;
  };

  const formatTime = (ms) => {
    const totalMs = Number(ms) || 0;
    if (!totalMs) return "";
    const totalSec = Math.floor(totalMs / 1000);
    const h = Math.floor(totalSec / 3600);
    const m = Math.floor((totalSec % 3600) / 60);
    const s = totalSec % 60;
    return h > 0 ? `${h}:${String(m).padStart(2, "0")}:${String(s).padStart(2, "0")}` : `${m}:${String(s).padStart(2, "0")}`;
  };

  const formatDateLabel = (raw) => {
    const value = String(raw || "").trim().split("T")[0];
    const match = value.match(/^(\d{4})-(\d{2})-(\d{2})$/);
    if (!match) return value;
    const date = new Date(Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3])));
    return date.toLocaleDateString((window.CW?.I18n || window.__cwI18n)?.locale, { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" });
  };

  const genreLabel = (meta, det) => {
    const raw = meta?.genres || det?.genres || [];
    return (Array.isArray(raw) ? raw : [])
      .map((genre) => (typeof genre === "string" ? genre : genre?.name))
      .map((genre) => String(genre || "").trim())
      .filter(Boolean)
      .join(", ") || T("library.card.genres");
  };

  const nextEpisodeLabels = (nextEpisode) => {
    if (!nextEpisode || typeof nextEpisode !== "object") return [T("library.card.noUpcoming"), ""];
    const season = Number(nextEpisode.season_number);
    const episode = Number(nextEpisode.episode_number);
    const code = Number.isInteger(season) && Number.isInteger(episode)
      ? `S${String(season).padStart(2, "0")}E${String(episode).padStart(2, "0")}`
      : T("library.card.nextEpisode");
    const airDate = String(nextEpisode.air_date || "").trim();
    let timing = "";
    const match = airDate.match(/^(\d{4})-(\d{2})-(\d{2})$/);
    if (match) {
      const target = Date.UTC(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
      const now = new Date();
      const today = Date.UTC(now.getFullYear(), now.getMonth(), now.getDate());
      const days = Math.round((target - today) / 86400000);
      timing = days === 0 ? T("library.card.airsToday") : days === 1 ? T("library.card.airsTomorrow") : days > 1 ? T("library.card.airsIn", {count: days}) : T("library.card.previouslyAired");
    }
    return [[code, timing].filter(Boolean).join(" · "), formatDateLabel(airDate)];
  };

  function informationFor(meta, isMovie) {
    const det = meta?.detail || {};
    const rows = [{ icon: "sell", main: genreLabel(meta, det) }];
    if (isMovie) {
      const releaseRaw = meta?.release?.date || det.release_date || "";
      const runtime = meta?.runtime_minutes ?? det.runtime_minutes ?? meta?.runtime ?? det.runtime;
      rows.push({ icon: "calendar_month", main: formatDateLabel(releaseRaw) || T("library.card.release") });
      rows.push({ icon: "schedule", main: runtimeLabel(runtime) || T("library.card.runtime") });
      return rows;
    }
    rows.push({ icon: "tv", main: String(det.status || T("library.card.status")) });
    const seasons = Number(det.number_of_seasons);
    const episodes = Number(det.number_of_episodes);
    const totals = [
      Number.isFinite(seasons) && seasons > 0 ? T("library.card.seasons", {count: seasons}) : "",
      Number.isFinite(episodes) && episodes > 0 ? T("library.card.episodes", {count: episodes}) : "",
    ].filter(Boolean).join(" · ") || T("library.card.totals");
    rows.push({ icon: "layers", main: totals });
    const [nextMain, nextSub] = nextEpisodeLabels(det.next_episode_to_air);
    rows.push({ icon: "arrow_forward", main: nextMain, sub: nextSub });
    return rows;
  }

  function informationRow(icon, main, sub = "") {
    const row = document.createElement("div");
    row.className = "pc-information-row";
    const iconEl = document.createElement("span");
    iconEl.className = "material-symbols-rounded pc-information-row-icon";
    iconEl.setAttribute("aria-hidden", "true");
    iconEl.textContent = icon;
    const copy = document.createElement("span");
    copy.className = "pc-information-copy";
    const mainEl = document.createElement("span");
    mainEl.className = "pc-information-main";
    mainEl.textContent = main;
    mainEl.title = main;
    copy.appendChild(mainEl);
    if (sub) {
      const subEl = document.createElement("span");
      subEl.className = "pc-information-sub";
      subEl.textContent = sub;
      copy.appendChild(subEl);
    }
    row.append(iconEl, copy);
    return row;
  }

  function mount(options = {}) {
    const variant = options.variant === "watchlist" ? "watchlist" : "scrobble";
    const el = document.createElement("div");
    if (options.id) el.id = options.id;
    el.className = `cw-pc cw-pc-${variant}${variant === "scrobble" ? " cw-page-playing" : ""}`;
    el.setAttribute("aria-live", "polite");
    if (options.label) el.setAttribute("aria-label", options.label);
    if (options.tabScope) el.dataset.tabScope = options.tabScope;
    if (options.width) el.style.setProperty("--pc-width", options.width);
    el.innerHTML = variant === "scrobble" ? SCROBBLE_TEMPLATE : TEMPLATE;
    document.body.appendChild(el);

    const q = (sel) => el.querySelector(sel);
    const els = {
      poster: q(".pc-poster"),
      posterLink: q(".pc-poster-link"),
      title: q(".pc-title"),
      meta: q(".pc-meta"),
      overview: q(".pc-overview"),
      overviewWrap: q(".pc-overview-wrap"),
      overviewMore: q(".pc-overview-more"),
      progress: q(".pc-progress"),
      progressPct: q(".pc-progress-pct"),
      progressTime: q(".pc-progress-time"),
      informationBlock: q(".pc-information-block"),
      informationRows: q(".pc-information-rows"),
      ratingBlock: q(".pc-rating-block"),
      rating: q(".pc-rating"),
      ratingVotes: q(".pc-rating-votes"),
      status: q(".pc-status"),
      statusIcon: q(".pc-status-icon"),
      nav: q(".pc-nav"),
      navCount: q(".pc-nav-count"),
      prev: q(".pc-prev"),
      next: q(".pc-next"),
      trailer: q(".pc-trailer"),
      sources: q(".pc-sources"),
      links: q(".pc-links"),
    };

    const cinematic = variant === "scrobble";
    const mobileToggle = q(".pc-mobile-toggle");
    const setMobileExpanded = (expanded) => {
      el.classList.toggle("pc-mobile-expanded", expanded);
      mobileToggle?.setAttribute("aria-expanded", String(expanded));
      if (expanded) updateOverviewMore();
      else closeRoutes();
    };
    mobileToggle?.addEventListener("click", () => setMobileExpanded(!el.classList.contains("pc-mobile-expanded")));
    q(".pc-mobile-collapse")?.addEventListener("click", () => {
      setMobileExpanded(false);
      mobileToggle.focus();
    });
    let openMedia = null;
    if (cinematic) {
      el.addEventListener("click", (event) => {
        if (event.target.closest("button,input,select,textarea,a[href],.pc-routes,.pc-route-menu")) return;
        if (window.matchMedia("(max-width:760px)").matches && !event.target.closest(".pc-poster-link")) {
          setMobileExpanded(!el.classList.contains("pc-mobile-expanded"));
          return;
        }
        if (!openMedia) return;
        event.preventDefault();
        openMedia();
      });
      for (const target of [els.posterLink]) {
        target.addEventListener("keydown", (event) => {
          if (!openMedia || !["Enter", " "].includes(event.key)) return;
          event.preventDefault();
          openMedia();
        });
      }
    }
    let routeSignature = "";
    let routeItems = [];
    let selectedRoute = "";
    let streamKey = "";
    const menu = q(".pc-route-menu");
    const routeToggle = q(".pc-route-toggle");
    const routeLine = q(".pc-route-line");
    const routeOpeners = [routeToggle, routeLine].filter(Boolean);
    const closeRoutes = (focus = false) => {
      if (!menu) return;
      menu.hidden = true;
      routeOpeners.forEach(node => node.setAttribute("aria-expanded", "false"));
      if (focus) (routeLine?.getClientRects().length ? routeLine : routeToggle).focus();
    };
    const routeNode = (route, choice = false) => {
      const node = document.createElement("button");
      node.className = "pc-route";
      node.dataset.kind = route.kind;
      node.classList.toggle("is-selected", route.id === selectedRoute);
      const label = route.kind === "webhook" ? T("library.card.webhook") : T("library.card.watcher");
      const symbol = document.createElement("span");
      symbol.className = "material-symbols-rounded pc-route-symbol";
      symbol.setAttribute("aria-hidden", "true");
      symbol.textContent = route.kind === "webhook" ? "webhook" : "sensors";
      const copy = document.createElement("span");
      copy.className = "pc-route-copy";
      const title = document.createElement("span");
      title.className = "pc-route-title";
      const kind = document.createElement("span");
      kind.className = "pc-route-kind";
      kind.textContent = label;
      const endpoints = document.createElement("span");
      endpoints.textContent = route.destination ? `${route.source} → ${route.destination}` : route.source;
      title.append(kind, endpoints);
      const account = document.createElement("span");
      account.className = "pc-route-account";
      account.textContent = route.destination ? `${route.sourceLabel} → ${route.destinationLabel}` : `${route.sourceLabel} · Destination unavailable`;
      node.title = `${label}: ${endpoints.textContent}\n${account.textContent}`;
      copy.append(title, account);
      if (choice && route.mediaLabel) {
        const media = document.createElement("span");
        media.className = "pc-route-account";
        media.textContent = route.mediaLabel;
        copy.append(media);
      }
      node.append(symbol, copy);
      node.type = "button";
      node.setAttribute("aria-pressed", String(route.id === selectedRoute));
      node.addEventListener("click", () => {
        selectedRoute = route.id;
        drawRoutes();
        closeRoutes(choice);
        options.onRouteSelect?.(route);
        if (!choice) q(".pc-route-list .is-selected")?.focus();
      });
      return node;
    };
    const drawRoutes = () => {
      if (!cinematic) return;
      const ordered = [...routeItems].sort((a, b) => Number(b.id === selectedRoute) - Number(a.id === selectedRoute));
      const active = ordered[0];
      const mobileRoute = q(".pc-mobile-route");
      mobileRoute.textContent = active ? (active.destination ? `${active.source} → ${active.destination}` : active.source) : "";
      mobileRoute.title = mobileRoute.textContent;
      if (routeLine) {
        const sameSource = active ? ordered.filter(route => route.source === active.source && route.streamKey === active.streamKey && route.destination) : [];
        const names = [...new Set(sameSource.map(route => route.destination))].slice(0, 2);
        const shown = sameSource.filter(route => names.includes(route.destination)).length || (active ? 1 : 0);
        const extra = Math.max(0, routeItems.length - shown);
        const text = active ? (names.length ? `${active.source} → ${names.join(", ")}` : active.source) : "";
        routeLine.querySelector(".pc-route-line-text").textContent = text;
        routeLine.querySelector(".pc-route-line-more").textContent = extra ? `+${extra}` : "";
        routeLine.title = text;
        routeLine.setAttribute("aria-label", T("library.card.showAllRoutes", {count: routeItems.length}));
        routeLine.hidden = !active;
      }
      q(".pc-route-list").replaceChildren(...ordered.slice(0, 2).map(route => routeNode(route)));
      q(".pc-route-options").replaceChildren(...routeItems.map(route => routeNode(route, true)));
      const count = (visible, cls) => {
        const span = document.createElement("span");
        const extra = Math.max(0, routeItems.length - visible);
        span.className = cls;
        span.textContent = `+${T("library.card.routes", {count: extra})}`;
        return span;
      };
      routeToggle.replaceChildren(count(1, "pc-route-count-mobile"), count(2, "pc-route-count-desktop"));
      routeToggle.setAttribute("aria-label", T("library.card.showAllRoutes", {count: routeItems.length}));
      routeToggle.hidden = routeItems.length <= 1;
      el.classList.toggle("pc-many-routes", routeItems.length > 2);
    };
    const setRoutes = (routes, key, selectedId) => {
      if (!cinematic) return;
      const changedStream = streamKey !== key;
      const signature = JSON.stringify(routes || []);
      if (signature === routeSignature && !changedStream && (!selectedId || selectedId === selectedRoute)) return;
      streamKey = key;
      routeSignature = signature;
      routeItems = Array.isArray(routes) ? routes : [];
      if (selectedId && routeItems.some(route => route.id === selectedId)) selectedRoute = selectedId;
      else if (changedStream || !routeItems.some(route => route.id === selectedRoute)) selectedRoute = routeItems[0]?.id || "";
      closeRoutes();
      drawRoutes();
    };
    routeOpeners.forEach(opener => opener.addEventListener("click", () => {
      menu.hidden = !menu.hidden;
      opener.setAttribute("aria-expanded", String(!menu.hidden));
      if (!menu.hidden) menu.querySelector(".pc-route.is-selected")?.focus();
    }));
    q(".pc-route-menu-close")?.addEventListener("click", () => closeRoutes(true));
    el.addEventListener("keydown", event => {
      if (!menu || menu.hidden) return;
      if (event.key === "Escape") { event.stopPropagation(); closeRoutes(true); }
      if (event.key === "Tab") {
        const buttons = [...menu.querySelectorAll("button")];
        const first = buttons[0], last = buttons.at(-1);
        if (event.shiftKey && document.activeElement === first) { event.preventDefault(); last.focus(); }
        else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); first.focus(); }
      }
    });
    const outsideRoutes = event => { if (menu && !menu.hidden && !menu.contains(event.target) && !routeOpeners.some(node => node.contains(event.target))) closeRoutes(); };
    if (cinematic) document.addEventListener("pointerdown", outsideRoutes);

    const failedPosterSrcs = new Set();
    let currentPosterSrc = PLACEHOLDER_POSTER;
    let currentBackdropValue = "";

    const setPosterSrc = (value) => {
      const raw = String(value || PLACEHOLDER_POSTER).trim() || PLACEHOLDER_POSTER;
      const next = failedPosterSrcs.has(raw) ? PLACEHOLDER_POSTER : raw;
      if (currentPosterSrc === next) return;
      currentPosterSrc = next;
      els.poster.onerror = () => {
        if (currentPosterSrc !== PLACEHOLDER_POSTER) failedPosterSrcs.add(currentPosterSrc);
        currentPosterSrc = PLACEHOLDER_POSTER;
        els.poster.onerror = null;
        els.poster.src = PLACEHOLDER_POSTER;
      };
      els.poster.src = next;
    };

    const setBackdrop = (value) => {
      const raw = String(value || "").trim();
      const next = raw ? `url("${raw}")` : "none";
      if (currentBackdropValue === next) return;
      currentBackdropValue = next;
      el.style.setProperty("--pc-backdrop", next);
    };

    let overviewFrame = 0;
    const updateOverviewMore = () => {
      if (overviewFrame) cancelAnimationFrame(overviewFrame);
      overviewFrame = requestAnimationFrame(() => {
        overviewFrame = 0;
        if (els.overviewWrap.classList.contains("is-expanded")) return;
        const hasOverflow = !!els.overview.textContent.trim() && els.overview.scrollHeight > els.overview.clientHeight + 1;
        els.overviewWrap.classList.toggle("has-overflow", hasOverflow);
        els.overviewMore.hidden = !hasOverflow;
      });
    };

    els.overviewMore.addEventListener("click", () => {
      const expanded = els.overviewWrap.classList.toggle("is-expanded");
      els.overview.scrollTop = 0;
      els.overviewMore.textContent = expanded ? T("library.card.less") : T("library.card.more");
      els.overviewMore.setAttribute("aria-expanded", expanded ? "true" : "false");
      if (!expanded) updateOverviewMore();
    });

    el.querySelectorAll(".pc-close").forEach((btn) => {
      btn.addEventListener("click", () => options.onClose?.(), true);
    });
    els.prev?.addEventListener("click", () => options.onPrev?.(), true);
    els.next?.addEventListener("click", () => options.onNext?.(), true);
    els.trailer?.addEventListener("click", () => options.onTrailer?.(), true);

    const setOverview = (value) => {
      els.overviewWrap.classList.remove("is-expanded");
      els.overview.scrollTop = 0;
      els.overview.textContent = String(value || "");
      els.overviewMore.textContent = T("library.card.more");
      els.overviewMore.setAttribute("aria-expanded", "false");
      els.overviewMore.hidden = true;
      updateOverviewMore();
    };

    const setChips = (chips) => {
      els.meta.replaceChildren();
      for (const chip of chips || []) {
        const text = String(chip?.text ?? chip ?? "").trim();
        if (!text) continue;
        const span = document.createElement("span");
        span.className = "pc-chip";
        if (chip?.cls) span.classList.add(chip.cls);
        span.textContent = text;
        els.meta.appendChild(span);
      }
    };

    const setRating = (rawRating, rawVotes) => {
      const rating = Number(rawRating);
      const available = Number.isFinite(rating) && rating >= 1 && rating <= 10;
      els.ratingBlock.classList.toggle("rating-low", available && rating < 5);
      els.ratingBlock.classList.toggle("rating-mid", available && rating >= 5 && rating < 7);
      els.ratingBlock.classList.toggle("rating-high", available && rating >= 7);
      els.rating.textContent = available ? rating.toFixed(1) : "--";
      if (cinematic) {
        q(".pc-mobile-score").textContent = els.rating.textContent;
        q(".pc-mobile-rating").setAttribute("aria-label", available ? T("library.card.ratingOf", {rating: rating.toFixed(1)}) : T("library.card.ratingUnavailableLabel"));
      }
      const votes = Number(rawVotes);
      els.ratingVotes.textContent = !available
        ? T("library.card.ratingUnavailable")
        : Number.isFinite(votes) && votes > 0
          ? T("library.card.votes", {count: votes, n: votes.toLocaleString((window.CW?.I18n || window.__cwI18n)?.locale, { notation: "compact", maximumFractionDigits: 1 })})
          : "0 votes";
    };

    const setPosterLink = (href, title = "") => {
      if (cinematic) {
        els.posterLink.removeAttribute("href");
        els.posterLink.removeAttribute("target");
        els.posterLink.removeAttribute("rel");
        for (const target of [els.posterLink]) {
          target.setAttribute("role", "button");
          target.tabIndex = openMedia ? 0 : -1;
          target.setAttribute("aria-disabled", String(!openMedia));
          target.setAttribute("aria-label", T("library.card.openCard", {title: title || T("library.card.titleWord")}));
          target.title = T("library.card.openCard", {title: title || T("library.card.titleWord")});
        }
        return;
      }
      if (!href) {
        els.posterLink.removeAttribute("href");
        els.posterLink.removeAttribute("aria-label");
        els.posterLink.removeAttribute("title");
        els.posterLink.setAttribute("aria-disabled", "true");
        return;
      }
      els.posterLink.href = href;
      els.posterLink.setAttribute("aria-label", T("library.card.openTmdb", {title: title || T("library.card.titleWord")}));
      els.posterLink.title = T("library.card.openTmdb", {title: title || T("library.card.titleWord")});
      els.posterLink.removeAttribute("aria-disabled");
    };

    const setInformation = (rows, isMovie) => {
      els.informationBlock.classList.toggle("is-series", isMovie === false);
      if (cinematic) {
        const items = Array.isArray(rows) ? rows : [];
        const genres = items.find(row => row.icon === "sell")?.main || "";
        q(".pc-genres").textContent = genres;
        els.informationRows.replaceChildren(...items.filter(row => row.icon !== "sell" && row.icon !== "arrow_forward").map(row => informationRow(row.icon, row.main, row.sub || "")));
        return;
      }
      if (rows === "loading") {
        els.informationRows.replaceChildren(informationRow("hourglass_empty", T("library.card.loadingInfo")));
        return;
      }
      els.informationRows.replaceChildren(
        ...(Array.isArray(rows) ? rows : []).map((r) => informationRow(r.icon, r.main, r.sub || ""))
      );
    };

    const setSources = (sources) => {
      els.sources.replaceChildren();
      for (const source of sources || []) {
        const span = document.createElement("span");
        span.className = "pc-source";
        if (source?.label) span.title = source.label;
        if (source?.logo) {
          const img = document.createElement("img");
          img.src = source.logo;
          img.alt = T("editor.sendModal.logo", {name: source.label || ""});
          span.appendChild(img);
        } else {
          const text = document.createElement("span");
          text.className = "pc-source-text";
          text.textContent = String(source?.short || source?.label || "").slice(0, 4);
          span.appendChild(text);
        }
        els.sources.appendChild(span);
      }
    };

    const setLinks = (links) => {
      els.links.replaceChildren();
      for (const link of links || []) {
        if (!link?.href) continue;
        const a = document.createElement("a");
        a.className = "pc-link";
        a.href = link.href;
        a.target = "_blank";
        a.rel = "noopener noreferrer";
        a.textContent = link.text || T("library.card.open");
        els.links.appendChild(a);
      }
    };

    const setProgress = (progress) => {
      const pct = Math.max(0, Math.min(100, Number(progress?.pct) || 0));
      els.progress.style.width = `${pct}%`;
      if (cinematic) {
        el.style.setProperty("--pc-progress", `${pct}%`);
        q(".pc-progress-bg").setAttribute("aria-valuenow", String(Math.round(pct)));
      }
      els.progressPct.textContent = progress ? `${Math.round(pct)}% watched` : "";
      els.progressTime.textContent = progress?.remaining || "";
      if (cinematic) q(".pc-mobile-time").textContent = progress?.elapsedTotal || progress?.remaining || "";
    };

    const setNav = (nav) => {
      const total = Number(nav?.total) || 0;
      els.nav.hidden = total <= 1;
      els.navCount.textContent = total > 0 ? `${(Number(nav?.index) || 0) + 1} / ${total}` : "0 / 0";
      els.prev.disabled = total <= 1;
      els.next.disabled = total <= 1;
    };

    function setTitleLogo(text, logo, title, url) {
      text.textContent = title;
      logo.alt = title;
      if ((logo.dataset.src || "") === url) return;
      logo.dataset.src = url;
      logo.onload = logo.onerror = null;
      logo.hidden = true;
      text.hidden = false;
      if (!url) { logo.removeAttribute("src"); return; }
      logo.onload = () => { if (logo.dataset.src === url) { logo.hidden = false; text.hidden = true; } };
      logo.onerror = () => { if (logo.dataset.src === url) { logo.hidden = true; text.hidden = false; } };
      logo.src = url;
    }

    function render(model) {
      if (!model) return;
      openMedia = typeof model.onOpen === "function" ? model.onOpen : null;
      els.title.textContent = !cinematic && model.year ? `${model.title} ${model.year}` : (model.title || "");
      if (cinematic) {
        setTitleLogo(q(".pc-mobile-title"), q(".pc-mobile-logo"), model.title || T("library.card.nowPlaying"), model.logo || "");
        setTitleLogo(q(".pc-show-title-text"), q(".pc-show-logo"), model.title || "", model.logo || "");
        q(".pc-heading").textContent = model.heading || "";
        setRoutes(model.routes, model.key || model.title, model.selectedRouteId);
      }
      setChips(model.chips);
      setOverview(model.overview || "");
      setPosterSrc(model.poster || PLACEHOLDER_POSTER);
      els.poster.alt = model.title || T("library.card.poster");
      setPosterLink(model.posterHref || "", model.title);
      setBackdrop(model.backdrop);
      setInformation(model.information, model.isMovie);
      setRating(model.rating?.value, model.rating?.votes);
      setProgress(model.progress);
      setNav(model.nav);
      setSources(model.sources);
      setLinks(model.links);
      if (model.status) {
        els.status.textContent = cinematic ? String(model.status.text || "").split("\n")[0] : model.status.text || "";
        els.statusIcon.textContent = model.status.icon || "play_arrow";
        els.status.title = model.status.title || "";
        if (cinematic) {
          q(".pc-status-ring").setAttribute("aria-label", els.status.textContent);
          el.dataset.playbackState = model.status.icon === "pause" ? "paused" : "playing";
        }
      }
      if (els.trailer) els.trailer.textContent = model.trailerLabel || T("library.card.trailer");
    }

    return {
      el,
      render,
      renderProgress: setProgress,
      show: () => el.classList.add("show"),
      hide: () => { closeRoutes(); el.classList.remove("show"); },
      isVisible: () => el.classList.contains("show"),
      destroy: () => { document.removeEventListener("pointerdown", outsideRoutes); el.remove(); },
    };
  }

  (window.CW ||= {}).PlayingCard = {
    mount,
    fmt: { runtimeLabel, formatTime, formatDateLabel, genreLabel, nextEpisodeLabels, informationFor },
  };
})();
