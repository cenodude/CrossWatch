/* assets/helpers/card-actions.js */
/* CrossWatch - Shared media card action menus */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const esc = value => String(value ?? "").replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll('"', "&quot;");

  let activeCardMenu = null;
  let anchorPress = null;
  let lastPlacement = null;
  const touchLayout = matchMedia('(max-width:760px), (pointer:coarse) and (max-height:600px)');
  let press = null, held = null, openingFromHold = false;
  const stillMotion = matchMedia('(prefers-reduced-motion:reduce)');
  const pressIn = card => card.animate(stillMotion.matches ? [{opacity:1},{opacity:.75}] : [{scale:'1'},{scale:'.97'}], {delay:90,duration:310,easing:'cubic-bezier(.2,.8,.2,1)',fill:'forwards'});
  const pressOut = (card, motion) => {
    if (!motion) return;
    const {scale, opacity} = getComputedStyle(card);
    motion.cancel();
    if (scale === 'none' && opacity === '1') return;
    if (!stillMotion.matches) return void card.animate([{scale},{scale:'1'}], {duration:160,easing:'cubic-bezier(.2,.8,.2,1)'});
    card.animate([{opacity},{}], {duration:160});
  };
  const cancelPress = () => {
    clearTimeout(press?.timer);
    if (press) pressOut(press.card, press.motion);
    press = null;
  };
  const coverAction = target => {
    const holder = target instanceof Element && !target.closest('input,select,textarea,label,summary') ? target.closest('[data-hold]') : null;
    if (holder) return {card:holder,button:holder,open:() => holder.dispatchEvent(new CustomEvent('cw:hold',{bubbles:true}))};
    if (!(target instanceof Element) || !target.closest('.cw-profile-shell')) return null;
    if (target.closest('input,select,textarea,label,.cw-card-actions,[data-provider-overflow]')) return null;
    const cover = target.closest('.cw-hist-art,.cw-collection-poster,.cw-tape-art,.cw-cw-open,.cw-ov-open');
    const row = target.closest('button:not([data-profile-poster-key]),a,[data-playback-seek]') ? null : target.closest('.cw-hist-row:not([data-binge]),article.cw-collection-row');
    const card = cover?.closest('.trk-grid-card,.trk-overview-card,.cw-hist-card,.cw-collection-card,.cw-tape,.cw-cw-card,.cw-ov-card') || row;
    const button = card?.querySelector('button.cw-card-actions');
    return button && !button.disabled && button.checkVisibility() ? {card,button,open:() => button.click()} : null;
  };
  document.addEventListener('pointerdown', event => {
    const owner = activeCardMenu?.isConnected && activeCardMenu.matches(":popover-open") ? activeCardMenu.cwAnchor : null;
    anchorPress = owner && event.target instanceof Node && owner.contains(event.target) ? {anchor:owner, at:performance.now()} : null;
    cancelPress();
    held = null;
    if (!event.isPrimary || !['touch','pen'].includes(event.pointerType) || event.button !== 0) return;
    const action = coverAction(event.target);
    if (!action || !touchLayout.matches && !action.card.matches('#profile-progress :is(.cw-cw-card,.cw-ov-card)')) return;
    const gesture = {...action, id:event.pointerId, x:event.clientX, y:event.clientY};
    gesture.motion = pressIn(action.card);
    press = gesture;
    gesture.timer = setTimeout(() => {
      cancelPress();
      if (!gesture.card.isConnected || gesture.button.disabled || !gesture.button.checkVisibility() || document.hidden) return;
      held = {...gesture, until:performance.now()+10000};
      openingFromHold = true;
      try { gesture.open(); } finally { openingFromHold = false; }
      window.CW?.MobileUI?.feedback?.();
    }, 400);
  }, {capture:true,passive:true});
  document.addEventListener('pointermove', event => {
    if (press && event.pointerId === press.id && Math.hypot(event.clientX-press.x,event.clientY-press.y)>10) cancelPress();
  }, {capture:true,passive:true});
  document.addEventListener('pointerup', event => {
    if (event.pointerId === press?.id) cancelPress();
    if (event.pointerId === held?.id) {
      held.until = performance.now()+800;
      event.preventDefault();
    }
  }, {capture:true,passive:false});
  document.addEventListener('pointercancel', event => {
    if (event.pointerId === press?.id) cancelPress();
    if (event.pointerId === held?.id) held.until = performance.now()+800;
  }, {capture:true,passive:true});
  document.addEventListener('click', event => {
    if (!held || !event.detail || performance.now()>held.until) return;
    if (event.pointerId === held.id || held.card.contains(event.target) || Math.hypot(event.clientX-held.x,event.clientY-held.y)<16) {
      event.preventDefault();
      event.stopImmediatePropagation();
      held = null;
    }
  }, true);
  document.addEventListener('contextmenu', event => {
    if (press || held && performance.now()<held.until) event.preventDefault();
  }, true);
  document.addEventListener('scroll', cancelPress, {capture:true,passive:true});
  document.addEventListener('visibilitychange', cancelPress);
  window.addEventListener('blur', cancelPress);
  window.addEventListener('resize', cancelPress);

  const sectionHTML = entry => `<div class="cw-card-action-section" role="presentation">${entry.image ? `<img src="${esc(entry.image)}" alt="" aria-hidden="true">` : ""}<span>${esc(entry.section)}</span></div>`;
  const logoHTML = (logo) => logo.src ? `<img src="${esc(logo.src)}" alt="" title="${esc(logo.name || "")}">` : `<i title="${esc(logo.name || "")}" data-initials="${esc(String(logo.name || "").slice(0, 2))}"></i>`;
  const logosHTML = (logos) => Array.isArray(logos) && logos.length ? `<span class="cw-card-action-logos" aria-hidden="true">${logos.map(logoHTML).join("")}</span>` : "";
  const buttonHTML = (entry, index) => `<button type="button" role="menuitem" data-card-command="${index}"${entry.attrs || ""}${entry.disabled ? " disabled" : ""}${entry.danger ? ' class="is-danger"' : ""}${entry.ariaLabel ? ` aria-label="${esc(entry.ariaLabel)}"` : ""}><span class="material-symbols-rounded" aria-hidden="true">${esc(entry.icon || "chevron_right")}</span><span>${esc(entry.label)}</span>${logosHTML(entry.logos)}</button>`;
  function menuItems(entries) {
    const blocks = [];
    let current = null, danger = false;
    entries.forEach((entry, index) => {
      const startsDanger = !!entry.danger && !danger;
      if (entry.section || startsDanger || !current) {
        current = {label:entry.section || "", html:[]};
        blocks.push(current);
        danger ||= startsDanger;
      }
      current.html.push(entry.section ? sectionHTML(entry) : buttonHTML(entry, index));
    });
    return blocks.map(block => block.label ? `<div class="cw-card-action-group" role="group" aria-label="${esc(block.label)}">${block.html.join("")}</div>` : block.html.join("")).join('<div class="cw-card-action-sep" role="separator"></div>');
  }

  function open(anchor, entries, options = {}) {
    const toggled = anchorPress?.anchor === anchor && performance.now() - anchorPress.at < 1000;
    anchorPress = null;
    const active = activeCardMenu?.isConnected && activeCardMenu.matches(":popover-open") ? activeCardMenu : null;
    if (toggled || active?.cwAnchor === anchor) {
      active?.hidePopover();
      return null;
    }
    active?.hidePopover();
    const menu = document.createElement("div");
    const mobile = matchMedia("(max-width:760px), (pointer:coarse) and (max-height:600px)").matches;
    const card = anchor.closest(".trk-grid-card,.trk-overview-card,.cw-cw-card,.cw-ov-card,[data-playback-key],[data-timeline-key],[data-collection-key]");
    const title = options.title || card?.querySelector("strong,h3,.cw-collection-name")?.textContent || T("common.cardActions.actions");
    menu.className = `cw-card-action-menu${mobile ? " is-sheet" : ""}`;
    const holdMenu = openingFromHold;
    menu.setAttribute("popover", holdMenu ? "manual" : "auto");
    menu.setAttribute("role", mobile ? "dialog" : "menu");
    menu.tabIndex = -1;
    if (mobile) menu.setAttribute("aria-modal", "true");
    menu.setAttribute("aria-label", anchor.getAttribute("aria-label") || T("common.cardActions.actions"));
    const heading = mobile ? `<header class="cw-card-action-heading"><span class="cw-card-action-grip" aria-hidden="true"></span><h2></h2>${options.subtitle ? "<p></p>" : ""}</header>` : "";
    menu.innerHTML = heading + `<div role="${mobile ? "menu" : "presentation"}" class="cw-card-action-items">${menuItems(entries)}</div>`;
    if (mobile) {
      menu.querySelector(".cw-card-action-heading h2").textContent = title;
      const subtitle = menu.querySelector(".cw-card-action-heading p");
      if (subtitle) subtitle.textContent = String(options.subtitle);
    }
    let pendingAction = null, closed = false, historyPending = false;
    const marker = `card-actions-${Date.now()}-${Math.random()}`;
    const inert = [];
    const locked = document.documentElement.classList.contains("cw-card-sheet-open");
    const finish = () => {
      anchor.focus({preventScroll:true});
      const run = pendingAction;
      pendingAction = null;
      run?.();
    };
    const back = () => {
      if (history.state?.cwCardActions === marker) return;
      window.removeEventListener("popstate", back);
      if (menu.matches(":popover-open")) menu.hidePopover();
      else if (historyPending) { historyPending = false; finish(); }
    };
    document.body.append(menu);
    if (mobile) {
      for (const node of document.body.children) {
        if (node !== menu && node instanceof HTMLElement && !node.inert) { inert.push(node); node.inert = true; }
      }
      document.documentElement.classList.add("cw-card-sheet-open");
      history.pushState({...history.state,cwCardActions:marker}, "", location.href);
      window.addEventListener("popstate", back);
      menu.setAttribute("aria-label", title);
    }
    activeCardMenu = menu;
    menu.cwAnchor = anchor;
    anchor.setAttribute("aria-expanded", "true");
    const dismiss = (event) => {
      if (event.target instanceof Node && menu.contains(event.target)) return;
      if (holdMenu && event.type === 'pointerdown') {
        event.preventDefault();
        held = {id:event.pointerId,card:menu,x:event.clientX,y:event.clientY,until:performance.now()+10000};
      }
      menu.hidePopover();
    };
    window.addEventListener("resize", dismiss);
    if (holdMenu) document.addEventListener('pointerdown', dismiss);
    menu.addEventListener("beforetoggle", (event) => {
      if (event.newState !== "closed" || closed) return;
      closed = true;
      if (activeCardMenu === menu) activeCardMenu = null;
      if (!mobile) {
        const box = menu.getBoundingClientRect();
        lastPlacement = {anchor, at:performance.now(), above:box.bottom <= anchor.getBoundingClientRect().top + 1};
      }
      setTimeout(() => { if (!menu.matches(":popover-open")) cleanup(); }, 0);
      anchor.setAttribute("aria-expanded", "false");
      for (const node of inert) node.inert = false;
      anchor.focus({preventScroll:true});
      if (mobile && !locked) document.documentElement.classList.remove("cw-card-sheet-open");
      if (mobile && history.state?.cwCardActions === marker) {
        historyPending = true;
        history.back();
      } else {
        window.removeEventListener("popstate", back);
        finish();
      }
    });
    let cleaned = false;
    const cleanup = () => {
      if (cleaned) return;
      cleaned = true;
      window.removeEventListener("resize", dismiss);
      document.removeEventListener('pointerdown', dismiss);
      anchor.setAttribute("aria-expanded", "false");
      if (activeCardMenu === menu) activeCardMenu = null;
      menu.remove();
    };
    menu.addEventListener("toggle", () => {
      if (!menu.matches(":popover-open")) cleanup();
    });
    menu.addEventListener("click", (event) => {
      const button = event.target.closest("[data-card-command]");
      if (!button || button.disabled) return;
      pendingAction = entries[Number(button.dataset.cardCommand)]?.run;
      menu.hidePopover();
    });
    menu.addEventListener("keydown", (event) => {
      const buttons = [...menu.querySelectorAll("button:not(:disabled)")];
      const index = buttons.indexOf(document.activeElement);
      if (["ArrowDown", "ArrowUp", "Home", "End"].includes(event.key)) {
        event.preventDefault();
        const next = event.key === "Home" ? 0 : event.key === "End" ? buttons.length - 1 : (index + (event.key === "ArrowDown" ? 1 : -1) + buttons.length) % buttons.length;
        buttons[next]?.focus();
      }
      if (event.key === "Escape") {
        event.preventDefault();
        menu.hidePopover();

      }
      if (event.key === "Tab") {
        if (mobile) {
          event.preventDefault();
          (buttons[(index + (event.shiftKey ? -1 : 1) + buttons.length) % buttons.length] || menu).focus();
        } else menu.hidePopover();
      }
    });
    if (mobile) {
      const heading = menu.querySelector("header");
      let start = null;
      heading.addEventListener("pointerdown", event => {
        if (event.pointerType === "mouse") return;
        start = {x:event.clientX,y:event.clientY};
        heading.setPointerCapture(event.pointerId);
      });
      heading.addEventListener("pointerup", event => {
        if (start && event.clientY - start.y > 60 && Math.abs(event.clientX - start.x) < 80) menu.hidePopover();
        start = null;
      });
      heading.addEventListener("pointercancel", () => { start = null; });
    }
    menu.showPopover();
    if (!mobile) {
      const rect = anchor.getBoundingClientRect();
      const bounds = menu.getBoundingClientRect();
      const parent = lastPlacement?.anchor === anchor && performance.now() - lastPlacement.at < 1500 ? lastPlacement : null;
      lastPlacement = null;
      const above = parent ? parent.above && rect.top - bounds.height - 4 >= 8 : rect.bottom + bounds.height + 8 > innerHeight;
      menu.style.left = `${Math.max(8, Math.min(rect.right - bounds.width, innerWidth - bounds.width - 8))}px`;
      menu.style.top = `${Math.max(8, above ? rect.top - bounds.height - 4 : rect.bottom + 4)}px`;
    }
    (menu.querySelector("button:not(:disabled)") || menu).focus({ preventScroll: true });
    entries.forEach((entry, index) => void entry.update?.then((change) => {
      const button = change && !closed && menu.querySelector(`[data-card-command="${index}"]`);
      if (!button) return;
      Object.assign(entry, change);
      const focused = button === document.activeElement;
      button.outerHTML = buttonHTML(entry, index);
      if (focused) menu.querySelector(`[data-card-command="${index}"]`).focus({ preventScroll: true });
      if (!mobile) menu.style.left = `${Math.max(8, Math.min(parseFloat(menu.style.left), innerWidth - menu.getBoundingClientRect().width - 8))}px`;
    }));
    return menu;
  }

  (window.CW ||= {}).CardActions = {open};
})();
