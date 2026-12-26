/* assets/helpers/account-menu.js */
/* CrossWatch - header account menu */
(function () {
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  if (window.__cwAccountMenuInstalled) return;
  window.__cwAccountMenuInstalled = true;

  const $ = (id) => document.getElementById(id);
  const esc = (value) => String(value ?? "").replace(/[&<>"]/g, (m) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;" }[m]));

  const OWN_PAGES = ['history', 'calendar', 'requests'];
  const ownPage = () => OWN_PAGES.find(page => window.location.pathname === `/${page}`) || '';
  const canRequest = () => !!document.querySelector('[data-cw-profile-menu-action="requests"]:not([hidden])');

  function menu() {
    return $("cw-profile-menu");
  }

  function button() {
    return $("cw-nav-profile-link");
  }

  function initMobileNavigation() {
    const nav = document.querySelector('header > nav.tabs');
    if (!nav) return;
    const header = nav.parentElement;
    let panel = $('cw-mobile-navigation');
    if (!panel) {
      panel = document.createElement('div');
      panel.id = 'cw-mobile-navigation';
      panel.className = 'cw-mobile-navigation';
      const destinations = nav.querySelectorAll(':scope > .tab, :scope > .cw-tabmenu');
      nav.insertBefore(panel, nav.firstChild);
      destinations.forEach(destination => panel.appendChild(destination));
    }
    let toggle = $('cw-mobile-nav-toggle');
    if (!toggle) {
      toggle = document.createElement('button');
      toggle.id = 'cw-mobile-nav-toggle';
      toggle.className = 'cw-mobile-nav-toggle';
      toggle.type = 'button';
      toggle.setAttribute('aria-label', T("navigation.mobile.menu"));
      toggle.innerHTML = '<span class="material-symbols-rounded" aria-hidden="true">menu</span><span>' + TH("navigation.mobile.menu") + '</span>';
      toggle.setAttribute('aria-controls', panel.id);
      toggle.setAttribute('aria-expanded', 'false');
      header.insertBefore(toggle, nav);
    }
    nav.id ||= 'cw-primary-navigation';
    const focusToggle = () => {
      const more = $('cw-mobile-more');
      (more?.getClientRects().length ? more : toggle).focus();
    };
    let navigationLayer = null;
    let relaying = false;
    const close = (fromBack = false) => {
      if (!fromBack && navigationLayer) return navigationLayer.dismiss();
      if (toggle.getAttribute('aria-expanded') !== 'true') return;
      navigationLayer = null;
      if (panel.contains(document.activeElement)) focusToggle();
      header.classList.remove('cw-nav-open');
      panel.classList.remove('cw-mobile-tools-open');
      toggle.setAttribute('aria-expanded', 'false');
      $('cw-mobile-more')?.setAttribute('aria-expanded', 'false');
      panel.dispatchEvent(new Event('cw-mobile-menu-close'));
      window.cwCloseSettingsMenu?.();
      window.cwCloseAboutMenu?.();
      window.cwCloseToolsMenu?.();
    };
    toggle.addEventListener('click', () => {
      if (toggle.getAttribute('aria-expanded') === 'true') return close();
      header.classList.add('cw-nav-open');
      toggle.setAttribute('aria-expanded', 'true');
      $('cw-mobile-more')?.setAttribute('aria-expanded', 'true');
      if (window.CW?.MobileUI?.mobile()) navigationLayer = window.CW.MobileUI.layer(() => close(true));
    });
    const navigate = event => {
      if (relaying || !navigationLayer || event.defaultPrevented) return;
      const control = event.target.closest('.tab:not([aria-haspopup]), [role="menuitem"], a[href], #cw-nav-profile-link, #cw-notifications-button');
      if (!control || control.disabled || control.getAttribute('aria-disabled') === 'true' || control.id === 'tab-tools') return;
      event.preventDefault();
      event.stopImmediatePropagation();
      void navigationLayer.dismiss(() => {
        relaying = true;
        try { control.click(); } finally { relaying = false; }
      });
    };
    nav.addEventListener('click', navigate, true);
    document.addEventListener('click', event => {
      if (event.target.closest('#cw-mobile-bottom-nav a')) navigate(event);
    }, true);
    nav.addEventListener('click', event => {
      if (event.target.closest('.tab:not([aria-haspopup]), [role="menuitem"], a[href], #cw-nav-profile-link, #cw-notifications-button')) close();
    });
    document.addEventListener('click', event => { if (!header.contains(event.target) && !$('cw-mobile-bottom-nav')?.contains(event.target)) close(); });
    document.addEventListener('keydown', event => {
      if (event.key === 'Escape' && toggle.getAttribute('aria-expanded') === 'true') {
        const back = panel.querySelector('.cw-mobile-sheet-back:not([hidden])');
        if (back) back.click();
        else { close(); focusToggle(); }
      }
    });
    window.addEventListener('hashchange', () => close());
    const mobileLayout = window.matchMedia('(max-width: 760px)');
    const syncLayout = () => {
      panel.classList.toggle('cw-page-mobile-navigation', mobileLayout.matches);
      close();
    };
    mobileLayout.addEventListener('change', syncLayout);
    syncLayout();
  }

  function mobileNavigationFeedback() {
    try {
      if (localStorage.getItem('cw.mobile.haptics') !== '0' && typeof navigator.vibrate === 'function') navigator.vibrate(30);
    } catch {}
  }

  function initMobileBottomNavigation() {
    if (!$('cw-mobile-nav-toggle') || $('cw-mobile-bottom-nav')) return;
    const nav = document.createElement('nav');
    nav.id = 'cw-mobile-bottom-nav';
    nav.setAttribute('aria-label', T("navigation.mobile.label"));
    const fixed = [['main', 'home', T("navigation.mobile.home"), '']];
    const choices = [];
    if ($('tab-settings') && document.documentElement.dataset.cwRole !== 'user') {
      choices.push(['settings/providers', 'device_hub', T("navigation.settingsMenu.connections")], ['settings/sync', 'sync_alt', T("navigation.settingsMenu.pairs"), T("navigation.mobile.short.pairs")], ['settings/scrobbler', 'sensors', T("navigation.settingsMenu.scrobbler")]);
    }
    for (const item of [['snapshots', 'photo_library', T("navigation.tabs.captures")], ['playlists', 'queue_music', T("navigation.tabs.playlists")], ['editor', 'edit_note', T("navigation.pages.editor")]]) {
      if ($(`tab-${item[0]}`)) choices.push(item);
    }
    if ($('tab-downloads') && !$('tab-downloads').hidden) choices.push(['downloads', 'download', T("navigation.pages.downloads")]);
    if ($('tab-profile')) choices.push(['profile/overview', 'bar_chart', T("navigation.tabs.hub")], ['history', 'history', T("navigation.account.myHistory"), T("navigation.mobile.short.history")], ['calendar', 'calendar_month', T("navigation.account.calendar")]);
    if ($('tab-profile') && canRequest()) choices.push(['requests', 'movie_info', T("navigation.account.requests"), T("navigation.mobile.short.requests")]);
    const storageKey = 'cw.mobile.shortcuts.v1';
    const knownRoute = route => choices.some(item => item[0] === route);
    const defaults = [knownRoute('profile/overview') ? 'profile/overview' : choices[0]?.[0] || '', knownRoute('calendar') ? 'calendar' : '', ''];
    const readShortcuts = () => {
      let saved;
      try { saved = JSON.parse(localStorage.getItem(storageKey)); } catch {}
      const valid = Array.isArray(saved) ? [...new Set(saved.filter(knownRoute))].slice(0, 3) : [];
      return valid.length ? [valid[0], valid[1] || '', valid[2] || ''] : defaults.slice();
    };
    const shortcuts = readShortcuts();
    const routeBase = window.location.pathname === '/' ? '' : document.documentElement.dataset.cwRole === 'user' ? '/?main=1' : '/';
    const link = ([route, icon, label, short]) => `<a href="${route === 'profile/overview' ? '/hub' : OWN_PAGES.includes(route) ? `/${route}` : `${routeBase}#${route}`}" data-mobile-route="${route}" aria-label="${esc(label)}"><span class="material-symbols-rounded" aria-hidden="true">${icon}</span>${short === '' ? '' : `<span class="cw-mobile-nav-label" aria-hidden="true">${esc(short || label)}</span>`}</a>`;
    nav.innerHTML =
      '<button id="cw-mobile-more" type="button" aria-label="' + TH("navigation.mobile.more") + '" aria-controls="cw-mobile-navigation" aria-expanded="false"><span class="material-symbols-rounded" aria-hidden="true">menu</span><span class="cw-mobile-nav-label" aria-hidden="true">' + TH("navigation.mobile.more") + '</span></button><a id="cw-mobile-profile" href="/profile#account" aria-label="' + TH("navigation.account.profileFallback") + '"><span id="cw-mobile-profile-avatar" aria-hidden="true"></span></a>';
    document.body.appendChild(nav);
    const accountAvatar = $('cw-nav-profile-avatar');
    setAvatarNode($('cw-mobile-profile-avatar'), accountAvatar?.dataset.cwAvatarUrl || accountAvatar?.querySelector('img')?.getAttribute('src') || '');
    document.body.classList.add('cw-has-bottom-nav');
    const icons = {'tab-main':'home','tab-snapshots':'photo_library','tab-playlists':'queue_music','tab-editor':'edit_note','tab-tools':'handyman','tab-settings':'settings','tab-profile':'bar_chart'};
    const chevron = () => {
      const mark = document.createElement('span');
      mark.className = 'material-symbols-rounded cw-mobile-row-chevron';
      mark.setAttribute('aria-hidden', 'true');
      mark.textContent = 'chevron_right';
      return mark;
    };
    const hint = () => {
      const node = document.createElement('small');
      node.className = 'cw-mobile-row-hint';
      return node;
    };
    document.querySelectorAll('#cw-mobile-navigation .tab:not(#cw-desktop-more-toggle)').forEach(tab => {
      let icon = tab.querySelector(':scope > .cw-mobile-destination-icon');
      if (!icon) {
        icon = document.createElement('span');
        icon.className = 'material-symbols-rounded cw-mobile-destination-icon';
        icon.setAttribute('aria-hidden', 'true');
        icon.textContent = icons[tab.id] || 'info';
        tab.prepend(icon);
      }
      if ((tab.id === 'tab-tools' || tab.id === 'tab-settings') && !tab.classList.contains('cw-mobile-card')) {
        [...tab.childNodes].filter(node => node.nodeType === Node.TEXT_NODE && node.textContent.trim()).forEach(node => {
          const label = document.createElement('span');
          label.textContent = node.textContent.trim();
          node.replaceWith(label);
        });
        tab.classList.add('cw-mobile-card');
        tab.dataset.mobileMark = icon.textContent;
        tab.append(hint(), chevron());
      }
    });
    const openMediaHub = event => {
      if (window.location.pathname === '/hub' && event.target.closest('[data-mobile-route="profile/overview"]')) event.preventDefault();
    };
    const navPanel = $('cw-mobile-navigation');
    const contextual = document.createElement('div');
    contextual.className = 'cw-mobile-context-destinations';
    navPanel.prepend(contextual);
    const pagesLabel = document.createElement('div');
    pagesLabel.className = 'cw-mobile-menu-label cw-mobile-pages-label';
    pagesLabel.textContent = T("navigation.mobile.pages");
    navPanel.querySelector(':scope > .tab')?.before(pagesLabel);
    const tools = document.createElement('div');
    tools.className = 'cw-mobile-extra-destinations cw-mobile-tool-destinations';
    $('tab-tools-menu')?.before(tools);
    const settingsList = document.createElement('div');
    settingsList.className = 'cw-mobile-extra-destinations cw-mobile-settings-destinations';
    $('tab-settings-menu')?.before(settingsList);
    const groupGap = document.createElement('div');
    groupGap.className = 'cw-mobile-group-gap';
    groupGap.setAttribute('aria-hidden', 'true');
    (tools.nextElementSibling ? tools : settingsList.nextElementSibling ? settingsList : null)?.before(groupGap);
    navPanel.addEventListener('click', event => {
      if (!navPanel.classList.contains('cw-page-mobile-navigation')) return;
      const control = event.target.closest('a[href], button, summary');
      if (control && !control.matches(':disabled, [aria-disabled="true"]')) mobileNavigationFeedback();
      const opener = event.target.closest('#tab-tools');
      if (event.target.closest('#tab-settings')) {
        event.preventDefault();
        event.stopPropagation();
        renderSettings();
        showView('settingsmenu');
        return;
      }
      const settings = event.target.closest('#cw-mobile-widgets > summary');
      if (settings) {
        event.preventDefault();
        event.stopPropagation();
        settingsReturn = navPanel.dataset.mobileView || 'main';
        showView('settings');
        return;
      }
      if (!opener) return;
      event.preventDefault();
      event.stopPropagation();
      window.cwCloseToolsMenu?.();
      renderTools();
      showView('tools');
    }, true);
    const menuText = item => item.querySelector('span:not(.material-symbols-rounded)')?.textContent.trim() || '';
    const menuIcon = item => item.querySelector('.cw-menu-icon')?.textContent.trim() || 'chevron_right';
    const sectionLabel = text => {
      const node = document.createElement('div');
      node.className = 'cw-mobile-menu-label';
      node.textContent = text;
      return node;
    };
    const tileNode = (tag, icon, label) => {
      const node = document.createElement(tag);
      node.className = 'tab';
      const mark = document.createElement('span');
      mark.className = 'material-symbols-rounded cw-mobile-destination-icon';
      mark.setAttribute('aria-hidden', 'true');
      mark.textContent = icon;
      const text = document.createElement('span');
      text.textContent = label;
      node.append(mark, text, chevron());
      return node;
    };
    const layoutFor = count => count >= 6 ? 'grid' : count === 2 || count === 4 ? 'tiles' : 'list';
    const section = (label, nodes) => {
      const node = document.createElement('section');
      node.className = 'cw-mobile-section';
      const group = document.createElement('div');
      group.className = 'cw-mobile-group';
      group.dataset.layout = layoutFor(nodes.filter(item => !item.hidden).length);
      group.append(...nodes);
      if (label) node.append(sectionLabel(label));
      node.append(group);
      node.hidden = !nodes.some(item => !item.hidden);
      return node;
    };
    const menuRows = (source, row) => {
      const groups = [{label:'', nodes:[]}];
      for (const item of source?.children || []) {
        if (item.classList.contains('cw-menu-label')) groups.push({label:item.textContent.trim(), nodes:[]});
        if (!item.classList.contains('cw-menu-item')) continue;
        const node = row(item);
        if (!node) continue;
        node.hidden = item.hidden;
        groups[groups.length - 1].nodes.push(node);
      }
      return groups.filter(group => group.nodes.length).map(group => section(group.label, group.nodes));
    };
    const listText = nodes => [...nodes].map(node => node.textContent.trim()).filter(Boolean).slice(0, 3).join(' \u00b7 ');
    const renderHints = () => {
      const toolsHint = $('tab-tools')?.querySelector('.cw-mobile-row-hint');
      if (toolsHint) toolsHint.textContent = listText($('cw-tools-menu')?.querySelectorAll('.cw-menu-item:not([hidden])>span:not(.material-symbols-rounded)') || []);
      const settingsHint = $('tab-settings')?.querySelector('.cw-mobile-row-hint');
      if (settingsHint) settingsHint.textContent = listText($('cw-settings-menu')?.querySelectorAll('.cw-menu-item:not([hidden],[data-settings-pane="overview"])>span:not(.material-symbols-rounded)') || []);
      const summary = $('cw-mobile-widgets')?.querySelector('summary');
      if (!summary) return;
      summary.classList.add('cw-mobile-card');
      summary.dataset.mobileMark = 'tune';
      let summaryHint = summary.querySelector('.cw-mobile-row-hint');
      if (!summaryHint) {
        summaryHint = hint();
        summary.querySelector('.cw-mobile-row-chevron')?.before(summaryHint);
      }
      summaryHint.textContent = listText([...summary.parentElement.querySelectorAll('h3')].filter(node => !node.closest('[hidden]')));
    };
    const pageLink = (id, path, symbol, label, after) => {
      let link = $(id);
      if (!navPanel.classList.contains('cw-page-mobile-navigation') || after?.parentElement !== navPanel) {
        link?.remove();
        return null;
      }
      if (!link) {
        link = document.createElement('a');
        link.id = id;
        link.className = 'tab';
        link.href = path;
        const mark = document.createElement('span');
        mark.className = 'material-symbols-rounded cw-mobile-destination-icon';
        mark.setAttribute('aria-hidden', 'true');
        mark.textContent = symbol;
        link.append(mark, label);
      }
      if (after.nextElementSibling !== link) after.after(link);
      const active = window.location.pathname === path;
      link.classList.toggle('active', active);
      if (active) link.setAttribute('aria-current', 'page');
      else link.removeAttribute('aria-current');
      return link;
    };
    const historyPage = () => {
      const history = pageLink('cw-mobile-history', '/history', 'history', T("navigation.account.myHistory"), $('tab-profile'));
      const calendar = history && pageLink('cw-mobile-calendar', '/calendar', 'calendar_month', T("navigation.account.calendar"), history);
      if (!calendar) $('cw-mobile-calendar')?.remove();
      if (calendar && canRequest()) pageLink('cw-mobile-requests', '/requests', 'movie_info', T("navigation.account.requests"), calendar);
      else $('cw-mobile-requests')?.remove();
    };
    const renderPages = () => {
      historyPage();
      const pages =[...navPanel.querySelectorAll(':scope > .tab')].filter(tab => !tab.hidden && getComputedStyle(tab).display !== 'none');
      navPanel.querySelectorAll(':scope > .tab').forEach(tab => tab.classList.remove('cw-mobile-tile', 'cw-mobile-tile-wide'));
      pages.forEach((tab, index) => tab.classList.add('cw-mobile-tile', ...(pages.length % 2 && index === pages.length - 1 ? ['cw-mobile-tile-wide'] : [])));
      pagesLabel.hidden = !pages.length;
    };
    const renderContext = () => {
      const root = window.location.pathname === '/hub' ? document.querySelector('.cw-profile-tabs') : null;
      const seen = new Set();
      const nodes = [...(root?.querySelectorAll('[data-profile-tab]') || [])].flatMap(source => {
        const value = source.dataset.profileTab;
        const label = source.querySelector('[data-tab-label]')?.textContent.trim() || source.textContent.trim();
        if (!value || !label || seen.has(value) || source.hidden) return [];
        seen.add(value);
        const node = tileNode('button', source.querySelector('.material-symbols-rounded')?.textContent.trim() || 'view_list', label);
        node.type = 'button';
        node.dataset.profileTabTarget = value;
        node.disabled = source.disabled || source.getAttribute('aria-disabled') === 'true';
        const active = source.classList.contains('active') || source.getAttribute('aria-selected') === 'true';
        node.classList.toggle('active', active);
        if (active) node.setAttribute('aria-current', 'page');
        node.addEventListener('click', () => {
          const target = [...(document.querySelector('.cw-profile-tabs')?.querySelectorAll('[data-profile-tab]') || [])].find(item => item.dataset.profileTab === value);
          if (!target || target.disabled) return;
          if ($('cw-mobile-nav-toggle').getAttribute('aria-expanded') === 'true') $('cw-mobile-nav-toggle').click();
          target.click();
        });
        return [node];
      });
      const chooser = nodes.length ? document.querySelector('[data-hub-tabs-choose]') : null;
      if (chooser) {
        const node = tileNode('button', 'dashboard_customize', T("profile.hubTabs.button"));
        node.type = 'button';
        node.addEventListener('click', () => {
          if ($('cw-mobile-nav-toggle').getAttribute('aria-expanded') === 'true') $('cw-mobile-nav-toggle').click();
          chooser.click();
        });
        nodes.push(node);
      }
      contextual.replaceChildren(...(nodes.length ? [section(T("navigation.tabs.hub"), nodes)] : []));
    };
    const renderMain = () => {
      renderContext();
      renderPages();
      renderHints();
    };
    const renderTools = () => tools.replaceChildren(...menuRows($('cw-tools-menu'), item => {
      const route = item.id.slice(4);
      if (!item.id.startsWith('tab-') || !/^[a-z_]+$/.test(route)) return null;
      const node = tileNode('a', menuIcon(item), menuText(item) || route);
      node.href = `${routeBase}#${route}`;
      node.dataset.mobileRoute = route;
      return node;
    }));
    const renderSettings = () => settingsList.replaceChildren(...menuRows($('cw-settings-menu'), item => {
      const node = tileNode('button', menuIcon(item), menuText(item));
      node.type = 'button';
      node.dataset.settingsPane = item.dataset.settingsPane || '';
      if ($('tab-settings')?.classList.contains('active') && item.getAttribute('aria-current') === 'page') node.setAttribute('aria-current', 'page');
      node.addEventListener('click', () => item.click());
      return node;
    }));
    const heading = document.createElement('div');
    heading.className = 'cw-mobile-sheet-heading';
    heading.innerHTML = '<button type="button" class="cw-mobile-sheet-back" aria-label="' + TH("common.actions.back") + '"><span class="material-symbols-rounded" aria-hidden="true">chevron_left</span></button><strong></strong><button type="button" class="cw-mobile-sheet-close" aria-label="' + TH("navigation.mobile.closeMenu") + '"><span class="material-symbols-rounded" aria-hidden="true">close</span></button>';
    navPanel.prepend(heading);
    let settingsReturn = 'main';
    let submenuLayer = null;
    function showView(view, focus = true, fromBack = false) {
      const previousView = navPanel.dataset.mobileView;
      if (!fromBack && focus && view !== previousView && window.CW?.MobileUI?.mobile()) {
        if (view === 'main' || view === settingsReturn && previousView === 'settings') {
          if (submenuLayer) return submenuLayer.dismiss();
        } else {
          const parentLayer = submenuLayer;
          submenuLayer = window.CW.MobileUI.layer(() => {
            submenuLayer = parentLayer;
            showView(previousView || 'main', true, true);
          });
        }
      }
      navPanel.dataset.mobileView = view;
      navPanel.classList.toggle('cw-mobile-tools-open', view === 'tools');
      heading.querySelector('strong').textContent = ({tools:T("navigation.tabs.tools"),settings:T("navigation.mobile.settings"),settingsmenu:T("navigation.tabs.settings")})[view] || T("navigation.mobile.menu");
      heading.querySelector('.cw-mobile-sheet-back').hidden = view === 'main';
      const picker = $('cw-mobile-widgets');
      if (picker) picker.open = view === 'settings';
      navPanel.scrollTop = 0;
      if (focus) {
        const target = previousView === 'settings' ? picker?.querySelector('summary') : view === 'main' ? previousView === 'tools' ? $('tab-tools') : previousView === 'settingsmenu' ? $('tab-settings') : null : heading.querySelector('.cw-mobile-sheet-back');
        const visible = node => node?.getClientRects().length && !node.disabled;
        (visible(target) ? target : [...navPanel.querySelectorAll('button, a[href], summary')].find(visible))?.focus();
      }
    }
    heading.querySelector('.cw-mobile-sheet-back').addEventListener('click', () => showView(navPanel.dataset.mobileView === 'settings' ? settingsReturn : 'main'));
    heading.querySelector('.cw-mobile-sheet-close').addEventListener('click', () => $('cw-mobile-nav-toggle').click());
    navPanel.addEventListener('cw-mobile-menu-close', () => { submenuLayer = null; showView('main', false, true); });
    $('cw-mobile-nav-toggle').addEventListener('click', () => {
      if ($('cw-mobile-nav-toggle').getAttribute('aria-expanded') !== 'true') return;
      renderMain();
      showView('main', false);
    });
    nav.addEventListener('click', openMediaHub);
    const renderShortcuts = () => {
      const items = [...fixed, ...shortcuts.map(route => choices.find(item => item[0] === route)).filter(Boolean)];
      nav.querySelectorAll('a[data-mobile-route]').forEach(node => node.remove());
      $('cw-mobile-more').insertAdjacentHTML('beforebegin', items.map(link).join(''));
      update();
    };
    const installShortcuts = () => {
      const picker = $('cw-mobile-widgets');
      if (!picker || picker.querySelector('.cw-mobile-shortcuts') || choices.length < 2) return;
      const controls = document.createElement('div');
      controls.className = 'cw-mobile-shortcuts';
      controls.innerHTML = `<h3>${TH("navigation.mobile.shortcutsTitle")}</h3><p>${TH("navigation.mobile.shortcutsHint", { fixed: fixed.map(item => item[2]).join(', ') })}</p>` + [0, 1, 2].map(index => `<label for="cw-mobile-shortcut-${index}">${TH("navigation.mobile.shortcutLabel", { n: String(index + 1) })}</label><select id="cw-mobile-shortcut-${index}" data-cw-native-select="true">${index ? `<option value="">${TH("navigation.mobile.noShortcut")}</option>` : ''}${choices.map(([route, , label]) => `<option value="${route}">${label}</option>`).join('')}</select>`).join('');
      picker.querySelector('summary').after(controls);
      const selects = [...controls.querySelectorAll('select')];
      const sync = () => selects.forEach((select, index) => {
        select.value = shortcuts[index];
        [...select.options].forEach(option => { option.disabled = !!option.value && shortcuts.some((route, other) => other !== index && route === option.value); });
      });
      controls.addEventListener('change', event => {
        const index = selects.indexOf(event.target);
        if (index < 0) return;
        const value = event.target.value;
        if (value ? shortcuts.some((route, other) => other !== index && route === value) || !knownRoute(value) : !index) return sync();
        shortcuts[index] = event.target.value;
        try { localStorage.setItem(storageKey, JSON.stringify(shortcuts)); } catch {}
        sync();
        renderShortcuts();
      });
      sync();
    };
    document.addEventListener('cw-mobile-settings-ready', installShortcuts);
    document.dispatchEvent(new Event('cw-mobile-navigation-ready'));

    $('cw-mobile-more').addEventListener('click', () => {
      $('cw-mobile-nav-toggle').click();
      if ($('cw-mobile-more').getAttribute('aria-expanded') === 'true') {
        [...$('cw-mobile-navigation').querySelectorAll('button, a[href], summary')].find(node => node.getClientRects().length)?.focus();
      }
    });
    nav.addEventListener('click', event => {
      if (event.target.closest('a, button')) mobileNavigationFeedback();
      if (event.target.closest('a') && $('cw-mobile-more').getAttribute('aria-expanded') === 'true') $('cw-mobile-nav-toggle').click();
    });
    const update = () => {
      const hub = $('tab-profile');
      const onHub = window.location.pathname === '/hub';
      hub?.classList.toggle('active', onHub);
      if (onHub) hub?.setAttribute('aria-current', 'page');
      else hub?.removeAttribute('aria-current');
      const route = window.location.pathname === '/' ? window.location.hash.slice(1).split('?')[0] || 'main' : onHub ? 'profile/overview' : ownPage();
      const onProfile = window.location.pathname === '/profile';
      const profile = $('cw-mobile-profile');
      profile.classList.toggle('active', onProfile);
      if (onProfile) profile.setAttribute('aria-current', 'page');
      else profile.removeAttribute('aria-current');
      let matched = onProfile;
      document.querySelectorAll('[data-mobile-route]').forEach(link => {
        const active = link.dataset.mobileRoute === route;
        if (active) link.setAttribute('aria-current', 'page');
        else link.removeAttribute('aria-current');
        link.classList.toggle('active', active);
        matched ||= active && nav.contains(link);
      });
      $('cw-mobile-more').classList.toggle('is-current', !matched);
    };
    const scheduleUpdate = () => window.requestAnimationFrame(update);
    window.addEventListener('hashchange', update);
    document.addEventListener('tab-changed', scheduleUpdate);
    document.addEventListener('cw-settings-pane-changed', scheduleUpdate);
    const profileTabs = document.querySelector('.cw-profile-tabs');
    if (profileTabs) new MutationObserver(scheduleUpdate).observe(profileTabs, {subtree:true, attributes:true, attributeFilter:['class']});
    renderTools();
    renderSettings();
    renderMain();
    window.matchMedia('(max-width: 760px)').addEventListener('change', () => setTimeout(renderPages));
    renderShortcuts();
    installShortcuts();
    showView('main', false);
    initMobileSwipeNavigation(nav);
  }

  function initMobileSwipeNavigation(nav) {
    const mobile = window.matchMedia('(max-width: 760px)');
    const excluded = 'header, nav, input, textarea, select, summary, [contenteditable]:not([contenteditable="false"]), [role="slider"], [role="scrollbar"], [draggable="true"], [aria-haspopup], [data-no-swipe], .wr-page, video, audio, canvas';
    let gesture = null;
    const blocked = () => !mobile.matches || !nav.getClientRects().length || (window.visualViewport?.scale || 1) > 1.05 ||
      document.querySelector('.cw-nav-open, .cw-card-sheet-open, .cw-ia-sheet-open, .cw-mm-open, .cx-modal-open') ||
      [...document.querySelectorAll('dialog[open], [aria-modal="true"], [role="dialog"], [popover]:popover-open')].some(node => node.getClientRects().length);
    const currentRoute = () => window.location.pathname === '/hub' ? 'profile/overview' :
      window.location.pathname === '/' ? window.location.hash.slice(1).split('?')[0] || 'main' : ownPage();
    const destination = dx => {
      const links = [...nav.querySelectorAll('a[data-mobile-route]')];
      const index = links.findIndex(link => link.dataset.mobileRoute === currentRoute());
      return index < 0 || links.length < 2 ? null : links[(index + (dx < 0 ? 1 : -1) + links.length) % links.length];
    };
    const reset = () => { gesture = null; };
    document.addEventListener('touchstart', event => {
      reset();
      if (event.touches.length !== 1 || blocked() || !(event.target instanceof Element) || event.target.closest(excluded) || window.CW?.HubSide?.canCompare?.(event.target)) return;
      const touch = event.touches[0];
      if (touch.clientX < 24 || touch.clientX > window.innerWidth - 24) return;
      for (let node = event.target; node && node !== document.body; node = node.parentElement) {
        const style = getComputedStyle(node);
        if ((node.scrollWidth > node.clientWidth + 2 && /auto|scroll/.test(style.overflowX)) || /none|pan-x/.test(style.touchAction)) return;
      }
      gesture = {id:touch.identifier, x:touch.clientX, y:touch.clientY, route:currentRoute(), horizontal:false};
    }, {passive:true});
    document.addEventListener('touchmove', event => {
      if (!gesture) return;
      if (event.touches.length !== 1 || blocked() || currentRoute() !== gesture.route) return reset();
      const touch = event.touches[0];
      const dx = touch.clientX - gesture.x, dy = touch.clientY - gesture.y;
      if (!gesture.horizontal && Math.abs(dy) > 12 && Math.abs(dy) >= Math.abs(dx)) return reset();
      if (!gesture.horizontal && Math.abs(dx) > 4 && Math.abs(dx) > Math.abs(dy) * 1.7) {
        if (!destination(dx) || !event.cancelable) return reset();
        gesture.horizontal = true;
      }
      if (gesture.horizontal && event.cancelable) event.preventDefault();
    }, {passive:false});
    document.addEventListener('touchend', event => {
      const start = gesture;
      reset();
      if (!start?.horizontal) return;
      const touch = [...event.changedTouches].find(item => item.identifier === start.id);
      if (!touch) return;
      if (event.cancelable) event.preventDefault();
      const dx = touch.clientX - start.x, dy = touch.clientY - start.y;
      if (event.touches.length || blocked() || currentRoute() !== start.route ||
          Math.abs(dx) < Math.max(70, window.innerWidth * .18) || Math.abs(dx) < Math.abs(dy) * 1.7) return;
      destination(dx)?.click();
    }, {passive:false});
    document.addEventListener('touchcancel', reset, {passive:true});
    window.addEventListener('hashchange', reset);
    mobile.addEventListener('change', reset);
  }

  function normalizeAvatarUrl(value) {
    const raw = String(value || "").trim();
    if (!raw) return "";
    if (!raw.startsWith("/api/profile/avatar/")) return raw;
    const q = raw.indexOf("?");
    return `/api/profile/avatar${q >= 0 ? raw.slice(q) : ""}`;
  }

  function setAvatarNode(node, value) {
    if (!node) return;
    if (node.id === 'cw-nav-profile-avatar' && !button()?.classList.contains('is-viewing-as')) {
      setAvatarNode($('cw-mobile-profile-avatar'), value);
      setAvatarNode($('cw-menu-profile-avatar'), value);
    }
    const url = normalizeAvatarUrl(value);
    const existing = node.querySelector("img")?.getAttribute("src") || "";
    const isNavAvatar = node.id === "cw-nav-profile-avatar";
    if (url && existing === url) {
      node.dataset.cwAvatarUrl = url;
      if (isNavAvatar) node.classList.remove("material-symbols-rounded");
      return;
    }
    if (url) {
      node.innerHTML = `<img src="${esc(url)}" alt="">`;
      node.dataset.cwAvatarUrl = url;
      if (isNavAvatar) node.classList.remove("material-symbols-rounded");
      node.querySelector("img")?.addEventListener("error", () => setAvatarNode(node, ""), { once: true });
      return;
    }
    node.dataset.cwAvatarUrl = "";
    if (isNavAvatar) {
      node.innerHTML = "person";
      node.classList.add("material-symbols-rounded");
    } else {
      node.innerHTML = '<span class="material-symbols-rounded" aria-hidden="true">person</span>';
    }
  }

  function menuItems() {
    return [...(menu()?.querySelectorAll('[role="menuitem"]') || [])].filter(item => !item.closest('[hidden]') && !item.disabled);
  }

  function focusMenuItem(item) {
    if (!item) return;
    item.focus({preventScroll:true});
    const m = menu();
    const bounds = m.getBoundingClientRect();
    const row = item.getBoundingClientRect();
    if (row.top < bounds.top + 12) m.scrollTop += row.top - bounds.top - 12;
    else if (row.bottom > bounds.bottom - 12) m.scrollTop += row.bottom - bounds.bottom + 12;
  }

  function sizeMenu() {
    const m = menu();
    if (!m || m.classList.contains('hidden')) return;
    const viewport = window.visualViewport;
    const nav = $('cw-mobile-bottom-nav')?.getBoundingClientRect();
    const bottom = Math.min(viewport ? viewport.height + viewport.offsetTop : window.innerHeight, nav?.height ? nav.top : Infinity);
    m.style.maxHeight = `${Math.max(44, bottom - m.getBoundingClientRect().top - 12)}px`;
  }

  function setAccountView(view) {
    menu()?.querySelectorAll('[data-cw-account-panel]').forEach(panel => {
      panel.hidden = panel.dataset.cwAccountPanel !== view;
    });
  }

  async function openHelpAbout(value) {
    if (value === 'about' && typeof window.openAbout !== 'function') {
      try { await import(`/assets/js/modals.js?v=${encodeURIComponent(window.APP_VERSION || '')}`); }
      catch { return; }
    }
    window.cwAboutMenuSelect?.(value);
  }

  function markCurrentPage() {
    const onProfile = window.location.pathname === '/profile';
    const current = onProfile ? 'account' : ownPage();
    menu()?.querySelectorAll('[data-cw-profile-menu-action]').forEach(item => {
      if (item.dataset.cwProfileMenuAction === current) item.setAttribute('aria-current', 'page');
      else item.removeAttribute('aria-current');
    });
  }

  function setOpen(open) {
    const m = menu();
    const b = button();
    if (!m || !b) return;
    m.classList.toggle("hidden", !open);
    b.setAttribute("aria-expanded", open ? "true" : "false");
    if (open) {
      setAccountView('main');
      markCurrentPage();
      sizeMenu();
      focusMenuItem(menuItems()[0]);
    }
  }

  function close() {
    setOpen(false);
  }

  function toggle(event) {
    event?.preventDefault?.();
    event?.stopPropagation?.();
    const m = menu();
    if (!m) return;
    setOpen(m.classList.contains("hidden"));
  }

  function openProfileTab(tab) {
    const path = ["overview", "collection", "history", "ratings", "playback", "watchlist"].includes(tab) ? "/hub" : "/profile";
    if (window.location?.pathname === path) {
      if (window.location.hash !== `#${tab}`) window.location.hash = tab;
      else {
        try { window.dispatchEvent(new HashChangeEvent("hashchange")); }
        catch { window.dispatchEvent(new Event("hashchange")); }
      }
      return;
    }
    window.location.href = `${path}#${tab}`;
  }

  async function logout() {
    try {
      await fetch("/api/app-auth/logout", {
        method: "POST",
        credentials: "same-origin",
        cache: "no-store",
      });
    } catch {}
    window.location.href = "/login";
  }

  document.addEventListener("click", (event) => {
    const toggleButton = event.target?.closest?.("#cw-nav-profile-link");
    if (toggleButton) {
      toggle(event);
      return;
    }
    const view = event.target?.closest?.('#cw-profile-menu [data-cw-account-view]');
    if (view) {
      event.preventDefault();
      event.stopPropagation();
      setAccountView(view.dataset.cwAccountView);
      sizeMenu();
      focusMenuItem(menuItems()[0]);
      return;
    }
    const action = event.target?.closest?.("[data-cw-profile-menu-action]");
    if (action) {
      event.preventDefault();
      event.stopPropagation();
      close();
      const value = String(action.dataset.cwProfileMenuAction || "");
      if (value === "account" || value === "preferences") openProfileTab(value);
      else if (OWN_PAGES.includes(value)) window.location.href = `/${value}`;
      else if (value === "help" || value === "about") void openHelpAbout(value);
      else if (value === "logout") void logout();
      return;
    }
    if (!event.target?.closest?.("#cw-nav-profile-menu")) close();
  }, true);

  document.addEventListener("keydown", (event) => {
    const m = menu();
    if (!m) return;
    if (event.target === button() && ['ArrowDown', 'ArrowUp'].includes(event.key)) {
      event.preventDefault();
      setOpen(true);
      if (event.key === 'ArrowUp') focusMenuItem(menuItems().at(-1));
      return;
    }
    if (m.classList.contains('hidden')) return;
    if (event.key === 'Escape') {
      event.preventDefault();
      close();
      button()?.focus();
      return;
    }
    if (!m.contains(event.target)) return;
    const items = menuItems();
    const index = items.indexOf(event.target);
    if (['ArrowDown', 'ArrowUp', 'Home', 'End'].includes(event.key)) {
      event.preventDefault();
      const next = event.key === 'Home' ? 0 : event.key === 'End' ? items.length - 1 : (index + (event.key === 'ArrowDown' ? 1 : -1) + items.length) % items.length;
      focusMenuItem(items[next]);
    }
  }, true);
  document.addEventListener('focusin', event => {
    if (!event.target?.closest?.('#cw-nav-profile-menu')) close();
  });
  window.addEventListener('resize', sizeMenu);
  window.visualViewport?.addEventListener('resize', sizeMenu);

  function initDesktopNavigation() {
    const panel = $('cw-mobile-navigation');
    if (!panel) return;
    const settings = $('tab-settings');
    if (settings) {
      settings.title = T("navigation.tabs.settings");
      settings.setAttribute('aria-label', T("navigation.tabs.settings"));
      const icon = settings.querySelector('.cw-mobile-destination-icon');
      if (icon) icon.classList.add('cw-settings-icon');
    }
    const destinations = ['snapshots','playlists'].map(route => $(`tab-${route}`)).filter(Boolean);
    if (!destinations.length) return;
    const anchors = destinations.map(node => {
      const anchor = document.createComment('');
      node.before(anchor);
      return anchor;
    });
    let host = $('cw-desktop-more');
    if (!host) {
      host = document.createElement('div');
      host.id = 'cw-desktop-more';
      host.className = 'cw-tabmenu';
      host.hidden = true;
      host.innerHTML = '<button id="cw-desktop-more-toggle" class="tab" type="button" aria-haspopup="menu" aria-controls="cw-desktop-more-menu" aria-expanded="false">' + TH("navigation.mobile.more") + '<span class="tab-caret" aria-hidden="true"></span></button><div id="cw-desktop-more-menu" class="cw-menu cw-page-menu hidden" role="menu" aria-labelledby="cw-desktop-more-toggle"></div>';
      anchors[0].before(host);
    }
    const toggle = host.firstElementChild, dropdown = host.lastElementChild;
    const close = () => {
      dropdown.classList.add('hidden');
      toggle.setAttribute('aria-expanded','false');
    };
    toggle.addEventListener('click', () => {
      const open = toggle.getAttribute('aria-expanded') !== 'true';
      close();
      if (open) {
        window.cwCloseSettingsMenu?.();
        window.cwCloseToolsMenu?.();
        dropdown.classList.remove('hidden');
        toggle.setAttribute('aria-expanded','true');
        destinations[0].focus();
      }
    });
    host.addEventListener('click', event => { if (event.target.closest('[role="menuitem"]')) close(); });
    document.addEventListener('click', event => { if (!host.contains(event.target)) close(); }, true);
    host.addEventListener('keydown', event => {
      if (event.key === 'Escape') { close(); toggle.focus(); }
      const index = destinations.indexOf(document.activeElement);
      if (['ArrowDown','ArrowUp','Home','End'].includes(event.key)) {
        event.preventDefault();
        const next = event.key === 'Home' ? 0 : event.key === 'End' ? destinations.length - 1 : (index + (event.key === 'ArrowDown' ? 1 : -1) + destinations.length) % destinations.length;
        dropdown.classList.remove('hidden');
        toggle.setAttribute('aria-expanded','true');
        destinations[next].focus();
      }
    });
    const narrow = window.matchMedia('(min-width: 761px) and (max-width: 1150px)');
    const sync = () => {
      close();
      host.hidden = !narrow.matches;
      destinations.forEach((node,index) => {
        if (narrow.matches) {
          dropdown.append(node);
          node.setAttribute('role','menuitem');
        } else {
          anchors[index].after(node);
          node.removeAttribute('role');
        }
      });
    };
    const active = () => toggle.classList.toggle('active', destinations.some(node => node.classList.contains('active')));
    new MutationObserver(active).observe(dropdown,{subtree:true,attributes:true,attributeFilter:['class']});
    narrow.addEventListener('change',sync);
    sync();
    active();
  }

  let searchModule = null;
  let searchLoad = null;
  function loadSearch() {
    searchLoad ||= import(`/assets/js/global-search.js?v=${encodeURIComponent(window.APP_VERSION || '')}`).then((mod) => (searchModule = mod)).catch((error) => {
      searchLoad = null;
      throw error;
    });
    return searchLoad;
  }
  function openSearch() {
    if (searchModule) return searchModule.open();
    loadSearch().then((mod) => mod.open()).catch(() => {});
  }
  function typingIn(target) {
    return !!target?.closest?.('input, textarea, select, [contenteditable=""], [contenteditable="true"]');
  }
  function modalOpen() {
    return !!document.querySelector('.cx-modal-open') ||
      [...document.querySelectorAll('dialog[open], [aria-modal="true"]')].some(node => node.getClientRects().length);
  }
  function initGlobalSearch() {
    const trigger = $('cw-search-button');
    if (!trigger) return;
    const key = trigger.querySelector('.cw-search-trigger-key');
    if (key && /Mac|iPhone|iPad/.test(navigator.platform || navigator.userAgent || '')) key.textContent = '⌘K';
    const preload = () => { loadSearch().catch(() => {}); };
    trigger.addEventListener('pointerenter', preload, { once: true });
    trigger.addEventListener('pointerdown', preload, { once: true });
    trigger.addEventListener('focus', preload, { once: true });
    trigger.addEventListener('click', openSearch);
    if (window.matchMedia?.('(pointer: coarse)').matches) (window.requestIdleCallback || ((run) => setTimeout(run, 1500)))(preload, { timeout: 4000 });
    document.addEventListener('keydown', (event) => {
      if (event.defaultPrevented || event.isComposing || event.altKey) return;
      const combo = (event.ctrlKey || event.metaKey) && !event.shiftKey && String(event.key).toLowerCase() === 'k';
      const slash = event.key === '/' && !event.ctrlKey && !event.metaKey && !typingIn(event.target) && !modalOpen();
      if (!combo && !slash) return;
      event.preventDefault();
      openSearch();
    });
    let pending = false;
    try { pending = !!window.sessionStorage.getItem('cw.search.jump'); } catch {}
    if (pending) loadSearch().then((mod) => mod.resume()).catch(() => {});
  }

  function initNavigation() {
    initMobileNavigation();
    initMobileBottomNavigation();
    initDesktopNavigation();
    initGlobalSearch();
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", initNavigation, {once: true});
  else initNavigation();

  window.CW = window.CW || {};
  window.CW.AccountMenu = {
    normalizeAvatarUrl,
    setAvatarNode,
    setAvatarUrl(value) {
      setAvatarNode($("cw-nav-profile-avatar"), value);
      setAvatarNode($("profile-avatar-button"), value);
    },
  };
})();
