/* tests/ui-layout-test-helper.mjs */
/* CrossWatch - Saved layout for browser tests without the Python pages */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

export function savedLayout(shortcuts = null) {
  const blocks = () => ({hub_overview:{order:[], hidden:[]}, hub_tabs:{order:[], hidden:[]}});
  const layout = {set:shortcuts ? ['phone.phone_nav'] : [], defaults:{}, desktop:blocks(), phone:{...blocks(), sync_phone:{order:['results', 'statistics'], hidden:['results']}, phone_nav:{shortcuts:shortcuts || [], labels:'default'}}};
  return {
    layout,
    attribute: () => `data-cw-layout="${JSON.stringify(layout).replaceAll('"', '&quot;')}"`,
    save(change = {}) {
      for (const [device, surfaces] of Object.entries(change)) for (const [name, value] of Object.entries(surfaces)) {
        Object.assign(layout[device][name], value);
        if (!layout.set.includes(`${device}.${name}`)) layout.set.push(`${device}.${name}`);
      }
      return {ok:true, layout};
    },
  };
}

export const phoneShortcuts = page => page.evaluate(() => window.CW.PhoneNav.current());

export const chooseShortcut = (page, index, route) => page.evaluate(async ({index, route}) => {
  const shortcuts = window.CW.PhoneNav.current();
  shortcuts[index] = route;
  await window.CW.UILayout.save({phone:{phone_nav:{shortcuts}}});
}, {index, route});
