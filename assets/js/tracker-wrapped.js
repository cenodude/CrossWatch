/* assets/js/tracker-wrapped.js */
/* CrossWatch - A cinematic yearly watch story and downloadable keepsake */
/* Copyright (c) 2025-2026 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */

import {monthNotifications} from "./tracker-month-notifications.js";

const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
const LOCALE = () => (window.CW?.I18n || window.__cwI18n)?.locale;

const esc = value => String(value ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const number = value => Number(value || 0).toLocaleString(LOCALE());
const plays = value => T("tracker.count.play", {count: Number(value) || 0});
const hours = value => T("tracker.wrapped.hours", {value: Math.round(Number(value || 0) / 60)});
const monthName = value => new Date(`${value}-02T12:00:00`).toLocaleDateString(LOCALE(),{month:"short"});
const chapters = ["premiere", "motion", "movies", "series", "streak", "signature", "encore", "keepsake"].map(key => T(`tracker.wrapped.chapters.${key}`));
const imageURL = url => /^https:\/\/image\.tmdb\.org\/t\/p\//.test(url || "") ? url : "";
const emptyArt = '<span class="wr-art-empty" aria-hidden="true">CrossWatch</span>';
const art = (row, backdrop = false) => {
  const size = backdrop ? "w1280" : "w342", identifier = String(row?.ids?.tmdb || "");
  const cached = [row?.[backdrop ? "backdrop" : "poster"],row?.poster,row?.backdrop].map(imageURL).find(Boolean);
  const query = new URLSearchParams({kind:backdrop ? "backdrop" : "poster",size});
  if (backdrop) query.set("av",document.documentElement.dataset.cwArt || "t");
  if (row?.title) query.set("title",row.title);
  if (/^\d{4}$/.test(String(row?.year || ""))) query.set("year",row.year);
  const chosen = new URLSearchParams((window.CW?.ArtChoice?.param?.(row?.type, identifier) || "").slice(1)).get("ov");
  if (chosen) query.set("ov",chosen);
  const fallback = /^\d+$/.test(identifier) && ["movie","show"].includes(row?.type) ? `/art/tmdb/${row.type === "movie" ? "movie" : "tv"}/${identifier}?${query}` : "";
  const url = cached && !chosen ? cached.replace(/\/t\/p\/[^/]+\//, `/t/p/${size}/`) : fallback;
  return url ? `<img src="${esc(url)}"${cached && fallback ? ` data-wr-art-fallback="${esc(fallback)}"` : ""} alt="" loading="lazy" decoding="async">` : emptyArt;
};
function profile() {
  const auth = window.CW?.AuthState?.read?.() || {}, view = window.CW?.OverviewProfile;
  const user = auth.isAdmin && view?.id ? view.profile || {} : auth.user || {};
  return {name:String(user.display_name || user.label || user.username || ""), scope:JSON.stringify([auth.user?.id || auth.user?.username,auth.profileId,auth.role,auth.permissions,auth.isAdmin ? view?.id || "" : ""])};
}
const notices = monthNotifications(() => profile().scope, {yearly:true});
let active;

export function openWrapped({root, instance, label, year = "", openMedia, onClose}) {
  active?.close(false);
  const identity = profile(), previousFocus = document.activeElement, scroll = window.scrollY;
  const host = document.createElement("section");
  host.className = "wr-page";
  host.setAttribute("aria-label", T("tracker.wrapped.open"));
  root.append(host);
  root.classList.add("is-wrapped");
  const reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)");
  let motionFrame = 0, pointer = null;
  let chapter = 0, response = null, report = null, controller, timer, request = 0, attempts = 0, closed = false, personal = false, touch;
  const api = active = {close};
  const isPending = () => !response || response.pending || response.stale || response.error === "review_timeout";
  function leave() {if (isPending()) notices.leave(instance,year,label,identity.scope);}
  function close(restore = true) {
    if (closed) return;
    closed = true;
    leave(); request++; controller?.abort(); clearTimeout(timer); resetMotion();
    observer.disconnect();
    reducedMotion.removeEventListener("change",resetMotion);
    window.removeEventListener("cw:auth-state-changed",changed);
    window.removeEventListener("cw:overview-profile-changed",changed);
    document.removeEventListener("visibilitychange",visibility);
    document.removeEventListener("config-saved",configured);
    host.remove(); root.classList.remove("is-wrapped");
    if (active === api) active = null;
    if (restore) {window.scrollTo({top:scroll,behavior:"instant"}); previousFocus?.focus({preventScroll:true});}
    onClose?.(restore);
  }
  const observer = new MutationObserver(() => {if (root.hidden || root.classList.contains("hidden")) close(false);});
  observer.observe(root,{attributes:true,attributeFilter:["class","hidden"]});
  const changed = () => {if (profile().scope !== identity.scope) close(false);};
  const visibility = () => {host.classList.toggle("wr-paused",document.hidden); if (document.hidden) resetMotion(); if (!document.hidden && isPending()) {attempts = 0; load();}};
  const configured = () => load();
  window.addEventListener("cw:auth-state-changed",changed);
  window.addEventListener("cw:overview-profile-changed",changed);
  document.addEventListener("visibilitychange",visibility);
  document.addEventListener("config-saved",configured);

  function fireworks() {
    return `<div class="wr-fireworks" aria-hidden="true">${[0,1,2].map(b=>`<div class="wr-burst" style="--burst:${b}">${Array.from({length:16},(_,i)=>`<i style="--angle:${i * 22.5}deg"></i>`).join("")}</div>`).join("")}</div>`;
  }
  function heading(kicker, title, detail = "") {
    return `<p class="wr-kicker">${kicker}</p><h1 tabindex="-1">${title}</h1>${detail ? `<p class="wr-intro">${detail}</p>` : ""}`;
  }
  function cards(rows, limit = 5, offset = 0) {
    return `<div class="wr-cards">${rows.slice(0,limit).map((row,i)=>`<button type="button" data-wr-title="${esc(row.key)}" class="wr-card" style="--rank:${i}"><span class="wr-cover">${art(row)}<b>${String(i+offset+1).padStart(2,"0")}</b></span><strong>${esc(row.title)}</strong><small>${plays(row.plays)}${row.type === "show" ? ` · ${TH("tracker.wrapped.distinctEpisodes", {count: Number(row.episodes) || 0})}` : ""}</small></button>`).join("")}</div>`;
  }
  function stats() {
    return `<div class="wr-stats">${[[number(report.plays),T("tracker.wrapped.playsWord", {count: Number(report.plays) || 0})],[hours(report.minutes),T("tracker.wrapped.estimatedTime")],[number(report.active_days),T("tracker.wrapped.activeDays", {count: Number(report.active_days) || 0})]].map(([value,title])=>`<div><strong>${value}</strong><span>${title}</span></div>`).join("")}</div>`;
  }
  function content() {
    const movies = report.titles.filter(t=>t.type === "movie"), shows = report.titles.filter(t=>t.type === "show");
    if (chapter === 0) return `${fireworks()}<div class="wr-premiere">${heading(TH("tracker.wrapped.k.presents"), `${esc(year)}<span>${TH("tracker.wrapped.premiereLine1")}<br>${TH("tracker.wrapped.premiereLine2")}</span>`, TH(report.current ? "tracker.wrapped.premiereSoFar" : "tracker.wrapped.premiereStory", {name: identity.name || label}))}<div class="wr-reel">${report.titles.slice(0,7).map((row,i)=>`<div style="--rank:${i}">${art(row)}</div>`).join("")}</div><button type="button" class="wr-primary" data-wr="next">${TH("tracker.wrapped.unwrap", {year: String(year)})} <span aria-hidden="true">↗</span></button></div>`;
    if (chapter === 1) {
      const max = Math.max(1,...report.months.map(m=>m.plays));
      return `${heading(TH("tracker.wrapped.k.months"), TH("tracker.wrapped.motionTitle"), TH("tracker.wrapped.motionIntro"))}${stats()}<div class="wr-months" aria-label="${TH("tracker.wrapped.playsByMonth")}">${report.months.map(m=>`<div title="${esc(monthName(m.month))}: ${plays(m.plays)}"><strong>${number(m.plays)}</strong><span style="--height:${m.plays/max*100}%"></span><small>${esc(monthName(m.month))}</small></div>`).join("")}</div><div class="wr-calendar" aria-label="${TH("tracker.wrapped.dailyActivity")}">${report.days.map(day=>`<i class="${day.movies+day.episodes ? "is-active" : ""}" title="${day.date}: ${plays(day.movies+day.episodes)}" style="--activity:${Math.min(1,(day.movies+day.episodes)/8)}"></i>`).join("")}</div>`;
    }
    if (chapter === 2) return `${heading(TH("tracker.wrapped.k.bigScreen"), movies.length ? `${TH("tracker.wrapped.moviesCount", {count: movies.length})}<br>${TH("tracker.wrapped.manyWorlds")}` : TH("tracker.wrapped.differentYear"), movies.length ? TH("tracker.wrapped.moviesIntro") : TH("tracker.wrapped.noMovies"))}${cards(movies)}${movies.length > 5 ? `<details class="wr-gallery"><summary>${TH("tracker.wrapped.seeAllMovies", {count: movies.length})}</summary>${cards(movies.slice(5),movies.length,5)}</details>` : ""}`;
    if (chapter === 3) {
      const lead = shows[0];
      return lead ? `${heading(TH("tracker.wrapped.k.leading"), esc(lead.title), TH("tracker.wrapped.leadingIntro"))}<button type="button" class="wr-feature" data-wr-title="${esc(lead.key)}">${art(lead,true)}<span><strong>${plays(lead.plays)}</strong><small>${TH("tracker.wrapped.distinctEpisodes", {count: Number(lead.episodes) || 0})} · ${TH("tracker.wrapped.estimatedHours", {hours: hours(lead.minutes)})}</small><b>${TH("tracker.wrapped.openCard")} ↗</b></span></button>${cards(shows.slice(1),4,1)}` : heading(TH("tracker.wrapped.k.leading"), TH("tracker.wrapped.moviesYear"), TH("tracker.wrapped.noEpisodes"));
    }
    if (chapter === 4) {
      const busiest = report.months.reduce((a,b)=>b.plays>a.plays?b:a), date = value => { if (!value) return ""; const day = new Date(`${value}T12:00:00Z`), options = {month:"short",day:"numeric",timeZone:"UTC"}; return window.CW?.ProfileDateTime?.format?.(day, options) ?? day.toLocaleDateString(LOCALE(), options); };
      return `${heading(TH("tracker.wrapped.k.streak"), TH("tracker.wrapped.oneMoreDay"))}<div class="wr-streak-art" aria-hidden="true"><svg viewBox="0 0 400 400"><circle cx="200" cy="200" r="170"/><circle cx="200" cy="200" r="130"/><circle cx="200" cy="200" r="85"/><path d="M200 30a170 170 0 1 1-162 222"/>${Array.from({length:12},(_,i)=>`<circle class="wr-streak-star" cx="${200+170*Math.cos(i*Math.PI/6)}" cy="${200+170*Math.sin(i*Math.PI/6)}" r="${i%3===0?6:3}"/>`).join("")}<path class="wr-streak-flash" d="m218 110-70 105h48l-14 75 70-110h-48Z"/></svg></div><div class="wr-streak"><strong>${number(report.streak)}</strong><span>${TH("tracker.wrapped.consecutiveDays", {count: Number(report.streak) || 0})}</span></div><p class="wr-intro">${esc(date(report.streak_start))} — ${esc(date(report.streak_end))}</p><div class="wr-callout"><span>${TH("tracker.wrapped.busiestMonth")}</span><strong>${esc(monthName(busiest.month))}</strong><span>${esc(plays(busiest.plays))} · ${TH("tracker.wrapped.estimatedHours", {hours: hours(busiest.minutes)})}</span></div>`;
    }
    if (chapter === 5) {
      const blocks = [report.hours.slice(5,12).reduce((a,b)=>a+b,0),report.hours.slice(12,18).reduce((a,b)=>a+b,0),report.hours.slice(18,22).reduce((a,b)=>a+b,0),[...report.hours.slice(22),...report.hours.slice(0,5)].reduce((a,b)=>a+b,0)];
      const peak = blocks.indexOf(Math.max(...blocks)), weekend = report.weekdays[5]+report.weekdays[6];
      const names = ["morning", "afternoon", "evening", "afterDark"].map(key => TH(`tracker.wrapped.signatures.${key}`));
      return `${heading(TH("tracker.wrapped.k.signature"), names[peak], TH("tracker.wrapped.signatureIntro"))}<div class="wr-signature">${blocks.map((value,i)=>`<div><span>${["05–12","12–18","18–22","22–05"][i]}</span><i style="--share:${value/report.plays*100}%"></i><strong>${Math.round(value/report.plays*100)}%</strong></div>`).join("")}</div><div class="wr-callout"><strong>${TH("tracker.wrapped.weekends", {percent: `${Math.round(weekend/report.plays*100)}%`})}</strong><span>${TH("tracker.wrapped.moviePlays", {count: report.days.reduce((n,d)=>n+d.movies,0)})} · ${TH("tracker.count.episodePlay", {count: report.days.reduce((n,d)=>n+d.episodes,0)})}</span></div><div class="wr-genres">${report.genres.slice(0,4).map(g=>`<span>${esc(g.name)} <b>${TH("tracker.count.title", {count: Number(g.count) || 0})}</b></span>`).join("")}</div><p class="wr-fine">${TH("tracker.wrapped.timezoneNote", {timezone: report.timezone})}</p>`;
    }
    if (chapter === 6) {
      const replays = report.titles.filter(t=>t.replays>0).sort((a,b)=>b.replays-a.replays);
      return `${heading(TH("tracker.wrapped.k.encore"), report.replays ? TH("tracker.wrapped.returnVisits", {count: Number(report.replays) || 0}) : TH("tracker.wrapped.anotherStory"), TH("tracker.wrapped.replaysNote"))}${cards(replays,3)}<div class="wr-bookends">${[[report.first,TH("tracker.wrapped.openingScene")],[report.last,report.current ? TH("tracker.wrapped.latestScene") : TH("tracker.wrapped.closingScene")]].map(([event,title])=>{
        const row=report.titles.find(t=>t.key===event?.title_key);
        return row ? `<button type="button" data-wr-title="${esc(row.key)}">${art(row,true)}<span><small>${title} · ${esc(event.date.slice(0,10))}</small><strong>${esc(row.title)}</strong></span></button>` : "";
      }).join("")}</div>`;
    }
    return `${fireworks()}${heading(TH(report.current ? "tracker.wrapped.k.unfolding" : "tracker.wrapped.k.thatWas"), `${TH("tracker.wrapped.yourYear", {year: String(year)})}<br><em>${TH("tracker.wrapped.wrappedWord")}</em>`, TH(report.current ? "tracker.wrapped.keepWatching" : "tracker.wrapped.sameTime"))}${stats()}<div class="wr-keepsake"><span>${TH("tracker.wrapped.keepsakeKicker", {year: String(year)})}</span><strong>${esc(shows[0]?.title || movies[0]?.title || T("tracker.wrapped.yearInStories"))}</strong><small>${TH("tracker.count.movie", {count: Number(report.movies) || 0})} · ${TH("tracker.wrapped.seriesCount", {count: Number(report.shows) || 0})} · ${TH("tracker.wrapped.streakDays", {count: Number(report.streak) || 0})}</small></div><div class="wr-export"><label><input type="checkbox" data-wr-personal${personal ? " checked" : ""}> ${TH("tracker.wrapped.includeName", {name: identity.name || label})}</label><button type="button" class="wr-primary" data-wr="download">${TH("tracker.wrapped.save")} <span aria-hidden="true">↓</span></button><span role="status" data-wr-export-status></span></div>`;
  }
  function navigation() {
    const glyphs = ["m9 5 11 7-11 7Z", "M4 19V9m5 10V4m6 15v-8m5 8V6", "M4 4h16v16H4ZM4 9h16M8 4v5m8-5v5", "M3 5h18v13H3Zm5 17h8", "m13 2-8 12h6l-1 8 9-13h-7Z", "M12 3a9 9 0 1 0 9 9 7 7 0 0 1-9-9Z", "M4 7h12a5 5 0 0 1 0 10H8m0-14L4 7l4 4", "M4 8h16v12H4ZM2 5h20v4H2Zm10 0v15M12 5C5 5 6-1 9 2Zm0 0c7 0 6-6 3-3Z"];
    const arrow = direction => `<svg viewBox="0 0 32 32" aria-hidden="true"><circle cx="16" cy="16" r="14"/><path d="${direction === "previous" ? "m17 10-6 6 6 6m-6-6h11" : "m15 10 6 6-6 6m6-6H10"}"/></svg>`;
    return `<nav class="wr-navigation" aria-label="${TH("tracker.wrapped.chaptersLabel")}"><button type="button" class="wr-edge wr-edge-previous" data-wr="previous" aria-label="${TH("tracker.wrapped.previousChapter")}"${chapter===0 ? " disabled" : ""}>${arrow("previous")}<span>${TH("tracker.wrapped.previousScene")}</span></button><div class="wr-dock"><p class="wr-chapter-caption"><span>${esc(chapters[chapter])}</span><span>${String(chapter+1).padStart(2,"0")} <i>/ 08</i></span></p><div class="wr-chapters">${chapters.map((name,i)=>`<button type="button" data-wr-chapter="${i}" class="wr-chapter${i<chapter?" is-seen":""}" aria-label="${TH("tracker.wrapped.chapterLabel", {n: String(i+1), name})}"${i===chapter?' aria-current="step"':""}><svg viewBox="0 0 24 24" aria-hidden="true"><path d="${glyphs[i]}"/></svg><span class="wr-chapter-preview" aria-hidden="true">${art(report.titles[i%report.titles.length])}<b>${String(i+1).padStart(2,"0")}</b><span>${esc(name)}</span></span><i class="wr-chapter-track" aria-hidden="true"></i></button>`).join("")}</div></div><button type="button" class="wr-edge wr-edge-next" data-wr="next" aria-label="${TH("tracker.wrapped.nextChapter")}"${chapter===7 ? " disabled" : ""}>${arrow("next")}<span>${TH("tracker.wrapped.nextScene")}</span></button></nav>`;
  }
  function resetMotion() {
    cancelAnimationFrame(motionFrame); motionFrame = 0; pointer = null;
    const stage = host.querySelector(".wr-stage");
    for (const name of ["--wr-light-x","--wr-light-y","--wr-drift-x","--wr-drift-y"]) stage?.style.removeProperty(name);
  }
  function render(focus = false) {
    const active = document.activeElement, ownedFocus = host.contains(active), scrollTop = window.scrollY;
    const attribute = ["data-wr", "data-wr-title", "data-wr-chapter", "data-wr-year", "data-wr-personal"].find(name => active?.hasAttribute(name));
    const selector = attribute ? `[${attribute}="${CSS.escape(active.getAttribute(attribute))}"]` : active?.matches(".wr-gallery>summary") ? ".wr-gallery>summary" : "h1";
    const focusIndex = [...host.querySelectorAll(selector)].indexOf(active);
    const expanded = host.querySelector(".wr-gallery")?.open, inputValue = active?.value;
    resetMotion();
    host.dataset.chapter = String(chapter);
    const pending = response?.pending || response?.stale, playable = report?.plays && !response?.disabled;
    host.innerHTML = `<nav class="wr-toolbar" aria-label="${TH("tracker.wrapped.controls")}"><button type="button" data-wr="close">← ${TH("navigation.tabs.tracker")}</button><span class="wr-wordmark"><span class="cw-wordmark">CrossWatch<span class="brand-dot" aria-hidden="true">.</span></span> <b>WRAPPED</b></span><label>${TH("tracker.list.colYear")} <input type="number" min="1900" max="${esc(response?.current_year || new Date().getFullYear())}" value="${esc(year)}" aria-label="${TH("tracker.wrapped.yearLabel")}" data-wr-year></label></nav><div class="wr-stage${playable ? " wr-story" : ""}"><div class="wr-content">${response?.disabled ? heading(TH("tracker.wrapped.k.wrapped"), TH("tracker.wrapped.off"), TH("tracker.wrapped.offHint")) : report ? report.plays ? content() : heading(TH("tracker.wrapped.k.blank"), TH("tracker.wrapped.awaits", {year: String(year)}), TH("tracker.wrapped.noWatches")) : `${heading(TH("tracker.wrapped.k.wrapped"), TH(response?.error ? "tracker.wrapped.intermission" : "tracker.wrapped.preparing"), TH(response?.error ? "tracker.wrapped.historySafe" : "tracker.wrapped.preparingHint"))}<span class="wr-loader" aria-hidden="true"></span>`}</div>${playable ? navigation() : ""}</div><div class="wr-status" role="status">${response?.error ? `<span>${TH("tracker.wrapped.updateFailed")}</span> <button type="button" data-wr="retry">${TH("common.actions.tryAgain")}</button>` : pending && report ? TH("tracker.wrapped.updating") : ""}</div>${playable ? `<p class="wr-fine">${report.current ? `${TH("tracker.wrapped.yearSoFar")} ` : ""}${TH("tracker.wrapped.estimateNote", {timed: Number(report.timed) || 0, plays: Number(report.plays) || 0})}</p>` : ""}`;
    if (!focus) {
      const gallery = host.querySelector(".wr-gallery");
      if (gallery && expanded) gallery.open = true;
      if (ownedFocus) {
        const target = host.querySelectorAll(selector)[focusIndex] || host.querySelector("h1");
        if (attribute === "data-wr-year" && target?.matches("input")) target.value = inputValue;
        target?.focus({preventScroll:true});
      }
      window.scrollTo({top:scrollTop,behavior:"instant"});
    } else host.querySelector("h1")?.focus({preventScroll:true});
  }
  function move(next) {
    if (!report?.plays || response?.disabled) return;
    next = Math.max(0,Math.min(7,next));
    if (next === chapter) return;
    host.style.setProperty("--wr-direction",next > chapter ? 1 : -1);
    chapter = next; render(true);
    host.scrollIntoView({behavior:"instant",block:"start"});
  }
  async function load(next = year, initial = false) {
    if (closed) return;
    if (initial && next !== year) {leave(); report = null; response = null; year = next; chapter = 0; attempts = 0;}
    notices.viewing(instance,next);
    clearTimeout(timer); controller?.abort(); controller = new AbortController(); const id=++request;
    if (!response) render();
    const currentController=controller, timeout=setTimeout(()=>currentController.abort(),15000);
    try {
      const res=await fetch(`/api/tracker/overview/wrapped?provider_instance=${encodeURIComponent(instance)}&year=${encodeURIComponent(next)}`,{credentials:"same-origin",cache:"no-store",signal:controller.signal});
      if (!res.ok) {if ([401,403,404].includes(res.status)) report=null; throw new Error("unavailable");}
      const data=await res.json(); if (closed || id!==request) return;
      const prior=response; response=data; year=data.year || year;
      if (data.disabled) report=null;
      else if (data.report) report=data.report;
      notices.viewing(instance,year);
      if (!prior || prior.generated!==data.generated || prior.pending!==data.pending || prior.stale!==data.stale || prior.error!==data.error || prior.disabled!==data.disabled || initial) render(!prior);
      if ((data.pending || data.stale) && !data.error && ++attempts<30) timer=setTimeout(()=>{if (!document.hidden) load();},Math.min(10000,1500+attempts*500));
      else if (!data.disabled && (data.pending || data.stale || !report) && !data.error) {response={...data,pending:false,error:"review_timeout"};render();}
    } catch {
      if (closed || id!==request) return;
      response={...response,error:"review_unavailable"};render();
    } finally {clearTimeout(timeout);}
  }
  async function download() {
    const button=host.querySelector('[data-wr="download"]'), status=host.querySelector('[data-wr-export-status]');
    button.disabled=true;
    try {
      const canvas=document.createElement("canvas"); canvas.width=1200; canvas.height=1600;
      const ctx=canvas.getContext("2d");
      const gradient=ctx.createLinearGradient(0,0,1200,1600);gradient.addColorStop(0,"#10131e");gradient.addColorStop(1,"#382443");ctx.fillStyle=gradient;ctx.fillRect(0,0,1200,1600);
      ctx.strokeStyle="#eac475";ctx.lineWidth=2;
      for (const [x,y] of [[980,240],[180,1110]]) for(let i=0;i<24;i++){const angle=i*Math.PI/12;ctx.beginPath();ctx.moveTo(x+Math.cos(angle)*35,y+Math.sin(angle)*35);ctx.lineTo(x+Math.cos(angle)*150,y+Math.sin(angle)*150);ctx.stroke();}
      const line=(text,y,size,color="#f6e9c6")=>{ctx.font=`700 ${size}px sans-serif`;ctx.fillStyle=color;ctx.fillText(text,90,y,1020);};
      line(T("tracker.wrapped.k.wrapped"),130,30);line(year,450,210);line(report.current?T("tracker.wrapped.myYearSoFar"):T("tracker.wrapped.whatAYear"),550,45);
      if(personal)line(identity.name || label,640,38);
      line(plays(report.plays),820,80);line(T("tracker.wrapped.estimatedTimeValue",{hours:hours(report.minutes)}),920,45);line(`${T("tracker.count.movie",{count:Number(report.movies)||0})} · ${T("tracker.wrapped.seriesCount",{count:Number(report.shows)||0})}`,1000,40);line(T("tracker.wrapped.streakDays",{count:Number(report.streak)||0}),1080,40);
      const top=report.titles[0];if(top){line(T("tracker.wrapped.mostPlayed"),1240,24);line(top.title,1310,48);}
      line(T("tracker.wrapped.tagline"),1470,26);line(T("tracker.wrapped.knownRuntimes",{timed:Number(report.timed)||0,plays:Number(report.plays)||0}),1520,20,"#c4bdc8");
      const blob=await new Promise(resolve=>canvas.toBlob(resolve,"image/png"));if(!blob)throw new Error("export");
      const url=URL.createObjectURL(blob),link=document.createElement("a");link.href=url;link.download=`CrossWatch-Wrapped-${year}.png`;link.click();setTimeout(()=>URL.revokeObjectURL(url),1000);
      status.textContent=T("tracker.wrapped.ready");
    } catch {status.textContent=T("tracker.wrapped.createFailed");} finally {button.disabled=false;}
  }
  host.addEventListener("click",event=>{
    const button=event.target.closest("button");if(!button || button.disabled)return;
    if(button.hasAttribute("data-wr-chapter")){move(Number(button.dataset.wrChapter));return;}
    if(button.dataset.wrTitle){const row=report?.titles.find(t=>t.key===button.dataset.wrTitle);if(row)openMedia?.(row);return;}
    if(button.dataset.wr==="close")close();
    if(button.dataset.wr==="next")move(chapter+1);
    if(button.dataset.wr==="previous")move(chapter-1);
    if(button.dataset.wr==="retry"){attempts=0;load();}
    if(button.dataset.wr==="download")download();
  });
  host.addEventListener("change",event=>{
    const el=event.target;
    if(el.matches("[data-wr-year]") && el.checkValidity() && /^\d{4}$/.test(el.value))load(el.value,true);
    if(el.matches("[data-wr-personal]"))personal=el.checked;
  });
  host.addEventListener("keydown",event=>{
    if(event.target.closest("input,select,textarea") || event.target.closest('[role="dialog"]'))return;
    if(event.key==="ArrowRight" || event.key==="ArrowLeft"){event.preventDefault();move(chapter+(event.key==="ArrowRight"?1:-1));}
  });
  reducedMotion.addEventListener("change",resetMotion);
  host.addEventListener("pointermove",event=>{
    if (event.pointerType !== "mouse" || reducedMotion.matches || document.hidden) return;
    const stage=event.target.closest(".wr-stage");
    if (!stage) {resetMotion(); return;}
    pointer={stage,x:event.clientX,y:event.clientY};
    if (motionFrame) return;
    motionFrame=requestAnimationFrame(()=>{
      motionFrame=0;
      if (!pointer || closed) return;
      const {stage,x,y}=pointer,rect=stage.getBoundingClientRect(),dx=(x-rect.left)/rect.width,dy=(y-rect.top)/rect.height;
      stage.style.setProperty("--wr-light-x",`${dx*100}%`);stage.style.setProperty("--wr-light-y",`${dy*100}%`);
      stage.style.setProperty("--wr-drift-x",`${(dx-.5)*18}px`);stage.style.setProperty("--wr-drift-y",`${(dy-.5)*18}px`);
    });
  });
  host.addEventListener("pointerleave",resetMotion);
  host.addEventListener("touchstart",event=>{touch=event.target.closest("button,input,select,summary")?null:event.touches[0];},{passive:true});
  host.addEventListener("touchend",event=>{const end=event.changedTouches[0];if(touch && Math.abs(end.clientX-touch.clientX)>70 && Math.abs(end.clientY-touch.clientY)<50)move(chapter+(end.clientX<touch.clientX?1:-1));touch=null;},{passive:true});
  host.addEventListener("error",event=>{
    const img=event.target;
    if (!(img instanceof HTMLImageElement)) return;
    const fallback=img.dataset.wrArtFallback;
    if (fallback) {delete img.dataset.wrArtFallback;img.src=fallback;}
    else img.outerHTML=emptyArt;
  },true);
  render();load();
  return api;
}
