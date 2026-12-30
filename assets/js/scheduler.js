/* assets/js/scheduler.js */
/* CrossWatch - Advanced Scheduling UI */
/* Copyright (c) 2025-2027 CrossWatch / Cenodude (https://github.com/cenodude/CrossWatch) */
(() => {
  "use strict";
  if (window.__SCHED_UI_INIT__) return; window.__SCHED_UI_INIT__ = true;
  window.cwSchedulingLoaded = false;
  const T = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.t?.(key, vars) ?? key;
  const TH = (key, vars) => (window.CW?.I18n || window.__cwI18n)?.html?.(key, vars) ?? key;
  const COL_KEYS = { Actions: "actions", Active: "active", After: "after", Days: "days", Feature: "feature", Provider: "provider", Remove: "remove", "Sync pair": "syncPair", Time: "time", Source: "source", Event: "event", Filters: "filters", Action: "action", Guardrails: "guardrails" };
  const colCaption = (label) => COL_KEYS[label] ? T(`scheduler.col.${COL_KEYS[label]}`) : label;
  const authSetupPending = () => window.cwIsAuthSetupPending?.() === true;

  // tiny helpers
  const $ = (s, r = document) => r.querySelector(s);
  const el = (t, c) => Object.assign(document.createElement(t), c ? { className: c } : {});

  const fieldKey = (value, fallback = "field") => String(value || fallback).replace(/[^a-z0-9_-]+/gi, "_");

  // stable id (UUID when possible)
  const genId = (() => {
    const withCrypto = () => {
      try {
        const b = new Uint8Array(16); crypto.getRandomValues(b);
        b[6] = (b[6] & 0x0f) | 0x40; b[8] = (b[8] & 0x3f) | 0x80;
        const h = [...b].map(x => x.toString(16).padStart(2, "0"));
        return `${h.slice(0,4).join("")}-${h.slice(4,6).join("")}-${h.slice(6,8).join("")}-${h.slice(8,10).join("")}-${h.slice(10).join("")}`;
      } catch { return null; }
    };
    return () => crypto?.randomUUID?.() || withCrypto() || `id_${Date.now().toString(36)}_${Math.random().toString(36).slice(2,10)}`;
  })();

  // styles (once)
  document.head.appendChild(Object.assign(el("style"), { id: "sch-css", textContent: `
#sec-scheduling{--sch-shell-bg:#101217;--sch-card-bg:#15181E;--sch-card-bg-soft:#191C23;--sch-input-bg:#101217;--sch-input-bg-hover:#20242C;--sch-border:#292D36;--sch-border-soft:#292D36;--sch-shadow:none;--sch-fg:#F1F3F5;--sch-fg-soft:#9299A6}
#sec-scheduling .cw-subpanel[data-sub]{display:none;padding-top:6px}
#sec-scheduling .cw-subpanel[data-sub].active{display:grid}
#sec-scheduling .cw-subpanel[data-sub="basic"] .auth-card,#schAdv,#schWebhooks{position:relative;border:1px solid var(--sch-border);border-radius:22px;background:var(--sch-shell-bg);box-shadow:var(--sch-shadow);overflow:hidden}
#sec-scheduling .cw-subpanel[data-sub="basic"] .auth-card::before,#schAdv::before,#schWebhooks::before{content:none;display:none}
#sec-scheduling .cw-subpanel[data-sub="basic"] .auth-card-fields{position:relative;z-index:1;display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px;padding:16px}
#sec-scheduling .cw-subpanel[data-sub="basic"] .field{display:grid;gap:8px;padding:14px 16px;border:1px solid var(--sch-border-soft);border-radius:14px;background:var(--sch-card-bg);box-shadow:none}
#sec-scheduling .cw-subpanel[data-sub="basic"] .field:first-child{grid-column:1 / -1}
#sec-scheduling .cw-subpanel[data-sub="basic"] .field>.muted{margin:0!important;font-size:11px;font-weight:800;letter-spacing:.14em;text-transform:uppercase;color:var(--sch-fg-soft)}
#sec-scheduling .cw-subpanel[data-sub="basic"] .field>.muted .th-help{display:inline-flex;align-items:center;gap:8px;line-height:1.15;vertical-align:middle}
#sec-scheduling .cw-subpanel[data-sub="basic"] .sch-help{position:relative;display:inline-flex;align-items:center;justify-content:center;width:24px;height:24px;min-width:24px;padding:0;border-radius:999px;border:0;background:transparent;color:var(--sch-fg-soft);cursor:help;box-shadow:none;vertical-align:middle}
#sec-scheduling .cw-subpanel[data-sub="basic"] .sch-help::before{content:"help";font-family:"Material Symbols Rounded","Material Symbols Outlined","Segoe UI Symbol",sans-serif;font-size:20px;line-height:1}
#sec-scheduling .cw-subpanel[data-sub="basic"] .sch-help:focus-visible{outline:none;box-shadow:0 0 0 3px rgba(124,92,255,.18)}
#sec-scheduling .cw-subpanel[data-sub="basic"] .auth-card-notes{margin-top:0;color:var(--sch-fg-soft);font-size:12px;line-height:1.45}
#sec-scheduling .cw-subpanel[data-sub="basic"] select,#sec-scheduling .cw-subpanel[data-sub="basic"] input[type=time],#sec-scheduling .cw-subpanel[data-sub="basic"] input[type=number],.sch-adv select,.sch-adv input[type=time],.sch-adv input[type=number],.sch-adv input[type=text],.sch-adv input[type=url]{width:100%;min-height:46px;padding:0 14px;border:1px solid var(--sch-border);border-radius:12px;background:var(--sch-input-bg);color:var(--sch-fg);box-shadow:none;transition:border-color .14s ease,background .14s ease,box-shadow .14s ease}
#sec-scheduling .cw-subpanel[data-sub="basic"] select:hover,#sec-scheduling .cw-subpanel[data-sub="basic"] input[type=time]:hover,#sec-scheduling .cw-subpanel[data-sub="basic"] input[type=number]:hover,.sch-adv select:hover,.sch-adv input[type=time]:hover,.sch-adv input[type=number]:hover,.sch-adv input[type=text]:hover,.sch-adv input[type=url]:hover{border-color:#3A3F4A;background:var(--sch-input-bg-hover)}
#sec-scheduling .cw-subpanel[data-sub="basic"] select:focus,#sec-scheduling .cw-subpanel[data-sub="basic"] input[type=time]:focus,#sec-scheduling .cw-subpanel[data-sub="basic"] input[type=number]:focus,.sch-adv select:focus,.sch-adv input[type=time]:focus,.sch-adv input[type=number]:focus,.sch-adv input[type=text]:focus,.sch-adv input[type=url]:focus{outline:none;border-color:rgba(124,92,255,.58);box-shadow:0 0 0 3px rgba(124,92,255,.18)}
.sch-adv{padding:16px}
.sch-webhooks [data-webhook-format-for]{display:none!important}
.sch-webhooks[data-payload-format="crosswatch"] [data-webhook-format-for~="crosswatch"],.sch-webhooks[data-payload-format="notifiarr"] [data-webhook-format-for~="notifiarr"],.sch-webhooks[data-payload-format="pushover"] [data-webhook-format-for~="pushover"],.sch-webhooks[data-payload-format="ntfy"] [data-webhook-format-for~="ntfy"]{display:grid!important}
.sch-webhooks .cx-toggle[data-checked="true"] .cx-toggle-ui{background:linear-gradient(180deg,rgba(42,202,126,0.34),rgba(28,136,87,0.28));border-color:rgba(34,197,94,0.42)}
.sch-webhooks .cx-toggle[data-checked="true"] .cx-toggle-ui:after{transform:translateX(20px)}
.sch-webhooks .cx-toggle[data-checked="true"] .cx-toggle-state{color:#d9fff0;border-color:rgba(34,197,94,0.26);background:rgba(34,197,94,0.12)}
.sch-webhooks .cx-toggle[data-checked="true"] .cx-toggle-state:before{content:"On"}
.sch-adv .cw-panel-head{position:relative;z-index:1;display:flex;align-items:center;min-height:104px;margin:0 0 14px;padding:14px 16px;border:none;border-radius:0;background:transparent;box-shadow:none}
.sch-adv .cw-panel-head .cx-toggle{margin-top:20px}
.sch-adv .mini,.sch-adv .status{position:relative;z-index:1}
.sch-adv .mini{font-size:12px;color:var(--sch-fg-soft)}
.sch-adv .status{display:flex;align-items:center;min-height:22px;font-size:12px;font-weight:700;color:var(--sch-fg-soft)}
.sch-adv .status:empty,.sch-adv .status.is-empty{display:none!important}
.sch-adv-section{position:relative;z-index:1;display:grid;gap:10px;margin-top:14px;padding:14px;border:1px solid var(--sch-border-soft);border-radius:14px;background:var(--sch-card-bg-soft);box-shadow:none}
.sch-adv-section:first-of-type{margin-top:0}
.sch-adv-section-head{display:flex;align-items:flex-start;justify-content:space-between;gap:12px;flex-wrap:wrap}
.sch-adv-section-title{font-size:12px;font-weight:900;letter-spacing:.12em;text-transform:uppercase;color:var(--sch-fg)}
.sch-adv-section-copy{max-width:70ch;font-size:12px;line-height:1.45;color:var(--sch-fg-soft)}
.sch-adv-section-copy.sch-workflow-intro{max-width:none}
.sch-adv table{position:relative;z-index:1;width:100%;border-collapse:separate;border-spacing:0 10px;margin-top:0;table-layout:fixed}
.sch-adv thead th{padding:0 10px 6px;text-align:left;font-size:11px;font-weight:800;letter-spacing:.12em;text-transform:uppercase;color:var(--sch-fg-soft);border-bottom:none}
.sch-adv .th-help{display:inline-flex;align-items:center;gap:8px;line-height:1.15;vertical-align:middle}
.sch-adv .sch-help{position:relative;display:inline-flex;align-items:center;justify-content:center;width:24px;height:24px;min-width:24px;padding:0;border-radius:999px;border:0;background:transparent;color:var(--sch-fg-soft);cursor:help;box-shadow:none;vertical-align:middle}
.sch-adv .sch-help::before{content:"help";font-family:"Material Symbols Rounded","Material Symbols Outlined","Segoe UI Symbol",sans-serif;font-size:20px;line-height:1}
.sch-adv .sch-help:focus-visible{outline:none;box-shadow:0 0 0 3px rgba(124,92,255,.18)}
.sch-adv tbody tr{background:var(--sch-card-bg);box-shadow:none}
.sch-adv tbody td{position:relative;overflow:visible;padding:12px 10px;vertical-align:middle;border-top:1px solid var(--sch-border-soft);border-bottom:1px solid var(--sch-border-soft)}
.sch-adv tbody td:first-child{border-left:1px solid var(--sch-border-soft);border-radius:18px 0 0 18px}
.sch-adv tbody td:last-child{border-right:1px solid var(--sch-border-soft);border-radius:0 18px 18px 0}
.sch-adv tbody tr.capture-detail-row{background:transparent;box-shadow:none}
.sch-adv tbody tr.capture-detail-row td{padding:0 8px 10px;border:none}
.sch-adv tbody tr.capture-detail-row td:first-child,.sch-adv tbody tr.capture-detail-row td:last-child{border:none;border-radius:0}
.sch-adv .capture-detail-card{display:grid;gap:12px;padding:14px 16px 16px;margin:0 0 2px;border:1px solid var(--sch-border-soft);border-top:none;border-radius:0 0 14px 14px;background:var(--sch-card-bg);box-shadow:none}
.sch-adv .capture-detail-grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px}
.sch-adv .capture-row-actions{display:flex;align-items:center;justify-content:flex-end;gap:8px}
.sch-adv .btn.ghost.capture-adv-toggle{display:inline-flex;align-items:center;justify-content:center;width:26px;min-width:26px;height:26px;min-height:26px;padding:0;border-radius:50%;aspect-ratio:1 / 1;border:1px solid var(--sch-border);background:var(--sch-card-bg);color:var(--sch-fg-soft);box-shadow:none}
.sch-adv .btn.ghost.capture-adv-toggle:hover{border-color:#3A3F4A;background:var(--sch-input-bg-hover);color:var(--sch-fg)}
.sch-adv .capture-adv-toggle .material-symbols-rounded{font-size:14px;line-height:1;font-variation-settings:"FILL" 0,"wght" 400,"GRAD" 0,"opsz" 20}
.sch-adv .chipdays{display:flex;flex-wrap:wrap;justify-content:center;gap:8px;align-items:center;width:280px;max-width:100%;margin-inline:auto}
.sch-adv .chipdays label{position:relative;display:inline-flex;align-items:center;justify-content:center;gap:0;box-sizing:border-box;flex:0 0 64px;width:64px;min-height:38px;padding:0 8px;border:1px solid var(--sch-border-soft);border-radius:8px;cursor:pointer;background:var(--sch-card-bg-soft);color:rgba(236,241,251,.78);font-size:12px;font-weight:700;line-height:1;text-align:center;transition:border-color .18s ease,background .18s ease,transform .18s ease,color .18s ease}
.sch-adv .chipdays label>span{display:block;flex:1 1 auto;min-width:0;text-align:center}
.sch-adv .chipdays label:hover{transform:none;border-color:#3A3F4A;background:var(--sch-input-bg-hover)}
.sch-adv .chipdays input{position:absolute!important;inset:auto;width:1px!important;height:1px!important;min-width:0!important;margin:0!important;padding:0!important;border:0!important;opacity:0;pointer-events:none;clip-path:inset(50%)}
.sch-adv .checkline input,.sch-adv input[id^="sched_cap_active_"],.sch-adv input[id^="sched_evt_active_"]{appearance:none;-webkit-appearance:none;display:inline-grid;place-items:center;width:16px;height:16px;border-radius:5px;background:var(--sch-input-bg);border:1px solid var(--sch-border);box-shadow:none;transform:translateY(1px)}
.sch-adv .checkline input:checked,.sch-adv input[id^="sched_cap_active_"]:checked,.sch-adv input[id^="sched_evt_active_"]:checked{background:#7c5cff;border-color:rgba(154,125,255,.70)}
.sch-adv .checkline input:checked::after,.sch-adv input[id^="sched_cap_active_"]:checked::after,.sch-adv input[id^="sched_evt_active_"]:checked::after{content:"";width:8px;height:4px;border:2px solid #fff;border-top:0;border-right:0;transform:rotate(-45deg) translate(1px,-1px)}
.sch-adv .chipdays label:focus-within{outline:2px solid rgba(142,164,255,.42);outline-offset:2px}
.sch-adv .chipdays label:has(input:checked){color:#fff;border-color:rgba(154,125,255,.62);background:#3b236f;box-shadow:none}
.sch-adv .chipdays .chipspacer{display:none}
.sch-adv input[type=time]::-webkit-calendar-picker-indicator{opacity:.95}
.sch-adv .stack{display:grid;gap:8px}
.sch-adv .stack.two{grid-template-columns:repeat(2,minmax(0,1fr))}
.sch-adv .stack.three{grid-template-columns:repeat(3,minmax(0,1fr))}
.sch-adv .subnote{font-size:10px;font-weight:800;letter-spacing:.1em;line-height:1.15;text-transform:uppercase;color:var(--sch-fg-soft)}
.sch-adv .field-mini .subnote{display:flex;align-items:center;min-height:30px}
.sch-adv .field-mini{display:grid;gap:6px;min-width:0}
.sch-adv .capture-provider-stack{grid-template-columns:minmax(190px,1.4fr) minmax(150px,1fr)}
.sch-adv td[data-label="Feature"]{min-width:150px}
.sch-adv td[data-label="Days"]{min-width:330px}
.sch-adv td[data-label="Label template"]{min-width:170px}
.sch-adv td[data-label="Label template"] input{min-width:0;width:100%}
.sch-adv td[data-label="Source"]{min-width:260px}
.sch-adv td[data-label="Action"]{min-width:240px}
.sch-adv td[data-label="Source"] .stack,.sch-adv td[data-label="Action"] .stack{width:100%}
.sch-adv td[data-label="Source"] select,.sch-adv td[data-label="Action"] select{width:100%!important;min-width:0!important}
.sch-adv td[data-label="Action"] .cw-icon-select-text{display:flex;align-items:center;min-width:0}
.sch-adv td[data-label="Action"] .cw-icon-select-badges{flex-wrap:nowrap;white-space:nowrap}
.sch-adv td[data-label="Source"] select,.sch-adv td[data-label="Event"] select{min-width:146px}
.sch-adv .sch-workflow-table{width:min(760px,100%);table-layout:fixed}
.sch-adv .sch-workflow-table td[data-label="Sync pair"] .cw-icon-select,.sch-adv .sch-workflow-table td[data-label="Sync pair"] select{max-width:520px}
.sch-workflow-card{display:grid;gap:12px;padding:14px 16px;border:1px solid var(--sch-border);border-radius:18px;background:var(--sch-card-bg);box-shadow:none}
.sch-workflow-top{display:grid;grid-template-columns:minmax(0,1fr) auto;align-items:center;gap:14px}
.sch-workflow-titleline{display:flex;align-items:center;gap:12px;min-width:0}
.sch-workflow-state-pill{display:inline-flex;align-items:center;gap:8px;min-height:30px;padding:0 12px;border-radius:8px;border:1px solid var(--sch-border);background:var(--sch-card-bg-soft);color:var(--sch-fg);font-size:13px;font-weight:800}
.sch-workflow-state-pill::before{content:"";width:8px;height:8px;border-radius:999px;background:#6ee49b;box-shadow:0 0 10px rgba(110,228,155,.34)}
.sch-workflow-state-pill.is-paused::before{background:#f2a949;box-shadow:0 0 10px rgba(242,169,73,.34)}
.sch-workflow-actions{display:flex;align-items:center;justify-content:flex-end;gap:8px;flex-wrap:nowrap}
.sch-workflow-controls{display:flex;align-items:center;gap:10px}
.sch-workflow-controls{position:relative}
.sch-workflow-controls::before{content:"schedule";font-family:"Material Symbols Rounded","Material Symbols Outlined","Segoe UI Symbol",sans-serif;position:absolute;left:18px;top:50%;transform:translateY(-50%);font-size:20px;color:var(--sch-fg-soft);pointer-events:none;z-index:2}
.sch-workflow-controls select,.sch-workflow-controls input{box-sizing:border-box;width:220px!important;min-height:38px!important;padding-left:52px!important;padding-right:36px!important;border-radius:14px!important;background:var(--sch-input-bg)!important;font-weight:800}
.sch-workflow-controls .cw-icon-select{width:220px!important}
.sch-workflow-controls .cw-icon-select-btn{min-height:38px!important;padding-left:52px!important;padding-right:14px!important;border-radius:14px!important;background:var(--sch-input-bg)!important}
.sch-workflow-controls .cw-icon-select-main{min-width:0}
.sch-workflow-controls .cw-icon-select-label{font-weight:800}
.sch-workflow-controls .sch-workflow-number{width:96px!important;padding-left:14px!important;padding-right:12px!important;text-align:center}
.sch-workflow-unit{display:inline-flex;align-items:center;min-height:38px;padding:0 10px;border:1px solid var(--sch-border);border-radius:14px;background:var(--sch-card-bg);color:var(--sch-fg-soft);font-size:11px;font-weight:900;letter-spacing:.08em;text-transform:uppercase}
.sch-workflow-toggle{flex:0 0 auto}
.sch-workflow-steps{display:grid;gap:8px;max-width:820px}
.sch-workflow-step{display:grid;grid-template-columns:26px 32px minmax(260px,520px) auto auto;align-items:center;gap:9px;width:max-content;max-width:100%;padding:8px 10px;border:1px solid var(--sch-border);border-radius:15px;background:var(--sch-card-bg)}
.sch-workflow-step.dragging{opacity:.55;border-color:rgba(124,92,255,.55);background:#20242C}
.sch-workflow-grip{display:inline-flex;align-items:center;justify-content:center;width:26px;height:34px;border:0;background:transparent;color:var(--sch-fg-soft);cursor:grab;padding:0}
.sch-workflow-grip:active{cursor:grabbing}
.sch-workflow-grip .material-symbols-rounded{font-size:22px;line-height:1}
.sch-workflow-step-index{display:inline-flex;align-items:center;justify-content:center;width:28px;height:28px;border-radius:999px;border:1px solid var(--sch-border);background:var(--sch-card-bg-soft);color:var(--sch-fg);font-size:12px;font-weight:900}
.sch-workflow-step .cw-icon-select,.sch-workflow-step select{width:100%!important;min-width:0!important}
.sch-workflow-step input[id^="sched_workflow_active_"]{appearance:none;-webkit-appearance:none;display:inline-grid;place-items:center;width:16px;height:16px;margin:0;border-radius:5px;background:var(--sch-input-bg);border:1px solid var(--sch-border);box-shadow:none}
.sch-workflow-step input[id^="sched_workflow_active_"]:checked{background:#7c5cff;border-color:rgba(154,125,255,.70)}
.sch-workflow-step input[id^="sched_workflow_active_"]:checked::after{content:"";width:8px;height:4px;border:2px solid #fff;border-top:0;border-right:0;transform:rotate(-45deg) translate(1px,-1px)}
.sch-workflow-card>div:last-child{margin-top:0}
.sch-workflow-card .sch-adv-actions{margin-top:4px}
.sch-adv .event-filter-stack{width:100%}
.sch-adv .event-filter-stack select,.sch-adv .event-filter-stack input{width:100%!important;min-width:0!important}
.sch-adv .checkline{display:flex;align-items:center;gap:8px;min-height:18px;font-size:12px;color:var(--sch-fg-soft)}
.sch-adv .checkline input{width:16px;height:16px;accent-color:#7c76ff}
.sch-adv .row-disabled{opacity:.5;filter:grayscale(.24)}
.sch-adv option[disabled]{color:#666}
.sch-adv-actions{position:relative;z-index:1;display:flex;gap:10px;flex-wrap:wrap;align-items:center;margin-top:12px}
.sch-adv-actions .status{margin-left:auto;justify-content:flex-end;text-align:right;max-width:100%}
.sch-adv-actions .status.inline{display:inline-flex;align-items:center;justify-content:flex-end;gap:8px;min-height:36px;padding:6px 12px;border:1px solid var(--sch-border);border-radius:8px;background:var(--sch-card-bg);box-shadow:none;flex:0 0 auto;max-width:min(100%,fit-content);white-space:nowrap;color:var(--sch-fg)}
.sch-adv-actions .status.inline::before{content:"info";font-family:"Material Symbols Rounded","Material Symbols Outlined","Segoe UI Symbol",sans-serif;font-size:16px;line-height:1;color:var(--sch-fg-soft)}
.sch-adv .btn,.sch-adv .btn.ghost{min-height:40px;padding:0 14px;border-radius:8px;border:1px solid var(--sch-border);background:var(--sch-card-bg);color:var(--sch-fg);box-shadow:none;transition:background .14s ease,border-color .14s ease}
.sch-adv .btn:hover,.sch-adv .btn.ghost:hover{transform:none;border-color:#3A3F4A;background:var(--sch-input-bg-hover)}
.sch-adv tbody .btn.ghost{min-width:38px;padding:0 12px}
.sch-adv td[data-label="Remove"]{width:52px;min-width:52px;text-align:left;padding-left:2px;padding-right:12px}
.sch-adv td[data-label="Remove"] .sch-remove-btn{margin-left:-2px}
.sch-adv .btn.ghost.sch-remove-btn{display:inline-flex;align-items:center;justify-content:center;width:26px;min-width:26px;height:26px;min-height:26px;padding:0;border-radius:50%;aspect-ratio:1 / 1;border:1px solid transparent;background:transparent;color:#ff8a8a;box-shadow:none}
.sch-adv .btn.ghost.sch-remove-btn:hover{border-color:transparent;background:rgba(255,72,72,.14);color:#ffb3b3}
.sch-adv .btn.ghost.sch-remove-btn .material-symbols-rounded{font-size:14px;line-height:1;font-variation-settings:"FILL" 0,"wght" 400,"GRAD" 0,"opsz" 20}
.sch-adv.adv-disabled{opacity:.55;filter:saturate(.75)}
.sch-std-toggle{margin-top:0}
html[data-cw-theme="flat-light"] #sec-scheduling{--sch-shell-bg:#ffffff;--sch-card-bg:#ffffff;--sch-card-bg-soft:#eef2f7;--sch-input-bg:#ffffff;--sch-border:rgba(21,31,48,.14);--sch-border-soft:rgba(21,31,48,.12);--sch-shadow:none;--sch-fg:#172033;--sch-fg-soft:#667085}
html[data-cw-theme="flat-light"] .sch-adv .capture-detail-card,
html[data-cw-theme="flat-light"] .sch-adv .btn.ghost.capture-adv-toggle,
html[data-cw-theme="flat-light"] .sch-adv-actions .status.inline,
html[data-cw-theme="flat-light"] .sch-adv .btn,
html[data-cw-theme="flat-light"] .sch-adv .btn.ghost{
  background:#ffffff;
  border-color:rgba(21,31,48,.14);
  color:#172033;
}
html[data-cw-theme="flat-light"] #sec-scheduling .cw-subpanel[data-sub="basic"] select:hover,
html[data-cw-theme="flat-light"] #sec-scheduling .cw-subpanel[data-sub="basic"] input[type=time]:hover,
html[data-cw-theme="flat-light"] #sec-scheduling .cw-subpanel[data-sub="basic"] input[type=number]:hover,
html[data-cw-theme="flat-light"] .sch-adv select:hover,
html[data-cw-theme="flat-light"] .sch-adv input[type=time]:hover,
html[data-cw-theme="flat-light"] .sch-adv input[type=number]:hover,
html[data-cw-theme="flat-light"] .sch-adv input[type=text]:hover,
html[data-cw-theme="flat-light"] .sch-adv .chipdays label:hover,
html[data-cw-theme="flat-light"] .sch-adv .btn:hover,
html[data-cw-theme="flat-light"] .sch-adv .btn.ghost:hover{
  background:#eef2f7;
  border-color:rgba(21,31,48,.20);
}
html[data-cw-theme="flat-light"] .sch-adv .btn.ghost.sch-remove-btn{
  border-color:transparent;
  background:transparent;
  color:#d92d20;
}
html[data-cw-theme="flat-light"] #schAdv .btn.sch-m-remove{
  color:#d92d20;
}
html[data-cw-theme="flat-light"] .sch-adv .chipdays label:has(input:checked){
  color:#172033;
  border-color:rgba(88,101,168,.34);
  background:#e9ecf7;
}
@media (max-width:980px){#sec-scheduling .cw-subpanel[data-sub="basic"] .auth-card-fields{grid-template-columns:1fr}.sch-adv .chipdays{grid-template-columns:repeat(3,minmax(0,1fr))}}
@media (max-width:760px){.sch-adv{padding:14px}.sch-adv .cw-panel-head{min-height:0;padding:14px}.sch-adv .cw-panel-head .cx-toggle{margin-top:18px}.sch-adv table,.sch-adv thead,.sch-adv tbody,.sch-adv tr,.sch-adv td,.sch-adv th{display:block}.sch-adv thead{display:none}.sch-adv tbody{display:grid;gap:10px}.sch-adv tbody tr{border:1px solid var(--sch-border-soft);border-radius:18px;overflow:hidden}.sch-adv tbody tr.capture-detail-row{border:none;border-radius:0;overflow:visible}.sch-adv tbody td{display:grid;gap:6px;border:none!important;border-radius:0!important;padding:10px 12px}.sch-adv tbody td[data-label]::before{content:attr(data-caption);font-size:10px;font-weight:800;letter-spacing:.12em;text-transform:uppercase;color:var(--sch-fg-soft)}.sch-adv .capture-detail-row td[data-label]::before{content:none}.sch-adv .capture-detail-card{margin-top:-10px;border-top:1px solid var(--sch-border-soft);border-radius:0 0 18px 18px}.sch-adv .capture-detail-grid{grid-template-columns:1fr}.sch-adv .chipdays{grid-template-columns:repeat(2,minmax(0,1fr))}.sch-adv .stack.two,.sch-adv .stack.three,.sch-adv .event-filter-grid{grid-template-columns:1fr}}
` }));
  document.head.appendChild(Object.assign(el("style"), { id: "sch-css-refine", textContent: `
#sec-scheduling .cw-subpanel[data-sub="basic"] .auth-card{display:grid;gap:10px;padding:0!important}
#sec-scheduling #sched-provider-panel,#sec-scheduling #sched-provider-panel .cw-subpanels,#sec-scheduling #sched-provider-panel .cw-subpanel.active{width:100%;box-sizing:border-box}
#sec-scheduling .cw-subpanel[data-sub="basic"] .auth-card,#sec-scheduling #schAdv,#sec-scheduling #schWebhooks{width:100%;max-width:none;margin:0!important;box-sizing:border-box}
#sec-scheduling #schWebhooks{margin-top:14px!important}
#sec-scheduling #sched_advanced_mount{display:grid;gap:14px}
#sec-scheduling .sch-std-head{position:relative;z-index:1;display:grid;grid-template-columns:minmax(0,1fr) auto;align-items:end;gap:16px;padding:18px 18px 8px!important}
#sec-scheduling .sch-std-head-copy{display:grid;gap:6px}
#sec-scheduling .sch-card-head{display:flex;align-items:flex-start;gap:14px;min-width:0}
#sec-scheduling .sch-card-head-copy{display:grid;gap:6px;min-width:0}
#sec-scheduling .sch-card-icon{width:42px;height:42px;flex:0 0 42px;display:grid;place-items:center;border-radius:13px;border:1px solid var(--sch-border);background:var(--sch-card-bg);color:var(--sch-fg-soft);font-size:24px!important;font-family:"Material Symbols Rounded","Material Symbols Outlined","Segoe UI Symbol",sans-serif;font-variation-settings:"FILL" 0,"wght" 500,"GRAD" 0,"opsz" 24}
#sec-scheduling .sch-std-kicker{font-size:11px;font-weight:800;letter-spacing:.14em;text-transform:uppercase;color:var(--sch-fg-soft)}
#sec-scheduling .sch-std-title{font-size:26px;font-weight:900;letter-spacing:-.02em;color:var(--sch-fg)}
#sec-scheduling .sch-std-copy{max-width:64ch;font-size:13px;line-height:1.5;color:var(--sch-fg-soft)}
#sec-scheduling .cw-subpanel[data-sub="basic"] .auth-card-fields{display:none!important;padding:0!important}
#sec-scheduling .cw-subpanel[data-sub="basic"] .field{min-width:0}
#sec-scheduling .cw-subpanel[data-sub="basic"] .field select,
#sec-scheduling .cw-subpanel[data-sub="basic"] .field input[type=time],
#sec-scheduling .cw-subpanel[data-sub="basic"] .field input[type=number]{min-height:44px}
#sec-scheduling .cw-subpanel[data-sub="basic"] .field:first-child{display:grid;grid-template-columns:minmax(0,1fr);align-content:start}
#sec-scheduling .cw-subpanel[data-sub="basic"] .field.sch-std-enable-field{display:none}
#sec-scheduling .sch-std-head .cx-toggle{margin-top:16px;justify-self:end}
#sec-scheduling .sch-std-wizard{position:relative;z-index:1;display:grid;gap:10px;padding:0!important}
#sec-scheduling .sch-plan-summary,#sec-scheduling .sch-std-summary{display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap;padding:12px 14px;border:1px solid var(--sch-border-soft);border-radius:14px;background:var(--sch-card-bg);box-shadow:none}
#sec-scheduling .sch-std-summary{margin:0 18px 4px!important}
#sec-scheduling .sch-plan-summary-copy,#sec-scheduling .sch-std-summary-copy{display:grid;gap:4px}
#sec-scheduling .sch-plan-summary-kicker,#sec-scheduling .sch-std-summary-kicker{font-size:10px;font-weight:800;letter-spacing:.14em;text-transform:uppercase;color:var(--sch-fg-soft)}
#sec-scheduling .sch-plan-summary-text,#sec-scheduling .sch-std-summary-text{font-size:14px;font-weight:800;color:#f4f7ff}
#sec-scheduling .sch-plan-summary-note,#sec-scheduling .sch-std-summary-note{font-size:12px;line-height:1.45;color:var(--sch-fg-soft)}
#sec-scheduling .sch-plan-summary-state,#sec-scheduling .sch-std-summary-state{display:inline-flex;align-items:center;gap:8px;padding:8px 12px;border-radius:6px;border:1px solid var(--sch-border);background:var(--sch-card-bg);font-size:11px;font-weight:800;letter-spacing:.12em;text-transform:uppercase;color:var(--sch-fg)}
#sec-scheduling .sch-plan-summary-state.attention,#sec-scheduling .sch-std-summary-state.attention{border-color:rgba(255,176,32,.26);background:rgba(77,49,0,.26);color:#ffe6b2}
#sec-scheduling #schAdv.is-plan-off .sch-adv-section{opacity:.55;transition:opacity .15s ease}
#sec-scheduling #schAdv.is-plan-off .sch-adv-section:is(:hover,:focus-within){opacity:1}
#sec-scheduling .sch-std-step{display:grid;gap:12px;margin-left:18px!important;margin-right:18px!important;padding:16px;border:1px solid var(--sch-border-soft);border-radius:14px;background:var(--sch-card-bg-soft);box-shadow:none}
#sec-scheduling .sch-std-step-head{display:grid;gap:4px}
#sec-scheduling .sch-std-step-kicker{font-size:10px;font-weight:800;letter-spacing:.14em;text-transform:uppercase;color:var(--sch-fg-soft)}
#sec-scheduling .sch-std-step-title{font-size:18px;font-weight:900;letter-spacing:-.01em;color:var(--sch-fg)}
#sec-scheduling .sch-std-step-copy{font-size:12px;line-height:1.5;color:var(--sch-fg-soft)}
#sec-scheduling .cw-subpanel[data-sub="basic"] .field.sch-std-field-hidden{display:none!important}
#sec-scheduling .cw-subpanel[data-sub="basic"] .field.sch-std-primary{border-color:var(--sch-border);background:var(--sch-card-bg)}
#sec-scheduling .cw-subpanel[data-sub="basic"] .field.sch-std-active{border-color:#3A3F4A;box-shadow:none}
#sec-scheduling .sch-std-inline{display:grid;grid-template-columns:minmax(0,.9fr) minmax(140px,.7fr);gap:10px}
#sec-scheduling .sch-std-inline > *{min-width:0}
#sec-scheduling .sch-std-step:last-of-type{margin-bottom:18px!important}
#sec-scheduling .sch-std-warning{display:none;gap:8px;margin:0 18px 18px!important;padding:14px 16px;border:1px solid rgba(230,177,80,.36);border-radius:14px;background:#332a19;box-shadow:none}
#sec-scheduling .sch-std-warning.is-visible{display:grid}
#sec-scheduling .sch-std-warning-title{font-size:12px;font-weight:900;letter-spacing:.08em;text-transform:uppercase;color:#ffd780}
#sec-scheduling .sch-std-warning-copy{font-size:12px;line-height:1.5;color:rgba(255,232,196,.84)}
.sch-adv{display:grid;grid-template-columns:minmax(0,1fr);min-width:0;gap:10px;padding:0!important}
.sch-adv .cw-panel-head{display:grid;grid-template-columns:minmax(0,1fr) auto;align-items:end;gap:16px;min-height:0;margin:0!important;padding:18px 18px 8px;border:none;border-radius:0;background:transparent;box-shadow:none}
.sch-adv-head-copy{display:grid;gap:6px}
.sch-adv-head-kicker{font-size:11px;font-weight:800;letter-spacing:.14em;text-transform:uppercase;color:var(--sch-fg-soft)}
.sch-adv-head-title{font-size:26px;font-weight:900;letter-spacing:-.02em;color:var(--sch-fg)}
.sch-adv-head-copy p{margin:0;max-width:64ch;font-size:13px;line-height:1.5;color:var(--sch-fg-soft)}
.sch-adv .cw-panel-head .cx-toggle{margin-top:16px;justify-self:end}
.sch-adv-summary{margin:0 18px 4px!important}
.sch-adv-section{gap:12px;margin-left:18px!important;margin-right:18px!important;padding:16px}
.sch-workflow-card{margin:0;padding:14px 16px}
.sch-workflow-top{grid-template-columns:minmax(220px,1fr) auto}
.sch-workflow-steps{margin-top:2px}
.sch-adv-summary + .sch-adv-section{margin-top:0!important}
.sch-adv-section:last-of-type{margin-bottom:18px!important}
.sch-adv-section-head{align-items:center}
.sch-adv-section-copy{font-size:12px;line-height:1.5}
.sch-adv table{border-spacing:0 8px}
.sch-adv thead th{padding:0 8px 6px}
.sch-adv tbody td{padding:10px 8px}
.sch-adv tbody td:first-child{border-radius:16px 0 0 16px}
.sch-adv tbody td:last-child{border-radius:0 16px 16px 0}
.sch-adv select,.sch-adv input[type=time],.sch-adv input[type=number],.sch-adv input[type=text],.sch-adv input[type=url]{min-height:42px;padding:0 12px;border-radius:14px}
.sch-adv .stack{gap:7px}
.sch-adv .stack.two{grid-template-columns:minmax(0,1fr) minmax(118px,.92fr)}
.sch-adv .stack.three{grid-template-columns:repeat(3,minmax(0,1fr))}
.sch-adv .field-mini{gap:5px}
.sch-adv .field-mini .subnote{font-size:10px;letter-spacing:.09em}
.sch-adv .field-mini.control-align .subnote{visibility:hidden;user-select:none}
.sch-adv .capture-detail-card .checkline{min-height:42px;padding:0 12px;border:1px solid rgba(255,255,255,.14);border-radius:12px;background:var(--sch-input-bg)}
.sch-adv .capture-provider-stack{grid-template-columns:minmax(220px,1.45fr) minmax(160px,1fr)}
.sch-adv .chipdays{gap:7px;justify-content:center;width:277px}
.sch-adv .chipdays label{min-height:36px;padding:0 9px}
.sch-adv-actions{gap:8px}
.sch-adv .btn,.sch-adv .btn.ghost{min-height:38px;padding:0 13px}
html[data-cw-theme="flat-light"] #sec-scheduling .sch-card-icon{background:#eef2ff;border-color:rgba(65,92,160,.22);color:#3157c8}
@media (max-width:1180px){.sch-adv .stack.two{grid-template-columns:1fr}}
@media (max-width:980px){#sec-scheduling .sch-std-head{grid-template-columns:1fr;padding-bottom:4px}#sec-scheduling .sch-std-head .cx-toggle{justify-self:start}#sec-scheduling .sch-std-inline{grid-template-columns:1fr}.sch-adv .cw-panel-head{grid-template-columns:1fr}.sch-adv .cw-panel-head .cx-toggle{justify-self:start}}
@media (max-width:760px){#schAdv button:not(.sch-remove-btn):not(.sch-help){min-width:44px;min-height:44px}#schAdv .btn.ghost.sch-remove-btn{width:32px;min-width:32px;height:32px;min-height:32px}.sch-adv td[data-label="Days"]{min-width:0}.sch-adv .chipdays{display:grid;width:100%;grid-template-columns:repeat(2,minmax(0,1fr))}.sch-adv .chipdays label{width:100%;min-height:44px}.sch-adv *{min-width:0;box-sizing:border-box}.sch-adv :is(.sch-adv-section,.sch-workflow-card){margin-inline:0!important;padding:12px}.sch-adv :is(.sch-adv-section-head,.sch-plan-summary){flex-wrap:wrap}.sch-adv :is(.cw-panel-head,.sch-adv-section,.sch-workflow-card,.sch-workflow-steps,.sch-card-head-copy){grid-template-columns:minmax(0,1fr)}.sch-adv :is(input,select,.cw-icon-select){max-width:100%}.sch-adv .sch-workflow-step{grid-template-columns:24px minmax(0,1fr) auto auto}.sch-adv .sch-workflow-step .cw-icon-select{grid-column:1/-1}.sch-adv .sch-adv-section-copy{overflow-wrap:anywhere}#sec-scheduling .sch-std-title{font-size:22px}#sec-scheduling .sch-std-wizard{padding:0 16px 16px}.sch-adv .cw-panel-head{padding:16px}.sch-adv-head-title{font-size:22px}.sch-adv .cw-panel-head .cx-toggle{margin-top:10px}.sch-workflow-top{grid-template-columns:1fr}.sch-workflow-actions{justify-content:flex-start}.sch-workflow-controls{justify-content:flex-start}.sch-workflow-controls select,.sch-workflow-controls input{width:100%!important}.sch-workflow-step{grid-template-columns:24px 30px minmax(0,1fr) auto auto;width:auto}}
.sch-webhooks .sch-adv-head-copy p{max-width:none}
.sch-adv .sch-cell-head{display:none}
.sch-adv .sch-event-cell-head{display:none;align-items:center;min-height:24px}
.sch-adv .sch-event-cell-head .sch-help{width:22px;height:22px;min-width:22px}
.sch-adv .sch-event-cell-head .sch-help::before{font-size:17px}
.sch-adv td[data-label="Guardrails"] input{width:100%!important;min-width:0!important}
@media (max-width:1599px){.sch-adv .sch-event-cell-head{display:flex}.sch-adv .sch-event-table td[data-label="Action"] .stack>.subnote{display:none}}
@media (max-width:760px){.sch-adv .sch-event-table tbody td:has(>.sch-event-cell-head)::before{content:none}}
@media (min-width:761px) and (max-width:1599px){
.sch-adv .sch-event-table,.sch-adv .sch-event-table tbody{display:grid;grid-template-columns:minmax(0,1fr);gap:10px}
.sch-adv .sch-event-table thead{display:none}
.sch-adv .sch-event-table tbody tr{display:grid;grid-template-columns:repeat(12,minmax(0,1fr));border:1px solid var(--sch-border-soft);border-radius:16px}
.sch-adv .sch-event-table tbody td{display:grid;align-content:space-between;gap:4px;min-width:0;width:auto;padding:6px 8px;border:none;border-radius:0}
.sch-adv .sch-event-table td[data-label="Source"]{grid-column:span 7}
.sch-adv .sch-event-table td[data-label="Action"]{grid-column:span 6}
.sch-adv .sch-event-table td[data-label="Event"]{grid-column:span 2}
.sch-adv .sch-event-table td[data-label="Filters"]{grid-column:span 3}
.sch-adv .sch-event-table td[data-label="Guardrails"]{grid-column:span 4}
.sch-adv .sch-event-table td[data-label="Active"]{justify-items:start;padding-bottom:14px}
.sch-adv .sch-event-table td[data-label="Remove"]{align-content:end;padding-bottom:14px}
.sch-adv .sch-event-table td[data-label="Source"] .stack{grid-template-columns:minmax(0,1fr) minmax(0,2fr)}
.sch-adv .sch-event-table .event-filter-stack{grid-template-columns:minmax(0,1fr) minmax(0,1fr)}
.sch-adv .sch-event-table td[data-label="Guardrails"] .stack.three{gap:4px}
.sch-adv .sch-event-table td[data-label="Guardrails"] .field-mini{gap:2px}
.sch-adv .sch-event-table td[data-label="Guardrails"] .field-mini .subnote{min-height:0;font-size:9px;letter-spacing:.04em;white-space:nowrap}
.sch-adv .sch-event-table td[data-label="Guardrails"] input{padding:0 8px}
}
@media (min-width:761px) and (max-width:980px){
.sch-adv table:not(.sch-event-table),.sch-adv table:not(.sch-event-table) tbody{display:grid;grid-template-columns:minmax(0,1fr);gap:10px}
.sch-adv table:not(.sch-event-table) thead{display:none}
.sch-adv table:not(.sch-event-table) tbody tr:not(.capture-detail-row){display:grid;grid-template-columns:repeat(12,minmax(0,1fr));border:1px solid var(--sch-border-soft);border-radius:16px}
.sch-adv table:not(.sch-event-table) tr:not(.capture-detail-row)>td{display:grid;align-content:space-between;gap:6px;width:auto;min-width:0;padding:8px;border:none;border-radius:0}
.sch-adv .sch-cell-head{display:flex;align-items:center;min-height:24px}
.sch-adv .sch-cell-head .sch-help{width:22px;height:22px;min-width:22px}
.sch-adv .sch-cell-head .sch-help::before{font-size:17px}
.sch-adv .field-mini.control-align .subnote{display:none}
.sch-adv .capture-provider-stack .subnote{min-height:24px}
.sch-adv .capture-provider-stack>:first-child .subnote{visibility:hidden}
.sch-adv td[data-label="Provider"]>.sch-cell-head{position:absolute;top:8px;left:8px}
.sch-adv table:not(.sch-event-table) td[data-label="Sync pair"]{grid-column:span 6}
.sch-adv table:not(.sch-event-table) td:is([data-label="Time"],[data-label="After"]){grid-column:span 3}
.sch-adv table:not(.sch-event-table) td[data-label="After"]{order:1}
.sch-adv table:not(.sch-event-table) td[data-label="Days"]{grid-column:span 9;order:2}
.sch-adv table:not(.sch-event-table) td[data-label="Active"]{grid-column:span 2;order:3;justify-items:start}
.sch-adv table:not(.sch-event-table) td:is([data-label="Remove"],[data-label="Actions"]){order:4;align-content:end;justify-items:end}
.sch-adv table:not(.sch-event-table) td[data-label="Provider"]{grid-column:span 9}
.sch-adv table:not(.sch-event-table) td[data-label="Provider"] .stack{grid-template-columns:repeat(2,minmax(0,1fr))}
.sch-adv table:not(.sch-event-table) td[data-label="Feature"]{grid-column:span 3}
.sch-adv table:not(.sch-event-table) td[data-label="Feature"]~td[data-label="Days"]{grid-column:span 6}
.sch-adv table:not(.sch-event-table) td[data-label="Feature"]~td[data-label="Active"]{grid-column:span 1}
.sch-adv table:not(.sch-event-table) td[data-label="Actions"]{grid-column:span 2}
.sch-adv .chipdays{flex-wrap:nowrap;gap:6px;width:100%}
.sch-adv .chipdays label{flex:1 1 0;width:auto;min-width:0;padding:0 2px}
.sch-adv .sch-event-table td[data-label="Source"]{grid-column:span 8}
.sch-adv .sch-event-table td[data-label="Source"] .stack{grid-template-columns:repeat(2,minmax(0,1fr))}
.sch-adv .sch-event-table td[data-label="Event"]{grid-column:span 4}
.sch-adv .sch-event-table td[data-label="Filters"]{grid-column:span 5}
.sch-adv .sch-event-table td[data-label="Action"]{grid-column:span 7}
.sch-adv .sch-event-table td[data-label="Guardrails"]{grid-column:span 9}
.sch-adv .sch-event-table td[data-label="Active"]{grid-column:span 2}
.sch-adv :is(.sch-workflow-card,.sch-workflow-steps){grid-template-columns:minmax(0,1fr)}
.sch-adv .sch-workflow-top{grid-template-columns:minmax(0,1fr) auto}
.sch-adv .sch-workflow-step{grid-template-columns:26px 32px minmax(0,1fr) auto auto;width:100%;box-sizing:border-box}
}
.sch-hook-services{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px}
.sch-hook-service{display:grid;grid-template-columns:auto minmax(0,1fr) auto;align-items:center;gap:12px;min-height:76px;padding:12px 14px;border:1px solid var(--sch-border);border-radius:14px;background:var(--sch-card-bg);color:var(--sch-fg);font:inherit;text-align:left;cursor:pointer;transition:border-color .14s ease,box-shadow .14s ease}
.sch-hook-service:hover{border-color:var(--sch-fg-soft)}
.sch-hook-service:focus-visible{outline:none;box-shadow:0 0 0 3px rgba(124,92,255,.28)}
.sch-hook-service[aria-pressed="true"]{border-color:rgba(124,92,255,.78);box-shadow:0 0 0 3px rgba(124,92,255,.18)}
#sec-scheduling .sch-hook-service[aria-pressed="true"] .sch-card-icon{border-color:rgba(154,125,255,.7);background:#7c5cff;color:#fff}
.sch-hook-service-copy{display:grid;gap:3px;min-width:0}
.sch-hook-service-name{display:flex;align-items:center;gap:8px;flex-wrap:wrap;font-size:14px;font-weight:800;color:var(--sch-fg)}
.sch-hook-service-note{font-size:12px;line-height:1.4;color:var(--sch-fg-soft)}
.sch-hook-saved{display:none;align-items:center;min-height:18px;padding:0 7px;border:1px solid var(--sch-border);border-radius:6px;font-size:10px;font-weight:800;letter-spacing:.08em;text-transform:uppercase;color:var(--sch-fg-soft)}
.sch-hook-service[data-saved="true"] .sch-hook-saved{display:inline-flex}
.sch-hook-service-check{visibility:hidden;font-size:22px!important;color:#7c5cff;font-variation-settings:"FILL" 1,"wght" 500,"GRAD" 0,"opsz" 24}
.sch-hook-service[aria-pressed="true"] .sch-hook-service-check{visibility:visible}
.sch-hook-hint{font-size:12px;line-height:1.45;color:var(--sch-fg-soft)}
.sch-hook-more{border:1px dashed var(--sch-border);border-radius:14px;padding:0 14px}
.sch-hook-more>summary{display:flex;align-items:center;gap:8px;min-height:44px;cursor:pointer;font-size:13px;font-weight:700;color:var(--sch-fg);list-style:none}
.sch-hook-more>summary::-webkit-details-marker{display:none}
.sch-hook-more>summary::before{content:"expand_more";font-family:"Material Symbols Rounded","Material Symbols Outlined","Segoe UI Symbol",sans-serif;font-size:20px;line-height:1;color:var(--sch-fg-soft);transition:transform .14s ease}
.sch-hook-more[open]>summary::before{transform:rotate(180deg)}
.sch-hook-more-body{display:grid;gap:12px;padding:2px 0 14px}
.sch-hook-events{border:1px solid var(--sch-border);border-radius:14px;background:var(--sch-card-bg)}
.sch-hook-event{padding:10px 16px}
.sch-hook-event+.sch-hook-event{border-top:1px solid var(--sch-border)}
.sch-hook-pick,.sch-hook-option{position:relative;display:grid;align-items:center;border-radius:8px;cursor:pointer}
.sch-hook-pick{grid-template-columns:minmax(0,1fr) auto;gap:14px;min-height:40px}
.sch-hook-options{display:flex;flex-wrap:wrap;gap:0 28px;margin-top:4px;padding-left:16px}
.sch-hook-options[hidden]{display:none}
.sch-hook-option{grid-template-columns:auto minmax(0,1fr);gap:9px;min-height:34px;font-size:13px;font-weight:500;line-height:1.35;color:var(--sch-fg)}
#sec-scheduling .sch-hook-events input{position:absolute;top:0;left:0;width:1px;height:1px;min-width:0;min-height:0;margin:0;opacity:0;clip-path:inset(50%);pointer-events:none}
.sch-hook-events label:has(input:focus-visible){box-shadow:0 0 0 3px rgba(124,92,255,.28)}
.sch-hook-check{display:grid;width:22px;height:22px;color:var(--sch-fg-soft)}
.sch-hook-check::before{content:"check_box_outline_blank";font-family:"Material Symbols Rounded","Material Symbols Outlined",sans-serif;font-size:22px;font-weight:400;line-height:1;font-feature-settings:"liga";white-space:nowrap;overflow:hidden}
.sch-hook-events input:checked~.sch-hook-check{color:#7c5cff}
.sch-hook-events input:checked~.sch-hook-check::before{content:"check_box";font-variation-settings:"FILL" 1}
.sch-hook-event-copy{display:grid;gap:2px;min-width:0}
.sch-hook-event-title{font-size:14px;font-weight:800;color:var(--sch-fg)}
.sch-hook-event-note{font-size:12px;font-weight:400;line-height:1.45;color:var(--sch-fg-soft)}
.sch-hook-state{display:inline-flex;align-items:center;gap:8px;padding:8px 12px;border:1px solid var(--sch-border);border-radius:6px;background:var(--sch-card-bg);font-size:11px;font-weight:800;letter-spacing:.12em;text-transform:uppercase;color:var(--sch-fg)}
.sch-hook-state::before{content:"";width:8px;height:8px;border-radius:50%;background:var(--sch-fg-soft)}
.sch-hook-state[data-state="active"]::before{background:#22c55e}
.sch-hook-state[data-state="attention"]::before{background:#f5b020}
.sch-hook-test{margin-top:0}
@media (max-width:1180px){.sch-hook-services{grid-template-columns:repeat(2,minmax(0,1fr))}}
@media (max-width:900px){.sch-hook-more .stack.three{grid-template-columns:1fr}}
@media (max-width:620px){.sch-hook-services{grid-template-columns:1fr}.sch-hook-event{padding:10px 12px}.sch-hook-options{padding-left:8px}.sch-hook-option{min-height:40px}}
.sch-workflow-move{display:none}
.sch-m-list,#schMobileSheetHost{display:contents}
.sch-m-list:empty{display:none}
.sch-last-run{display:flex;align-items:center;flex-wrap:wrap;gap:4px 7px;min-width:0;margin-top:6px;font-size:12px;line-height:1.35;color:var(--sch-fg-soft)}
.sch-last-run-k{font-size:10px;font-weight:800;letter-spacing:.1em;text-transform:uppercase}
.sch-last-run i,.sch-m-run i{flex:0 0 auto;width:7px;height:7px;border-radius:999px;background:var(--cw-theme-good,#6ee49b)}
.sch-m-run i{transform:translateY(-1px)}
.sch-last-run.is-failed i,.sch-m-run.is-failed i{background:var(--cw-theme-danger,#ff6b6b)}
.sch-last-run.is-cancelled i,.sch-m-run.is-cancelled i{background:var(--cw-theme-warning,#f2a949)}
.sch-last-run.is-skipped i,.sch-m-run.is-skipped i{background:var(--cw-theme-muted,#8a94a8)}
.sch-last-run-v{min-width:0;overflow-wrap:anywhere}
.sch-workflow-step>.sch-last-run{grid-column:3/-1;margin-top:0}
.sch-m-run{display:flex;align-items:baseline;gap:6px;font-size:12px;line-height:1.35;overflow-wrap:anywhere;color:var(--sch-fg-soft)}
@media (max-width:760px){
.sch-adv .sch-adv-section>table,.sch-adv #schWorkflowsBody{display:none}
.sch-adv .sch-m-list{display:grid;border:1px solid var(--sch-border-soft);border-radius:14px;background:var(--sch-card-bg);overflow:hidden}
.sch-adv .sch-m-list:empty{display:none}
.sch-m-row{display:grid;grid-template-columns:minmax(0,1fr) auto 28px;align-items:center;gap:6px;padding-right:6px;border-top:1px solid var(--sch-border-soft)}
.sch-m-row:first-child{border-top:0}
#schAdv .sch-m-open{display:flex;align-items:center;gap:12px;min-width:0;min-height:64px;margin:0;padding:10px 4px 10px 14px;border:0;border-radius:0;background:transparent;color:var(--sch-fg);font:inherit;text-align:left;cursor:pointer}
.sch-m-logos{display:inline-flex;align-items:center;gap:4px;flex:0 0 auto}
.sch-m-logos img{width:22px;height:22px;object-fit:contain;border-radius:6px}
.sch-m-copy{display:grid;gap:3px;min-width:0}
.sch-m-title{font-size:14px;font-weight:800;line-height:1.3;overflow-wrap:anywhere;color:var(--sch-fg)}
.sch-m-meta{font-size:12px;line-height:1.35;overflow-wrap:anywhere;color:var(--sch-fg-soft)}
.sch-m-row.is-off :is(.sch-m-logos,.sch-m-copy){opacity:.55}
.sch-m-toggle{margin:0}
.sch-m-chevron{font-size:22px;line-height:1;color:var(--sch-fg-soft);cursor:pointer}
.sch-adv .sch-adv-actions .btn{flex:1 1 100%}
.sch-adv .sch-adv-actions .status.inline{margin-left:0;justify-content:flex-start;white-space:normal;max-width:100%}
.sch-m-sheet{display:grid;gap:18px;min-width:0}
.sch-m-fields{display:grid;gap:16px;min-width:0}
.sch-m-field{display:grid;gap:6px;min-width:0}
.sch-adv .sch-m-sheet .sch-event-cell-head{display:flex}
.sch-adv .sch-m-sheet .sch-help,.sch-adv .sch-m-sheet .sch-m-field>.stack>.subnote{display:none}
.sch-adv .sch-m-sheet .control-align>.subnote{display:none}
.sch-adv .sch-m-sheet :is(select,input[type=time],input[type=number],input[type=text],.cw-icon-select){width:100%!important;min-width:0!important;max-width:100%}
.sch-adv .sch-m-sheet .stack.two,.sch-adv .sch-m-sheet .capture-provider-stack{grid-template-columns:minmax(0,1fr)}
.sch-adv .sch-m-sheet .stack.three{grid-template-columns:repeat(3,minmax(0,1fr))}
.sch-adv .sch-m-sheet .chipdays{display:grid;grid-template-columns:repeat(7,minmax(0,1fr));gap:4px;width:100%}
.sch-adv .sch-m-sheet .chipdays label{width:auto;min-width:0;min-height:44px;padding:0 2px;font-size:11px}
.sch-adv .sch-m-sheet .checkline{min-height:44px}
.sch-adv .sch-m-sheet .sch-workflow-card{padding:0;border:0;background:transparent}
.sch-adv .sch-m-sheet .sch-workflow-top{grid-template-columns:minmax(0,1fr)}
.sch-adv .sch-m-sheet .sch-workflow-top>div:first-child,.sch-adv .sch-m-sheet .sch-workflow-actions>.sch-remove-btn,.sch-adv .sch-m-sheet .sch-workflow-toggle{display:none}
.sch-adv .sch-m-sheet .sch-workflow-actions{display:block}
.sch-adv .sch-m-sheet .sch-workflow-controls{flex-wrap:wrap}
.sch-adv .sch-m-sheet .sch-workflow-controls::before{top:21px}
.sch-adv .sch-m-sheet .sch-workflow-controls>:first-child{flex:1 1 100%}
.sch-adv .sch-m-sheet .sch-workflow-controls .cw-icon-select,.sch-adv .sch-m-sheet .sch-workflow-controls select{width:100%!important}
.sch-adv .sch-m-sheet .sch-workflow-controls .sch-workflow-number{flex:1 1 auto;width:auto!important}
.sch-adv .sch-m-sheet .sch-workflow-steps{gap:10px}
.sch-adv .sch-m-sheet .sch-workflow-step{grid-template-columns:30px minmax(0,1fr) repeat(4,auto);gap:6px;width:auto;padding:10px}
.sch-adv .sch-m-sheet .sch-workflow-grip{display:none}
.sch-adv .sch-m-sheet .sch-workflow-step-index{grid-row:1;grid-column:1}
.sch-adv .sch-m-sheet .sch-workflow-step .cw-icon-select,.sch-adv .sch-m-sheet .sch-workflow-step>select{grid-row:2;grid-column:1/-1}
.sch-adv .sch-m-sheet .sch-workflow-move{display:inline-flex;grid-row:1;align-items:center;justify-content:center;width:44px;padding:0;border-color:transparent;background:transparent}
.sch-adv .sch-m-sheet .sch-workflow-move.is-up{grid-column:3}
.sch-adv .sch-m-sheet .sch-workflow-move.is-down{grid-column:4}
.sch-adv .sch-m-sheet .sch-workflow-move:disabled{opacity:.35}
.sch-adv .sch-m-sheet .sch-workflow-move .material-symbols-rounded{font-size:20px;line-height:1}
.sch-adv .sch-m-sheet .sch-workflow-step input[id^="sched_workflow_active_"]{grid-row:1;grid-column:5;justify-self:center;width:24px;height:24px}
.sch-adv .sch-m-sheet .sch-workflow-step .sch-remove-btn{grid-row:1;grid-column:6}
.sch-adv .sch-m-sheet .sch-workflow-step>.sch-last-run{grid-row:3;grid-column:1/-1}
.sch-adv .sch-m-sheet .sch-workflow-card .sch-adv-actions .btn{flex:1 1 100%}
#schAdv .btn.sch-m-remove{width:100%;min-height:48px;border-color:rgba(255,92,92,.32);background:transparent;color:#ff8a8a}
#schAdv .btn.sch-m-remove:hover{border-color:rgba(255,112,112,.48);background:rgba(255,72,72,.12)}
}
` }));

  // state
  let _pairs = [], _jobs = [], _workflows = [], _captureJobs = [], _eventRules = [], _advEnabled = false, _loading = false;
  let _webhooks = {
    enabled: false,
    url: "",
    base_url: "",
    start_url: "",
    success_url: "",
    failure_url: "",
    payload_format: "crosswatch",
    notifiarr_channel_id: "",
    pushover_token: "",
    pushover_user: "",
    timeout_seconds: 10,
    alert_on_unresolved: false,
    alert_on_watcher: false,
    alert_on_provider_auth: false,
    notify_start: true,
    notify_success: true,
    notify_failure: true,
    success_only_changes: false,
    failure_once: false
  };
  const WEBHOOK_MESSAGE_FIELDS = [
    ["#schWebhookNotifyStart", "notify_start"],
    ["#schWebhookNotifySuccess", "notify_success"],
    ["#schWebhookSuccessOnlyChanges", "success_only_changes"],
    ["#schWebhookNotifyFailure", "notify_failure"],
    ["#schWebhookAlertUnresolved", "alert_on_unresolved"],
    ["#schWebhookFailureOnce", "failure_once"],
    ["#schWebhookAlertWatcher", "alert_on_watcher"],
    ["#schWebhookAlertProviderAuth", "alert_on_provider_auth"]
  ];
  let _webhooksHydrated = false;
  let _webhooksSaved = null;
  let _captureProviders = [];
  let _eventRoutes = { watcher: [], webhook: [] }, _eventRouteError = "";
  let _itemRuns = {};
  const DAY = Array.from({ length: 7 }, (_, d) => new Date(2024, 0, 1 + d).toLocaleDateString((window.CW?.I18n || window.__cwI18n)?.locale || "en", { weekday: "short" }));
  const EVENT_SOURCE_OPTIONS = [["watcher", T("scheduler.trigger.watcher")], ["webhook", T("scheduler.trigger.webhook")]];
  const EVENT_NAME_OPTIONS = [["start", T("scheduler.trigger.start")], ["pause", T("scheduler.trigger.pause")], ["stop", T("scheduler.trigger.stop")]];
  const EVENT_MEDIA_OPTIONS = [["", T("scheduler.trigger.any")], ["movie", T("scheduler.trigger.movie")], ["episode", T("scheduler.trigger.episode")]];
  const HELP_TIPS = {
    std_enabled: T("scheduler.help.stdEnabled"),
    std_frequency: T("scheduler.help.stdFrequency"),
    std_every_n_hours: T("scheduler.help.stdEveryNHours"),
    std_time: T("scheduler.help.stdTime"),
    std_custom_interval: T("scheduler.help.stdCustomInterval"),
    time_pair: T("scheduler.help.timePair"),
    time_time: T("scheduler.help.timeTime"),
    time_days: T("scheduler.help.timeDays"),
    time_after: T("scheduler.help.timeAfter"),
    workflow_recurrence: T("scheduler.help.workflowRecurrence"),
    workflow_steps: T("scheduler.help.workflowSteps"),
    capture_target: T("scheduler.help.captureTarget"),
    capture_feature: T("scheduler.help.captureFeature"),
    capture_label: T("scheduler.help.captureLabel"),
    capture_retention_days: T("scheduler.help.captureRetentionDays"),
    capture_max_captures: T("scheduler.help.captureMaxCaptures"),
    capture_cleanup: T("scheduler.help.captureCleanup"),
    source: T("scheduler.help.source"),
    event: T("scheduler.help.event"),
    filters: T("scheduler.help.filters"),
    action: T("scheduler.help.action"),
    guardrails: T("scheduler.help.guardrails"),
    webhook_url: T("scheduler.help.webhookUrl"),
    webhook_notifiarr_url: T("scheduler.help.webhookNotifiarrUrl"),
    webhook_ntfy_url: T("scheduler.help.webhookNtfyUrl"),
    webhook_format: T("scheduler.help.webhookFormat"),
    webhook_pushover_token: T("scheduler.help.webhookPushoverToken"),
    webhook_pushover_user: T("scheduler.help.webhookPushoverUser"),
    webhook_base: T("scheduler.help.webhookBase"),
    webhook_notifiarr_channel: T("scheduler.help.webhookNotifiarrChannel"),
    webhook_timeout: T("scheduler.help.webhookTimeout"),
    webhook_start: T("scheduler.help.webhookStart"),
    webhook_success: T("scheduler.help.webhookSuccess"),
    webhook_failure: T("scheduler.help.webhookFailure"),
    webhook_messages: T("scheduler.help.webhookMessages"),
    webhook_test: T("scheduler.help.webhookTest")
  };
  const defaultJob = () => ({ id: genId(), pair_id: null, at: null, days: [], after: null, active: true });
  const defaultWorkflowStep = () => ({ id: genId(), pair_id: null, active: true });
  const defaultWorkflow = () => ({
    id: genId(),
    mode: "hourly",
    every_n_hours: 1,
    daily_time: "03:30",
    custom_interval_minutes: 60,
    steps: [defaultWorkflowStep()],
    active: true
  });
  const defaultCaptureJob = () => ({
    id: genId(),
    provider: "",
    instance: "default",
    feature: "",
    at: null,
    days: [],
    label_template: "",
    retention_days: 0,
    max_captures: 0,
    auto_delete_old: false,
    active: true
  });
  const defaultEventRule = () => ({
    id: genId(),
    source: _eventRoutes.watcher?.length ? "watcher" : _eventRoutes.webhook?.length ? "webhook" : "watcher",
    event: "stop",
    filters: {
      route_id: "",
      provider: "",
      provider_instance: "",
      media_type: "",
      min_progress: null
    },
    action: {
      kind: "sync_pair",
      pair_id: null
    },
    guardrails: {
      cooldown_minutes: 15,
      dedupe_window_seconds: 30,
      max_runs_per_hour: 4
    },
    active: true
  });
  const normalizeWebhookFormat = (value) => {
    const text = String(value || "").trim().toLowerCase().replace("-", "_");
    if (text === "notifiarr" || text === "notifiarr_passthrough") return "notifiarr";
    return text === "pushover" || text === "ntfy" ? text : "crosswatch";
  };
  const normalizeWebhooks = (raw = {}) => ({
    enabled: raw.enabled === true,
    url: String(raw.url || raw.default_url || raw.defaultUrl || "").trim(),
    base_url: String(raw.base_url || raw.baseUrl || raw.healthchecks_base_url || raw.healthchecksBaseUrl || "").trim(),
    start_url: String(raw.start_url || raw.startUrl || "").trim(),
    success_url: String(raw.success_url || raw.successUrl || "").trim(),
    failure_url: String(raw.failure_url || raw.failureUrl || "").trim(),
    payload_format: normalizeWebhookFormat(raw.payload_format || raw.payloadFormat || raw.format),
    notifiarr_channel_id: String(raw.notifiarr_channel_id || raw.notifiarrChannelId || "").trim(),
    pushover_token: String(raw.pushover_token || raw.pushoverToken || "").trim(),
    pushover_user: String(raw.pushover_user || raw.pushoverUser || "").trim(),
    timeout_seconds: Math.max(1, Math.min(60, parseInt(raw.timeout_seconds || raw.timeoutSeconds || 10, 10) || 10)),
    alert_on_unresolved: (raw.alert_on_unresolved ?? raw.alertOnUnresolved) === true,
    alert_on_watcher: (raw.alert_on_watcher ?? raw.alertOnWatcher) === true,
    alert_on_provider_auth: (raw.alert_on_provider_auth ?? raw.alertOnProviderAuth) === true,
    notify_start: raw.notify_start !== false,
    notify_success: raw.notify_success !== false,
    notify_failure: raw.notify_failure !== false,
    success_only_changes: raw.success_only_changes === true,
    failure_once: raw.failure_once === true
  });
  const isHttpUrl = (value) => {
    const text = String(value || "").trim();
    if (!text) return true;
    try {
      const url = new URL(text);
      return url.protocol === "http:" || url.protocol === "https:";
    } catch {
      return false;
    }
  };
  const setBooleanSelect = (sel, v) => {
    if (!sel) return;
    const want = v ? "true" : "false";
    const opts = [...(sel.options || [])];
    let hit = opts.find(o => String(o.value).trim().toLowerCase() === want);
    if (!hit) {
      const labels = v ? ["enabled","enable","on","yes","true","1"] : ["disabled","disable","off","no","false","0"];
      hit = opts.find(o => labels.includes(String(o.textContent).trim().toLowerCase()));
    }
    if (hit) sel.value = hit.value;
  };

  const asInt = (value, fallback, minimum = null) => {
    let out = parseInt(value, 10);
    if (!Number.isFinite(out)) out = fallback;
    if (minimum != null && out < minimum) out = minimum;
    return out;
  };
  const refreshSelectUi = (node) => {
    if (!node) return;
    try { window.CW?.IconSelect?.enhance?.(node, node.__cwIconSelectCfg || { className: "cw-plain-select" }); } catch {}
  };
  const setSelectValue = (node, value) => {
    if (!node) return;
    node.value = value;
    refreshSelectUi(node);
  };

  const normalizeStandardMode = (mode) => {
    const raw = String(mode || "").trim().toLowerCase();
    if (raw === "hourly") return "hourly";
    if (raw === "daily_time") return "daily_time";
    if (raw === "custom_interval") return "custom_interval";
    if (raw === "every_n_hours") return "every_n_hours";
    return "hourly";
  };

  const getStandardField = (id) => $("#" + id)?.closest(".field") || null;
  const describeMinutes = (minutes) => {
    const safe = Math.max(15, asInt(minutes, 60, 15));
    if (safe % 60 === 0) return T("scheduler.count.hours", {count: safe / 60});
    return T("scheduler.count.minutes", {count: safe});
  };
  const describeHours = (hours) => {
    const safe = Math.max(2, asInt(hours, 12, 1));
    return T("scheduler.count.hours", {count: safe});
  };
  const getCustomIntervalMinutes = () => {
    const value = asInt($("#schCustomValue")?.value || "60", 60, 1);
    const unit = String($("#schCustomUnit")?.value || "minutes").trim().toLowerCase();
    return Math.max(15, unit === "hours" ? value * 60 : value);
  };
  const setCustomIntervalFromMinutes = (minutes) => {
    const safe = Math.max(15, asInt(minutes, 60, 15));
    const valueEl = $("#schCustomValue");
    const unitEl = $("#schCustomUnit");
    if (!valueEl || !unitEl) return;
    setSelectValue(unitEl, "minutes");
    valueEl.min = "15";
    valueEl.step = "15";
    valueEl.value = String(safe);
  };
  const ensureStandardWizard = () => {
    const basic = $("#sec-scheduling .cw-subpanel[data-sub='basic'] .auth-card");
    if (!basic) return null;
    let wizard = $("#schStdWizard", basic);
    if (!wizard) {
      wizard = el("div", "sch-std-wizard");
      wizard.id = "schStdWizard";
      wizard.innerHTML = `
        <section class="sch-std-summary" id="schStdSummary">
          <div class="sch-std-summary-copy">
            <div class="sch-std-summary-kicker">${TH("scheduler.std.currentPlan")}</div>
            <div class="sch-std-summary-text" id="schStdSummaryText"></div>
            <div class="sch-std-summary-note" id="schStdSummaryNote"></div>
          </div>
          <div class="sch-std-summary-state" id="schStdSummaryState">${TH("scheduler.std.idle")}</div>
        </section>
        <section class="sch-std-step" id="schStdStep1">
          <div class="sch-std-step-head">
            <div class="sch-std-step-kicker">${TH("scheduler.std.step1")}</div>
            <div class="sch-std-step-title">${TH("scheduler.std.chooseFrequency")}</div>
            <div class="sch-std-step-copy">${TH("scheduler.std.chooseFrequencyHint")}</div>
          </div>
        </section>
        <section class="sch-std-step" id="schStdStep2">
          <div class="sch-std-step-head">
            <div class="sch-std-step-kicker">${TH("scheduler.std.step2")}</div>
            <div class="sch-std-step-title" id="schStdDetailTitle">${TH("scheduler.std.review")}</div>
            <div class="sch-std-step-copy" id="schStdDetailCopy">${TH("scheduler.std.reviewHint")}</div>
          </div>
        </section>
        <section class="sch-std-warning" id="schStdWarning" aria-live="polite">
          <div class="sch-std-warning-title">CAUTION</div>
          <div class="sch-std-warning-copy" id="schStdWarningCopy"></div>
        </section>
      `;
      const fieldsWrap = basic.querySelector(".auth-card-fields");
      if (fieldsWrap) {
        fieldsWrap.style.padding = "0";
        fieldsWrap.style.gap = "0";
        fieldsWrap.after(wizard);
      }
      else basic.appendChild(wizard);
    }

    const step1 = $("#schStdStep1", wizard);
    const step2 = $("#schStdStep2", wizard);
    const modeField = getStandardField("schMode");
    const everyField = getStandardField("schN");
    const timeField = getStandardField("schTime");
    const customField = getStandardField("schCustomValue");
    if (modeField && step1 && !step1.contains(modeField)) step1.appendChild(modeField);
    [everyField, timeField, customField].forEach((field) => {
      if (field && step2 && !step2.contains(field)) step2.appendChild(field);
    });
    const customRow = $("#schCustomValue")?.parentElement;
    if (customRow) customRow.classList.add("sch-std-inline");
    return wizard;
  };
  const updateStandardWizard = () => {
    const wizard = ensureStandardWizard();
    if (!wizard) return;
    const mode = normalizeStandardMode($("#schMode")?.value || "hourly");
    const everyField = getStandardField("schN");
    const timeField = getStandardField("schTime");
    const customField = getStandardField("schCustomValue");
    const summaryText = $("#schStdSummaryText", wizard);
    const summaryNote = $("#schStdSummaryNote", wizard);
    const summaryState = $("#schStdSummaryState", wizard);
    const detailTitle = $("#schStdDetailTitle", wizard);
    const detailCopy = $("#schStdDetailCopy", wizard);
    const warning = $("#schStdWarning", wizard);
    const warningCopy = $("#schStdWarningCopy", wizard);
    const stdOn = String($("#schEnabled")?.value || "").trim().toLowerCase() === "true";
    const advOn = !!$("#schAdvEnabled")?.checked;

    if ($("#schMode")) setSelectValue($("#schMode"), mode);
    if ($("#schCustomUnit")?.value === "hours") {
      const val = asInt($("#schCustomValue")?.value || "1", 1, 1);
      $("#schCustomValue").min = "1";
      $("#schCustomValue").step = "1";
      $("#schCustomValue").value = String(val);
    } else if ($("#schCustomValue")) {
      const val = asInt($("#schCustomValue")?.value || "60", 60, 15);
      $("#schCustomValue").min = "15";
      $("#schCustomValue").step = "15";
      $("#schCustomValue").value = String(val);
    }
    if ($("#schN")) {
      $("#schN").min = "2";
      $("#schN").step = "1";
      $("#schN").value = String(asInt($("#schN")?.value || "12", 12, 2));
    }
    if ($("#schCustomUnit")) refreshSelectUi($("#schCustomUnit"));

    [everyField, timeField, customField].forEach((field) => field?.classList.add("sch-std-field-hidden"));
    getStandardField("schMode")?.classList.add("sch-std-primary");
    [getStandardField("schMode"), everyField, timeField, customField].forEach((field) => field?.classList.remove("sch-std-active"));

    let summary = T("scheduler.std.hourly");
    let note = T("scheduler.std.hourlyNote");
    let detailHeading = T("scheduler.std.hourlyHeading");
    let detailBody = T("scheduler.std.hourlyBody");

    if (mode === "every_n_hours") {
      const hours = Math.max(2, asInt($("#schN")?.value || "12", 12, 1));
      if ($("#schN")) $("#schN").value = String(hours);
      everyField?.classList.remove("sch-std-field-hidden");
      everyField?.classList.add("sch-std-active");
      summary = T("scheduler.std.runsEvery", {interval: describeHours(hours)});
      note = T("scheduler.std.everyNote");
      detailHeading = T("scheduler.std.everyHeading");
      detailBody = T("scheduler.std.everyBody");
    } else if (mode === "daily_time") {
      const time = $("#schTime")?.value || "03:30";
      timeField?.classList.remove("sch-std-field-hidden");
      timeField?.classList.add("sch-std-active");
      summary = T("scheduler.std.runsDaily", {time});
      note = T("scheduler.std.dailyNote");
      detailHeading = T("scheduler.std.dailyHeading");
      detailBody = T("scheduler.std.dailyBody");
    } else if (mode === "custom_interval") {
      const minutes = getCustomIntervalMinutes();
      customField?.classList.remove("sch-std-field-hidden");
      customField?.classList.add("sch-std-active");
      summary = T("scheduler.std.runsEvery", {interval: describeMinutes(minutes)});
      note = minutes < 60
        ? T("scheduler.std.customShortNote")
        : T("scheduler.std.customNote");
      detailHeading = T("scheduler.std.customHeading");
      detailBody = T("scheduler.std.customBody");
      if (warning && warningCopy) {
        warning.classList.toggle("is-visible", minutes < 60);
        warningCopy.textContent = T("scheduler.std.customWarning");
      }
    }

    if (mode !== "custom_interval" && warning) warning.classList.remove("is-visible");
    if (summaryText) summaryText.textContent = summary;
    if (summaryNote) summaryNote.textContent = note;
    if (summaryState) summaryState.textContent = stdOn ? (advOn ? T("scheduler.std.bothActive") : T("scheduler.std.active")) : T("scheduler.std.savedOff");
    if (detailTitle) detailTitle.textContent = detailHeading;
    if (detailCopy) detailCopy.textContent = detailBody;
  };
  const wireStandardWizard = () => {
    const ids = ["schMode", "schN", "schTime", "schCustomValue", "schCustomUnit"];
    ids.forEach((id) => {
      const node = $("#" + id);
      if (!node || node.dataset.stdWizardWired === "1") return;
      const handler = () => {
        updateStandardWizard();
        try { window.cwSchedSettingsHubUpdate?.(); } catch {}
      };
      node.addEventListener("change", handler);
      node.addEventListener("input", handler);
      node.dataset.stdWizardWired = "1";
    });
  };

  const syncSchedulerTabVisibility = () => {
    const active = $("#sched-pane-tabs [data-sub].active");
    const sub = String(active?.dataset?.sub || "basic").toLowerCase();
    $("#schWebhooks")?.classList.toggle("hidden", sub !== "webhooks");
  };

const ensureStdEnabledToggle = () => {
  const sel = $("#schEnabled");
  if (!sel) return;
  const box = sel.parentElement;
  if (!box) return;
  box.classList.add("sch-std-enable-field");

  const lab = box.querySelector("label");
  if (lab) lab.remove();
  sel.style.display = "none";

  const head = $("#sec-scheduling .sch-std-head");
  const host = head || box;
  let t = $("#schEnabledToggle")?.closest(".sch-std-toggle") || null;
  if (!t) {
    t = el("label", "cx-toggle sch-std-toggle");
    t.innerHTML = `<input type="checkbox" id="schEnabledToggle"><span class="cx-toggle-ui" aria-hidden="true"></span><span class="cx-toggle-text">${TH("scheduler.std.use")}</span><span class="cx-toggle-state" aria-hidden="true"></span>`;
  }
  if (t.parentElement !== host) host.appendChild(t);

  const cb = $("#schEnabledToggle", t);
  if (!cb) return;
  const syncFromSel = () => {
    cb.checked = String(sel.value || "").trim().toLowerCase() === "true";
    t.dataset.checked = cb.checked ? "true" : "false";
    t.setAttribute("aria-checked", cb.checked ? "true" : "false");
  };
  sel.__toggleSync = syncFromSel;
  syncFromSel();

  if (!cb.__stdToggleWired) cb.addEventListener("change", () => {
    setBooleanSelect(sel, cb.checked);
    try { sel.dispatchEvent(new Event("change", { bubbles: true })); } catch {}
    try { sel.dispatchEvent(new Event("input", { bubbles: true })); } catch {}

    updatePlanState();
  });
  cb.__stdToggleWired = true;

  if (!sel.__toggleEnhanced) sel.addEventListener("change", syncFromSel);
  sel.__toggleEnhanced = true;
};

  const decorateStandardPanel = () => {
    const basic = $("#sec-scheduling .cw-subpanel[data-sub='basic'] .auth-card");
    if (!basic || basic.dataset.schDecorated === "1") return;
    const head = el("div", "sch-std-head");
    head.innerHTML = `
      <div class="sch-std-head-copy sch-card-head">
        <span class="material-symbols-rounded sch-card-icon" aria-hidden="true">edit_calendar</span>
        <div class="sch-card-head-copy">
          <div class="sch-std-title">${TH("scheduler.std.title")}</div>
          <div class="sch-std-copy">${TH("scheduler.std.intro")}</div>
        </div>
      </div>
    `;
    basic.prepend(head);
    ensureStandardWizard();
    basic.dataset.schDecorated = "1";
  };

  const decorateStandardFieldHelp = () => {
    const basic = $("#sec-scheduling .cw-subpanel[data-sub='basic'] .auth-card");
    if (!basic) return;
    const tipsByLabel = {
      [T("common.actions.enable")]: "std_enabled",
      [T("sync.schedule.frequency")]: "std_frequency",
      [T("sync.schedule.mode.everyN")]: "std_every_n_hours",
      [T("sync.schedule.time")]: "std_time",
      [T("sync.schedule.customInterval")]: "std_custom_interval"
    };
    basic.querySelectorAll(".field > .muted").forEach((label) => {
      if (!label || label.dataset.helpDecorated === "1") return;
      const text = String(label.textContent || "").trim();
      const helpKey = tipsByLabel[text];
      if (!helpKey) return;
      const tip = HELP_TIPS[helpKey] || "";
      const wrap = el("span", "th-help");
      const textNode = document.createElement("span");
      textNode.textContent = text;
      wrap.appendChild(textNode);
      const btn = el("button", "sch-help");
      btn.type = "button";
      btn.setAttribute("aria-label", T("scheduler.helpFor", {label: text}));
      if (tip) btn.title = tip;
      btn.onclick = (e) => {
        e.preventDefault();
        e.stopPropagation();
      };
      wrap.appendChild(btn);
      label.textContent = "";
      label.appendChild(wrap);
      label.dataset.helpDecorated = "1";
    });
  };

  const updatePlanState = () => {
    _advEnabled = !!$("#schAdvEnabled")?.checked;
    updateStandardWizard();
    try { updateAdvancedStatus(); } catch {}

    try { window.refreshSchedulingBanner?.(); } catch {}
    try { window.cwSchedSettingsHubUpdate?.(); } catch {}
  };

  // data
  const fetchPairs = async () => {
    if (authSetupPending()) { _pairs = []; return; }
    try {
      const r = await fetch("/api/pairs", { cache: "no-store" });
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      const arr = await r.json();
      _pairs = Array.isArray(arr) ? arr.map((p, index) => ({
        id: String(p.id),
        order: index + 1,
        label: `${String(p.source || "").toUpperCase()} -> ${String(p.target || "").toUpperCase()} ${String(p.mode || "")}`.trim(),
        enabled: !!p.enabled,
        source: String(p.source || "").trim().toLowerCase(),
        target: String(p.target || "").trim().toLowerCase(),
        source_instance: String(p.source_instance || "default").trim() || "default",
        target_instance: String(p.target_instance || "default").trim() || "default",
        mode: String(p.mode || "").trim(),
        features: p.features && typeof p.features === "object" ? p.features : {},
      })) : [];
    } catch (e) { console.warn("[scheduler] /api/pairs failed", e); }
  };
  const fetchCaptureProviders = async () => {
    _captureProviders = [];
    if (authSetupPending()) return;
    try {
      const res = await fetch("/api/snapshots/manifest", { cache: "no-store" });
      const data = await res.json();
      const rows = Array.isArray(data?.providers) ? data.providers : [];
      _captureProviders = rows.map((row) => {
        const features = row && typeof row.features === "object" ? row.features : {};
        const supported = ["watchlist", "ratings", "history", "progress", "collection"].filter((feature) => !!features?.[feature]);
        return {
          id: String(row?.id || "").trim().toUpperCase(),
          label: String(row?.label || row?.id || "").trim() || String(row?.id || "").trim().toUpperCase(),
          configured: !!row?.configured,
          features: supported,
          instances: Array.isArray(row?.instances) ? row.instances.map((inst) => ({
            id: String(inst?.id || "default").trim() || "default",
            label: String(inst?.label || inst?.id || T("scheduler.default")).trim() || T("scheduler.default"),
            configured: inst?.configured !== false
          })) : []
        };
      }).filter((row) => row.id);
    } catch (e) {
      console.warn("[scheduler] /api/snapshots/manifest failed", e);
      _captureProviders = [];
    }
  };
  const eventRoutesFor = source => Array.isArray(_eventRoutes?.[source]) ? _eventRoutes[source] : [];
  const eventSourceReady = source => eventRoutesFor(source).length > 0;
  const eventSourceLabel = source => String(source || "").trim().toLowerCase() === "webhook" ? T("scheduler.trigger.webhook") : T("scheduler.trigger.watcher");
  const findEventRoute = (source, routeId) => eventRoutesFor(source).find(r => String(r?.id || "") === String(routeId || ""));
  const fetchEventRoutes = async () => {
    _eventRoutes = { watcher: [], webhook: [] };
    _eventRouteError = "";
    if (authSetupPending()) return;
    try {
      const res = await fetch("/api/scrobble/event_routes", { cache: "no-store" });
      const data = await res.json();
      _eventRoutes = {
        watcher: Array.isArray(data?.watcher_routes) ? data.watcher_routes.filter(r => r && typeof r === "object" && String(r.id || "").trim()) : [],
        webhook: Array.isArray(data?.webhook_routes) ? data.webhook_routes.filter(r => r && typeof r === "object" && String(r.id || "").trim()) : []
      };
      if (!eventSourceReady("watcher") && !eventSourceReady("webhook")) _eventRouteError = T("scheduler.v.noRoutes");
    } catch (e) {
      console.warn("[scheduler] /api/scrobble/event_routes failed", e);
      _eventRouteError = T("scheduler.v.routesFailed");
    }
  };
  const sourceOptions = current => EVENT_SOURCE_OPTIONS.map(([value, label]) => [
    value,
    eventSourceReady(value) ? label : T("scheduler.unavailable", {label}),
    eventSourceReady(value) ? null : { disabled: true, selected: String(current || "") === value }
  ]);
  const routeOptions = (source, current) => {
    const routes = eventRoutesFor(source);
    const emptyLabel = source === "webhook" ? T("scheduler.selectWebhook") : T("scheduler.selectRoute");
    const missingLabel = source === "webhook" ? T("scheduler.noWebhooks") : T("scheduler.noRoutesShort");
    const options = [["", routes.length ? emptyLabel : missingLabel]];
    if (current && !routes.some(r => String(r?.id || "") === String(current))) options.push([current, T("scheduler.missingRoute", {id: current}), { disabled: true, selected: true }]);
    [...routes].sort((a, b) => String(a.label || a.id).localeCompare(String(b.label || b.id), undefined, { sensitivity: "base", numeric: true })).forEach(route => options.push([route.id, route.label || route.id]));
    return options;
  };
  const eventRuleIssue = rule => {
    const pairId = String(rule?.action?.pair_id || "").trim();
    const routeId = String(rule?.filters?.route_id || "").trim();
    const hasContent = !!pairId || !!routeId;
    if (!hasContent) return "";
    if (!eventSourceReady(rule?.source || "")) return T("scheduler.v.eventSource", {id: rule?.id || ""}).trim();
    if (!routeId) return T("scheduler.v.eventRoute", {source: eventSourceLabel(rule?.source).toLowerCase()});
    if (!pairId) return T("scheduler.v.eventPair");
    return "";
  };
  const eventRuleSettings = (rule) => {
    const n = normalizeEventRule(rule);
    return JSON.stringify([n.source, n.event, n.filters.media_type, n.filters.min_progress, n.guardrails, n.active]);
  };
  const isUntouchedEventRule = (rule) => {
    const pairId = String(rule?.action?.pair_id || "").trim();
    const routeId = String(rule?.filters?.route_id || "").trim();
    return !pairId && !routeId && eventRuleSettings(rule) === eventRuleSettings(defaultEventRule());
  };
  const serializableEventRules = () => {
    const out = [];
    const issues = [];
    _eventRules.forEach(rule => {
      const issue = eventRuleIssue(rule);
      if (issue) {
        issues.push(issue);
        return;
      }
      if (isUntouchedEventRule(rule)) return;
      out.push(rule);
    });
    return { rules: out, issues };
  };
  const syncRuleRoute = rule => {
    if (!rule?.filters) rule.filters = {};
    if (findEventRoute(rule.source, rule.filters.route_id || "")) return;
    rule.filters.route_id = "";
  };
  const isEnabled = pid => !!_pairs.find(p => String(p.id) === String(pid) && p.enabled);
  const normalizeEventRule = (rule = {}) => {
    const filters = rule && typeof rule.filters === "object" ? rule.filters : {};
    const action = rule && typeof rule.action === "object" ? rule.action : {};
    const guardrails = rule && typeof rule.guardrails === "object" ? rule.guardrails : {};
    const def = defaultEventRule();
    return {
      id: rule.id || genId(),
      source: ["watcher", "webhook"].includes(String(rule.source || "").trim().toLowerCase()) ? String(rule.source).trim().toLowerCase() : def.source,
      event: ["start", "pause", "stop"].includes(String(rule.event || "").trim().toLowerCase()) ? String(rule.event).trim().toLowerCase() : def.event,
      filters: {
        route_id: String(filters.route_id || filters.routeId || "").trim(),
        provider: String(filters.provider || "").trim().toLowerCase(),
        provider_instance: String(filters.provider_instance || filters.providerInstance || "").trim(),
        media_type: ["movie", "episode"].includes(String(filters.media_type || "").trim().toLowerCase()) ? String(filters.media_type).trim().toLowerCase() : "",
        min_progress: filters.min_progress === "" || filters.min_progress == null ? null : Math.max(0, Math.min(100, parseInt(filters.min_progress, 10) || 0))
      },
      action: {
        kind: "sync_pair",
        pair_id: String(action.pair_id || action.pairId || "").trim() || null
      },
      guardrails: {
        cooldown_minutes: Math.max(0, parseInt(guardrails.cooldown_minutes ?? def.guardrails.cooldown_minutes, 10) || 0),
        dedupe_window_seconds: Math.max(0, parseInt(guardrails.dedupe_window_seconds ?? def.guardrails.dedupe_window_seconds, 10) || 0),
        max_runs_per_hour: Math.max(0, parseInt(guardrails.max_runs_per_hour ?? def.guardrails.max_runs_per_hour, 10) || 0)
      },
      active: rule.active !== false
    };
  };
  const tdCell = (label, ...children) => {
    const td = el("td");
    td.dataset.label = label;
    td.dataset.caption = colCaption(label);
    td.append(...children);
    return td;
  };
  const stackWrap = (cls, ...children) => {
    const wrap = el("div", cls);
    wrap.append(...children);
    return wrap;
  };
  const buildSelect = ({ id, value, options, onChange }) => {
    const sel = el("select");
    sel.id = id;
    sel.name = id;
    options.forEach(([optValue, label, extra]) => {
      sel.appendChild(Object.assign(el("option"), {
        value: optValue,
        textContent: label,
        selected: String(value ?? "") === String(optValue),
        ...(extra || {})
      }));
    });
    if (onChange) sel.onchange = () => {
      onChange(sel.value);
      try { updateAdvancedStatus(); } catch {}
    };
    return sel;
  };
  const buildInput = ({ id, type = "text", value = "", min = null, max = null, placeholder = "", onChange }) => {
    const input = Object.assign(el("input"), { id, name: id, type, value, placeholder });
    if (min != null) input.min = String(min);
    if (max != null) input.max = String(max);
    if (onChange) input.oninput = () => {
      onChange(input.value, input);
      try { updateAdvancedStatus(); } catch {}
    };
    if (onChange) input.onchange = () => {
      onChange(input.value, input);
      try { updateAdvancedStatus(); } catch {}
    };
    return input;
  };
  const buildCheck = ({ id, checked, label, onChange }) => {
    const line = el("label", "checkline");
    const chk = Object.assign(el("input"), { id, name: id, type: "checkbox", checked: !!checked });
    if (onChange) chk.onchange = () => {
      onChange(chk.checked);
      try { updateAdvancedStatus(); } catch {}
    };
    line.append(chk, Object.assign(el("span"), { textContent: label }));
    return line;
  };
  const fieldMini = (label, control) => stackWrap("field-mini", Object.assign(el("div", "subnote"), { textContent: label }), control);
  const helpHead = (label, helpKey) => {
    const head = el("div", "subnote");
    if (!helpKey) {
      head.textContent = label;
      return head;
    }
    const wrap = el("span", "th-help");
    wrap.appendChild(Object.assign(el("span"), { textContent: label }));
    const btn = Object.assign(el("button"), {
      className: "sch-help",
      type: "button",
      ariaLabel: T("scheduler.helpFor", {label}),
      title: HELP_TIPS[helpKey] || ""
    });
    btn.dataset.helpKey = helpKey;
    btn.onclick = (e) => {
      e.preventDefault();
      e.stopPropagation();
    };
    wrap.appendChild(btn);
    head.appendChild(wrap);
    return head;
  };
  const fieldMiniHelp = (label, control, helpKey) => stackWrap("field-mini", helpHead(label, helpKey), control);
  const headedCell = (headClass) => (label, helpKey, ...children) => {
    const head = helpHead(colCaption(label), helpKey);
    head.classList.add(headClass);
    return tdCell(label, head, ...children);
  };
  const eventCell = headedCell("sch-event-cell-head");
  const planCell = headedCell("sch-cell-head");
  const setWebhookToggleState = (input, on) => {
    const toggle = input?.closest(".cx-toggle");
    if (!toggle) return;
    toggle.dataset.checked = on ? "true" : "false";
    toggle.setAttribute("aria-checked", on ? "true" : "false");
  };
  const syncWebhooksFromFields = () => {
    if (!_webhooksHydrated) {
      applyWebhookVisibility();
      return;
    }
    const enabledInput = $("#schWebhookEnabled");
    _webhooks = normalizeWebhooks({
      enabled: !!enabledInput?.checked,
      url: $("#schWebhookUrl")?.value || "",
      base_url: $("#schWebhookBase")?.value || "",
      start_url: $("#schWebhookStart")?.value || "",
      success_url: $("#schWebhookSuccess")?.value || "",
      failure_url: $("#schWebhookFailure")?.value || "",
      payload_format: $("#schWebhookFormat")?.value || "crosswatch",
      notifiarr_channel_id: $("#schWebhookNotifiarrChannel")?.value || "",
      pushover_token: $("#schWebhookPushoverToken")?.value || "",
      pushover_user: $("#schWebhookPushoverUser")?.value || "",
      timeout_seconds: $("#schWebhookTimeout")?.value || 10,
      ...Object.fromEntries(WEBHOOK_MESSAGE_FIELDS.map(([selector, key]) => [key, !!$(selector)?.checked]))
    });
    setWebhookToggleState(enabledInput, _webhooks.enabled);
    applyWebhookVisibility();
  };
  const webhookFormat = () => normalizeWebhookFormat(_webhooks.payload_format);
  const WEBHOOK_URL_FIELD = {
    crosswatch: { label: T("scheduler.hooks.allUrl"), help: "webhook_url", placeholder: "https://hooks.example.com/crosswatch", hint: T("scheduler.hooks.allUrlHint") },
    notifiarr: { label: T("scheduler.hooks.notifiarrUrl"), help: "webhook_notifiarr_url", placeholder: "https://notifiarr.com/api/v1/notification/passthrough/YOUR_API_KEY", hint: T("scheduler.hooks.notifiarrHint") },
    ntfy: { label: T("scheduler.hooks.ntfyUrl"), help: "webhook_ntfy_url", placeholder: "https://ntfy.sh/your-topic", hint: T("scheduler.hooks.ntfyHint") }
  };
  const WEBHOOK_CONNECT_COPY = {
    crosswatch: T("scheduler.hooks.cwCopy"),
    notifiarr: T("scheduler.hooks.notifiarrCopy"),
    pushover: T("scheduler.hooks.pushoverCopy"),
    ntfy: T("scheduler.hooks.ntfyCopy")
  };
  const isPushoverKey = (value) => /^[A-Za-z0-9]{30}$/.test(String(value || "").trim());
  const WEBHOOK_FORMAT_LABEL = { crosswatch: "CrossWatch JSON", notifiarr: "Notifiarr Passthrough", pushover: "Pushover", ntfy: "ntfy" };
  const webhookDestinationSet = (hooks) => {
    const format = normalizeWebhookFormat(hooks.payload_format);
    if (format === "pushover") return isPushoverKey(hooks.pushover_token) && isPushoverKey(hooks.pushover_user);
    if (format !== "crosswatch") return !!hooks.url;
    return [hooks.url, hooks.base_url, hooks.start_url, hooks.success_url, hooks.failure_url].some(Boolean);
  };
  const webhooksDirty = () => !!_webhooksSaved && JSON.stringify(normalizeWebhooks(_webhooks)) !== JSON.stringify(_webhooksSaved);
  const renderWebhookSummary = () => {
    const text = $("#schWebhookSummaryText");
    const note = $("#schWebhookSummaryNote");
    const state = $("#schWebhookSummaryState");
    if (!text || !note || !state || !_webhooksSaved) return;
    const label = WEBHOOK_FORMAT_LABEL[normalizeWebhookFormat(_webhooksSaved.payload_format)];
    const ready = webhookDestinationSet(_webhooksSaved);
    const dirty = webhooksDirty();
    text.textContent = ready ? T("scheduler.hooks.isSetUp", {label}) : T("scheduler.hooks.nothingSetUp");
    if (dirty) {
      note.textContent = T("scheduler.hooks.unsavedNote");
    } else if (!ready) {
      note.textContent = T("scheduler.hooks.pickService");
    } else if (_webhooksSaved.enabled) {
      note.textContent = T("scheduler.hooks.sending");
    } else {
      note.textContent = T("scheduler.hooks.offNote");
    }
    state.textContent = dirty ? T("scheduler.hooks.unsaved") : !ready ? T("scheduler.hooks.needsSetup") : _webhooksSaved.enabled ? T("scheduler.active") : T("scheduler.off");
    state.dataset.state = dirty || !ready ? "attention" : _webhooksSaved.enabled ? "active" : "off";
  };
  const applyWebhookVisibility = () => {
    renderWebhookSummary();
    const root = $("#schWebhooks");
    if (!root) return;
    const format = webhookFormat();
    root.dataset.payloadFormat = format;
    root.querySelectorAll("[data-webhook-needs]").forEach((node) => {
      node.hidden = !_webhooks[node.dataset.webhookNeeds];
    });
    const savedFormat = _webhooksSaved && webhookDestinationSet(_webhooksSaved) ? normalizeWebhookFormat(_webhooksSaved.payload_format) : "";
    root.querySelectorAll("[data-webhook-service]").forEach((button) => {
      button.setAttribute("aria-pressed", button.dataset.webhookService === format ? "true" : "false");
      button.dataset.saved = button.dataset.webhookService === savedFormat ? "true" : "false";
    });
    const connectTitle = $("#schWebhookConnectTitle", root);
    const connectCopy = $("#schWebhookConnectCopy", root);
    const urlHint = $("#schWebhookUrlHint", root);
    if (connectTitle) connectTitle.textContent = T("scheduler.hooks.connect", {label: WEBHOOK_FORMAT_LABEL[format]});
    if (connectCopy) connectCopy.textContent = WEBHOOK_CONNECT_COPY[format];
    if (urlHint) urlHint.textContent = (WEBHOOK_URL_FIELD[format] || WEBHOOK_URL_FIELD.crosswatch).hint;
    const urlLabel = $("#schWebhookUrlLabel", root);
    const urlHelp = $("#schWebhookUrlHelp", root);
    const urlInput = $("#schWebhookUrl", root);
    const urlField = WEBHOOK_URL_FIELD[format] || WEBHOOK_URL_FIELD.crosswatch;
    if (urlLabel) urlLabel.textContent = urlField.label;
    if (urlHelp) {
      urlHelp.setAttribute("aria-label", T("scheduler.helpFor", {label: urlField.label}));
      urlHelp.dataset.helpKey = urlField.help;
      urlHelp.title = HELP_TIPS[urlHelp.dataset.helpKey] || "";
    }
    if (urlInput) urlInput.placeholder = urlField.placeholder;
    root.querySelectorAll("[data-webhook-format-for] input,[data-webhook-format-for] select").forEach((node) => {
      const holder = node.closest("[data-webhook-format-for]");
      const formats = String(holder?.dataset?.webhookFormatFor || "").split(/\s+/).filter(Boolean);
      node.disabled = formats.length > 0 && !formats.includes(format);
    });
  };
  const renderWebhooks = () => {
    const enabled = $("#schWebhookEnabled");
    const url = $("#schWebhookUrl");
    const base = $("#schWebhookBase");
    const start = $("#schWebhookStart");
    const success = $("#schWebhookSuccess");
    const failure = $("#schWebhookFailure");
    const format = $("#schWebhookFormat");
    const notifiarrChannel = $("#schWebhookNotifiarrChannel");
    const pushoverToken = $("#schWebhookPushoverToken");
    const pushoverUser = $("#schWebhookPushoverUser");
    const timeout = $("#schWebhookTimeout");
    if (!enabled || !url || !base || !start || !success || !failure || !format || !notifiarrChannel || !pushoverToken || !pushoverUser || !timeout) return;
    enabled.checked = !!_webhooks.enabled;
    setWebhookToggleState(enabled, enabled.checked);
    url.value = _webhooks.url || "";
    base.value = _webhooks.base_url || "";
    start.value = _webhooks.start_url || "";
    success.value = _webhooks.success_url || "";
    failure.value = _webhooks.failure_url || "";
    format.value = _webhooks.payload_format || "crosswatch";
    notifiarrChannel.value = _webhooks.notifiarr_channel_id || "";
    pushoverToken.value = _webhooks.pushover_token || "";
    pushoverUser.value = _webhooks.pushover_user || "";
    timeout.value = String(_webhooks.timeout_seconds || 10);
    const more = $("#schWebhookMore");
    if (more) more.open = [_webhooks.base_url, _webhooks.start_url, _webhooks.success_url, _webhooks.failure_url].some(Boolean);
    WEBHOOK_MESSAGE_FIELDS.forEach(([selector, key]) => {
      const input = $(selector);
      if (input) input.checked = _webhooks[key];
    });
    applyWebhookVisibility();
  };
  const webhooksValidation = () => {
    syncWebhooksFromFields();
    const format = webhookFormat();
    if (format === "pushover") {
      const keys = [
        [T("scheduler.hooks.pushoverToken"), _webhooks.pushover_token],
        [T("scheduler.hooks.pushoverUser"), _webhooks.pushover_user]
      ];
      const keyIssues = keys
        .filter(([, value]) => value && !isPushoverKey(value))
        .map(([label]) => T("scheduler.hooks.pushoverKey", {label}));
      if (_webhooks.enabled && keys.some(([, value]) => !value)) {
        keyIssues.push(T("scheduler.hooks.pushoverMissing"));
      }
      return keyIssues;
    }
    const healthAlerts = _webhooks.alert_on_watcher || _webhooks.alert_on_provider_auth;
    const entries = format === "notifiarr" || format === "ntfy" ? [
      [WEBHOOK_URL_FIELD[format].label, _webhooks.url]
    ] : [
      [T("scheduler.hooks.allUrl"), _webhooks.url],
      [T("scheduler.hooks.baseUrl"), _webhooks.base_url],
      [T("scheduler.hooks.startUrl"), _webhooks.start_url],
      [T("scheduler.hooks.successUrl"), _webhooks.success_url],
      [T("scheduler.hooks.failureUrl"), _webhooks.failure_url]
    ];
    const issues = [];
    entries.forEach(([label, value]) => {
      if (value && !isHttpUrl(value)) issues.push(T("scheduler.hooks.httpUrl", {label}));
    });
    if (format === "notifiarr" && _webhooks.notifiarr_channel_id && !/^\d+$/.test(_webhooks.notifiarr_channel_id)) {
      issues.push(T("scheduler.hooks.channelNumeric"));
    }
    if (_webhooks.enabled && !entries.some(([, value]) => String(value || "").trim())) {
      issues.push(format === "crosswatch"
        ? T("scheduler.hooks.addCallback")
        : T("scheduler.hooks.addUrl", {label: WEBHOOK_URL_FIELD[format].label}));
    }
    if (_webhooks.enabled && healthAlerts && format === "crosswatch" && !_webhooks.url) {
      issues.push(T("scheduler.hooks.alertsNeedUrl"));
    }
    return issues;
  };
  const sendWebhookTest = async () => {
    const button = $("#btnWebhookTest");
    const status = $("#schWebhookTestStatus");
    syncWebhooksFromFields();
    if (webhooksDirty()) {
      statusText(status, T("scheduler.hooks.saveFirst"));
      return;
    }
    const label = WEBHOOK_FORMAT_LABEL[normalizeWebhookFormat(_webhooksSaved?.payload_format)];
    if (button) button.disabled = true;
    statusText(status, T("scheduler.hooks.sendingTest"));
    try {
      const res = await fetch("/api/scheduling/webhooks/test", { method: "POST" });
      const data = await res.json().catch(() => ({}));
      statusText(status, res.ok && data.ok ? T("scheduler.hooks.testDelivered", {label}) : T("scheduler.hooks.testFailedDetail", {error: data.error || `HTTP ${res.status}`}));
    } catch {
      statusText(status, T("scheduler.hooks.unreachable"));
    } finally {
      if (button) button.disabled = false;
    }
  };
  const alignedField = (control) => stackWrap("field-mini control-align", Object.assign(el("div", "subnote"), { textContent: T("scheduler.label") }), control);
  const guardInput = ({ id, value, placeholder, title, onChange }) => {
    const input = buildInput({ id, type: "number", min: 0, value, placeholder, onChange });
    if (title) input.title = title;
    return input;
  };
  const providerMeta = () => window.CW?.ProviderMeta || {};
  const providerIcon = (value) => {
    const meta = providerMeta();
    return meta.logLogoPath?.(value) || meta.logoPath?.(value) || "";
  };
  const providerLabel = (value) => providerMeta().label?.(value) || String(value || "");
  const instanceLabel = (value) => {
    const raw = String(value || "").trim();
    return !raw || raw.toLowerCase() === "default" ? T("scheduler.default") : raw;
  };
  const iconMeta = (value) => {
    const key = String(value || "").trim();
    const src = providerIcon(key);
    return src ? { src, alt: providerLabel(key) } : null;
  };
  const routeOptionData = (value, fallbackLabel = "") => {
    const route = [...eventRoutesFor("watcher"), ...eventRoutesFor("webhook")]
      .find((item) => String(item?.id || "") === String(value || ""));
    if (!route) return null;
    return {
      html: window.CW?.syncProfileRouteHTML?.({
        source: route.provider,
        source_instance: route.provider_instance,
        target: route.sink,
        target_instance: route.sink_instance,
      }),
    };
  };
  const pairOptionData = (value, usedInSteps = []) => {
    const pair = _pairs.find((item) => String(item?.id || "") === String(value || ""));
    if (!pair) return null;
    const tags = [pair.enabled ? "" : T("scheduler.disabled"), window.CW?.syncFeatureDotsHTML?.(pair) ? "" : T("scheduler.noFeatures")].filter(Boolean);
    const menuTags = usedInSteps.length ? [T("scheduler.stepN", {n: usedInSteps.join(", ")})] : [];
    return window.CW?.syncPairOptionData?.(pair, { tags, menuTags }) || null;
  };
  const stepsUsingPair = (workflow, step, value) => workflow.steps.flatMap((item, index) => (
    value && item !== step && String(item.pair_id || "") === String(value) ? [index + 1] : []
  ));
  const enhanceIconSelect = (select, getOptionData) => {
    const helper = window.CW?.IconSelect?.enhance;
    if (typeof helper !== "function") return select;
    return helper(select, {
      getOptionData: (value, option, nativeSelect) =>
        getOptionData?.(value, option, nativeSelect) || {
          label: String(option?.textContent || "").trim() || "-",
          disabled: !!option?.disabled,
        },
    });
  };
  const pairOptions = (selected, includeNoneText = T("scheduler.selectPair")) => [
    ["", includeNoneText],
    ..._pairs.map(p => [p.id, p.label + (p.enabled ? "" : ` ${T("scheduler.disabledParen")}`), { disabled: !p.enabled }])
  ];
  const softenStatus = (value = "") => {
    const text = String(value || "").trim();
    if (!text) return "";
    return text
      .replace(/^Step (\d+): select a pair\.$/i, (_, g1) => T("scheduler.soften.m1", {a: g1}))
      .replace(/^Step (\d+): select a time\.$/i, (_, g1) => T("scheduler.soften.m2", {a: g1}))
      .replace(/^Capture schedule (\d+): select a provider\.$/i, (_, g1) => T("scheduler.soften.m3", {a: g1}))
      .replace(/^Capture schedule (\d+): choose a configured provider\.$/i, (_, g1) => T("scheduler.soften.m4", {a: g1}))
      .replace(/^Capture schedule (\d+): choose a configured provider profile\.$/i, (_, g1) => T("scheduler.soften.m5", {a: g1}))
      .replace(/^Capture schedule (\d+): select a feature\.$/i, (_, g1) => T("scheduler.soften.m6", {a: g1}))
      .replace(/^Capture schedule (\d+): feature (.+) is not supported for (.+)\.$/i, (_, g1, g2, g3) => T("scheduler.soften.m7", {a: g1, b: g2, c: g3}))
      .replace(/^Capture schedule (\d+): select a time\.$/i, (_, g1) => T("scheduler.soften.m8", {a: g1}))
      .replace(/^Select a sync pair for each event trigger\.$/i, () => T("scheduler.soften.m9"))
      .replace(/^Select a (.+) route for each event trigger\.$/i, (_, g1) => T("scheduler.soften.m10", {a: g1}))
      .replace(/^Select an enabled source for event trigger (.+)\.$/i, (_, g1) => T("scheduler.soften.m11", {a: g1}))
      .replace(/^Some timed steps reference disabled pairs\.$/i, () => T("scheduler.soften.m12"))
      .replace(/^Some event triggers reference disabled pairs\.$/i, () => T("scheduler.soften.m13"))
      .replace(/^Some event triggers need a valid configured watcher or webhook route\.$/i, () => T("scheduler.soften.m14"))
      .replace(/^No enabled watcher or webhook routes configured for event triggers\.$/i, () => T("scheduler.soften.m15"))
      .replace(/^Unable to load watcher or webhook routes for event triggers\.$/i, () => T("scheduler.soften.m16"));
  };
  const statusText = (node, value = "") => {
    if (!node) return;
    const text = softenStatus(value);
    node.textContent = text;
    node.classList.toggle("is-empty", !text);
  };
  const eventRuleHasContent = (rule) => {
    const pairId = String(rule?.action?.pair_id || "").trim();
    const routeId = String(rule?.filters?.route_id || "").trim();
    return !!pairId || !!routeId;
  };
  const issueLabel = (section, text) => {
    const body = softenStatus(text);
    return body ? `${section}: ${body}` : "";
  };
  const jobLabel = (job) => {
    const index = Math.max(0, _jobs.indexOf(job)) + 1;
    return T("scheduler.stepN", {n: String(index)});
  };
  const isBlankJob = (job) => {
    const pairId = String(job?.pair_id || "").trim();
    const time = String(job?.at || "").trim();
    const after = String(job?.after || "").trim();
    const days = Array.isArray(job?.days) ? job.days : [];
    return !pairId && !time && !after && days.length === 0;
  };
  const jobIssue = (job) => {
    if (isBlankJob(job)) return "";
    const pairId = String(job?.pair_id || "").trim();
    const time = String(job?.at || "").trim();
    const rowName = jobLabel(job);
    if (!pairId) return T("scheduler.v.choosePair", {name: rowName});
    if (!time) return T("scheduler.v.setTime", {name: rowName});
    return "";
  };
  const serializableJobs = () => {
    const jobs = [];
    const issues = [];
    _jobs.forEach((job) => {
      if (isBlankJob(job)) return;
      const issue = jobIssue(job);
      if (issue) {
        issues.push(issue);
        return;
      }
      jobs.push(job);
    });
    return { jobs, issues };
  };
  const workflowModeOptions = () => [
    ["hourly", T("scheduler.mode.hourly")],
    ["every_n_hours", T("scheduler.mode.everyN")],
    ["daily_time", T("scheduler.mode.daily")],
    ["custom_interval", T("scheduler.mode.custom")]
  ];
  const normalizeWorkflow = (workflow = {}) => ({
    id: workflow.id || genId(),
    mode: normalizeStandardMode(workflow.mode || "hourly"),
    every_n_hours: Math.max(1, parseInt(workflow.every_n_hours || 1, 10) || 1),
    daily_time: String(workflow.daily_time || "03:30").trim() || "03:30",
    custom_interval_minutes: Math.max(15, parseInt(workflow.custom_interval_minutes || 60, 10) || 60),
    steps: Array.isArray(workflow.steps) ? workflow.steps.map((step) => ({
      id: step.id || genId(),
      pair_id: step.pair_id || null,
      active: step.active !== false
    })) : [],
    active: workflow.active !== false
  });
  const isBlankWorkflow = (workflow) => {
    const steps = Array.isArray(workflow?.steps) ? workflow.steps : [];
    const hasPair = steps.some((step) => String(step?.pair_id || "").trim());
    return !hasPair;
  };
  const workflowSettings = (workflow) => {
    const n = normalizeWorkflow(workflow);
    return JSON.stringify([n.mode, n.every_n_hours, n.daily_time, n.custom_interval_minutes, n.active, n.steps.every((step) => step.active)]);
  };
  const isUntouchedWorkflow = (workflow) => isBlankWorkflow(workflow) && workflowSettings(workflow) === workflowSettings(defaultWorkflow());
  const workflowLabel = (workflow) => T("scheduler.workflowN", {n: String(Math.max(0, _workflows.indexOf(workflow)) + 1)});
  const workflowIssue = (workflow) => {
    if (isBlankWorkflow(workflow)) return "";
    const steps = (Array.isArray(workflow?.steps) ? workflow.steps : []).filter((step) => step.active !== false && String(step?.pair_id || "").trim());
    const rowName = workflowLabel(workflow);
    if (!steps.length) return T("scheduler.v.addStep", {name: rowName});
    if (steps.some((step) => step.pair_id && !isEnabled(step.pair_id))) return T("scheduler.v.disabledPair", {name: rowName});
    if (workflow.mode === "daily_time" && !String(workflow.daily_time || "").trim()) return T("scheduler.v.chooseTime", {name: rowName});
    return "";
  };
  const serializableWorkflows = () => {
    const workflows = [];
    const issues = [];
    _workflows.forEach((workflow) => {
      if (isUntouchedWorkflow(workflow)) return;
      const issue = workflowIssue(workflow);
      if (issue) {
        issues.push(issue);
        return;
      }
      const normalized = normalizeWorkflow(workflow);
      normalized.steps = normalized.steps.filter((step) => step.pair_id || !step.active);
      workflows.push(normalized);
    });
    return { workflows, issues };
  };
  const captureProviderById = (provider) => _captureProviders.find((row) => String(row?.id || "") === String(provider || "").trim().toUpperCase()) || null;
  const captureInstanceOptions = (provider, current = "") => {
    const meta = captureProviderById(provider);
    const rows = Array.isArray(meta?.instances) ? meta.instances : [];
    const seen = new Set();
    const out = [];
    rows.forEach((row) => {
      const id = String(row?.id || "default").trim() || "default";
      if (seen.has(id)) return;
      seen.add(id);
      out.push([id, row?.label || instanceLabel(id), row?.configured === false ? { disabled: true } : null]);
    });
    const want = String(current || "").trim() || "default";
    if (want && !seen.has(want)) out.unshift([want, instanceLabel(want), { selected: true }]);
    if (!out.length) out.push(["default", T("scheduler.default")]);
    return out.sort((a, b) => String(a[1]).localeCompare(String(b[1]), undefined, { sensitivity: "base", numeric: true }));
  };
  const captureFeatureOptions = (provider, current = "") => {
    const meta = captureProviderById(provider);
    const feats = Array.isArray(meta?.features) ? meta.features : [];
    const out = [["", T("scheduler.feature")]];
    if (feats.length) out.push(["all", T("scheduler.allFeatures")]);
    feats.forEach((feature) => out.push([feature, feature === "all" ? T("scheduler.allFeatures") : feature.charAt(0).toUpperCase() + feature.slice(1)]));
    const want = String(current || "").trim().toLowerCase();
    if (want && !out.some(([value]) => String(value) === want)) out.push([want, want === "all" ? T("scheduler.allFeatures") : want]);
    return out;
  };
  const captureProviderOptions = (current = "") => {
    const rows = [["", T("scheduler.selectProvider")]];
    [..._captureProviders].sort((a, b) => a.label.localeCompare(b.label, undefined, { sensitivity: "base", numeric: true })).forEach((provider) => {
      rows.push([
        provider.id,
        provider.label + (provider.configured ? "" : " (not configured)"),
        provider.configured ? null : { disabled: true, selected: String(current || "").trim().toUpperCase() === provider.id }
      ]);
    });
    return rows;
  };
  const normalizeCaptureJob = (job = {}) => {
    const days = Array.isArray(job.days) ? [...new Set(job.days.map((n) => parseInt(n, 10)).filter((n) => n >= 1 && n <= 7))].sort((a, b) => a - b) : [];
    return {
      id: job.id || genId(),
      provider: String(job.provider || "").trim().toUpperCase(),
      instance: String(job.instance || job.instance_id || job.profile || "default").trim() || "default",
      feature: String(job.feature || "").trim().toLowerCase(),
      at: String(job.at || "").trim() || null,
      days,
      label_template: String(job.label_template || job.labelTemplate || "").trim() || "auto-{provider}-{feature}-{date}",
      retention_days: Math.max(0, parseInt(job.retention_days ?? job.retentionDays ?? job.keep_days ?? 0, 10) || 0),
      max_captures: Math.max(0, parseInt(job.max_captures ?? job.maxCaptures ?? job.keep_count ?? 0, 10) || 0),
      auto_delete_old: job.auto_delete_old === true || job.autoDeleteOld === true,
      active: job.active !== false
    };
  };
  const isBlankCaptureJob = (job) => {
    const provider = String(job?.provider || "").trim().toUpperCase();
    const feature = String(job?.feature || "").trim().toLowerCase();
    const time = String(job?.at || "").trim();
    const instance = String(job?.instance || "default").trim() || "default";
    const label = String(job?.label_template || "").trim();
    const defaultLabel = "auto-{provider}-{feature}-{date}";
    const retentionDays = Math.max(0, parseInt(job?.retention_days ?? 0, 10) || 0);
    const maxCaptures = Math.max(0, parseInt(job?.max_captures ?? 0, 10) || 0);
    const autoDeleteOld = job?.auto_delete_old === true;
    return !provider
      && !feature
      && !time
      && instance === "default"
      && retentionDays === 0
      && maxCaptures === 0
      && !autoDeleteOld
      && (!label || label === defaultLabel);
  };
  const isUntouchedCaptureJob = (job) => isBlankCaptureJob(job)
    && job?.active !== false
    && !(Array.isArray(job?.days) && job.days.length);
  const captureJobLabel = (job) => {
    const index = Math.max(0, _captureJobs.indexOf(job)) + 1;
    return T("scheduler.captureN", {n: String(index)});
  };
  const captureLabelValue = (job) => {
    const label = String(job?.label_template || "").trim();
    return label === "auto-{provider}-{feature}-{date}" ? "" : label;
  };
  const captureJobIssue = (job) => {
    if (isBlankCaptureJob(job)) return "";
    const provider = String(job?.provider || "").trim().toUpperCase();
    const feature = String(job?.feature || "").trim().toLowerCase();
    const time = String(job?.at || "").trim();
    const instance = String(job?.instance || "default").trim() || "default";
    const label = String(job?.label_template || "").trim();
    const retentionDays = Math.max(0, parseInt(job?.retention_days ?? 0, 10) || 0);
    const maxCaptures = Math.max(0, parseInt(job?.max_captures ?? 0, 10) || 0);
    const autoDeleteOld = job?.auto_delete_old === true;
    const hasContent = !!provider || !!feature || !!time || !!label || retentionDays > 0 || maxCaptures > 0 || autoDeleteOld;
    const rowName = captureJobLabel(job);
    if (!hasContent) return "";
    const meta = captureProviderById(provider);
    if (!provider) return T("scheduler.v.chooseProvider", {name: rowName});
    if (!meta || !meta.configured) return T("scheduler.v.configuredProvider", {name: rowName});
    const instances = Array.isArray(meta.instances) ? meta.instances : [];
    const instMeta = instances.find((row) => String(row?.id || "") === instance) || null;
    if (!instMeta && instances.length) return T("scheduler.v.missingInstance", {name: rowName});
    if (instMeta && instMeta.configured === false) return T("scheduler.v.configuredInstance", {name: rowName});
    if (!feature) return T("scheduler.v.chooseFeature", {name: rowName});
    if (feature !== "all" && !(meta.features || []).includes(feature)) return T("scheduler.v.featureUnsupported", {name: rowName, feature, provider});
    if (!time) return T("scheduler.v.setTime", {name: rowName});
    return "";
  };
  const serializableCaptureJobs = () => {
    const jobs = [];
    const issues = [];
    _captureJobs.forEach((job) => {
      if (isUntouchedCaptureJob(job)) return;
      const issue = captureJobIssue(job);
      if (issue) {
        issues.push(issue);
        return;
      }
      jobs.push(normalizeCaptureJob(job));
    });
    return { jobs, issues };
  };
  const sameCaptureJob = (a, b) => {
    const daysA = Array.isArray(a?.days) ? a.days.join(",") : "";
    const daysB = Array.isArray(b?.days) ? b.days.join(",") : "";
    return String(a?.provider || "") === String(b?.provider || "")
      && String(a?.instance || "default") === String(b?.instance || "default")
      && String(a?.feature || "") === String(b?.feature || "")
      && String(a?.label_template || "") === String(b?.label_template || "")
      && Math.max(0, parseInt(a?.retention_days ?? 0, 10) || 0) === Math.max(0, parseInt(b?.retention_days ?? 0, 10) || 0)
      && Math.max(0, parseInt(a?.max_captures ?? 0, 10) || 0) === Math.max(0, parseInt(b?.max_captures ?? 0, 10) || 0)
      && (a?.auto_delete_old === true) === (b?.auto_delete_old === true)
      && String(a?.at || "") === String(b?.at || "")
      && daysA === daysB;
  };

  const runWhen = (ts) => {
    const i18n = window.CW?.I18n || window.__cwI18n;
    const when = new Date(Number(ts) * 1000);
    const fmt = (options) => i18n?.date?.(when, options) || when.toLocaleString(undefined, options);
    const zoned = window.CW?.ProfileDateTime?.dayKey;
    const dayKey = (sec) => zoned ? zoned(sec) : new Date(sec * 1000).toDateString();
    const now = Date.now() / 1000;
    const day = dayKey(Number(ts));
    const time = fmt({ timeStyle: "short" });
    if (day === dayKey(now)) return T("connections.pairs.lastRunToday", { time });
    if (day === dayKey(now - 86400)) return T("connections.pairs.lastRunYesterday", { time });
    return fmt({ day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" });
  };
  const runDuration = (value) => {
    const sec = Number(value);
    if (!Number.isFinite(sec) || sec < 0) return "";
    if (sec < 60) return `${sec < 10 ? sec.toFixed(1) : Math.round(sec)}s`;
    if (sec < 3600) return `${Math.floor(sec / 60)}m ${Math.round(sec % 60)}s`;
    return `${Math.floor(sec / 3600)}h ${Math.round((sec % 3600) / 60)}m`;
  };
  const lastRunInfo = (key, sync = true) => {
    const run = _itemRuns[key];
    if (!run || !Number(run.at)) return null;
    const i18n = window.CW?.I18n || window.__cwI18n;
    const n = (value) => new Intl.NumberFormat(i18n?.locale || undefined, { notation: "compact", maximumFractionDigits: 1 }).format(Number(value) || 0);
    const status = ["failed", "cancelled", "skipped"].includes(run.status) ? run.status : "ok";
    const counts = [
      run.added ? T("connections.pairs.runAdded", { n: n(run.added) }) : "",
      run.removed ? T("connections.pairs.runRemoved", { n: n(run.removed) }) : "",
      run.updated ? T("connections.pairs.runUpdated", { n: n(run.updated) }) : "",
    ].filter(Boolean);
    const detail = status === "failed" ? T("connections.pairs.runFailed") : status === "cancelled" ? T("connections.pairs.runCancelled") : status === "skipped" ? T("scheduler.lastRunSkipped") : !sync ? T("scheduler.lastRunDone") : counts.length ? counts.join(" · ") : T("connections.pairs.runNoChanges");
    const text = [runWhen(run.at), detail, runDuration(run.duration_sec)].filter(Boolean).join(" · ");
    return { status, text, full: `${T("connections.pairs.lastRun")} · ${text}` };
  };
  const lastRunNode = (key, sync = true) => {
    const info = lastRunInfo(key, sync);
    if (!info) return null;
    const node = el("div", `sch-last-run is-${info.status}`);
    const dot = el("i");
    dot.setAttribute("aria-hidden", "true");
    node.append(Object.assign(el("span", "sch-last-run-k"), { textContent: T("connections.pairs.lastRun") }), dot, Object.assign(el("span", "sch-last-run-v"), { textContent: info.text }));
    return node;
  };
  const withLastRun = (key, sync, ...nodes) => [...nodes, lastRunNode(key, sync)].filter(Boolean);

  const workflowStepRow = (workflow, step) => {
    const row = el("div", "sch-workflow-step");
    if (step.active !== false && step.pair_id && !isEnabled(step.pair_id)) row.classList.add("row-disabled");
    const rowKey = fieldKey(step?.id, `workflow_step_${_workflows.indexOf(workflow) + 1}_${workflow.steps.indexOf(step) + 1}`);
    row.draggable = true;
    row.dataset.stepId = step.id || "";
    row.ondragstart = (event) => {
      row.classList.add("dragging");
      event.dataTransfer.effectAllowed = "move";
      event.dataTransfer.setData("text/plain", step.id || "");
    };
    row.ondragend = () => row.classList.remove("dragging");
    row.ondragover = (event) => {
      event.preventDefault();
      event.dataTransfer.dropEffect = "move";
    };
    row.ondrop = (event) => {
      event.preventDefault();
      const fromId = event.dataTransfer.getData("text/plain");
      const toId = step.id || "";
      if (!fromId || !toId || fromId === toId) return;
      const from = workflow.steps.findIndex((item) => String(item.id || "") === String(fromId));
      const to = workflow.steps.findIndex((item) => String(item.id || "") === String(toId));
      if (from < 0 || to < 0) return;
      const [moved] = workflow.steps.splice(from, 1);
      workflow.steps.splice(to, 0, moved);
      renderWorkflows();
    };
    const grip = Object.assign(el("button", "sch-workflow-grip"), { type: "button", ariaLabel: T("scheduler.dragStep"), title: T("scheduler.drag") });
    grip.innerHTML = `<span class="material-symbols-rounded" aria-hidden="true">drag_indicator</span>`;
    const index = Object.assign(el("span", "sch-workflow-step-index"), { textContent: String(workflow.steps.indexOf(step) + 1) });
    const sel = buildSelect({
      id: `sched_workflow_pair_${rowKey}`,
      value: step.pair_id || "",
      options: pairOptions(step.pair_id || null),
      onChange: value => { step.pair_id = value || null; renderWorkflows(); }
    });
    const active = Object.assign(el("input"), { type: "checkbox", checked: step.active !== false });
    active.id = `sched_workflow_active_${rowKey}`;
    active.name = active.id;
    active.onchange = () => { step.active = !!active.checked; renderWorkflows(); };
    const del = Object.assign(el("button"), { className: "btn ghost sch-remove-btn", type: "button", ariaLabel: T("scheduler.removeWorkflowStep") });
    del.innerHTML = `<span class="material-symbols-rounded" aria-hidden="true">close</span>`;
    del.onclick = () => { workflow.steps = workflow.steps.filter((item) => item !== step); renderWorkflows(); };
    const position = workflow.steps.indexOf(step);
    const moveButton = (delta, icon, label) => {
      const button = Object.assign(el("button", `btn ghost sch-workflow-move ${delta < 0 ? "is-up" : "is-down"}`), { type: "button", title: label });
      button.setAttribute("aria-label", label);
      button.disabled = position + delta < 0 || position + delta >= workflow.steps.length;
      button.append(Object.assign(el("span", "material-symbols-rounded"), { textContent: icon }));
      button.querySelector("span").setAttribute("aria-hidden", "true");
      button.onclick = () => {
        const from = workflow.steps.indexOf(step);
        const to = from + delta;
        if (from < 0 || to < 0 || to >= workflow.steps.length) return;
        workflow.steps.splice(from, 1);
        workflow.steps.splice(to, 0, step);
        renderWorkflows();
      };
      return button;
    };
    row.append(
      grip,
      index,
      enhanceIconSelect(sel, (value, option) => {
        const data = pairOptionData(value, stepsUsingPair(workflow, step, value));
        return data ? { ...data, disabled: !!option?.disabled } : null;
      }),
      moveButton(-1, "arrow_upward", T("scheduler.mobile.moveUp")),
      moveButton(1, "arrow_downward", T("scheduler.mobile.moveDown")),
      active,
      del,
      ...withLastRun(`step:${workflow.id}:${step.id}`, true)
    );
    return row;
  };

  const workflowBlock = (workflow) => {
    const block = el("div", "sch-workflow-card");
    const rowKey = fieldKey(workflow?.id, `workflow_${_workflows.indexOf(workflow) + 1}`);
    const mode = buildSelect({
      id: `sched_workflow_mode_${rowKey}`,
      value: workflow.mode || "hourly",
      options: workflowModeOptions(),
      onChange: value => { workflow.mode = normalizeStandardMode(value); renderWorkflows(); }
    });
    const every = buildInput({
      id: `sched_workflow_hours_${rowKey}`,
      type: "number",
      value: String(Math.max(1, parseInt(workflow.every_n_hours || 1, 10) || 1)),
      min: 1,
      onChange: value => { workflow.every_n_hours = Math.max(1, parseInt(value || "1", 10) || 1); }
    });
    every.classList.add("sch-workflow-number");
    const daily = buildInput({
      id: `sched_workflow_time_${rowKey}`,
      type: "time",
      value: workflow.daily_time || "03:30",
      onChange: value => { workflow.daily_time = value || "03:30"; }
    });
    const custom = buildInput({
      id: `sched_workflow_minutes_${rowKey}`,
      type: "number",
      value: String(Math.max(15, parseInt(workflow.custom_interval_minutes || 60, 10) || 60)),
      min: 15,
      onChange: value => { workflow.custom_interval_minutes = Math.max(15, parseInt(value || "60", 10) || 60); }
    });
    custom.classList.add("sch-workflow-number");
    const active = Object.assign(el("input"), { type: "checkbox", checked: workflow.active !== false });
    active.id = `sched_workflow_active_${rowKey}`;
    active.name = active.id;
    active.setAttribute("aria-label", workflow.active === false ? T("scheduler.enableWorkflow") : T("scheduler.disableWorkflow"));
    active.onchange = () => { workflow.active = !!active.checked; renderWorkflows(); updateAdvancedStatus(); };
    const activeWrap = Object.assign(el("label", "cx-toggle sch-workflow-toggle"), { title: workflow.active === false ? T("scheduler.enableWorkflow") : T("scheduler.disableWorkflow") });
    const activeUi = el("span", "cx-toggle-ui");
    activeUi.setAttribute("aria-hidden", "true");
    activeWrap.append(active, activeUi);
    const del = Object.assign(el("button"), { className: "btn ghost sch-remove-btn", type: "button", ariaLabel: T("scheduler.removeWorkflow") });
    del.innerHTML = `<span class="material-symbols-rounded" aria-hidden="true">close</span>`;
    del.onclick = () => { _workflows = _workflows.filter((item) => item !== workflow); renderWorkflows(); };
    const controls = stackWrap("sch-workflow-controls", mode);
    if (workflow.mode === "every_n_hours") controls.append(every, Object.assign(el("span", "sch-workflow-unit"), { textContent: "hours" }));
    if (workflow.mode === "daily_time") controls.append(daily);
    if (workflow.mode === "custom_interval") controls.append(custom, Object.assign(el("span", "sch-workflow-unit"), { textContent: "min" }));
    const head = el("div", "sch-workflow-top");
    const title = el("div");
    title.append(
      stackWrap(
        "sch-workflow-titleline",
        Object.assign(el("div", "sch-adv-section-title"), { textContent: workflowLabel(workflow) }),
        Object.assign(el("span", workflow.active === false ? "sch-workflow-state-pill is-paused" : "sch-workflow-state-pill"), { textContent: workflow.active === false ? T("scheduler.paused") : T("scheduler.active") })
      ),
      Object.assign(el("div", "sch-adv-section-copy"), { textContent: T("scheduler.workflowHint") }),
      ...withLastRun(`workflow:${workflow.id}`, true)
    );
    head.append(title, stackWrap("sch-workflow-actions", controls, activeWrap, del));
    const body = el("div", "sch-workflow-steps");
    workflow.steps = Array.isArray(workflow.steps) ? workflow.steps : [];
    if (!workflow.steps.length) workflow.steps.push(defaultWorkflowStep());
    workflow.steps.forEach((step) => body.appendChild(workflowStepRow(workflow, step)));
    const actions = el("div", "sch-adv-actions");
    const add = Object.assign(el("button"), { className: "btn", type: "button", textContent: T("scheduler.addSyncStep") });
    add.onclick = () => { workflow.steps.push(defaultWorkflowStep()); renderWorkflows(); };
    actions.append(add);
    block.append(head, body, actions);
    block.querySelectorAll(".sch-help").forEach((btn) => {
      const tip = HELP_TIPS[btn.dataset.helpKey] || "";
      if (tip) btn.title = tip;
    });
    return block;
  };

  // row builder
  const jobRow = j => {
    const tr = el("tr"); if (j.active !== false && j.pair_id && !isEnabled(j.pair_id)) tr.classList.add("row-disabled");
    const rowKey = fieldKey(j?.id, `job_${_jobs.indexOf(j) + 1}`);

    const sel = buildSelect({
      id: `sched_pair_${rowKey}`,
      value: j.pair_id || "",
      options: pairOptions(j.pair_id || null),
      onChange: value => { j.pair_id = value || null; }
    });

    const t = buildInput({
      id: `sched_time_${rowKey}`,
      type: "time",
      value: j.at || "",
      onChange: value => { j.at = (value || "").trim() || null; }
    });

    const wrap = el("div","chipdays"), cur = new Set(Array.isArray(j.days) ? j.days : []);
    DAY.forEach((d,i) => {
      const lab = el("label"), chk = Object.assign(el("input"), { type: "checkbox", checked: cur.has(i+1) }), txt = el("span");
      chk.id = `sched_days_${rowKey}_${i+1}`;
      chk.name = `sched_days_${rowKey}[]`;
      chk.onchange = () => {
        const S = new Set(Array.isArray(j.days) ? j.days : []);
        chk.checked ? S.add(i+1) : S.delete(i+1);
        j.days = [...S].sort((a,b)=>a-b);
        try { updateAdvancedStatus(); } catch {}
      };
      txt.textContent = d;
      lab.append(chk, txt); wrap.appendChild(lab);
    if(i===2){ wrap.appendChild(el("span","chipspacer")); }
    });

    const sa = buildSelect({
      id: `sched_after_${rowKey}`,
      value: j.after || "",
      options: [["", T("scheduler.none")], ..._jobs.filter(x => x !== j).map((x, i) => [String(x.id), T("scheduler.stepN", {n: String(i + 1)})])],
      onChange: value => { j.after = value || null; renderJobs(); }
    });

    const c = Object.assign(el("input"), { type: "checkbox", checked: j.active !== false });
    c.id = `sched_active_${rowKey}`;
    c.name = c.id;
    c.onchange = () => { j.active = !!c.checked; renderJobs(); };

    const del = Object.assign(el("button"), { className: "btn ghost sch-remove-btn", type: "button", ariaLabel: T("scheduler.removeStep") });
    del.innerHTML = `<span class="material-symbols-rounded" aria-hidden="true">close</span>`;
    del.onclick = () => { _jobs = _jobs.filter(x => x !== j); renderJobs(); };

    const tdDays = planCell("Days", "time_days", wrap);
    tr.append(
      planCell("Sync pair", "time_pair", ...withLastRun(`job:${j.id}`, true, enhanceIconSelect(sel, (value, option) => {
        const data = pairOptionData(value);
        return data ? { ...data, disabled: !!option?.disabled } : null;
      }))),
      planCell("Time", "time_time", t),
      tdDays,
      planCell("After", "time_after", sa),
      planCell("Active", "", c),
      tdCell("Remove", del)
    );
    return tr;
  };

  const captureJobRow = (job) => {
    const frag = document.createDocumentFragment();
    const tr = el("tr");
    const rowKey = fieldKey(job?.id, `capture_${_captureJobs.indexOf(job) + 1}`);
    const providerSel = buildSelect({
      id: `sched_cap_provider_${rowKey}`,
      value: job.provider || "",
      options: captureProviderOptions(job.provider || ""),
      onChange: (value) => {
        job.provider = String(value || "").trim().toUpperCase();
        const providerMeta = captureProviderById(job.provider);
        const instances = Array.isArray(providerMeta?.instances) ? providerMeta.instances : [];
        if (!instances.some((row) => String(row?.id || "") === String(job.instance || "default"))) {
          const next = instances.find((row) => row?.configured !== false)?.id || instances[0]?.id || "default";
          job.instance = String(next || "default");
        }
        const features = Array.isArray(providerMeta?.features) ? providerMeta.features : [];
        if (job.feature && job.feature !== "all" && !features.includes(job.feature)) job.feature = "";
        syncCaptureDraftJobs();
        renderCaptureJobs();
      }
    });
    const instanceSel = buildSelect({
      id: `sched_cap_instance_${rowKey}`,
      value: job.instance || "default",
      options: captureInstanceOptions(job.provider || "", job.instance || "default"),
      onChange: (value) => { job.instance = String(value || "default").trim() || "default"; syncCaptureDraftJobs(); }
    });
    const featureSel = buildSelect({
      id: `sched_cap_feature_${rowKey}`,
      value: job.feature || "",
      options: captureFeatureOptions(job.provider || "", job.feature || ""),
      onChange: (value) => { job.feature = String(value || "").trim().toLowerCase(); syncCaptureDraftJobs(); }
    });
    const timeInput = buildInput({
      id: `sched_cap_time_${rowKey}`,
      type: "time",
      value: job.at || "",
      onChange: (value) => { job.at = String(value || "").trim() || null; syncCaptureDraftJobs(); }
    });
    const daysWrap = el("div", "chipdays");
    const curDays = new Set(Array.isArray(job.days) ? job.days : []);
    DAY.forEach((d, i) => {
      const lab = el("label");
      const chk = Object.assign(el("input"), { type: "checkbox", checked: curDays.has(i + 1) });
      const txt = el("span");
      chk.id = `sched_cap_days_${rowKey}_${i + 1}`;
      chk.name = `sched_cap_days_${rowKey}[]`;
      chk.onchange = () => {
        const next = new Set(Array.isArray(job.days) ? job.days : []);
        chk.checked ? next.add(i + 1) : next.delete(i + 1);
        job.days = [...next].sort((a, b) => a - b);
        syncCaptureDraftJobs();
        try { updateAdvancedStatus(); } catch {}
      };
      txt.textContent = d;
      lab.append(chk, txt);
      daysWrap.appendChild(lab);
      if (i === 2) daysWrap.appendChild(el("span", "chipspacer"));
    });
    const labelInput = buildInput({
      id: `sched_cap_label_${rowKey}`,
      type: "text",
      value: captureLabelValue(job),
      placeholder: "",
      onChange: (value, input) => {
        job.label_template = String(value || "").trim();
        input.value = job.label_template;
        syncCaptureDraftJobs();
      }
    });
    labelInput.title = HELP_TIPS.capture_label;
    const retentionDaysInput = buildInput({
      id: `sched_cap_retention_days_${rowKey}`,
      type: "number",
      min: 0,
      value: job.retention_days || "",
      placeholder: T("scheduler.forever"),
      onChange: (value, input) => {
        job.retention_days = Math.max(0, parseInt(value || "0", 10) || 0);
        input.value = job.retention_days ? String(job.retention_days) : "";
        syncCaptureDraftJobs();
      }
    });
    const maxCapturesInput = buildInput({
      id: `sched_cap_max_captures_${rowKey}`,
      type: "number",
      min: 0,
      value: job.max_captures || "",
      placeholder: T("scheduler.unlimited"),
      onChange: (value, input) => {
        job.max_captures = Math.max(0, parseInt(value || "0", 10) || 0);
        input.value = job.max_captures ? String(job.max_captures) : "";
        syncCaptureDraftJobs();
      }
    });
    const autoDeleteCheck = buildCheck({
      id: `sched_cap_auto_delete_${rowKey}`,
      checked: job.auto_delete_old === true,
      label: T("scheduler.autoDelete"),
      onChange: (checked) => {
        job.auto_delete_old = !!checked;
        syncCaptureDraftJobs();
      }
    });
    const activeChk = Object.assign(el("input"), { id: `sched_cap_active_${rowKey}`, name: `sched_cap_active_${rowKey}`, type: "checkbox", checked: job.active !== false });
    activeChk.onchange = () => {
      job.active = !!activeChk.checked;
      syncCaptureDraftJobs();
      try { updateAdvancedStatus(); } catch {}
    };
    const toggleAdv = Object.assign(el("button"), { className: "btn ghost capture-adv-toggle", type: "button", ariaLabel: T("scheduler.toggleAdvanced"), title: T("scheduler.showAdvanced") });
    toggleAdv.innerHTML = `<span class="material-symbols-rounded" aria-hidden="true">keyboard_arrow_down</span>`;
    const del = Object.assign(el("button"), { className: "btn ghost sch-remove-btn", type: "button", ariaLabel: T("scheduler.removeCapture") });
    del.innerHTML = `<span class="material-symbols-rounded" aria-hidden="true">close</span>`;
    del.onclick = () => { _captureJobs = _captureJobs.filter((row) => row !== job); syncCaptureDraftJobs(); renderCaptureJobs(); };
    const detailRow = el("tr");
    detailRow.className = "capture-detail-row";
    const detailCell = Object.assign(el("td"), { colSpan: 6 });
    const detailCard = el("div", "capture-detail-card");
    const detailGrid = el("div", "capture-detail-grid");
    detailGrid.append(
      fieldMiniHelp(T("scheduler.labelTemplate"), labelInput, "capture_label"),
      fieldMiniHelp(T("scheduler.keepDays"), retentionDaysInput, "capture_retention_days"),
      fieldMiniHelp(T("scheduler.maxCaptures"), maxCapturesInput, "capture_max_captures"),
      fieldMiniHelp(T("scheduler.cleanup"), autoDeleteCheck, "capture_cleanup")
    );
    detailCard.appendChild(detailGrid);
    detailCell.appendChild(detailCard);
    detailRow.appendChild(detailCell);
    const syncAdvancedState = () => {
      const open = job._advanced_open === true;
      detailRow.style.display = open ? "" : "none";
      toggleAdv.title = open ? T("scheduler.hideAdvanced") : T("scheduler.showAdvanced");
      toggleAdv.setAttribute("aria-expanded", open ? "true" : "false");
      const icon = toggleAdv.querySelector(".material-symbols-rounded");
      if (icon) icon.textContent = open ? "keyboard_arrow_up" : "keyboard_arrow_down";
    };
    toggleAdv.onclick = () => {
      job._advanced_open = !(job._advanced_open === true);
      syncAdvancedState();
    };

    tr.append(
      planCell("Provider", "capture_target", ...withLastRun(`capture:${job.id}`, false, stackWrap("stack two capture-provider-stack",
        fieldMini(T("scheduler.provider"), enhanceIconSelect(providerSel, (value) => {
          const meta = captureProviderById(value);
          return meta ? { label: meta.label || meta.id, icons: [iconMeta(String(meta.id || "").toLowerCase())].filter(Boolean) } : null;
        })),
        fieldMini(T("scheduler.profile"), instanceSel)
      ))),
      planCell("Feature", "capture_feature", alignedField(featureSel)),
      planCell("Time", "time_time", alignedField(timeInput)),
      planCell("Days", "time_days", daysWrap),
      planCell("Active", "", activeChk),
      tdCell("Actions", stackWrap("capture-row-actions", toggleAdv, del))
    );
    syncAdvancedState();
    frag.append(tr, detailRow);
    return frag;
  };

  const eventRuleRow = r => {
    const tr = el("tr");
    const pairId = r?.action?.pair_id || null;
    if (r.active !== false && pairId && !isEnabled(pairId)) tr.classList.add("row-disabled");
    const rowKey = fieldKey(r?.id, `event_${_eventRules.indexOf(r) + 1}`);
    const sourceSel = buildSelect({
      id: `sched_evt_source_${rowKey}`,
      value: r.source || "watcher",
      options: sourceOptions(r.source || "watcher"),
      onChange: value => {
        r.source = value || (_eventRoutes.watcher?.length ? "watcher" : _eventRoutes.webhook?.length ? "webhook" : "watcher");
        r.filters.route_id = "";
        renderEventRules();
      }
    });
    sourceSel.style.width = "100%";
    sourceSel.style.minWidth = "0";
    const eventSel = buildSelect({ id: `sched_evt_name_${rowKey}`, value: r.event || "stop", options: EVENT_NAME_OPTIONS, onChange: value => { r.event = value || "stop"; } });
    eventSel.style.width = "15ch";
    eventSel.style.minWidth = "15ch";
    const routeSel = buildSelect({
      id: `sched_evt_route_${rowKey}`,
      value: r.filters?.route_id || "",
      options: routeOptions(r.source || "watcher", r.filters?.route_id || ""),
      onChange: value => {
        r.filters.route_id = value || "";
        renderEventRules();
      }
    });
    routeSel.disabled = !eventRoutesFor(r.source || "watcher").length;
    routeSel.style.width = "100%";
    routeSel.style.minWidth = "0";
    const mediaSel = buildSelect({ id: `sched_evt_media_${rowKey}`, value: r.filters?.media_type || "", options: EVENT_MEDIA_OPTIONS, onChange: value => { r.filters.media_type = value || ""; } });
    mediaSel.style.width = "15ch";
    mediaSel.style.minWidth = "15ch";
    const minProgressInput = buildInput({
      id: `sched_evt_progress_${rowKey}`,
      type: "number",
      min: 0,
      max: 100,
      value: r.filters?.min_progress ?? "",
      placeholder: T("scheduler.minPercent"),
      onChange: (value, input) => {
        const next = (value || "").trim();
        r.filters.min_progress = next === "" ? null : Math.max(0, Math.min(100, parseInt(next, 10) || 0));
        input.value = r.filters.min_progress == null ? "" : String(r.filters.min_progress);
      }
    });
    minProgressInput.style.width = "9ch";
    minProgressInput.style.minWidth = "9ch";
    const pairSel = buildSelect({
      id: `sched_evt_pair_${rowKey}`,
      value: r.action?.pair_id || "",
      options: pairOptions(r.action?.pair_id || null),
      onChange: value => {
        r.action.kind = "sync_pair";
        r.action.pair_id = value || null;
        renderEventRules();
      }
    });
    pairSel.style.width = "100%";
    pairSel.style.minWidth = "0";
    const numGuard = (suffix, key, placeholder, title) => guardInput({
      id: `sched_evt_${suffix}_${rowKey}`,
      value: r.guardrails?.[key] ?? 0,
      placeholder,
      title,
      onChange: (value, input) => {
        r.guardrails[key] = Math.max(0, parseInt(value || "0", 10) || 0);
        input.value = String(r.guardrails[key]);
      }
    });
    const cooldownInput = numGuard("cooldown", "cooldown_minutes", "15", T("scheduler.muteHint"));
    cooldownInput.style.width = "8ch";
    cooldownInput.style.minWidth = "8ch";
    const dedupeInput = numGuard("dedupe", "dedupe_window_seconds", "30", T("scheduler.dedupeHint"));
    dedupeInput.style.width = "8ch";
    dedupeInput.style.minWidth = "8ch";
    const rateInput = numGuard("rate", "max_runs_per_hour", "4", T("scheduler.maxHint"));
    rateInput.style.width = "8ch";
    rateInput.style.minWidth = "8ch";
    const activeChk = Object.assign(el("input"), { id: `sched_evt_active_${rowKey}`, name: `sched_evt_active_${rowKey}`, type: "checkbox", checked: r.active !== false });
    activeChk.onchange = () => { r.active = !!activeChk.checked; renderEventRules(); };
    const del = Object.assign(el("button"), { className: "btn ghost sch-remove-btn", type: "button", ariaLabel: T("scheduler.removeTrigger") });
    del.innerHTML = `<span class="material-symbols-rounded" aria-hidden="true">close</span>`;
    del.onclick = () => { _eventRules = _eventRules.filter(x => x !== r); renderEventRules(); };

    tr.append(
      eventCell("Source", "source", stackWrap("stack", sourceSel, enhanceIconSelect(routeSel, (value, option) => {
        const data = routeOptionData(value, String(option?.textContent || "").trim());
        return data ? { ...data, disabled: !!option?.disabled } : null;
      }))),
      eventCell("Event", "event", eventSel),
      eventCell("Filters", "filters", stackWrap("stack event-filter-stack", mediaSel, minProgressInput)),
      eventCell("Action", "action", stackWrap(
        "stack",
        Object.assign(el("div", "subnote"), { textContent: T("scheduler.syncPair") }),
        enhanceIconSelect(pairSel, (value, option) => {
          const data = pairOptionData(value);
          return data ? { ...data, disabled: !!option?.disabled } : null;
        }),
        ...withLastRun(`rule:${r.id}`, true)
      )),
      eventCell("Guardrails", "guardrails", stackWrap(
        "stack",
        stackWrap(
          "stack three",
          fieldMini(T("scheduler.mute"), cooldownInput),
          fieldMini(T("scheduler.dedupe"), dedupeInput),
          fieldMini(T("scheduler.maxHour"), rateInput)
        )
      )),
      eventCell("Active", "", activeChk),
      tdCell("Remove", del)
    );
    return tr;
  };

  const MOBILE_QUERY = matchMedia("(max-width:760px)");
  const mobileView = () => MOBILE_QUERY.matches && typeof window.CW?.MobileUI?.sheet === "function";
  let _mobileSheet = null;
  const mobileItems = (kind) => kind === "job" ? _jobs : kind === "workflow" ? _workflows : kind === "capture" ? _captureJobs : _eventRules;
  const setMobileItems = (kind, items) => {
    if (kind === "job") _jobs = items;
    else if (kind === "workflow") _workflows = items;
    else if (kind === "capture") { _captureJobs = items; syncCaptureDraftJobs(); }
    else _eventRules = items;
  };
  const renderKind = (kind) => kind === "job" ? renderJobs() : kind === "workflow" ? renderWorkflows() : kind === "capture" ? renderCaptureJobs() : renderEventRules();
  const isUntouchedItem = (kind, item) => kind === "job" ? isBlankJob(item) : kind === "workflow" ? isUntouchedWorkflow(item) : kind === "capture" ? isUntouchedCaptureJob(item) : isUntouchedEventRule(item);
  const mobileDays = (days) => {
    const list = (Array.isArray(days) ? days : []).filter((day) => day >= 1 && day <= 7);
    return !list.length || list.length === 7 ? T("scheduler.mobile.everyDay") : list.map((day) => DAY[day - 1]).join(", ");
  };
  const mobileSide = (provider, instance, name = providerLabel(provider)) => {
    const inst = String(instance || "default").trim() || "default";
    return inst.toLowerCase() === "default" ? name : `${name} · ${providerMeta().instanceLabel?.(provider, inst) || inst}`;
  };
  const mobilePair = (pairId) => _pairs.find((pair) => String(pair.id) === String(pairId || "")) || null;
  const mobilePairTitle = (pairId) => {
    const pair = mobilePair(pairId);
    if (!pair) return T("scheduler.selectPair");
    const arrow = pair.mode.toLowerCase() === "two-way" ? "↔" : "→";
    return `${mobileSide(pair.source, pair.source_instance)} ${arrow} ${mobileSide(pair.target, pair.target_instance)}`;
  };
  const mobilePairIcons = (pairId) => {
    const pair = mobilePair(pairId);
    return pair ? [iconMeta(pair.source), iconMeta(pair.target)] : [];
  };
  const workflowScheduleText = (workflow) => {
    if (workflow.mode === "every_n_hours") return T("scheduler.mobile.every", {interval: T("scheduler.count.hours", {count: Math.max(1, parseInt(workflow.every_n_hours || 1, 10) || 1)})});
    if (workflow.mode === "daily_time") return T("scheduler.mobile.dailyAt", {time: workflow.daily_time || "03:30"});
    if (workflow.mode === "custom_interval") return T("scheduler.mobile.every", {interval: describeMinutes(workflow.custom_interval_minutes || 60)});
    return T("scheduler.mode.hourly");
  };
  const eventRuleLabel = (rule) => T("scheduler.mobile.triggerN", {n: String(Math.max(0, _eventRules.indexOf(rule)) + 1)});
  const mobileSummary = (kind, item) => {
    if (kind === "job") {
      const after = item.after ? _jobs.find((job) => String(job.id) === String(item.after)) : null;
      return {
        title: mobilePairTitle(item.pair_id),
        icons: mobilePairIcons(item.pair_id),
        meta: [item.at || T("scheduler.mobile.noTime"), mobileDays(item.days), after ? T("scheduler.mobile.afterStep", {step: jobLabel(after)}) : ""].filter(Boolean).join(" · "),
        label: jobLabel(item),
        remove: T("scheduler.removeStep")
      };
    }
    if (kind === "workflow") {
      const steps = (Array.isArray(item.steps) ? item.steps : []).filter((step) => String(step?.pair_id || "").trim());
      return {
        title: workflowLabel(item),
        icons: [],
        meta: [workflowScheduleText(item), T("scheduler.mobile.steps", {count: steps.length})].join(" · "),
        label: workflowLabel(item),
        remove: T("scheduler.removeWorkflow")
      };
    }
    if (kind === "capture") {
      const provider = captureProviderById(item.provider);
      const feature = captureFeatureOptions(item.provider || "", item.feature || "").find(([value]) => value && value === item.feature);
      const name = provider ? mobileSide(provider.id, item.instance, provider.label || provider.id) : T("scheduler.selectProvider");
      return {
        title: feature ? `${name} · ${feature[1]}` : name,
        icons: provider ? [iconMeta(String(provider.id || "").toLowerCase())] : [],
        meta: [item.at || T("scheduler.mobile.noTime"), mobileDays(item.days)].join(" · "),
        label: captureJobLabel(item),
        remove: T("scheduler.removeCapture")
      };
    }
    const route = findEventRoute(item.source, item.filters?.route_id || "");
    const eventName = EVENT_NAME_OPTIONS.find(([value]) => value === item.event)?.[1] || "";
    return {
      title: mobilePairTitle(item.action?.pair_id),
      icons: mobilePairIcons(item.action?.pair_id),
      meta: [eventSourceLabel(item.source), eventName, route ? String(route.label || route.id) : ""].filter(Boolean).join(" · "),
      label: eventRuleLabel(item),
      remove: T("scheduler.removeTrigger")
    };
  };
  const mobileRunKey = (kind, item) => `${kind === "event" ? "rule" : kind}:${item.id}`;
  const mobileItemRow = (kind, item) => {
    const info = mobileSummary(kind, item);
    const run = lastRunInfo(mobileRunKey(kind, item), kind !== "capture");
    const row = el("div", "sch-m-row");
    row.classList.toggle("is-off", item.active === false);
    const open = Object.assign(el("button", "sch-m-open"), { type: "button" });
    const icons = info.icons.filter(Boolean);
    if (icons.length) {
      const logos = el("span", "sch-m-logos");
      icons.forEach((icon) => {
        const img = Object.assign(el("img"), { src: icon.src, alt: "", loading: "lazy" });
        logos.appendChild(img);
      });
      open.appendChild(logos);
    }
    const copy = el("span", "sch-m-copy");
    copy.append(Object.assign(el("span", "sch-m-title"), { textContent: info.title }));
    if (info.meta) copy.append(Object.assign(el("span", "sch-m-meta"), { textContent: info.meta }));
    if (run) {
      const line = el("span", `sch-m-run is-${run.status}`);
      const dot = el("i");
      dot.setAttribute("aria-hidden", "true");
      line.append(dot, Object.assign(el("span"), { textContent: run.full }));
      copy.append(line);
    }
    open.appendChild(copy);
    open.onclick = () => openMobileSheet(kind, item);
    const toggle = el("label", "cx-toggle sch-m-toggle");
    const input = Object.assign(el("input"), { type: "checkbox", checked: item.active !== false });
    input.setAttribute("aria-label", `${info.label}: ${T("scheduler.active")}`);
    input.onchange = () => {
      item.active = !!input.checked;
      renderKind(kind);
    };
    const ui = el("span", "cx-toggle-ui");
    ui.setAttribute("aria-hidden", "true");
    toggle.append(input, ui);
    const chevron = Object.assign(el("span", "material-symbols-rounded sch-m-chevron"), { textContent: "chevron_right" });
    chevron.setAttribute("aria-hidden", "true");
    chevron.onclick = () => openMobileSheet(kind, item);
    row.append(open, toggle, chevron);
    return row;
  };
  const renderMobileList = (kind) => {
    const list = $(`[data-sch-mobile-list="${kind}"]`);
    if (!list) return;
    if (!mobileView()) {
      list.replaceChildren();
      return;
    }
    list.replaceChildren(...mobileItems(kind).filter((item) => !isUntouchedItem(kind, item)).map((item) => mobileItemRow(kind, item)));
  };
  const mobileEditorFields = (kind, item) => {
    const built = kind === "job" ? jobRow(item) : kind === "capture" ? captureJobRow(item) : eventRuleRow(item);
    const rows = built instanceof DocumentFragment ? [...built.children] : [built];
    const fields = el("div", "sch-m-fields");
    rows.flatMap((row) => [...row.children]).forEach((cell) => {
      const label = cell.dataset.label || "";
      if (["Active", "Remove", "Actions"].includes(label)) return;
      if (!label) {
        const grid = cell.querySelector(".capture-detail-grid");
        if (grid) fields.append(...grid.children);
        return;
      }
      const field = el("div", "sch-m-field");
      if (!cell.querySelector(".sch-event-cell-head, .field-mini:not(.control-align)")) {
        field.append(Object.assign(el("div", "subnote"), { textContent: cell.dataset.caption || label }));
      }
      field.append(...cell.childNodes);
      fields.append(field);
    });
    return fields;
  };
  const fillMobileSheet = () => {
    const state = _mobileSheet;
    if (!state) return;
    const { kind, item, panel } = state;
    const dialog = panel.closest("dialog");
    const scroll = dialog ? dialog.scrollTop : 0;
    const info = mobileSummary(kind, item);
    const remove = Object.assign(el("button", "btn sch-m-remove"), { type: "button", textContent: info.remove });
    remove.onclick = async () => {
      const confirmed = await window.CW.MobileUI.confirm({ title: info.remove, message: T("scheduler.mobile.removeHint"), confirmLabel: info.remove });
      if (!confirmed) return;
      setMobileItems(kind, mobileItems(kind).filter((entry) => entry !== item));
      panel.closest("dialog")?.close();
    };
    panel.replaceChildren(kind === "workflow" ? workflowBlock(item) : mobileEditorFields(kind, item), remove);
    if (dialog) dialog.scrollTop = scroll;
  };
  const openMobileSheet = (kind, item) => {
    const host = $("#schMobileSheetHost");
    if (!host || !mobileView() || _mobileSheet) return;
    const panel = el("div", "sch-m-sheet");
    host.appendChild(panel);
    _mobileSheet = { kind, item, panel };
    fillMobileSheet();
    window.CW.MobileUI.sheet(panel, {
      title: mobileSummary(kind, item).label,
      onClose: () => {
        if (_mobileSheet?.panel === panel) _mobileSheet = null;
        panel.remove();
        if (mobileItems(kind).includes(item) && isUntouchedItem(kind, item)) setMobileItems(kind, mobileItems(kind).filter((entry) => entry !== item));
        renderKind(kind);
      }
    });
  };
  const addMobileItem = (kind, item) => {
    setMobileItems(kind, [...mobileItems(kind), item]);
    renderKind(kind);
    if (mobileView()) openMobileSheet(kind, item);
  };
  MOBILE_QUERY.addEventListener("change", () => {
    if (!$("#schAdv") || _loading) return;
    if (!MOBILE_QUERY.matches) _mobileSheet?.panel.closest("dialog")?.close();
    renderJobs();
    renderWorkflows();
    renderCaptureJobs();
    renderEventRules();
  });

  // mount UI
  const ensureUI = () => {
    const host = $("#sched_advanced_mount") || $("#sec-scheduling .body");
    if (!host) return;
    const hooksHost = $("#sched_webhooks_mount") || host;
    if ($("#schAdv")) {
      const hooks = $("#schWebhooks");
      if (hooks && hooks.parentElement !== hooksHost) hooksHost.appendChild(hooks);
      syncSchedulerTabVisibility();
      return;
    }

    const adv = Object.assign(el("div", "sch-adv"), { id: "schAdv" });
    adv.innerHTML = `
<div class="cw-panel-head">
  <div class="sch-adv-head-copy sch-card-head">
    <span class="material-symbols-rounded sch-card-icon" aria-hidden="true">account_tree</span>
    <div class="sch-card-head-copy">
      <div class="sch-adv-head-title">${TH("scheduler.adv.title")}</div>
      <p>${TH("scheduler.adv.intro")}</p>
    </div>
  </div>
  <label class="cx-toggle">
    <input type="checkbox" id="schAdvEnabled">
    <span class="cx-toggle-ui" aria-hidden="true"></span>
    <span class="cx-toggle-text">${TH("scheduler.adv.use")}</span>
    <span class="cx-toggle-state" aria-hidden="true"></span>
  </label>
</div>

<section class="sch-plan-summary sch-adv-summary" id="schAdvSummary">
  <div class="sch-plan-summary-copy">
    <div class="sch-plan-summary-kicker">${TH("scheduler.std.currentPlan")}</div>
    <div class="sch-plan-summary-text" id="schAdvSummaryText"></div>
    <div class="sch-plan-summary-note" id="schAdvSummaryNote"></div>
  </div>
  <div class="sch-plan-summary-state" id="schAdvSummaryState">${TH("scheduler.adv.notSetUp")}</div>
</section>

<section class="sch-adv-section">
  <div class="sch-adv-section-head">
    <div>
      <div class="sch-adv-section-title">${TH("scheduler.adv.timePlan")}</div>
      <div class="sch-adv-section-copy">${TH("scheduler.adv.timePlanHint")}</div>
    </div>
  </div>
  <div class="sch-m-list" data-sch-mobile-list="job"></div>
  <table>
    <thead><tr>
      <th style="width:32%"><span class="th-help">${TH("scheduler.syncPair")}<button type="button" class="sch-help" aria-label="${TH("scheduler.helpLabel.syncPair")}" title="${TH("scheduler.helpLabel.syncPair")}" data-help-key="time_pair"></button></span></th>
      <th style="width:14%"><span class="th-help">${TH("scheduler.time")}<button type="button" class="sch-help" aria-label="${TH("scheduler.helpLabel.time")}" title="${TH("scheduler.helpLabel.time")}" data-help-key="time_time"></button></span></th>
      <th style="width:30%"><span class="th-help">${TH("scheduler.days")}<button type="button" class="sch-help" aria-label="${TH("scheduler.helpLabel.days")}" title="${TH("scheduler.helpLabel.days")}" data-help-key="time_days"></button></span></th>
      <th style="width:14%"><span class="th-help">${TH("scheduler.after")}<button type="button" class="sch-help" aria-label="${TH("scheduler.helpLabel.after")}" title="${TH("scheduler.helpLabel.after")}" data-help-key="time_after"></button></span></th>
      <th style="width:6%">${TH("scheduler.active")}</th>
      <th style="width:6%"></th>
    </tr></thead>
    <tbody id="schJobsBody"></tbody>
  </table>
  <div class="sch-adv-actions">
    <button class="btn" id="btnAddStep">${TH("scheduler.adv.addStep")}</button>
    <button class="btn" id="btnAutoFromPairs">${TH("scheduler.adv.autoCreate")}</button>
    <div class="status inline" id="schJobsStatus"></div>
  </div>
</section>

<section class="sch-adv-section">
  <div class="sch-adv-section-head">
    <div>
      <div class="sch-adv-section-title">${TH("scheduler.adv.workflows")}</div>
      <div class="sch-adv-section-copy sch-workflow-intro">${TH("scheduler.adv.workflowsHint")}</div>
    </div>
  </div>
  <div class="sch-m-list" data-sch-mobile-list="workflow"></div>
  <div id="schWorkflowsBody"></div>
  <div class="sch-adv-actions">
    <button class="btn" id="btnAddWorkflow">${TH("scheduler.adv.addWorkflow")}</button>
    <button class="btn" id="btnWorkflowFromPairs">${TH("scheduler.adv.buildFromOrder")}</button>
    <div class="status inline" id="schWorkflowStatus"></div>
  </div>
</section>

<section class="sch-adv-section">
  <div class="sch-adv-section-head">
    <div>
      <div class="sch-adv-section-title">${TH("scheduler.adv.captures")}</div>
      <div class="sch-adv-section-copy">${TH("scheduler.adv.capturesHint")}</div>
    </div>
  </div>
  <div class="sch-m-list" data-sch-mobile-list="capture"></div>
  <table>
    <thead><tr>
      <th style="width:37%"><span class="th-help">${TH("scheduler.provider")}<button type="button" class="sch-help" aria-label="${TH("scheduler.helpLabel.provider")}" title="${TH("scheduler.helpLabel.provider")}" data-help-key="capture_target"></button></span></th>
      <th style="width:14%"><span class="th-help">${TH("scheduler.feature")}<button type="button" class="sch-help" aria-label="${TH("scheduler.helpLabel.feature")}" title="${TH("scheduler.helpLabel.feature")}" data-help-key="capture_feature"></button></span></th>
      <th style="width:11%"><span class="th-help">${TH("scheduler.time")}<button type="button" class="sch-help" aria-label="${TH("scheduler.helpLabel.time")}" title="${TH("scheduler.helpLabel.time")}" data-help-key="time_time"></button></span></th>
      <th style="width:26%"><span class="th-help">${TH("scheduler.days")}<button type="button" class="sch-help" aria-label="${TH("scheduler.helpLabel.days")}" title="${TH("scheduler.helpLabel.days")}" data-help-key="time_days"></button></span></th>
      <th style="width:4%">${TH("scheduler.active")}</th>
      <th style="width:8%"></th>
    </tr></thead>
    <tbody id="schCaptureJobsBody"></tbody>
  </table>
  <div class="sch-adv-actions">
    <button class="btn" id="btnAddCaptureJob">${TH("scheduler.adv.addCapture")}</button>
    <div class="status inline" id="schCaptureStatus"></div>
  </div>
</section>

<section class="sch-adv-section">
  <div class="sch-adv-section-head">
    <div>
      <div class="sch-adv-section-title">${TH("scheduler.adv.events")}</div>
      <div class="sch-adv-section-copy">${TH("scheduler.adv.eventsHint")}</div>
    </div>
  </div>
  <div class="sch-m-list" data-sch-mobile-list="event"></div>
  <table class="sch-event-table">
    <thead><tr>
      <th style="width:25%"><span class="th-help">${TH("scheduler.source")}<button type="button" class="sch-help" aria-label="${TH("scheduler.helpLabel.source")}" title="${TH("scheduler.helpLabel.source")}" data-help-key="source"></button></span></th>
      <th style="width:9%"><span class="th-help">${TH("scheduler.eventLabel")}<button type="button" class="sch-help" aria-label="${TH("scheduler.helpLabel.event")}" title="${TH("scheduler.helpLabel.event")}" data-help-key="event"></button></span></th>
      <th style="width:12%"><span class="th-help">${TH("scheduler.filters")}<button type="button" class="sch-help" aria-label="${TH("scheduler.helpLabel.filters")}" title="${TH("scheduler.helpLabel.filters")}" data-help-key="filters"></button></span></th>
      <th style="width:26%"><span class="th-help">${TH("scheduler.action")}<button type="button" class="sch-help" aria-label="${TH("scheduler.helpLabel.action")}" title="${TH("scheduler.helpLabel.action")}" data-help-key="action"></button></span></th>
      <th style="width:18%"><span class="th-help">${TH("scheduler.guardrails")}<button type="button" class="sch-help" aria-label="${TH("scheduler.helpLabel.guardrails")}" title="${TH("scheduler.helpLabel.guardrails")}" data-help-key="guardrails"></button></span></th>
      <th style="width:5%">${TH("scheduler.active")}</th>
      <th style="width:5%"></th>
    </tr></thead>
    <tbody id="schEventRulesBody"></tbody>
  </table>
  <div class="sch-adv-actions">
    <button class="btn" id="btnAddEventRule">${TH("scheduler.adv.addTrigger")}</button>
    <div class="status inline" id="schEventStatus"></div>
  </div>
</section>
<div id="schMobileSheetHost"></div>
`;
    host.appendChild(adv);
    const hooks = Object.assign(el("div", "sch-adv sch-webhooks"), { id: "schWebhooks" });
    hooks.dataset.payloadFormat = "crosswatch";
    hooks.innerHTML = `
<div class="cw-panel-head">
  <div class="sch-adv-head-copy sch-card-head">
    <span class="material-symbols-rounded sch-card-icon" aria-hidden="true">notifications_active</span>
    <div class="sch-card-head-copy">
      <div class="sch-adv-head-title">${TH("scheduler.hooks.title")}</div>
      <p>${TH("scheduler.hooks.intro")}</p>
    </div>
  </div>
  <label class="cx-toggle">
    <input type="checkbox" id="schWebhookEnabled">
    <span class="cx-toggle-ui" aria-hidden="true"></span>
    <span class="cx-toggle-text">${TH("scheduler.hooks.enable")}</span>
    <span class="cx-toggle-state" aria-hidden="true"></span>
  </label>
</div>
<div class="sch-plan-summary sch-adv-summary">
  <div class="sch-plan-summary-copy">
    <div class="sch-plan-summary-kicker">${TH("scheduler.hooks.savedSetup")}</div>
    <div class="sch-plan-summary-text" id="schWebhookSummaryText">${TH("scheduler.loading")}</div>
    <div class="sch-plan-summary-note" id="schWebhookSummaryNote"></div>
  </div>
  <div class="sch-hook-state" id="schWebhookSummaryState" data-state="off">${TH("scheduler.off")}</div>
</div>
<section class="sch-adv-section">
  <div class="sch-std-step-head">
    <div class="sch-std-step-kicker">${TH("scheduler.std.step1")}</div>
    <div class="sch-std-step-title">${TH("scheduler.hooks.chooseWhere")}</div>
    <div class="sch-std-step-copy">${TH("scheduler.hooks.chooseWhereHint")}</div>
  </div>
  <div class="sch-hook-services" role="group" aria-label="${TH("scheduler.hooks.service")}">
    <button type="button" class="sch-hook-service" data-webhook-service="pushover" aria-pressed="false">
      <span class="material-symbols-rounded sch-card-icon" aria-hidden="true">smartphone</span>
      <span class="sch-hook-service-copy"><span class="sch-hook-service-name">Pushover<span class="sch-hook-saved">${TH("scheduler.saved")}</span></span><span class="sch-hook-service-note">${TH("scheduler.hooks.pushoverDesc")}</span></span>
      <span class="material-symbols-rounded sch-hook-service-check" aria-hidden="true">check_circle</span>
    </button>
    <button type="button" class="sch-hook-service" data-webhook-service="ntfy" aria-pressed="false">
      <span class="material-symbols-rounded sch-card-icon" aria-hidden="true">campaign</span>
      <span class="sch-hook-service-copy"><span class="sch-hook-service-name">ntfy<span class="sch-hook-saved">${TH("scheduler.saved")}</span></span><span class="sch-hook-service-note">${TH("scheduler.hooks.ntfyDesc")}</span></span>
      <span class="material-symbols-rounded sch-hook-service-check" aria-hidden="true">check_circle</span>
    </button>
    <button type="button" class="sch-hook-service" data-webhook-service="notifiarr" aria-pressed="false">
      <span class="material-symbols-rounded sch-card-icon" aria-hidden="true">forum</span>
      <span class="sch-hook-service-copy"><span class="sch-hook-service-name">Notifiarr<span class="sch-hook-saved">${TH("scheduler.saved")}</span></span><span class="sch-hook-service-note">${TH("scheduler.hooks.notifiarrDesc")}</span></span>
      <span class="material-symbols-rounded sch-hook-service-check" aria-hidden="true">check_circle</span>
    </button>
    <button type="button" class="sch-hook-service" data-webhook-service="crosswatch" aria-pressed="false">
      <span class="material-symbols-rounded sch-card-icon" aria-hidden="true">webhook</span>
      <span class="sch-hook-service-copy"><span class="sch-hook-service-name">CrossWatch JSON<span class="sch-hook-saved">${TH("scheduler.saved")}</span></span><span class="sch-hook-service-note">${TH("scheduler.hooks.cwDesc")}</span></span>
      <span class="material-symbols-rounded sch-hook-service-check" aria-hidden="true">check_circle</span>
    </button>
  </div>
  <input type="hidden" id="schWebhookFormat" name="schWebhookFormat" value="crosswatch">
</section>
<section class="sch-adv-section">
  <div class="sch-std-step-head">
    <div class="sch-std-step-kicker">${TH("scheduler.std.step2")}</div>
    <div class="sch-std-step-title" id="schWebhookConnectTitle">${TH("scheduler.hooks.connectService")}</div>
    <div class="sch-std-step-copy" id="schWebhookConnectCopy"></div>
  </div>
  <div class="stack two" data-webhook-format-for="pushover">
    <label class="field-mini"><div class="subnote"><span class="th-help">${TH("scheduler.hooks.appToken")}<button type="button" class="sch-help" aria-label="${TH("scheduler.hooks.appTokenHelp")}" data-help-key="webhook_pushover_token"></button></span></div><input id="schWebhookPushoverToken" name="schWebhookPushoverToken" type="text" maxlength="30" pattern="[A-Za-z0-9]{30}" autocomplete="off" spellcheck="false" placeholder="30 character application token"><span class="sch-hook-hint">${TH("scheduler.hooks.appTokenHint")}</span></label>
    <label class="field-mini"><div class="subnote"><span class="th-help">${TH("scheduler.hooks.userKey")}<button type="button" class="sch-help" aria-label="${TH("scheduler.hooks.userKeyHelp")}" data-help-key="webhook_pushover_user"></button></span></div><input id="schWebhookPushoverUser" name="schWebhookPushoverUser" type="text" maxlength="30" pattern="[A-Za-z0-9]{30}" autocomplete="off" spellcheck="false" placeholder="30 character user or group key"><span class="sch-hook-hint">${TH("scheduler.hooks.userKeyHint")}</span></label>
  </div>
  <div class="stack" data-webhook-format-for="crosswatch notifiarr ntfy">
    <label class="field-mini"><div class="subnote"><span class="th-help"><span id="schWebhookUrlLabel">${TH("scheduler.hooks.allUrl")}</span><button id="schWebhookUrlHelp" type="button" class="sch-help" aria-label="${TH("scheduler.hooks.allUrlHelp")}" data-help-key="webhook_url"></button></span></div><input id="schWebhookUrl" name="schWebhookUrl" type="url" inputmode="url" pattern="https?://.+" autocomplete="off" placeholder="https://hooks.example.com/crosswatch"><span class="sch-hook-hint" id="schWebhookUrlHint"></span></label>
  </div>
  <div class="stack" data-webhook-format-for="notifiarr">
    <label class="field-mini"><div class="subnote"><span class="th-help">${TH("scheduler.hooks.channelId")}<button type="button" class="sch-help" aria-label="${TH("scheduler.hooks.channelHelp")}" data-help-key="webhook_notifiarr_channel"></button></span></div><input id="schWebhookNotifiarrChannel" name="schWebhookNotifiarrChannel" type="text" inputmode="numeric" pattern="[0-9]*" autocomplete="off" placeholder="123456789012345678"><span class="sch-hook-hint">${TH("scheduler.hooks.channelHint")}</span></label>
  </div>
  <div data-webhook-format-for="crosswatch">
    <details class="sch-hook-more" id="schWebhookMore">
      <summary>${TH("scheduler.hooks.perEvent")}</summary>
      <div class="sch-hook-more-body">
        <div class="stack"><label class="field-mini"><div class="subnote"><span class="th-help">${TH("scheduler.hooks.baseUrl")}<button type="button" class="sch-help" aria-label="${TH("scheduler.hooks.baseHelp")}" data-help-key="webhook_base"></button></span></div><input id="schWebhookBase" name="schWebhookBase" type="url" inputmode="url" pattern="https?://.+" autocomplete="off" placeholder="https://hc-ping.com/your-check-id"><span class="sch-hook-hint">${TH("scheduler.hooks.baseHint")}</span></label></div>
        <div class="stack three">
          <label class="field-mini"><div class="subnote"><span class="th-help">${TH("scheduler.hooks.startUrl")}<button type="button" class="sch-help" aria-label="${TH("scheduler.hooks.startHelp")}" data-help-key="webhook_start"></button></span></div><input id="schWebhookStart" name="schWebhookStart" type="url" inputmode="url" pattern="https?://.+" autocomplete="off" placeholder="https://hooks.example.com/crosswatch/start"></label>
          <label class="field-mini"><div class="subnote"><span class="th-help">${TH("scheduler.hooks.successUrl")}<button type="button" class="sch-help" aria-label="${TH("scheduler.hooks.successHelp")}" data-help-key="webhook_success"></button></span></div><input id="schWebhookSuccess" name="schWebhookSuccess" type="url" inputmode="url" pattern="https?://.+" autocomplete="off" placeholder="https://hooks.example.com/crosswatch/success"></label>
          <label class="field-mini"><div class="subnote"><span class="th-help">${TH("scheduler.hooks.failureUrl")}<button type="button" class="sch-help" aria-label="${TH("scheduler.hooks.failureHelp")}" data-help-key="webhook_failure"></button></span></div><input id="schWebhookFailure" name="schWebhookFailure" type="url" inputmode="url" pattern="https?://.+" autocomplete="off" placeholder="https://hooks.example.com/crosswatch/failure"></label>
        </div>
      </div>
    </details>
  </div>
  <div class="stack two">
    <label class="field-mini"><div class="subnote"><span class="th-help">${TH("scheduler.hooks.timeout")}<button type="button" class="sch-help" aria-label="${TH("scheduler.hooks.timeoutHelp")}" data-help-key="webhook_timeout"></button></span></div><input id="schWebhookTimeout" name="schWebhookTimeout" type="number" min="1" max="60"><span class="sch-hook-hint">${TH("scheduler.hooks.timeoutHint")}</span></label>
  </div>
</section>
<section class="sch-adv-section">
  <div class="sch-std-step-head">
    <div class="sch-std-step-kicker">${TH("scheduler.hooks.step3")}</div>
    <div class="sch-std-step-title"><span class="th-help">${TH("scheduler.hooks.chooseWhat")}<button type="button" class="sch-help" aria-label="${TH("scheduler.hooks.chooseWhatHelp")}" data-help-key="webhook_messages"></button></span></div>
    <div class="sch-std-step-copy">${TH("scheduler.hooks.chooseWhatHint")}</div>
  </div>
  <div class="sch-hook-events">
  <div class="sch-hook-event">
    <label class="sch-hook-pick">
      <input type="checkbox" id="schWebhookNotifySuccess" aria-label="${TH("scheduler.hooks.runSucceeded")}">
      <span class="sch-hook-event-copy"><span class="sch-hook-event-title">${TH("scheduler.hooks.runSucceeded")}</span><span class="sch-hook-event-note">${TH("scheduler.hooks.runSucceededHint")}</span></span>
      <span class="sch-hook-check" aria-hidden="true"></span>
    </label>
    <div class="sch-hook-options" data-webhook-needs="notify_success">
      <label class="sch-hook-option">
        <input type="checkbox" id="schWebhookSuccessOnlyChanges" aria-label="${TH("scheduler.hooks.onlyChanges")}">
        <span class="sch-hook-check" aria-hidden="true"></span>
        <span>${TH("scheduler.hooks.onlyChanges")}</span>
      </label>
    </div>
  </div>
  <div class="sch-hook-event">
    <label class="sch-hook-pick">
      <input type="checkbox" id="schWebhookNotifyFailure" aria-label="${TH("scheduler.hooks.runFailed")}">
      <span class="sch-hook-event-copy"><span class="sch-hook-event-title">${TH("scheduler.hooks.runFailed")}</span><span class="sch-hook-event-note">${TH("scheduler.hooks.runFailedHint")}</span></span>
      <span class="sch-hook-check" aria-hidden="true"></span>
    </label>
    <div class="sch-hook-options" data-webhook-needs="notify_failure">
      <label class="sch-hook-option">
        <input type="checkbox" id="schWebhookAlertUnresolved" aria-label="${TH("scheduler.hooks.unresolved")}">
        <span class="sch-hook-check" aria-hidden="true"></span>
        <span>${TH("scheduler.hooks.unresolved")}</span>
      </label>
      <label class="sch-hook-option">
        <input type="checkbox" id="schWebhookFailureOnce" aria-label="${TH("scheduler.hooks.failureOnce")}">
        <span class="sch-hook-check" aria-hidden="true"></span>
        <span>${TH("scheduler.hooks.failureOnce")}</span>
      </label>
    </div>
  </div>
  <div class="sch-hook-event">
    <label class="sch-hook-pick">
      <input type="checkbox" id="schWebhookNotifyStart" aria-label="${TH("scheduler.hooks.runStarted")}">
      <span class="sch-hook-event-copy"><span class="sch-hook-event-title">${TH("scheduler.hooks.runStarted")}</span><span class="sch-hook-event-note">${TH("scheduler.hooks.runStartedHint")}</span></span>
      <span class="sch-hook-check" aria-hidden="true"></span>
    </label>
  </div>
  <div class="sch-hook-event">
    <label class="sch-hook-pick">
      <input type="checkbox" id="schWebhookAlertWatcher" aria-label="${TH("scheduler.hooks.watcherStops")}">
      <span class="sch-hook-event-copy"><span class="sch-hook-event-title">${TH("scheduler.hooks.watcherStops")}</span><span class="sch-hook-event-note">${TH("scheduler.hooks.watcherStopsHint")}</span></span>
      <span class="sch-hook-check" aria-hidden="true"></span>
    </label>
  </div>
  <div class="sch-hook-event">
    <label class="sch-hook-pick">
      <input type="checkbox" id="schWebhookAlertProviderAuth" aria-label="${TH("scheduler.hooks.signInLost")}">
      <span class="sch-hook-event-copy"><span class="sch-hook-event-title">${TH("scheduler.hooks.signInLost")}</span><span class="sch-hook-event-note">${TH("scheduler.hooks.signInLostHint")}</span></span>
      <span class="sch-hook-check" aria-hidden="true"></span>
    </label>
  </div>
  </div>
</section>
<section class="sch-adv-section">
  <div class="sch-std-step-head">
    <div class="sch-std-step-kicker">${TH("scheduler.hooks.step4")}</div>
    <div class="sch-std-step-title">${TH("scheduler.hooks.testIt")}</div>
    <div class="sch-std-step-copy">${TH("scheduler.hooks.testHint")}</div>
  </div>
  <div class="sch-adv-actions sch-hook-test">
    <button type="button" class="btn" id="btnWebhookTest">${TH("scheduler.hooks.sendTest")}</button>
    <div class="status inline" id="schWebhookTestStatus"></div>
  </div>
</section>
`;
    hooksHost.appendChild(hooks);
    syncSchedulerTabVisibility();
    const clearWebhookTestStatus = () => statusText($("#schWebhookTestStatus"), "");
    hooks.querySelectorAll("input,select").forEach((node) => {
      node.addEventListener("input", syncWebhooksFromFields);
      node.addEventListener("change", syncWebhooksFromFields);
      node.addEventListener("input", clearWebhookTestStatus);
      node.addEventListener("change", clearWebhookTestStatus);
    });
    hooks.querySelectorAll("[data-webhook-service]").forEach((button) => {
      button.addEventListener("click", () => {
        const select = $("#schWebhookFormat");
        if (!select || select.value === button.dataset.webhookService) return;
        select.value = button.dataset.webhookService;
        select.dispatchEvent(new Event("change", { bubbles: true }));
      });
    });
    [adv, hooks].forEach((root) => {
      root.querySelectorAll(".sch-help").forEach((btn) => {
        const tip = HELP_TIPS[btn.dataset.helpKey] || "";
        if (tip) {
          btn.title = tip;
        } else {
          btn.removeAttribute("title");
        }
        btn.onclick = (e) => {
          e.preventDefault();
          e.stopPropagation();
        };
      });
    });

    $("#btnAddStep").onclick = () => addMobileItem("job", defaultJob());
    $("#btnAutoFromPairs").onclick = () => {
      const eps = _pairs.filter(p => p.enabled);
      _jobs = eps.map(p => ({ id: genId(), pair_id: p.id, at: null, days: [], after: null, active: true }));
      if (!_jobs.length) _jobs.push(defaultJob());
      renderJobs();
    };
    $("#btnAddWorkflow").onclick = () => addMobileItem("workflow", defaultWorkflow());
    $("#btnWorkflowFromPairs").onclick = () => {
      const eps = _pairs.filter(p => p.enabled);
      const workflow = defaultWorkflow();
      workflow.steps = eps.map(p => ({ id: genId(), pair_id: p.id, active: true }));
      if (!workflow.steps.length) workflow.steps.push(defaultWorkflowStep());
      _workflows.push(workflow);
      renderWorkflows();
    };
    $("#btnAddCaptureJob").onclick = () => addMobileItem("capture", defaultCaptureJob());
    $("#btnAddEventRule").onclick = () => addMobileItem("event", defaultEventRule());
    $("#btnWebhookTest").onclick = sendWebhookTest;
    $("#schAdvEnabled").onchange = () => {
      _advEnabled = !!$("#schAdvEnabled").checked;
      updatePlanState();
    };
  };

  // render
  const updateAdvancedStatus = () => {
    const jobsSt = $("#schJobsStatus");
    const workflowSt = $("#schWorkflowStatus");
    const captureSt = $("#schCaptureStatus");
    const eventSt = $("#schEventStatus");
    const summaryText = $("#schAdvSummaryText");
    const summaryNote = $("#schAdvSummaryNote");
    const summaryState = $("#schAdvSummaryState");
    statusText(jobsSt);
    statusText(workflowSt);
    statusText(captureSt);
    statusText(eventSt);

    const invalidJobs = serializableJobs().issues;
    const invalidWorkflows = serializableWorkflows().issues;
    const blockedJobs = _jobs.some(j => j._blocked);
    const invalidCaptureJobs = serializableCaptureJobs().issues;
    const blockedRules = _eventRules.some(r => r._blocked);
    const blockedRuleRoutes = _eventRules.some(r => r._route_blocked);
    const invalidRules = _eventRules.map(eventRuleIssue).filter(Boolean);
    const timedJobs = _jobs.filter(j => !isBlankJob(j));
    const activeTimedJobs = timedJobs.filter(j => j.active !== false);
    const workflows = _workflows.filter(w => !isBlankWorkflow(w));
    const activeWorkflows = workflows.filter(w => w.active !== false);
    const captureJobs = _captureJobs.filter(j => !isBlankCaptureJob(j));
    const activeCaptureJobs = captureJobs.filter(j => j.active !== false);
    const eventRules = _eventRules.filter(eventRuleHasContent);
    const activeEventRules = eventRules.filter(r => r.active !== false);
    const totalConfigured = timedJobs.length + workflows.length + captureJobs.length + eventRules.length;
    const timedIssue = invalidJobs[0] || (blockedJobs ? T("scheduler.v.timedDisabled") : "");
    const workflowIssueText = invalidWorkflows[0] || "";
    const captureIssue = invalidCaptureJobs[0] || "";
    const eventIssue = (
      (eventRules.length ? _eventRouteError : "")
      || invalidRules[0]
      || (blockedRuleRoutes ? T("scheduler.v.eventsInvalid") : "")
      || (blockedRules ? T("scheduler.v.eventsDisabled") : "")
      || ""
    );
    const summaryIssue = issueLabel(T("scheduler.adv.timedSteps"), timedIssue)
      || issueLabel(T("scheduler.adv.workflows"), workflowIssueText)
      || issueLabel(T("scheduler.adv.captures"), captureIssue)
      || issueLabel(T("scheduler.adv.eventTriggers"), eventIssue);

    statusText(
      jobsSt,
      timedIssue
    );
    statusText(workflowSt, workflowIssueText);
    statusText(captureSt, captureIssue);
    statusText(
      eventSt,
      eventIssue
    );

    if (summaryText) {
      if (!totalConfigured) summaryText.textContent = T("scheduler.adv.none");
      else {
        const parts = [];
        if (timedJobs.length) parts.push(T("scheduler.adv.countTimed", {active: String(activeTimedJobs.length), count: timedJobs.length}));
        if (workflows.length) parts.push(T("scheduler.adv.countWorkflows", {active: String(activeWorkflows.length), count: workflows.length}));
        if (captureJobs.length) parts.push(T("scheduler.adv.countCaptures", {active: String(activeCaptureJobs.length), count: captureJobs.length}));
        if (eventRules.length) parts.push(T("scheduler.adv.countEvents", {active: String(activeEventRules.length), count: eventRules.length}));
        summaryText.textContent = parts.join(" • ");
      }
    }
    const planOff = !_advEnabled && totalConfigured > 0;
    $("#schAdv")?.classList.toggle("is-plan-off", !_advEnabled);
    if (summaryNote) {
      summaryNote.textContent = summaryIssue || (planOff ? T("scheduler.adv.planOff") : null) || (
        totalConfigured
          ? T("scheduler.adv.combine")
          : T("scheduler.adv.addHint")
      );
    }
    if (summaryState) {
      summaryState.textContent = summaryIssue
        ? (
          summaryIssue.startsWith(`${T("scheduler.adv.timedSteps")}:`)
            ? T("scheduler.adv.timedAttention")
            : summaryIssue.startsWith(`${T("scheduler.adv.workflows")}:`)
              ? T("scheduler.adv.workflowsAttention")
              : summaryIssue.startsWith(`${T("scheduler.adv.captures")}:`)
                ? T("scheduler.adv.capturesAttention")
                : T("scheduler.adv.eventsAttention")
        )
        : (!totalConfigured ? T("scheduler.adv.notSetUp") : _advEnabled ? T("scheduler.adv.active") : T("scheduler.adv.notRunning"));
      summaryState.classList.toggle("attention", !!summaryIssue || planOff);
    }
  };

  const renderJobs = () => {
    const tbody = $("#schJobsBody"); if (!tbody) return;
    tbody.innerHTML = "";
    const mobile = mobileView();
    if (!_jobs.length && !mobile) _jobs.push(defaultJob());
    _jobs.forEach(j => j._blocked = j.active !== false && j.pair_id && !isEnabled(j.pair_id));
    if (!mobile) _jobs.forEach(j => tbody.appendChild(jobRow(j)));
    renderMobileList("job");
    if (_mobileSheet?.kind === "job") fillMobileSheet();
    updateAdvancedStatus();
    try { window.cwSchedSettingsHubUpdate?.(); } catch {}
  };

  const renderWorkflows = () => {
    const body = $("#schWorkflowsBody"); if (!body) return;
    body.innerHTML = "";
    const mobile = mobileView();
    if (!_workflows.length && !mobile) _workflows.push(defaultWorkflow());
    if (!mobile) _workflows.forEach((workflow) => body.appendChild(workflowBlock(workflow)));
    renderMobileList("workflow");
    if (_mobileSheet?.kind === "workflow") fillMobileSheet();
    updateAdvancedStatus();
    try { window.cwSchedSettingsHubUpdate?.(); } catch {}
  };

  const renderCaptureJobs = () => {
    const tbody = $("#schCaptureJobsBody"); if (!tbody) return;
    tbody.innerHTML = "";
    const mobile = mobileView();
    if (!_captureJobs.length && !mobile) _captureJobs.push(defaultCaptureJob());
    syncCaptureDraftJobs();
    if (!mobile) _captureJobs.forEach((job) => tbody.appendChild(captureJobRow(job)));
    renderMobileList("capture");
    if (_mobileSheet?.kind === "capture") fillMobileSheet();
    updateAdvancedStatus();
    try { window.cwSchedSettingsHubUpdate?.(); } catch {}
  };

  const renderEventRules = () => {
    const tbody = $("#schEventRulesBody"); if (!tbody) return;
    tbody.innerHTML = "";
    const mobile = mobileView();
    if (!_eventRules.length && !mobile) _eventRules.push(defaultEventRule());
    _eventRules.forEach(syncRuleRoute);
    _eventRules.forEach(r => {
      r._blocked = r.active !== false && r.action?.pair_id && !isEnabled(r.action.pair_id);
      r._route_blocked = r.active !== false && !!r.action?.pair_id && !findEventRoute(r.source, r.filters?.route_id || "");
    });
    if (!mobile) _eventRules.forEach(r => tbody.appendChild(eventRuleRow(r)));
    renderMobileList("event");
    if (_mobileSheet?.kind === "event") fillMobileSheet();
    const addBtn = $("#btnAddEventRule");
    if (addBtn) {
      addBtn.disabled = !eventSourceReady("watcher") && !eventSourceReady("webhook");
      addBtn.title = addBtn.disabled ? (_eventRouteError || T("scheduler.v.noRoutesShort")) : "";
    }
    updateAdvancedStatus();
    try { window.cwSchedSettingsHubUpdate?.(); } catch {}
  };

  // load
  const loadScheduling = async () => {
    if (authSetupPending()) return;
    if (_loading) return; _loading = true;
    try {
      try { window.cwSchedProviderEnsure?.(); } catch {}
      ensureUI();
      decorateStandardPanel();
      decorateStandardFieldHelp();
      wireStandardWizard();
      await fetchPairs();
      await fetchCaptureProviders();
      await fetchEventRoutes();

      const runsReq = fetch(`/api/scheduling/status?t=${Date.now()}`, { cache: "no-store" }).then(r => r.ok ? r.json() : null).catch(() => null);
      let saved = {};
      try { saved = await fetch(`/api/scheduling?t=${Date.now()}`, { cache: "no-store" }).then(r => r.json()); } catch {}
      const runs = (await runsReq)?.items;
      _itemRuns = runs && typeof runs === "object" ? runs : {};

      setBooleanSelect($("#schEnabled"), !!saved.enabled);
      ensureStdEnabledToggle();
      try { $("#schEnabled")?.__toggleSync?.(); } catch {}
      const mode = normalizeStandardMode(saved.mode || "hourly");
      $("#schMode") && ($("#schMode").value = mode);
      $("#schN")    && ($("#schN").value = String(Math.max(2, parseInt(saved.every_n_hours || 12, 10) || 12)));
      $("#schTime") && ($("#schTime").value = saved.daily_time || "03:30");
      setCustomIntervalFromMinutes(saved.custom_interval_minutes || 60);

      const adv = saved?.advanced || {};
      _advEnabled = !!adv.enabled;
      $("#schAdvEnabled") && ($("#schAdvEnabled").checked = _advEnabled);
      _jobs = Array.isArray(adv.jobs) ? adv.jobs.map(j => ({
        id: j.id || genId(),
        pair_id: j.pair_id || null,
        at: j.at || null,
        days: Array.isArray(j.days) ? j.days.filter(n => n >= 1 && n <= 7) : [],
        after: j.after || null,
        active: j.active !== false
      })) : [];
      _workflows = Array.isArray(adv.workflows) ? adv.workflows.map(normalizeWorkflow) : [];
      _captureJobs = Array.isArray(adv.capture_jobs || adv.captureJobs) ? (adv.capture_jobs || adv.captureJobs).map(normalizeCaptureJob) : [];
      _captureJobs = mergeCaptureJobs(_captureJobs, getCaptureDraftJobs());
      _eventRules = Array.isArray(adv.event_rules || adv.eventRules) ? (adv.event_rules || adv.eventRules).map(normalizeEventRule) : [];
      _webhooks = normalizeWebhooks(saved?.webhooks || {});
      _webhooksHydrated = true;
      _webhooksSaved = normalizeWebhooks(_webhooks);
      renderWebhooks();
      _eventRules.forEach(syncRuleRoute);
      renderJobs();
      renderWorkflows();
      renderCaptureJobs();
      renderEventRules();
      const pendingCapturePrefills = getPendingCapturePrefills();
      if (pendingCapturePrefills.length) {
        setPendingCapturePrefills([]);
        queueCapturePrefills(pendingCapturePrefills);
      }

      updatePlanState();
      updateStandardWizard();

      try { window.cwSchedSettingsHubInit?.(); } catch {}
      decorateStandardPanel();
      decorateStandardFieldHelp();
      ensureStdEnabledToggle();
      wireStandardWizard();
      updatePlanState();
      syncSchedulerTabVisibility();
      try { window.cwSchedSettingsHubUpdate?.(); } catch {}

      try { typeof window.refreshSchedulingBanner === "function" && window.refreshSchedulingBanner(); } catch {}
      window.cwSchedulingLoaded = true;
    } finally { _loading = false; }
  };
  window.loadScheduling = loadScheduling;

  // serialize advanced
  const serializeAdvanced = () => ({
    enabled: !!_advEnabled,
    jobs: _jobs.map(j => ({
      id: j.id,
      pair_id: j.pair_id || null,
      at: j.at || null,
      days: Array.isArray(j.days) ? j.days.slice() : [],
      after: j.after || null,
      active: j.active !== false
    })),
    workflows: serializableWorkflows().workflows.map(w => ({
      id: w.id,
      mode: w.mode || "hourly",
      every_n_hours: Math.max(1, parseInt(w.every_n_hours || 1, 10) || 1),
      daily_time: w.daily_time || "03:30",
      custom_interval_minutes: Math.max(15, parseInt(w.custom_interval_minutes || 60, 10) || 60),
      steps: (Array.isArray(w.steps) ? w.steps : []).map(step => ({
        id: step.id,
        pair_id: step.pair_id || null,
        active: step.active !== false
      })),
      active: w.active !== false
    })),
    capture_jobs: serializableCaptureJobs().jobs.map((job) => ({
      id: job.id,
      provider: job.provider || "",
      instance: job.instance || "default",
      feature: job.feature || "",
      at: job.at || null,
      days: Array.isArray(job.days) ? job.days.slice() : [],
      label_template: job.label_template || "",
      retention_days: Math.max(0, parseInt(job.retention_days || 0, 10) || 0),
      max_captures: Math.max(0, parseInt(job.max_captures || 0, 10) || 0),
      auto_delete_old: job.auto_delete_old === true,
      active: job.active !== false
    })),
    event_rules: serializableEventRules().rules.map(r => ({
      id: r.id,
      source: r.source || "watcher",
      event: r.event || "stop",
      filters: {
        route_id: r.filters?.route_id || "",
        media_type: r.filters?.media_type || "",
        min_progress: r.filters?.min_progress == null || r.filters?.min_progress === "" ? null : Math.max(0, Math.min(100, parseInt(r.filters.min_progress, 10) || 0))
      },
      action: {
        kind: "sync_pair",
        pair_id: r.action?.pair_id || null
      },
      guardrails: {
        cooldown_minutes: Math.max(0, parseInt(r.guardrails?.cooldown_minutes || 0, 10) || 0),
        dedupe_window_seconds: Math.max(0, parseInt(r.guardrails?.dedupe_window_seconds || 0, 10) || 0),
        max_runs_per_hour: Math.max(0, parseInt(r.guardrails?.max_runs_per_hour || 0, 10) || 0)
      },
      active: r.active !== false
    }))
  });
  const schedulingValidation = () => {
    const workflowState = serializableWorkflows();
    const captureState = serializableCaptureJobs();
    const ruleState = serializableEventRules();
    const webhookIssues = webhooksValidation();
    return {
      workflowIssues: workflowState.issues.slice(),
      captureIssues: captureState.issues.slice(),
      eventIssues: ruleState.issues.slice(),
      webhookIssues: webhookIssues.slice(),
      issues: [...workflowState.issues, ...captureState.issues, ...ruleState.issues, ...webhookIssues]
    };
  };
  window.getSchedulingValidation = schedulingValidation;

  // public getter for current scheduling patch
  window.getSchedulingPatch = (opts = {}) => {
    const strict = opts?.strict !== false;
    const mode = normalizeStandardMode($("#schMode")?.value || "hourly");
    const every_n_hours = mode === "every_n_hours" ? Math.max(2, parseInt($("#schN")?.value || "12", 10) || 12) : 1;
    const daily_time = $("#schTime")?.value || "03:30";
    const custom_interval_minutes = getCustomIntervalMinutes();
    const validation = schedulingValidation();
    if (validation.workflowIssues.length) {
      if (strict) throw new Error(validation.workflowIssues[0]);
      return null;
    }
    if (validation.captureIssues.length) {
      if (strict) throw new Error(validation.captureIssues[0]);
      return null;
    }
    if (validation.eventIssues.length) {
      if (strict) throw new Error(validation.eventIssues[0]);
      return null;
    }
    if (validation.webhookIssues.length) {
      if (strict) throw new Error(validation.webhookIssues[0]);
      return null;
    }
    syncWebhooksFromFields();
    const advanced = serializeAdvanced();

    const enabled = ($("#schEnabled")?.value || "").trim() === "true";

    const patch = { enabled, mode, advanced, _independent_plans_v1: true };
    if (mode === "every_n_hours" || mode === "hourly") patch.every_n_hours = every_n_hours;
    if (mode === "daily_time") patch.daily_time = daily_time;
    if (mode === "custom_interval") patch.custom_interval_minutes = custom_interval_minutes;
    if (_webhooksHydrated) patch.webhooks = normalizeWebhooks(_webhooks);
    return patch;
  };

  // boot
  document.addEventListener("DOMContentLoaded", () => {
    if (authSetupPending()) return;
    const load = () => loadScheduling().catch(e => console.warn("scheduler load failed", e));
    if (window.CW?.afterStartup && !window.CW.onSettingsRoute?.()) window.CW.afterStartup(load);
    else load();
    try { window.dispatchEvent(new Event("sched-banner-ready")); } catch {}
  });

  document.addEventListener("config-saved", (e) => {
    if (authSetupPending()) return;
    const section = e?.detail?.section;
    if (section && section !== "scheduling") return;
    setCaptureDraftJobs([]);
    loadScheduling().catch(err => console.warn("scheduler reload failed", err));
  });

  const refreshPairs = async () => {
    if (_loading || authSetupPending() || !$("#schAdv")) return;
    const before = JSON.stringify(_pairs);
    await fetchPairs();
    if (JSON.stringify(_pairs) === before) return;
    renderJobs();
    renderWorkflows();
    renderEventRules();
  };
  document.addEventListener("cw-settings-pane-changed", (e) => {
    if (String(e?.detail?.pane || "").toLowerCase() !== "scheduling") return;
    refreshPairs().catch(err => console.warn("scheduler pairs refresh failed", err));
  });

  const getPendingCapturePrefills = () => {
    const raw = window.__cwCaptureSchedulerPrefillQueue;
    return Array.isArray(raw) ? raw.filter((row) => row && typeof row === "object") : [];
  };
  const setPendingCapturePrefills = (items) => {
    const queue = Array.isArray(items) ? items.filter((row) => row && typeof row === "object") : [];
    window.__cwCaptureSchedulerPrefillQueue = queue;
  };
  const appendPendingCapturePrefills = (items) => {
    const queue = getPendingCapturePrefills();
    const next = Array.isArray(items) ? items : [items];
    setPendingCapturePrefills(queue.concat(next.filter((row) => row && typeof row === "object")));
  };
  const canApplyCapturePrefills = () => !!$("#schAdv") && _captureProviders.length > 0;
  const getCaptureDraftJobs = () => {
    const raw = window.__cwCaptureSchedulerDraftJobs;
    return Array.isArray(raw) ? raw.filter((row) => row && typeof row === "object").map(normalizeCaptureJob) : [];
  };
  const setCaptureDraftJobs = (items) => {
    window.__cwCaptureSchedulerDraftJobs = (Array.isArray(items) ? items : [])
      .filter((row) => row && typeof row === "object")
      .map(normalizeCaptureJob)
      .filter((row) => !isUntouchedCaptureJob(row));
  };
  const syncCaptureDraftJobs = () => {
    setCaptureDraftJobs(_captureJobs);
  };
  const mergeCaptureJobs = (baseJobs = [], draftJobs = []) => {
    const merged = [];
    [...(Array.isArray(baseJobs) ? baseJobs : []), ...(Array.isArray(draftJobs) ? draftJobs : [])].forEach((job) => {
      const next = normalizeCaptureJob(job);
      if (isUntouchedCaptureJob(next)) return;
      const existingIx = merged.findIndex((row) => row.id === next.id || (!isBlankCaptureJob(next) && sameCaptureJob(row, next)));
      if (existingIx >= 0) merged[existingIx] = { ...merged[existingIx], ...next };
      else merged.push(next);
    });
    return merged;
  };

  const queueCapturePrefill = (payload = {}) => {
    const job = normalizeCaptureJob({
      provider: payload.provider,
      instance: payload.instance || payload.instance_id || payload.profile || "default",
      feature: payload.feature,
      label_template: payload.label_template || payload.labelTemplate || payload.label || "auto-{provider}-{feature}-{date}",
      retention_days: payload.retention_days ?? payload.retentionDays ?? payload.keep_days ?? 0,
      max_captures: payload.max_captures ?? payload.maxCaptures ?? payload.keep_count ?? 0,
      auto_delete_old: payload.auto_delete_old === true || payload.autoDeleteOld === true,
      at: payload.at || null,
      days: Array.isArray(payload.days) ? payload.days : [],
      active: payload.active !== false,
    });
    if (!job.provider || !job.feature) return false;
    if (_captureJobs.some((row) => sameCaptureJob(normalizeCaptureJob(row), job))) {
      syncCaptureDraftJobs();
      renderCaptureJobs();
      return true;
    }
    const blankIx = _captureJobs.findIndex(isUntouchedCaptureJob);
    if (blankIx >= 0) _captureJobs.splice(blankIx, 1);
    _captureJobs.push(job);
    syncCaptureDraftJobs();
    renderCaptureJobs();
    const host = $("#schCaptureJobsBody");
    try { host?.lastElementChild?.scrollIntoView({ behavior: "smooth", block: "nearest" }); } catch {}
    return true;
  };
  const queueCapturePrefills = (payloads = []) => {
    const rows = Array.isArray(payloads) ? payloads : [payloads];
    let added = 0;
    rows.forEach((payload) => {
      if (queueCapturePrefill(payload)) added += 1;
    });
    return added;
  };
  window.prefillCaptureSchedules = (payloads = []) => {
    appendPendingCapturePrefills(payloads);
    if (canApplyCapturePrefills()) {
      const pending = getPendingCapturePrefills();
      setPendingCapturePrefills([]);
      return queueCapturePrefills(pending) > 0;
    }
    return false;
  };
})();
