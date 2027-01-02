const I18N = () => globalThis.window?.CW?.I18n || globalThis.window?.__cwI18n;
const T = (key, vars) => I18N()?.t?.(key, vars) ?? key;
const TH = (key, vars) => I18N()?.html?.(key, vars) ?? key;
const JSON_HEADERS = { "Content-Type": "application/json" };
const MIN_PASSWORD_LENGTH = 8;

async function _readJson(res) {
  try {
    return await res.json();
  } catch {
    return null;
  }
}

async function _getJson(url) {
  const res = await fetch(url, { cache: "no-store", credentials: "same-origin" });
  const data = await _readJson(res);
  if (!res.ok) {
    throw new Error((data && (data.error || data.message)) || `HTTP ${res.status}`);
  }
  return data || {};
}

async function _postJson(url, body) {
  const res = await fetch(url, {
    method: "POST",
    headers: JSON_HEADERS,
    credentials: "same-origin",
    cache: "no-store",
    body: JSON.stringify(body || {}),
  });
  const data = await _readJson(res);
  if (["setup_code_required", "setup_code_invalid"].includes(data?.code)) throw new Error(T("auth.setup.codeWrong"));
  if (!res.ok || (data && data.ok === false)) {
    throw new Error((data && (data.error || data.message)) || `HTTP ${res.status}`);
  }
  return data || {};
}

function _markAuthSetupPending(flag) {
  try {
    window.__cwAuthSetupPending = !!flag;
    window.dispatchEvent(new CustomEvent("cw-auth-setup-pending", { detail: { pending: !!flag } }));
  } catch {}
}

export function escapeHtml(s) {
  return String(s || "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

export async function fetchAppAuthStatus() {
  try {
    return await _getJson("/api/app-auth/status");
  } catch {
    return {};
  }
}

export function hasEnabledAppAuth(status) {
  return !!(status && status.enabled && status.configured);
}

export function syncAppAuthState(root, state) {
  if (!root || !state) return state;
  const codeEl = root.querySelector('[data-field="setupCode"]');
  const usernameEl = root.querySelector('[data-field="username"]');
  const passwordEl = root.querySelector('[data-field="password"]');
  const password2El = root.querySelector('[data-field="password2"]');
  if (codeEl) state.setupCode = codeEl.value;
  if (usernameEl) state.username = usernameEl.value;
  if (passwordEl) state.password = passwordEl.value;
  if (password2El) state.password2 = password2El.value;
  return state;
}

export function validateAppAuthState(state) {
  if (state?.needsCode !== false && !String(state?.setupCode || "").trim()) return T("auth.setup.codeRequired");
  if (!String(state?.username || "").trim()) return T("auth.setup.usernameRequired");
  if (!String(state?.password || "")) return T("auth.setup.passwordRequired");
  if (String(state?.password || "").length < MIN_PASSWORD_LENGTH) return T("auth.setup.minLength", {count: MIN_PASSWORD_LENGTH});
  if (state?.password !== state?.password2) return T("auth.setup.mismatch");
  return "";
}

function _liveAppAuthError(state) {
  const password = String(state?.password || "");
  const password2 = String(state?.password2 || "");
  if (!password && !password2) return "";
  if (!password && password2) return T("auth.setup.passwordRequired");
  if (password.length < MIN_PASSWORD_LENGTH) return T("auth.setup.minLength", {count: MIN_PASSWORD_LENGTH});
  if (password2 && password !== password2) return T("auth.setup.mismatch");
  return "";
}

export function wireLiveAppAuthValidation(root, state, errorId = "", saveBtn = null) {
  if (!root || !state) return;
  const errEl = errorId ? root.querySelector(`#${errorId}`) : root.querySelector(".err");
  const update = () => {
    syncAppAuthState(root, state);
    const next = _liveAppAuthError(state);
    state.error = next;
    if (saveBtn) saveBtn.disabled = !!state.saving || !!validateAppAuthState(state);
    if (!errEl) return;
    errEl.textContent = next;
    errEl.classList.toggle("show", !!next);
  };

  for (const sel of ['[data-field="setupCode"]', '[data-field="username"]', '[data-field="password"]', '[data-field="password2"]']) {
    const el = root.querySelector(sel);
    if (!el || el.dataset.liveAuthWired === "1") continue;
    el.addEventListener("input", update);
    el.dataset.liveAuthWired = "1";
  }
  update();
}

export function setModalShellInline(shell) {
  if (!shell) return;
  shell.style.width = "auto";
  shell.style.maxWidth = "none";
  shell.style.height = "auto";
  shell.style.maxHeight = "none";
  shell.style.display = "inline-block";
}

export function setModalDismissible(flag) {
  try { window.cxSetModalDismissible?.(flag !== false); } catch {}
}

export function renderAppAuthFields({
  idPrefix,
  state,
  errorId = "",
  wrap = true,
}) {
  const errCls = state?.error ? "err show" : "err";
  const errAttr = errorId ? ` id="${escapeHtml(errorId)}"` : "";
  const codeField = state?.needsCode === false ? "" : `
      <div class="field full">
        <label for="${escapeHtml(idPrefix)}-code">${TH("auth.setup.code")}</label>
        <input id="${escapeHtml(idPrefix)}-code" data-field="setupCode" type="text" autocomplete="off" autocapitalize="characters" spellcheck="false" maxlength="32" value="${escapeHtml(state?.setupCode)}">
        <div class="subtxt">${TH("auth.setup.codeWhere")}</div>
      </div>`;
  const body = `
    <form class="authGrid" autocomplete="off" onsubmit="return false">
      ${codeField}
      <div class="field full">
        <label for="${escapeHtml(idPrefix)}-user">${TH("auth.login.username")}</label>
        <input id="${escapeHtml(idPrefix)}-user" data-field="username" type="text" autocomplete="username" placeholder="admin" value="${escapeHtml(state?.username)}">
      </div>
      <div class="field">
        <label for="${escapeHtml(idPrefix)}-pass">${TH("auth.login.password")}</label>
        <input id="${escapeHtml(idPrefix)}-pass" data-field="password" type="password" autocomplete="new-password" placeholder="${TH("auth.setup.enterPassword")}" value="${escapeHtml(state?.password)}">
        <div class="subtxt">${TH("auth.setup.minimum", {count: MIN_PASSWORD_LENGTH})}</div>
      </div>
      <div class="field">
        <label for="${escapeHtml(idPrefix)}-pass2">${TH("auth.setup.confirm")}</label>
        <input id="${escapeHtml(idPrefix)}-pass2" data-field="password2" type="password" autocomplete="new-password" placeholder="${TH("auth.setup.repeat")}" value="${escapeHtml(state?.password2)}">
      </div>
    </form>
    <div class="${errCls}"${errAttr}>${escapeHtml(state?.error)}</div>
  `;
  if (wrap === false) return body;
  return `
    <div class="authPanel">
      <div class="authCard">${body}</div>
    </div>
  `;
}

export async function saveRequiredAppAuth({ setupCode, needsCode = true, username, password, keepPending = false }) {
  const code = String(setupCode || "").trim();
  const user = String(username || "").trim();
  if (needsCode && !code) throw new Error(T("auth.setup.codeRequired"));
  const pass = String(password || "");
  if (!user) throw new Error(T("auth.setup.usernameRequired"));
  if (!pass) throw new Error(T("auth.setup.passwordRequired"));
  if (pass.length < MIN_PASSWORD_LENGTH) throw new Error(T("auth.setup.minLength", {count: MIN_PASSWORD_LENGTH}));

  const data = await _postJson("/api/app-auth/credentials", {
    enabled: true,
    setup_code: code,
    username: user,
    password: pass,
  });
  _markAuthSetupPending(keepPending);
  try { window.dispatchEvent(new Event("auth-changed")); } catch {}
  return data;
}
