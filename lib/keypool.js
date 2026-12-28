'use strict';

// مجمّع مفاتيح لكل مزوّد.
// مزوّد واحد بمفتاح واحد = أول ما الحد يخلص، المستخدم بيشوف رسالة خطأ.
// هنا كل مزوّد بيقرا قايمة مفاتيح: KEY_ENV + 'S' (مثال GEMINI_API_KEYS)، سطر لكل مفتاح
// أو مفصولة بفواصل. لو القايمة مش موجودة بنستخدم المفتاح المفرد القديم زي ما هو.
// ملف مفاتيح خارجي (MIKI_KEYS_FILE) بيتقرا كل شوية، فتغييره بيلفّ من غير نشر.

const fs = require('fs');

const FILE_CACHE_MS = 5000;
let fileCache = { at: 0, lines: [] };

// حالة كل مفتاح: كولداون لحد إمتى، وكام مرة نجح وفشل.
const health = new Map(); // key -> { coolUntil, ok, fail, lastStatus, lastAt }

function keyId(providerId, index) {
  return providerId + '#' + index;
}

function readKeysFile() {
  const path = process.env.MIKI_KEYS_FILE;
  if (!path) return [];
  const now = Date.now();
  if (now - fileCache.at < FILE_CACHE_MS) return fileCache.lines;
  try {
    const raw = fs.readFileSync(path, 'utf8');
    // كل سطر: providerId=key — عشان ملف واحد ميخلطش مفاتيح مزوّد على التاني.
    fileCache = {
      at: now,
      lines: String(raw)
        .split(/\r?\n/)
        .map((line) => line.trim())
        .filter((line) => line && !line.startsWith('#') && line.includes('=')),
    };
  } catch (_) {
    fileCache = { at: now, lines: [] };
  }
  return fileCache.lines;
}

function splitList(value) {
  return String(value || '')
    .split(/[\r\n,]+/)
    .map((item) => item.trim())
    .filter(Boolean);
}

// قايمة مفاتيح المزوّد، بالترتيب، من غير تكرار.
function keysFor(provider, env = process.env) {
  if (!provider || !provider.keyEnv) return [];
  const list = [];
  if (provider.keyEnv) {
    // ملف مشترك لكل المفاتيح: سطور بالشكل GEMINI_API_KEYS=... مش مدعومة، بنقرا السطور الخام.
    for (const line of readKeysFile()) {
      const cut = line.indexOf('=');
      const owner = line.slice(0, cut).trim().toLowerCase();
      const value = line.slice(cut + 1).trim();
      if (owner === provider.id || owner === provider.keyEnv.toLowerCase()) list.push(value);
    }
    for (const value of splitList(env[provider.keyEnv + 'S'])) list.push(value);
    for (const value of splitList(env[provider.keyEnv])) list.push(value);
  }
  const seen = new Set();
  const out = [];
  for (const key of list) {
    if (!key || seen.has(key)) continue;
    seen.add(key);
    out.push(key);
  }
  return out;
}

function stateFor(providerId, index) {
  const id = keyId(providerId, index);
  if (!health.has(id)) health.set(id, { coolUntil: 0, ok: 0, fail: 0, lastStatus: 0, lastAt: 0 });
  return health.get(id);
}

function isCooling(providerId, index, now = Date.now()) {
  const state = stateFor(providerId, index);
  return state.coolUntil > now;
}

// كل المفاتيح المتاحة للمزوّد، مع حالة كل واحد.
function keysWithState(provider, env = process.env) {
  const keys = keysFor(provider, env);
  const now = Date.now();
  return keys.map((key, index) => {
    const state = stateFor(provider.id, index);
    return {
      key,
      index,
      cooling: state.coolUntil > now,
      coolUntil: state.coolUntil,
      ok: state.ok,
      fail: state.fail,
      lastStatus: state.lastStatus,
    };
  });
}

// مدة الكولداون حسب نوع الفشل: حد يومي = ساعة، مفتاح غلط = ٦ ساعات، خطأ مؤقت = دقيقة.
function cooldownFor(status) {
  if (status === 429) return 60 * 60 * 1000;
  if (status === 401 || status === 403) return 6 * 60 * 60 * 1000;
  if (status === 400) return 30 * 60 * 1000;
  if (status >= 500 || status === 0) return 60 * 1000;
  return 0;
}

function markResult(providerId, index, { status = 0, ok = false } = {}) {
  const state = stateFor(providerId, index);
  state.lastAt = Date.now();
  state.lastStatus = status;
  if (ok) {
    state.ok += 1;
    state.coolUntil = 0;
    return;
  }
  state.fail += 1;
  const ms = cooldownFor(status);
  if (ms) state.coolUntil = Date.now() + ms;
}

function poolStatus() {
  const out = {};
  for (const [id, state] of health.entries()) {
    out[id] = {
      cooling: state.coolUntil > Date.now(),
      coolForMs: Math.max(0, state.coolUntil - Date.now()),
      ok: state.ok,
      fail: state.fail,
      lastStatus: state.lastStatus,
    };
  }
  return out;
}

// أقرب وقت يرجع فيه أي مفتاح، لعرضه في رسالة واحدة قصيرة.
function nextRecoveryAt(providerId, indexes) {
  let soonest = 0;
  for (const index of indexes) {
    const state = stateFor(providerId, index);
    if (!state.coolUntil) continue;
    if (!soonest || state.coolUntil < soonest) soonest = state.coolUntil;
  }
  return soonest;
}

module.exports = {
  keysFor,
  keysWithState,
  isCooling,
  markResult,
  poolStatus,
  nextRecoveryAt,
  cooldownFor,
  keyId,
};
