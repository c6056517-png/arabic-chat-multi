'use strict';
// وكيل ميكي على جهازك — من غير أي مكتبات: بيتكلم مع Chrome اللي عندك مباشرة (CDP).
// التشغيل: node scripts/device-agent-cdp.js --token=المفتاح [--server=https://miki-arabic.onrender.com]
// بيشغّل Chrome على منفذ ٩٢٢٢ بمجلد مؤقت خاص بيه (مش بيمسّ بياناتك)، وبعدها ميكي
// يقدر يفتح مواقع، يقرا الصفحة، يكتب، يدوس، وياخد صورة — كله على جهازك.

const { spawn } = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');

function arg(name, fallback) {
  const hit = process.argv.find((item) => item.startsWith('--' + name + '='));
  return hit ? hit.split('=').slice(1).join('=') : fallback;
}

const TOKEN = arg('token', process.env.MIKI_DEVICE_TOKEN || '');
const SERVER = String(arg('server', process.env.MIKI_SERVER || 'https://miki-arabic.onrender.com')).replace(/\/+$/, '');
const PORT = Number(arg('port', '9222'));
const HEADLESS = arg('headless', 'false') === 'true';

if (!TOKEN) {
  console.error('محتاج مفتاح الجهاز: --token=...');
  process.exit(1);
}

function chromePath() {
  const candidates = [
    process.env.CHROME_PATH,
    'C:/Program Files/Google/Chrome/Application/chrome.exe',
    'C:/Program Files (x86)/Google/Chrome/Application/chrome.exe',
    path.join(process.env.LOCALAPPDATA || '', 'Google/Chrome/Application/chrome.exe'),
    '/usr/bin/google-chrome',
    '/usr/bin/google-chrome-stable',
    '/usr/bin/chromium',
    '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
  ].filter(Boolean);
  return candidates.find((item) => { try { return fs.existsSync(item); } catch (_) { return false; } }) || '';
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function ensureChrome() {
  const profile = path.join(os.tmpdir(), 'miki-chrome-profile');
  for (let attempt = 0; attempt < 2; attempt += 1) {
    try {
      const res = await fetch('http://127.0.0.1:' + PORT + '/json/version');
      if (res.ok) return await res.json();
    } catch (_) { /* لسه مفتحش */ }
    if (attempt === 0) {
      const bin = chromePath();
      if (!bin) {
        console.error('مش لاقي Chrome على الجهاز. نصّبه أو حدد مساره بـCHROME_PATH.');
        process.exit(1);
      }
      const args = ['--remote-debugging-port=' + PORT, '--user-data-dir=' + profile, '--no-first-run', '--no-default-browser-check', 'about:blank'];
      if (HEADLESS) args.unshift('--headless=new');
      spawn(bin, args, { detached: true, stdio: 'ignore' }).unref();
      await sleep(2500);
    }
  }
  throw new Error('Chrome مفتحش على المنفذ ' + PORT);
}

class Cdp {
  constructor(url) {
    this.url = url;
    this.id = 0;
    this.pending = new Map();
  }
  async open() {
    this.ws = new WebSocket(this.url);
    await new Promise((resolve, reject) => {
      this.ws.addEventListener('open', resolve, { once: true });
      this.ws.addEventListener('error', () => reject(new Error('مش قادر أتكلم مع Chrome')), { once: true });
    });
    this.ws.addEventListener('message', (event) => {
      let msg = null;
      try { msg = JSON.parse(event.data); } catch (_) { return; }
      if (msg.id && this.pending.has(msg.id)) {
        const waiter = this.pending.get(msg.id);
        this.pending.delete(msg.id);
        if (msg.error) waiter.reject(new Error(msg.error.message || 'CDP error'));
        else waiter.resolve(msg.result);
      }
    });
    return this;
  }
  send(method, params) {
    const id = ++this.id;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify({ id: id, method: method, params: params || {} }));
      setTimeout(() => {
        if (this.pending.has(id)) {
          this.pending.delete(id);
          reject(new Error('CDP timeout: ' + method));
        }
      }, 60000);
    });
  }
  close() { try { this.ws.close(); } catch (_) {} }
}

async function pageSession() {
  // بنستخدم أول صفحة مفتوحة، ولو مفيش بنفتح واحدة.
  let list = await (await fetch('http://127.0.0.1:' + PORT + '/json/list')).json();
  let target = (list || []).find((item) => item.type === 'page');
  if (!target) {
    await fetch('http://127.0.0.1:' + PORT + '/json/new?about:blank');
    await sleep(800);
    list = await (await fetch('http://127.0.0.1:' + PORT + '/json/list')).json();
    target = (list || []).find((item) => item.type === 'page');
  }
  if (!target || !target.webSocketDebuggerUrl) throw new Error('مفيش صفحة في Chrome');
  const cdp = await new Cdp(target.webSocketDebuggerUrl).open();
  await cdp.send('Page.enable').catch(() => {});
  await cdp.send('Runtime.enable').catch(() => {});
  return cdp;
}

async function runCommand(cdp, command) {
  if (command.action === 'open') {
    await cdp.send('Page.navigate', { url: command.url });
    await sleep(2500);
  } else if (command.action === 'click') {
    const js = '(() => { const el = document.querySelector(' + JSON.stringify(command.selector) + '); if (!el) return false; el.click(); return true; })()';
    const out = await cdp.send('Runtime.evaluate', { expression: js, returnByValue: true });
    if (!out || !out.result || out.result.value !== true) throw new Error('مفيش عنصر بالشكل ده في الصفحة');
    await sleep(1500);
  } else if (command.action === 'type') {
    const js = '(() => { const el = document.querySelector(' + JSON.stringify(command.selector) + '); if (!el) return false; el.focus(); el.value = ' + JSON.stringify(command.text) + '; el.dispatchEvent(new Event("input", { bubbles: true })); return true; })()';
    const out = await cdp.send('Runtime.evaluate', { expression: js, returnByValue: true });
    if (!out || !out.result || out.result.value !== true) throw new Error('مفيش خانة بالشكل ده في الصفحة');
  }
  const text = await cdp.send('Runtime.evaluate', { expression: 'document.body ? document.body.innerText : ""', returnByValue: true });
  const url = await cdp.send('Runtime.evaluate', { expression: 'location.href', returnByValue: true });
  const shot = await cdp.send('Page.captureScreenshot', { format: 'jpeg', quality: 60 }).catch(() => null);
  return {
    text: String((text && text.result && text.result.value) || '').slice(0, 4000),
    url: String((url && url.result && url.result.value) || ''),
    screenshot: shot && shot.data ? shot.data : '',
  };
}

(async () => {
  await ensureChrome();
  console.log('Chrome جاهز. وكيل ميكي شغال على ' + SERVER);
  for (;;) {
    let payload = null;
    try {
      const res = await fetch(SERVER + '/api/device/next?token=' + encodeURIComponent(TOKEN), { headers: { 'Cache-Control': 'no-store' } });
      if (!res.ok) {
        console.error('السيرفر رفض المفتاح (' + res.status + ').');
        await sleep(5000);
        continue;
      }
      payload = await res.json();
    } catch (error) {
      console.error('مش قادر أوصل للسيرفر: ' + error.message);
      await sleep(4000);
      continue;
    }
    const command = payload && payload.command;
    if (!command) continue;
    const out = { token: TOKEN, id: command.id, ok: false, text: '', screenshot: '', url: '', error: '' };
    let cdp = null;
    try {
      cdp = await pageSession();
      const result = await runCommand(cdp, command);
      Object.assign(out, result, { ok: true });
    } catch (error) {
      out.error = String((error && error.message) || error).slice(0, 300);
    } finally {
      if (cdp) cdp.close();
    }
    await fetch(SERVER + '/api/device/result', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(out),
    }).catch(() => {});
    console.log('[' + command.action + '] ' + (out.ok ? 'تم' : 'فشل: ' + out.error));
  }
})().catch((error) => {
  console.error('الوكيل وقف: ' + ((error && error.message) || error));
  process.exit(1);
});
