'use strict';
// وكيل ميكي على جهازك: بيخلي ميكي يفتح مواقع ويعمل شغل في متصفحك الحقيقي.
// التشغيل مرة واحدة:
//   1) npm i -D playwright && npx playwright install chromium
//   2) node scripts/device-agent.js --token=المفتاح --server=https://miki-arabic.onrender.com
// المفتاح بتجيبه من التطبيق (زرار «اربط جهازي» أو POST /api/device/pair).
// الوكيل بيسحب الأوامر من السيرفر وينفّذها ويرجّع نص الصفحة + صورة.

const { chromium } = require('playwright');

function arg(name, fallback) {
  const hit = process.argv.find((item) => item.startsWith('--' + name + '='));
  return hit ? hit.split('=').slice(1).join('=') : fallback;
}

const TOKEN = arg('token', process.env.MIKI_DEVICE_TOKEN || '');
const SERVER = String(arg('server', process.env.MIKI_SERVER || 'https://miki-arabic.onrender.com')).replace(/\/+$/, '');
const HEADLESS = arg('headless', 'false') === 'true';

if (!TOKEN) {
  console.error('محتاج مفتاح الجهاز: --token=...');
  process.exit(1);
}

(async () => {
  const browser = await chromium.launch({ headless: HEADLESS });
  const context = await browser.newContext({ locale: 'ar-EG' });
  let page = await context.newPage();
  console.log('وكيل ميكي شغال. متصل بـ' + SERVER);

  const post = async (path, body) => {
    const res = await fetch(SERVER + path, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    return res.json().catch(() => ({}));
  };

  for (;;) {
    let payload = null;
    try {
      const res = await fetch(SERVER + '/api/device/next?token=' + encodeURIComponent(TOKEN), { headers: { 'Cache-Control': 'no-store' } });
      if (!res.ok) {
        console.error('السيرفر رفض المفتاح (' + res.status + '). اتأكد من المفتاح.');
        await new Promise((r) => setTimeout(r, 5000));
        continue;
      }
      payload = await res.json();
    } catch (error) {
      console.error('مش قادر أوصل للسيرفر: ' + error.message);
      await new Promise((r) => setTimeout(r, 4000));
      continue;
    }
    const command = payload && payload.command;
    if (!command) continue;
    const out = { token: TOKEN, id: command.id, ok: false, text: '', screenshot: '', url: '', error: '' };
    try {
      if (command.action === 'open') {
        await page.goto(command.url, { waitUntil: 'domcontentloaded', timeout: 45000 });
      } else if (command.action === 'click') {
        await page.click(command.selector, { timeout: 20000 });
        await page.waitForLoadState('domcontentloaded').catch(() => {});
      } else if (command.action === 'type') {
        await page.fill(command.selector, command.text, { timeout: 20000 });
      }
      out.url = page.url();
      out.text = String(await page.evaluate(() => document.body ? document.body.innerText : '')).slice(0, 4000);
      const shot = await page.screenshot({ type: 'jpeg', quality: 60, fullPage: false });
      out.screenshot = shot.toString('base64');
      out.ok = true;
    } catch (error) {
      out.error = String((error && error.message) || error).slice(0, 300);
      try {
        const shot = await page.screenshot({ type: 'jpeg', quality: 60 });
        out.screenshot = shot.toString('base64');
      } catch (_) {}
    }
    await post('/api/device/result', out).catch(() => {});
    console.log('[' + command.action + '] ' + (out.ok ? 'تم' : 'فشل: ' + out.error));
  }
})().catch((error) => {
  console.error('الوكيل وقف: ' + ((error && error.message) || error));
  process.exit(1);
});
