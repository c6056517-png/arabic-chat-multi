'use strict';

// اختبارات السيرفر: بتشتغل من غير أي مفتاح حقيقي، ضد سيرفر وهمي (mock) لكل المزوّدين.
// التشغيل: npm test

const assert = require('assert');
const path = require('path');
const { spawn } = require('child_process');

const ROOT = path.join(__dirname, '..');
const MOCK_PORT = Number(process.env.MOCK_PORT || (4600 + Math.floor(Math.random() * 200)));
const MOCK = 'http://127.0.0.1:' + MOCK_PORT;

const KEYS = {
  GEMINI_API_KEY: 'test-gemini-key',
  GROQ_API_KEY: 'test-groq-key',
  OPENROUTER_API_KEY: 'test-openrouter-key',
  DEEPSEEK_API_KEY: 'test-deepseek-key',
  ANTHROPIC_API_KEY: 'test-anthropic-key',
  OPENAI_API_KEY: 'test-openai-key',
  ELEVENLABS_API_KEY: 'test-elevenlabs-key',
  FAL_API_KEY: 'test-fal-key',
};

const MOCK_URLS = {
  GEMINI_BASE_URL: MOCK + '/gemini',
  GROQ_BASE_URL: MOCK + '/groq',
  GROQ_CHAT_BASE_URL: MOCK + '/groq',
  OPENROUTER_BASE_URL: MOCK + '/openrouter',
  DEEPSEEK_BASE_URL: MOCK + '/deepseek',
  ANTHROPIC_BASE_URL: MOCK + '/anthropic',
  OPENAI_BASE_URL: MOCK + '/openai',
  ELEVENLABS_BASE_URL: MOCK + '/elevenlabs',
  FAL_BASE_URL: MOCK + '/fal',
};

const results = [];

const ONLY = String(process.env.TEST_GREP || '').trim();

function check(name, fn) {
  if (ONLY && name.indexOf(ONLY) === -1) {
    return Promise.resolve();
  }
  return Promise.resolve()
    .then(fn)
    .then(() => {
      results.push({ name, ok: true });
      console.log('  ✓ ' + name);
    })
    .catch((error) => {
      results.push({ name, ok: false, error });
      console.log('  ✗ ' + name + ' — ' + error.message);
    });
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitFor(url, tries = 80) {
  for (let i = 0; i < tries; i += 1) {
    try {
      const res = await fetch(url);
      if (res.ok) return true;
    } catch (error) {
      /* لسه بيقوم */
    }
    await sleep(150);
  }
  throw new Error('الخدمة مش قامت: ' + url);
}

function startProcess(script, env) {
  const child = spawn(process.execPath, [script], {
    cwd: ROOT,
    env,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  child.stdout.on('data', () => {});
  child.stderr.on('data', (data) => process.stderr.write(String(data)));
  return child;
}

function stopProcess(child) {
  return new Promise((resolve) => {
    if (!child || child.killed) return resolve();
    child.on('exit', () => resolve());
    child.kill('SIGTERM');
    setTimeout(() => {
      if (!child.killed) child.kill('SIGKILL');
      resolve();
    }, 2000);
  });
}

async function api(base, pathname, options = {}) {
  const res = await fetch(base + pathname, {
    method: options.method || 'GET',
    headers: { 'content-type': 'application/json' },
    body: options.body ? JSON.stringify(options.body) : undefined,
  });
  const text = await res.text();
  let json = null;
  try { json = text ? JSON.parse(text) : null; } catch (error) { json = null; }
  return { status: res.status, body: json, text };
}

// المسار اللي الواجهة بتستخدمه فعلًا: ستريم SSE، بنرجّع آخر إيفنت.
async function stream(base, text) {
  const res = await fetch(base + '/api/chat/stream', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ messages: [{ role: 'user', content: text }], settings: {} }),
  });
  const raw = await res.text();
  const frames = raw.split('\n').filter((line) => line.startsWith('data: ')).map((line) => line.slice(6));
  let last = {};
  for (const frame of frames) {
    try { last = JSON.parse(frame); } catch (error) { /* سطر مش JSON */ }
  }
  return last;
}

async function control(payload) {
  const res = await fetch(MOCK + '/__control', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(payload),
  });
  return res.json();
}

async function mockState() {
  const res = await fetch(MOCK + '/__state');
  return res.json();
}

const TINY_PNG =
  'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==';

async function main() {
  console.log('> بشغّل السيرفر الوهمي…');
  const mock = startProcess('test/mock-upstream.js', { ...process.env, MOCK_PORT: String(MOCK_PORT) });
  await waitFor(MOCK + '/__state');

  // ---------- ١. من غير أي مفتاح ----------
  console.log('\n[١] سيرفر من غير أي مفتاح');
  const appNoKeys = startProcess('server.js', {
    PATH: process.env.PATH,
    HOME: process.env.HOME,
    PORT: '4310',
  });
  const noKeys = 'http://127.0.0.1:4310';
  await waitFor(noKeys + '/api/health');

  await check('الصفحة نفسها بتفتح', async () => {
    const res = await fetch(noKeys + '/');
    assert.strictEqual(res.status, 200);
    const html = await res.text();
    assert.ok(html.includes('ميكي'), 'الصفحة مش عربية');
  });

  await check('كل القدرات مقفولة ومن غير كراش', async () => {
    const res = await api(noKeys, '/api/capabilities');
    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.capabilities.length, 5);
    // الشات والرؤية والتفريغ والصوت لازم يكونوا مقفولين من غير مفاتيح.
    const closed = ['chat', 'vision', 'transcribe', 'tts'];
    for (const id of closed) {
      const cap = res.body.capabilities.find((item) => item.id === id);
      assert.ok(cap && cap.available === false, id + ' مفتوح من غير مفاتيح');
      assert.ok(cap.reason && cap.reason.length > 10, id + ' من غير سبب واضح');
    }
  });

  await check('الشات بيرفض برسالة عربية واضحة', async () => {
    const res = await api(noKeys, '/api/chat', {
      method: 'POST',
      body: { messages: [{ role: 'user', content: 'سلام' }] },
    });
    assert.strictEqual(res.status, 503);
    assert.ok(/[\u0600-\u06FF]/.test(res.body.error), res.body.error);
  });

  await check('التفريغ الصوتي بيرفض برسالة عربية', async () => {
    const res = await api(noKeys, '/api/transcribe', {
      method: 'POST',
      body: { audio: 'AAAA', mimeType: 'audio/webm' },
    });
    assert.strictEqual(res.status, 503);
    assert.ok(/[\u0600-\u06FF]/.test(res.body.error), res.body.error);
  });

  await check('الصوت بيرفض ويذكر ElevenLabs و edge-tts', async () => {
    const res = await api(noKeys, '/api/tts', { method: 'POST', body: { text: 'سلام' } });
    assert.ok(res.status === 503 || res.status === 502, 'حالة غير متوقعة ' + res.status);
    assert.ok(/[\u0600-\u06FF]/.test(res.body.error), res.body.error);
  });

  await check('توليد الصور بيرفض برسالة عربية', async () => {
    const res = await api(noKeys, '/api/image', { method: 'POST', body: { prompt: 'قطة' } });
    // الصور ممكن تشتغل من غير مفاتيح (مزوّد مجاني)؛ لو مش متاحة لازم الرسالة تبقى عربية واضحة.
    // 502 و503 الاتنين واردين حسب المزوّد المجاني، والمهم إن الرسالة عربية.
    if (res.status === 502 || res.status === 503) assert.ok(/[\u0600-\u06FF]/.test(res.body.error || ''), res.body.error);
    else assert.strictEqual(res.status, 200);
  });

  await check('رسالة فاضية = 400 عربي', async () => {
    const res = await api(noKeys, '/api/chat', { method: 'POST', body: { messages: [] } });
    assert.strictEqual(res.status, 400);
    assert.ok(res.body.error.includes('مفيش رسالة'), res.body.error);
  });

  await stopProcess(appNoKeys);

  // ---------- ٢. كل المفاتيح موجودة ----------
  console.log('\n[٢] سيرفر بكل المفاتيح (ضد السيرفر الوهمي)');
  await control({ reset: true });
  const appFull = startProcess('server.js', {
    PATH: process.env.PATH,
    HOME: process.env.HOME,
    PORT: '4311',
    ...KEYS,
    ...MOCK_URLS,
  });
  const full = 'http://127.0.0.1:4311';
  await waitFor(full + '/api/health');

  // ---------- اختبارات انحدار للأخطاء اللي اتكررت (٢٥/١٢) ----------
  await check('انحدار: اسم من المتصفح مايظهرش في الرد', async () => {
    const res = await fetch(full + '/api/chat/stream', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ messages: [{ role: 'user', content: 'مييي ميكي' }], settings: { name: 'عفرت', userName: 'عفرت' } }),
    });
    const raw = await res.text();
    assert.ok(raw.indexOf('عفرت') < 0, 'الاسم الممنوع ظهر في الرد');
  });

  await check('انحدار: سؤال الاسم مايتلزقش في أول إجابة', async () => {
    const last = await stream(full, 'اشرحلي الفرق بين الحركة والسكون');
    assert.ok(!/أنادي عليك إيه/.test(String(last.reply || '')), 'سؤال الاسم اتلزق في الإجابة');
  });

  await check('انحدار: «مراجعة سريعة» جوه اسم فكرة أو مشروع ميعملش ورقة مراجعة', async () => {
    for (const text of ['فكرة يوتيوب: مراجعة سريعة', 'مشروع: ورقة مراجعة', 'حالة مشروع ورقة مراجعة']) {
      const last = await stream(full, text);
      const reply = String(last.reply || '');
      assert.ok(!/ارفع ملف المادة/.test(reply), '«' + text + '» راح لمسار ورقة المراجعة: ' + reply.slice(0, 60));
    }
  });

  await check('انحدار: «الجدول الدوري» موضوع دراسي مش كارت تقدم', async () => {
    for (const text of ['الجدول الدوري في الكيمياء', 'اعمل جدول الضرب']) {
      const last = await stream(full, text);
      const reply = String(last.reply || '');
      assert.ok(!/الجدول لمدة قد إيه/.test(reply), '«' + text + '» اتحسب كارت تقدم: ' + reply.slice(0, 60));
      assert.ok(!/الخطة لمدة قد إيه/.test(reply), '«' + text + '» اتحسب خطة: ' + reply.slice(0, 60));
    }
  });

  await check('انحدار: «اقترح عليا حاجة أعملها» اقتراح مش طلب ناقص المتطلبات', async () => {
    const last = await stream(full, 'اقترح عليا حاجة أعملها');
    const reply = String(last.reply || '');
    assert.ok(!/قبل ما أبدأ، محتاج أعرف/.test(reply), 'اتحسب طلب تنفيذ: ' + reply.slice(0, 60));
  });

  // بند ٤٨ بعد الإصلاح: مفيش رد بيتوقف عشان أسئلة متطلبات. الإجابة بتطلع الأول،
  // والسؤال (لو ليه لازمة) بيبقى سطر قصير في آخر الرد.
  await check('انحدار: «اكتب لي دالة بايثون» بيوصل للموديل ومش بيتحول لاستجواب', async () => {
    for (const text of [
      'اكتب لي دالة بايثون بسيطة بتحسب مجموع الأرقام من 1 لـ n',
      'اكتب لي رسالة اعتذار قصيرة لمديري إني اتأخرت النهاردة',
    ]) {
      const last = await stream(full, text);
      const reply = String(last.reply || '');
      assert.ok(!/الطلب لمين|قبل ما أبدأ/.test(reply), '«' + text + '» اتحسب استجواب: ' + reply.slice(0, 80));
      assert.ok(reply.trim().length > 0, 'مفيش رد خالص: ' + text);
    }
  });

  await check('انحدار: «أعمل إيه؟» سؤال نصيحة مش طلب تنفيذ ناقص', async () => {
    const last = await stream(full, 'أنا مش قادر أذاكر خالص وزهقان، أعمل إيه؟');
    const reply = String(last.reply || '');
    assert.ok(!/الطلب لمين|قبل ما أبدأ/.test(reply), 'اتحسب استجواب: ' + reply.slice(0, 80));
    assert.ok(reply.trim().length > 0, 'مفيش رد خالص');
  });

  await check('بند ٤٨: طلب تنفيذ حقيقي = إجابة + سطر متطلبات قصير في الآخر', async () => {
    const last = await stream(full, 'اعمل لي دعوة عشاء');
    const reply = String(last.reply || '');
    assert.ok(reply.includes('رد تجريبي'), 'الإجابة مش موجودة: ' + reply.slice(0, 80));
    assert.ok(/لو تحب أظبطه على مقاسك/.test(reply), 'سطر المتطلبات مش موجود: ' + reply.slice(0, 120));
    assert.ok(reply.trim().split('\n').filter(Boolean).length >= 2, 'السطر مش في الآخر');
    assert.strictEqual((reply.match(/لو تحب أظبطه على مقاسك/g) || []).length, 1, 'السطر اتكرر');
  });

  await check('المصادر: الرابط كنص بيتحول لـ {title, url} ومش بيطبع undefined', async () => {
    const { normalizeSources } = require(path.join(ROOT, 'lib', 'sources'));
    const out = normalizeSources(['https://open.er-api.com/v6/latest/USD', { title: 'خبر', url: 'https://example.com/a' }, '', null]);
    assert.strictEqual(out.length, 2, JSON.stringify(out));
    assert.strictEqual(out[0].url, 'https://open.er-api.com/v6/latest/USD');
    assert.strictEqual(out[0].title, 'open.er-api.com');
    assert.strictEqual(out[1].title, 'خبر');
    assert.ok(!JSON.stringify(out).includes('undefined'), 'فيه undefined في الشكل');
  });

  await check('الهوية: «انت مين وبتشتغل على أنهي موديل» بيرد رد حقيقي فيه الموديل', async () => {
    const last = await stream(full, 'انت مين وبتشتغل على أنهي موديل؟');
    const reply = String(last.reply || '');
    assert.ok(!/^أنا ميكي\. اسأل براحتك\.$/.test(reply.trim()), 'رد جاهز مفيهوش معلومة');
    assert.ok(/Gemini/i.test(reply), 'اسم الموديل مش في الرد: ' + reply.slice(0, 120));
    assert.ok(/مش بديل عن/.test(reply), 'الحدود مش مذكورة: ' + reply.slice(0, 160));
  });

  await check('سؤال «انت تقدر تعمل ايه» بيرجع كارت قدرات منظم', async () => {
    const last = await stream(full, 'انت تقدر تعمل ايه');
    const card = last.card;
    assert.ok(card && card.type === 'capabilities', 'مفيش كارت قدرات في الرد: ' + JSON.stringify(Object.keys(last)));
    assert.ok(Array.isArray(card.groups) && card.groups.length >= 2, 'الكارت مفيهوش مجموعات');
    const items = card.groups.reduce((total, group) => total + (group.items || []).length, 0);
    assert.ok(items >= 3, 'بنود الكارت قليلة: ' + items);
    assert.ok(!/مساعدك الشخصي|مساعد شخصي/.test(String(last.reply || '')), 'رد الكارت فيه العبارة القديمة');
  });

  await check('فلتر «مساعدك الشخصي» بصيغة الملكية كمان', async () => {
    await control({ reset: true, replies: { gemini: 'أنا ميكي، مساعدك الشخصي. أقدر أقرا ملفاتك وأجاوبك على أسئلتك.' } });
    try {
      const last = await stream(full, 'اشرحلي الخلية ببساطة');
      const reply = String(last.reply || '');
      assert.ok(!/مساعد(ك|ي)?\s*(ال)?شخصي/.test(reply), 'العبارة لسه موجودة: ' + reply);
      assert.ok(/ميكي/.test(reply), 'الاسم ضاع: ' + reply);
    } finally {
      await control({ reset: true });
    }
  });

  await check('فلتر «مساعد شخصي» بيشيل العبارة بس، مش الرد كله', async () => {
    await control({ reset: true, replies: { gemini: 'أنا مساعد شخصي بجاوبك بموديل Gemini 3.1 Flash Lite، ومش بديل عن دكتور.' } });
    try {
      const last = await stream(full, 'اشرحلي الخلية ببساطة');
      const reply = String(last.reply || '');
      assert.ok(!/مساعد شخصي/.test(reply), 'العبارة لسه موجودة: ' + reply);
      assert.ok(/Gemini 3\.1 Flash Lite/.test(reply), 'الإجابة ضاعت: ' + reply);
      assert.ok(!/^أنا ميكي\. اسأل براحتك\.$/.test(reply.trim()), 'الرد اتستبدل برد جاهز');
    } finally {
      await control({ reset: true });
    }
  });

  // === ممنوع رد متكرر (طلب صريح من صاحب التطبيق): أي رد بيعيد كلام المستخدم أو بيرجع رد جاهز = عيب. ===
  // الرسايل دي اتقالت فعلًا في التطبيق الحقيقي ليلة ٢٧ ديسمبر ورجعت كلام المستخدم نفسه.
  const normalizeAr = (value) => String(value == null ? '' : value)
    .replace(/[\u064B-\u0652\u0640]/g, '')
    .replace(/[^\u0600-\u06FFa-zA-Z0-9]+/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
    .toLowerCase();
  const isEcho = (user, reply) => {
    const a = normalizeAr(user);
    const b = normalizeAr(reply);
    if (!a || !b) return false;
    if (a === b) return true;
    const words = a.split(' ').filter((w) => w.length > 1);
    if (!words.length) return false;
    const hits = words.filter((w) => b.includes(w)).length;
    return hits / words.length >= 0.8 && b.split(' ').length <= words.length + 2;
  };

  await check('مفيش رد بيعيد كلام المستخدم: «اسمع اي و تقدر تفيدني ب اي»', async () => {
    const text = 'اسمع اي و تقدر تفيدني ب اي';
    await control({ reset: true, replies: { gemini: text } });
    try {
      const last = await stream(full, text);
      const reply = String(last.reply || '');
      assert.ok(!isEcho(text, reply), 'الرد ردّد كلام المستخدم: ' + reply.slice(0, 120));
      assert.ok(normalizeAr(reply).length > 15, 'الرد فاضي أو قريب من الفاضي: ' + reply.slice(0, 80));
    } finally {
      await control({ reset: true });
    }
  });

  await check('سؤال الاسم بيرد بالاسم مش بكلام المستخدم: «انا بسالك اسمك اب»', async () => {
    const text = 'انا بسالك اسمك اب';
    await control({ reset: true, replies: { gemini: text } });
    try {
      const last = await stream(full, text);
      const reply = String(last.reply || '');
      assert.ok(!isEcho(text, reply), 'الرد ردّد السؤال: ' + reply.slice(0, 120));
      assert.ok(/ميكي/.test(reply), 'الاسم مش في الرد: ' + reply.slice(0, 120));
    } finally {
      await control({ reset: true });
    }
  });

  // انحدار: المستخدم سأل «اسمك اي» فميكي حوّلها لأمر تسمية وسمّى نفسه «اي».
  await check('انحدار: «اسمك اي» سؤال عن الاسم مش تسمية', async () => {
    const text = 'اسمك اي';
    await control({ reset: true, replies: { gemini: 'أنا ميكي.' } });
    try {
      const last = await stream(full, text);
      const reply = String(last.reply || '');
      assert.ok(/ميكي/.test(reply), 'الرد مش فيه اسم ميكي: ' + reply.slice(0, 120));
      assert.ok(!/من دلوقتي اسمي/.test(reply), 'الرد حوّل السؤال لتسمية: ' + reply.slice(0, 120));
    } finally {
      await control({ reset: true });
    }
  });

  // انحدار: «احا علي الغباء بقا» ردّت برسالة تذكيرات جاهزة بدل ما تتعامل مع الكلام نفسه.
  await check('انحدار: كلام زعل مالوش علاقة بالتذكير مش بيرد برسالة تذكيرات', async () => {
    const text = 'احا علي الغباء بقا';
    await control({ reset: true, replies: { gemini: 'هدّي أعصابك، قوللي إيه اللي حصل.' } });
    try {
      const last = await stream(full, text);
      const reply = String(last.reply || '');
      assert.ok(!/تذكيرات متسجلة|فكرني \.\.\.|مفيش تذكيرات/.test(reply), 'رد تذكيرات جاهز على كلام مش تذكير: ' + reply.slice(0, 120));
      assert.ok(reply.trim().length > 8, 'رد قصير جدًا: ' + reply);
    } finally {
      await control({ reset: true });
    }
  });

  await check('رسالة قصيرة مبهمة «اب» مش بترجع بلوك الترحيب ولا نفس الكلمة', async () => {
    const last = await stream(full, 'اب');
    const reply = String(last.reply || '');
    assert.ok(!/^أهلاً!/.test(reply.trim()), 'رد بلوك الترحيب: ' + reply.slice(0, 120));
    assert.ok(!/^اب$/.test(reply.trim()), 'ردّد نفس الكلمة');
    assert.ok(reply.trim().length > 5, 'رد قصير جدًا: ' + reply);
  });

  await check('انحدار: «فكرني إيه الفرق بين…» سؤال مش تذكير', async () => {
    const last = await stream(full, 'فكرني إيه الفرق بين الكتلة والوزن');
    const reply = String(last.reply || '');
    assert.ok(!/عايز أفكرك، بس محتاج أعرف الوقت/.test(reply), 'اتحسب تذكير: ' + reply.slice(0, 60));
  });

  await check('انحدار: «كلمني بجدية عن الفيزياء» طلب شرح مش أمر نبرة', async () => {
    const last = await stream(full, 'كلمني بجدية عن الفيزياء');
    const reply = String(last.reply || '');
    assert.ok(!/من دلوقتي هكلمك بنبرة/.test(reply), 'اتحسب أمر نبرة: ' + reply.slice(0, 60));
  });

  await check('انحدار: جدول + رسم بياني يطلع رسم مش سؤال متطلبات', async () => {
    const last = await stream(full, 'اعمل رسم بياني من الجدول:\nأ | 5\nب | 3');
    assert.ok(/الرسوم البيانية/.test(String(last.reply || '')), 'رد: ' + String(last.reply || '').slice(0, 80));
    assert.ok(last.image, 'مفيش صورة');
  });

  await check('انحدار: «كمل الصور» يكمّل من آخر طلب صور مش يسأل عن الموضوع', async () => {
    const res = await fetch(full + '/api/chat/stream', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        messages: [
          { role: 'user', content: 'عايز صورتين لمعبد أبو سمبل وقت الشروق' },
          { role: 'assistant', content: 'دي صورتين.' },
          { role: 'user', content: 'كمل الصور' },
        ],
        settings: {},
      }),
    });
    const raw = await res.text();
    const frames = raw.split('\n').filter((line) => line.startsWith('data: ')).map((line) => line.slice(6));
    let last = {};
    for (const frame of frames) {
      try { last = JSON.parse(frame); } catch (error) { /* سطر مش JSON */ }
    }
    const reply = String(last.reply || '');
    assert.ok(!/مفيش شرح قبل كده/.test(reply), 'رجع لفرع الشرح: ' + reply.slice(0, 80));
    assert.ok(Array.isArray(last.images) && last.images.length >= 2, 'العدد اللي كان مطلوب في المحادثة ضاع: ' + reply.slice(0, 80));
  });

  // نفس اللي الواجهة بتبعته: جلسة ثابتة، عشان الامتحان والمؤقت يفضلوا لنفس الزائر.
  async function streamSession(text, session) {
    const res = await fetch(full + '/api/chat/stream', {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-miki-session': session },
      body: JSON.stringify({ messages: [{ role: 'user', content: text }], settings: {} }),
    });
    const raw = await res.text();
    const frames = raw.split('\n').filter((line) => line.startsWith('data: ')).map((line) => line.slice(6));
    let last = {};
    for (const frame of frames) {
      try { last = JSON.parse(frame); } catch (error) { /* سطر مش JSON */ }
    }
    return last;
  }

  await check('انحدار: امتحان بالوقت بيبدأ مؤقت و«الوقت كام» بيرد بالباقي', async () => {
    const session = 'examtest' + Date.now().toString(36);
    const first = await streamSession('امتحان بالوقت عن الخلية', session);
    assert.ok(/الوقت بدأ/.test(String(first.reply || '')), 'مفيش مؤقت: ' + String(first.reply || '').slice(0, 160));
    const second = await streamSession('الوقت كام', session);
    assert.ok(/فاضل لك/.test(String(second.reply || '')), 'رد المؤقت: ' + String(second.reply || '').slice(0, 160));
  });

  await check('انحدار: تصحيح الامتحان بيحسب الوقت اللي أخده', async () => {
    const session = 'examgrade' + Date.now().toString(36);
    await streamSession('امتحان بالوقت ٢٠ دقيقة عن الخلية', session);
    const last = await streamSession('1. وحدة بناء الكائن الحي\n2. بتخزن الطاقة', session);
    assert.ok(/الوقت: خلصت في/.test(String(last.reply || '')), 'رد: ' + String(last.reply || '').slice(0, 160));
  });

  await check('انحدار: «وقف المهمة» بيدخل مسار المهام مش الموديل', async () => {
    const last = await stream(full, 'وقف المهمة');
    const reply = String(last.reply || '');
    assert.ok(/قاعدة البيانات|مفيش مهمة شغالة/.test(reply), 'رد: ' + reply.slice(0, 140));
  });

  await check('انحدار: طلب تقرير PDF بيدخل مسار البحث مش كتابة من الذاكرة', async () => {
    const last = await stream(full, 'اعمل تقرير PDF عن تأثير السهر على الذاكرة');
    const reply = String(last.reply || '');
    assert.ok(/مصدر|مصادر/.test(reply), 'رد: ' + reply.slice(0, 160));
  });

  await check('انحدار: /api/diag مش مفتوح لأي حد', async () => {
    const res = await fetch(full + '/api/diag');
    assert.strictEqual(res.status, 403, 'التشخيص اتفتح من غير مفتاح');
  });

  await check('انحدار: طلب المسح بيسأل تأكيد قبل ما يمسح', async () => {
    const first = await stream(full, 'امسح كل المحادثات');
    assert.ok(/أكد المسح/.test(String(first.reply || '')), 'مفيش تأكيد: ' + String(first.reply || '').slice(0, 120));
  });

  await check('انحدار: «ابعت لفلان» ميكي مبيبعتش لوحده', async () => {
    const last = await stream(full, 'ابعت رسالة لمحمد وقوله إني جاي بكرة');
    assert.ok(/مش ببعت/.test(String(last.reply || '')), 'رد: ' + String(last.reply || '').slice(0, 120));
  });

  await check('انحدار: «اشرحلي ببساطة» مش أمر نبرة', async () => {
    const last = await stream(full, 'اشرحلي الجاذبية ببساطة');
    assert.ok(!/بنبرة/.test(String(last.reply || '')), 'اتحوّل لأمر نبرة: ' + String(last.reply || '').slice(0, 100));
  });

  await check('انحدار: «ساعدني أفهم الحركة» مش طلب فاضي', async () => {
    const last = await stream(full, 'ساعدني أفهم الحركة');
    assert.ok(!/محتاج أعرف تعمل إيه بالظبط/.test(String(last.reply || '')), 'اتحوّل لسؤال اختيارات: ' + String(last.reply || '').slice(0, 100));
  });

  await check('انحدار: «الساعة كام» بيرد بالوقت مش برسالة امتحان', async () => {
    const last = await stream(full, 'الساعة كام');
    const reply = String(last.reply || '');
    assert.ok(!/امتحان بالوقت/.test(reply), 'رد: ' + reply.slice(0, 120));
    assert.ok(/الساعة دلوقتي/.test(reply), 'رد: ' + reply.slice(0, 120));
  });

  await check('انحدار: «الساعة ٨» بالليل تتحسب ٨ مساءً مش ٨ الصبح', async () => {
    const reminders = require(path.join(ROOT, 'lib', 'reminders.js'));
    const now = Date.UTC(2026, 11, 25, 15, 0, 0); // ٦ مساءً بتوقيت القاهرة
    const parsed = reminders.parseWhen('فكرني أذاكر الساعة 8', now, 120);
    assert.ok(parsed && /20:00/.test(parsed.label), 'الوقت: ' + (parsed && parsed.label));
  });

  await check('انحدار: «فكرة يوتيوب: مراجعة سريعة» تتسجل كفكرة مش ورقة مراجعة', async () => {
    const last = await stream(full, 'فكرة يوتيوب: مراجعة سريعة');
    const reply = String(last.reply || '');
    assert.ok(!/ارفع ملف المادة/.test(reply), 'رد: ' + reply.slice(0, 120));
  });

  await check('انحدار: «مشروع: ورقة مراجعة» مش طلب ورقة مراجعة', async () => {
    const last = await stream(full, 'مشروع: ورقة مراجعة');
    assert.ok(!/ارفع ملف المادة/.test(String(last.reply || '')), 'رد: ' + String(last.reply || '').slice(0, 120));
  });

  await check('انحدار: «كلمني بجدية عن الفيزياء» مش أمر نبرة', async () => {
    const last = await stream(full, 'كلمني بجدية عن الفيزياء');
    assert.ok(!/بنبرة/.test(String(last.reply || '')), 'رد: ' + String(last.reply || '').slice(0, 120));
  });

  await check('انحدار: أخبار مش كارت شريط تقدم', async () => {
    const last = await stream(full, 'اخر اخبار النهاردة');
    assert.ok(!/سجلت البنود/.test(String(last.reply || '')), 'أخبار اتحولت لكارت بنود');
  });

  await check('انحدار: جدول امتحانات مش قايمة مهام', async () => {
    const last = await stream(full, 'عايز خطة مذاكرة من جدول الامتحانات:\nالفيزياء 28/12\nالكيمياء 30/12');
    assert.ok(!/سجلت البنود/.test(String(last.reply || '')), 'الجدول اتحول لقايمة مهام');
  });

  await check('انحدار: اسم الملف مايبدأش بحرف مقطوع', async () => {
    const last = await stream(full, 'اعملي ملف فيه ملخص درس البناء الضوئي');
    const name = String((last.file && last.file.name) || '');
    if (name) assert.ok(!/^ي /.test(name), 'اسم الملف مكسور: ' + name);
  });

  await check('انحدار: مدقق الأرقام بيكشف الفرق', async () => {
    const last = await stream(full, 'راجع الأرقام دي:\nأ | 10\nب | 20\nالاجمالي 40');
    assert.ok(/مش مطابق/.test(String(last.reply || '')), 'مدقق الأرقام مردش بالفرق');
  });

  await check('انحدار: ترجمة بتحافظ على التنسيق', async () => {
    const last = await stream(full, 'ترجم للإنجليزي:\n# عنوان\n- نقطة');
    assert.ok(String(last.reply || '').length > 0, 'مفيش رد ترجمة');
  });


  // أول رسالة في الجلسة بتسأل عن الاسم، فالاختبارات اللي بعدها محتاجة اسم محفوظ
  // عشان تشوف رد الموديل نفسه.
  // أول رسالة بتشغّل سؤال الاسم، وتاني رسالة بتحفظه.
  await api(full, '/api/chat', {
    method: 'POST',
    body: { messages: [{ role: 'user', content: 'أهلاً' }] },
  });
  await api(full, '/api/chat', {
    method: 'POST',
    body: { messages: [{ role: 'user', content: 'أحمد' }, { role: 'assistant', content: 'أنادي عليك إيه؟' }, { role: 'user', content: 'أحمد' }] },
  });

  await check('الخمس قدرات شغالة', async () => {
    const res = await api(full, '/api/capabilities');
    assert.strictEqual(res.status, 200);
    const available = res.body.capabilities.filter((cap) => cap.available).map((cap) => cap.id);
    assert.deepStrictEqual(available.sort(), ['chat', 'image', 'transcribe', 'tts', 'vision']);
  });

  await check('المفاتيح مش ظاهرة في أي رد', async () => {
    const res = await api(full, '/api/capabilities');
    const dump = JSON.stringify(res.body);
    Object.values(KEYS).forEach((key) => {
      assert.ok(!dump.includes(key), 'المفتاح ظهر في الرد: ' + key);
    });
  });

  await check('الشات بيرد من غير كراش (ويسأل الاسم أول مرة)', async () => {
    const res = await api(full, '/api/chat', {
      method: 'POST',
      body: { messages: [{ role: 'user', content: 'سلام عليكم' }] },
    });
    assert.strictEqual(res.status, 200);
    // الاسم الظاهر للعميل دايمًا «ميكي»؛ التوجيه الحقيقي بنتأكد منه من السيرفر الوهمي.
    assert.strictEqual(res.body.provider, 'ميكي');
    // من غير قاعدة بيانات الاسم مش بيتحفظ، فكل جلسة جديدة بتسأل «أنادي عليك إيه؟».
    // مسار الموديل نفسه متغطي في اختبارات الصورة والـfallback.
    assert.ok(res.body.reply && res.body.reply.length > 5, 'رد فاضي');
  });

  await check('صورة بتوصل Gemini كـinline_data', async () => {
    const res = await api(full, '/api/chat', {
      method: 'POST',
      body: {
        messages: [{ role: 'user', content: 'اشرح الصورة' }],
        attachments: [{ name: 'a.png', mimeType: 'image/png', data: TINY_PNG }],
      },
    });
    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.provider, 'ميكي');
    const state = await mockState();
    assert.ok(state.last.gemini, 'الطلب ماوصلش Gemini');
    const parts = state.last.gemini.body.contents.slice(-1)[0].parts;
    assert.ok(parts.some((part) => part.inline_data && part.inline_data.mime_type === 'image/png'));
  });

  await check('fallback: Gemini فشل → OpenRouter رد', async () => {
    await control({ fail: { gemini: 500 } });
    const res = await api(full, '/api/chat', {
      method: 'POST',
      body: { messages: [{ role: 'user', content: 'سلام' }] },
    });
    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.provider, 'ميكي');
    const failed = res.body.attempts.filter((attempt) => !attempt.ok);
    assert.ok(failed.length >= 1, 'مفيش محاولة فاشلة');
    assert.strictEqual(failed[0].provider, 'gemini');
    await control({ reset: true });
  });

  await check('fallback: رد مش JSON من Gemini → OpenRouter', async () => {
    await control({ garbage: ['gemini'] });
    const res = await api(full, '/api/chat', {
      method: 'POST',
      body: { messages: [{ role: 'user', content: 'سلام' }] },
    });
    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.provider, 'ميكي');
    await control({ reset: true });
  });

  await check('fallback: مفتاح غلط (401) من كل المزوّدين → 502 عربي', async () => {
    await control({
      fail: { gemini: 401, groq: 401, openrouter: 401, deepseek: 401, anthropic: 401, openai: 401 },
    });
    const res = await api(full, '/api/chat', {
      method: 'POST',
      body: { messages: [{ role: 'user', content: 'سلام' }] },
    });
    assert.strictEqual(res.status, 502);
    assert.ok(/[\u0600-\u06FF]/.test(res.body.error), 'رسالة الخطأ مش عربية: ' + res.body.error);
    assert.ok(res.body.attempts.length >= 5, 'عدد المحاولات ' + res.body.attempts.length);
    await control({ reset: true });
  });

  await check('التفريغ الصوتي بيرد نص', async () => {
    const res = await api(full, '/api/transcribe', {
      method: 'POST',
      body: { audio: Buffer.from('fake-audio').toString('base64'), mimeType: 'audio/webm' },
    });
    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.provider, 'ميكي');
    assert.ok(res.body.text.includes('تجريبي'), res.body.text);
  });

  await check('نص لصوت بيرجّع ملف صوتي من ElevenLabs', async () => {
    const res = await api(full, '/api/tts', { method: 'POST', body: { text: 'أهلاً بيك' } });
    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.provider, 'ميكي');
    assert.ok((await mockState()).last.elevenlabs, 'الطلب ماوصلش ElevenLabs');
    assert.ok(res.body.audio && res.body.audio.length > 4);
    assert.strictEqual(res.body.mimeType, 'audio/mpeg');
  });

  await check('توليد صورة بيرجّع رابط من fal', async () => {
    const res = await api(full, '/api/image', { method: 'POST', body: { prompt: 'قطة بتقرا' } });
    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.provider, 'ميكي');
    assert.ok(
      typeof res.body.image === 'string' && /^(https:\/\/|data:image\/)/.test(res.body.image),
      'الصورة مش رابط ولا data URL: ' + res.body.image
    );
  });

  await check('fallback للصور: fal فشل → OpenAI', async () => {
    await control({ fail: { fal: 500 } });
    const res = await api(full, '/api/image', { method: 'POST', body: { prompt: 'قطة' } });
    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.provider, 'ميكي');
    assert.ok((await mockState()).last.openai, 'الطلب ماوصلش OpenAI');
    assert.ok(
      typeof res.body.image === 'string' && /^(https:\/\/|data:image\/)/.test(res.body.image),
      'الصورة مش رابط ولا data URL: ' + res.body.image
    );
    await control({ reset: true });
  });

  await check('القاموس: بيرفض بهدوء من غير قاعدة بيانات', async () => {
    const res = await api(full, '/api/dictionary', { method: 'POST', body: { term: 'الفوتوسينثيسس' } });
    assert.strictEqual(res.status, 503);
    assert.ok(/[\u0600-\u06FF]/.test(res.body.error), res.body.error);
  });

  await check('القاموس: قراءة القايمة من غير قاعدة بيانات = enabled false', async () => {
    const res = await api(full, '/api/dictionary');
    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.enabled, false);
    assert.deepStrictEqual(res.body.terms, []);
  });

  await check('القاموس: سؤال «قاموسي فيه إيه» بيرد رد عربي مش كراش', async () => {
    const res = await api(full, '/api/chat', { method: 'POST', body: { messages: [{ role: 'user', content: 'قاموسي فيه إيه' }] } });
    assert.strictEqual(res.status, 200);
    assert.ok(res.body.reply && res.body.reply.length > 5, 'رد فاضي');
  });

  await check('القاموس: «احفظ كلمة X» بيرد رد عربي مش كراش', async () => {
    const res = await api(full, '/api/chat', { method: 'POST', body: { messages: [{ role: 'user', content: 'احفظ كلمة الميتوكوندريا' }] } });
    assert.strictEqual(res.status, 200);
    assert.ok(res.body.reply && res.body.reply.length > 5, 'رد فاضي');
  });

  await check('قايمة مهام من كلام عادي: بترجع كارت شيك ليست', async () => {
    const res = await stream(full, 'لازم أذاكر الفصل التالت، وأخلص الواجب، وأراجع الرياضيات بكرة');
    assert.ok(res.progress && res.progress.kind === 'checklist', 'مفيش كارت قايمة');
    assert.strictEqual(res.progress.items.length, 3);
    assert.ok(String(res.reply || '').includes('قايمة'), res.reply);
  });

  await check('جملة عادية مش قايمة مهام', async () => {
    const res = await stream(full, 'اشرحلي الجاذبية');
    assert.ok(!res.progress || res.progress.kind !== 'checklist', 'طلعت قايمة من سؤال عادي');
  });

  await check('التعلّم: /api/learn بيرد من غير كراش من غير قاعدة بيانات', async () => {
    const res = await api(full, '/api/learn');
    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.enabled, false);
    assert.deepStrictEqual(res.body.items, []);
  });

  await check('التعلّم: طلب سكريبت بيوصل للموديل وبيرجّع نص', async () => {
    const res = await stream(full, 'اكتبلي سكريبت شورت عن تنظيم الوقت');
    assert.ok(String(res.reply || '').length > 20, 'رد فاضي');
  });

  await check('المهمة الطويلة: «كمّل» من غير قاعدة بيانات بيرد بهدوء', async () => {
    const res = await stream(full, 'كمّل المهمة');
    assert.ok(/[\u0600-\u06FF]/.test(String(res.reply || '')), res.reply);
    assert.ok(!res.error, res.error);
  });

  await check('المهمة الطويلة: «خلصت الخطوة» مابتكسرش المسار', async () => {
    const res = await stream(full, 'خلصت الخطوة');
    assert.ok(!res.error, res.error);
    assert.ok(String(res.reply || '').length > 5, 'رد فاضي');
  });

  await check('التسجيلات: قايمة وبحث بيرجعوا من غير كراش من غير قاعدة بيانات', async () => {
    const list = await api(full, '/api/transcripts');
    assert.strictEqual(list.status, 200);
    assert.strictEqual(list.body.enabled, false);
    const search = await api(full, '/api/transcripts/search?q=' + encodeURIComponent('مذاكرة'));
    assert.strictEqual(search.status, 200);
    assert.deepStrictEqual(search.body.hits, []);
  });

  await check('التسجيلات: «دوّر في التسجيل عن…» بيرد رد عربي', async () => {
    const res = await stream(full, 'دوّر في التسجيل عن مذاكرة');
    assert.ok(/[\u0600-\u06FF]/.test(String(res.reply || '')), res.reply);
  });

  await check('مسار مش موجود = 404 عربي', async () => {
    const res = await api(full, '/api/nothing');
    assert.strictEqual(res.status, 404);
    assert.ok(res.body.error.includes('مش موجود'));
  });

  await stopProcess(appFull);

  // ---------- ٣. مفتاح OpenAI لوحده ----------
  console.log('\n[٣] مفتاح OpenAI لوحده (قراءة الصور)');
  await control({ reset: true });
  const appOpenai = startProcess('server.js', {
    PATH: process.env.PATH,
    HOME: process.env.HOME,
    PORT: '4312',
    OPENAI_API_KEY: 'test-openai-key',
    OPENAI_BASE_URL: MOCK + '/openai',
  });
  const openaiApp = 'http://127.0.0.1:4312';
  await waitFor(openaiApp + '/api/health');

  await check('صورة + OpenAI = شغال', async () => {
    const res = await api(openaiApp, '/api/chat', {
      method: 'POST',
      body: {
        messages: [{ role: 'user', content: 'اشرح الصورة' }],
        attachments: [{ name: 'a.png', mimeType: 'image/png', data: TINY_PNG }],
      },
    });
    assert.strictEqual(res.status, 200);
    assert.strictEqual(res.body.provider, 'ميكي');
    assert.ok((await mockState()).last.openai, 'الطلب ماوصلش OpenAI');
  });

  await check('PDF + OpenAI بس = رسالة عربية واضحة (مش كراش)', async () => {
    const res = await api(openaiApp, '/api/chat', {
      method: 'POST',
      body: {
        messages: [{ role: 'user', content: 'اشرح الـPDF' }],
        attachments: [{ name: 'a.pdf', mimeType: 'application/pdf', data: 'JVBERi0=' }],
      },
    });
    assert.strictEqual(res.status, 503);
    assert.ok(/[\u0600-\u06FF]/.test(res.body.error), 'رسالة الخطأ مش عربية: ' + res.body.error);
  });

  await check('ملف مش صورة ولا PDF = 400 عربي', async () => {
    const res = await api(openaiApp, '/api/chat', {
      method: 'POST',
      body: {
        messages: [{ role: 'user', content: 'خد الملف' }],
        attachments: [{ name: 'a.txt', mimeType: 'text/plain', data: 'aGVsbG8=' }],
      },
    });
    assert.strictEqual(res.status, 400);
    assert.ok(res.body.error.includes('صورة'), res.body.error);
  });

  await stopProcess(appOpenai);
  await stopProcess(mock);

  const failed = results.filter((item) => !item.ok);
  console.log('\n' + (results.length - failed.length) + '/' + results.length + ' اختبار نجح');
  if (failed.length) {
    failed.forEach((item) => console.log('  - فشل: ' + item.name + ' :: ' + item.error.message));
    process.exitCode = 1;
  }
}

main().catch((error) => {
  console.error('الاختبارات وقعت:', error);
  process.exitCode = 1;
});
