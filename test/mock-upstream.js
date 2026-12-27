'use strict';

// سيرفر وهمي (mock) لكل المزوّدين — بيستخدم في الاختبار بس.
// بيقدر يرد عادي، أو يفشل، أو يرجّع رد مش JSON، عشان نتأكد إن الـfallback شغال.

const http = require('http');

const PORT = Number(process.env.MOCK_PORT || 4599);

const state = {
  fail: {},      // { gemini: 500 }
  garbage: [],   // ['gemini'] بيرجّع نص مش JSON
  replies: {},   // { gemini: 'نص الرد' } رد مفروض للاختبار
  last: {},      // آخر طلب لكل مزوّد
};

const TINY_PNG =
  'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==';

function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on('data', (chunk) => chunks.push(chunk));
    req.on('end', () => resolve(Buffer.concat(chunks)));
  });
}

function json(res, status, body) {
  const text = JSON.stringify(body);
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8' });
  res.end(text);
}

function providerOf(pathname) {
  const first = pathname.split('/').filter(Boolean)[0] || '';
  const map = {
    gemini: 'gemini',
    groq: 'groq',
    openrouter: 'openrouter',
    deepseek: 'deepseek',
    anthropic: 'anthropic',
    openai: 'openai',
    elevenlabs: 'elevenlabs',
    fal: 'fal',
  };
  return map[first] || null;
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://127.0.0.1');
  const pathname = url.pathname;
  const body = await readBody(req);

  if (pathname === '/__control') {
    let parsed = {};
    try { parsed = JSON.parse(body.toString() || '{}'); } catch (e) {}
    if (parsed.reset) {
      state.fail = {};
      state.garbage = [];
      state.replies = {};
      state.last = {};
    }
    if (parsed.fail) Object.assign(state.fail, parsed.fail);
    if (Array.isArray(parsed.garbage)) state.garbage = parsed.garbage;
    if (parsed.replies && typeof parsed.replies === 'object') Object.assign(state.replies, parsed.replies);
    return json(res, 200, { ok: true, state });
  }

  if (pathname === '/__state') {
    return json(res, 200, state);
  }

  const provider = providerOf(pathname);
  if (!provider) return json(res, 404, { error: 'unknown mock route ' + pathname });

  // تسجيل الطلب للتحقق منه بعدين
  const raw = body.toString('utf8');
  let parsedBody = null;
  try { parsedBody = JSON.parse(raw); } catch (e) { parsedBody = { raw: raw.slice(0, 400) }; }
  state.last[provider] = {
    path: pathname,
    headers: {
      authorization: req.headers.authorization || null,
      'x-api-key': req.headers['x-api-key'] || null,
      'x-goog-api-key': req.headers['x-goog-api-key'] || null,
      'xi-api-key': req.headers['xi-api-key'] || null,
    },
    body: parsedBody,
  };

  const forced = state.fail[provider];
  if (forced) {
    return json(res, Number(forced), {
      error: { message: 'mock failure for ' + provider, type: 'mock_error' },
    });
  }

  if (state.garbage.includes(provider)) {
    res.writeHead(200, { 'content-type': 'text/plain' });
    return res.end('ده رد مش JSON خالص');
  }

  // ردود منظمة لما السؤال يكون امتحان أو تصحيح (عشان اختبارات بند ٦٢).
  const examPaperReply = JSON.stringify({
    title: 'امتحان تجريبي',
    totalMarks: 6,
    questions: [
      { n: 1, q: 'عرّف الخلية', marks: 2, answer: 'وحدة بناء الكائن الحي' },
      { n: 2, q: 'اذكر وظيفة النواة', marks: 2, answer: 'بتحتوي المادة الوراثية' },
      { n: 3, q: 'ما هي الميتوكوندريا', marks: 2, answer: 'بيت الطاقة في الخلية' },
    ],
  });
  const examGradeReply = JSON.stringify({
    results: [
      { n: 1, student: 'وحدة بناء الكائن الحي', marksAwarded: 2, maxMarks: 2, why: 'صح', topic: 'تعريف الخلية' },
      { n: 2, student: 'بتخزن الطاقة', marksAwarded: 0, maxMarks: 2, why: 'النواة مش بتخزن الطاقة', topic: 'وظيفة النواة' },
    ],
  });

  if (provider === 'gemini') {
    if (state.replies.gemini) {
      return json(res, 200, { candidates: [{ content: { parts: [{ text: state.replies.gemini }] } }] });
    }
    if (/مصحح امتحان/.test(raw)) {
      return json(res, 200, { candidates: [{ content: { parts: [{ text: examGradeReply }] } }] });
    }
    if (/نموذج امتحان/.test(raw)) {
      return json(res, 200, { candidates: [{ content: { parts: [{ text: examPaperReply }] } }] });
    }
    return json(res, 200, {
      candidates: [{ content: { parts: [{ text: 'رد تجريبي من Gemini' }] } }],
    });
  }

  if (provider === 'anthropic') {
    return json(res, 200, { content: [{ type: 'text', text: 'رد تجريبي من Claude' }] });
  }

  if (provider === 'openrouter' || provider === 'deepseek' || provider === 'openai') {
    if (pathname.endsWith('/images/generations')) {
      return json(res, 200, { data: [{ b64_json: TINY_PNG }] });
    }
    const names = { openrouter: 'OpenRouter', deepseek: 'DeepSeek', openai: 'OpenAI' };
    return json(res, 200, {
      choices: [{ message: { role: 'assistant', content: 'رد تجريبي من ' + names[provider] } }],
    });
  }

  if (provider === 'groq') {
    // نفس المسار بيخدم التفريغ الصوتي (whisper) والشات (openai-chat).
    if (pathname.includes('/chat/completions')) {
      return json(res, 200, {
        choices: [{ message: { role: 'assistant', content: 'رد تجريبي من Groq' } }],
      });
    }
    return json(res, 200, { text: 'ده نص تجريبي اتفهّم من التسجيل.' });
  }

  if (provider === 'elevenlabs') {
    const audio = Buffer.from('ID3mock-mp3-bytes');
    res.writeHead(200, { 'content-type': 'audio/mpeg' });
    return res.end(audio);
  }

  if (provider === 'fal') {
    return json(res, 200, {
      images: [{ url: 'https://example.test/generated.png' }],
    });
  }

  return json(res, 404, { error: 'unhandled mock provider ' + provider });
});

server.listen(PORT, '127.0.0.1', () => {
  console.log('mock upstream on http://127.0.0.1:' + PORT);
});

module.exports = { server };
