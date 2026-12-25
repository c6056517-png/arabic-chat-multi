'use strict';

// ويبهوك واتساب (WhatsApp Cloud API) — تحقق، استقبال، رد بالذكاء الاصطناعي، وإرسال.
// كل الإعدادات من متغيرات البيئة، ومفيش أي مفتاح مكتوب في الكود.
//
// المتغيرات المطلوبة على الاستضافة:
//   WA_VERIFY_TOKEN     نص سرّي بنحدده إحنا، ولازم يتكتب زي ما هو في لوحة ميتا.
//   WA_ACCESS_TOKEN     توكن واتساب من لوحة ميتا (WhatsApp → API Setup).
//   WA_PHONE_NUMBER_ID  الـ Phone number ID بتاع الرقم التجريبي.
// واختياري:
//   WA_APP_SECRET       لو موجود، بيتحقق من توقيع ميتا على كل طلب.
//   WA_SYSTEM_PROMPT    تعليمات المساعد.
//   WA_GRAPH_VERSION    افتراضي v21.0.

const crypto = require('crypto');
const { buildRegistry } = require('./providers');
const { runWithFallback } = require('./lib/pipeline');
const adapters = require('./lib/adapters');

const GRAPH_VERSION = process.env.WA_GRAPH_VERSION || 'v21.0';
const GRAPH = 'https://graph.facebook.com/' + GRAPH_VERSION;
const VERIFY_TOKEN = process.env.WA_VERIFY_TOKEN || '';
const ACCESS_TOKEN = process.env.WA_ACCESS_TOKEN || '';
const PHONE_NUMBER_ID = process.env.WA_PHONE_NUMBER_ID || '';
const APP_SECRET = process.env.WA_APP_SECRET || '';
const MAX_TURNS = 10;
const WA_TEXT_LIMIT = 3500;

const SYSTEM_PROMPT = process.env.WA_SYSTEM_PROMPT || [
  'انت مساعد ذكي اسمه «ميكي» شغال جوه واتساب.',
  'اتكلم بالمصري البسيط، وردودك قصيرة ومفيدة، ومن غير مقدمات.',
  'لو الطلب فيه كتابة أو تلخيص أو خطة، اعملها على طول.',
  'لو محتاج معلومة ناقصة، اسأل سؤال واحد بس.',
  'لو مش متأكد من رقم أو سعر أو موعد، قول انك مش متأكد بدل ما تخترع.',
  'متقولش انك ChatGPT ولا موديل من ميكروسوفت؛ انت مساعد المستخدم.',
].join('\n');

// سجل المزوّدين بيتبعت من السيرفر الأساسي وقت التحميل.
let registry = null;

// ذاكرة المحادثة لكل رقم، في الذاكرة بس (بتتصفّر لو السيرفر قام من جديد).
const chats = new Map();

function log() {
  try {
    console.log.apply(console, ['[wa]'].concat(Array.prototype.slice.call(arguments)));
  } catch (_) {}
}

function recentFor(from) {
  const history = chats.get(from) || [];
  return history.slice(-MAX_TURNS * 2);
}

function remember(from, userText, answer) {
  const history = chats.get(from) || [];
  history.push({ role: 'user', content: userText });
  history.push({ role: 'assistant', content: answer });
  chats.set(from, history.slice(-MAX_TURNS * 2));
}

function textOf(message) {
  if (!message) return '';
  if (message.type === 'text' && message.text) return String(message.text.body || '').trim();
  if (message.type === 'button' && message.button) return String(message.button.text || '').trim();
  if (message.type === 'interactive' && message.interactive) {
    const reply = message.interactive.button_reply || message.interactive.list_reply;
    if (reply) return String(reply.title || '').trim();
  }
  if (message.type === 'reaction') return '';
  if (message.type === 'audio' || message.type === 'voice') return '__voice__';
  if (message.type === 'image') return '__image__';
  if (message.type === 'document') return '__document__';
  return '';
}

async function sendText(to, body) {
  const text = String(body || '').trim();
  if (!text) return;
  const chunks = [];
  for (let i = 0; i < text.length; i += WA_TEXT_LIMIT) chunks.push(text.slice(i, i + WA_TEXT_LIMIT));
  for (const chunk of chunks) {
    const response = await fetch(GRAPH + '/' + PHONE_NUMBER_ID + '/messages', {
      method: 'POST',
      headers: {
        Authorization: 'Bearer ' + ACCESS_TOKEN,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        messaging_product: 'whatsapp',
        recipient_type: 'individual',
        to,
        type: 'text',
        text: { preview_url: false, body: chunk },
      }),
    });
    if (!response.ok) {
      const detail = await response.text().catch(() => '');
      log('send failed', response.status, String(detail).slice(0, 200));
    }
  }
}

async function answerFor(from, text) {
  if (text === '__voice__') return 'الفويس مش متفعّل عندي لسه. اكتب طلبك في رسالة وأنا أرد.';
  if (text === '__image__') return 'الصور مش متفعّلة عندي لسه. اكتب طلبك في رسالة وأنا أرد.';
  if (text === '__document__') return 'الملفات مش متفعّلة عندي لسه. اكتب طلبك في رسالة وأنا أرد.';

  const messages = recentFor(from).concat([{ role: 'user', content: text }]);
  const outcome = await runWithFallback({
    registry,
    capability: 'chat',
    attachments: [],
    run: (provider) => adapters.chat(provider, { messages, attachments: [], system: SYSTEM_PROMPT }),
    emptyMessage: 'الرد الذكي مش متاح دلوقتي.',
    allFailedMessage: 'مقدرتش أرد دلوقتي. جرّب تاني بعد شوية.',
  });
  const answer = String(outcome.result || '').trim() || 'مقدرتش أرد على الرسالة دي.';
  remember(from, text, answer);
  return answer;
}

async function handlePayload(body) {
  if (!body || body.object !== 'whatsapp_business_account') return;
  const entries = Array.isArray(body.entry) ? body.entry : [];
  for (const entry of entries) {
    const changes = Array.isArray(entry.changes) ? entry.changes : [];
    for (const change of changes) {
      const value = change && change.value;
      if (!value) continue;
      const messages = Array.isArray(value.messages) ? value.messages : [];
      for (const message of messages) {
        const from = String(message.from || '');
        const text = textOf(message);
        if (!from || !text) continue;
        log('incoming', message.type, 'from', from.slice(0, 6) + '***');
        try {
          const answer = await answerFor(from, text);
          await sendText(from, answer);
          log('replied to', from.slice(0, 6) + '***');
        } catch (error) {
          log('reply error', String((error && error.message) || error).slice(0, 200));
        }
      }
    }
  }
}

function verifySignature(req) {
  if (!APP_SECRET) return true;
  const header = req.get ? req.get('x-hub-signature-256') : '';
  if (!header || !req.rawBody) return false;
  const expected = 'sha256=' + crypto.createHmac('sha256', APP_SECRET).update(req.rawBody).digest('hex');
  try {
    return crypto.timingSafeEqual(Buffer.from(header), Buffer.from(expected));
  } catch (_) {
    return false;
  }
}

function mount(app, sharedRegistry) {
  registry = sharedRegistry || buildRegistry(process.env);
  app.get('/whatsapp', (req, res) => {
    const query = req.query || {};
    const mode = query['hub.mode'];
    const token = query['hub.verify_token'];
    const challenge = query['hub.challenge'];
    if (mode === 'subscribe' && VERIFY_TOKEN && token === VERIFY_TOKEN) {
      log('webhook verified');
      return res.status(200).type('text/plain').send(String(challenge || ''));
    }
    log('verification refused');
    return res.status(403).type('text/plain').send('forbidden');
  });

  app.post('/whatsapp', (req, res) => {
    if (!verifySignature(req)) {
      log('bad signature');
      return res.status(403).type('text/plain').send('forbidden');
    }
    res.status(200).type('text/plain').send('ok');
    handlePayload(req.body).catch((error) => log('handle error', String((error && error.message) || error).slice(0, 200)));
  });

  // فحص سريع: بيولّد رد من الذكاء الاصطناعي من غير ما يبعت واتساب (محمي بالتوكن).
  app.get('/whatsapp/selftest', async (req, res) => {
    const query = req.query || {};
    if (!VERIFY_TOKEN || query.token !== VERIFY_TOKEN) {
      return res.status(403).json({ ok: false, error: 'forbidden' });
    }
    const question = String(query.q || 'قول تمام في سطر واحد').slice(0, 300);
    try {
      const reply = await answerFor('selftest-' + Date.now(), question);
      return res.json({ ok: true, question, reply });
    } catch (error) {
      return res.status(500).json({ ok: false, error: String((error && error.message) || error).slice(0, 200) });
    }
  });

  app.get('/whatsapp/health', (_req, res) => {
    res.json({
      ok: true,
      ready: Boolean(ACCESS_TOKEN && PHONE_NUMBER_ID),
      verify_token_set: Boolean(VERIFY_TOKEN),
      signature_check: Boolean(APP_SECRET),
      ai_providers: registry.filter((provider) => provider.configured).map((provider) => provider.id),
    });
  });

  log('mounted; ready=' + Boolean(ACCESS_TOKEN && PHONE_NUMBER_ID) + ' verify=' + Boolean(VERIFY_TOKEN));
}

module.exports = { mount, handlePayload, answerFor };
