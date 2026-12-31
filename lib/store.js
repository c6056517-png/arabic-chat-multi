'use strict';

// تخزين دائم في Postgres (Neon) بدل الملفات اللي بتتمسح مع كل deploy.
// لو DATABASE_URL مش موجود، بيرجع null وبنكمل على الملفات المحلية.

const crypto = require('crypto');

let pool = null;
let ready = false;

function connectionString() {
  return String(process.env.DATABASE_URL || '').trim();
}

function enabled() {
  return Boolean(connectionString());
}

function getPool() {
  if (pool) return pool;
  const { Pool } = require('pg');
  // قاعدة البيانات على الفري تير بتتلكع: كل نداء كان بياخد أكتر من ٣ ثواني ويضرب
  // timeout، والحقايق كانت بتضيع. بنوسّع البول شوية وبنخلي الاتصال البطيء يفشل
  // بسرعة عشان النداء يعيد المحاولة بدل ما يعلّق الطلب.
  pool = new Pool({
    connectionString: connectionString(),
    ssl: { rejectUnauthorized: false },
    // البول صغير بقصد: قاعدة الفري تير بترفض/بتعلّق لو فتحت اتصالات كتير،
    // ولما كبّرناه ل٨ كل النداءات بقت تفشل. ٣ اتصالات دافيين أحسن من ٨ معلّقين.
    // ٣ اتصالات كانت بتخلي الطلبات المتزامنة تستنى في الطابور وتضرب timeout،
    // والرسالة الواحدة بتعمل أكتر من استعلام. ٦ لسه في حدود الفري تير.
    max: 6,
    connectionTimeoutMillis: 2000,
    // بنسيب الاتصالات مفتوحة: قاعدة البيانات على الفري تير بتنام، وكل اتصال جديد
    // كان بياخد أكتر من ٣ ثواني فالنداء يضرب timeout قبل ما يبدأ.
    // الاتصالات الساكتة بتموت من غير ما حد يقول، والنداء بعدها يستنى اتصال ميت
    // للأبد (شوفنا في اللوج: timed out والـ dbdiag بيقول مفيش أي استعلام شغال
    // على القاعدة). نعيد تدوير الاتصال الساكت كل ٣٠ ثانية بدل ٥ دقايق.
    // الاتصال اللي قعد فاضي بيتقفل من ناحية السيرفر بصمت، وبعدها أي استعلام عليه
    // بيعلّق للأبد (شوفنا: dbdiag بيقول idle=1 waiting=0 والقاعدة مفيهاش استعلام،
    // وبرضه timeout). بنقصر عمر الاتصال الفاضي ونبعتله نبضة أسرع عشان نلقطه بدري.
    idleTimeoutMillis: 6000,
    // مهلة أقصر: لما القاعدة تعلّق، الانتظار الطويل بيكدّس الطلبات ورا بعضها وكلها تفشل.
    // الأفضل تفشل بسرعة ونعيد المحاولة مرة واحدة.
    query_timeout: 6000,
    keepAlive: true,
    // مهم: من غير statement_timeout، النداء اللي بيتأخر بيفضل شغال على السيرفر
    // وبياكل اتصال من البول للأبد، وبعدها كل النداءات تقف وراه.
    // نخلي قاعدة البيانات نفسها تقتل النداء المتأخر.
    options: '-c statement_timeout=14000 -c idle_in_transaction_session_timeout=15000',
  });
  pool.on('error', (error) => {
    try { console.warn('[store] pool error: ' + String((error && error.message) || error).slice(0, 120)); } catch (_) {}
  });
  return pool;
}

// نبضة دورية جوه السيرفر نفسه: بتخلي الاتصالات دافية على طول، مش بس لما cron يقرع.
let keepaliveTimer = null;
function startKeepalive(intervalMs) {
  if (!enabled() || keepaliveTimer) return false;
  const every = Math.max(10000, Number(intervalMs) || 15000);
  keepaliveTimer = setInterval(() => {
    healthyQuery('SELECT 1').catch((error) => {
      console.log('[store] keepalive query failed: ' + String((error && error.message) || error).slice(0, 120));
    });
  }, every);
  if (keepaliveTimer.unref) keepaliveTimer.unref();
  healthyQuery('SELECT 1').catch(() => {});
  return true;
}

// نبضة على قاعدة البيانات: بتصحّيها لو نايمة وبتخليها صاحية، من غير ما تلمس أي بيانات.
async function keepalive() {
  if (!enabled()) return false;
  try {
    await healthyQuery('SELECT 1');
    return true;
  } catch (error) {
    console.warn('[store] keepalive failed:', error && error.message);
    return false;
  }
}

// init بيجهّز الجداول بـ٢٠+ أمر DDL. من غير مشاركة الـpromise، كل طلب بيوصل قبل
// ما ready تبقى true بيشغّل الـDDL كله من جديد، والأوامر دي بتقفل الجداول وتستنى
// بعضها — وده اللي كان بيخلي النداءات تعلّق ٦-١١ ثانية والاستعلام نفسه ٢ ملّي.
let initPromise = null;
function init() {
  if (!enabled()) return Promise.resolve(false);
  if (ready) return Promise.resolve(true);
  try { console.log('[init] starting schema setup' + (initPromise ? ' (joining in-flight)' : '')); } catch (_) {}
  if (!initPromise) {
    const startedAt = Date.now();
    initPromise = initSchema()
      .then((value) => {
        try { console.log('[store] init done in ' + (Date.now() - startedAt) + 'ms'); } catch (_) {}
        return value;
      })
      .catch((error) => {
        initPromise = null;
        try { console.warn('[store] init failed: ' + String((error && error.message) || error).slice(0, 120)); } catch (_) {}
        throw error;
      });
  }
  return initPromise;
}

async function initSchema() {
  if (!enabled() || ready) return enabled();
  const db = getPool();
  await db.query(`
    CREATE TABLE IF NOT EXISTS messages (
      id BIGSERIAL PRIMARY KEY,
      owner TEXT NOT NULL,
      role TEXT NOT NULL,
      content TEXT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  `);
  await db.query(`CREATE INDEX IF NOT EXISTS messages_owner_idx ON messages (owner, id);`);
  // عدّ الرسايل لكل محادثة كان بيعمل مسح كامل لرسايل المستخدم من غير الفهرس ده،
  // وده اللي كان بيخلي listConversations تضرب timeout.
  await db.query(`CREATE INDEX IF NOT EXISTS messages_owner_conv_idx ON messages (owner, conversation_id);`);
  await db.query(`ALTER TABLE messages ADD COLUMN IF NOT EXISTS conversation_id TEXT;`);
  await db.query(`
    CREATE TABLE IF NOT EXISTS conversations (
      id TEXT NOT NULL,
      owner TEXT NOT NULL,
      title TEXT NOT NULL DEFAULT 'محادثة',
      created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
      updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
      PRIMARY KEY (owner, id)
    );
  `);
  await db.query(`CREATE INDEX IF NOT EXISTS conversations_owner_idx ON conversations (owner, updated_at DESC);`);
  await db.query(`
    CREATE TABLE IF NOT EXISTS progress_tables (
      id TEXT PRIMARY KEY,
      owner TEXT NOT NULL,
      conversation_id TEXT,
      kind TEXT NOT NULL DEFAULT 'checklist',
      title TEXT NOT NULL DEFAULT '',
      items JSONB NOT NULL DEFAULT '[]'::jsonb,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
      updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  `);
  await db.query(`
    CREATE TABLE IF NOT EXISTS usage_daily (
      owner TEXT NOT NULL,
      day DATE NOT NULL,
      messages INTEGER NOT NULL DEFAULT 0,
      images INTEGER NOT NULL DEFAULT 0,
      heavy INTEGER NOT NULL DEFAULT 0,
      PRIMARY KEY (owner, day)
    );
  `);
  // عمود القراية التقيلة اتضاف بعد ما الجدول كان موجود، فبنضيفه لو ناقص.
  await db.query('ALTER TABLE usage_daily ADD COLUMN IF NOT EXISTS heavy INTEGER NOT NULL DEFAULT 0');
  // إعدادات السيرفر اللي مش مكانها الريبو: مفاتيح المزوّدين لما متبقى في البيئة.
  await db.query(`
    CREATE TABLE IF NOT EXISTS app_config (
      name TEXT PRIMARY KEY,
      value TEXT NOT NULL,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  `);
  // قاموس المذاكرة الشخصي: كل مصطلح بيحفظه الطالب مع شرحه.
  await db.query(`
    CREATE TABLE IF NOT EXISTS dictionary (
      id BIGSERIAL PRIMARY KEY,
      owner TEXT NOT NULL,
      term TEXT NOT NULL,
      definition TEXT NOT NULL DEFAULT '',
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  `);
  await db.query('CREATE INDEX IF NOT EXISTS dictionary_owner_idx ON dictionary (owner, id DESC);');
  // نصوص التسجيلات: عشان نقدر ندور جوّاها بعدين.
  await db.query(`
    CREATE TABLE IF NOT EXISTS transcripts (
      id BIGSERIAL PRIMARY KEY,
      owner TEXT NOT NULL,
      title TEXT NOT NULL DEFAULT 'تسجيل',
      body TEXT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  `);
  await db.query('CREATE INDEX IF NOT EXISTS transcripts_owner_idx ON transcripts (owner, id DESC);');
  // المهام الطويلة: بتتحفظ خطوة بخطوة عشان تكمّل بعد أي انقطاع.
  await db.query(`
    CREATE TABLE IF NOT EXISTS jobs (
      id TEXT PRIMARY KEY,
      owner TEXT NOT NULL,
      conversation_id TEXT,
      kind TEXT NOT NULL DEFAULT 'plan',
      title TEXT NOT NULL DEFAULT '',
      steps JSONB NOT NULL DEFAULT '[]'::jsonb,
      cursor INTEGER NOT NULL DEFAULT 0,
      status TEXT NOT NULL DEFAULT 'running',
      updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  `);
  await db.query('CREATE INDEX IF NOT EXISTS jobs_owner_idx ON jobs (owner, updated_at DESC);');
  // مواد التعلّم: قواعد الفريق، صيغ الهوكس، سكريبتات معتمدة، تصحيحات بأسبابها.
  await db.query(`
    CREATE TABLE IF NOT EXISTS style_material (
      id TEXT PRIMARY KEY,
      kind TEXT NOT NULL,
      title TEXT NOT NULL DEFAULT '',
      body TEXT NOT NULL DEFAULT '',
      source TEXT NOT NULL DEFAULT '',
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  `);
  await db.query(`
    CREATE TABLE IF NOT EXISTS reminders (
      id TEXT PRIMARY KEY,
      owner TEXT NOT NULL,
      text TEXT NOT NULL,
      due_at BIGINT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  `);
  await db.query(`
    CREATE TABLE IF NOT EXISTS map_edits (
      id TEXT PRIMARY KEY,
      owner TEXT NOT NULL,
      map_id TEXT NOT NULL,
      kind TEXT NOT NULL,
      target TEXT NOT NULL,
      value TEXT NOT NULL DEFAULT '',
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  `);
  await db.query(`
    CREATE TABLE IF NOT EXISTS lecture_maps (
      id TEXT PRIMARY KEY,
      owner TEXT NOT NULL,
      title TEXT NOT NULL DEFAULT '',
      body TEXT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  `);
  await db.query(`
    CREATE TABLE IF NOT EXISTS video_ideas (
      id TEXT PRIMARY KEY,
      owner TEXT NOT NULL,
      body TEXT NOT NULL,
      embedding JSONB,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  `);
  // الجدول كان موجود قبل البحث الدلالي، وCREATE IF NOT EXISTS مش بتضيف عمود.
  await db.query('ALTER TABLE video_ideas ADD COLUMN IF NOT EXISTS embedding JSONB;');
  await db.query(`
    CREATE TABLE IF NOT EXISTS script_versions (
      id TEXT PRIMARY KEY,
      owner TEXT NOT NULL,
      title TEXT NOT NULL DEFAULT '',
      body TEXT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  `);
  await db.query(`
    CREATE TABLE IF NOT EXISTS story_scenes (
      job_id TEXT NOT NULL,
      idx INT NOT NULL,
      image TEXT,
      audio TEXT,
      audio_mime TEXT,
      caption TEXT,
      PRIMARY KEY (job_id, idx)
    );
  `);
  await db.query(`
    CREATE TABLE IF NOT EXISTS mistakes (
      id TEXT PRIMARY KEY,
      owner TEXT NOT NULL,
      topic TEXT NOT NULL,
      detail TEXT NOT NULL DEFAULT '',
      count INT NOT NULL DEFAULT 1,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  `);
  await db.query(`
    CREATE TABLE IF NOT EXISTS tasks (
      id TEXT PRIMARY KEY,
      owner TEXT NOT NULL,
      text TEXT NOT NULL,
      done BOOLEAN NOT NULL DEFAULT false,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
      done_at TIMESTAMPTZ
    );
  `);
  await db.query(`
    CREATE TABLE IF NOT EXISTS users (
      id TEXT PRIMARY KEY,
      email TEXT NOT NULL UNIQUE,
      phone TEXT NOT NULL DEFAULT '',
      country TEXT NOT NULL DEFAULT 'EG',
      code_hash TEXT,
      code_expires TIMESTAMPTZ,
      verified_at TIMESTAMPTZ,
      display_name TEXT NOT NULL DEFAULT '',
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
    ALTER TABLE users ADD COLUMN IF NOT EXISTS display_name TEXT NOT NULL DEFAULT '';
    CREATE TABLE IF NOT EXISTS user_memory (
      owner TEXT PRIMARY KEY,
      name TEXT NOT NULL DEFAULT '',
      notes JSONB NOT NULL DEFAULT '[]'::jsonb,
      name_asked BOOLEAN NOT NULL DEFAULT false,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
    ALTER TABLE user_memory ADD COLUMN IF NOT EXISTS name_asked BOOLEAN NOT NULL DEFAULT false;
    CREATE TABLE IF NOT EXISTS projects (
      id TEXT NOT NULL,
      owner TEXT NOT NULL,
      name TEXT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
      updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
      PRIMARY KEY (owner, id)
    );
    CREATE TABLE IF NOT EXISTS device_tokens (
      owner TEXT PRIMARY KEY,
      token TEXT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
    CREATE TABLE IF NOT EXISTS figure_config (
      name TEXT PRIMARY KEY,
      value TEXT NOT NULL,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
    CREATE TABLE IF NOT EXISTS figure_usage (
      day DATE PRIMARY KEY,
      count INTEGER NOT NULL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS google_tokens (
      owner TEXT PRIMARY KEY,
      refresh_token TEXT NOT NULL,
      scopes TEXT NOT NULL DEFAULT '',
      updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
    CREATE TABLE IF NOT EXISTS project_items (
      id BIGSERIAL PRIMARY KEY,
      owner TEXT NOT NULL,
      project_id TEXT NOT NULL,
      kind TEXT NOT NULL DEFAULT 'note',
      name TEXT NOT NULL DEFAULT '',
      body TEXT NOT NULL DEFAULT '',
      mime_type TEXT NOT NULL DEFAULT '',
      status TEXT NOT NULL DEFAULT '',
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
    ALTER TABLE project_items ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT '';
    CREATE INDEX IF NOT EXISTS project_items_owner_idx ON project_items (owner, project_id, id);
    CREATE TABLE IF NOT EXISTS decisions (
      id BIGSERIAL PRIMARY KEY,
      owner TEXT NOT NULL,
      decision TEXT NOT NULL,
      reason TEXT NOT NULL DEFAULT '',
      alternatives TEXT NOT NULL DEFAULT '',
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
    CREATE INDEX IF NOT EXISTS decisions_owner_idx ON decisions (owner, id DESC);
  `);
  ready = true;
  return true;
}


function userKey(email) {
  return 'usr-' + crypto.createHash('sha256').update(String(email || '').toLowerCase().trim()).digest('hex').slice(0, 24);
}

async function startSignup({ email, phone, country, codeHash, expiresAt }) {
  if (!enabled()) return null;
  await init();
  const id = userKey(email);
  const cleanEmail = String(email || '').toLowerCase().trim();
  await healthyQuery(
    `INSERT INTO users (id, email, phone, country, code_hash, code_expires)
     VALUES ($1, $2, $3, $4, $5, $6)
     ON CONFLICT (email) DO UPDATE SET phone = $3, country = $4, code_hash = $5, code_expires = $6`,
    [id, cleanEmail, String(phone || ''), String(country || 'EG'), codeHash, expiresAt]
  );
  return id;
}

// دخول حساب موجود: بنحدّث كود الدخول بس، من غير ما نلمس رقم التليفون أو البلد.
async function startLogin(email, codeHash, expiresAt) {
  if (!enabled()) return null;
  await init();
  const cleanEmail = String(email || '').toLowerCase().trim();
  const res = await healthyQuery(
    'UPDATE users SET code_hash = $2, code_expires = $3 WHERE email = $1 RETURNING id, email, phone, country',
    [cleanEmail, codeHash, expiresAt]
  );
  return res.rows[0] || null;
}

// تسجيل مباشر من غير كود: بيتستخدم لما مفيش مزوّد بريد مربوط،
// عشان مندّعيش إن فيه تحقق إيميل وهو مش موجود.
async function createUser({ email, phone, country }) {
  if (!enabled()) return null;
  await init();
  const id = userKey(email);
  const cleanEmail = String(email || '').toLowerCase().trim();
  const saved = await healthyQuery(
    `INSERT INTO users (id, email, phone, country, verified_at)
     VALUES ($1, $2, $3, $4, now())
     ON CONFLICT (email) DO UPDATE SET phone = $3, country = $4
     RETURNING id, email, phone, country`,
    [id, cleanEmail, String(phone || ''), String(country || 'EG')]
  );
  return saved.rows[0] || null;
}

async function confirmSignup(email, codeHash) {
  if (!enabled()) return null;
  await init();
  const cleanEmail = String(email || '').toLowerCase().trim();
  const found = await healthyQuery(
    'SELECT id, email, phone, country, code_hash, code_expires, verified_at FROM users WHERE email = $1',
    [cleanEmail]
  );
  const row = found.rows[0];
  if (!row) return { ok: false, reason: 'not_found' };
  if (!row.code_hash || row.code_hash !== codeHash) return { ok: false, reason: 'bad_code' };
  if (!row.code_expires || new Date(row.code_expires).getTime() < Date.now()) return { ok: false, reason: 'expired' };
  await healthyQuery('UPDATE users SET verified_at = now(), code_hash = NULL, code_expires = NULL WHERE id = $1', [row.id]);
  return { ok: true, user: { id: row.id, email: row.email, phone: row.phone, country: row.country } };
}

// سألناه عن اسمه قبل كده؟ السؤال بيتوجه مرة واحدة بس في العمر، مش في كل محادثة.
async function nameAsked(owner) {
  if (!enabled() || !owner) return false;
  await init();
  const found = await healthyQuery('SELECT name_asked FROM user_memory WHERE owner = $1', [String(owner)]);
  const row = found.rows && found.rows[0];
  return Boolean(row && row.name_asked);
}

async function markNameAsked(owner) {
  if (!enabled() || !owner) return false;
  await init();
  await healthyQuery(
    `INSERT INTO user_memory (owner, name_asked, updated_at) VALUES ($1, true, now())
     ON CONFLICT (owner) DO UPDATE SET name_asked = true, updated_at = now()`,
    [String(owner)]
  );
  return true;
}

// كاش قصير للذاكرة: الرسالة الواحدة بتقرا الذاكرة أكتر من مرة (سؤال الاسم، الرد، الحفظ)،
// وكل قراءة كانت رحلة كاملة لقاعدة البيانات.
const memoryCache = new Map();
// الذاكرة بتتقرأ في كل رسالة تقريبًا، والقاعدة على ٠.١ معالج. كاش ٥ دقايق بيقلل
// النداءات من غير ما نخاف من بيانات قديمة: أي كتابة بتلغي الكاش على طول.
const MEMORY_CACHE_MS = 300000;

function invalidateMemory(owner) {
  try { memoryCache.delete(String(owner)); } catch (_) { /* خلاص */ }
}

async function getMemory(owner) {
  // تسجيل مؤقت عند كل خطوة: عايزين نعرف الوقفة بين رجوع الاستعلام ووصل الـpromise.
  const gmStart = Date.now();
  const gmMark = (label) => { try { console.log('[getMemory] ' + label + ' +' + (Date.now() - gmStart) + 'ms'); } catch (_) {} };
  gmMark('enter');
  if (!enabled() || !owner) { gmMark('skip'); return { name: '', notes: [] }; }
  const key = String(owner);
  const cached = memoryCache.get(key);
  if (cached && Date.now() - cached.at < MEMORY_CACHE_MS) { gmMark('cache-hit'); return cached.value; }
  await init();
  gmMark('after-init');
  const readStarted = Date.now();
  let found;
  try {
    found = await healthyQuery('SELECT name, notes FROM user_memory WHERE owner = $1', [String(owner)]);
  } catch (error) {
    // القاعدة وقعت؟ آخر ذاكرة معروفة أحسن من ذاكرة فاضية.
    if (cached) return cached.value;
    throw error;
  }
  gmMark('after-query');
  try {
    const spent = Date.now() - readStarted;
    if (spent > 800) console.log('[store] getMemory read ' + spent + 'ms');
  } catch (_) {}
  const row = found.rows[0];
  if (!row) {
    const empty = { name: '', notes: [] };
    memoryCache.set(key, { at: Date.now(), value: empty });
    return empty;
  }
  const value = { name: row.name || '', notes: Array.isArray(row.notes) ? row.notes : [] };
  memoryCache.set(key, { at: Date.now(), value: value });
  return value;
}

async function addMemoryNote(owner, text) {
  invalidateMemory(owner);
  if (!enabled() || !owner) return false;
  const clean = String(text || '').trim().slice(0, 160);
  if (!clean) return false;
  // الكتابة كانت بتفشل من غير أي أثر. بنعيد المحاولة مرة، وبنكتب في اللوج
  // سبب الفشل بالظبط، لأن الحقايق كانت بتضيع والباقي بيقول إنها محفوظة.
  let lastError = null;
  for (let attempt = 1; attempt <= 2; attempt++) {
    try {
      await init();
      const current = await getMemory(owner);
      const notes = (Array.isArray(current.notes) ? current.notes : []).filter((item) => String(item).trim() !== clean);
      notes.push(clean);
      const trimmed = notes.slice(-40);
      await healthyQuery(
        `INSERT INTO user_memory (owner, notes, updated_at) VALUES ($1, $2::jsonb, now())
         ON CONFLICT (owner) DO UPDATE SET notes = $2::jsonb, updated_at = now()`,
        [String(owner), JSON.stringify(trimmed)]
      );
      console.log('[memory] saved attempt=' + attempt + ' count=' + trimmed.length);
      return true;
    } catch (error) {
      lastError = error;
      console.log('[memory] write failed attempt=' + attempt + ' ' + String((error && error.message) || error).slice(0, 200));
    }
  }
  return false;
}

async function setMemoryName(owner, name) {
  invalidateMemory(owner);
  if (!enabled() || !owner) return false;
  const clean = String(name || '').trim().slice(0, 24);
  if (!clean) return false;
  await init();
  await healthyQuery(
    `INSERT INTO user_memory (owner, name, updated_at) VALUES ($1, $2, now())
     ON CONFLICT (owner) DO UPDATE SET name = $2, updated_at = now()`,
    [String(owner), clean]
  );
  return true;
}

async function clearMemoryName(owner) {
  if (!enabled() || !owner) return false;
  await init();
  await healthyQuery('UPDATE user_memory SET name = NULL, updated_at = now() WHERE owner = $1', [String(owner)]);
  return true;
}

async function clearUserName(id) {
  if (!enabled() || !id) return false;
  await init();
  await healthyQuery('UPDATE users SET display_name = NULL WHERE id = $1', [String(id)]);
  return true;
}

async function setUserName(id, name) {
  if (!enabled()) return false;
  await init();
  const clean = String(name || '').trim().slice(0, 24);
  if (!id || !clean) return false;
  await healthyQuery('UPDATE users SET display_name = $2 WHERE id = $1', [String(id), clean]);
  return true;
}

async function getUser(id) {
  if (!enabled()) return null;
  await init();
  const found = await healthyQuery('SELECT id, email, phone, country, verified_at, display_name FROM users WHERE id = $1', [String(id || '')]);
  return found.rows[0] || null;
}

function ownerOf(req) {
  const user = (req && req.mikiUser) || null;
  if (user && user.sub) return 'u:' + user.sub;
  // زائر: كل متصفح ليه معرّف خاص بيه عشان محدش يشوف بيانات حد تاني.
  const session = String((req && req.headers && (req.headers['x-miki-session'] || req.headers['x-miki-session'.toLowerCase()])) || '').trim();
  if (session && /^[a-zA-Z0-9_-]{8,64}$/.test(session)) return 's:' + session;
  // زائر بكوكي خاص بيه (بيتعمل في السيرفر) — كل متصفح حصته لوحده.
  const cookieGuest = String((req && req.mikiGuestId) || '').trim();
  if (cookieGuest && /^[a-zA-Z0-9_-]{8,64}$/.test(cookieGuest)) return 's:' + cookieGuest;
  // مفيش جلسة ومفيش كوكي: كل زائر ليه معرّف لوحده. السلّة المشتركة «guest» كانت
  // بتخلي اسم أو ملاحظة حد تظهر لحد تاني على نفس السيرفر.
  const ip = String((req && (req.ip || (req.headers && req.headers['x-forwarded-for']))) || '').split(',')[0].trim();
  const ua = String((req && req.headers && req.headers['user-agent']) || '');
  if (ip || ua) {
    return 's:dev-' + crypto.createHash('sha256').update(ip + '|' + ua).digest('hex').slice(0, 20);
  }
  return 's:anon-' + crypto.randomBytes(10).toString('hex');
}

// محاولتين لكل كتابة: قاعدة الفري تير بترفض/بتعلّق أحيانًا، والعمليات دي idempotent.
async function withRetryOnce(makeQuery, label) {
  let lastError = null;
  for (let attempt = 0; attempt < 2; attempt += 1) {
    try {
      return await makeQuery();
    } catch (error) {
      lastError = error;
      if (attempt === 0) await new Promise((resolve) => setTimeout(resolve, 700));
    }
  }
  console.warn('[store] ' + (label || 'write') + ' failed after retry: ' + String((lastError && lastError.message) || lastError).slice(0, 120));
  throw lastError;
}

// البول بيموت بصمت: الاتصالات القديمة بتفضل محجوزة وكل نداء جديد يستنى فيها
// للأبد (الـ dbdiag بيقول مفيش أي استعلام شغال على القاعدة، يعني النداء لسه ماوصلش).
// الحل: لو النداءات فضلت تضرب timeout، نقفل البول ونفتح واحد جديد نضيف.
function resetPool(reason) {
  const old = pool;
  pool = null;
  try { console.warn('[store] pool reset (' + String(reason || '-').slice(0, 40) + ')'); } catch (_) {}
  if (old) {
    try { Promise.resolve(old.end()).catch(() => null); } catch (_) {}
  }
}

// تشخيص: لما نداء بيتأخر، بنسأل قاعدة البيانات نفسها مين شغال ومين مستني إيه.
// بيتنادى بمعدل محدود عشان اللوج مايتغرقش.
let dbBlockersLoggedAt = 0;
async function logDbBlockers(reason) {
  if (!enabled()) return null;
  if (Date.now() - dbBlockersLoggedAt < 45000) return null;
  dbBlockersLoggedAt = Date.now();
  try {
    const res = await healthyQuery(
      "SELECT pid, state, wait_event_type, wait_event, " +
      "round(extract(epoch from (now() - query_start)))::int AS secs, " +
      "left(replace(query, E'\\n', ' '), 140) AS q " +
      "FROM pg_stat_activity " +
      "WHERE datname = current_database() AND pid <> pg_backend_pid() " +
      "AND state <> 'idle' ORDER BY query_start ASC LIMIT 8"
    );
    const rows = res.rows || [];
    const live = pool || {};
    console.log('[dbdiag] ' + String(reason || '-').slice(0, 40) + ' active=' + rows.length +
      ' total=' + (live.totalCount == null ? '-' : live.totalCount) +
      ' idle=' + (live.idleCount == null ? '-' : live.idleCount) +
      ' waiting=' + (live.waitingCount == null ? '-' : live.waitingCount));
    rows.forEach((r) => {
      console.log('[dbdiag] pid=' + r.pid + ' state=' + String(r.state).slice(0, 24) +
        ' wait=' + String(r.wait_event_type || '-') + '/' + String(r.wait_event || '-') +
        ' secs=' + r.secs + ' q=' + String(r.q || '').slice(0, 140));
    });
    return rows;
  } catch (error) {
    try { console.warn('[dbdiag] failed: ' + String((error && error.message) || error).slice(0, 100)); } catch (_) {}
    return null;
  }
}

// استعلام بفحص اتصال: الاتصال اللي قعد فاضي بيموت من ناحية السيرفر، وpg بيفضل
// فاكره سليم فيسلّمه والنداء يعلّق للأبد. بنعمل نبضة صغيرة على نفس الاتصال قبل
// الاستعلام؛ لو النبضة نفسها اتأخرت، الاتصال ميت → بنقطعه ونجرّب اتصال جديد.
// القاعدة على ٠.١ معالج: لو أكتر من نداءين في نفس اللحظة، كلهم بيقفوا في طابور
// ويضربوا timeout مع بعض. بنخلي نداءين بالكتير يمشوا والباقي يستنى دوره.
const MAX_CONCURRENT_QUERIES = 2;
let activeQueries = 0;
const queryWaiters = [];
function acquireQuerySlot() {
  if (activeQueries < MAX_CONCURRENT_QUERIES) {
    activeQueries += 1;
    return Promise.resolve();
  }
  return new Promise((resolve) => queryWaiters.push(resolve));
}
function releaseQuerySlot() {
  const next = queryWaiters.shift();
  if (next) {
    next();
    return;
  }
  activeQueries = Math.max(0, activeQueries - 1);
}

async function healthyQuery(sql, params) {
  const queuedAt = Date.now();
  await acquireQuerySlot();
  const waited = Date.now() - queuedAt;
  if (waited > 500) {
    try { console.log('[store] queue wait ' + waited + 'ms'); } catch (_) {}
  }
  try {
    return await healthyQueryNow(sql, params);
  } finally {
    releaseQuerySlot();
  }
}

async function healthyQueryNow(sql, params) {
  // تسجيل مؤقت: كل نداء بسطر بداية وسطر نهاية. النداء اللي ليه بداية من غير نهاية
  // هو اللي معلّق — من غير التسجيل ده كنا بنشوف الـtimeout بس ومش عارفين مين السبب.
  const tag = String(sql).replace(/\s+/g, ' ').slice(0, 70);
  const startedAt = Date.now();
  try { console.log('[q+] ' + tag); } catch (_) {}
  try {
    return await healthyQueryInner(sql, params);
  } finally {
    try { console.log('[q-] ' + (Date.now() - startedAt) + 'ms ' + tag); } catch (_) {}
  }
}

async function healthyQueryInner(sql, params) {
  const first = getPool();
  let client = null;
  const connectAt = Date.now();
  try {
    client = await first.connect();
    const connectSpent = Date.now() - connectAt;
    if (connectSpent > 500) {
      try { console.log('[store] connect ' + connectSpent + 'ms'); } catch (_) {}
    }
  } catch (error) {
    // مش اتصال ميت: البول كان مشغول. منقفلش البول على حاجة زي دي،
    // وإلا الطلبات اللي شغالة عليه بتعلّق.
    return first.query(sql, params);
  }
  let probeTimer = null;
  try {
    // الاتصال اللي السيرفر قفله بصمت بيفضل معلّق للأبد من غير مهلة.
    // نبضة بمهلة قصيرة بتلقطه في ثانيتين ونص ونعيد على اتصال جديد.
    await Promise.race([
      client.query('SELECT 1'),
      new Promise((resolve, reject) => {
        probeTimer = setTimeout(() => reject(new Error('probe timeout')), 2500);
      }),
    ]);
  } catch (error) {
    try { client.release(true); } catch (_) {}
    resetPool('dead socket');
    return getPool().query(sql, params);
  } finally {
    if (probeTimer) clearTimeout(probeTimer);
  }
  const queryAt = Date.now();
  try {
    return await client.query(sql, params);
  } finally {
    const querySpent = Date.now() - queryAt;
    if (querySpent > 500) {
      try { console.log('[store] query ' + querySpent + 'ms ' + String(sql).replace(/\s+/g, ' ').slice(0, 60)); } catch (_) {}
    }
    try { client.release(); } catch (_) {}
  }
}

async function addMessage(owner, role, content, conversationId) {
  if (!enabled()) return;
  await init();
  // تشخيص مؤقت: هل النداء بيتنادى أصلًا، والبول حالته إيه في اللحظة دي.
  const startedAt = Date.now();
  const live = pool || {};
  console.log('[addmsg] start role=' + role + ' total=' + (live.totalCount == null ? '-' : live.totalCount) +
    ' idle=' + (live.idleCount == null ? '-' : live.idleCount) +
    ' waiting=' + (live.waitingCount == null ? '-' : live.waitingCount));
  try {
    await withRetryOnce(() => healthyQuery('INSERT INTO messages (owner, role, content, conversation_id) VALUES ($1, $2, $3, $4)', [
      owner,
      role,
      String(content || ''),
      conversationId || null,
    ]), 'addMessage');
  } catch (error) {
    console.log('[addmsg] failed role=' + role + ' after ' + (Date.now() - startedAt) + 'ms');
    throw error;
  }
  console.log('[addmsg] ok role=' + role + ' in ' + (Date.now() - startedAt) + 'ms');
  if (conversationId) await touchConversation(owner, conversationId);
}

// رسالة واحدة = استعلام واحد بدل ٣: الرسالتين + تحديث المحادثة (الوقت والعنوان لو لسه افتراضي).
// القاعدة على ٠.١ معالج، فكل رحلة زيادة بتتحول لثواني انتظار.
async function addExchange(owner, userText, assistantText, conversationId, title) {
  if (!enabled()) return null;
  await init();
  const startedAt = Date.now();
  const userContent = String(userText || '');
  const assistantContent = String(assistantText || '');
  if (!conversationId) {
    await healthyQuery(
      'INSERT INTO messages (owner, role, content, conversation_id) VALUES ($1, $2, $3, $4), ($1, $5, $6, $4)',
      [owner, 'user', userContent, null, 'assistant', assistantContent]
    );
    return null;
  }
  const res = await healthyQuery(
    `WITH ins AS (
       INSERT INTO messages (owner, role, content, conversation_id)
       VALUES ($1, 'user', $2, $4), ($1, 'assistant', $3, $4)
       RETURNING id
     )
     UPDATE conversations SET updated_at = now(),
       title = CASE WHEN (title IS NULL OR title = '' OR title = 'محادثة جديدة') THEN $5 ELSE title END
     WHERE owner = $1 AND id = $4`,
    [owner, userContent, assistantContent, conversationId, String(title || 'محادثة').slice(0, 60)]
  );
  const spent = Date.now() - startedAt;
  console.log('[store] addExchange ok in ' + spent + 'ms rows=' + (res.rowCount || 0));
  return res.rowCount || 0;
}

async function listConversations(owner) {
  if (!enabled()) return [];
  await init();
  const res = await healthyQuery(
    `SELECT c.id, c.title, c.updated_at,
            (SELECT count(*) FROM messages m WHERE m.owner = c.owner AND m.conversation_id = c.id) AS message_count
       FROM conversations c WHERE c.owner = $1 ORDER BY c.updated_at DESC LIMIT 100`,
    [owner]
  );
  return res.rows.map((row) => ({
    id: row.id,
    title: row.title,
    updatedAt: row.updated_at,
    messageCount: Number(row.message_count || 0),
  }));
}

async function searchConversations(owner, term) {
  if (!enabled()) return [];
  await init();
  const like = '%' + String(term).replace(/[%_]/g, '') + '%';
  const res = await healthyQuery(
    `SELECT c.id, c.title, c.updated_at,
            (SELECT count(*) FROM messages m WHERE m.owner = c.owner AND m.conversation_id = c.id) AS message_count
       FROM conversations c
      WHERE c.owner = $1
        AND (c.title ILIKE $2 OR EXISTS (
              SELECT 1 FROM messages m2
               WHERE m2.owner = c.owner AND m2.conversation_id = c.id AND m2.content ILIKE $2))
      ORDER BY c.updated_at DESC LIMIT 100`,
    [owner, like]
  );
  return res.rows.map((row) => ({
    id: row.id,
    title: row.title,
    updatedAt: row.updated_at,
    messageCount: Number(row.message_count || 0),
  }));
}

async function ensureConversation(owner, id, title) {
  if (!enabled()) return null;
  await init();
  await healthyQuery(
    `INSERT INTO conversations (id, owner, title) VALUES ($1, $2, $3)
     ON CONFLICT (owner, id) DO UPDATE SET title = COALESCE(NULLIF(conversations.title, ''), EXCLUDED.title)`,
    [id, owner, String(title || 'محادثة').slice(0, 120)]
  );
  return id;
}

async function touchConversation(owner, id) {
  if (!enabled()) return;
  await init();
  await healthyQuery('UPDATE conversations SET updated_at = now() WHERE owner = $1 AND id = $2', [owner, id]);
}

// تسمية المحادثة لو لسه بعنوانها الافتراضي، في استعلام واحد.
async function renameIfDefault(owner, id, title) {
  if (!enabled()) return null;
  await init();
  const res = await healthyQuery(
    `UPDATE conversations SET title = $3, updated_at = now()
      WHERE owner = $1 AND id = $2
        AND (title IS NULL OR title = '' OR title = 'محادثة جديدة')`,
    [owner, id, String(title || 'محادثة').slice(0, 60)]
  );
  return res.rowCount || 0;
}

async function renameConversation(owner, id, title) {
  if (!enabled()) return;
  await init();
  await healthyQuery('UPDATE conversations SET title = $3, updated_at = now() WHERE owner = $1 AND id = $2', [
    owner,
    id,
    String(title || '').slice(0, 120),
  ]);
}

async function deleteConversation(owner, id) {
  if (!enabled()) return;
  await init();
  await healthyQuery('DELETE FROM messages WHERE owner = $1 AND conversation_id = $2', [owner, id]);
  await healthyQuery('DELETE FROM conversations WHERE owner = $1 AND id = $2', [owner, id]);
}

async function conversationMessages(owner, id, limit = 200) {
  if (!enabled()) return [];
  await init();
  const res = await healthyQuery(
    'SELECT role, content, created_at FROM messages WHERE owner = $1 AND conversation_id = $2 ORDER BY id ASC LIMIT $3',
    [owner, id, limit]
  );
  return res.rows;
}

// استعلام خام للقراءة بس (تشخيص): ممنوع أي كتابة من هنا.
async function rawQuery(sql) {
  if (!enabled()) return [];
  await init();
  const result = await healthyQuery(String(sql));
  return result.rows || [];
}

async function searchMessages(owner, term, limit = 12) {
  if (!enabled()) return [];
  const clean = String(term || '').trim();
  const params = [owner];
  let where = 'owner = $1';
  const words = clean.split(/\s+/).filter((word) => word.length >= 3).slice(0, 4);
  if (words.length) {
    // العربي بيتكتب بأكتر من شكل: «مالية» و«ماليه» و«المالية». بندور بكل الأشكال
    // عشان الرجوع لكلام قديم مايفوّتش رسالة اتكتبت بشكل تاني.
    const variantsOf = (word) => {
      const bare = word.replace(/^ال/, '');
      const forms = [word, bare, word.replace(/ة/g, 'ه'), word.replace(/ه/g, 'ة'), bare.replace(/ة/g, 'ه'), bare.replace(/ه/g, 'ة')];
      return forms.filter((form, index) => form.length >= 3 && forms.indexOf(form) === index).slice(0, 5);
    };
    const clauses = [];
    words.forEach((word) => {
      const group = variantsOf(word).map((form) => {
        params.push('%' + form + '%');
        return 'content ILIKE $' + (params.length);
      });
      if (group.length) clauses.push('(' + group.join(' OR ') + ')');
    });
    where += ' AND (' + clauses.join(' OR ') + ')';
  }
  params.push(limit);
  const result = await healthyQuery(
    'SELECT role, content, created_at, conversation_id FROM messages WHERE ' + where + ' ORDER BY id DESC LIMIT $' + params.length,
    params
  );
  return (result.rows || []).map((row) => ({
    role: row.role,
    content: row.content,
    at: row.created_at,
    conversationId: row.conversation_id,
  }));
}

async function recentMessages(owner, limit = 40, conversationId) {
  if (!enabled()) return [];
  await init();
  if (conversationId) {
    const rows = await conversationMessages(owner, conversationId, limit);
    return rows.slice(-limit);
  }
  const res = await healthyQuery(
    'SELECT role, content, created_at FROM (SELECT role, content, created_at, id FROM messages WHERE owner = $1 ORDER BY id DESC LIMIT $2) t ORDER BY id ASC',
    [owner, limit]
  );
  return res.rows;
}

async function clearMessages(owner) {
  if (!enabled()) return;
  await init();
  await healthyQuery('DELETE FROM messages WHERE owner = $1', [owner]);
}

async function saveReminder(owner, item) {
  if (!enabled()) return;
  await init();
  await withRetryOnce(() => healthyQuery(
    'INSERT INTO reminders (id, owner, text, due_at) VALUES ($1, $2, $3, $4) ON CONFLICT (id) DO UPDATE SET owner = $2, text = $3, due_at = $4',
    [item.id, owner, item.text, item.dueAt]
  ), 'saveReminder');
}

async function listReminders(owner) {
  if (!enabled()) return [];
  await init();
  const res = await healthyQuery('SELECT id, text, due_at FROM reminders WHERE owner = $1 ORDER BY due_at ASC', [owner]);
  return res.rows.map((row) => ({ id: row.id, text: row.text, dueAt: Number(row.due_at) }));
}

// تعديلات الخريطة (بند ٦١): لون أو ملاحظة على فرع.
async function saveMapEdit(owner, mapId, kind, target, value) {
  if (!enabled()) return null;
  await init();
  const id = 'edt' + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
  await healthyQuery(
    'INSERT INTO map_edits (id, owner, map_id, kind, target, value) VALUES ($1, $2, $3, $4, $5, $6)',
    [id, owner, mapId, kind, String(target || '').slice(0, 120), String(value || '').slice(0, 300)]
  );
  return { id: id };
}

async function listMapEdits(owner, mapId) {
  if (!enabled()) return [];
  await init();
  const res = await healthyQuery(
    'SELECT kind, target, value FROM map_edits WHERE owner = $1 AND map_id = $2 ORDER BY created_at ASC',
    [owner, mapId]
  );
  return res.rows.map((row) => ({ kind: row.kind, target: row.target, value: row.value }));
}

// خرائط المحاضرات (بند ٧٤): بتتحفظ عشان الدمج يحافظ على مصدر كل فرع.
async function saveLectureMap(owner, title, body) {
  if (!enabled()) return null;
  await init();
  const id = 'map' + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
  await healthyQuery('INSERT INTO lecture_maps (id, owner, title, body) VALUES ($1, $2, $3, $4)', [id, owner, String(title || '').slice(0, 120), String(body || '').slice(0, 6000)]);
  return { id: id };
}

async function listLectureMaps(owner, limit) {
  if (!enabled()) return [];
  await init();
  const res = await healthyQuery(
    'SELECT id, title, body, created_at FROM lecture_maps WHERE owner = $1 ORDER BY created_at ASC LIMIT $2',
    [owner, Math.min(Math.max(Number(limit) || 10, 1), 30)]
  );
  return res.rows.map((row) => ({ id: row.id, title: row.title, body: row.body, createdAt: row.created_at }));
}

// أرشيف أفكار الفيديو (بند ٥٠): حفظ وبحث بالكلمات جوه الفكرة نفسها.
async function saveVideoIdea(owner, body, embedding) {
  if (!enabled()) return null;
  await init();
  const id = 'vid' + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
  await healthyQuery(
    'INSERT INTO video_ideas (id, owner, body, embedding) VALUES ($1, $2, $3, $4::jsonb)',
    [id, owner, String(body || '').slice(0, 2000), Array.isArray(embedding) && embedding.length ? JSON.stringify(embedding) : null]
  );
  return { id: id };
}

async function listVideoIdeas(owner, limit) {
  if (!enabled()) return [];
  await init();
  const res = await healthyQuery(
    'SELECT id, body, created_at FROM video_ideas WHERE owner = $1 ORDER BY created_at DESC LIMIT $2',
    [owner, Math.min(Math.max(Number(limit) || 10, 1), 30)]
  );
  return res.rows.map((row) => ({ id: row.id, body: row.body, createdAt: row.created_at }));
}

async function listVideoIdeasWithEmbeddings(owner, limit) {
  if (!enabled()) return [];
  await init();
  const res = await healthyQuery(
    'SELECT id, body, embedding FROM video_ideas WHERE owner = $1 AND embedding IS NOT NULL ORDER BY created_at DESC LIMIT $2',
    [owner, Math.min(Math.max(Number(limit) || 500, 1), 1000)]
  );
  return res.rows.map((row) => ({ id: row.id, body: row.body, embedding: row.embedding }));
}

// تعبئة كاش المتجهات للأفكار اللي اتسجلت قبل ما البحث الدلالي يشتغل.
async function setVideoIdeaEmbedding(owner, id, embedding) {
  if (!enabled()) return false;
  if (!Array.isArray(embedding) || !embedding.length) return false;
  await init();
  await healthyQuery(
    'UPDATE video_ideas SET embedding = $3::jsonb WHERE owner = $1 AND id = $2',
    [owner, id, JSON.stringify(embedding)]
  );
  return true;
}

async function searchVideoIdeas(owner, words, limit) {
  if (!enabled()) return [];
  const list = (Array.isArray(words) ? words : []).map((word) => String(word || '').trim()).filter((word) => word.length >= 2).slice(0, 8);
  if (!list.length) return [];
  await init();
  const params = [owner];
  const clauses = list.map((word) => {
    params.push('%' + word + '%');
    return 'body ILIKE $' + params.length;
  });
  params.push(Math.min(Math.max(Number(limit) || 8, 1), 30));
  const res = await healthyQuery(
    'SELECT id, body, created_at FROM video_ideas WHERE owner = $1 AND (' + clauses.join(' OR ') + ') ORDER BY created_at DESC LIMIT $' + params.length,
    params
  );
  return res.rows.map((row) => ({ id: row.id, body: row.body, createdAt: row.created_at }));
}

// نسخ السكريبت: كل حفظ بيتسجل لوحده عشان الرجوع لأي نسخة والمقارنة.
async function saveScriptVersion(owner, title, body) {
  if (!enabled()) return null;
  await init();
  const id = 'scr' + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
  await healthyQuery('INSERT INTO script_versions (id, owner, title, body) VALUES ($1, $2, $3, $4)', [id, owner, String(title || '').slice(0, 120), String(body || '')]);
  return { id: id };
}

async function listScriptVersions(owner, limit) {
  if (!enabled()) return [];
  await init();
  const res = await healthyQuery(
    'SELECT id, title, body, created_at FROM script_versions WHERE owner = $1 ORDER BY created_at DESC LIMIT $2',
    [owner, Math.min(Math.max(Number(limit) || 10, 1), 30)]
  );
  return res.rows.map((row) => ({ id: row.id, title: row.title, body: row.body, createdAt: row.created_at }));
}

// مشاهد الفيديو المحفوظة: عشان لو الـinstance اتريستارت الوظيفة تكمّل من آخر مشهد جاهز.
async function saveStoryScene(jobId, idx, scene) {
  if (!enabled() || !jobId) return;
  await init();
  await healthyQuery(
    `INSERT INTO story_scenes (job_id, idx, image, audio, audio_mime, caption)
     VALUES ($1, $2, $3, $4, $5, $6)
     ON CONFLICT (job_id, idx) DO UPDATE SET image = $3, audio = $4, audio_mime = $5, caption = $6`,
    [jobId, Number(idx), (scene && scene.imageDataUrl) || null, (scene && scene.audioBase64) || null, (scene && scene.audioMime) || null, (scene && scene.caption) || '']
  );
}

async function listStoryScenes(jobId) {
  if (!enabled() || !jobId) return [];
  await init();
  const res = await healthyQuery('SELECT idx, image, audio, audio_mime, caption FROM story_scenes WHERE job_id = $1 ORDER BY idx ASC', [jobId]);
  return res.rows.map((row) => ({ idx: Number(row.idx), image: row.image, audio: row.audio, audioMime: row.audio_mime, caption: row.caption }));
}

async function clearStoryScenes(jobId) {
  if (!enabled() || !jobId) return;
  await init();
  await healthyQuery('DELETE FROM story_scenes WHERE job_id = $1', [jobId]);
}

async function bumpMistake(owner, topic, detail) {
  if (!enabled()) return null;
  await init();
  const found = await healthyQuery(
    'SELECT id, count FROM mistakes WHERE owner = $1 AND topic = $2 LIMIT 1',
    [owner, topic]
  );
  if (found.rows.length) {
    const row = found.rows[0];
    await healthyQuery(
      "UPDATE mistakes SET count = count + 1, detail = COALESCE(NULLIF($2, ''), detail) WHERE id = $1",
      [row.id, detail || '']
    );
    return { id: row.id, topic: topic, count: Number(row.count) + 1 };
  }
  const id = 'mst' + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
  await healthyQuery('INSERT INTO mistakes (id, owner, topic, detail) VALUES ($1, $2, $3, $4)', [id, owner, topic, detail || '']);
  return { id: id, topic: topic, count: 1 };
}

async function listMistakes(owner, limit) {
  if (!enabled()) return [];
  await init();
  const res = await healthyQuery(
    'SELECT id, topic, detail, count FROM mistakes WHERE owner = $1 ORDER BY count DESC, created_at DESC LIMIT $2',
    [owner, Math.min(Math.max(Number(limit) || 10, 1), 30)]
  );
  return res.rows.map((row) => ({ id: row.id, topic: row.topic, detail: row.detail, count: Number(row.count) }));
}

async function saveTask(owner, item) {
  if (!enabled()) return;
  await init();
  await healthyQuery(
    'INSERT INTO tasks (id, owner, text, done) VALUES ($1, $2, $3, $4) ON CONFLICT (id) DO UPDATE SET owner = $2, text = $3, done = $4',
    [item.id, owner, item.text, Boolean(item.done)]
  );
}

async function listTasks(owner, includeDone) {
  if (!enabled()) return [];
  await init();
  const sql = includeDone
    ? 'SELECT id, text, done FROM tasks WHERE owner = $1 ORDER BY created_at ASC'
    : 'SELECT id, text, done FROM tasks WHERE owner = $1 AND done = false ORDER BY created_at ASC';
  const res = await healthyQuery(sql, [owner]);
  return res.rows.map((row) => ({ id: row.id, text: row.text, done: Boolean(row.done) }));
}

async function deleteTask(owner, id) {
  if (!enabled()) return;
  await init();
  await healthyQuery('DELETE FROM tasks WHERE owner = $1 AND id = $2', [owner, id]);
}

async function saveProgress(owner, table) {
  if (!enabled()) return table;
  await init();
  await withRetryOnce(() => healthyQuery(
    `INSERT INTO progress_tables (id, owner, conversation_id, kind, title, items)
     VALUES ($1, $2, $3, $4, $5, $6::jsonb)
     ON CONFLICT (id) DO UPDATE SET owner = $2, items = $6::jsonb, title = $5, updated_at = now()`,
    [table.id, owner, table.conversationId || null, table.kind, table.title || '', JSON.stringify(table.items || [])]
  ), 'saveProgress');
  return table;
}

async function listProgress(owner, conversationId) {
  if (!enabled()) return [];
  await init();
  const res = conversationId
    ? await healthyQuery(
        'SELECT id, conversation_id, kind, title, items FROM progress_tables WHERE owner = $1 AND conversation_id = $2 ORDER BY created_at ASC',
        [owner, conversationId]
      )
    : await healthyQuery('SELECT id, conversation_id, kind, title, items FROM progress_tables WHERE owner = $1 ORDER BY created_at ASC LIMIT 200', [owner]);
  return res.rows.map((row) => ({
    id: row.id,
    conversationId: row.conversation_id,
    kind: row.kind,
    title: row.title,
    items: row.items || [],
  }));
}

async function updateProgressItems(owner, id, items) {
  if (!enabled()) return;
  await init();
  await healthyQuery('UPDATE progress_tables SET items = $3::jsonb, updated_at = now() WHERE owner = $1 AND id = $2', [
    owner,
    id,
    JSON.stringify(items || []),
  ]);
}

async function deleteProgress(owner, id) {
  if (!enabled()) return;
  await init();
  await healthyQuery('DELETE FROM progress_tables WHERE owner = $1 AND id = $2', [owner, id]);
}

async function bumpUsage(owner, kind) {
  if (!enabled()) return null;
  await init();
  const column = kind === 'images' ? 'images' : (kind === 'heavy' ? 'heavy' : 'messages');
  await healthyQuery(
    `INSERT INTO usage_daily (owner, day, ${column}) VALUES ($1, CURRENT_DATE, 1)
     ON CONFLICT (owner, day) DO UPDATE SET ${column} = usage_daily.${column} + 1`,
    [owner]
  );
  return usageToday(owner);
}

async function usageToday(owner) {
  if (!enabled()) return { messages: 0, images: 0, heavy: 0 };
  await init();
  const res = await healthyQuery(
    'SELECT messages, images, heavy FROM usage_daily WHERE owner = $1 AND day = CURRENT_DATE',
    [owner]
  );
  const row = res.rows[0];
  return {
    messages: row ? Number(row.messages) : 0,
    images: row ? Number(row.images) : 0,
    heavy: row ? Number(row.heavy || 0) : 0,
  };
}

// قراءة إعداد سيرفر (مش بيتبعت لأي عميل، وبيتقرا في السيرفر بس).
async function getConfig(name) {
  if (!enabled()) return '';
  await init();
  const found = await healthyQuery('SELECT value FROM app_config WHERE name = $1', [String(name)]);
  const row = found.rows[0];
  return row ? String(row.value || '') : '';
}

async function setConfig(name, value) {
  if (!enabled()) return false;
  await init();
  await healthyQuery(
    `INSERT INTO app_config (name, value, updated_at) VALUES ($1, $2, now())
     ON CONFLICT (name) DO UPDATE SET value = $2, updated_at = now()`,
    [String(name), String(value)]
  );
  return true;
}

async function clearReminders(owner) {
  if (!enabled()) return 0;
  await init();
  const res = await healthyQuery('DELETE FROM reminders WHERE owner = $1', [owner]);
  return res.rowCount || 0;
}

async function deleteReminder(owner, id) {
  if (!enabled()) return;
  await init();
  await healthyQuery('DELETE FROM reminders WHERE owner = $1 AND id = $2', [owner, id]);
}

// ---------- نصوص التسجيلات ----------
async function saveTranscript(owner, title, body) {
  if (!enabled() || !owner) return null;
  const text = String(body || '').trim();
  if (!text) return null;
  await init();
  const res = await healthyQuery(
    'INSERT INTO transcripts (owner, title, body) VALUES ($1,$2,$3) RETURNING id',
    [owner, String(title || 'تسجيل').slice(0, 120), text.slice(0, 200000)]
  );
  return { id: String(res.rows[0].id), title: String(title || 'تسجيل'), length: text.length };
}

async function listTranscripts(owner, limit = 30) {
  if (!enabled() || !owner) return [];
  await init();
  const res = await healthyQuery(
    'SELECT id, title, length(body) AS len, created_at FROM transcripts WHERE owner = $1 ORDER BY id DESC LIMIT $2',
    [owner, Math.max(1, Math.min(Number(limit) || 30, 100))]
  );
  return res.rows.map((row) => ({ id: String(row.id), title: row.title, length: row.len, createdAt: row.created_at }));
}

// بيدور جوّه نصوص التسجيلات ويرجّع الجملة اللي فيها الكلمة مع اللي قبلها وبعدها.
async function searchTranscripts(owner, term, limit = 8) {
  if (!enabled() || !owner) return [];
  const clean = String(term || '').trim();
  if (!clean) return [];
  await init();
  const cap = Math.max(1, Math.min(Number(limit) || 8, 30));
  const res = await healthyQuery(
    'SELECT id, title, body FROM transcripts WHERE owner = $1 ORDER BY id DESC LIMIT 50',
    [owner]
  );
  // المطابقة في الكود مش في SQL: العربي بيتكتب بأشكال مختلفة
  // (الميتوكوندريا / ميتوكندريا / الميتوكندريا) و«ال» التعريف بتكسر البحث الحرفي.
  const normalizeArabic = (text) => String(text || '')
    .replace(/[\u064B-\u0652\u0670]/g, '')
    .replace(/[أإآ]/g, 'ا')
    .replace(/ى/g, 'ي')
    .replace(/ة/g, 'ه')
    .replace(/\s+/g, ' ')
    .trim();
  const words = normalizeArabic(clean)
    .split(' ')
    .filter((word) => word.length >= 2)
    .map((word) => word.replace(/^ال/, ''))
    .filter(Boolean)
    .slice(0, 4);
  if (!words.length) return [];
  const hits = [];
  for (const row of res.rows) {
    const body = String(row.body || '');
    const haystack = normalizeArabic(body);
    for (const word of words) {
      const at = haystack.indexOf(word);
      if (at === -1) continue;
      const from = Math.max(0, at - 90);
      hits.push({
        id: String(row.id),
        title: row.title,
        snippet: body.slice(from, Math.min(body.length, at + 140)).replace(/\s+/g, ' ').trim(),
      });
      break;
    }
  }
  return hits.slice(0, cap);
}

// ---------- المهام الطويلة ----------
async function saveJob(job) {
  if (!enabled() || !job || !job.id) return null;
  await init();
  await healthyQuery(
    `INSERT INTO jobs (id, owner, conversation_id, kind, title, steps, cursor, status)
     VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7,$8)
     ON CONFLICT (id) DO UPDATE SET steps = $6::jsonb, cursor = $7, status = $8, title = $5, updated_at = now()`,
    [job.id, job.owner, job.conversationId || null, job.kind || 'plan', job.title || '',
     JSON.stringify(job.steps || []), Number(job.cursor) || 0, job.status || 'running']
  );
  return job;
}

async function latestOpenJob(owner) {
  if (!enabled() || !owner) return null;
  await init();
  const res = await healthyQuery(
    "SELECT id, conversation_id, kind, title, steps, cursor, status, updated_at FROM jobs WHERE owner = $1 AND status = 'running' ORDER BY updated_at DESC LIMIT 1",
    [owner]
  );
  const row = res.rows[0];
  if (!row) return null;
  return {
    id: row.id,
    conversationId: row.conversation_id,
    kind: row.kind,
    title: row.title,
    steps: row.steps || [],
    cursor: row.cursor || 0,
    status: row.status,
    updatedAt: row.updated_at,
  };
}

// إيقاف مهمة طويلة: بنقفلها بحالة canceled بدل ما تفضل «شغالة» للأبد.
async function cancelJob(owner, id) {
  if (!enabled() || !owner || !id) return false;
  await init();
  const res = await healthyQuery(
    "UPDATE jobs SET status = 'canceled', updated_at = now() WHERE owner = $1 AND id = $2 AND status = 'running'",
    [owner, id]
  );
  return res.rowCount > 0;
}

async function advanceJob(owner, id, cursor, status) {
  if (!enabled() || !owner || !id) return false;
  await init();
  const res = await healthyQuery(
    'UPDATE jobs SET cursor = $1, status = $2, updated_at = now() WHERE owner = $3 AND id = $4',
    [Number(cursor) || 0, status || 'running', owner, id]
  );
  return res.rowCount > 0;
}

// ---------- مواد التعلّم ----------
// البذرة من ملف في الريبو، والتكرار ممنوع (نفس الـid بيحدّث النص بس).
async function seedStyleMaterial(items) {
  if (!enabled() || !Array.isArray(items) || !items.length) return 0;
  await init();
  const db = getPool();
  let saved = 0;
  for (const item of items) {
    if (!item || !item.id || !item.body) continue;
    const res = await db.query(
      `INSERT INTO style_material (id, kind, title, body, source) VALUES ($1,$2,$3,$4,$5)
       ON CONFLICT (id) DO UPDATE SET kind = $2, title = $3, body = $4, source = $5`,
      [String(item.id), String(item.kind || 'rule'), String(item.title || ''), String(item.body), String(item.source || '')]
    );
    if (res.rowCount) saved += 1;
  }
  return saved;
}

async function listStyleMaterial(kinds) {
  if (!enabled()) return [];
  await init();
  const wanted = Array.isArray(kinds) && kinds.length ? kinds : null;
  const res = await healthyQuery(
    wanted
      ? 'SELECT id, kind, title, body, source FROM style_material WHERE kind = ANY($1) ORDER BY kind, id'
      : 'SELECT id, kind, title, body, source FROM style_material ORDER BY kind, id',
    wanted ? [wanted] : []
  );
  return res.rows || [];
}

async function countStyleMaterial() {
  if (!enabled()) return 0;
  await init();
  const res = await healthyQuery('SELECT count(*)::int AS n FROM style_material');
  return (res.rows[0] && res.rows[0].n) || 0;
}

// ---------- قاموس المذاكرة ----------
async function saveDictionaryTerm(owner, term, definition) {
  if (!enabled() || !owner) return null;
  await init();
  const cleanTerm = String(term || '').trim().slice(0, 120);
  if (!cleanTerm) return null;
  const db = getPool();
  // نفس المصطلح مرتين: بنحدّث الشرح بدل ما نكرره.
  const existing = await db.query(
    'SELECT id FROM dictionary WHERE owner = $1 AND lower(term) = lower($2) LIMIT 1',
    [owner, cleanTerm]
  );
  if (existing.rows.length) {
    const id = existing.rows[0].id;
    await db.query('UPDATE dictionary SET definition = $1 WHERE id = $2 AND owner = $3', [
      String(definition || '').trim().slice(0, 2000),
      id,
      owner,
    ]);
    return { id: String(id), term: cleanTerm, updated: true };
  }
  const inserted = await db.query(
    'INSERT INTO dictionary (owner, term, definition) VALUES ($1, $2, $3) RETURNING id',
    [owner, cleanTerm, String(definition || '').trim().slice(0, 2000)]
  );
  return { id: String(inserted.rows[0].id), term: cleanTerm, updated: false };
}

async function listDictionary(owner, limit) {
  if (!enabled() || !owner) return [];
  await init();
  const db = getPool();
  const rows = await db.query(
    'SELECT id, term, definition, created_at FROM dictionary WHERE owner = $1 ORDER BY id DESC LIMIT $2',
    [owner, Math.max(1, Math.min(Number(limit) || 100, 300))]
  );
  return rows.rows.map((row) => ({
    id: String(row.id),
    term: row.term,
    definition: row.definition,
    createdAt: row.created_at,
  }));
}

async function deleteDictionaryTerm(owner, id) {
  if (!enabled() || !owner) return false;
  await init();
  const db = getPool();
  const res = await db.query('DELETE FROM dictionary WHERE owner = $1 AND id = $2', [owner, id]);
  return res.rowCount > 0;
}

// ---------- مساحة المشاريع: ملفات وملاحظات لكل مشروع ----------
function projectId(name) {
  // معرّف ASCII بس: الاسم العربي في الـURL كان بيكسر الطلبات.
  const hash = crypto.createHash('sha1').update(String(name || '') + ':' + Date.now()).digest('hex').slice(0, 12);
  return 'p-' + hash;
}

async function createProject(owner, name) {
  if (!enabled()) return null;
  await init();
  const clean = String(name || '').trim().slice(0, 80);
  if (!clean) return null;
  const existing = await findProjectByName(owner, clean);
  if (existing) return existing;
  const id = projectId(clean);
  const ins = await healthyQuery(
    'INSERT INTO projects (id, owner, name) VALUES ($1,$2,$3) ON CONFLICT (owner, id) DO NOTHING',
    [id, owner, clean],
  );
  return { id, name: clean, items: 0 };
}

async function findProjectByName(owner, name) {
  if (!enabled()) return null;
  await init();
  const res = await healthyQuery(
    'SELECT id, name FROM projects WHERE owner = $1 AND lower(name) = lower($2) LIMIT 1',
    [owner, String(name || '').trim()],
  );
  return res.rows[0] || null;
}

async function listProjects(owner) {
  if (!enabled()) return [];
  await init();
  const res = await healthyQuery(
    `SELECT p.id, p.name, p.updated_at,
            (SELECT count(*) FROM project_items i WHERE i.owner = p.owner AND i.project_id = p.id) AS items
       FROM projects p WHERE p.owner = $1 ORDER BY p.updated_at DESC LIMIT 50`,
    [owner],
  );
  return res.rows.map((row) => ({ id: row.id, name: row.name, items: Number(row.items) || 0, updatedAt: row.updated_at }));
}

async function addProjectItem(owner, projectIdValue, { kind = 'note', name = '', body = '', mimeType = '', status = '' } = {}) {
  if (!enabled()) return null;
  await init();
  const project = await healthyQuery('SELECT id FROM projects WHERE owner = $1 AND id = $2 LIMIT 1', [owner, projectIdValue]);
  if (!project.rows.length) return null;
  // منع التكرار: نفس العنصر بالحرف خلال ١٥ ثانية (إعادة محاولة/دبل كليك) مبيتسجلش مرتين.
  const dup = await healthyQuery(
    `SELECT id FROM project_items
      WHERE owner = $1 AND project_id = $2 AND kind = $3 AND name = $4 AND body = $5
        AND created_at > now() - interval '15 seconds'
      LIMIT 1`,
    [owner, projectIdValue, kind, String(name).slice(0, 120), String(body)],
  );
  if (dup.rows.length) return { id: dup.rows[0].id, duplicate: true };
  const res = await healthyQuery(
    'INSERT INTO project_items (owner, project_id, kind, name, body, mime_type, status) VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING id, created_at',
    [owner, projectIdValue, kind, String(name).slice(0, 120), String(body), String(mimeType).slice(0, 80), String(status).slice(0, 40)],
  );
  await healthyQuery('UPDATE projects SET updated_at = now() WHERE owner = $1 AND id = $2', [owner, projectIdValue]);
  return { id: res.rows[0].id, createdAt: res.rows[0].created_at };
}

async function projectWithItems(owner, projectIdValue) {
  if (!enabled()) return null;
  await init();
  const project = await healthyQuery('SELECT id, name FROM projects WHERE owner = $1 AND id = $2 LIMIT 1', [owner, projectIdValue]);
  if (!project.rows.length) return null;
  const items = await healthyQuery(
    'SELECT id, kind, name, body, mime_type, status, created_at FROM project_items WHERE owner = $1 AND project_id = $2 ORDER BY id ASC LIMIT 200',
    [owner, projectIdValue],
  );
  return {
    id: project.rows[0].id,
    name: project.rows[0].name,
    items: items.rows.map((row) => ({
      id: row.id,
      kind: row.kind,
      name: row.name,
      body: row.body,
      mimeType: row.mime_type,
      status: row.status,
      createdAt: row.created_at,
    })),
  };
}

async function deleteProject(owner, projectIdValue) {
  if (!enabled()) return false;
  await init();
  await healthyQuery('DELETE FROM project_items WHERE owner = $1 AND project_id = $2', [owner, projectIdValue]);
  const res = await healthyQuery('DELETE FROM projects WHERE owner = $1 AND id = $2', [owner, projectIdValue]);
  return (res.rowCount || 0) > 0;
}

async function setProjectItemStatus(owner, projectIdValue, itemId, status) {
  if (!enabled()) return false;
  await init();
  const res = await healthyQuery(
    'UPDATE project_items SET status = $4 WHERE owner = $1 AND project_id = $2 AND id = $3',
    [owner, projectIdValue, itemId, String(status || '').slice(0, 40)],
  );
  return (res.rowCount || 0) > 0;
}

// ---------- دفتر القرارات: القرار وسببه والبدائل ----------
async function addDecision(owner, { decision = '', reason = '', alternatives = '' } = {}) {
  if (!enabled()) return null;
  await init();
  const clean = String(decision || '').trim().slice(0, 500);
  if (!clean) return null;
  const res = await healthyQuery(
    'INSERT INTO decisions (owner, decision, reason, alternatives) VALUES ($1,$2,$3,$4) RETURNING id, created_at',
    [owner, clean, String(reason || '').slice(0, 800), String(alternatives || '').slice(0, 800)],
  );
  return { id: res.rows[0].id, createdAt: res.rows[0].created_at };
}

async function listDecisions(owner, limit = 20) {
  if (!enabled()) return [];
  await init();
  const res = await healthyQuery(
    'SELECT id, decision, reason, alternatives, created_at FROM decisions WHERE owner = $1 ORDER BY id DESC LIMIT $2',
    [owner, Math.max(1, Math.min(Number(limit) || 20, 100))],
  );
  return res.rows.map((row) => ({ id: row.id, decision: row.decision, reason: row.reason, alternatives: row.alternatives, createdAt: row.created_at }));
}

async function getDecision(owner, id) {
  if (!enabled()) return null;
  await init();
  const res = await healthyQuery(
    'SELECT id, decision, reason, alternatives, created_at FROM decisions WHERE owner = $1 AND id = $2 LIMIT 1',
    [owner, id],
  );
  if (!res.rows.length) return null;
  const row = res.rows[0];
  return { id: row.id, decision: row.decision, reason: row.reason, alternatives: row.alternatives, createdAt: row.created_at };
}

// ---------- تصدير البيانات وحذفها ----------
async function exportOwnerData(owner) {
  if (!enabled() || !owner) return null;
  await init();
  const db = getPool();
  const [memory, conversations, messages, projects, items, decisions, reminders, transcripts, progress] = await Promise.all([
    db.query('SELECT name, notes, updated_at FROM user_memory WHERE owner = $1', [owner]).catch(() => ({ rows: [] })),
    db.query('SELECT id, title, created_at, updated_at FROM conversations WHERE owner = $1 ORDER BY updated_at DESC LIMIT 500', [owner]).catch(() => ({ rows: [] })),
    db.query('SELECT conversation_id, role, content, created_at FROM messages WHERE owner = $1 ORDER BY id ASC LIMIT 5000', [owner]).catch(() => ({ rows: [] })),
    db.query('SELECT id, name, created_at FROM projects WHERE owner = $1', [owner]).catch(() => ({ rows: [] })),
    db.query('SELECT project_id, kind, name, body, mime_type, status, created_at FROM project_items WHERE owner = $1 ORDER BY id ASC LIMIT 2000', [owner]).catch(() => ({ rows: [] })),
    db.query('SELECT id, decision, reason, alternatives, created_at FROM decisions WHERE owner = $1 ORDER BY id ASC', [owner]).catch(() => ({ rows: [] })),
    db.query('SELECT * FROM reminders WHERE owner = $1', [owner]).catch(() => ({ rows: [] })),
    db.query('SELECT id, title, created_at FROM transcripts WHERE owner = $1 ORDER BY id DESC', [owner]).catch(() => ({ rows: [] })),
    db.query('SELECT id, kind, title, items FROM progress_tables WHERE owner = $1', [owner]).catch(() => ({ rows: [] })),
  ]);
  return {
    exportedAt: new Date().toISOString(),
    memory: memory.rows[0] || null,
    conversations: conversations.rows,
    messages: messages.rows,
    projects: projects.rows,
    projectItems: items.rows,
    decisions: decisions.rows,
    reminders: reminders.rows,
    transcripts: transcripts.rows,
    progressTables: progress.rows,
  };
}

async function deleteOwnerData(owner) {
  if (!enabled() || !owner) return null;
  await init();
  const db = getPool();
  const tables = ['messages', 'conversations', 'project_items', 'projects', 'decisions', 'reminders', 'transcripts', 'progress_tables', 'dictionary', 'style_material', 'user_memory', 'usage_daily'];
  const removed = {};
  for (const table of tables) {
    try {
      const res = await db.query('DELETE FROM ' + table + ' WHERE owner = $1', [owner]);
      removed[table] = res.rowCount || 0;
    } catch (_) { removed[table] = null; }
  }
  return removed;
}

async function setDeviceToken(owner, token) {
  if (!enabled()) return false;
  await init();
  await healthyQuery(
    `INSERT INTO device_tokens (owner, token, created_at) VALUES ($1,$2,now())
     ON CONFLICT (owner) DO UPDATE SET token = EXCLUDED.token, created_at = now()`,
    [owner, String(token || '')],
  );
  return true;
}

async function getDeviceToken(owner) {
  if (!enabled()) return null;
  await init();
  const res = await healthyQuery('SELECT token, created_at FROM device_tokens WHERE owner = $1 LIMIT 1', [owner]);
  return res.rows[0] || null;
}

async function getDeviceOwner(token) {
  if (!enabled()) return null;
  await init();
  const res = await healthyQuery('SELECT owner FROM device_tokens WHERE token = $1 LIMIT 1', [String(token || '')]);
  return res.rows[0] ? res.rows[0].owner : null;
}

async function saveGoogleToken(owner, refreshToken, scopes) {
  if (!enabled()) return null;
  await init();
  await healthyQuery(
    `INSERT INTO google_tokens (owner, refresh_token, scopes, updated_at) VALUES ($1,$2,$3,now())
     ON CONFLICT (owner) DO UPDATE SET refresh_token = EXCLUDED.refresh_token, scopes = EXCLUDED.scopes, updated_at = now()`,
    [owner, String(refreshToken || ''), String(scopes || '')],
  );
  return true;
}

async function getGoogleToken(owner) {
  if (!enabled()) return null;
  await init();
  const res = await healthyQuery('SELECT refresh_token, scopes, updated_at FROM google_tokens WHERE owner = $1 LIMIT 1', [owner]);
  return res.rows[0] || null;
}

async function deleteGoogleToken(owner) {
  if (!enabled()) return false;
  await init();
  await healthyQuery('DELETE FROM google_tokens WHERE owner = $1', [owner]);
  return true;
}


// عدّاد صور كعبر: حد يومي منفصل عشان ماياكلش حصة ميكي كلها.
async function bumpFigureUsage(cap) {
  if (!enabled()) return null;
  await init();
  const res = await healthyQuery(
    `INSERT INTO figure_usage (day, count) VALUES (CURRENT_DATE, 1)
     ON CONFLICT (day) DO UPDATE SET count = figure_usage.count + 1
     RETURNING count`,
    [],
  );
  const used = Number((res.rows[0] && res.rows[0].count) || 0);
  return { used: used, cap: cap };
}


async function setFigureKey(value) {
  if (!enabled()) return false;
  await init();
  await healthyQuery(
    `INSERT INTO figure_config (name, value) VALUES ('key', $1)
     ON CONFLICT (name) DO UPDATE SET value = EXCLUDED.value, updated_at = now()`,
    [String(value || '')],
  );
  return true;
}

async function getFigureKey() {
  if (!enabled()) return '';
  await init();
  const res = await healthyQuery(`SELECT value FROM figure_config WHERE name = 'key' LIMIT 1`, []);
  return String((res.rows[0] && res.rows[0].value) || '');
}

module.exports = {
  rawQuery,
  invalidateMemory, nameAsked, markNameAsked,
  saveTranscript,
  listTranscripts,
  searchTranscripts,
  saveJob,
  latestOpenJob,
  cancelJob,
  advanceJob,
  seedStyleMaterial,
  listStyleMaterial,
  countStyleMaterial,
  saveDictionaryTerm,
  listDictionary,
  deleteDictionaryTerm,
  keepalive,
  resetPool,
  startSignup,
  startLogin,
  createUser,
  setUserName,
  getMemory,
  addMemoryNote,
  setMemoryName,
  clearMemoryName,
  clearUserName,
  confirmSignup,
  getUser,
  enabled,
  init,
  ownerOf,
  addMessage,
  addExchange,
  logDbBlockers,
  recentMessages,
  searchMessages,
  clearMessages,
  saveReminder,
  listReminders,
  deleteReminder,
  clearReminders,
  saveTask,
  listTasks,
  deleteTask,
  bumpMistake,
  listMistakes,
  saveScriptVersion,
  saveVideoIdea,
  saveLectureMap,
  saveMapEdit,
  listMapEdits,
  listLectureMaps,
  listVideoIdeas,
  searchVideoIdeas,
  listVideoIdeasWithEmbeddings,
  setVideoIdeaEmbedding,
  listScriptVersions,
  saveStoryScene,
  listStoryScenes,
  clearStoryScenes,
  bumpUsage,
  startKeepalive,
  getConfig,
  setConfig,
  saveProgress,
  listProgress,
  updateProgressItems,
  deleteProgress,
  usageToday,
  listConversations,
  searchConversations,
  ensureConversation,
  touchConversation,
  renameConversation,
  renameIfDefault,
  deleteConversation,
  conversationMessages,
  createProject,
  findProjectByName,
  listProjects,
  addProjectItem,
  projectWithItems,
  deleteProject,
  setProjectItemStatus,
  addDecision,
  listDecisions,
  getDecision,
  exportOwnerData,
  deleteOwnerData,
  bumpFigureUsage,
  setFigureKey,
  getFigureKey,
  saveGoogleToken,
  getGoogleToken,
  deleteGoogleToken,
  setDeviceToken,
  getDeviceToken,
  getDeviceOwner,
};
