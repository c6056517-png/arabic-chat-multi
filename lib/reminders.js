'use strict';

// التذكيرات: استخراج الوقت من الكلام العربي المصري، وتخزينها في ملف JSON على السيرفر
// عشان متضيعش لو الصفحة اتقفلت أو المستخدم غيّر المتصفح.

const fs = require('fs');
const path = require('path');

const DATA_DIR = process.env.REMINDERS_DIR || path.join(__dirname, '..', 'data');
const FILE = path.join(DATA_DIR, 'reminders.json');

const AR_DIGITS = {
  '٠': '0', '١': '1', '٢': '2', '٣': '3', '٤': '4', '٥': '5', '٦': '6', '٧': '7', '٨': '8', '٩': '9',
  '۰': '0', '۱': '1', '۲': '2', '۳': '3', '۴': '4', '۵': '5', '۶': '6', '۷': '7', '۸': '8', '۹': '9',
};

// ---------- فرانكو: تحويل الحروف اللاتينية والأرقام العربية الشائعة ----------
// «3ayz a3raf 3asmet el maghreb» -> «عايز اعرف عاصمه المغرب».
// الأرقام المستقلة والتواريخ والأوقات (7، 23/12/2026، 7:30) مش بتتلمس خالص.
const FRANCO_PAIRS = [
  ['kh', 'خ'], ['th', 'ث'], ['sh', 'ش'], ['ch', 'تش'], ['gh', 'غ'],
  ['aa', 'ا'], ['ee', 'ي'], ['oo', 'و'], ['ou', 'و'], ['ei', 'ي'],
  ['ay', 'اي'], ['ey', 'ي'], ['aw', 'و'],
];
const FRANCO_SINGLE = {
  '2': 'ء', '3': 'ع', '4': 'ث', '5': 'خ', '6': 'ط', '7': 'ح', '8': 'ق', '9': 'ص',
  a: 'ا', b: 'ب', t: 'ت', g: 'ج', d: 'د', r: 'ر', z: 'ز', s: 'س', f: 'ف', q: 'ق',
  k: 'ك', l: 'ل', m: 'م', n: 'ن', h: 'ه', w: 'و', o: 'و', y: 'ي', e: 'ي', i: 'ي',
  u: 'و', p: 'ب', v: 'ف', j: 'ج', x: 'كس', c: 'ك',
};

// قاموس الكلمات الفرانكو الشائعة: بنقبل التحويل بس لو الكلمة معروفة عندنا بالعربي.
// أي كلمة لاتينية مش في القاموس بتفضل زي ما هي — أفضل من إننا نطلع كلمة عربي غلط.
const FRANCO_WORDS = {
  fakarni: 'فكرني', fakkarni: 'فكرني', zakerni: 'ذكرني', nabbeni: 'نبهني', fakerni: 'فكرني',
  bokra: 'بكره', bokrah: 'بكره', bukra: 'بكره', elnaharda: 'النهارده', elnahardah: 'النهارده',
  el: 'ال', al: 'ال', sa3a: 'ساعه', sa3aa: 'ساعه', se3a: 'ساعه',
  ya: 'يا', ana: 'انا', enta: 'انت', enti: 'انتي', eh: 'ايه', eih: 'ايه',
  ezayak: 'ازيك', ezay: 'ازاي', ezayek: 'ازيك', '3amel': 'عامل', ezzay: 'ازاي',
  '3ayz': 'عايز', '3awez': 'عاوز', '3ayza': 'عايزه', a3raf: 'اعرف', a3mel: 'اعمل', a3melha: 'اعملها',
  akteb: 'اكتب', at3allem: 'اتعلم', '3asmet': 'عاصمه', '3asma': 'عاصمه', asmet: 'عاصمه',
  masr: 'مصر', maghreb: 'مغرب', maghrib: 'مغرب', so3od: 'سعوديه',
  wa2t: 'وقت', wa2ty: 'وقتي', keda: 'كده', kda: 'كده', mesh: 'مش', msh: 'مش',
  leh: 'ليه', leeh: 'ليه', fen: 'فين', fein: 'فين', emta: 'امتى', imta: 'امتى',
  ashter: 'اشتري', ashtry: 'اشتري', agib: 'اجيب', aro7: 'اروح', aru7: 'اروح',
  emtehan: 'امتحان', emtihan: 'امتحان', yom: 'يوم', elnahrda: 'النهارده',
  kwayes: 'كويس', kwayesa: 'كويسه', tayeb: 'طيب', tamam: 'تمام', shokran: 'شكرا',
  esmi: 'اسمي', esm: 'اسم', '3andy': 'عندي', '3andak': 'عندك', ma3aya: 'معايا',
  beshweesh: 'بشويش', shwaya: 'شويه', ketir: 'كتير', awy: 'اوي', awi: 'اوي',
  sabah: 'صباح', mesa: 'مساء', el5er: 'الخير', khir: 'خير', '5er': 'خير',
  ana3: 'انام', anam: 'انام', as7a: 'اصحى', aS7a: 'اصحى',
};

function francoWord(word) {
  const w = String(word || '').toLowerCase();
  const known = FRANCO_WORDS[w];
  if (known) return known;
  // كلمة لاتينية مش في القاموس: بنسيبها زي ما هي بدل ما نطلع عربي غلط.
  if (/^[a-z']+$/.test(w) && !/[2-9]/.test(w)) return word;
  if (w === 'el' || w === 'al') return 'ال';
  let out = '';
  let i = 0;
  while (i < w.length) {
    const two = w.slice(i, i + 2);
    const pair = FRANCO_PAIRS.find((item) => item[0] === two);
    if (pair) { out += pair[1]; i += 2; continue; }
    const ch = w[i];
    const atStart = i === 0;
    const atEnd = i === w.length - 1;
    // حروف العلة: في أول الكلمة بتبقى ألف، وفي وسطها غالبًا حركة قصيرة بتتشال،
    // وفي آخرها بتبقى هاء (bokra -> بوكره).
    if (ch === 'a' || ch === 'e') {
      if (atEnd && ch === 'a') out += 'ه';
      else if (atStart) out += 'ا';
      i += 1;
      continue;
    }
    if (ch === 'i' || ch === 'y') { out += 'ي'; i += 1; continue; }
    if (ch === 'o') { if (atStart || atEnd) out += 'و'; i += 1; continue; }
    if (ch === 'u' || ch === 'w') { out += 'و'; i += 1; continue; }
    out += FRANCO_SINGLE[ch] || ch;
    i += 1;
  }
  return out;
}

// بتحوّل الرسالة لو فيها كلمة فرانكو واحدة على الأقل (رقم جوّه كلمة).
// الرقم اللي لوحده أو جوّه تاريخ/وقت بيفضل زي ما هو.
function normalizeFranco(text) {
  const s = String(text || '');
  if (!/[A-Za-z]/.test(s)) return s;
  const tokens = s.split(/(\s+)/);
  // رسالة فيها رقم جوّه كلمة = فرانكو أكيد. أو رسالة لاتينية مفيهاش كلمات إنجليزي شائعة.
  const EN_HINTS = /(^|\s)(the|is|are|was|were|what|who|how|why|when|where|which|can|could|do|does|did|you|your|me|my|of|and|to|in|on|for|with|please|thanks|not|this|that)(\s|$)/i;
  const hasLatin = /[A-Za-z]/.test(s);
  if (!hasLatin) return s;
  if (!/[2-9]/.test(s) && EN_HINTS.test(s)) return s;
  return tokens.map((t) => {
    if (!/[A-Za-z]/.test(t)) return t;            // رقم أو علامة: زي ما هو
    if (/^[A-Z]/.test(t)) return t;               // اسم علم بحرف كبير (Ahmed): بيفضل لاتيني
    if (/[0-9][\/:][0-9]/.test(t)) return t;      // تاريخ أو وقت: زي ما هو
    if (!/[2-9]/.test(t) && /^(the|and|of|is|what|who|how|why|when|where)$/i.test(t)) return t;
    return francoWord(t);
  }).join('').replace(/(^|\s)ال\s+/g, '$1ال');
}

function normalize(text) {
  // فرانكو الأول، عشان كل التعبيرات النمطية العربية تستفيد من غير ما تتغير.
  let t = normalizeFranco(String(text || ''));
  t = t.replace(/[٠-٩۰-۹]/g, (d) => AR_DIGITS[d] || d);
  t = t.replace(/[\u064B-\u0652\u0670\u0640]/g, '');
  t = t.replace(/[أإآٱ]/g, 'ا').replace(/ى/g, 'ي').replace(/ة/g, 'ه');
  t = t.replace(/[،,؛;!؟?"']/g, ' ');
  return t.replace(/\s+/g, ' ').trim();
}

const TRIGGERS = ['فكرني', 'ذكرني', 'نبهني', 'افتكرني', 'فكرنى'];

function isReminderRequest(text) {
  const t = normalize(text);
  return TRIGGERS.some((word) => t.startsWith(word) || t.indexOf(' ' + word + ' ') !== -1);
}

function parseRelative(t) {
  const m = t.match(/بعد\s*(\d+)?\s*(نص ساعه|نصف ساعه|ربع ساعه|ساعتين|ساعه|ساعات|دقيقتين|دقيقه|دقايق|دقائق|يومين|يوم|ايام|اسبوع)/);
  if (!m) return null;
  const per = {
    'نص ساعه': 1800000, 'نصف ساعه': 1800000, 'ربع ساعه': 900000,
    'ساعتين': 7200000, 'ساعه': 3600000, 'ساعات': 3600000,
    'دقيقتين': 120000, 'دقيقه': 60000, 'دقايق': 60000, 'دقائق': 60000,
    'يومين': 172800000, 'يوم': 86400000, 'ايام': 86400000, 'اسبوع': 604800000,
  }[m[2]];
  if (!per) return null;
  const fixed = ['ساعتين', 'دقيقتين', 'يومين', 'نص ساعه', 'نصف ساعه', 'ربع ساعه'].indexOf(m[2]) !== -1;
  const n = m[1] ? parseInt(m[1], 10) : 1;
  return fixed && !m[1] ? per : per * n;
}

function parseDayShift(t) {
  if (/بعد بكره/.test(t)) return 2;
  if (/بكره|غدا/.test(t)) return 1;
  if (/النهارده|اليوم/.test(t)) return 0;
  return null;
}

function parseClock(t) {
  let period = null;
  if (/الصبح|صباحا|الفجر|الصباح/.test(t)) period = 'am';
  if (/بالليل|مساء|بعد الضهر|بعد الظهر|العصر|المغرب|العشا|العشاء|بالعشا/.test(t)) period = 'pm';
  const m = t.match(/الساعه\s*(\d{1,2})(?:\s*[:.]\s*(\d{2}))?/);
  if (!m) return null;
  let h = parseInt(m[1], 10);
  const mi = m[2] ? parseInt(m[2], 10) : 0;
  if (!(h >= 0 && h <= 23) || !(mi >= 0 && mi <= 59)) return null;
  if (period === 'pm' && h < 12) h += 12;
  else if (period === 'am' && h === 12) h = 0;
  else if (!period && h >= 1 && h <= 7) h += 12;
  return { h, mi, period };
}

function parseDate(t) {
  const m = t.match(/(?:يوم\s*)?(\d{1,2})\s*[\/\-]\s*(\d{1,2})(?:\s*[\/\-]\s*(\d{2,4}))?/);
  if (!m) return null;
  const d = parseInt(m[1], 10);
  const mo = parseInt(m[2], 10);
  let y = m[3] ? parseInt(m[3], 10) : null;
  if (y && y < 100) y += 2000;
  if (mo < 1 || mo > 12 || d < 1 || d > 31) return null;
  return { d, mo: mo - 1, y };
}

function labelFor(ms, nowMs, tz) {
  const l = new Date(ms + tz * 60000);
  const n = new Date(nowMs + tz * 60000);
  const hh = String(l.getUTCHours()).padStart(2, '0');
  const mm = String(l.getUTCMinutes()).padStart(2, '0');
  const dayDiff = Math.round(
    (Date.UTC(l.getUTCFullYear(), l.getUTCMonth(), l.getUTCDate()) -
      Date.UTC(n.getUTCFullYear(), n.getUTCMonth(), n.getUTCDate())) / 86400000
  );
  const day =
    dayDiff === 0 ? 'النهارده' : dayDiff === 1 ? 'بكرة' : dayDiff === 2 ? 'بعد بكرة' : l.getUTCDate() + '/' + (l.getUTCMonth() + 1);
  return day + ' الساعة ' + hh + ':' + mm;
}

function parseWhen(rawText, nowMs, tzOffsetMinutes) {
  const t = normalize(rawText);
  const now = Number(nowMs) || Date.now();
  const tz = Number.isFinite(tzOffsetMinutes) ? tzOffsetMinutes : 0;
  const ref = new Date(now + tz * 60000);
  let y = ref.getUTCFullYear();
  let mo = ref.getUTCMonth();
  let d = ref.getUTCDate();

  const relMs = parseRelative(t);
  if (relMs) {
    const dueAt = now + relMs;
    return { dueAt, label: labelFor(dueAt, now, tz) };
  }

  const date = parseDate(t);
  const shift = parseDayShift(t);
  const clock = parseClock(t);

  if (date) {
    d = date.d;
    mo = date.mo;
    if (date.y) y = date.y;
  } else if (shift !== null) {
    const base = new Date(Date.UTC(y, mo, d + shift));
    y = base.getUTCFullYear();
    mo = base.getUTCMonth();
    d = base.getUTCDate();
  } else if (!clock) {
    return null;
  }

  const h = clock ? clock.h : 9;
  const mi = clock ? clock.mi : 0;
  let dueAt = Date.UTC(y, mo, d, h, mi) - tz * 60000;

  // «الساعة ٨» والساعة ٦ بالليل معناها ٨ بالليل، مش ٨ الصبح اللي عدّت.
  if (clock && !clock.period && !date && shift === null && dueAt <= now + 30000 && h < 12) {
    const pm = Date.UTC(y, mo, d, h + 12, mi) - tz * 60000;
    if (pm > now + 30000) dueAt = pm;
  }
  if (!date && shift === null && dueAt <= now + 30000) dueAt += 86400000;
  if (date && !date.y && dueAt <= now) dueAt = Date.UTC(y + 1, mo, d, h, mi) - tz * 60000;

  return { dueAt, label: labelFor(dueAt, now, tz) };
}

function subjectOf(raw) {
  let t = normalize(raw).replace(/^(فكرني|ذكرني|نبهني|افتكرني)\s*/, '');
  t = t.replace(/بعد\s*\d*\s*(نص ساعه|نصف ساعه|ربع ساعه|ساعتين|ساعه|ساعات|دقيقتين|دقيقه|دقايق|دقائق|يومين|يوم|ايام|اسبوع)/g, ' ');
  t = t.replace(/بعد بكره|بكره|النهارده|اليوم|غدا/g, ' ');
  t = t.replace(/(?:يوم\s*)?\d{1,2}\s*[\/\-]\s*\d{1,2}(?:\s*[\/\-]\s*\d{2,4})?/g, ' ');
  t = t.replace(/الساعه\s*\d{1,2}(?:\s*[:.]\s*\d{2})?/g, ' ');
  t = t.replace(/(الصبح|صباحا|بالليل|مساء|بعد الضهر|العصر|المغرب|العشا|العشاء)/g, ' ');
  t = t.replace(/^(?:اني|ان|ا|ان)\s+/, ' ');
  t = t.replace(/^علي\s+/, ' ');
  const cleaned = t.replace(/\s+/g, ' ').trim();
  if (cleaned) return cleaned;
  // لو مفيش كلام غير الوقت، الوقت نفسه هو نص التذكير («الساعه 7»).
  const clockOnly = normalize(raw).match(/الساعه\s*\d{1,2}(?:\s*[:.]\s*\d{2})?/);
  return clockOnly ? clockOnly[0].trim() : '';
}

// المستخدم بينفي إنه طلب تذكير أو بيلغي التذكيرات.
const CANCEL_WORDS = /(مقولتلكش|مقلتلكش|مقولتش|مقلتش|مش قلتلك|مش طلبت|مفيش تذكير|مش عايز تذكير|مش عاوز تذكير|مش محتاج تذكير|بلاش تذكير|الغى|الغي|الغاء|امسح التذكير|شيل التذكير|مسح التذكيرات|الغى التذكير)/;

function isCancelRequest(text) {
  const t = normalize(text);
  if (!CANCEL_WORDS.test(t)) return false;
  // لازم الكلام يكون عن التذكير نفسه. من غير الشرط ده أي جملة فيها «الغي» أو «مقلتش»
  // كانت بتتقري إلغاء تذكيرات، والرد يبقى رسالة تذكيرات جاهزة على كلام ملهوش علاقة.
  return /(تذكير|تذكيرات|فكرني|فكرنى|ذكرني|ذكرنى|مسح التذكيرات|امسح التذكير|شيل التذكير)/.test(t);
}

// نص التذكير بيتعرض للمستخدم، فبنرجّع التاء المربوطة للكلمات المعروفة
// (المطابقة بتفضل على الشكل الموحّد، ده للعرض بس).
const TA_MARBUTA_WORDS = {
  الساعه: 'الساعة', ساعه: 'ساعة', بكره: 'بكرة', النهارده: 'النهاردة', درجه: 'درجة',
  ميه: 'مية', شويه: 'شوية', حاجه: 'حاجة', صفحه: 'صفحة', قصه: 'قصة', اجازه: 'إجازة',
  محاضره: 'محاضرة', مذاكره: 'مذاكرة', امتحانه: 'امتحانة', فكره: 'فكرة', ملاحظه: 'ملاحظة',
};
function restoreTaMarbuta(text) {
  return String(text || '')
    .split(' ')
    .map((word) => TA_MARBUTA_WORDS[word] || word)
    .join(' ');
}

function parseRequest(text, options) {
  const opts = options || {};
  // «فكرني إيه الفرق بين…» سؤال شرح، مش طلب تذكير.
  if (/(^|\s)فكرني\s+(ايه|الفرق|ليه|ازاي|يعني|مين|هل)/.test(normalize(text))) return null;
  if (isCancelRequest(text)) {
    return {
      ok: false,
      cancel: true,
      reply: 'تمام، مفيش تذكيرات متسجلة. لو حبيت تذكير قولّي «فكرني …» ومعاه الوقت.',
    };
  }
  if (!isReminderRequest(text)) return null;
  const when = parseWhen(text, opts.nowMs, opts.tzOffsetMinutes);
  if (!when) {
    return {
      ok: false,
      reply: 'عايز أفكرك، بس محتاج أعرف الوقت. اكتب مثلاً: «فكرني بكرة الساعة ٧» أو «فكرني بعد ساعة».',
    };
  }
  const subject = subjectOf(text);
  return { ok: true, dueAt: when.dueAt, label: when.label, subject: restoreTaMarbuta(subject || normalize(text)) };
}

// ---------- التخزين ----------

function loadAll() {
  try {
    const data = JSON.parse(fs.readFileSync(FILE, 'utf8'));
    return Array.isArray(data) ? data : [];
  } catch (error) {
    return [];
  }
}

function saveAll(list) {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  const tmp = FILE + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(list, null, 2), 'utf8');
  fs.renameSync(tmp, FILE);
}

function add(input) {
  const now = Number(input.nowMs) || Date.now();
  const list = loadAll();
  const item = {
    id: 'r' + now.toString(36) + Math.random().toString(36).slice(2, 7),
    text: String(input.text || '').slice(0, 400),
    dueAt: Number(input.dueAt),
    label: String(input.label || ''),
    createdAt: now,
    deliveredAt: null,
  };
  list.push(item);
  saveAll(list);
  return item;
}

function clearAll() {
  const list = loadAll();
  const kept = list.filter((item) => item.deliveredAt);
  saveAll(kept);
  return list.length - kept.length;
}

function pending() {
  return loadAll().filter((item) => !item.deliveredAt);
}

function takeDue(nowMs) {
  const now = Number(nowMs) || Date.now();
  const list = loadAll();
  const due = list.filter((item) => !item.deliveredAt && item.dueAt <= now);
  if (due.length) {
    due.forEach((item) => {
      item.deliveredAt = now;
    });
    const cutoff = now - 7 * 86400000;
    saveAll(list.filter((item) => !item.deliveredAt || item.deliveredAt >= cutoff));
  }
  return due;
}

module.exports = { normalize, isReminderRequest, isCancelRequest, parseWhen, parseRequest, subjectOf, add, pending, clearAll, takeDue, labelFor, FILE };
