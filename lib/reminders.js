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

function normalize(text) {
  let t = String(text || '');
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
  return { h, mi };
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
  return t.replace(/\s+/g, ' ').trim();
}

// المستخدم بينفي إنه طلب تذكير أو بيلغي التذكيرات.
const CANCEL_WORDS = /(مقولتلكش|مقلتلكش|مقولتش|مقلتش|مش قلتلك|مش طلبت|مفيش تذكير|مش عايز تذكير|مش عاوز تذكير|مش محتاج تذكير|بلاش تذكير|الغى|الغي|الغاء|امسح التذكير|شيل التذكير|مسح التذكيرات|الغى التذكير)/;

function isCancelRequest(text) {
  const t = normalize(text);
  return CANCEL_WORDS.test(t);
}

function parseRequest(text, options) {
  const opts = options || {};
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
  return { ok: true, dueAt: when.dueAt, label: when.label, subject: subject || normalize(text) };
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
