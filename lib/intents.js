'use strict';

// أوامر بتتنفذ من غير أي موديل. الفروع دي بتيجي بعد بوابة «مفيش مفتاح شات» في
// /api/chat/stream، فمن غير القايمة دي البوابة بتبلعها وترد «الحصة خلصت» على
// أمر زي «نسخ سكريبت القهوة» وهو أصلاً مش محتاج موديل خالص.

function normalizeArabic(text) {
  return String(text || '')
    .replace(/[أإآ]/g, 'ا')
    .replace(/ى/g, 'ي')
    .replace(/ة/g, 'ه')
    .replace(/[\u0660-\u0669]/g, (d) => String(d.charCodeAt(0) - 0x0660))
    .replace(/\s+/g, ' ')
    .trim();
}

const VERSIONS = /(?:^|\s)(?:نسخ|اصدارات)\s+سكريبت(?:\s|$)/;
const PICK_VERSION = /(?:هات|وريني|قوللي)\s+النسخه\s+\d{1,2}\s+من\s+سكريبت/;
const WEATHER = /^(?:الطقس|الجو)(?:\s|$)/;
// نفس اللي فرع الوقت بيفهمه بالظبط (asksForClock). «امتي» و«التاريخ» مش مغطّيين هناك،
// فلو عدّوا البوابة هيسقطوا على موديل ويطلع خطأ أسوأ من رسالة «الحصة خلصت».
const CLOCK = /(?:الساعه|الوقت)\s*(?:كام|كم|ايه|إيه)|كام\s*(?:الساعه|الساعة)/;

function extraModelFreeIntent(text) {
  const t = normalizeArabic(text);
  if (!t) return false;
  if (VERSIONS.test(t)) return true;
  if (PICK_VERSION.test(t)) return true;
  if (WEATHER.test(t)) return true;
  if (CLOCK.test(t)) return true;
  return false;
}

module.exports = { extraModelFreeIntent, normalizeArabic };
