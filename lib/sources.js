'use strict';

// توحيد شكل المصادر اللي بترجع للواجهة.
// السيرفر بيرجّع أحيانًا الرابط كنص وأحيانًا { title, url }، والواجهة بتفترض الشكل التاني
// فكانت بتطبع «1) undefined». هنا بنحوّل الكل لشكل واحد قبل ما يخرج.

function labelForUrl(url) {
  const text = String(url || '').trim();
  if (!text) return '';
  try {
    const parsed = new URL(text);
    return parsed.hostname.replace(/^www\./i, '') || text;
  } catch (error) {
    return text;
  }
}

function normalizeSource(input) {
  if (!input) return null;
  if (typeof input === 'string') {
    const url = input.trim();
    if (!url) return null;
    return { title: labelForUrl(url), url: url };
  }
  if (typeof input === 'object') {
    const url = String(input.url || input.link || input.href || '').trim();
    const title = String(input.title || input.name || input.label || '').trim();
    if (!url && !title) return null;
    if (!url) return { title: title, url: '' };
    return { title: title || labelForUrl(url), url: url };
  }
  return null;
}

function normalizeSources(list) {
  if (!Array.isArray(list)) return [];
  const out = [];
  const seen = new Set();
  list.forEach((item) => {
    const source = normalizeSource(item);
    if (!source) return;
    const key = String(source.url || source.title).toLowerCase();
    if (seen.has(key)) return;
    seen.add(key);
    out.push(source);
  });
  return out;
}

module.exports = { labelForUrl, normalizeSource, normalizeSources };
