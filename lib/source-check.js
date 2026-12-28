// التحقق من المصدر: استخراج نص الملف والبحث عن الاقتباس الحقيقي.
// الهدف: النقطة تتحط «مؤكد» بس لما نلاقي جملة في الملف نفسه تسندها.

// صور الحروف العربية في ملفات PDF (presentation forms) بترجع أحيانًا بدل الحروف العادية.
const PRESENTATION = {
  '\uFE8D': 'ا', '\uFE8E': 'ا', '\uFE8F': 'ب', '\uFE90': 'ب', '\uFE91': 'ب', '\uFE92': 'ب',
  '\uFE93': 'ة', '\uFE94': 'ة', '\uFE95': 'ت', '\uFE96': 'ت', '\uFE97': 'ت', '\uFE98': 'ت',
  '\uFE99': 'ث', '\uFE9A': 'ث', '\uFE9B': 'ث', '\uFE9C': 'ث',
  '\uFE9D': 'ج', '\uFE9E': 'ج', '\uFE9F': 'ج', '\uFEA0': 'ج',
  '\uFEA1': 'ح', '\uFEA2': 'ح', '\uFEA3': 'ح', '\uFEA4': 'ح',
  '\uFEA5': 'خ', '\uFEA6': 'خ', '\uFEA7': 'خ', '\uFEA8': 'خ',
  '\uFEA9': 'د', '\uFEAA': 'د', '\uFEAB': 'ذ', '\uFEAC': 'ذ',
  '\uFEAD': 'ر', '\uFEAE': 'ر', '\uFEAF': 'ز', '\uFEB0': 'ز',
  '\uFEB1': 'س', '\uFEB2': 'س', '\uFEB3': 'س', '\uFEB4': 'س',
  '\uFEB5': 'ش', '\uFEB6': 'ش', '\uFEB7': 'ش', '\uFEB8': 'ش',
  '\uFEB9': 'ص', '\uFEBA': 'ص', '\uFEBB': 'ص', '\uFEBC': 'ص',
  '\uFEBD': 'ض', '\uFEBE': 'ض', '\uFEBF': 'ض', '\uFEC0': 'ض',
  '\uFEC1': 'ط', '\uFEC2': 'ط', '\uFEC3': 'ط', '\uFEC4': 'ط',
  '\uFEC5': 'ظ', '\uFEC6': 'ظ', '\uFEC7': 'ظ', '\uFEC8': 'ظ',
  '\uFEC9': 'ع', '\uFECA': 'ع', '\uFECB': 'ع', '\uFECC': 'ع',
  '\uFECD': 'غ', '\uFECE': 'غ', '\uFECF': 'غ', '\uFED0': 'غ',
  '\uFED1': 'ف', '\uFED2': 'ف', '\uFED3': 'ف', '\uFED4': 'ف',
  '\uFED5': 'ق', '\uFED6': 'ق', '\uFED7': 'ق', '\uFED8': 'ق',
  '\uFED9': 'ك', '\uFEDA': 'ك', '\uFEDB': 'ك', '\uFEDC': 'ك',
  '\uFEDD': 'ل', '\uFEDE': 'ل', '\uFEDF': 'ل', '\uFEE0': 'ل',
  '\uFEE1': 'م', '\uFEE2': 'م', '\uFEE3': 'م', '\uFEE4': 'م',
  '\uFEE5': 'ن', '\uFEE6': 'ن', '\uFEE7': 'ن', '\uFEE8': 'ن',
  '\uFEE9': 'ه', '\uFEEA': 'ه', '\uFEEB': 'ه', '\uFEEC': 'ه',
  '\uFEED': 'و', '\uFEEE': 'و', '\uFEEF': 'ي', '\uFEF0': 'ي',
  '\uFEF1': 'ي', '\uFEF2': 'ي', '\uFEF3': 'ي', '\uFEF4': 'ي',
  '\uFEF5': 'لا', '\uFEF6': 'لا', '\uFEF7': 'لا', '\uFEF8': 'لا',
  '\uFEF9': 'لا', '\uFEFA': 'لا', '\uFEFB': 'لا', '\uFEFC': 'لا',
};

function foldPresentation(text) {
  let out = '';
  for (const char of String(text || '')) out += PRESENTATION[char] || char;
  return out;
}

function normalizeArabic(text) {
  return foldPresentation(String(text || ''))
    .replace(/[\u064B-\u0652\u0670\u0640]/g, '')
    .replace(/[أإآٱ]/g, 'ا')
    .replace(/ى/g, 'ي')
    .replace(/ؤ/g, 'و')
    .replace(/ئ/g, 'ي')
    .replace(/ة/g, 'ه')
    .replace(/[^\p{L}\p{N}\s]/gu, ' ')
    .replace(/\s+/g, ' ')
    .trim()
    .toLowerCase();
}

function words(text) {
  const normalized = normalizeArabic(text);
  return normalized ? normalized.split(' ') : [];
}

function splitSentences(pageText) {
  return String(pageText || '')
    .split(/(?<=[.!?؟۔])\s+|\n+/)
    .map((line) => line.trim())
    .filter((line) => line.length > 12);
}

function bigrams(list) {
  const out = new Set();
  for (let i = 0; i < list.length - 1; i++) out.add(list[i] + ' ' + list[i + 1]);
  return out;
}

function scoreOverlap(pointWords, sentenceWords) {
  if (!pointWords.length || !sentenceWords.length) return 0;
  const pointSet = new Set(pointWords);
  const sentenceSet = new Set(sentenceWords);
  let hits = 0;
  for (const word of pointSet) if (sentenceSet.has(word)) hits += 1;
  const coverage = hits / pointSet.size;
  const pointBigrams = bigrams(pointWords);
  const sentenceBigrams = bigrams(sentenceWords);
  let bigramHits = 0;
  for (const pair of pointBigrams) if (sentenceBigrams.has(pair)) bigramHits += 1;
  const bigramScore = pointBigrams.size ? bigramHits / pointBigrams.size : 0;
  return coverage * 0.6 + bigramScore * 0.4;
}

// pages: [{page:number, text:string}]
// بنقص الاقتباس على الجزء اللي فيه الكلمات المطابقة، مش الصفحة كلها.
function trimQuote(sentence, pointWords) {
  const raw = String(sentence || '').split(/\s+/).filter(Boolean);
  if (raw.length <= 24) return raw.join(' ').slice(0, 240);
  const wanted = new Set(pointWords);
  let bestStart = 0;
  let bestHits = -1;
  const size = Math.min(raw.length, Math.max(12, pointWords.length + 8));
  for (let start = 0; start + size <= raw.length; start++) {
    let hits = 0;
    for (let index = start; index < start + size; index++) {
      const word = words(raw[index])[0];
      if (word && wanted.has(word)) hits += 1;
    }
    if (hits > bestHits) {
      bestHits = hits;
      bestStart = start;
    }
  }
  return raw.slice(bestStart, bestStart + size).join(' ').slice(0, 240);
}

// النص المستخرج سليم؟ (لو مش سليم، منعرضش اقتباس ونكتفي برقم الصفحة)
function looksReadable(text) {
  const raw = foldPresentation(String(text || ''));
  const letters = raw.replace(/[^\p{L}]/gu, '');
  if (letters.length < 30) return false;
  const arabic = (raw.match(/[\u0600-\u06FF\uFB50-\uFDFF\uFE70-\uFEFF]/g) || []).length;
  const arabicShare = arabic / Math.max(1, letters.length);
  const tokens = raw.split(/\s+/).filter(Boolean);
  const goodTokens = tokens.filter((token) => (token.match(/[\u0600-\u06FF]/g) || []).length >= 2).length;
  const tokenShare = goodTokens / Math.max(1, tokens.length);
  if (arabic > 10 && arabicShare < 0.35) return false;
  if (tokenShare < 0.45) return false;
  return true;
}

function findQuote(pages, point, options) {
  const opts = options || {};
  const threshold = typeof opts.threshold === 'number' ? opts.threshold : 0.42;
  const pointWords = words(point);
  if (pointWords.length < 2) return null;
  let best = null;
  for (const page of pages || []) {
    for (const sentence of splitSentences(page.text)) {
      const direct = scoreOverlap(pointWords, words(sentence));
      // بعض ملفات PDF العربية بترجع الكلام بالعكس: كلمة ورا كلمة، وحروف الكلمة نفسها مقلوبة.
      const flipped = scoreOverlap(pointWords, words(sentence).slice().reverse());
      const letterFlipped = scoreOverlap(pointWords, words(sentence).map((word) => word.split('').reverse().join('')));
      const fullyFlipped = scoreOverlap(
        pointWords,
        words(sentence).map((word) => word.split('').reverse().join('')).reverse()
      );
      const variants = [
        { name: 'direct', value: direct },
        { name: 'words', value: flipped },
        { name: 'letters', value: letterFlipped },
        { name: 'full', value: fullyFlipped },
      ].sort((a, b) => b.value - a.value);
      const score = variants[0].value;
      if (!best || score > best.score) best = { score: score, sentence: sentence, page: page.page, variant: variants[0].name };
      if (score >= 0.85) break;
    }
    if (best && best.score >= 0.85) break;
  }
  if (!best || best.score < threshold) return null;
  // بنعرض الاقتباس بس لو النص مقروء والمطابقة كانت على النص الطبيعي مش المقلوب.
  const clean = best.variant === 'direct' && looksReadable(best.sentence);
  return {
    quote: clean ? foldPresentation(trimQuote(best.sentence, pointWords)) : '',
    page: best.page,
    score: Number(best.score.toFixed(2)),
    readable: clean,
  };
}

async function extractPdfPages(base64OrDataUri) {
  const raw = String(base64OrDataUri || '');
  const comma = raw.indexOf(',');
  const base64 = comma >= 0 ? raw.slice(comma + 1) : raw;
  const buffer = Buffer.from(base64, 'base64');
  const pdfjs = await import('pdfjs-dist/legacy/build/pdf.mjs');
  const doc = await pdfjs.getDocument({ data: new Uint8Array(buffer), useSystemFonts: true }).promise;
  const pages = [];
  for (let index = 1; index <= doc.numPages; index++) {
    const page = await doc.getPage(index);
    const content = await page.getTextContent();
    const text = content.items.map((item) => item.str).join(' ').replace(/\s+/g, ' ').trim();
    pages.push({ page: index, text: text });
  }
  return { pages: pages, pageCount: doc.numPages };
}

// زي extractPdfPages بس بيرجّع سطور حقيقية (مش سطر واحد لكل صفحة)،
// عشان الترجمة اللي بتحافظ على التنسيق تلاقي العناوين والنقط والجداول.
async function extractPdfLines(base64OrDataUri) {
  const raw = String(base64OrDataUri || '');
  const comma = raw.indexOf(',');
  const base64 = comma >= 0 ? raw.slice(comma + 1) : raw;
  const buffer = Buffer.from(base64, 'base64');
  const pdfjs = await import('pdfjs-dist/legacy/build/pdf.mjs');
  const doc = await pdfjs.getDocument({ data: new Uint8Array(buffer), useSystemFonts: true }).promise;
  const pages = [];
  for (let index = 1; index <= doc.numPages; index++) {
    const page = await doc.getPage(index);
    const content = await page.getTextContent();
    const lines = [];
    let current = '';
    let sawEol = false;
    content.items.forEach((item) => {
      const text = String(item.str || '');
      current += (current && text ? ' ' : '') + text;
      if (item.hasEOL) {
        sawEol = true;
        const line = current.trim();
        if (line) lines.push(line);
        current = '';
      }
    });
    if (current.trim()) lines.push(current.trim());
    // لو الملف مابيديش علامات نهاية سطر، بنجمع السطور حسب ارتفاع الحرف (y).
    if (!sawEol) {
      const byRow = new Map();
      content.items.forEach((item) => {
        const y = Math.round(Number(item.transform && item.transform[5]) || 0);
        const x = Number(item.transform && item.transform[4]) || 0;
        const row = byRow.get(y) || [];
        row.push({ x: x, text: String(item.str || '') });
        byRow.set(y, row);
      });
      const rebuilt = [];
      Array.from(byRow.keys()).sort((a, b) => b - a).forEach((y) => {
        const row = byRow.get(y).sort((a, b) => a.x - b.x).map((part) => part.text).join(' ').replace(/\s+/g, ' ').trim();
        if (row) rebuilt.push(row);
      });
      if (rebuilt.length) {
        lines.length = 0;
        rebuilt.forEach((line) => lines.push(line));
      }
    }
    pages.push({ page: index, text: lines.join('\n'), lines: lines });
  }
  return { pages: pages, pageCount: doc.numPages };
}

// بيرجّع {confirmed:[{text, quote, page}], review:[{text}]}
function groundPoints(pages, points, options) {
  const confirmed = [];
  const review = [];
  for (const item of points || []) {
    const text = typeof item === 'string' ? item : String((item && item.text) || '');
    if (!text) continue;
    const found = findQuote(pages, text, options);
    if (found) {
      confirmed.push({ text: text, quote: found.quote, page: found.page, score: found.score, readable: found.readable });
    } else review.push({ text: text });
  }
  return { confirmed: confirmed, review: review };
}

module.exports = { looksReadable, normalizeArabic, words, splitSentences, scoreOverlap, findQuote, trimQuote, extractPdfPages, extractPdfLines, groundPoints };
