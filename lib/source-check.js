// التحقق من المصدر: استخراج نص الملف والبحث عن الاقتباس الحقيقي.
// الهدف: النقطة تتحط «مؤكد» بس لما نلاقي جملة في الملف نفسه تسندها.

function normalizeArabic(text) {
  return String(text || '')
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
function findQuote(pages, point, options) {
  const opts = options || {};
  const threshold = typeof opts.threshold === 'number' ? opts.threshold : 0.42;
  const pointWords = words(point);
  if (pointWords.length < 2) return null;
  let best = null;
  for (const page of pages || []) {
    for (const sentence of splitSentences(page.text)) {
      const score = scoreOverlap(pointWords, words(sentence));
      if (!best || score > best.score) best = { score: score, sentence: sentence, page: page.page };
      if (score >= 0.85) break;
    }
    if (best && best.score >= 0.85) break;
  }
  if (!best || best.score < threshold) return null;
  return { quote: best.sentence.slice(0, 240), page: best.page, score: Number(best.score.toFixed(2)) };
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

// بيرجّع {confirmed:[{text, quote, page}], review:[{text}]}
function groundPoints(pages, points, options) {
  const confirmed = [];
  const review = [];
  for (const item of points || []) {
    const text = typeof item === 'string' ? item : String((item && item.text) || '');
    if (!text) continue;
    const found = findQuote(pages, text, options);
    if (found) confirmed.push({ text: text, quote: found.quote, page: found.page, score: found.score });
    else review.push({ text: text });
  }
  return { confirmed: confirmed, review: review };
}

module.exports = { normalizeArabic, words, splitSentences, scoreOverlap, findQuote, extractPdfPages, groundPoints };
