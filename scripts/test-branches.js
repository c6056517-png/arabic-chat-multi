'use strict';
// اختبار توجيه الفروع من غير سيرفر: بيسحب ماتشرات الفروع من server.js نفسه
// وبيشغّل الكوربس عليها. أي سطر «متخصص» مش لاقي ماتشره، أو سطر «كلام عادي»
// اتمسك بماتشر، بيطلع فشل.
const fs = require('fs');
const path = require('path');
const root = path.join(__dirname, '..');
const src = fs.readFileSync(path.join(root, 'server.js'), 'utf8');

const NAMES = ['gradeIntent', 'presStart', 'studyPlanIntent', 'examPaperIntent', 'quizIntent', 'cardsIntent', 'planIntent', 'techErrorIntent', 'debateIntent', 'shootTableIntent', 'twoWaysIntent', 'teachMeIntent'];

function extractFn(name) {
  const i = src.indexOf('function ' + name + '(');
  if (i < 0) throw new Error('function not found: ' + name);
  let depth = 0;
  for (let k = src.indexOf('{', i); k < src.length; k += 1) {
    if (src[k] === '{') depth += 1;
    else if (src[k] === '}') { depth -= 1; if (depth === 0) return src.slice(i, k + 1); }
  }
  throw new Error('unbalanced: ' + name);
}

const bodies = NAMES.map(extractFn).join('\n\n');
const consts = [...new Set(bodies.match(/\b([A-Z][A-Z0-9_]{2,})\b/g) || [])].map((name) => {
  const m = src.match(new RegExp('^const ' + name + '\\s*=\\s*([\\s\\S]*?);\\s*$', 'm'));
  return m ? 'const ' + name + ' = ' + m[1] + ';' : '';
}).filter(Boolean);

const reminders = require(path.join(root, 'lib', 'reminders'));
const factory = new Function('reminders', consts.join('\n') + '\n' + bodies + '\nreturn {' + NAMES.join(',') + '};');
const matchers = factory(reminders);

const lines = fs.readFileSync(path.join(__dirname, 'intent-corpus.md'), 'utf8').split('\n').filter((l) => /^\d+\./.test(l));
const failures = [];
for (const line of lines) {
  const n = parseInt(line, 10);
  const text = line.replace(/^\d+\.\s*/, '').replace(/\s*→.*$/, '').replace(/\s*\[.*$/, '').trim();
  const hits = Object.keys(matchers).filter((k) => { try { return !!matchers[k](text); } catch (_) { return false; } });
  const special = n <= 12;
  if (special && !hits.length) failures.push({ n, text, problem: 'no branch matched' });
  if (!special && hits.length) failures.push({ n, text, problem: 'ordinary talk caught by ' + hits.join(',') });
}
if (failures.length) {
  console.error('FAIL');
  for (const f of failures) console.error('  #' + f.n + ' ' + f.problem + ' — ' + f.text);
  process.exit(1);
}
console.log('OK: ' + lines.length + ' corpus lines route correctly');
