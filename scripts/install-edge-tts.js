'use strict';

// بيحاول يسطّب edge-tts (صوت مجاني من غير مفتاح) وقت البناء.
// لو السيرفر مفيهوش python3 أو pip، بنكمّل عادي — الصوت هيفضل على Gemini،
// ومش عايزين البناء كله يفشل عشان حاجة اختيارية.
const { execFileSync } = require('child_process');

function tryRun(cmd, args) {
  try {
    execFileSync(cmd, args, { stdio: 'ignore', timeout: 180000 });
    return true;
  } catch (error) {
    return false;
  }
}

function main() {
  if (!tryRun('python3', ['--version'])) {
    console.log('[edge-tts] مفيش python3 على السيرفر — هنكمّل على صوت Gemini.');
    return;
  }
  const installed = tryRun('python3', ['-m', 'edge_tts', '--version']) ||
    tryRun('python3', ['-m', 'pip', 'install', '--quiet', '--disable-pip-version-check', 'edge-tts']) ||
    tryRun('pip3', ['install', '--quiet', 'edge-tts']);
  if (!installed) {
    console.log('[edge-tts] التسطيب فشل — هنكمّل على صوت Gemini.');
    return;
  }
  if (tryRun('python3', ['-m', 'edge_tts', '--version'])) {
    console.log('[edge-tts] جاهز.');
  } else {
    console.log('[edge-tts] اتسطّب بس مش شغال — هنكمّل على صوت Gemini.');
  }
}

main();
