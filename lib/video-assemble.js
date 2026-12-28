'use strict';

// تركيب فيديو المشاهد عندنا: صورة + صوت + كابشن شفاف → mp4.
// مفيش خدمة برّه، فمفيش علامة مائية ولا قيد تجاري.
const fs = require('fs');
const fsp = fs.promises;
const os = require('os');
const path = require('path');
const { execFile } = require('child_process');

const SIZES = {
  vertical: { width: 1080, height: 1920 },
  horizontal: { width: 1920, height: 1080 },
};

function ffmpegBin() {
  try {
    const staticPath = require('ffmpeg-static');
    if (staticPath) return staticPath;
  } catch (_) {}
  return process.env.FFMPEG_PATH || 'ffmpeg';
}

function run(bin, args, timeoutMs, { allowFail = false } = {}) {
  return new Promise((resolve, reject) => {
    execFile(bin, args, { timeout: timeoutMs || 240000, maxBuffer: 32 * 1024 * 1024 }, (error, stdout, stderr) => {
      if (error && !allowFail) {
        const detail = String(stderr || error.message || '').trim().slice(-300);
        reject(new Error('ffmpeg: ' + detail));
        return;
      }
      resolve({ stdout: String(stdout || ''), stderr: String(stderr || ''), code: error ? error.code : 0 });
    });
  });
}

// مدة الصوت من غير ffprobe: بنقرا سطر Duration من ffmpeg نفسه.
async function audioSeconds(bin, file) {
  const out = await run(bin, ['-i', file], 20000, { allowFail: true });
  const match = /Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)/.exec(out.stderr || '');
  if (!match) return 0;
  return Number(match[1]) * 3600 + Number(match[2]) * 60 + Number(match[3]);
}

// الكابشن: صفحة شفافة فيها النص بالعربي المتشكّل صح، وبعدها صورة PNG.
// العربي محتاج تشكيل حروف (shaping) واتجاه من اليمين، وده بيحصل في المتصفح مش في ffmpeg.
async function captionPng({ text, width, height, browser }) {
  const clean = String(text || '').replace(/\s+/g, ' ').trim();
  if (!clean) return null;
  const fontPath = path.join(__dirname, '..', 'assets', 'NotoSansArabic-Regular.ttf');
  let fontCss = '';
  try {
    fontCss = 'data:font/ttf;base64,' + fs.readFileSync(fontPath).toString('base64');
  } catch (_) {
    fontCss = '';
  }
  const fontSize = Math.round(width * 0.052);
  const boxWidth = Math.round(width * 0.88);
  const html = '<!doctype html><html dir="rtl" lang="ar"><head><meta charset="utf-8">' +
    (fontCss ? '<style>@font-face{font-family:MikiArabic;src:url(' + fontCss + ') format("truetype");}</style>' : '') +
    '</head><body style="margin:0;width:' + width + 'px;height:' + height + 'px;background:transparent;">' +
    '<div style="position:absolute;left:50%;transform:translateX(-50%);bottom:' + Math.round(height * 0.14) + 'px;' +
    'width:' + boxWidth + 'px;text-align:center;direction:rtl;">' +
    '<span style="font-family:' + (fontCss ? 'MikiArabic,' : '') + 'sans-serif;font-size:' + fontSize + 'px;' +
    'font-weight:700;color:#ffffff;line-height:1.35;text-shadow:0 3px 14px rgba(0,0,0,.85), 0 0 6px rgba(0,0,0,.7);">' +
    clean.replace(/[&<>]/g, (ch) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;' }[ch])) +
    '</span></div></body></html>';

  const page = await browser.newPage();
  try {
    await page.setViewport({ width, height, deviceScaleFactor: 1 });
    await page.setContent(html, { waitUntil: 'domcontentloaded' });
    const buffer = await page.screenshot({ type: 'png', omitBackground: true });
    return Buffer.from(buffer);
  } finally {
    try { await page.close(); } catch (_) {}
  }
}

function dataUrlToBuffer(value) {
  const raw = String(value || '');
  const comma = raw.indexOf(',');
  const base64 = comma >= 0 ? raw.slice(comma + 1) : '';
  if (!base64) return null;
  return Buffer.from(base64, 'base64');
}

function extensionFor(mime) {
  const value = String(mime || '').toLowerCase();
  if (value.indexOf('png') >= 0) return '.png';
  if (value.indexOf('webp') >= 0) return '.webp';
  if (value.indexOf('mpeg') >= 0 || value.indexOf('mp3') >= 0) return '.mp3';
  if (value.indexOf('ogg') >= 0) return '.ogg';
  if (value.indexOf('wav') >= 0 || value.indexOf('wave') >= 0) return '.wav';
  if (value.indexOf('m4a') >= 0 || value.indexOf('mp4') >= 0) return '.m4a';
  return '.bin';
}

// مشهد من غير صوت: مدته من طول الكابشن (قراية هادية ≈ ٢.٤ كلمة في الثانية).
function silentSceneSeconds(caption) {
  const words = String(caption || '').trim().split(/\s+/).filter(Boolean).length;
  const estimate = words ? words / 2.4 : 0;
  return Math.min(Math.max(estimate + 0.6, 3), 8);
}

async function assembleStoryVideo({ scenes, size = 'vertical', onStage, browserFactory }) {
  const bin = ffmpegBin();
  const dims = SIZES[size] || SIZES.vertical;
  const dir = await fsp.mkdtemp(path.join(os.tmpdir(), 'miki-story-'));
  const report = (label) => { try { if (onStage) onStage(label); } catch (_) {} };
  let browser = null;
  const clips = [];
  try {
    const { width, height } = dims;
    browser = await browserFactory();
    for (let index = 0; index < scenes.length; index += 1) {
      const scene = scenes[index] || {};
      report('بركّب المشهد ' + (index + 1) + ' من ' + scenes.length);
      const imageBuffer = dataUrlToBuffer(scene.imageDataUrl);
      if (!imageBuffer || imageBuffer.length < 5000) throw new Error('مفيش صورة للمشهد ' + (index + 1));
      const imagePath = path.join(dir, 'image-' + index + extensionFor('image/jpeg'));
      await fsp.writeFile(imagePath, imageBuffer);

      let audioPath = null;
      let seconds = 0;
      const audioBuffer = scene.audioBase64 ? Buffer.from(String(scene.audioBase64), 'base64') : null;
      if (audioBuffer && audioBuffer.length > 2000) {
        audioPath = path.join(dir, 'audio-' + index + extensionFor(scene.audioMime));
        await fsp.writeFile(audioPath, audioBuffer);
        seconds = await audioSeconds(bin, audioPath);
      }
      // المدة = مدة الصوت + ٠٫٣ سكون. لو مفيش صوت، من طول الكابشن — مش صفر.
      const duration = Math.max((audioPath && seconds ? seconds : silentSceneSeconds(scene.caption)) + 0.3, 1.5);

      const captionBuffer = await captionPng({ text: scene.caption, width, height, browser });
      const captionPath = path.join(dir, 'caption-' + index + '.png');
      if (captionBuffer) await fsp.writeFile(captionPath, captionBuffer);

      const clipPath = path.join(dir, 'clip-' + index + '.mp4');
      const args = ['-y', '-loglevel', 'error', '-loop', '1', '-i', imagePath];
      if (captionBuffer) args.push('-i', captionPath);
      if (audioPath) args.push('-i', audioPath);
      else args.push('-f', 'lavfi', '-i', 'anullsrc=r=44100:cl=stereo');

      const audioIndex = captionBuffer ? 2 : 1;
      const filters = ['[0:v]scale=' + width + ':' + height + ':force_original_aspect_ratio=increase,crop=' + width + ':' + height + ',setsar=1[bg]'];
      if (captionBuffer) {
        filters.push('[bg][1:v]overlay=0:0:format=auto[v]');
      } else {
        filters.push('[bg]null[v]');
      }
      args.push(
        '-filter_complex', filters.join(';'),
        '-map', '[v]', '-map', audioIndex + ':a',
        '-t', duration.toFixed(2),
        '-c:v', 'libx264', '-preset', 'veryfast', '-crf', '23', '-pix_fmt', 'yuv420p', '-r', '25',
        '-c:a', 'aac', '-b:a', '128k', '-ar', '44100', '-ac', '2',
        '-movflags', '+faststart',
        clipPath
      );
      await run(bin, args, 240000);
      clips.push(clipPath);
    }

    report('بجمع المشاهد في فيديو واحد');
    const listPath = path.join(dir, 'list.txt');
    await fsp.writeFile(listPath, clips.map((clip) => "file '" + clip.replace(/'/g, "'\\''") + "'").join('\n') + '\n');
    const outPath = path.join(dir, 'story.mp4');
    await run(bin, ['-y', '-loglevel', 'error', '-f', 'concat', '-safe', '0', '-i', listPath, '-c', 'copy', '-movflags', '+faststart', outPath], 240000);
    const buffer = await fsp.readFile(outPath);
    if (buffer.length < 20000) throw new Error('الفيديو طلع فاضي');
    return { buffer, size: dims, seconds: clips.length, bin };
  } finally {
    try { if (browser) await browser.close(); } catch (_) {}
    fsp.rm(dir, { recursive: true, force: true }).catch(() => {});
  }
}

module.exports = { assembleStoryVideo, ffmpegBin, SIZES };
