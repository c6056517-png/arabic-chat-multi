'use strict';

// تركيب فيديو المشاهد عندنا: صورة + صوت + كابشن → mp4.
// مفيش خدمة برّه، فمفيش علامة مائية ولا قيد تجاري.
// الكابشن بيتشكّل في Node (arabic-reshaper + bidi) وبيرسمه ffmpeg — من غير متصفح،
// لأن المتصفح لوحده بياكل ذاكرة السيرفر المجاني.
const fs = require('fs');
const fsp = fs.promises;
const os = require('os');
const path = require('path');
const { execFile } = require('child_process');

const SIZES = {
  vertical: { width: 1080, height: 1920 },
  horizontal: { width: 1920, height: 1080 },
};

const FONT_FILE = path.join(__dirname, '..', 'assets', 'NotoSansArabic-Regular.ttf');

function ffmpegBin() {
  // البناء اللي مع @ffmpeg-installer فيه libfreetype (يعني drawtext للكابشن).
  try {
    const installer = require('@ffmpeg-installer/ffmpeg');
    if (installer && installer.path) return installer.path;
  } catch (_) {}
  return process.env.FFMPEG_PATH || 'ffmpeg';
}

function run(bin, args, timeoutMs, options) {
  const allowFail = Boolean(options && options.allowFail);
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

// بناء ffmpeg اللي بنستخدمه فيه libfribidi وharfbuzz، فـdrawtext بيشكّل العربي
// ويعكس اتجاهه بنفسه. أي معالجة زيادة عندنا بتطلع النص مقلوب — فبنبعته خام.
function shapeForDrawtext(text) {
  return String(text || '');
}

// سطرين بالكتير، وكل سطر قصير — عشان النص ما يخرجش بره الكادر.
function wrapLines(text, maxChars) {
  const words = String(text || '').replace(/\s+/g, ' ').trim().split(' ').filter(Boolean);
  const limit = maxChars || 26;
  const lines = [];
  let line = '';
  for (const word of words) {
    if (line && (line + ' ' + word).length > limit) {
      lines.push(line);
      line = word;
    } else {
      line = line ? line + ' ' + word : word;
    }
    if (lines.length === 2) break;
  }
  if (lines.length < 2 && line) lines.push(line);
  return lines.slice(0, 2);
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

async function assembleStoryVideo({ scenes, size = 'vertical', onStage }) {
  const bin = ffmpegBin();
  const dims = SIZES[size] || SIZES.vertical;
  const dir = await fsp.mkdtemp(path.join(os.tmpdir(), 'miki-story-'));
  const report = (label) => { try { if (onStage) onStage(label); } catch (_) {} };
  const clips = [];
  try {
    const { width, height } = dims;
    const fontSize = Math.round(width * 0.048);
    const lineGap = Math.round(fontSize * 1.45);
    const baseY = Math.round(height * 0.76);
    for (let index = 0; index < scenes.length; index += 1) {
      const scene = scenes[index] || {};
      report('بركّب المشهد ' + (index + 1) + ' من ' + scenes.length);
      // مشهد من غير صورة مش سبب لضيّاع الفيديو كله: بنحط خلفية داكنة والكابشن والصوت يفضلوا.
      const imageBuffer = dataUrlToBuffer(scene.imageDataUrl);
      const hasImage = Boolean(imageBuffer && imageBuffer.length >= 5000);
      const imagePath = path.join(dir, 'image-' + index + '.jpg');
      if (hasImage) await fsp.writeFile(imagePath, imageBuffer);
      else report('المشهد ' + (index + 1) + ' من غير صورة — خلفية داكنة');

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

      const lines = wrapLines(scene.caption, 26);
      let filter = hasImage
        ? '[0:v]scale=' + width + ':' + height + ':force_original_aspect_ratio=increase,crop=' + width + ':' + height + ',setsar=1'
        : '[0:v]scale=' + width + ':' + height + ',setsar=1';
      for (let lineIndex = 0; lineIndex < lines.length; lineIndex += 1) {
        const captionFile = path.join(dir, 'caption-' + index + '-' + lineIndex + '.txt');
        await fsp.writeFile(captionFile, shapeForDrawtext(lines[lineIndex]));
        const y = baseY + lineIndex * lineGap;
        filter += ',drawtext=fontfile=' + FONT_FILE +
          ':textfile=' + captionFile +
          ':fontcolor=white:fontsize=' + fontSize +
          ':borderw=' + Math.max(3, Math.round(fontSize * 0.07)) + ':bordercolor=black@0.85' +
          ':x=(w-text_w)/2:y=' + y;
      }
      filter += '[v]';

      const clipPath = path.join(dir, 'clip-' + index + '.mp4');
      const args = ['-y', '-loglevel', 'error'];
      if (hasImage) args.push('-loop', '1', '-i', imagePath);
      else args.push('-f', 'lavfi', '-i', 'color=c=0x111827:s=' + width + 'x' + height);
      if (audioPath) args.push('-i', audioPath);
      else args.push('-f', 'lavfi', '-i', 'anullsrc=r=44100:cl=stereo');
      const audioIndex = audioPath ? 1 : 1;
      args.push(
        '-filter_complex', filter,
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
    return { buffer, size: dims, scenes: clips.length };
  } finally {
    fsp.rm(dir, { recursive: true, force: true }).catch(() => {});
  }
}


// مساحة تركيب: كل مشهد بيتعمل له كليب أول ما يخلص (بالتوازي مع تجهيز المشهد اللي بعده)،
// وفي الآخر بنلزقهم ببعض. بدل ما نستنى التلاتة وبعدين نبدأ نشتغل.
async function createAssemblyWorkspace({ size = 'vertical' } = {}) {
  const bin = ffmpegBin();
  const dims = SIZES[size] || SIZES.vertical;
  const dir = await fsp.mkdtemp(path.join(os.tmpdir(), 'miki-story-'));
  const clips = [];
  const pending = [];
  let closed = false;

  async function encodeScene(scene, index) {
    const width = dims.width;
    const height = dims.height;
    const fontSize = Math.round(width * 0.048);
    const lineGap = Math.round(fontSize * 1.45);
    const baseY = Math.round(height * 0.76);
    const imageBuffer = dataUrlToBuffer(scene.imageDataUrl);
    const hasImage = Boolean(imageBuffer && imageBuffer.length >= 5000);
    const imagePath = path.join(dir, 'image-' + index + '.jpg');
    if (hasImage) await fsp.writeFile(imagePath, imageBuffer);

    let audioPath = null;
    let seconds = 0;
    const audioBuffer = scene.audioBase64 ? Buffer.from(String(scene.audioBase64), 'base64') : null;
    if (audioBuffer && audioBuffer.length > 2000) {
      audioPath = path.join(dir, 'audio-' + index + extensionFor(scene.audioMime));
      await fsp.writeFile(audioPath, audioBuffer);
      seconds = await audioSeconds(bin, audioPath);
    }
    const duration = Math.max((audioPath && seconds ? seconds : silentSceneSeconds(scene.caption)) + 0.3, 1.5);

    const lines = wrapLines(scene.caption, 26);
    let filter = hasImage
      ? '[0:v]scale=' + width + ':' + height + ':force_original_aspect_ratio=increase,crop=' + width + ':' + height + ',setsar=1'
      : '[0:v]scale=' + width + ':' + height + ',setsar=1';
    for (let lineIndex = 0; lineIndex < lines.length; lineIndex += 1) {
      const captionFile = path.join(dir, 'caption-' + index + '-' + lineIndex + '.txt');
      await fsp.writeFile(captionFile, String(lines[lineIndex] || ''));
      const y = baseY + lineIndex * lineGap;
      filter += ',drawtext=fontfile=' + FONT_FILE + ':textfile=' + captionFile +
        ':fontcolor=white:fontsize=' + fontSize +
        ':borderw=' + Math.max(3, Math.round(fontSize * 0.07)) + ':bordercolor=black@0.85' +
        ':x=(w-text_w)/2:y=' + y;
    }
    filter += '[v]';

    const clipPath = path.join(dir, 'clip-' + index + '.mp4');
    const args = ['-y', '-loglevel', 'error'];
    if (hasImage) args.push('-loop', '1', '-i', imagePath);
    else args.push('-f', 'lavfi', '-i', 'color=c=0x111827:s=' + width + 'x' + height);
    if (audioPath) args.push('-i', audioPath);
    else args.push('-f', 'lavfi', '-i', 'anullsrc=r=44100:cl=stereo');
    args.push(
      '-filter_complex', filter,
      '-map', '[v]', '-map', '1:a',
      '-t', duration.toFixed(2),
      '-c:v', 'libx264', '-preset', 'veryfast', '-crf', '23', '-pix_fmt', 'yuv420p', '-r', '25',
      '-c:a', 'aac', '-b:a', '128k', '-ar', '44100', '-ac', '2',
      '-movflags', '+faststart',
      clipPath
    );
    await run(bin, args, 180000);
    return clipPath;
  }

  return {
    addScene(scene, index) {
      if (closed) return Promise.reject(new Error('التركيب اتقفل'));
      const task = encodeScene(scene, index).then((clipPath) => { clips[index] = clipPath; return clipPath; });
      pending.push(task);
      return task;
    },
    async finish() {
      closed = true;
      await Promise.all(pending);
      const ordered = clips.filter(Boolean);
      if (!ordered.length) throw new Error('مفيش مشاهد اتركبت');
      const listPath = path.join(dir, 'list.txt');
      const lines = ordered.map((clip) => "file '" + clip + "'");
      await fsp.writeFile(listPath, lines.join('\n') + '\n');
      const outPath = path.join(dir, 'story.mp4');
      await run(bin, ['-y', '-loglevel', 'error', '-f', 'concat', '-safe', '0', '-i', listPath, '-c', 'copy', '-movflags', '+faststart', outPath], 180000);
      const buffer = await fsp.readFile(outPath);
      if (buffer.length < 20000) throw new Error('الفيديو طلع فاضي');
      return { buffer, size: dims, scenes: ordered.length };
    },
    async cleanup() {
      fsp.rm(dir, { recursive: true, force: true }).catch(() => {});
    },
  };
}

module.exports = { assembleStoryVideo, createAssemblyWorkspace, ffmpegBin, SIZES, shapeForDrawtext, wrapLines };
