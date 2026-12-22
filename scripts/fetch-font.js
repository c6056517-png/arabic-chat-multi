'use strict';

// بننزّل خط عربي مرة واحدة وقت البناء، عشان توليد PDF العربي يشتغل على السيرفر.
const fs = require('fs');
const path = require('path');

const TARGET = path.join(__dirname, '..', 'assets', 'NotoSansArabic-Regular.ttf');
const SOURCE =
  'https://raw.githubusercontent.com/googlefonts/noto-fonts/main/hinted/ttf/NotoSansArabic/NotoSansArabic-Regular.ttf';

async function main() {
  if (fs.existsSync(TARGET) && fs.statSync(TARGET).size > 50000) {
    console.log('الخط موجود بالفعل.');
    return;
  }
  try {
    const res = await fetch(SOURCE);
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const buffer = Buffer.from(await res.arrayBuffer());
    fs.mkdirSync(path.dirname(TARGET), { recursive: true });
    fs.writeFileSync(TARGET, buffer);
    console.log('اتنزّل الخط: ' + buffer.length + ' بايت');
  } catch (error) {
    console.log('مقدرتش أنزّل الخط: ' + error.message);
  }
}

main();
