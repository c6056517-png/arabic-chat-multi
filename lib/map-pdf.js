// كاتب PDF صغير: بيحط صورة JPEG واحدة في صفحة على قدها، من غير أي مكتبة خارجية.
// (pdfkit كان بيوقع السيرفر على صور مش سليمة، والطريقة دي مالهاش أي تحليل معقّد.)
function jpegSize(buffer) {
  if (!Buffer.isBuffer(buffer) || buffer.length < 4) return null;
  if (buffer[0] !== 0xff || buffer[1] !== 0xd8) return null;
  let i = 2;
  while (i + 9 < buffer.length) {
    if (buffer[i] !== 0xff) { i++; continue; }
    const marker = buffer[i + 1];
    if (marker === 0xd8 || marker === 0xd9) { i += 2; continue; }
    const length = buffer.readUInt16BE(i + 2);
    if (marker >= 0xc0 && marker <= 0xcf && marker !== 0xc4 && marker !== 0xc8 && marker !== 0xcc) {
      return { height: buffer.readUInt16BE(i + 5), width: buffer.readUInt16BE(i + 7) };
    }
    i += 2 + length;
  }
  return null;
}

function jpegPdf(jpeg, title) {
  const size = jpegSize(jpeg);
  if (!size || !size.width || !size.height) return null;
  const maxW = 1190;
  const maxH = 1684;
  const pad = 20;
  let pageW = Math.min(maxW, size.width + pad * 2);
  let pageH = Math.min(maxH, size.height + pad * 2);
  const scale = Math.min((pageW - pad * 2) / size.width, (pageH - pad * 2) / size.height);
  const drawW = size.width * scale;
  const drawH = size.height * scale;
  const x = (pageW - drawW) / 2;
  const y = (pageH - drawH) / 2;

  const content = 'q\n' + drawW.toFixed(2) + ' 0 0 ' + drawH.toFixed(2) + ' ' + x.toFixed(2) + ' ' + y.toFixed(2) + ' cm\n/Im0 Do\nQ\n';
  const objects = [];
  objects.push('<< /Type /Catalog /Pages 2 0 R >>');
  objects.push('<< /Type /Pages /Kids [3 0 R] /Count 1 >>');
  objects.push('<< /Type /Page /Parent 2 0 R /MediaBox [0 0 ' + pageW.toFixed(2) + ' ' + pageH.toFixed(2) + '] /Resources << /XObject << /Im0 4 0 R >> >> /Contents 5 0 R >>');
  const imageHeader = '<< /Type /XObject /Subtype /Image /Width ' + size.width + ' /Height ' + size.height + ' /ColorSpace /DeviceRGB /BitsPerComponent 8 /Filter /DCTDecode /Length ' + jpeg.length + ' >>\nstream\n';
  // العنوان بيتكتب UTF-16BE بالنظام السادس عشري، وإلا القارئ بيعتبر الـPDF تالف.
  const titleText = String(title || 'خريطة مفاهيم').slice(0, 80);
  const infoTitle = '<FEFF' + Buffer.from(titleText, 'utf16le').swap16().toString('hex').toUpperCase() + '>';

  const parts = [];
  const offsets = [];
  let pos = 0;
  const push = (buf) => { parts.push(buf); pos += buf.length; };
  push(Buffer.from('%PDF-1.4\n%\xE2\xE3\xCF\xD3\n', 'binary'));
  const pushObj = (index, body, stream) => {
    offsets[index] = pos;
    push(Buffer.from(index + ' 0 obj\n' + body, 'binary'));
    if (stream) { push(stream); push(Buffer.from('\nendstream', 'binary')); }
    push(Buffer.from('\nendobj\n', 'binary'));
  };
  pushObj(1, objects[0]);
  pushObj(2, objects[1]);
  pushObj(3, objects[2]);
  pushObj(4, imageHeader, jpeg);
  pushObj(5, '<< /Length ' + Buffer.byteLength(content, 'binary') + ' >>\nstream\n', Buffer.from(content, 'binary'));
  pushObj(6, '<< /Title ' + infoTitle + ' /Producer (miki) >>');

  const xrefStart = pos;
  let xref = 'xref\n0 7\n0000000000 65535 f \n';
  for (let i = 1; i <= 6; i++) xref += String(offsets[i]).padStart(10, '0') + ' 00000 n \n';
  push(Buffer.from(xref, 'binary'));
  push(Buffer.from('trailer\n<< /Size 7 /Root 1 0 R /Info 6 0 R >>\nstartxref\n' + xrefStart + '\n%%EOF\n', 'binary'));
  return Buffer.concat(parts);
}

module.exports = { jpegPdf, jpegSize };
