'use strict';

// توليد ملفات حقيقية من نص عربي/إنجليزي: PDF، DOCX، XLSX، PPTX، TXT، CSV.
// المحتوى بيتبعت كنص منظم (عناوين بـ #، نقاط بـ -، جداول بخطوط |) وبيتحوّل لملف حقيقي.

const fs = require('fs');
const path = require('path');
const FONT_PATH = path.join(__dirname, '..', 'assets', 'NotoSansArabic-Regular.ttf');

const MIME = {
  pdf: 'application/pdf',
  docx: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
  xlsx: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
  pptx: 'application/vnd.openxmlformats-officedocument.presentationml.presentation',
  txt: 'text/plain; charset=utf-8',
  csv: 'text/csv; charset=utf-8',
};

function hasArabic(value) {
  return /[\u0600-\u06FF]/.test(String(value || ''));
}

// pdfkit بيعمل تشكيل عربي صح مع الخط المناسب، فبنمرر النص زي ما هو.
function shapeLine(line) {
  return String(line || '');
}

// تحويل النص المنظم لبلوكات: عنوان، فقرة، نقطة، جدول.
function parseBlocks(raw) {
  const lines = String(raw || '').replace(/\r\n/g, '\n').split('\n');
  const blocks = [];
  let table = null;
  let paragraph = [];

  const flushParagraph = () => {
    if (paragraph.length) {
      blocks.push({ type: 'p', text: paragraph.join(' ').trim() });
      paragraph = [];
    }
  };
  const flushTable = () => {
    if (table && table.rows.length) blocks.push(table);
    table = null;
  };

  lines.forEach((line) => {
    const value = line.trim();
    if (!value) {
      flushParagraph();
      flushTable();
      return;
    }
    if (/^\|/.test(value)) {
      flushParagraph();
      const cells = value.replace(/^\|/, '').replace(/\|$/, '').split('|').map((cell) => cell.trim());
      if (cells.every((cell) => /^:?-{2,}:?$/.test(cell))) return; // سطر الفواصل في جدول ماركداون
      if (!table) table = { type: 'table', rows: [] };
      table.rows.push(cells);
      return;
    }
    flushTable();
    const heading = value.match(/^(#{1,4})\s+(.*)$/);
    if (heading) {
      flushParagraph();
      blocks.push({ type: 'h', level: heading[1].length, text: heading[2].trim() });
      return;
    }
    if (/^[-*•]\s+/.test(value)) {
      flushParagraph();
      blocks.push({ type: 'li', text: value.replace(/^[-*•]\s+/, '').trim() });
      return;
    }
    paragraph.push(value);
  });

  flushParagraph();
  flushTable();
  if (!blocks.length && String(raw || '').trim()) blocks.push({ type: 'p', text: String(raw).trim() });
  return blocks;
}

function titleOf(blocks, fallback) {
  const first = blocks.find((block) => block.type === 'h');
  return (first && first.text) || fallback || 'ملف من ميكي';
}

// ---------- PDF ----------
function buildPdf(blocks, title) {
  const PDFDocument = require('pdfkit');
  const doc = new PDFDocument({ size: 'A4', margin: 48, autoFirstPage: true });
  const chunks = [];
  doc.on('data', (chunk) => chunks.push(chunk));

  const done = new Promise((resolve, reject) => {
    doc.on('end', () => resolve(Buffer.concat(chunks)));
    doc.on('error', reject);
  });

  const font = fs.existsSync(FONT_PATH) ? FONT_PATH : 'Helvetica';
  doc.registerFont('main', font);
  doc.font('main');

  const width = doc.page.width - doc.page.margins.left - doc.page.margins.right;
  const write = (text, options) => {
    const opts = options || {};
    doc.fontSize(opts.size || 12);
    doc.fillColor(opts.color || '#111111');
    doc.text(shapeLine(text), doc.page.margins.left, doc.y, {
      width,
      align: hasArabic(text) ? 'right' : 'left',
      lineGap: opts.lineGap || 4,
    });
    doc.moveDown(opts.gap === undefined ? 0.6 : opts.gap);
  };

  write(title, { size: 20, gap: 0.8 });

  blocks.forEach((block) => {
    if (block.type === 'h') {
      const size = block.level <= 1 ? 16 : block.level === 2 ? 14 : 12.5;
      doc.moveDown(0.3);
      write(block.text, { size, gap: 0.5 });
      return;
    }
    if (block.type === 'li') {
      write('- ' + block.text, { size: 12, gap: 0.2 });
      return;
    }
    if (block.type === 'table') {
      block.rows.forEach((row, index) => {
        write(row.join('   -   '), { size: 11, gap: 0.1, color: index === 0 ? '#1d4ed8' : '#111111' });
      });
      doc.moveDown(0.5);
      return;
    }
    write(block.text, { size: 12 });
  });

  doc.end();
  return done;
}

// ---------- DOCX ----------
async function buildDocx(blocks, title) {
  const { Document, Packer, Paragraph, TextRun, HeadingLevel, AlignmentType, Table, TableRow, TableCell } = require('docx');
  const rtl = hasArabic(title + blocks.map((block) => block.text || '').join(' '));
  const children = [
    new Paragraph({
      text: title,
      heading: HeadingLevel.HEADING_1,
      bidirectional: rtl,
      alignment: rtl ? AlignmentType.RIGHT : AlignmentType.LEFT,
    }),
  ];

  blocks.forEach((block) => {
    if (block.type === 'table') {
      children.push(
        new Table({
          rows: block.rows.map(
            (row) =>
              new TableRow({
                children: row.map((cell) => new TableCell({ children: [new Paragraph({ text: cell, bidirectional: hasArabic(cell) })] })),
              })
          ),
        })
      );
      children.push(new Paragraph({ text: '' }));
      return;
    }
    const level = block.type === 'h' ? (block.level <= 1 ? HeadingLevel.HEADING_2 : HeadingLevel.HEADING_3) : undefined;
    children.push(
      new Paragraph({
        children: [new TextRun({ text: block.type === 'li' ? '• ' + block.text : block.text, size: 24 })],
        heading: level,
        bullet: undefined,
        bidirectional: hasArabic(block.text),
        alignment: hasArabic(block.text) ? AlignmentType.RIGHT : AlignmentType.LEFT,
        spacing: { after: 120 },
      })
    );
  });

  const doc = new Document({ sections: [{ children }] });
  return await Packer.toBuffer(doc);
}

// ---------- XLSX ----------
async function buildXlsx(blocks, title) {
  const ExcelJS = require('exceljs');
  const workbook = new ExcelJS.Workbook();
  const tables = blocks.filter((block) => block.type === 'table' && block.rows.length);

  if (!tables.length) {
    const sheet = workbook.addWorksheet('البيانات', { views: [{ rightToLeft: hasArabic(title) }] });
    sheet.columns = [{ width: 100 }];
    sheet.addRow([title]).font = { bold: true, size: 14 };
    blocks.forEach((block) => {
      if (block.type === 'table') return;
      const row = sheet.addRow([block.type === 'li' ? '• ' + block.text : block.text]);
      if (block.type === 'h') row.font = { bold: true };
    });
    return Buffer.from(await workbook.xlsx.writeBuffer());
  }

  tables.forEach((table, index) => {
    const sheet = workbook.addWorksheet('جدول ' + (index + 1), { views: [{ rightToLeft: true }] });
    table.rows.forEach((row) => sheet.addRow(row));
    const header = sheet.getRow(1);
    header.font = { bold: true };
    header.eachCell((cell) => {
      cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFDCE6F5' } };
    });
    sheet.columns.forEach((column) => {
      column.width = 26;
      column.alignment = { horizontal: 'right', wrapText: true };
    });
  });

  return Buffer.from(await workbook.xlsx.writeBuffer());
}

// ---------- PPTX ----------
async function buildPptx(blocks, title) {
  const PptxGenJS = require('pptxgenjs');
  const deck = new PptxGenJS();
  deck.rtlMode = true;
  deck.layout = 'LAYOUT_16x9';

  const titleSlide = deck.addSlide();
  titleSlide.addText(title, {
    x: 0.5,
    y: 2.2,
    w: 9,
    h: 1.4,
    fontSize: 34,
    bold: true,
    align: 'right',
    rtlMode: true,
    color: '1F2937',
  });

  let slide = null;
  let bulletCount = 0;
  const newSlide = (heading) => {
    slide = deck.addSlide();
    bulletCount = 0;
    if (heading) {
      slide.addText(heading, { x: 0.5, y: 0.4, w: 9, h: 0.9, fontSize: 26, bold: true, align: 'right', rtlMode: true });
    }
    return slide;
  };

  blocks.forEach((block) => {
    if (block.type === 'table') {
      newSlide('جدول');
      slide.addTable(block.rows, { x: 0.5, y: 1.4, w: 9, fontSize: 12, rtlMode: true, align: 'right' });
      return;
    }
    if (block.type === 'h') {
      newSlide(block.text);
      return;
    }
    if (!slide || bulletCount >= 7) newSlide(null);
    slide.addText((block.type === 'li' ? '' : '') + block.text, {
      x: 0.6,
      y: 1.5 + bulletCount * 0.62,
      w: 8.8,
      h: 0.6,
      fontSize: 16,
      align: 'right',
      rtlMode: true,
      bullet: { code: '2022' },
    });
    bulletCount += 1;
  });

  const data = await deck.write({ outputType: 'nodebuffer' });
  return Buffer.from(data);
}

// ---------- TXT / CSV ----------
function buildTxt(blocks, title) {
  const lines = [title, ''];
  blocks.forEach((block) => {
    if (block.type === 'table') {
      block.rows.forEach((row) => lines.push(row.join('\t')));
      lines.push('');
      return;
    }
    if (block.type === 'h') {
      lines.push(block.text, '');
      return;
    }
    lines.push(block.type === 'li' ? '• ' + block.text : block.text, '');
  });
  return Buffer.from(lines.join('\n'), 'utf8');
}

function csvCell(value) {
  const text = String(value === undefined || value === null ? '' : value);
  return /[",\n]/.test(text) ? '"' + text.replace(/"/g, '""') + '"' : text;
}

function buildCsv(blocks) {
  const tables = blocks.filter((block) => block.type === 'table' && block.rows.length);
  const lines = [];
  if (tables.length) {
    tables.forEach((table) => {
      table.rows.forEach((row) => lines.push(row.map(csvCell).join(',')));
      lines.push('');
    });
  } else {
    blocks.forEach((block) => {
      if (block.type === 'table') return;
      lines.push(csvCell(block.text));
    });
  }
  return Buffer.from('\uFEFF' + lines.join('\n'), 'utf8');
}

const FORMATS = ['pdf', 'docx', 'xlsx', 'pptx', 'txt', 'csv'];

function pickFormat(requested, blocks) {
  const wanted = String(requested || '').toLowerCase().replace('.', '');
  if (FORMATS.includes(wanted)) return wanted;
  const hasTable = blocks.some((block) => block.type === 'table');
  return hasTable ? 'xlsx' : 'pdf';
}

function safeName(title, format) {
  const base = String(title || 'miki-file')
    .replace(/[\\/:*?"<>|\n\r]/g, ' ')
    .trim()
    .slice(0, 60) || 'miki-file';
  return base + '.' + format;
}

async function build({ title, text, format }) {
  const blocks = parseBlocks(text);
  const chosen = pickFormat(format, blocks);
  const name = safeName(title || titleOf(blocks), chosen);

  let buffer;
  if (chosen === 'pdf') buffer = await buildPdf(blocks, title || titleOf(blocks));
  else if (chosen === 'docx') buffer = await buildDocx(blocks, title || titleOf(blocks));
  else if (chosen === 'xlsx') buffer = await buildXlsx(blocks, title || titleOf(blocks));
  else if (chosen === 'pptx') buffer = await buildPptx(blocks, title || titleOf(blocks));
  else if (chosen === 'csv') buffer = buildCsv(blocks);
  else buffer = buildTxt(blocks, title || titleOf(blocks));

  return { name, mimeType: MIME[chosen], format: chosen, buffer };
}

module.exports = { build, parseBlocks, pickFormat, FORMATS, MIME };
