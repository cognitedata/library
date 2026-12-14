import type { PDFFont } from "pdf-lib";

function breakLongToken(
  token: string,
  font: PDFFont,
  fontSize: number,
  maxWidth: number
): string[] {
  const chunks: string[] = [];
  let chunk = "";
  for (const char of token) {
    const candidate = chunk + char;
    if (font.widthOfTextAtSize(candidate, fontSize) <= maxWidth) {
      chunk = candidate;
    } else {
      if (chunk) chunks.push(chunk);
      chunk = char;
    }
  }
  if (chunk) chunks.push(chunk);
  return chunks.length > 0 ? chunks : [""];
}

function wrapTextToWidth(
  text: string,
  font: PDFFont,
  fontSize: number,
  maxWidth: number
): string[] {
  if (!text) return [""];

  const words = text.split(/\s+/).filter(Boolean);
  const lines: string[] = [];
  let currentLine = "";

  for (const word of words) {
    const candidate = currentLine ? `${currentLine} ${word}` : word;
    if (font.widthOfTextAtSize(candidate, fontSize) <= maxWidth) {
      currentLine = candidate;
      continue;
    }

    if (currentLine) {
      lines.push(currentLine);
      currentLine = "";
    }

    if (font.widthOfTextAtSize(word, fontSize) <= maxWidth) {
      currentLine = word;
    } else {
      const broken = breakLongToken(word, font, fontSize, maxWidth);
      lines.push(...broken.slice(0, -1));
      currentLine = broken[broken.length - 1] ?? "";
    }
  }

  if (currentLine) lines.push(currentLine);
  return lines.length > 0 ? lines : [""];
}

function markdownToTextLines(
  markdown: string,
  maxWidth: number,
  fontSize: number,
  regularFont: PDFFont,
  boldFont: PDFFont
): Array<{ text: string; isBold: boolean }> {
  const lines: Array<{ text: string; isBold: boolean }> = [];
  const paragraphs = markdown.split("\n");

  for (const para of paragraphs) {
    const trimmed = para.trim();
    if (!trimmed) {
      lines.push({ text: "", isBold: false });
      continue;
    }

    const isHeading = trimmed.startsWith("#");
    const textToRender = isHeading ? trimmed.replace(/^#+\s*/, "") : trimmed;
    const font = isHeading ? boldFont : regularFont;

    const cleaned = textToRender
      .replace(/\*\*(.+?)\*\*/g, "$1")
      .replace(/\*(.+?)\*/g, "$1")
      .replace(/\_(.+?)\_/g, "$1")
      .replace(/^[\-\*]\s+/, "")
      .replace(/^>\s+/, "");

    for (const wrapped of wrapTextToWidth(cleaned, font, fontSize, maxWidth)) {
      lines.push({ text: wrapped, isBold: isHeading });
    }
  }

  return lines;
}

/** StandardFonts Helvetica only supports WinAnsi; strip/replace unsupported glyphs. */
function toWinAnsiSafe(text: string): string {
  return text
    .replace(/[\u2018\u2019]/g, "'")
    .replace(/[\u201C\u201D]/g, '"')
    .replace(/[\u2013\u2014]/g, "-")
    .split("")
    .map((ch) => (ch.charCodeAt(0) <= 0xff ? ch : "?"))
    .join("");
}

/**
 * Build a PDF blob from markdown (headings rendered bold, syntax stripped).
 */
export async function buildPdfBlobFromMarkdown(
  markdown: string,
  title = "Document"
): Promise<Blob> {
  // pdf-lib is loaded on demand (not on the initial bundle) — report/PDF export is a
  // user-triggered action, not part of app boot. See never-blank design, Layer 1.
  const { PDFDocument, StandardFonts, rgb } = await import("pdf-lib");
  const pdfDoc = await PDFDocument.create();
  pdfDoc.setTitle(title);
  const font = await pdfDoc.embedFont(StandardFonts.Helvetica);
  const boldFont = await pdfDoc.embedFont(StandardFonts.HelveticaBold);

  const PAGE_WIDTH = 595;
  const PAGE_HEIGHT = 842;
  const MARGIN = 50;
  const LINE_HEIGHT = 14;
  const FONT_SIZE = 11;
  const usableWidth = PAGE_WIDTH - MARGIN * 2;

  const lines = markdownToTextLines(markdown, usableWidth, FONT_SIZE, font, boldFont);

  let page = pdfDoc.addPage([PAGE_WIDTH, PAGE_HEIGHT]);
  let y = PAGE_HEIGHT - MARGIN;

  for (const { text, isBold } of lines) {
    if (y < MARGIN + LINE_HEIGHT) {
      page = pdfDoc.addPage([PAGE_WIDTH, PAGE_HEIGHT]);
      y = PAGE_HEIGHT - MARGIN;
    }
    page.drawText(toWinAnsiSafe(text), {
      x: MARGIN,
      y,
      size: FONT_SIZE,
      font: isBold ? boldFont : font,
      color: rgb(0.1, 0.1, 0.1),
    });
    y -= LINE_HEIGHT;
  }

  const pdfBytes = await pdfDoc.save();
  const pdfBuffer = pdfBytes.buffer.slice(
    pdfBytes.byteOffset,
    pdfBytes.byteOffset + pdfBytes.byteLength
  ) as ArrayBuffer;
  return new Blob([pdfBuffer], { type: "application/pdf" });
}
