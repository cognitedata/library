import { describe, expect, it } from "vitest";

import {
  TEXT_RICH_HTML_ATTR,
  plainTextFromRichHtmlFragment,
  sanitizeTextRichHtml,
} from "./textRichHtml";

describe("textRichHtml", () => {
  it("exports the rich text attribute name", () => {
    expect(TEXT_RICH_HTML_ATTR).toBe("richTextHtml");
  });

  it("sanitizes allowed rich text tags and strips scripts", () => {
    const html = '<b>bold</b><script>alert(1)</script><span style="color:#f00">x</span>';
    const sanitized = sanitizeTextRichHtml(html);
    expect(sanitized).toContain("<b>bold</b>");
    expect(sanitized).not.toContain("script");
    expect(sanitized).toContain('style="color:#f00"');
  });

  it("extracts plain text from html fragments", () => {
    expect(plainTextFromRichHtmlFragment("<b>Hello</b><br/>world")).toBe("Helloworld");
  });

  it("never runs markup from the fragment while extracting text", () => {
    const g = globalThis as unknown as { __richTextXss?: number };
    g.__richTextXss = 0;
    // A detached element still loads this image; the sanitizer must drop the handler first.
    const text = plainTextFromRichHtmlFragment(
      '<img src="x" onerror="globalThis.__richTextXss = 1">visible<script>globalThis.__richTextXss = 2</script>'
    );

    expect(text).toBe("visible");
    expect(g.__richTextXss).toBe(0);
  });
});
