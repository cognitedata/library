import sanitizeHtml from "sanitize-html";

const RICH_TEXT: sanitizeHtml.IOptions = {
  allowedTags: ["br", "span", "b", "i", "strong", "em", "font"],
  allowedAttributes: {
    span: ["style"],
    font: ["color", "face", "size"],
    b: [],
    i: [],
    strong: [],
    em: [],
  },
  allowedStyles: {
    span: {
      color: [/^#/, /^rgb\(/, /^rgba\(/, /^hsl\(/, /^hsla\(/],
    },
  },
};

export const TEXT_RICH_HTML_ATTR = "richTextHtml";

export function sanitizeTextRichHtml(html: string): string {
  return sanitizeHtml(html, RICH_TEXT);
}

/**
 * Plain text of a rich text fragment. The fragment can be a saved shape attribute written by
 * another user, and even a detached element loads images and runs their event handlers, so it is
 * always sanitized before it is parsed.
 */
export function plainTextFromRichHtmlFragment(html: string): string {
  const safe = sanitizeTextRichHtml(html);
  if (typeof document === "undefined") {
    return safe.replace(/<[^>]+>/g, " ");
  }
  const t = document.createElement("div");
  t.innerHTML = safe;
  return t.innerText;
}
