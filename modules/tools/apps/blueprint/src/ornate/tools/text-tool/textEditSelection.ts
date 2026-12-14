const HOST_SELECTOR = ".div-textbox";

let lastRange: Range | null = null;

function getHost(): HTMLElement | null {
  return document.querySelector<HTMLElement>(HOST_SELECTOR);
}

/**
 * Call while the user changes selection/caret inside the in-canvas text editor
 * so a color pick (which steals focus) can still restore the range.
 */
export function captureTextEditSelection(): void {
  const h = getHost();
  if (!h) {
    return;
  }
  const sel = document.getSelection();
  if (!sel || !sel.rangeCount) {
    return;
  }
  const r = sel.getRangeAt(0);
  if (!h.contains(r.commonAncestorContainer)) {
    return;
  }
  lastRange = r.cloneRange();
}

export function clearTextEditSelection(): void {
  lastRange = null;
}

/**
 * Apply a fill color to the live contenteditable, if one is open.
 * - Restores the last non-collapsed range when possible (e.g. after color UI took focus).
 * - Selection: `foreColor` for partial runs; collapsed caret: set host `color` for new typing.
 * @returns true if a text-edit host was found and updated
 */
export function applyTextEditForeColor(color: string): boolean {
  const h = getHost();
  if (!h || !h.isConnected) {
    return false;
  }
  h.focus();
  const sel = document.getSelection();
  if (lastRange) {
    try {
      if (h.contains(lastRange.commonAncestorContainer)) {
        sel?.removeAllRanges();
        sel?.addRange(lastRange);
      }
    } catch {
      // invalid range; continue with current selection
    }
  }
  if (!sel || !sel.rangeCount) {
    h.style.color = color;
    return true;
  }
  const r = sel.getRangeAt(0);
  if (!h.contains(r.commonAncestorContainer)) {
    h.style.color = color;
    return true;
  }
  if (sel.isCollapsed) {
    h.style.color = color;
    return true;
  }
  try {
    document.execCommand("styleWithCSS", false, "true");
  } catch {
    /* ignore: not supported in all environments */
  }
  return document.execCommand("foreColor", false, color);
}
