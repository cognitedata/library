import type { ArrangeOp } from "../arrange/arrange";

/**
 * The shortcut registry: one place that defines every canvas shortcut. The key handler matches
 * against it and every tooltip / menu item prints from it, so what you read is what works.
 */

export type ShortcutId =
  | "undo"
  | "redo"
  | "copy"
  | "cut"
  | "paste"
  | "delete"
  | "selectAll"
  | "escape"
  | "nudge"
  | "recenter"
  | ArrangeOp;

type KeySpec = {
  /** Matched against `event.key` (lower-cased). */
  key?: string;
  /** Matched against `event.code` (layout independent, used for brackets). */
  code?: string;
  /** ⌘ on Mac, Ctrl elsewhere. */
  mod?: boolean;
  shift?: boolean;
  /** Only active on this platform family. */
  platform?: "mac" | "other";
  /** Plain Ctrl on non-Mac (e.g. Ctrl+Y). */
  ctrl?: boolean;
  /** Text printed for the key itself. */
  display: string;
  /** Printed on Mac instead of `display`. */
  macDisplay?: string;
};

type ShortcutDef = {
  id: ShortcutId;
  /** Plain name used in tooltips and menus. */
  name: string;
  /** The first spec is the one that is displayed; the rest are aliases. */
  keys: KeySpec[];
};

export const SHORTCUTS: Record<ShortcutId, ShortcutDef> = {
  undo: { id: "undo", name: "Undo", keys: [{ key: "z", mod: true, display: "Z" }] },
  redo: {
    id: "redo",
    name: "Redo",
    keys: [
      { key: "z", mod: true, shift: true, display: "Z" },
      { key: "y", ctrl: true, platform: "other", display: "Y" },
    ],
  },
  copy: { id: "copy", name: "Copy", keys: [{ key: "c", mod: true, display: "C" }] },
  cut: { id: "cut", name: "Cut", keys: [{ key: "x", mod: true, display: "X" }] },
  paste: { id: "paste", name: "Paste", keys: [{ key: "v", mod: true, display: "V" }] },
  delete: {
    id: "delete",
    name: "Delete",
    keys: [
      { key: "delete", display: "Del", macDisplay: "⌫" },
      { key: "backspace", display: "Backspace", macDisplay: "⌫" },
    ],
  },
  selectAll: { id: "selectAll", name: "Select all", keys: [{ key: "a", mod: true, display: "A" }] },
  escape: { id: "escape", name: "Deselect", keys: [{ key: "escape", display: "Esc" }] },
  nudge: { id: "nudge", name: "Nudge", keys: [{ display: "Arrow keys" }] },
  recenter: {
    id: "recenter",
    name: "Recenter",
    keys: [{ code: "Digit1", shift: true, display: "1" }],
  },
  forward: {
    id: "forward",
    name: "Bring forward",
    keys: [{ code: "BracketRight", mod: true, display: "]" }],
  },
  backward: {
    id: "backward",
    name: "Send backward",
    keys: [{ code: "BracketLeft", mod: true, display: "[" }],
  },
  front: {
    id: "front",
    name: "Bring to front",
    keys: [{ code: "BracketRight", mod: true, shift: true, display: "]" }],
  },
  back: {
    id: "back",
    name: "Send to back",
    keys: [{ code: "BracketLeft", mod: true, shift: true, display: "[" }],
  },
};

export function isMacPlatform(): boolean {
  if (typeof navigator === "undefined") return false;
  const platform = (navigator as Navigator & { userAgentData?: { platform?: string } })
    .userAgentData?.platform;
  return /mac|iphone|ipad/i.test(platform ?? navigator.platform ?? navigator.userAgent ?? "");
}

function specMatches(spec: KeySpec, e: KeyboardEvent, mac: boolean): boolean {
  if (spec.platform === "mac" && !mac) return false;
  if (spec.platform === "other" && mac) return false;
  if (e.altKey) return false;

  if (spec.ctrl) {
    if (!e.ctrlKey || e.metaKey) return false;
  } else {
    const modPressed = mac ? e.metaKey : e.ctrlKey;
    const strayMod = mac ? e.ctrlKey : e.metaKey;
    if (strayMod || modPressed !== !!spec.mod) return false;
  }
  if (e.shiftKey !== !!spec.shift) return false;

  if (spec.code) return e.code === spec.code;
  if (spec.key) return e.key.toLowerCase() === spec.key;
  return false;
}

/** Which shortcut (if any) a key event triggers. Arrow keys are handled by `matchNudge`. */
export function matchShortcut(
  e: KeyboardEvent,
  mac: boolean = isMacPlatform()
): ShortcutId | undefined {
  for (const def of Object.values(SHORTCUTS)) {
    if (def.keys.some((spec) => specMatches(spec, e, mac))) return def.id;
  }
  return undefined;
}

const ARROW_DELTAS: Record<string, { dx: number; dy: number }> = {
  ArrowLeft: { dx: -1, dy: 0 },
  ArrowRight: { dx: 1, dy: 0 },
  ArrowUp: { dx: 0, dy: -1 },
  ArrowDown: { dx: 0, dy: 1 },
};

export const NUDGE_STEP_PX = 1;
export const NUDGE_STEP_SHIFT_PX = 10;

/** Screen-pixel nudge for an arrow key (Shift = 10px). Undefined for any other key/modifier. */
export function matchNudge(e: KeyboardEvent): { dx: number; dy: number } | undefined {
  const dir = ARROW_DELTAS[e.key];
  if (!dir || e.metaKey || e.ctrlKey || e.altKey) return undefined;
  const step = e.shiftKey ? NUDGE_STEP_SHIFT_PX : NUDGE_STEP_PX;
  return { dx: dir.dx * step, dy: dir.dy * step };
}

/** "⌘Z" on Mac, "Ctrl+Z" elsewhere. */
export function getShortcutDisplay(id: ShortcutId, mac: boolean = isMacPlatform()): string {
  const spec = SHORTCUTS[id].keys[0];
  const keyText = mac && spec.macDisplay ? spec.macDisplay : spec.display;
  const parts: string[] = [];
  if (spec.mod) parts.push(mac ? "⌘" : "Ctrl");
  if (spec.shift) parts.push(mac ? "⇧" : "Shift");
  parts.push(keyText);
  return mac ? parts.join("") : parts.join("+");
}

/** "Name (shortcut)" - the one tooltip format used everywhere. */
export function withShortcut(
  name: string,
  id: ShortcutId | undefined,
  mac: boolean = isMacPlatform()
): string {
  return id ? `${name} (${getShortcutDisplay(id, mac)})` : name;
}

/**
 * True when the event comes from a place where typing happens (inputs, textareas, selects,
 * contenteditable, the text-tool textarea) - canvas shortcuts must never fire there.
 */
export function isTypingTarget(target: EventTarget | null): boolean {
  const el = target as HTMLElement | null;
  if (!el || typeof el.tagName !== "string") return false;
  const tag = el.tagName.toLowerCase();
  if (tag === "input" || tag === "textarea" || tag === "select") return true;
  if (el.isContentEditable) return true;
  // Menus, listboxes and dialogs use the arrow keys / Esc / Backspace themselves. Cogs modals
  // carry no dialog role, so they are matched by class.
  return (
    el.closest?.(
      '[contenteditable="true"], [role="textbox"], [role="combobox"], [role="menu"], [role="listbox"], [role="dialog"], .cogs-modal'
    ) != null
  );
}

/**
 * True when the key goes to somewhere text is typed (inputs, textareas, selects, contenteditable,
 * textbox / combobox roles). Menus, listboxes and dialogs are typing targets too, but have no text
 * to edit: Select all there must not fall through and select the whole page.
 */
export function isTextEntryTarget(target: EventTarget | null): boolean {
  const el = target as HTMLElement | null;
  if (!el || typeof el.tagName !== "string") return false;
  const tag = el.tagName.toLowerCase();
  if (tag === "input" || tag === "textarea" || tag === "select") return true;
  if (el.isContentEditable) return true;
  return el.closest?.('[contenteditable="true"], [role="textbox"], [role="combobox"]') != null;
}

/** Marks a surface (a pinned card) whose text the browser, not the blueprint, owns. */
export const NATIVE_SELECT_ATTRIBUTE = "data-native-select";
const NATIVE_SELECT_SELECTOR = `[${NATIVE_SELECT_ATTRIBUTE}]`;

/** The card (or other native-select surface) holding `node`, or null. */
export function getNativeSelectSurface(node: EventTarget | Node | null): HTMLElement | null {
  const start = node as Node | null;
  if (!start) return null;
  const el = start.nodeType === 1 ? (start as Element) : start.parentElement;
  return (el?.closest?.(NATIVE_SELECT_SELECTOR) as HTMLElement | null | undefined) ?? null;
}

/**
 * Value of `data-native-select` for a surface (the Inspector) that only owns keys while text in
 * it is selected. Focus alone does not: clicking one of its buttons must leave Select all, copy
 * and cut to the blueprint's shapes.
 */
export const NATIVE_SELECT_WHEN_SELECTED = "selected";

/** The native-select surface that owns keys typed in `node` just by being focused, or null. */
export function getFocusedNativeSelectSurface(node: EventTarget | Node | null): HTMLElement | null {
  const surface = getNativeSelectSurface(node);
  return surface?.getAttribute(NATIVE_SELECT_ATTRIBUTE) === NATIVE_SELECT_WHEN_SELECTED
    ? null
    : surface;
}

/** True for menus and listboxes: they have no text to select, so Select all there does nothing. */
export function isTextlessPopupTarget(target: EventTarget | null): boolean {
  const el = target as HTMLElement | null;
  if (!el || typeof el.tagName !== "string" || isTextEntryTarget(target)) return false;
  return el.closest?.('[role="menu"], [role="listbox"]') != null;
}

/** The native-select surface holding the user's selected text (not just a caret), or null. */
export function getNativeSelectionSurface(): HTMLElement | null {
  const selection = typeof window !== "undefined" ? window.getSelection?.() : null;
  if (!selection || selection.isCollapsed || selection.rangeCount === 0) return null;
  return (
    getNativeSelectSurface(selection.anchorNode) ?? getNativeSelectSurface(selection.focusNode)
  );
}
