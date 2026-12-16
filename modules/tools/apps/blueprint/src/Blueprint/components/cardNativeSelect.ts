import type React from "react";

import { NATIVE_SELECT_ATTRIBUTE, NATIVE_SELECT_WHEN_SELECTED } from "@/ornate/shortcuts/registry";

const INTERACTIVE_SELECTOR = "button, a, input, select, textarea, [role='button']";

/** Content clicks give the card keyboard focus, so shortcuts see the card as the key's target. */
function focusCardOnPointerDown(e: React.PointerEvent<HTMLElement>): void {
  if (e.button !== 0) return;
  if ((e.target as HTMLElement).closest?.(INTERACTIVE_SELECTOR)) return;
  e.currentTarget.focus({ preventScroll: true });
}

/**
 * Props for a card's outer wrapper: its text is selectable and copyable, and blueprint shortcuts
 * (copy, cut, paste, select all) leave keys typed in it to the browser.
 */
export const CARD_NATIVE_SELECT_PROPS = {
  [NATIVE_SELECT_ATTRIBUTE]: "",
  tabIndex: -1,
  onPointerDown: focusCardOnPointerDown,
} as const;

/** For the Inspector: only text the user has selected there is the browser's, focus is not. */
export const SELECTED_TEXT_NATIVE_SELECT_PROPS = {
  [NATIVE_SELECT_ATTRIBUTE]: NATIVE_SELECT_WHEN_SELECTED,
} as const;
