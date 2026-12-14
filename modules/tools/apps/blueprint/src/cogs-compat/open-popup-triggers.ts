/**
 * The elements whose dropdown menu is open right now. The dropdown shim fills it; the tooltip shim
 * reads it, so a button's tooltip never shows on top of (or under) the menu that button opened.
 */

const openTriggers = new Set<Element>();
const listeners = new Set<() => void>();
let version = 0;

function notify() {
  version += 1;
  for (const listener of listeners) listener();
}

export function markPopupTriggerOpen(trigger: Element) {
  if (openTriggers.has(trigger)) return;
  openTriggers.add(trigger);
  notify();
}

export function markPopupTriggerClosed(trigger: Element) {
  if (!openTriggers.delete(trigger)) return;
  notify();
}

export function subscribeToPopupTriggers(listener: () => void) {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

/** Changes whenever a menu opens or closes (a snapshot for `useSyncExternalStore`). */
export function popupTriggersVersion() {
  return version;
}

/** True while a menu is open whose trigger is this element, inside it, or around it. */
export function hasOpenPopupTrigger(anchor: Element | null | undefined): boolean {
  if (!anchor) return false;
  for (const trigger of openTriggers) {
    if (!trigger.isConnected) {
      openTriggers.delete(trigger);
      continue;
    }
    if (trigger === anchor || anchor.contains(trigger) || trigger.contains(anchor)) return true;
  }
  return false;
}
