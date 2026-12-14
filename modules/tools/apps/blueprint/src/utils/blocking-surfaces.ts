import { useEffect, useRef, useSyncExternalStore } from "react";

/**
 * Blocking surfaces and the Escape dismiss stack.
 *
 * A blocking surface is anything that takes over the page for a while: a modal, a drawer, a
 * confirm dialog, a loading overlay. While at least one is open:
 * - the floating cards and the selection toolbar hide (they come back when it closes),
 * - canvas shortcuts are off unless the key comes from the canvas itself,
 * - toasts drop behind and pause, but only for page overlays and the must-answer dialogs above
 *   them (they stay readable over modals).
 *
 * The dismiss stack decides what one Escape closes: the most recently opened entry, and only that
 * one. Small popups (a field picker, a popover, a relation card, a search) close themselves through
 * it. A blocking surface also takes a place in the stack, so Escape goes to the modal on top (which
 * closes itself) and never reaches anything below it. One capture listener on `window` handles
 * the key before the canvas or any React handler sees it.
 */

/** "blocking" is a must-answer dialog above the page overlays (LAYERS.blockingDialog). */
export type BlockingSurfaceKind = "drawer" | "modal" | "confirm" | "blocking" | "overlay";

type StackEntry =
  | { id: number; type: "surface"; kind: BlockingSurfaceKind }
  | { id: number; type: "dismiss"; dismiss: () => void };

type Snapshot = { open: boolean; toastsObscured: boolean };

const CLOSED: Snapshot = { open: false, toastsObscured: false };

let stack: StackEntry[] = [];
let nextId = 1;
let snapshot: Snapshot = CLOSED;
const listeners = new Set<() => void>();
let escapeListenerAttached = false;

function computeSnapshot(): Snapshot {
  let open = false;
  let toastsObscured = false;
  for (const entry of stack) {
    if (entry.type !== "surface") continue;
    open = true;
    // Toasts sit under both (LAYERS.toast), behind their backdrop.
    if (entry.kind === "overlay" || entry.kind === "blocking") toastsObscured = true;
  }
  if (open === snapshot.open && toastsObscured === snapshot.toastsObscured) return snapshot;
  return open ? { open, toastsObscured } : CLOSED;
}

function commit(next: StackEntry[]): void {
  stack = next;
  const previous = snapshot;
  snapshot = computeSnapshot();
  syncEscapeListener();
  if (snapshot !== previous) {
    for (const listener of [...listeners]) listener();
  }
}

function remove(id: number): void {
  if (!stack.some((entry) => entry.id === id)) return;
  commit(stack.filter((entry) => entry.id !== id));
}

/** Radix menus and open listboxes close themselves on Escape; the key is theirs first. */
function isInsidePopupList(target: EventTarget | null): boolean {
  const el = target as Element | null;
  if (!el || typeof el.closest !== "function") return false;
  return el.closest('[data-radix-popper-content-wrapper], [role="listbox"]') != null;
}

function onEscapeKeyDown(e: KeyboardEvent): void {
  if (e.key !== "Escape" || e.isComposing) return;
  if (e.metaKey || e.ctrlKey || e.altKey || e.shiftKey) return;
  const top = stack[stack.length - 1];
  // A blocking surface on top closes itself; nothing below it may react.
  if (!top || top.type !== "dismiss") return;
  if (isInsidePopupList(e.target)) return;
  e.preventDefault();
  e.stopPropagation();
  remove(top.id);
  top.dismiss();
}

function syncEscapeListener(): void {
  if (typeof window === "undefined") return;
  const wanted = stack.some((entry) => entry.type === "dismiss");
  if (wanted === escapeListenerAttached) return;
  escapeListenerAttached = wanted;
  if (wanted) window.addEventListener("keydown", onEscapeKeyDown, true);
  else window.removeEventListener("keydown", onEscapeKeyDown, true);
}

/** Registers an open blocking surface. Call the returned function when it closes. */
export function openBlockingSurface(kind: BlockingSurfaceKind): () => void {
  const id = nextId++;
  commit([...stack, { id, type: "surface", kind }]);
  return () => remove(id);
}

/** Puts a popup on top of the dismiss stack: the next Escape calls `dismiss`. */
export function pushDismissible(dismiss: () => void): () => void {
  const id = nextId++;
  commit([...stack, { id, type: "dismiss", dismiss }]);
  return () => remove(id);
}

/** True while any blocking surface is open. */
export function isBlockingSurfaceOpen(): boolean {
  return snapshot.open;
}

export function subscribeBlockingSurfaces(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

function getSnapshot(): Snapshot {
  return snapshot;
}

/** While mounted and `active`, the calling component counts as an open blocking surface. */
export function useBlockingSurface(active: boolean, kind: BlockingSurfaceKind): void {
  useEffect(() => {
    if (!active) return undefined;
    return openBlockingSurface(kind);
  }, [active, kind]);
}

/** Re-renders when a blocking surface opens or the last one closes. */
export function useIsBlockingSurfaceOpen(): boolean {
  return useSyncExternalStore(subscribeBlockingSurfaces, getSnapshot, getSnapshot).open;
}

/** True while a page overlay is open: toasts drop behind it. */
export function useToastsObscured(): boolean {
  return useSyncExternalStore(subscribeBlockingSurfaces, getSnapshot, getSnapshot).toastsObscured;
}

/**
 * While mounted and `active`, the next Escape calls `onDismiss` (unless something opened later is
 * on top). The latest `onDismiss` is used, so callers need not memoise it.
 */
export function useDismissOnEscape(onDismiss: (() => void) | undefined, active = true): void {
  const onDismissRef = useRef(onDismiss);
  onDismissRef.current = onDismiss;
  const enabled = active && onDismiss != null;
  useEffect(() => {
    if (!enabled) return undefined;
    return pushDismissible(() => onDismissRef.current?.());
  }, [enabled]);
}

/** Clears every entry. Tests only. */
export function resetBlockingSurfacesForTests(): void {
  commit([]);
}
