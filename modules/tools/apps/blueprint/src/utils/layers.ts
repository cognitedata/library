/**
 * The app's one z-index scale. Every floating piece of UI takes its z-index from here, so what
 * sits above what is decided in one place.
 *
 * Cogs modals are the exception that proves the rule: their root is `position: static`, so the
 * backdrop and the dialog stack on their own. Their values are set on `.cogs-modal` and
 * `.cogs-modal-backdrop` in style.css and must match `modal` / `confirm` / `blockingDialog` here
 * (a test checks).
 */
export const LAYERS = {
  /** Canvas chrome: toolbars, the selection toolbar, hints, the canvas spinner. Stays below 1000. */
  canvasChrome: 900,
  /** The text editor over the canvas, above the rest of the chrome. */
  canvasTextEditor: 950,
  /** Floating cards: asset, time series and relation cards and the time series connector. */
  card: 1000,
  /** Drawers and side panels (comments, search). */
  drawer: 1300,
  /** Cogs modals (backdrop and dialog). */
  modal: 1400,
  /** Confirm dialogs, above any modal that opened them. */
  confirm: 1500,
  /** Menus, selects and popovers (the shared portal container). */
  popup: 2000,
  /** Tooltips, above any menu they explain (their own portal container). */
  tooltip: 2500,
  /** Toasts. */
  toast: 3000,
  /** Loading and error overlays that block the whole page. */
  overlay: 4000,
  /**
   * Must-answer dialogs that can open while a page overlay is up and that the overlay may be
   * waiting on ("Keep your unsaved changes?" holds the load; the leave dialog follows a navigation
   * save). Under the overlay nobody could answer them and the page would never open. Nothing may
   * portal out of such a dialog (menus and tooltips sit lower), so keep them to plain buttons and
   * checkboxes.
   */
  blockingDialog: 4500,
} as const;

export type Layer = keyof typeof LAYERS;

/** The same layers as Tailwind classes (written out in full so Tailwind finds them). */
export const LAYER_CLASS: Record<Layer, string> = {
  canvasChrome: "z-[900]",
  canvasTextEditor: "z-[950]",
  card: "z-[1000]",
  drawer: "z-[1300]",
  modal: "z-[1400]",
  confirm: "z-[1500]",
  popup: "z-[2000]",
  tooltip: "z-[2500]",
  toast: "z-[3000]",
  overlay: "z-[4000]",
  blockingDialog: "z-[4500]",
};
