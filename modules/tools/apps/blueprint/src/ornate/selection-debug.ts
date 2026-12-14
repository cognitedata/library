/**
 * Enable selection-flow console diagnostics:
 * - Automatically in Vite dev (`import.meta.env.DEV`)
 * - Or set `localStorage.setItem('ORNATE_SELECTION_DEBUG', '1')` and refresh
 */
export function isOrnateSelectionDebugEnabled(): boolean {
  if (typeof window === "undefined") {
    return false;
  }
  try {
    return (
      import.meta.env.DEV === true || window.localStorage.getItem("ORNATE_SELECTION_DEBUG") === "1"
    );
  } catch {
    return import.meta.env.DEV === true;
  }
}
