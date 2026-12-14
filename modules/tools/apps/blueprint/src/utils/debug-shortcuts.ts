const DEBUG_KEY = "blueprint.debugShortcuts";

/** `localStorage.setItem("blueprint.debugShortcuts", "1")` turns on keyboard / history logging. */
export function isShortcutDebugEnabled(): boolean {
  try {
    return typeof localStorage !== "undefined" && localStorage.getItem(DEBUG_KEY) === "1";
  } catch {
    return false;
  }
}

export function shortcutDebugLog(message: string, ...extra: unknown[]): void {
  if (!isShortcutDebugEnabled()) return;
  // eslint-disable-next-line no-console
  console.info(`[shortcuts] ${message}`, ...extra);
}
