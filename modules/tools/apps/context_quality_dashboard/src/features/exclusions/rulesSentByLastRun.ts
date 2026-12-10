/** What the last run started from this browser was sent: how many of the config file's exclusion rules. */
const STORAGE_KEY = 'context-quality.rules-sent-by-last-run';

function browserStorage(): Pick<Storage, 'getItem' | 'setItem'> | null {
  try {
    return typeof window === 'undefined' ? null : window.localStorage;
  } catch {
    return null;
  }
}

/** Remembers how many file rules the run just started carries; 0 for a run that uses none (a rerun with the defaults). */
export function recordRulesSent(count: number, storage = browserStorage()): void {
  try {
    storage?.setItem(STORAGE_KEY, String(count));
  } catch {
    // the browser would not store it: the backend flag then stays quiet, which is the safe side
  }
}

export function rulesSentByLastRun(storage = browserStorage()): number {
  try {
    const count = Number(storage?.getItem(STORAGE_KEY) ?? 0);
    return Number.isInteger(count) && count > 0 ? count : 0;
  } catch {
    return 0;
  }
}
