/**
 * Bound FILE_URL load pipelines — the pdf slot alone leaves getURL + annotations parallel across
 * 18 files. Two at a time keeps split pages (same cached file) from loading strictly one by one.
 */
const MAX_CONCURRENT_FILE_URL_LOADS = 2;

let activeFileUrlLoads = 0;
const fileUrlLoadWaiters: Array<() => void> = [];

function releaseFileUrlLoadSlot(): void {
  activeFileUrlLoads = Math.max(0, activeFileUrlLoads - 1);
  const next = fileUrlLoadWaiters.shift();
  if (next) {
    next();
  }
}

export async function withFileUrlLoadSlot<T>(fn: () => Promise<T>): Promise<T> {
  if (activeFileUrlLoads >= MAX_CONCURRENT_FILE_URL_LOADS) {
    await new Promise<void>((resolve) => {
      fileUrlLoadWaiters.push(resolve);
    });
  }
  activeFileUrlLoads++;
  try {
    return await fn();
  } finally {
    releaseFileUrlLoadSlot();
  }
}
