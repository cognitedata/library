/** Limit concurrent pdf.js rasterization — 10+ parallel getDocument/render saturates the shared worker and wedges the load overlay. */
const MAX_CONCURRENT_PDF_RENDERS = 1;

export type PdfRenderPriority = "mount" | "background";

let activePdfRenders = 0;
const mountWaiters: Array<() => void> = [];
const backgroundWaiters: Array<() => void> = [];

export async function withPdfRenderSlot<T>(
  fn: () => Promise<T>,
  priority: PdfRenderPriority = "background"
): Promise<T> {
  if (activePdfRenders >= MAX_CONCURRENT_PDF_RENDERS) {
    await new Promise<void>((resolve) => {
      if (priority === "mount") {
        mountWaiters.push(resolve);
      } else {
        backgroundWaiters.push(resolve);
      }
    });
  } else {
    activePdfRenders++;
  }

  try {
    return await fn();
  } finally {
    const next = mountWaiters.shift() ?? backgroundWaiters.shift();
    if (next) {
      next();
    } else {
      activePdfRenders = Math.max(0, activePdfRenders - 1);
    }
  }
}

export function resetPdfRenderSlotForTesting(): void {
  activePdfRenders = 0;
  mountWaiters.length = 0;
  backgroundWaiters.length = 0;
}
