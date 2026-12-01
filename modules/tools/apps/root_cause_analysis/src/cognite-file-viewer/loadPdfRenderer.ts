let prefetchStarted = false;

export function loadPdfRendererModule() {
  return import('./PdfRenderer');
}

/** Warm the PDF chunk after initial paint so opening a preview feels instant. */
export function prefetchPdfRenderer(): void {
  if (import.meta.env.MODE === 'test') return;
  if (prefetchStarted) return;
  prefetchStarted = true;
  void loadPdfRendererModule();
}
