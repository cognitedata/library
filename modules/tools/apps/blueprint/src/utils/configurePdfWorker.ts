import * as PDFJS from "pdfjs-dist";
import pdfWorkerUrl from "pdfjs-dist/build/pdf.worker.min.mjs?url";

let configured = false;

/** Point pdfjs at a same-origin worker bundle (CSP-safe for App Hosting). */
export function configurePdfWorker(): void {
  if (configured) return;
  PDFJS.GlobalWorkerOptions.workerSrc = pdfWorkerUrl;
  configured = true;
}
