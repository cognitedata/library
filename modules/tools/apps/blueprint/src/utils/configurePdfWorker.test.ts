import * as PDFJS from "pdfjs-dist";
import { describe, expect, it, vi } from "vitest";

// Third-party PDF library; stubbed to inspect worker configuration without loading pdfjs binary.
vi.mock("pdfjs-dist", () => ({
  GlobalWorkerOptions: { workerSrc: "" },
}));

describe("configurePdfWorker", () => {
  it("configures the pdf worker only on first call", async () => {
    vi.resetModules();
    const { configurePdfWorker } = await import("./configurePdfWorker");

    configurePdfWorker();
    const workerSrc = PDFJS.GlobalWorkerOptions.workerSrc;
    expect(workerSrc).toBeTruthy();

    configurePdfWorker();
    expect(PDFJS.GlobalWorkerOptions.workerSrc).toBe(workerSrc);
  });
});
