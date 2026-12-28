import { describe, expect, it, vi } from "vitest";

// PdfRenderer pulls in pdfjs-dist worker setup that cannot load in jsdom.
vi.mock("@/cognite-file-viewer/PdfRenderer", () => ({
	PdfRenderer: () => null,
}));

import {
	loadPdfRendererModule,
	prefetchPdfRenderer,
} from "@/cognite-file-viewer/loadPdfRenderer";

describe("loadPdfRenderer", () => {
	it("loads the PdfRenderer module dynamically", async () => {
		const mod = await loadPdfRendererModule();
		expect(mod).toHaveProperty("PdfRenderer");
	});

	it("is a no-op when prefetchPdfRenderer is called in test mode", () => {
		expect(() => prefetchPdfRenderer()).not.toThrow();
	});
});
