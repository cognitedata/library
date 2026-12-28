import UTIF from "utif";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { decodeTiffFirstPage } from "@/cognite-file-viewer/decodeTiff";

// Stub UTIF binary TIFF decoding so unit tests do not require real TIFF payloads.
vi.mock("utif", () => ({
	default: {
		decode: vi.fn(() => [{ width: 4, height: 2 }]),
		decodeImage: vi.fn(),
		toRGBA8: vi.fn(() => new Uint8Array(4 * 2 * 4)),
	},
}));

describe(decodeTiffFirstPage.name, () => {
	beforeEach(() => {
		vi.mocked(UTIF.decode).mockReturnValue([{ width: 4, height: 2 }]);
		vi.mocked(UTIF.toRGBA8).mockReturnValue(new Uint8Array(4 * 2 * 4));
	});

	it("returns a PNG data URL and dimensions for the first TIFF page", async () => {
		const fakeCtx: Partial<CanvasRenderingContext2D> = {
			createImageData: ((w: number, h: number) => ({
				width: w,
				height: h,
				data: new Uint8ClampedArray(w * h * 4),
				colorSpace: "srgb",
			})) as CanvasRenderingContext2D["createImageData"],
			putImageData: vi.fn(),
		};
		const fakeCanvas: Partial<HTMLCanvasElement> = {
			width: 0,
			height: 0,
			getContext: (() => fakeCtx) as never,
			toDataURL: vi.fn(() => "data:image/png;base64,abc"),
		};
		vi.spyOn(document, "createElement").mockReturnValue(
			fakeCanvas as HTMLCanvasElement
		);

		const blob = new Blob([new Uint8Array([1, 2, 3])], { type: "image/tiff" });

		const decoded = await decodeTiffFirstPage(blob);

		expect(UTIF.decode).toHaveBeenCalledOnce();
		expect(UTIF.decodeImage).toHaveBeenCalledOnce();
		expect(decoded.width).toBe(4);
		expect(decoded.height).toBe(2);
		expect(decoded.dataUrl).toBe("data:image/png;base64,abc");
	});

	it("throws when canvas context is unavailable", async () => {
		const fakeCanvas: Partial<HTMLCanvasElement> = {
			width: 0,
			height: 0,
			getContext: (() => null) as HTMLCanvasElement["getContext"],
			toDataURL: vi.fn(),
		};
		vi.spyOn(document, "createElement").mockReturnValue(
			fakeCanvas as HTMLCanvasElement
		);

		const blob = new Blob([new Uint8Array([1, 2, 3])], { type: "image/tiff" });

		await expect(decodeTiffFirstPage(blob)).rejects.toThrow(
			"Canvas is not available"
		);
	});

	it("throws when the TIFF has no pages", async () => {
		vi.mocked(UTIF.decode).mockReturnValue([]);
		const blob = new Blob([new Uint8Array([1, 2, 3])], { type: "image/tiff" });

		await expect(decodeTiffFirstPage(blob)).rejects.toThrow(
			"TIFF file contains no pages"
		);
	});
});
