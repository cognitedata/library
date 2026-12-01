import { describe, expect, it } from "vitest";

import {
	doesDocumentPreviewApiSupportFile,
	getComputedMimeType,
	getViewerType,
	inferMimeTypeFromUrl,
	isNativelySupportedMimeType,
	isOutlookMsgFile,
	isTiffFile,
	isTiffMimeType,
	OutlookMessageMimeType,
} from "@/cognite-file-viewer/mimeTypes";

describe(isOutlookMsgFile.name, () => {
	it("detects Outlook messages by mime type and extension", () => {
		expect(
			isOutlookMsgFile({
				mimeType: OutlookMessageMimeType.MSG,
				name: "report.msg",
			})
		).toBe(true);
		expect(isOutlookMsgFile({ name: "trip.msg" })).toBe(true);
		expect(isOutlookMsgFile({ name: "report.pdf" })).toBe(false);
	});
});

describe(getViewerType.name, () => {
	it("routes Outlook messages to the email viewer", () => {
		expect(getViewerType(OutlookMessageMimeType.MSG)).toBe("email");
	});
});

describe(isNativelySupportedMimeType.name, () => {
	it("accepts native types only", () => {
		expect(isNativelySupportedMimeType("image/png")).toBe(true);
		expect(isNativelySupportedMimeType("application/msword")).toBe(false);
		expect(isNativelySupportedMimeType(null)).toBe(false);
		expect(isNativelySupportedMimeType(undefined)).toBe(false);
	});
});

describe(doesDocumentPreviewApiSupportFile.name, () => {
	it("matches Office mime types and extensions but never Outlook messages", () => {
		expect(
			doesDocumentPreviewApiSupportFile({ mimeType: "application/msword" })
		).toBe(true);
		expect(
			doesDocumentPreviewApiSupportFile({ name: "report.DOCX?v=1#top" })
		).toBe(true);
		expect(
			doesDocumentPreviewApiSupportFile({
				mimeType: "image/png",
				name: "pic.png",
			})
		).toBe(false);
		expect(doesDocumentPreviewApiSupportFile({})).toBe(false);
		expect(doesDocumentPreviewApiSupportFile({ name: "mail.msg" })).toBe(false);
	});

	it("ignores names without a usable extension", () => {
		expect(doesDocumentPreviewApiSupportFile({ name: "README" })).toBe(false);
		expect(doesDocumentPreviewApiSupportFile({ name: ".docx" })).toBe(false);
		expect(doesDocumentPreviewApiSupportFile({ name: "trailing." })).toBe(
			false
		);
	});
});

describe(inferMimeTypeFromUrl.name, () => {
	it("maps known extensions and returns undefined otherwise", () => {
		expect(inferMimeTypeFromUrl("files/a/b/manual.PDF?v=1")).toBe(
			"application/pdf"
		);
		expect(inferMimeTypeFromUrl("scan.tif")).toBe("image/tiff");
		expect(inferMimeTypeFromUrl("archive.zip")).toBeUndefined();
	});
});

describe(getComputedMimeType.name, () => {
	it("prefers the mime type, canonicalises aliases and falls back to the name", () => {
		expect(getComputedMimeType({ mimeType: "image/jpg" })).toBe("image/jpeg");
		expect(getComputedMimeType({ mimeType: "image/tif" })).toBe("image/tiff");
		expect(getComputedMimeType({ mimeType: "image/svg" })).toBe(
			"image/svg+xml"
		);
		expect(getComputedMimeType({ mimeType: "application/txt" })).toBe(
			"text/plain"
		);
		expect(
			getComputedMimeType({ mimeType: "application/pdf", name: "x.png" })
		).toBe("application/pdf");
		expect(getComputedMimeType({ name: "photo.png" })).toBe("image/png");
		expect(getComputedMimeType({})).toBeUndefined();
	});
});

describe(isTiffFile.name, () => {
	it("detects TIFF by mime type or extension", () => {
		expect(isTiffFile({ mimeType: "image/tif" })).toBe(true);
		expect(
			isTiffFile({ mimeType: "application/octet-stream", name: "scan.TIFF" })
		).toBe(true);
		expect(isTiffFile({ mimeType: "application/pdf", name: "doc.pdf" })).toBe(
			false
		);
		expect(isTiffFile({ mimeType: "application/pdf" })).toBe(false);
	});
});

describe(isTiffMimeType.name, () => {
	it("handles missing and aliased values", () => {
		expect(isTiffMimeType(undefined)).toBe(false);
		expect(isTiffMimeType("image/tif")).toBe(true);
		expect(isTiffMimeType("image/png")).toBe(false);
	});
});

describe("getViewerType by category", () => {
	it("classifies every supported family", () => {
		expect(getViewerType(undefined)).toBe("unsupported");
		expect(getViewerType("application/pdf")).toBe("pdf");
		expect(getViewerType("image/jpg")).toBe("image");
		expect(getViewerType("text/csv")).toBe("text");
		expect(getViewerType("application/vnd.ms-excel")).toBe("pdf");
		expect(getViewerType("application/zip")).toBe("unsupported");
	});
});
