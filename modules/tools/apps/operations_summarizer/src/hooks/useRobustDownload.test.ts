import { act, renderHook } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { SummaryInstance } from "@/types/operations";
import { useRobustDownload } from "./useRobustDownload";

vi.mock("@/utils/summaryDownload", () => ({
	extractSummaryContent: vi.fn(() => ({
		content: "",
		name: "empty-summary",
		description: "",
		mimeType: "text/markdown",
	})),
	downloadSummaryAsMarkdown: vi.fn(),
	downloadSummaryAsPdf: vi.fn(),
}));

const emptySummary: SummaryInstance = {
	externalId: "ops_summary_2026-11-01_2026-11-05_empty",
	space: "ops_summaries",
	createdTime: Date.parse("2026-11-06T12:00:00Z"),
	properties: {},
};

describe("C22: useRobustDownload rejects empty/0-byte content", () => {
	beforeEach(async () => {
		const sd = await import("@/utils/summaryDownload");
		vi.mocked(sd.downloadSummaryAsMarkdown).mockClear();
		vi.mocked(sd.downloadSummaryAsPdf).mockClear();
		vi.mocked(sd.extractSummaryContent).mockReturnValue({
			content: "",
			name: "empty-summary",
			description: "",
			mimeType: "text/markdown",
		});
	});

	it("rejects empty content in direct markdown download without downloading a 0-byte file", async () => {
		const sd = await import("@/utils/summaryDownload");
		const { result } = renderHook(() => useRobustDownload());

		await expect(
			act(async () => {
				await result.current.downloadMarkdown(emptySummary);
			})
		).rejects.toThrow(/empty/i);

		expect(sd.downloadSummaryAsMarkdown).not.toHaveBeenCalled();
	});

	it("rejects whitespace-only content in PDF download and does not download a 0-byte markdown fallback", async () => {
		const sd = await import("@/utils/summaryDownload");
		vi.mocked(sd.extractSummaryContent).mockReturnValue({
			content: "   \n\t  ",
			name: "empty-summary",
			description: "",
			mimeType: "text/markdown",
		});

		const { result } = renderHook(() =>
			useRobustDownload({ fallbackToMarkdown: true })
		);

		await act(async () => {
			await result.current.downloadPdf(emptySummary);
		});

		expect(sd.downloadSummaryAsPdf).not.toHaveBeenCalled();
		expect(sd.downloadSummaryAsMarkdown).not.toHaveBeenCalled();
		expect(result.current.downloadError).toMatch(/fallback also failed/i);
	});
});
