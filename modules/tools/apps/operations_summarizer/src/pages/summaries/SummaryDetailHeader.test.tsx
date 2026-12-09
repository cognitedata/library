import { fireEvent, render, screen } from "@testing-library/react";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { DEFAULT_NODE_PROPERTIES } from "@/__mocks__/defaultNodeProperties";
import { parseAppConfig, setAppConfig } from "@/config/appConfig";
import type { SummaryInstance } from "@/types/operations";
import { SummaryDetailHeader } from "./SummaryDetailHeader";

beforeAll(() => {
	setAppConfig(parseAppConfig(DEFAULT_NODE_PROPERTIES));
});

const summary: SummaryInstance = {
	space: "ops_summaries",
	externalId: "ops_summary_2024-01-01_2024-01-03_2026-12-03_17_00_00_1",
	createdTime: Date.parse("2026-12-03T17:00:00Z"),
	properties: {
		cdf_cdm: {
			"CogniteFile/v1": {
				name: "Operations summary, Jan 1–3, 2024.pdf",
				description: "OPS:10000\nOperations summary",
				tags: ["range:2024-01-01..2024-01-03"],
			},
		},
	},
};

describe("C17: SummaryDetailHeader Period label displays summary period, not creation timestamp", () => {
	it("shows the summary period range under Period:, distinct from Created:", () => {
		render(
			<SummaryDetailHeader
				selectedSummary={summary}
				summaryName="Operations summary, Jan 1–3, 2024"
				isPdfFile={true}
				activeTab="summary"
				onTabChange={vi.fn()}
				onDownloadMd={vi.fn()}
				onDownloadPdf={vi.fn()}
			/>
		);

		const periodLabel = screen.getByText("Period:");
		const periodContainer = periodLabel.parentElement;
		expect(periodContainer?.textContent).toContain("Jan 1–3, 2024");
		expect(periodContainer?.textContent).not.toMatch(/2026/);
	});

	it("formats multi-day summary period like Nov 1–5, 2026", () => {
		const novSummary: SummaryInstance = {
			...summary,
			externalId: "ops_summary_2026-11-01_2026-11-05_2026-12-03_17_00_00_1",
		};
		render(
			<SummaryDetailHeader
				selectedSummary={novSummary}
				summaryName="Operations summary"
				isPdfFile={false}
				activeTab="summary"
				onTabChange={vi.fn()}
				onDownloadMd={vi.fn()}
				onDownloadPdf={vi.fn()}
			/>
		);

		const periodContainer = screen.getByText("Period:").parentElement;
		expect(periodContainer?.textContent).toContain("Nov 1–5, 2026");
	});
});

describe("C18: SummaryDetailHeader keyboard navigation on tabs", () => {
	it("moves focus and switches tabs with ArrowRight, ArrowLeft, Home, and End", () => {
		const onTabChange = vi.fn();
		const { rerender } = render(
			<SummaryDetailHeader
				selectedSummary={summary}
				summaryName="Operations summary"
				isPdfFile={false}
				activeTab="summary"
				onTabChange={onTabChange}
				onDownloadMd={vi.fn()}
				onDownloadPdf={vi.fn()}
			/>
		);

		const summaryTab = screen.getByRole("tab", { name: /summary/i });
		const podcastTab = screen.getByRole("tab", { name: /podcast/i });

		summaryTab.focus();
		fireEvent.keyDown(summaryTab, { key: "ArrowRight" });
		expect(onTabChange).toHaveBeenLastCalledWith("podcast");
		expect(document.activeElement).toBe(podcastTab);

		rerender(
			<SummaryDetailHeader
				selectedSummary={summary}
				summaryName="Operations summary"
				isPdfFile={false}
				activeTab="podcast"
				onTabChange={onTabChange}
				onDownloadMd={vi.fn()}
				onDownloadPdf={vi.fn()}
			/>
		);

		fireEvent.keyDown(podcastTab, { key: "ArrowLeft" });
		expect(onTabChange).toHaveBeenLastCalledWith("summary");
		expect(document.activeElement).toBe(summaryTab);

		rerender(
			<SummaryDetailHeader
				selectedSummary={summary}
				summaryName="Operations summary"
				isPdfFile={false}
				activeTab="summary"
				onTabChange={onTabChange}
				onDownloadMd={vi.fn()}
				onDownloadPdf={vi.fn()}
			/>
		);

		fireEvent.keyDown(summaryTab, { key: "End" });
		expect(onTabChange).toHaveBeenLastCalledWith("podcast");
		expect(document.activeElement).toBe(podcastTab);

		rerender(
			<SummaryDetailHeader
				selectedSummary={summary}
				summaryName="Operations summary"
				isPdfFile={false}
				activeTab="podcast"
				onTabChange={onTabChange}
				onDownloadMd={vi.fn()}
				onDownloadPdf={vi.fn()}
			/>
		);

		fireEvent.keyDown(podcastTab, { key: "Home" });
		expect(onTabChange).toHaveBeenLastCalledWith("summary");
		expect(document.activeElement).toBe(summaryTab);
	});
});

describe("M05-focus: SummaryDetailHeader focuses active tab on mount", () => {
	it("focuses the active tab on mount so ArrowRight works without a click", () => {
		const onTabChange = vi.fn();
		render(
			<SummaryDetailHeader
				selectedSummary={summary}
				summaryName="Operations summary"
				isPdfFile={false}
				activeTab="summary"
				onTabChange={onTabChange}
				onDownloadMd={vi.fn()}
				onDownloadPdf={vi.fn()}
			/>
		);

		const summaryTab = screen.getByRole("tab", { name: /summary/i });
		const podcastTab = screen.getByRole("tab", { name: /podcast/i });

		expect(document.activeElement).toBe(summaryTab);

		fireEvent.keyDown(document.activeElement as HTMLElement, {
			key: "ArrowRight",
		});
		expect(onTabChange).toHaveBeenLastCalledWith("podcast");
		expect(document.activeElement).toBe(podcastTab);
	});
});
