import { fireEvent, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { removedEvidence, sampleEvidence } from "@/__mocks__/investigation";
import { EvidenceWorkbench } from "@/components/evidence/EvidenceWorkbench";
import { useEvidencePreview } from "@/hooks/useEvidencePreview";
import { useNavigation } from "@/hooks/useNavigation";
import type { ParsedEvidence } from "@/services/dataRetrievalTypes";
import { createMockNavigation } from "@/test/createMockNavigation";

// Provides controllable navigation state for workbench unit test
vi.mock("@/hooks/useNavigation");
// Isolates workbench unit test from evidence preview fetching hook
vi.mock("@/hooks/useEvidencePreview");

const mockUseNavigation = vi.mocked(useNavigation);
const mockUseEvidencePreview = vi.mocked(useEvidencePreview);

const cacheKey = "session-1";

describe(EvidenceWorkbench.name, () => {
	const togglePreview = vi.fn();
	const closePreview = vi.fn();
	const removeEvidenceItems = vi.fn();
	const restoreEvidenceItems = vi.fn();

	beforeEach(() => {
		togglePreview.mockReset();
		closePreview.mockReset();
		removeEvidenceItems.mockReset();
		restoreEvidenceItems.mockReset();

		mockUseEvidencePreview.mockReturnValue({
			preview: null,
			openPreview: vi.fn(),
			closePreview,
			togglePreview,
			isPreviewOpen: vi.fn(() => false),
		});

		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				removedFromEvidence: {},
				removeEvidenceItems,
				restoreEvidenceItems,
				isEvidenceRemoved: vi.fn(() => false),
			})
		);
	});

	it("renders empty state for a tab with no items", () => {
		render(
			<EvidenceWorkbench
				cacheKey={cacheKey}
				evidence={{ ...sampleEvidence, workOrders: [] }}
				activeTab="workOrders"
			/>
		);

		expect(
			screen.getByText(/no work orders were returned/i)
		).toBeInTheDocument();
	});

	it("renders related assets and toggles preview on row click", async () => {
		const user = userEvent.setup();

		render(
			<EvidenceWorkbench
				cacheKey={cacheKey}
				evidence={sampleEvidence}
				activeTab="assets"
			/>
		);

		expect(screen.getByText("Motor")).toBeInTheDocument();
		await user.click(screen.getByRole("button", { name: /^motor/i }));

		expect(togglePreview).toHaveBeenCalledOnce();
	});

	it("wires the select-all checkbox and shows partial curation counts on flat tabs", async () => {
		const user = userEvent.setup();
		const flatEvidence: ParsedEvidence = {
			...sampleEvidence,
			timeSeries: [
				{ space: "cdf_cdm", externalId: "ts-1", name: "Pressure" },
				{ space: "cdf_cdm", externalId: "ts-2", name: "Temperature" },
			],
		};

		const { rerender } = render(
			<EvidenceWorkbench
				cacheKey={cacheKey}
				evidence={flatEvidence}
				activeTab="timeSeries"
				onShowRemovedChange={vi.fn()}
			/>
		);

		const checkbox = screen.getByRole("checkbox", {
			name: "Include all Time series in RCA",
		});
		expect(checkbox).toBeChecked();
		await user.click(checkbox);
		expect(removeEvidenceItems).toHaveBeenCalledOnce();

		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				removedFromEvidence: {
					[cacheKey]: removedEvidence("timeSeries", "cdf_cdm:ts-1"),
				},
				removeEvidenceItems,
				restoreEvidenceItems,
				isEvidenceRemoved: vi.fn(
					(_key, kind, itemKey) =>
						kind === "timeSeries" && itemKey === "cdf_cdm:ts-1"
				),
			})
		);

		rerender(
			<EvidenceWorkbench
				cacheKey={cacheKey}
				evidence={flatEvidence}
				activeTab="timeSeries"
				onShowRemovedChange={vi.fn()}
			/>
		);

		expect(
			screen.getByRole("checkbox", { name: "Include all Time series in RCA" })
		).toHaveProperty("indeterminate", true);
		expect(screen.getByText("1/2")).toBeInTheDocument();
		expect(
			screen.getByRole("button", { name: "Show all evidence" })
		).toBeInTheDocument();
	});

	it("renders categorized files, keeps category open on removal, and wires category toggle", async () => {
		const user = userEvent.setup();
		const categorizedEvidence = createCategorizedEvidence();

		render(
			<EvidenceWorkbench
				cacheKey={cacheKey}
				evidence={categorizedEvidence}
				activeTab="files"
			/>
		);

		expect(screen.getByText("Manuals")).toHaveClass(
			"text-(--app-header-background)"
		);

		await user.click(
			screen.getAllByRole("button", { name: /Remove .* from investigation/ })[0]
		);
		expect(removeEvidenceItems).toHaveBeenCalledTimes(1);
		expect(screen.getByRole("button", { name: "Manuals" })).toHaveAttribute(
			"aria-expanded",
			"true"
		);

		await user.click(
			screen.getByRole("checkbox", { name: "Include Manuals in RCA" })
		);
		expect(removeEvidenceItems).toHaveBeenCalledTimes(2);
	});

	it("shows zero selected files instead of an empty retrieval state", () => {
		const categorizedEvidence = createCategorizedEvidence();
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				removedFromEvidence: {
					[cacheKey]: removedEvidence(
						"files",
						"models:file-1",
						"models:file-2"
					),
				},
				removeEvidenceItems,
				restoreEvidenceItems,
				isEvidenceRemoved: vi.fn((_key, kind) => kind === "files"),
			})
		);

		render(
			<EvidenceWorkbench
				cacheKey={cacheKey}
				evidence={categorizedEvidence}
				activeTab="files"
			/>
		);

		expect(screen.getByText("0/2")).toBeInTheDocument();
		expect(
			screen.queryByText(/no files were returned for this asset/i)
		).not.toBeInTheDocument();
	});

	it("shows restore control for removed items", async () => {
		const user = userEvent.setup();
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				removedFromEvidence: {
					[cacheKey]: removedEvidence("timeSeries", "cdf_cdm:ts-1"),
				},
				restoreEvidenceItems,
				isEvidenceRemoved: vi.fn(
					(_key, kind, itemKey) =>
						kind === "timeSeries" && itemKey === "cdf_cdm:ts-1"
				),
			})
		);

		render(
			<EvidenceWorkbench
				cacheKey={cacheKey}
				evidence={sampleEvidence}
				activeTab="timeSeries"
				showRemoved
			/>
		);

		const restoreButton = screen.getByRole("button", { name: /Use in RCA:/ });
		await user.hover(restoreButton);
		expect(await screen.findByText("Use in RCA")).toBeInTheDocument();

		fireEvent.click(restoreButton);
		expect(restoreEvidenceItems).toHaveBeenCalledOnce();
	});
});

function createCategorizedEvidence(): ParsedEvidence {
	return {
		...sampleEvidence,
		files: [
			{
				space: "models",
				externalId: "file-1",
				name: "Manual",
				fileCategory: {
					space: "models",
					externalId: "manuals",
					name: "Manuals",
				},
			},
			{
				space: "models",
				externalId: "file-2",
				name: "Checklist",
				fileCategory: {
					space: "models",
					externalId: "manuals",
					name: "Manuals",
				},
			},
		],
	};
}
