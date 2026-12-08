import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { FilesByCategoryList } from "@/components/evidence/FilesByCategoryList";
import type { EvidenceWorkbenchViewModel } from "@/hooks/useEvidenceWorkbenchViewModel";
import type { InstanceRef } from "@/services/dataRetrievalTypes";

const files: InstanceRef[] = [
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
];

describe(FilesByCategoryList.name, () => {
	it("renders empty state when allFiles is empty", () => {
		render(
			<FilesByCategoryList
				allFiles={[]}
				cacheKey="session-1"
				previewLayout="external"
				allowCuration
				viewModel={createMockViewModel()}
			/>
		);

		expect(
			screen.getByText(/no files were returned for this asset/i)
		).toBeInTheDocument();
	});

	it("renders category accordion and delegates category toggle and file removal", async () => {
		const user = userEvent.setup();
		const viewModel = createMockViewModel();

		render(
			<FilesByCategoryList
				allFiles={files}
				cacheKey="session-1"
				previewLayout="external"
				allowCuration
				viewModel={viewModel}
			/>
		);

		expect(screen.getByText("Manuals")).toBeInTheDocument();
		expect(screen.getByText("Manual")).toBeInTheDocument();

		await user.click(
			screen.getByRole("checkbox", { name: "Include Manuals in RCA" })
		);
		expect(viewModel.toggleFileCategory).toHaveBeenCalledWith(files, false);

		await user.click(
			screen.getByRole("button", { name: /Remove .* from investigation/ })
		);
		expect(viewModel.removeFileItem).toHaveBeenCalledWith("models:file-1");
	});
});

function createMockViewModel(): EvidenceWorkbenchViewModel {
	return {
		displayEvidence: {
			files,
			timeSeries: [],
			workOrders: [],
			notifications: [],
			assets: [],
		},
		activeTabRemovedCount: 0,
		fileCategoryRows: [
			{
				key: "manuals",
				label: "Manuals",
				files,
			},
		],
		visibleFileKeys: new Set(["models:file-1"]),
		visibleOpenFileSections: ["manuals"],
		setOpenFileSections: vi.fn(),
		isEvidenceRemoved: vi.fn(() => false),
		isPreviewOpen: vi.fn(() => false),
		togglePreview: vi.fn(),
		toggleAllFlatItems: vi.fn(),
		removeFlatItem: vi.fn(),
		restoreFlatItem: vi.fn(),
		toggleFileCategory: vi.fn(),
		removeFileItem: vi.fn(),
		restoreFileItem: vi.fn(),
	};
}
