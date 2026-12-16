import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { FilesByCategoryList } from "@/components/evidence/FilesByCategoryList";
import type { EvidenceWorkbenchViewModel } from "@/hooks/useEvidenceWorkbenchViewModel";
import {
	createEmptyParsedEvidence,
	type InstanceRef,
} from "@/services/dataRetrievalTypes";

function createMockViewModel(files: InstanceRef[]): EvidenceWorkbenchViewModel {
	return {
		displayEvidence: createEmptyParsedEvidence(),
		activeTabRemovedCount: 0,
		removeItem: vi.fn(),
		restoreItem: vi.fn(),
		visibleOpenFileSections: ["cat-1"],
		setOpenFileSections: vi.fn(),
		fileCategoryRows: [
			{
				key: "cat-1",
				label: "P&IDs",
				files,
			},
		],
		visibleFileKeys: new Set(files.map((f) => `${f.space}:${f.externalId}`)),
		isEvidenceRemoved: vi.fn(() => false),
		isPreviewOpen: vi.fn(() => false),
		togglePreview: vi.fn(),
		toggleItems: vi.fn(),
		selectedPreviewKey: null,
		selectItem: vi.fn(),
		toggleItem: vi.fn(),
	} as EvidenceWorkbenchViewModel;
}

describe(FilesByCategoryList.name, () => {
	it("includes visible label and badge count in the accordion trigger accessible name", () => {
		const files: InstanceRef[] = [
			{ space: "sp", externalId: "f1", name: "Drawing 1" },
			{ space: "sp", externalId: "f2", name: "Drawing 2" },
		];
		const viewModel = createMockViewModel(files);

		render(
			<FilesByCategoryList
				allFiles={files}
				cacheKey="session-1"
				viewModel={viewModel}
			/>
		);

		const trigger = screen.getByRole("button", { name: /P&IDs\s*2/i });
		expect(trigger).toBeInTheDocument();
		expect(trigger).not.toHaveAttribute("aria-label");
	});
});
