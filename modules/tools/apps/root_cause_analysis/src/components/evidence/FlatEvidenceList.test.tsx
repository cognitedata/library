import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { FlatEvidenceList } from "@/components/evidence/FlatEvidenceList";
import type { EvidenceWorkbenchViewModel } from "@/hooks/useEvidenceWorkbenchViewModel";
import type { InstanceRef } from "@/services/dataRetrievalTypes";

const items: InstanceRef[] = [
	{ space: "cdf_cdm", externalId: "ts-1", name: "Pressure" },
];

describe(FlatEvidenceList.name, () => {
	it("renders the empty label when allItems is empty", () => {
		render(
			<FlatEvidenceList
				items={[]}
				allItems={[]}
				kind="timeSeries"
				emptyLabel="No time series returned."
				cacheKey="session-1"
				renderIcon={() => <span />}
				previewLayout="external"
				allowCuration
				viewModel={createMockViewModel()}
			/>
		);

		expect(screen.getByText("No time series returned.")).toBeInTheDocument();
	});

	it("renders items, curation controls, and forwards toggle/remove callbacks", async () => {
		const user = userEvent.setup();
		const viewModel = createMockViewModel();

		render(
			<FlatEvidenceList
				items={items}
				allItems={items}
				kind="timeSeries"
				emptyLabel="No time series returned."
				cacheKey="session-1"
				renderIcon={() => <span />}
				previewLayout="external"
				allowCuration
				curationAction={<button type="button">Custom action</button>}
				viewModel={viewModel}
			/>
		);

		expect(screen.getByText("Pressure")).toBeInTheDocument();
		expect(
			screen.getByRole("button", { name: "Custom action" })
		).toBeInTheDocument();

		await user.click(
			screen.getByRole("checkbox", { name: "Include all Time series in RCA" })
		);
		expect(viewModel.toggleAllFlatItems).toHaveBeenCalledWith(
			"timeSeries",
			items,
			false
		);

		await user.click(
			screen.getByRole("button", { name: /Remove .* from investigation/ })
		);
		expect(viewModel.removeFlatItem).toHaveBeenCalledWith(
			"timeSeries",
			"cdf_cdm:ts-1"
		);
	});
});

function createMockViewModel(): EvidenceWorkbenchViewModel {
	return {
		displayEvidence: {
			files: [],
			timeSeries: items,
			workOrders: [],
			notifications: [],
			assets: [],
		},
		activeTabRemovedCount: 0,
		fileCategoryRows: [],
		visibleFileKeys: new Set(),
		visibleOpenFileSections: [],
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
