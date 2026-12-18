import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import {
	IntakeSelectionForm,
	type IntakeSelectionFormViewModel,
} from "@/components/incident/IntakeSelectionForm";

// Avoids CDF SDK search setup when testing IntakeSelectionForm layout and bindings
vi.mock("@/components/incident/UnifiedIntakeSearch", () => ({
	UnifiedIntakeSearch: ({
		inputId,
		label,
	}: {
		inputId?: string;
		label?: string;
	}) => <input id={inputId} aria-label={label ?? "Unified search"} />,
}));

function createVm(
	overrides: Partial<IntakeSelectionFormViewModel> = {}
): IntakeSelectionFormViewModel {
	return {
		selectedNotification: null,
		resolvedAsset: null,
		problemDescription: "",
		isResolvingAsset: false,
		resolveError: null,
		showUnifiedSearch: false,
		needsManualAsset: false,
		setProblemDescription: vi.fn(),
		handleSelectResult: vi.fn(),
		handleManualAssetSelect: vi.fn(),
		clearSelection: vi.fn(),
		clearAssetOnly: vi.fn(),
		...overrides,
	};
}

describe(IntakeSelectionForm.name, () => {
	it("renders selected notification and asset badges", () => {
		render(
			<IntakeSelectionForm
				vm={createVm({
					selectedNotification: {
						space: "cdf_idm",
						externalId: "notif-1",
						title: "High Temp Alarm",
						description: "Overheating",
					},
					resolvedAsset: {
						space: "cdf_cdm",
						externalId: "pump-1",
						name: "Feed Pump",
						description: "Main pump",
					},
					problemDescription: "Bearing noise",
				})}
				enabled
				idPrefix="intake"
			/>
		);

		expect(screen.getByText("High Temp Alarm")).toBeInTheDocument();
		expect(screen.getByText("Feed Pump")).toBeInTheDocument();
	});

	it("renders manual asset search block and problem textarea with the given id prefix", () => {
		render(
			<IntakeSelectionForm
				vm={createVm({
					selectedNotification: {
						space: "cdf_idm",
						externalId: "notif-1",
						title: "Alarm",
						description: "Details",
					},
					needsManualAsset: true,
					problemDescription: "Observed leak",
				})}
				enabled
				idPrefix="change"
			/>
		);

		expect(
			screen.getByText(/no asset linked to this notification/i)
		).toBeInTheDocument();
		expect(
			document.getElementById("change-manual-asset-search")
		).toBeInTheDocument();
		expect(
			document.getElementById("change-problem-description")
		).toBeInTheDocument();
		expect(screen.getByLabelText("Problem description")).toHaveAttribute(
			"id",
			"change-problem-description"
		);
	});
});
