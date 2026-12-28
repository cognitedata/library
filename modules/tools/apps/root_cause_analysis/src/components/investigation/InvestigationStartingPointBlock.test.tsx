import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { useNavigation } from "@/hooks/useNavigation";
import { createMockNavigation } from "@/test/createMockNavigation";
import { InvestigationStartingPointBlock } from "./InvestigationStartingPointBlock";

// Provides controllable navigation state for starting point block unit test
vi.mock("@/hooks/useNavigation");

const mockUseNavigation = vi.mocked(useNavigation);

describe(InvestigationStartingPointBlock.name, () => {
	it("renders full-width chips, problem panel, and edit control", () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				startingPoint: {
					asset: {
						space: "cdf_cdm",
						externalId: "pump-001",
						name: "Feed Pump",
					},
					problemDescription: "Leak",
				},
				activeSessionKey: "session-1",
				investigationEvidenceCache: {},
				rcaCache: {},
			})
		);

		render(
			<InvestigationStartingPointBlock
				asset={{ space: "cdf_cdm", externalId: "pump-001", name: "Feed Pump" }}
				problemDescription="Leak"
			/>
		);

		expect(
			screen.getByRole("button", { name: "Edit starting point" })
		).toBeInTheDocument();
		const grid = screen.getByTestId("starting-point-selection-grid");
		expect(grid).toHaveClass("grid-cols-1");
		expect(grid).not.toHaveClass("sm:grid-cols-2");
		expect(grid.children).toHaveLength(1);
		expect(
			screen.getByText("Feed Pump").closest(".flex.w-full")
		).toBeInTheDocument();
		expect(screen.getByText("Problem description")).toBeInTheDocument();
		expect(screen.getByText("Leak")).toBeInTheDocument();
	});

	it("lays out notification and asset side by side when notification is provided", () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				startingPoint: {
					asset: {
						space: "cdf_cdm",
						externalId: "pump-001",
						name: "Feed Pump",
					},
					problemDescription: "High vibration",
				},
				activeSessionKey: "session-1",
				investigationEvidenceCache: {},
				rcaCache: {},
			})
		);

		render(
			<InvestigationStartingPointBlock
				asset={{ space: "cdf_cdm", externalId: "pump-001", name: "Feed Pump" }}
				problemDescription="High vibration"
				notification={{
					space: "ops",
					externalId: "notif-001",
					title: "Vibration alarm",
					description: "Exceeded threshold",
				}}
			/>
		);

		const grid = screen.getByTestId("starting-point-selection-grid");
		expect(grid).toHaveClass("sm:grid-cols-2");
		expect(grid.children).toHaveLength(2);
		expect(screen.getByText("Vibration alarm")).toBeInTheDocument();
		expect(screen.getByText("notif-001")).toBeInTheDocument();
	});

	it("opens the edit dialog when edit is clicked without saved progress", async () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				startingPoint: {
					asset: {
						space: "cdf_cdm",
						externalId: "pump-001",
						name: "Feed Pump",
					},
					problemDescription: "Leak",
				},
				activeSessionKey: "session-1",
				investigationEvidenceCache: {},
				rcaCache: {},
			})
		);

		render(
			<InvestigationStartingPointBlock
				asset={{ space: "cdf_cdm", externalId: "pump-001", name: "Feed Pump" }}
				problemDescription="Leak"
			/>
		);

		await userEvent.click(
			screen.getByRole("button", { name: "Edit starting point" })
		);
		expect(screen.getByRole("dialog")).toBeInTheDocument();
		expect(screen.getByLabelText("Problem description")).toHaveValue("Leak");
	});
});
