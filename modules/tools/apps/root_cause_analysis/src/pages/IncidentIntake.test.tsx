import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { NavigationProvider } from "@/contexts/NavigationProvider";
import type { IntakeEntrySearchResult } from "@/hooks/useIntakeEntrySearch";
import { IncidentIntake } from "./IncidentIntake";

// Stubs child search component to isolate IncidentIntake page unit test
vi.mock("@/components/incident/UnifiedIntakeSearch", () => ({
	UnifiedIntakeSearch: ({
		onSelectResult,
		assetOnly,
	}: {
		onSelectResult: (result: IntakeEntrySearchResult) => void;
		assetOnly?: boolean;
	}) => (
		<div>
			<button
				type="button"
				onClick={() =>
					onSelectResult({
						kind: "asset",
						asset: {
							space: "cdf_cdm",
							externalId: "pump-a",
							name: "Pump A",
							description: "",
						},
					})
				}
			>
				{assetOnly ? "Pick manual asset" : "Pick asset"}
			</button>
			{!assetOnly ? (
				<button
					type="button"
					onClick={() =>
						onSelectResult({
							kind: "notification",
							notification: {
								space: "cdf_idm",
								externalId: "notif-1",
								title: "Alarm",
								description: "Alarm details",
							},
						})
					}
				>
					Pick notification
				</button>
			) : null}
		</div>
	),
}));

describe(IncidentIntake.name, () => {
	it("requires asset selection and problem description before starting", async () => {
		const user = userEvent.setup();
		render(
			<NavigationProvider>
				<IncidentIntake />
			</NavigationProvider>
		);

		const startButton = screen.getByRole("button", {
			name: "Start investigation",
		});
		expect(startButton).toBeDisabled();

		await user.click(screen.getByRole("button", { name: "Pick asset" }));
		expect(
			screen.getByText("Pump A").closest(".flex.w-full")
		).toBeInTheDocument();
		await user.type(
			screen.getByLabelText("Problem description"),
			"High vibration"
		);

		expect(startButton).toBeEnabled();
	});

	it("moves focus to the problem description after selecting an asset (C55)", async () => {
		const user = userEvent.setup();
		render(
			<NavigationProvider>
				<IncidentIntake />
			</NavigationProvider>
		);

		await user.click(screen.getByRole("button", { name: "Pick asset" }));

		expect(document.activeElement).toBe(
			screen.getByLabelText("Problem description")
		);
	});
});
