import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { getEquipmentProfile } from "@/data/iso14224Reference";
import { FailureModesPanel } from "./FailureModesPanel";

describe(FailureModesPanel.name, () => {
	it("renders failure modes table and toggles row description on click", () => {
		const pumpProfile = getEquipmentProfile("Pump");
		expect(pumpProfile).not.toBeNull();
		if (!pumpProfile) return;

		const [firstMode, secondMode] = pumpProfile.failureModes;
		render(<FailureModesPanel profile={pumpProfile} />);

		expect(screen.getByText("Common failure modes")).toBeInTheDocument();
		expect(screen.getByText(firstMode.abbreviation)).toBeInTheDocument();
		expect(screen.getByText(firstMode.name)).toBeInTheDocument();
		expect(
			screen.getByText(
				`${firstMode.frequencyRange[0]}–${firstMode.frequencyRange[1]}%`
			)
		).toBeInTheDocument();
		expect(screen.queryByText(firstMode.description)).not.toBeInTheDocument();

		fireEvent.click(screen.getByText(firstMode.name));
		expect(screen.getByText(firstMode.description)).toBeInTheDocument();

		fireEvent.click(screen.getByText(secondMode.name));
		expect(screen.queryByText(firstMode.description)).not.toBeInTheDocument();
		expect(screen.getByText(secondMode.description)).toBeInTheDocument();

		fireEvent.click(screen.getByText(secondMode.name));
		expect(screen.queryByText(secondMode.description)).not.toBeInTheDocument();
	});

	it("renders fallback message when profile is null", () => {
		render(<FailureModesPanel profile={null} />);

		expect(
			screen.getByText(
				"No equipment-class-specific failure mode data available."
			)
		).toBeInTheDocument();
		expect(
			screen.getByText(
				"Equipment class not recognised — unable to display failure modes."
			)
		).toBeInTheDocument();
	});
});
