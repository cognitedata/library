import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import {
	getEquipmentProfile,
	type ISOEquipmentProfile,
} from "@/data/iso14224Reference";
import { FailureModeMatrixPanel } from "./FailureModeMatrixPanel";

describe(FailureModeMatrixPanel.name, () => {
	it("renders mechanism-to-mode matrix with hit counts", () => {
		const pumpProfile = getEquipmentProfile("Pump");
		expect(pumpProfile).not.toBeNull();
		if (!pumpProfile) return;

		render(<FailureModeMatrixPanel profile={pumpProfile} />);

		expect(
			screen.getByText("Failure mode–mechanism matrix")
		).toBeInTheDocument();
		const firstMechanism = pumpProfile.failureMechanisms[0];
		expect(screen.getByText(firstMechanism.name)).toBeInTheDocument();
		expect(screen.getByText("Hits")).toBeInTheDocument();

		const modeSet = new Set(firstMechanism.applicableModes);
		const expectedHits = pumpProfile.failureModes.filter((fm) =>
			modeSet.has(fm.code)
		).length;
		expect(
			screen.getAllByText(`${expectedHits}/${pumpProfile.failureModes.length}`)
				.length
		).toBeGreaterThan(0);
	});

	it("renders empty mapping message when profile has no mechanisms", () => {
		const pumpProfile = getEquipmentProfile("Pump");
		expect(pumpProfile).not.toBeNull();
		if (!pumpProfile) return;

		const emptyProfile: ISOEquipmentProfile = {
			...pumpProfile,
			failureModes: [],
			failureMechanisms: [],
		};

		render(<FailureModeMatrixPanel profile={emptyProfile} />);

		expect(
			screen.getByText("No mechanism mapping available.")
		).toBeInTheDocument();
	});

	it("renders fallback message when profile is null", () => {
		render(<FailureModeMatrixPanel profile={null} />);

		expect(screen.getByText("No matrix data available.")).toBeInTheDocument();
		expect(
			screen.getByText(
				"Equipment class not recognised — unable to display failure mode–mechanism matrix."
			)
		).toBeInTheDocument();
	});
});
