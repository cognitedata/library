import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import {
	DETECTION_METHODS,
	getEquipmentProfile,
	type ISOEquipmentProfile,
	SEVERITY_CLASSES,
} from "@/data/iso14224Reference";
import { FailureModeMatrixPanel } from "./FailureModeMatrixPanel";
import { ISO14224Panels } from "./ISO14224Panels";

describe(ISO14224Panels.name, () => {
	it("renders equipment profile, failure modes, matrix with hit counts, and reference annexes for a recognized class", () => {
		const pumpProfile = getEquipmentProfile("Pump");
		expect(pumpProfile).not.toBeNull();
		if (!pumpProfile) return;

		render(<ISO14224Panels isoClassHint="Pump" />);

		expect(screen.getByText(pumpProfile.classLabel)).toBeInTheDocument();
		expect(screen.getByText(pumpProfile.taxonomyLevel)).toBeInTheDocument();
		expect(screen.getByText(pumpProfile.isoTableRef)).toBeInTheDocument();

		const firstMode = pumpProfile.failureModes[0];
		expect(screen.getByText("Common failure modes")).toBeInTheDocument();
		expect(screen.getAllByText(firstMode.abbreviation).length).toBeGreaterThan(
			0
		);
		expect(screen.getByText(firstMode.name)).toBeInTheDocument();
		expect(
			screen.getByText(
				`${firstMode.frequencyRange[0]}–${firstMode.frequencyRange[1]}%`
			)
		).toBeInTheDocument();

		const firstMechanism = pumpProfile.failureMechanisms[0];
		expect(
			screen.getByText("Failure mode–mechanism matrix")
		).toBeInTheDocument();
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

		expect(
			screen.getByText("Detection methods (ISO 14224 Annex A.2)")
		).toBeInTheDocument();
		expect(screen.getByText(DETECTION_METHODS[0].code)).toBeInTheDocument();
		expect(screen.getByText(DETECTION_METHODS[0].method)).toBeInTheDocument();
		expect(
			screen.getByText("Severity classes (ISO 14224 Annex A.1)")
		).toBeInTheDocument();
		for (const severity of SEVERITY_CLASSES) {
			expect(
				screen.getByText(`${severity.code} — ${severity.label}`)
			).toBeInTheDocument();
		}
	});

	it("expands and collapses failure mode descriptions when rows are clicked", () => {
		const pumpProfile = getEquipmentProfile("Pump");
		expect(pumpProfile).not.toBeNull();
		if (!pumpProfile) return;

		const [firstMode, secondMode] = pumpProfile.failureModes;
		render(<ISO14224Panels isoClassHint="Pump" />);

		expect(screen.queryByText(firstMode.description)).not.toBeInTheDocument();

		fireEvent.click(screen.getByText(firstMode.name));
		expect(screen.getByText(firstMode.description)).toBeInTheDocument();

		fireEvent.click(screen.getByText(secondMode.name));
		expect(screen.queryByText(firstMode.description)).not.toBeInTheDocument();
		expect(screen.getByText(secondMode.description)).toBeInTheDocument();

		fireEvent.click(screen.getByText(secondMode.name));
		expect(screen.queryByText(secondMode.description)).not.toBeInTheDocument();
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

	it("renders fallback states when isoClassHint is undefined", () => {
		render(<ISO14224Panels isoClassHint={undefined} />);

		expect(screen.getByText("—")).toBeInTheDocument();
		expect(
			screen.getByText("ISO 14224:2016 — Equipment classification unavailable.")
		).toBeInTheDocument();
		expect(
			screen.getByText(
				"Equipment class not recognised — unable to display failure modes."
			)
		).toBeInTheDocument();
		expect(
			screen.getByText(
				"Equipment class not recognised — unable to display failure mode–mechanism matrix."
			)
		).toBeInTheDocument();
		expect(
			screen.getByText("Standard reference tables (all equipment classes)")
		).toBeInTheDocument();
	});

	it("displays the raw isoClassHint when the equipment class is not recognized", () => {
		render(<ISO14224Panels isoClassHint="Custom Unmapped Asset" />);

		expect(screen.getByText("Custom Unmapped Asset")).toBeInTheDocument();
		expect(
			screen.getByText(
				"No equipment-class-specific failure mode data available."
			)
		).toBeInTheDocument();
		expect(screen.getByText("No matrix data available.")).toBeInTheDocument();
	});
});
