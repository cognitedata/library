import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import {
	DETECTION_METHODS,
	getEquipmentProfile,
	SEVERITY_CLASSES,
} from "@/data/iso14224Reference";
import { ISO14224Panels } from "./ISO14224Panels";

describe(ISO14224Panels.name, () => {
	it("renders equipment profile, failure modes, matrix, and reference annexes for a recognized class", () => {
		const pumpProfile = getEquipmentProfile("Pump");
		expect(pumpProfile).not.toBeNull();
		if (!pumpProfile) return;

		render(<ISO14224Panels isoClassHint="Pump" />);

		expect(screen.getByText(pumpProfile.classLabel)).toBeInTheDocument();
		expect(screen.getByText(pumpProfile.taxonomyLevel)).toBeInTheDocument();
		expect(screen.getByText(pumpProfile.isoTableRef)).toBeInTheDocument();

		const firstMode = pumpProfile.failureModes[0];
		expect(screen.getByText(firstMode.name)).toBeInTheDocument();
		expect(
			screen.getByText(
				`${firstMode.frequencyRange[0]}–${firstMode.frequencyRange[1]}%`
			)
		).toBeInTheDocument();

		const firstMechanism = pumpProfile.failureMechanisms[0];
		expect(screen.getByText(firstMechanism.name)).toBeInTheDocument();

		expect(
			screen.getByText("Detection methods (ISO 14224 Annex A.2)")
		).toBeInTheDocument();
		expect(screen.getByText(DETECTION_METHODS[0].method)).toBeInTheDocument();
		expect(
			screen.getByText("Severity classes (ISO 14224 Annex A.1)")
		).toBeInTheDocument();
		expect(
			screen.getByText(
				`${SEVERITY_CLASSES[0].code} — ${SEVERITY_CLASSES[0].label}`
			)
		).toBeInTheDocument();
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
