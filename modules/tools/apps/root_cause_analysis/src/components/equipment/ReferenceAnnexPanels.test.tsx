import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { DETECTION_METHODS, SEVERITY_CLASSES } from "@/data/iso14224Reference";
import { ReferenceAnnexPanels } from "./ReferenceAnnexPanels";

describe(ReferenceAnnexPanels.name, () => {
	it("renders detection methods and severity classes reference tables", () => {
		render(<ReferenceAnnexPanels />);

		expect(
			screen.getByText("Standard reference tables (all equipment classes)")
		).toBeInTheDocument();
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
});
