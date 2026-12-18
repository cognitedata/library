import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { DocumentAnnotationOverlay } from "./DocumentAnnotationOverlay";
import type { DocumentAnnotation } from "./types";

const pump: DocumentAnnotation = {
	id: "a1",
	x: 0.1,
	y: 0.2,
	width: 0.3,
	height: 0.1,
	page: 1,
	resourceType: "asset",
	text: "P-101",
	annotationType: "diagrams.AssetLink",
};
const valve: DocumentAnnotation = {
	...pump,
	id: "a2",
	x: 0.5,
	text: undefined,
	resourceType: "file",
};

function renderOverlay(
	props: Partial<React.ComponentProps<typeof DocumentAnnotationOverlay>> = {}
) {
	return render(
		<DocumentAnnotationOverlay
			annotations={[pump, valve]}
			containerWidth={1000}
			containerHeight={500}
			{...props}
		/>
	);
}

describe(DocumentAnnotationOverlay.name, () => {
	it("renders nothing without annotations or a measured page", () => {
		const { container } = renderOverlay({ annotations: [] });
		expect(container).toBeEmptyDOMElement();

		const unmeasured = renderOverlay({ containerWidth: 0 });
		expect(unmeasured.container).toBeEmptyDOMElement();
	});

	it("renders each annotation as a labelled button at its pixel position", () => {
		renderOverlay();

		const named = screen.getByRole("button", { name: "P-101" });
		expect(named).toHaveStyle({
			left: "100px",
			top: "100px",
			width: "300px",
			height: "50px",
		});
		expect(
			screen.getByRole("button", { name: "file annotation" })
		).toBeInTheDocument();
	});
});
