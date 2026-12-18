import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { OpenInFusionLink } from "@/components/evidence/OpenInFusionLink";

describe(OpenInFusionLink.name, () => {
	it("renders an external link with the default accessible label", () => {
		render(<OpenInFusionLink href="https://fusion.example.test/item/1" />);

		const link = screen.getByRole("link", {
			name: "Open in Cognite Fusion",
		});
		expect(link).toHaveAttribute("href", "https://fusion.example.test/item/1");
		expect(link).toHaveAttribute("target", "_blank");
		expect(link).toHaveAttribute("rel", "noopener noreferrer");
		expect(link).toHaveAttribute("title", "Open in Cognite Fusion");
	});

	it("supports a custom label and className", () => {
		render(
			<OpenInFusionLink
				href="https://fusion.example.test/item/2"
				label="Open asset"
				className="custom-class"
			/>
		);

		const link = screen.getByRole("link", { name: "Open asset" });
		expect(link).toHaveAttribute("title", "Open asset");
		expect(link.className).toContain("custom-class");
	});
});
