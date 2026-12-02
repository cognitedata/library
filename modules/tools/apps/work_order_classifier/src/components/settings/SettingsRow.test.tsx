import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

// Aura UI doubles so tests do not load the design system.
vi.mock("@cognite/aura/components", () => ({
	Label: ({
		children,
		htmlFor,
	}: React.LabelHTMLAttributes<HTMLLabelElement>) => (
		<label htmlFor={htmlFor}>{children}</label>
	),
}));

import { SettingsRow } from "./SettingsRow";

describe("SettingsRow", () => {
	it("renders label and children", () => {
		render(
			<SettingsRow label="My Setting">
				<input type="text" aria-label="setting input" />
			</SettingsRow>
		);
		expect(screen.getByText("My Setting")).toBeInTheDocument();
		expect(
			screen.getByRole("textbox", { name: "setting input" })
		).toBeInTheDocument();
	});

	it("renders description when provided", () => {
		render(
			<SettingsRow label="Label" description="Some helpful description">
				<span>Content</span>
			</SettingsRow>
		);
		expect(screen.getByText("Some helpful description")).toBeInTheDocument();
	});

	it("associates the label with the input via htmlFor", () => {
		render(
			<SettingsRow label="My Setting" htmlFor="my-input">
				<input type="text" id="my-input" />
			</SettingsRow>
		);
		expect(screen.getByLabelText("My Setting")).toHaveAttribute(
			"id",
			"my-input"
		);
	});
});
