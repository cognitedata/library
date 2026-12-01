import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

// Aura UI doubles so tests do not load the design system.
vi.mock("@cognite/aura/components", () => ({
	Label: ({
		children,
		...props
	}: {
		children: React.ReactNode;
		[key: string]: unknown;
	}) => (
		<span data-testid="label" {...props}>
			{children}
		</span>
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
});
