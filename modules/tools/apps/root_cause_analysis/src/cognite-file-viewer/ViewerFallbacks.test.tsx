import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { DefaultLoading } from "./ViewerFallbacks";

describe(DefaultLoading.name, () => {
	it("renders the default loading text when no label is provided", () => {
		render(<DefaultLoading />);
		expect(screen.getByText("Loading file...")).toBeTruthy();
	});

	it("renders a custom label when provided", () => {
		render(<DefaultLoading label="Loading email..." />);
		expect(screen.getByText("Loading email...")).toBeTruthy();
	});
});
