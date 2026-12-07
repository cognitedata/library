import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import {
	DefaultError,
	DefaultLoading,
	DefaultUnsupported,
} from "./ViewerFallbacks";

describe("ViewerFallbacks", () => {
	it("renders DefaultLoading message", () => {
		render(<DefaultLoading />);
		expect(screen.getByText("Loading file...")).toBeInTheDocument();
	});

	it("renders DefaultError with the error message", () => {
		render(<DefaultError error={new Error("Boom")} />);
		expect(screen.getByText("Failed to load file: Boom")).toBeInTheDocument();
	});

	it("renders DefaultUnsupported with and without mimeType", () => {
		const { rerender } = render(
			<DefaultUnsupported mimeType="application/zip" />
		);
		expect(
			screen.getByText("Unsupported file type: application/zip")
		).toBeInTheDocument();

		rerender(<DefaultUnsupported mimeType={undefined} />);
		expect(screen.getByText("Unsupported file type")).toBeInTheDocument();
	});
});
