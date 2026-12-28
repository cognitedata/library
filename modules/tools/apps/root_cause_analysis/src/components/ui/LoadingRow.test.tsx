import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { LoadingRow } from "./LoadingRow";

describe(LoadingRow.name, () => {
	it("renders role status with the message", () => {
		render(<LoadingRow message="Loading evidence…" />);

		expect(screen.getByRole("status")).toHaveTextContent("Loading evidence…");
	});

	it("applies custom className", () => {
		render(<LoadingRow message="Loading…" className="custom-loading-row" />);

		expect(screen.getByRole("status")).toHaveClass("custom-loading-row");
	});
});
