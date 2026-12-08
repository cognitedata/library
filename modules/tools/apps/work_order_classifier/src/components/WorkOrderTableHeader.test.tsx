import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { WorkOrderTableHeader } from "./WorkOrderTableHeader";

describe("WorkOrderTableHeader", () => {
	it("renders header row with column headings", () => {
		render(
			<table>
				<thead>
					<WorkOrderTableHeader />
				</thead>
			</table>
		);
		expect(screen.getByText("Work order text")).toBeInTheDocument();
		expect(screen.getByText("Asset class")).toBeInTheDocument();
		expect(screen.getByText("Action")).toBeInTheDocument();
	});
});
