import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import type React from "react";
import { describe, expect, it, vi } from "vitest";

// Aura UI doubles so tests do not load the design system.
vi.mock("@cognite/aura/components", () => ({
	Badge: ({
		children,
		...props
	}: {
		children: React.ReactNode;
		[key: string]: unknown;
	}) => (
		<span data-testid="badge" {...props}>
			{children}
		</span>
	),
}));

// UI barrel doubles so tests do not load Radix.
vi.mock("@/components/ui", () => ({
	Button: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
}));

import { WorkOrderRow } from "./WorkOrderRow";

describe("WorkOrderRow", () => {
	const baseWorkOrder = {
		externalId: "wo-1",
		name: "Test WO",
		text: "Short work order text",
		asset_class: "Pump",
	};

	it("renders work order text", () => {
		render(
			<table>
				<tbody>
					<WorkOrderRow
						workOrder={baseWorkOrder}
						onClassify={vi.fn()}
						canClassify
						isClassifying={false}
					/>
				</tbody>
			</table>
		);
		expect(screen.getByText("Short work order text")).toBeInTheDocument();
	});

	it("truncates text longer than 150 characters", () => {
		const longText = "A".repeat(200);
		render(
			<table>
				<tbody>
					<WorkOrderRow
						workOrder={{ ...baseWorkOrder, text: longText }}
						onClassify={vi.fn()}
						canClassify
						isClassifying={false}
					/>
				</tbody>
			</table>
		);
		expect(screen.getByText(`${"A".repeat(150)}...`)).toBeInTheDocument();
	});

	it("shows asset class badge", () => {
		render(
			<table>
				<tbody>
					<WorkOrderRow
						workOrder={baseWorkOrder}
						onClassify={vi.fn()}
						canClassify
						isClassifying={false}
					/>
				</tbody>
			</table>
		);
		expect(screen.getByTestId("badge")).toHaveTextContent("Pump");
	});

	it("fires onClassify when Classify button clicked", () => {
		const onClassify = vi.fn();
		render(
			<table>
				<tbody>
					<WorkOrderRow
						workOrder={baseWorkOrder}
						onClassify={onClassify}
						canClassify
						isClassifying={false}
					/>
				</tbody>
			</table>
		);
		fireEvent.click(screen.getByRole("button", { name: /classify/i }));
		expect(onClassify).toHaveBeenCalledOnce();
	});

	it("shows disabled state when isClassifying", () => {
		render(
			<table>
				<tbody>
					<WorkOrderRow
						workOrder={baseWorkOrder}
						onClassify={vi.fn()}
						canClassify
						isClassifying
					/>
				</tbody>
			</table>
		);
		expect(screen.getByRole("button", { name: /classify/i })).toBeDisabled();
	});

	it("shows 'unspecified' badge when asset_class is Unknown", () => {
		render(
			<table>
				<tbody>
					<WorkOrderRow
						workOrder={{ ...baseWorkOrder, asset_class: "Unknown" }}
						onClassify={vi.fn()}
						canClassify
						isClassifying={false}
					/>
				</tbody>
			</table>
		);
		expect(screen.getByTestId("badge")).toHaveTextContent("unspecified");
	});

	it("shows fallback text when canClassify is false", () => {
		render(
			<table>
				<tbody>
					<WorkOrderRow
						workOrder={baseWorkOrder}
						onClassify={vi.fn()}
						canClassify={false}
						isClassifying={false}
					/>
				</tbody>
			</table>
		);
		expect(screen.getByText("Classify (disabled)")).toBeInTheDocument();
	});
});
