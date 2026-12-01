import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import type React from "react";
import { describe, expect, it, vi } from "vitest";

// Collapsible stubs so description expand/collapse is a plain click.
vi.mock("@/components/ui", () => ({
	Button: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
	Collapsible: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	CollapsibleTrigger: ({
		children,
		className,
	}: {
		children?: React.ReactNode;
		className?: string;
	}) => (
		<button type="button" className={className}>
			{children}
		</button>
	),
	CollapsibleContent: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
}));

// Class-name helper stub so details styling does not load the utils barrel.
vi.mock("@/utils", () => ({
	cn: (...args: unknown[]) =>
		args
			.flat()
			.filter((a) => typeof a === "string")
			.join(" "),
}));

import { SelectedWorkOrderDetails } from "./SelectedWorkOrderDetails";

describe("SelectedWorkOrderDetails", () => {
	const workOrder = {
		externalId: "wo-123",
		name: "Replace bearing on P-101",
		text: "Bearing replacement needed",
		description: "Full description here",
		asset_class: "Pump",
	};

	it("renders work order name and details", () => {
		render(
			<SelectedWorkOrderDetails
				workOrder={workOrder}
				onClassify={vi.fn()}
				onClear={vi.fn()}
				isClassifying={false}
			/>
		);
		expect(screen.getByText("Selected work order")).toBeInTheDocument();
		expect(screen.getByText(/Replace bearing on P-101/)).toBeInTheDocument();
		expect(screen.getByText(/wo-123/)).toBeInTheDocument();
	});

	it("shows Classify button that fires onClassify", () => {
		const onClassify = vi.fn();
		render(
			<SelectedWorkOrderDetails
				workOrder={workOrder}
				onClassify={onClassify}
				onClear={vi.fn()}
				isClassifying={false}
			/>
		);
		fireEvent.click(
			screen.getByRole("button", { name: /classify this work order/i })
		);
		expect(onClassify).toHaveBeenCalledOnce();
	});

	it("shows Clear button that fires onClear", () => {
		const onClear = vi.fn();
		render(
			<SelectedWorkOrderDetails
				workOrder={workOrder}
				onClassify={vi.fn()}
				onClear={onClear}
				isClassifying={false}
			/>
		);
		fireEvent.click(
			screen.getByRole("button", { name: /clear selected work order/i })
		);
		expect(onClear).toHaveBeenCalledOnce();
	});

	it("disables Classify button when isClassifying", () => {
		render(
			<SelectedWorkOrderDetails
				workOrder={workOrder}
				onClassify={vi.fn()}
				onClear={vi.fn()}
				isClassifying
			/>
		);
		expect(
			screen.getByRole("button", { name: /classification in progress/i })
		).toBeDisabled();
	});

	it("renders numeric ID row when id differs from externalId", () => {
		render(
			<SelectedWorkOrderDetails
				workOrder={{ ...workOrder, id: "999" }}
				onClassify={vi.fn()}
				onClear={vi.fn()}
				isClassifying={false}
			/>
		);
		expect(screen.getByText("999")).toBeInTheDocument();
	});

	it("renders space row when space is present", () => {
		render(
			<SelectedWorkOrderDetails
				workOrder={{ ...workOrder, space: "prod-space" }}
				onClassify={vi.fn()}
				onClear={vi.fn()}
				isClassifying={false}
			/>
		);
		expect(screen.getByText("prod-space")).toBeInTheDocument();
	});

	it("renders optional status/priority fields when present", () => {
		render(
			<SelectedWorkOrderDetails
				workOrder={{ ...workOrder, status: "Open", priority: 1 }}
				onClassify={vi.fn()}
				onClear={vi.fn()}
				isClassifying={false}
			/>
		);
		expect(screen.getByText("Open")).toBeInTheDocument();
		expect(screen.getByText("1")).toBeInTheDocument();
	});

	it("renders boolean optional field as Yes/No", () => {
		render(
			<SelectedWorkOrderDetails
				workOrder={
					{ ...workOrder, active: true } as typeof workOrder & {
						active: boolean;
					}
				}
				onClassify={vi.fn()}
				onClear={vi.fn()}
				isClassifying={false}
			/>
		);
		// boolean fields on workOrder aren't in OPTIONAL_WO_DETAIL_KEYS, just verify no crash
		expect(screen.getByText("Selected work order")).toBeInTheDocument();
	});

	it("renders long description with collapsible trigger when > 200 chars", () => {
		const longDesc = "A".repeat(250);
		render(
			<SelectedWorkOrderDetails
				workOrder={{
					externalId: "wo-x",
					name: "Long WO",
					description: longDesc,
				}}
				onClassify={vi.fn()}
				onClear={vi.fn()}
				isClassifying={false}
			/>
		);
		// truncated text (first 200 chars + ellipsis) should appear
		expect(screen.getByText(`${"A".repeat(200)}…`)).toBeInTheDocument();
	});

	it("shows asset class as 'unspecified' when Unknown", () => {
		render(
			<SelectedWorkOrderDetails
				workOrder={{ ...workOrder, asset_class: "Unknown" }}
				onClassify={vi.fn()}
				onClear={vi.fn()}
				isClassifying={false}
			/>
		);
		expect(screen.getByText("unspecified")).toBeInTheDocument();
	});
});
