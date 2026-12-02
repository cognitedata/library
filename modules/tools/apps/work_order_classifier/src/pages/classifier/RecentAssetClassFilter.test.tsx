import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import type React from "react";
import { describe, expect, it, vi } from "vitest";

// UI barrel doubles so tests do not load Radix.
vi.mock("@/components/ui", () => ({
	buttonVariants: () => "btn",
	DropdownMenu: ({ children }: { children: React.ReactNode }) => (
		<div>{children}</div>
	),
	DropdownMenuTrigger: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
	DropdownMenuContent: ({ children }: { children: React.ReactNode }) => (
		<div>{children}</div>
	),
	DropdownMenuCheckboxItem: ({
		children,
		checked,
		onCheckedChange,
	}: {
		children: React.ReactNode;
		checked?: boolean;
		onCheckedChange?: (checked: boolean) => void;
	}) => (
		<button
			type="button"
			role="menuitemcheckbox"
			aria-checked={checked}
			onClick={() => onCheckedChange?.(!checked)}
		>
			{children}
		</button>
	),
}));

// Aura UI doubles so tests do not load the design system.
vi.mock("@cognite/aura/components", () => ({
	Label: ({
		children,
		...props
	}: React.LabelHTMLAttributes<HTMLLabelElement>) => (
		<label htmlFor="asset-class" {...props}>
			{children}
		</label>
	),
}));

import { RecentAssetClassFilter } from "./RecentAssetClassFilter";

describe("RecentAssetClassFilter", () => {
	it("shows all asset classes when nothing is selected and hides Unknown", () => {
		render(
			<RecentAssetClassFilter
				assetClassNames={["Pump", "Unknown", "Valve"]}
				recentAssetClasses={[]}
				onRecentAssetClassesChange={vi.fn()}
			/>
		);

		expect(
			screen.getByRole("button", { name: "Asset filter: All asset classes" })
		).toHaveTextContent("All asset classes");
		expect(
			screen.getByRole("menuitemcheckbox", { name: "Pump" })
		).toBeInTheDocument();
		expect(
			screen.queryByRole("menuitemcheckbox", { name: "Unknown" })
		).not.toBeInTheDocument();
	});

	it("shows the single selected class name", () => {
		render(
			<RecentAssetClassFilter
				assetClassNames={["Pump", "Valve"]}
				recentAssetClasses={["Pump"]}
				onRecentAssetClassesChange={vi.fn()}
			/>
		);

		const trigger = screen.getByRole("button", { name: "Asset filter: Pump" });
		expect(trigger).toHaveTextContent("Pump");
		expect(trigger).toHaveAccessibleName(/Pump/);
	});

	it("shows a count when several classes are selected", () => {
		render(
			<RecentAssetClassFilter
				assetClassNames={["Pump", "Valve"]}
				recentAssetClasses={["Pump", "Valve"]}
				onRecentAssetClassesChange={vi.fn()}
			/>
		);

		expect(
			screen.getByRole("button", { name: "Asset filter: 2 selected" })
		).toHaveTextContent("2 selected");
	});

	it("adds and removes a class through the updater", () => {
		const onRecentAssetClassesChange = vi.fn();
		const { rerender } = render(
			<RecentAssetClassFilter
				assetClassNames={["Pump", "Valve"]}
				recentAssetClasses={[]}
				onRecentAssetClassesChange={onRecentAssetClassesChange}
			/>
		);

		fireEvent.click(screen.getByRole("menuitemcheckbox", { name: "Pump" }));
		const add = onRecentAssetClassesChange.mock.calls[0][0] as (
			prev: string[]
		) => string[];
		expect(add([])).toEqual(["Pump"]);

		rerender(
			<RecentAssetClassFilter
				assetClassNames={["Pump", "Valve"]}
				recentAssetClasses={["Pump"]}
				onRecentAssetClassesChange={onRecentAssetClassesChange}
			/>
		);
		fireEvent.click(screen.getByRole("menuitemcheckbox", { name: "Pump" }));
		const remove = onRecentAssetClassesChange.mock.calls[1][0] as (
			prev: string[]
		) => string[];
		expect(remove(["Pump", "Valve"])).toEqual(["Valve"]);
	});
});
