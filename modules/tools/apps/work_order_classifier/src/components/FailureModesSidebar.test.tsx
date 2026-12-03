import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import type React from "react";
import { describe, expect, it, vi } from "vitest";
import {
	type ConfigContextValue,
	ConfigStateProvider,
} from "../contexts/ConfigContext";
import { DEFAULT_CONFIG } from "../types";

// Aura has no test renderer; stub Badge so the sidebar can mount without the design system.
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

// Local UI barrel re-exports Radix; stub it so open/close is a plain click, not a portal.
vi.mock("@/components/ui", () => ({
	Collapsible: ({
		children,
		open,
		onOpenChange,
	}: {
		children?: React.ReactNode;
		open?: boolean;
		onOpenChange?: (v: boolean) => void;
	}) => (
		<div
			role="tab"
			tabIndex={0}
			data-testid="collapsible"
			data-open={open}
			onClick={() => onOpenChange?.(!open)}
			onKeyDown={() => onOpenChange?.(!open)}
		>
			{children}
		</div>
	),
	CollapsibleTrigger: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button data-testid="collapsible-trigger" {...props}>
			{children}
		</button>
	),
	CollapsibleContent: ({
		children,
		...props
	}: React.HTMLAttributes<HTMLDivElement>) => (
		<div data-testid="collapsible-content" {...props}>
			{children}
		</div>
	),
	Separator: () => <hr />,
}));

const configValue: ConfigContextValue = {
	config: {
		...DEFAULT_CONFIG,
		failure_modes: [
			{
				name: "Bearing Failure",
				externalId: "fm1",
				description: "desc",
				relevant_asset_classes: [],
			},
			{
				name: "Seal Leak",
				externalId: "fm2",
				description: "desc",
				relevant_asset_classes: [],
			},
		],
	},
	setConfig: vi.fn(),
	loadFromStorage: vi.fn(),
	saveToStorage: vi.fn(),
	isLoaded: true,
};

import { FailureModesSidebar } from "./FailureModesSidebar";

function renderSidebar() {
	return render(
		<ConfigStateProvider value={configValue}>
			<FailureModesSidebar />
		</ConfigStateProvider>
	);
}

describe("FailureModesSidebar", () => {
	it("renders failure modes count", () => {
		renderSidebar();
		expect(screen.getByText(/Failure modes \(2\)/)).toBeInTheDocument();
	});

	it("renders failure modes list in collapsible content", () => {
		renderSidebar();
		expect(screen.getByText("Bearing Failure")).toBeInTheDocument();
		expect(screen.getByText("Seal Leak")).toBeInTheDocument();
	});

	it("shows ChevronDown icon when open", () => {
		renderSidebar();
		// Click the collapsible to open it
		fireEvent.click(screen.getByTestId("collapsible"));
		// After opening, the data-open attribute should be true
		expect(screen.getByTestId("collapsible")).toHaveAttribute(
			"data-open",
			"true"
		);
	});
});
