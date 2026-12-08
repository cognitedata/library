import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import type React from "react";
import { describe, expect, it, vi } from "vitest";

// framer-motion animates layout; tests only need the children to render.
vi.mock("framer-motion", () => ({
	motion: {
		div: ({
			children,
			initial: _i,
			animate: _a,
			transition: _t,
			variants: _v,
			...rest
		}: React.HTMLAttributes<HTMLDivElement> & {
			initial?: unknown;
			animate?: unknown;
			transition?: unknown;
			variants?: unknown;
		}) => <div {...rest}>{children}</div>,
	},
	AnimatePresence: ({ children }: { children?: React.ReactNode }) => (
		<>{children}</>
	),
}));

import { AppShell } from "./AppShell";

describe("AppShell", () => {
	it("renders children", () => {
		render(
			<AppShell>
				<p>Page content</p>
			</AppShell>
		);
		expect(screen.getByText("Page content")).toBeInTheDocument();
	});

	it("renders without animation when animate is false", () => {
		render(
			<AppShell animate={false}>
				<p>Static content</p>
			</AppShell>
		);
		expect(screen.getByText("Static content")).toBeInTheDocument();
	});
});
