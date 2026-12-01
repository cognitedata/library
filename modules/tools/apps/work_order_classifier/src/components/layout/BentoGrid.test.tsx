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
		span: ({
			children,
			initial: _i,
			animate: _a,
			transition: _t,
			variants: _v,
			...rest
		}: React.HTMLAttributes<HTMLSpanElement> & {
			initial?: unknown;
			animate?: unknown;
			transition?: unknown;
			variants?: unknown;
		}) => <span {...rest}>{children}</span>,
	},
	AnimatePresence: ({ children }: { children?: React.ReactNode }) => (
		<>{children}</>
	),
}));

import { BentoCell, BentoGrid } from "./BentoGrid";

describe("BentoGrid", () => {
	it("renders children in grid", () => {
		render(
			<BentoGrid>
				<div>Cell 1</div>
				<div>Cell 2</div>
			</BentoGrid>
		);
		expect(screen.getByText("Cell 1")).toBeInTheDocument();
		expect(screen.getByText("Cell 2")).toBeInTheDocument();
	});

	it("renders without animation when animate is false", () => {
		render(
			<BentoGrid animate={false}>
				<div>Static cell</div>
			</BentoGrid>
		);
		expect(screen.getByText("Static cell")).toBeInTheDocument();
	});

	it("applies cols=1 grid class", () => {
		const { container } = render(
			<BentoGrid cols={1}>
				<div>x</div>
			</BentoGrid>
		);
		expect(container.firstChild).toHaveClass("grid-cols-1");
	});

	it("applies cols=2 grid class", () => {
		const { container } = render(
			<BentoGrid cols={2}>
				<div>x</div>
			</BentoGrid>
		);
		expect(container.firstChild).toHaveClass("md:grid-cols-2");
	});

	it("applies cols=4 grid class", () => {
		const { container } = render(
			<BentoGrid cols={4}>
				<div>x</div>
			</BentoGrid>
		);
		expect(container.firstChild).toHaveClass("2xl:grid-cols-4");
	});
});

describe("BentoCell", () => {
	it("renders content", () => {
		render(
			<BentoCell>
				<p>Cell content</p>
			</BentoCell>
		);
		expect(screen.getByText("Cell content")).toBeInTheDocument();
	});

	it("renders without animation when animate is false", () => {
		render(
			<BentoCell animate={false}>
				<p>Static cell content</p>
			</BentoCell>
		);
		expect(screen.getByText("Static cell content")).toBeInTheDocument();
	});
});
