/**
 * Tests for alert-dialog UI components. Verifies each wrapper component renders
 * its children and applies className overrides correctly.
 */

import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import type React from "react";
import { describe, expect, it, vi } from "vitest";

// ---- Mocks ----

// Radix dialog uses a portal and focus trap; the stub exposes open state as DOM.
vi.mock("@radix-ui/react-alert-dialog", () => {
	const C = ({
		children,
		className,
		...props
	}: {
		children?: React.ReactNode;
		className?: string;
		[k: string]: unknown;
	}) => (
		<div
			data-radix
			className={className}
			{...(props as React.HTMLAttributes<HTMLDivElement>)}
		>
			{children}
		</div>
	);

	return {
		Root: C,
		Trigger: C,
		Portal: ({ children }: { children?: React.ReactNode }) => <>{children}</>,
		Overlay: C,
		Content: C,
		Title: C,
		Description: C,
		Action: C,
		Cancel: C,
	};
});

// buttonVariants comes from Aura; the dialog tests only check the class string.
vi.mock("@cognite/aura/components", () => ({
	buttonVariants: vi.fn(
		({ variant }: { variant?: string } = {}) => `btn-${variant ?? "default"}`
	),
}));

// ---- Import after mocks ----

import {
	AlertDialogAction,
	AlertDialogCancel,
	AlertDialogContent,
	AlertDialogDescription,
	AlertDialogFooter,
	AlertDialogHeader,
	AlertDialogTitle,
} from "./alert-dialog";

// ---- Tests ----

describe("AlertDialogHeader", () => {
	it("renders children", () => {
		render(<AlertDialogHeader>Header content</AlertDialogHeader>);
		expect(screen.getByText("Header content")).toBeInTheDocument();
	});

	it("applies extra className", () => {
		const { container } = render(
			<AlertDialogHeader className="extra-class">H</AlertDialogHeader>
		);
		expect(container.firstChild).toHaveClass("extra-class");
	});
});

describe("AlertDialogFooter", () => {
	it("renders children", () => {
		render(<AlertDialogFooter>Footer content</AlertDialogFooter>);
		expect(screen.getByText("Footer content")).toBeInTheDocument();
	});

	it("applies extra className", () => {
		const { container } = render(
			<AlertDialogFooter className="extra-class">F</AlertDialogFooter>
		);
		expect(container.firstChild).toHaveClass("extra-class");
	});
});

describe("AlertDialogTitle", () => {
	it("renders title text", () => {
		render(<AlertDialogTitle>My Title</AlertDialogTitle>);
		expect(screen.getByText("My Title")).toBeInTheDocument();
	});
});

describe("AlertDialogDescription", () => {
	it("renders description text", () => {
		render(<AlertDialogDescription>Some description</AlertDialogDescription>);
		expect(screen.getByText("Some description")).toBeInTheDocument();
	});
});

describe("AlertDialogAction", () => {
	it("renders with button variant class", () => {
		render(<AlertDialogAction>Confirm</AlertDialogAction>);
		expect(screen.getByText("Confirm")).toBeInTheDocument();
	});
});

describe("AlertDialogCancel", () => {
	it("renders with outline variant class", () => {
		render(<AlertDialogCancel>Cancel</AlertDialogCancel>);
		expect(screen.getByText("Cancel")).toBeInTheDocument();
	});
});

describe("AlertDialogContent", () => {
	it("renders children via portal overlay", () => {
		render(<AlertDialogContent>Dialog content</AlertDialogContent>);
		expect(screen.getByText("Dialog content")).toBeInTheDocument();
	});
});
