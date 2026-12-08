/**
 * Tests for Navigation component.
 */

import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import type React from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

// ---- Mocks ----

// Navigation state is its own context, not config or services. Tests swap currentPage per case.
vi.mock("@/contexts/NavigationContext", () => ({
	useNavigation: vi.fn(() => ({
		currentPage: "classifier",
		navigate: vi.fn(),
	})),
}));

// Theme hook double so navigation tests do not touch the document.
vi.mock("@/hooks/useDarkMode", () => ({
	useDarkMode: vi.fn(() => ({
		isDark: false,
		toggle: vi.fn(),
	})),
}));

// UI barrel doubles so tests do not load Radix.
vi.mock("@/components/ui", () => ({
	Button: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
	Separator: ({
		orientation,
		className,
	}: {
		orientation?: string;
		className?: string;
	}) => <hr data-orientation={orientation} className={className} />,
}));

// Black logomark asset URL; light-theme tests only need a string src.
vi.mock("@/assets/Cognite_Logomark_Black.svg", () => ({
	default: "cognite-logo-black.svg",
}));

// White logomark asset URL; dark-theme tests only need a string src.
vi.mock("@/assets/Cognite_Logomark_White.svg", () => ({
	default: "cognite-logo-white.svg",
}));

// ---- Import after mocks ----

import { useNavigation } from "@/contexts/NavigationContext";
import { useDarkMode } from "@/hooks/useDarkMode";
import { Navigation } from "./Navigation";

// ---- Tests ----

describe("Navigation", () => {
	beforeEach(() => {
		vi.mocked(useNavigation).mockReturnValue({
			currentPage: "classifier",
			navigate: vi.fn(),
		});
		vi.mocked(useDarkMode).mockReturnValue({ isDark: false, toggle: vi.fn() });
	});
	it("renders navigation bar", () => {
		render(<Navigation />);
		expect(screen.getByTestId("navbar")).toBeInTheDocument();
	});

	it("shows app title", () => {
		render(<Navigation />);
		expect(screen.getByText("Work Order Classifier")).toBeInTheDocument();
	});

	it("renders the app title as a level-1 heading", () => {
		render(<Navigation />);
		expect(
			screen.getByRole("heading", { level: 1, name: "Work Order Classifier" })
		).toBeInTheDocument();
	});

	it("shows subtitle", () => {
		render(<Navigation />);
		expect(
			screen.getByText("Classify work orders by failure mode using AI")
		).toBeInTheDocument();
	});

	it("renders brand logo", () => {
		render(<Navigation />);
		expect(screen.getByTestId("navbar-brand")).toBeInTheDocument();
		expect(screen.getByAltText("Cognite")).toBeInTheDocument();
	});

	it("renders configuration button", () => {
		render(<Navigation />);
		expect(screen.getByText("Configuration")).toBeInTheDocument();
	});

	it("renders theme toggle button", () => {
		render(<Navigation />);
		expect(screen.getByLabelText("Switch to dark mode")).toBeInTheDocument();
	});

	it("shows light mode logo when not dark", () => {
		render(<Navigation />);
		const logo = screen.getByAltText("Cognite");
		expect(logo).toHaveAttribute("src", "cognite-logo-black.svg");
	});

	it("shows white logo in dark mode", () => {
		vi.mocked(useDarkMode).mockReturnValue({ isDark: true, toggle: vi.fn() });
		render(<Navigation />);
		expect(screen.getByAltText("Cognite")).toHaveAttribute(
			"src",
			"cognite-logo-white.svg"
		);
	});

	it("clicking brand logo calls navigate('classifier')", () => {
		const navigate = vi.fn();
		vi.mocked(useNavigation).mockReturnValue({
			currentPage: "classifier",
			navigate,
		});
		render(<Navigation />);
		fireEvent.click(screen.getByTestId("navbar-brand"));
		expect(navigate).toHaveBeenCalledWith("classifier");
	});

	it("clicking Configuration button calls navigate('configuration')", () => {
		const navigate = vi.fn();
		vi.mocked(useNavigation).mockReturnValue({
			currentPage: "classifier",
			navigate,
		});
		render(<Navigation />);
		fireEvent.click(screen.getByText("Configuration"));
		expect(navigate).toHaveBeenCalledWith("configuration");
	});

	it("dark mode label changes based on isDark flag", () => {
		vi.mocked(useDarkMode).mockReturnValue({ isDark: true, toggle: vi.fn() });
		render(<Navigation />);
		expect(screen.getByLabelText("Switch to light mode")).toBeInTheDocument();
	});
});
