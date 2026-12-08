import "@testing-library/jest-dom/vitest";
import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { mockIcon } from "../../testing/mockFactories";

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

import { DataCard } from "./DataCard";

describe("DataCard", () => {
	it("renders title and children", () => {
		render(
			<DataCard title="My Card">
				<p>Card body content</p>
			</DataCard>
		);
		expect(screen.getByText("My Card")).toBeInTheDocument();
		expect(screen.getByText("Card body content")).toBeInTheDocument();
	});

	it("renders icon when provided", () => {
		const FakeIcon = mockIcon("fake-icon");
		render(
			<DataCard title="With Icon" icon={FakeIcon}>
				<p>Content</p>
			</DataCard>
		);
		expect(screen.getByTestId("fake-icon")).toBeInTheDocument();
	});

	it("applies success variant with border class", () => {
		const { container } = render(
			<DataCard title="Success Card" variant="success">
				<p>Content</p>
			</DataCard>
		);
		expect((container.firstElementChild as HTMLElement).className).toContain(
			"border-t-emerald-500"
		);
	});

	it("renders badge when provided", () => {
		render(
			<DataCard title="Badged" badge="5">
				<p>Content</p>
			</DataCard>
		);
		expect(screen.getByText("5")).toBeInTheDocument();
	});

	it("renders description when provided", () => {
		render(
			<DataCard title="With Desc" description="Subtitle text">
				<p>Content</p>
			</DataCard>
		);
		expect(screen.getByText("Subtitle text")).toBeInTheDocument();
	});
});
