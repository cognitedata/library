import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { TestingInfoDialog } from "@/components/TestingInfoDialog";

describe("TestingInfoDialog", () => {
	it("renders guide content when open", () => {
		render(<TestingInfoDialog open onOpenChange={vi.fn()} />);
		expect(
			screen.getByText("How to Use the Testing Feature")
		).toBeInTheDocument();
		expect(screen.getByText("Step-by-Step Guide")).toBeInTheDocument();
		expect(screen.getByText(/Select Summary/i)).toBeInTheDocument();
	});

	it("does not render dialog content when closed", () => {
		render(<TestingInfoDialog open={false} onOpenChange={vi.fn()} />);
		expect(
			screen.queryByText("How to Use the Testing Feature")
		).not.toBeInTheDocument();
	});

	it("documents the 3 spec score tiers (90+, 70-89, <70) and client-side YAML export without agent-evals claim (X04)", () => {
		render(<TestingInfoDialog open onOpenChange={vi.fn()} />);

		expect(screen.getByText("90+")).toBeInTheDocument();
		expect(screen.getByText("70–89")).toBeInTheDocument();
		expect(screen.getByText("<70")).toBeInTheDocument();
		expect(screen.queryByText("85-100")).not.toBeInTheDocument();
		expect(screen.queryByText("75-84")).not.toBeInTheDocument();
		expect(screen.queryByText("60-74")).not.toBeInTheDocument();
		expect(screen.queryByText("<60")).not.toBeInTheDocument();

		expect(screen.queryByText(/agent-evals/i)).not.toBeInTheDocument();
		expect(screen.getAllByText(/client-side|locally/i).length).toBeGreaterThan(
			0
		);
	});

	it("uses high-contrast foreground text inside tinted callout boxes (C23)", () => {
		render(<TestingInfoDialog open onOpenChange={vi.fn()} />);

		const tintedSelectors = [
			".bg-blue-500\\/10",
			".bg-muted\\/50",
			".bg-purple-500\\/10",
		];
		for (const selector of tintedSelectors) {
			const containers = document.querySelectorAll(selector);
			expect(containers.length).toBeGreaterThan(0);
			for (const container of containers) {
				expect(container.querySelector(".text-muted-foreground")).toBeNull();
			}
		}
	});

	it("makes the scrollable guide container keyboard-focusable with an accessible name (C24)", () => {
		render(<TestingInfoDialog open onOpenChange={vi.fn()} />);

		const scrollContainer = document.querySelector(".overflow-y-auto");
		expect(scrollContainer).not.toBeNull();
		expect(scrollContainer).toHaveAttribute("tabindex", "0");
		expect(scrollContainer?.getAttribute("aria-label")?.trim()).toBeTruthy();
	});
});
