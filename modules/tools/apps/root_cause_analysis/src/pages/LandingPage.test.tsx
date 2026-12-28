import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";
import { NavigationProvider } from "@/contexts/NavigationProvider";
import { useNavigation } from "@/hooks/useNavigation";
import { IncidentIntake } from "@/pages/IncidentIntake";
import { LandingPage } from "./LandingPage";

// Stubs child page component to isolate LandingPage unit test
vi.mock("@/pages/IncidentIntake", () => ({
	IncidentIntake: () => <div>Start investigation</div>,
}));

function TestApp() {
	const { currentPage } = useNavigation();
	return currentPage === "landing" ? <LandingPage /> : <IncidentIntake />;
}

function wrapper({ children }: { children: ReactNode }) {
	return <NavigationProvider>{children}</NavigationProvider>;
}

describe(LandingPage.name, () => {
	it("renders branding headline and CTA", () => {
		render(<LandingPage />, { wrapper });
		expect(
			screen.getByText("Investigate equipment failures")
		).toBeInTheDocument();
		expect(
			screen.getByRole("button", { name: "New Investigation" })
		).toBeInTheDocument();
	});

	it("navigates to incident intake when CTA is clicked", async () => {
		const user = userEvent.setup();
		render(<TestApp />, { wrapper });
		await user.click(screen.getByRole("button", { name: "New Investigation" }));
		expect(screen.getByText("Start investigation")).toBeInTheDocument();
	});

	it("uses sequential heading levels without skipping from h1 to h3", () => {
		render(<LandingPage />, { wrapper });
		expect(screen.getByRole("heading", { level: 1 })).toBeInTheDocument();
		expect(screen.getByRole("heading", { level: 2 })).toBeInTheDocument();
		expect(screen.queryByRole("heading", { level: 3 })).not.toBeInTheDocument();
	});
});
