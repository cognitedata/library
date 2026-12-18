import { QueryClientProvider } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import type { ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { NavigationContext } from "@/hooks/useNavigation";
import { createMockNavigation } from "@/test/createMockNavigation";
import { createTestQueryClient } from "@/test/createTestQueryClient";
import type { Page } from "@/types/navigation";
import App from "./App";

// The gate has its own tests; here it would need a live CDF client.
vi.mock("@/app-config/AppConfigGate", () => ({
	AppConfigGate: ({ children }: { children: ReactNode }) => children,
}));

// Stubs gate component to isolate App routing tests from agent availability checks
vi.mock("@/components/layout/AgentAvailabilityGate", () => ({
	AgentAvailabilityGate: ({ children }: { children: ReactNode }) => children,
}));

// Stubs page component to isolate App routing unit test
vi.mock("@/pages/LandingPage", () => ({
	LandingPage: () => <div>Landing Page</div>,
}));
// Stubs page component to isolate App routing unit test
vi.mock("@/pages/IncidentIntake", () => ({
	IncidentIntake: () => <div>Incident Intake Page</div>,
}));
// Stubs page component to isolate App routing unit test
vi.mock("@/pages/EquipmentOverview", () => ({
	EquipmentOverview: () => <div>Equipment Overview Page</div>,
}));
// Stubs page component to isolate App routing unit test
vi.mock("@/pages/DataRetrieval", () => ({
	DataRetrieval: () => <div>Data Retrieval Page</div>,
}));
// Stubs page component to isolate App routing unit test
vi.mock("@/pages/RCAAnalysis", () => ({
	RCAAnalysis: () => <div>RCA Analysis Page</div>,
}));
// Stubs page component to isolate App routing unit test
vi.mock("@/pages/ReportGeneration", () => ({
	ReportGeneration: () => <div>Report Generation Page</div>,
}));

let currentPage: Page = "landing";

// Provides controllable navigation state for App routing tests
vi.mock("@/contexts/NavigationProvider", () => ({
	NavigationProvider: ({ children }: { children: ReactNode }) => (
		<NavigationContext.Provider value={createMockNavigation({ currentPage })}>
			{children}
		</NavigationContext.Provider>
	),
}));

function renderApp() {
	return render(
		<QueryClientProvider client={createTestQueryClient()}>
			<App />
		</QueryClientProvider>
	);
}

describe("App", () => {
	beforeEach(() => {
		currentPage = "landing";
	});

	it("renders landing page", async () => {
		renderApp();
		expect(await screen.findByText("Landing Page")).toBeInTheDocument();
		expect(screen.getByText("Asset RCA")).toBeInTheDocument();
	});

	it.each([
		["incident", "Incident Intake Page"],
		["equipment-overview", "Equipment Overview Page"],
		["data-retrieval", "Data Retrieval Page"],
		["analysis-rca", "RCA Analysis Page"],
		["report-generation", "Report Generation Page"],
	] as const)("renders %s route", async (page, label) => {
		currentPage = page;
		renderApp();
		expect(await screen.findByText(label)).toBeInTheDocument();
	});

	it("falls back to landing for unknown routes", async () => {
		currentPage = "not-a-page" as Page;
		renderApp();
		expect(await screen.findByText("Landing Page")).toBeInTheDocument();
	});

	it("does not clip printed output in the app shell", async () => {
		// Arrange / Act
		currentPage = "report-generation";
		const { container } = renderApp();
		expect(
			await screen.findByText("Report Generation Page")
		).toBeInTheDocument();

		// Assert — h-screen / overflow-hidden shell wrappers must reset in print
		// so multi-page reports are not clipped after the first page.
		const shell = container.querySelector(".h-screen");
		expect(shell).not.toBeNull();
		expect(shell?.className).toContain("print:h-auto");
		expect(shell?.className).toContain("print:overflow-visible");

		const main = container.querySelector("main");
		expect(main).not.toBeNull();
		expect(main?.className).toContain("print:overflow-visible");
		expect(main?.className).toContain("print:h-auto");
	});
});
