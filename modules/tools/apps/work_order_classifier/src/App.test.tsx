import { fireEvent, render, screen } from "@testing-library/react";
import type { ButtonHTMLAttributes, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import App from "./App";

// Aura UI doubles so tests do not load the design system.
vi.mock("@cognite/aura/components", () => ({
	Alert: ({ children }: { children?: ReactNode }) => (
		<div role="alert">{children}</div>
	),
	AlertTitle: ({ children }: { children?: ReactNode }) => <h2>{children}</h2>,
	AlertDescription: ({ children }: { children?: ReactNode }) => (
		<p>{children}</p>
	),
	Button: ({ children, ...props }: ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button type="button" {...props}>
			{children}
		</button>
	),
	Loader: () => <output>Loading</output>,
}));

const harness = vi.hoisted(() => ({
	currentPage: "classifier" as "classifier" | "configuration",
	throwOnRender: false,
}));

// SDK doubles so tests do not construct CogniteClient.
vi.mock("@cognite/app-sdk/react", () => ({
	CogniteSdkProvider: ({ children }: { children: ReactNode }) => children,
	useCogniteSdk: () => ({
		project: "test-project",
		getBaseUrl: () => "https://test.cognitedata.com",
	}),
}));

// Mock navigation and config so App renders without CDF
vi.mock("@/contexts/NavigationContext", () => ({
	NavigationProvider: ({ children }: { children: React.ReactNode }) => (
		<>{children}</>
	),
	useNavigation: () => ({
		currentPage: harness.currentPage,
		navigate: vi.fn(),
	}),
}));
// Config context double so the unit renders without saved config.
vi.mock("@/contexts/ConfigContext", () => ({
	ConfigProvider: ({ children }: { children: React.ReactNode }) => (
		<>{children}</>
	),
	useConfig: () => ({ config: {}, setConfig: () => {} }),
}));
// Component barrel double to isolate the unit under test.
vi.mock("@/components", () => ({
	AgentBootstrap: () => null,
	BentoGrid: () => null,
	BentoCell: () => null,
	DataCard: () => null,
	EmptyState: () => null,
	WorkOrderTableHeader: () => null,
	WorkOrderRow: () => null,
	SelectedWorkOrderDetails: () => null,
	ResultsPanel: () => null,
	Header: () => null,
	FailureModesSidebar: () => null,
	PageCard: () => null,
	PageCardHeader: () => null,
	PageContainer: () => null,
	ContextHeader: () => null,
	ContextItem: () => null,
	GlassActionBar: () => null,
}));
// App.tsx uses lazy imports from individual page modules (not the barrel)
vi.mock("@/pages/ClassifierPage", () => ({
	ClassifierPage: () => {
		if (harness.throwOnRender) {
			throw new Error("render blew up");
		}
		return <div>Work Order Classifier Page</div>;
	},
}));
// Page double so App tests routing without the configuration screen.
vi.mock("@/pages/ConfigurationPage", () => ({
	ConfigurationPage: () => <div>Configuration Page</div>,
}));
// Config provider double so App does not load the data-model config.
vi.mock("@/app-config/AppConfigProvider", () => ({
	AppConfigProvider: ({ children }: { children: ReactNode }) => children,
}));
// Layout doubles so the test does not mount the real shell.
vi.mock("@/components/layout", () => ({
	Navigation: () => <nav>Navigation</nav>,
	AppShell: ({ children }: { children: React.ReactNode }) => (
		<div>{children}</div>
	),
}));

describe("App", () => {
	beforeEach(() => {
		vi.clearAllMocks();
		harness.currentPage = "classifier";
		harness.throwOnRender = false;
	});

	it("renders navigation", () => {
		render(<App />);
		expect(screen.getByText("Navigation")).toBeTruthy();
	});

	it("renders classifier page by default", async () => {
		render(<App />);
		expect(await screen.findByText("Work Order Classifier Page")).toBeTruthy();
	});

	it("renders the configuration page when that route is active", async () => {
		harness.currentPage = "configuration";
		render(<App />);
		expect(await screen.findByText("Configuration Page")).toBeTruthy();
		expect(screen.queryByText("Work Order Classifier Page")).toBeNull();
	});

	it("shows the error fallback and reloads when a child throws", async () => {
		harness.throwOnRender = true;
		const errorSpy = vi.spyOn(console, "error").mockImplementation(() => {});
		const reload = vi.fn();
		const originalLocation = window.location;
		Object.defineProperty(window, "location", {
			configurable: true,
			value: { ...originalLocation, reload },
		});

		render(<App />);

		expect(await screen.findByText("Something went wrong")).toBeTruthy();
		expect(screen.getByText("render blew up")).toBeTruthy();
		fireEvent.click(screen.getByRole("button", { name: "Reload page" }));
		expect(reload).toHaveBeenCalledOnce();
		expect(errorSpy).toHaveBeenCalled();

		Object.defineProperty(window, "location", {
			configurable: true,
			value: originalLocation,
		});
		errorSpy.mockRestore();
	});
});
