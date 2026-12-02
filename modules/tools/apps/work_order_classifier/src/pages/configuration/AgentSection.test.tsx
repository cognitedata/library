/**
 * Tests for AgentSection – mocks contexts and hooks, verifies rendering and actions.
 */

import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import type React from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

// ---- Mock factories (defined before vi.mock hoisting) ----

const mockUpdateAgent = vi.fn();
const mockRefetchAgentsList = vi.fn();
const mockUseAgentBootstrapStatus = vi.fn();
const mockUseAgentsList = vi.fn();
const mockUseUpdateAgent = vi.fn();
const mockUseSupportedModels = vi.fn();
const mockUseSupportedRuntimeVersions = vi.fn();

// Default mock return values
const defaultBootstrapState = {
	status: "exists" as const,
	message: "Agent already exists in CDF.",
	timestamp: new Date("2026-01-01T10:30:00"),
	agentExternalId: "test-project_work_order_classifier_helper_agent",
	update: vi.fn(),
};

const defaultAgentsListResult = {
	data: [
		{
			externalId: "test-project_work_order_classifier_helper_agent",
			name: "Work Order Classifier Helper",
			model: "azure/gpt-4o",
			runtimeVersion: "1.1.1",
			instructions: "Given the description from a work order…",
		},
	],
	isLoading: false,
	isError: false,
	refetch: mockRefetchAgentsList,
};

// Agent list and bootstrap status are hook return values, not ServiceContainer methods. A provider swap would rebuild the section.
// Agent list and bootstrap status are hook return values, not ServiceContainer methods. A provider swap would rebuild the section.
vi.mock("../../contexts/AgentBootstrapContext", () => ({
	useAgentBootstrapStatus: () => mockUseAgentBootstrapStatus(),
}));

// Agent hooks double so the test controls list and update results.
vi.mock("../../hooks/useAgents", () => ({
	useAgentsList: () => mockUseAgentsList(),
	useUpdateAgent: () => mockUseUpdateAgent(),
	useSupportedModels: () => mockUseSupportedModels(),
	useSupportedRuntimeVersions: () => mockUseSupportedRuntimeVersions(),
}));

// UI barrel doubles so tests do not load Radix.
vi.mock("@/components/ui", () => ({
	Button: ({
		children,
		onClick,
		disabled,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button onClick={onClick} disabled={disabled} {...props}>
			{children}
		</button>
	),
	Separator: () => <hr />,
	Select: ({
		children,
		value,
		onValueChange,
	}: {
		children: React.ReactNode;
		value?: string;
		onValueChange?: (v: string) => void;
	}) => (
		<div
			role="tab"
			tabIndex={0}
			data-testid="select"
			data-value={value}
			onClick={() => onValueChange?.("")}
			onKeyDown={() => onValueChange?.("")}
		>
			{children}
		</div>
	),
	SelectTrigger: ({
		children,
		id,
	}: {
		children: React.ReactNode;
		id?: string;
	}) => (
		<div data-testid="select-trigger" id={id}>
			{children}
		</div>
	),
	SelectValue: ({ placeholder }: { placeholder?: string }) => (
		<span data-testid="select-value">{placeholder}</span>
	),
	SelectContent: ({ children }: { children: React.ReactNode }) => (
		<div data-testid="select-content">{children}</div>
	),
	SelectItem: ({
		children,
		value,
	}: {
		children: React.ReactNode;
		value: string;
	}) => (
		<div data-testid={`select-item-${value}`} data-value={value}>
			{children}
		</div>
	),
	AlertDialog: ({
		children,
		open,
	}: {
		children?: React.ReactNode;
		open?: boolean;
	}) => (open ? <div data-testid="alert-dialog">{children}</div> : null),
	AlertDialogContent: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	AlertDialogHeader: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	AlertDialogTitle: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	AlertDialogDescription: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	AlertDialogFooter: ({ children }: { children?: React.ReactNode }) => (
		<div>{children}</div>
	),
	AlertDialogAction: ({
		children,
		onClick,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button onClick={onClick} {...props}>
			{children}
		</button>
	),
	AlertDialogCancel: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button {...props}>{children}</button>
	),
}));

// Aura alert primitives; the section only needs a static stand-in.
// Aura alert primitives; the section only needs a static stand-in.
vi.mock("@cognite/aura/components", () => ({
	Alert: ({
		children,
		variant,
		...props
	}: {
		children: React.ReactNode;
		variant?: string;
		[key: string]: unknown;
	}) => (
		<div data-testid="alert" data-variant={variant} role="alert" {...props}>
			{children}
		</div>
	),
	AlertTitle: ({ children }: { children: React.ReactNode }) => (
		<strong>{children}</strong>
	),
	AlertDescription: ({ children }: { children: React.ReactNode }) => (
		<span>{children}</span>
	),
}));

// Component barrel double to isolate the section from settings rows.
vi.mock("../../components", () => ({
	SettingsRow: ({
		label,
		children,
	}: {
		label: string;
		children: React.ReactNode;
	}) => (
		<div
			data-testid={`settings-row-${label.toLowerCase().replace(/\s/g, "-")}`}
		>
			<span>{label}</span>
			{children}
		</div>
	),
}));

// Import component under test after mocks
import { AgentSection } from "./AgentSection";

// ---- Tests ----

describe("AgentSection", () => {
	beforeEach(() => {
		vi.clearAllMocks();
		mockUseAgentBootstrapStatus.mockReturnValue(defaultBootstrapState);
		mockUseAgentsList.mockReturnValue(defaultAgentsListResult);
		mockUseUpdateAgent.mockReturnValue({
			mutate: mockUpdateAgent,
			isPending: false,
		});
		mockUseSupportedModels.mockReturnValue({
			data: ["azure/gpt-4o", "azure/gpt-4.1-mini"],
			isLoading: false,
		});
		mockUseSupportedRuntimeVersions.mockReturnValue({
			data: [
				{ version: "1.1.1", releaseStage: "stable", visibility: "public" },
				{ version: "1.0.2", releaseStage: "stable", visibility: "public" },
				{
					version: "2.0.0-alpha",
					releaseStage: "preview",
					visibility: "public",
				},
			],
			isLoading: false,
		});
	});

	it("renders the section wrapper", () => {
		render(<AgentSection />);
		expect(screen.getByTestId("agent-section")).toBeInTheDocument();
	});

	it("shows 'Startup log' heading", () => {
		render(<AgentSection />);
		expect(screen.getByText("Startup log")).toBeInTheDocument();
	});

	it("shows 'Agent details' heading", () => {
		render(<AgentSection />);
		expect(screen.getByText("Agent details")).toBeInTheDocument();
	});

	it("renders the bootstrap 'exists' success banner", () => {
		render(<AgentSection />);
		expect(screen.getByText("Agent ready")).toBeInTheDocument();
		expect(
			screen.getByText("Agent already exists in CDF.")
		).toBeInTheDocument();
	});

	it("shows agent name, model and runtime version from live query", () => {
		render(<AgentSection />);
		expect(
			screen.getByText("Work Order Classifier Helper")
		).toBeInTheDocument();
		expect(screen.getByText("azure/gpt-4o")).toBeInTheDocument();
		expect(screen.getByText("1.1.1")).toBeInTheDocument();
	});

	it("shows the agent external ID", () => {
		render(<AgentSection />);
		const matches = screen.getAllByText(
			"test-project_work_order_classifier_helper_agent"
		);
		expect(matches.length).toBeGreaterThanOrEqual(1);
	});

	it("renders the Update model button and no Delete Agent button", () => {
		render(<AgentSection />);
		expect(
			screen.getByRole("button", { name: /update model and runtime/i })
		).toBeInTheDocument();
		expect(
			screen.queryByRole("button", { name: /delete agent/i })
		).not.toBeInTheDocument();
	});

	it("clicking Update model toggles the options panel", () => {
		render(<AgentSection />);
		expect(
			screen.queryByLabelText(/update model options/i)
		).not.toBeInTheDocument();
		fireEvent.click(
			screen.getByRole("button", { name: /update model and runtime/i })
		);
		expect(screen.getByLabelText(/update model options/i)).toBeInTheDocument();
		expect(
			screen.getByRole("button", { name: /save model/i })
		).toBeInTheDocument();
	});

	it("confirming the model update calls updateAgent", async () => {
		mockUpdateAgent.mockImplementation(
			(_args: unknown, { onSuccess }: { onSuccess?: () => void }) =>
				onSuccess?.()
		);
		render(<AgentSection />);
		fireEvent.click(
			screen.getByRole("button", { name: /update model and runtime/i })
		);
		fireEvent.click(screen.getByRole("button", { name: /save model/i }));
		await waitFor(() =>
			expect(mockUpdateAgent).toHaveBeenCalledWith(
				expect.objectContaining({
					externalId: "test-project_work_order_classifier_helper_agent",
					params: expect.objectContaining({ model: expect.any(String) }),
				}),
				expect.any(Object)
			)
		);
	});

	it("shows loading state when agents list is loading", () => {
		mockUseAgentsList.mockReturnValue({
			...defaultAgentsListResult,
			data: undefined,
			isLoading: true,
		});
		render(<AgentSection />);
		expect(
			screen.getByRole("status", { name: /loading agent details/i })
		).toBeInTheDocument();
	});

	it("shows empty state when no agents found", () => {
		mockUseAgentsList.mockReturnValue({ ...defaultAgentsListResult, data: [] });
		mockUseAgentBootstrapStatus.mockReturnValue({
			...defaultBootstrapState,
			agentExternalId: null,
		});
		render(<AgentSection />);
		expect(screen.getByText(/no agent found/i)).toBeInTheDocument();
		expect(
			screen.getByText(/deploy the work_order_classifier toolkit module/i)
		).toBeInTheDocument();
		expect(screen.queryByText(/recreate/i)).not.toBeInTheDocument();
	});

	it("shows 'No agent found' and disables Update model when the helper agent is absent from a list with an unrelated agent", () => {
		mockUseAgentsList.mockReturnValue({
			...defaultAgentsListResult,
			data: [{ externalId: "unrelated_agent", name: "Unrelated Agent" }],
		});
		render(<AgentSection />);
		expect(screen.getByText(/no agent found/i)).toBeInTheDocument();
		expect(screen.queryByText("Unrelated Agent")).not.toBeInTheDocument();
		expect(
			screen.getByRole("button", { name: /update model and runtime/i })
		).toBeDisabled();
	});

	it("exposes the retry button as 'Retry setup' without an overriding aria-label", () => {
		mockUseAgentBootstrapStatus.mockReturnValue({
			...defaultBootstrapState,
			status: "error",
			message: "Failed to set up agent: Network error",
			retry: vi.fn(),
		});
		render(<AgentSection />);
		const retry = screen.getByRole("button", { name: "Retry setup" });
		expect(retry).not.toHaveAttribute("aria-label");
	});

	it("does not dim the ready banner text with opacity classes", () => {
		const { container } = render(<AgentSection />);
		expect(container.querySelector('[class*="opacity-"]')).toBeNull();
	});

	it("describes only the update action and says a deploy overwrites it", () => {
		render(<AgentSection />);
		expect(screen.getByText(/overwrites the change/i)).toBeInTheDocument();
		expect(screen.queryByText(/recreate/i)).not.toBeInTheDocument();
		expect(screen.queryByText(/permanently removes/i)).not.toBeInTheDocument();
	});

	it("shows error alert when agents list fetch fails", () => {
		mockUseAgentsList.mockReturnValue({
			...defaultAgentsListResult,
			data: undefined,
			isLoading: false,
			isError: true,
		});
		render(<AgentSection />);
		expect(
			screen.getByText("Could not load agent details")
		).toBeInTheDocument();
		expect(screen.getByRole("button", { name: /retry/i })).toBeInTheDocument();
	});

	it("shows checking spinner when bootstrap status is 'checking'", () => {
		mockUseAgentBootstrapStatus.mockReturnValue({
			...defaultBootstrapState,
			status: "checking",
			message: "Checking agent status…",
		});
		render(<AgentSection />);
		expect(screen.getByRole("status")).toBeInTheDocument();
		expect(screen.getByText("Checking agent status…")).toBeInTheDocument();
	});

	it("shows error banner when bootstrap status is 'error'", () => {
		mockUseAgentBootstrapStatus.mockReturnValue({
			...defaultBootstrapState,
			status: "error",
			message: "Failed to set up agent: Network error",
		});
		render(<AgentSection />);
		expect(screen.getByText("Setup failed")).toBeInTheDocument();
		expect(screen.getByText(/Failed to set up agent/)).toBeInTheDocument();
	});
});
