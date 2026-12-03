import "@testing-library/jest-dom/vitest";
import { fireEvent, render, screen } from "@testing-library/react";
import type React from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

const mockUpdateAgent = vi.fn();
const mockUseAgentBootstrapStatus = vi.fn();
const mockUseAgentsList = vi.fn();
const mockUseUpdateAgent = vi.fn();
const mockUseSupportedModels = vi.fn();
const mockUseSupportedRuntimeVersions = vi.fn();

// Bootstrap status is a context hook, not a service method.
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
		<button
			type="button"
			onClick={onClick}
			data-disabled={disabled ? "true" : "false"}
			{...props}
		>
			{children}
		</button>
	),
	Select: ({
		children,
		value,
		onValueChange,
	}: {
		children: React.ReactNode;
		value?: string;
		onValueChange?: (v: string) => void;
	}) => (
		<div data-testid="select" data-value={value}>
			<button
				type="button"
				onClick={() => onValueChange?.("azure/gpt-4.1-mini")}
			>
				Pick model
			</button>
			<button type="button" onClick={() => onValueChange?.("")}>
				Clear selection
			</button>
			{children}
		</div>
	),
	SelectTrigger: ({
		children,
		id,
	}: {
		children: React.ReactNode;
		id?: string;
	}) => <div id={id}>{children}</div>,
	SelectValue: ({ placeholder }: { placeholder?: string }) => (
		<span>{placeholder}</span>
	),
	SelectContent: ({ children }: { children: React.ReactNode }) => (
		<div>{children}</div>
	),
	SelectItem: ({
		children,
		value,
	}: {
		children: React.ReactNode;
		value: string;
	}) => <div data-value={value}>{children}</div>,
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
		<button type="button" onClick={onClick} {...props}>
			{children}
		</button>
	),
	AlertDialogCancel: ({
		children,
		...props
	}: React.ButtonHTMLAttributes<HTMLButtonElement>) => (
		<button type="button" {...props}>
			{children}
		</button>
	),
}));

// Aura UI doubles so tests do not load the design system.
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
		<div
			data-testid="alert"
			data-variant={variant ?? "default"}
			role="alert"
			{...props}
		>
			{children}
		</div>
	),
	AlertDescription: ({ children }: { children: React.ReactNode }) => (
		<span>{children}</span>
	),
}));

import { AgentActions } from "./AgentActions";

const agent = {
	externalId: "agent-from-list",
	name: "Helper",
	model: "azure/gpt-4o",
	runtimeVersion: "1.1.1",
};

function idleHooks() {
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
			{ version: "1.1.1", releaseStage: "stable" },
			{ version: "2.0.0-alpha", releaseStage: "preview" },
			{ version: "0.9.0", releaseStage: "deprecated" },
		],
		isLoading: false,
	});
}

describe("AgentActions", () => {
	beforeEach(() => {
		vi.clearAllMocks();
		mockUseAgentBootstrapStatus.mockReturnValue({
			agentExternalId: "agent-from-list",
		});
		mockUseAgentsList.mockReturnValue({ data: [agent] });
		idleHooks();
	});

	it("shows the model load error when supported models fail to load", () => {
		mockUseSupportedModels.mockReturnValue({
			data: undefined,
			isLoading: false,
			isError: true,
			error: new Error("Failed to load models: 500: server error"),
		});
		render(<AgentActions />);
		expect(
			screen.getByText("Failed to load models: 500: server error")
		).toBeInTheDocument();
	});

	it("skips update when no agent id is known", () => {
		mockUseAgentBootstrapStatus.mockReturnValue({ agentExternalId: null });
		mockUseAgentsList.mockReturnValue({ data: [] });
		render(<AgentActions />);
		fireEvent.click(
			screen.getByRole("button", { name: /update model and runtime/i })
		);
		fireEvent.click(screen.getByRole("button", { name: /save model/i }));
		expect(mockUpdateAgent).not.toHaveBeenCalled();
	});

	it("never targets an unrelated listed agent when no bootstrap id is known", () => {
		mockUseAgentBootstrapStatus.mockReturnValue({ agentExternalId: null });
		mockUseAgentsList.mockReturnValue({
			data: [{ externalId: "unrelated_agent", name: "Unrelated" }],
		});
		render(<AgentActions />);
		expect(
			screen.getByRole("button", { name: /update model and runtime/i })
		).toHaveAttribute("data-disabled", "true");
		fireEvent.click(
			screen.getByRole("button", { name: /update model and runtime/i })
		);
		fireEvent.click(screen.getByRole("button", { name: /save model/i }));
		expect(mockUpdateAgent).not.toHaveBeenCalled();
	});

	it("uses the default model and shows success when the update resolves true", () => {
		mockUseAgentBootstrapStatus.mockReturnValue({
			agentExternalId: "agent-from-list",
		});
		mockUseSupportedModels.mockReturnValue({ data: [], isLoading: true });
		mockUseSupportedRuntimeVersions.mockReturnValue({
			data: undefined,
			isLoading: true,
		});
		mockUpdateAgent.mockImplementation(
			(_args: unknown, opts: { onSuccess?: (ok: boolean) => void }) =>
				opts.onSuccess?.(true)
		);
		render(<AgentActions />);
		fireEvent.click(
			screen.getByRole("button", { name: /update model and runtime/i })
		);
		fireEvent.click(screen.getByRole("button", { name: /save model/i }));
		expect(mockUpdateAgent).toHaveBeenCalledWith(
			{
				externalId: "agent-from-list",
				params: { model: "azure/gpt-4o", runtimeVersion: "1.1.1" },
			},
			expect.any(Object)
		);
		expect(
			screen.getByText("Agent model and runtime updated.")
		).toBeInTheDocument();
		expect(screen.getByTestId("alert")).toHaveAttribute(
			"data-variant",
			"default"
		);
		expect(
			screen.queryByLabelText(/update model options/i)
		).not.toBeInTheDocument();
	});

	it("shows an error instead of success when the update resolves false (agent not found)", () => {
		mockUpdateAgent.mockImplementation(
			(_args: unknown, opts: { onSuccess?: (ok: boolean) => void }) =>
				opts.onSuccess?.(false)
		);
		render(<AgentActions />);
		fireEvent.click(
			screen.getByRole("button", { name: /update model and runtime/i })
		);
		fireEvent.click(screen.getByRole("button", { name: /save model/i }));
		expect(
			screen.getByText("Agent was not found in Cognite.")
		).toBeInTheDocument();
		expect(screen.getByTestId("alert")).toHaveAttribute(
			"data-variant",
			"error"
		);
		expect(
			screen.queryByText("Agent model and runtime updated.")
		).not.toBeInTheDocument();
	});

	it("uses the first supported model when the selection is cleared", () => {
		mockUpdateAgent.mockImplementation(
			(_args: unknown, opts: { onSuccess?: () => void }) => opts.onSuccess?.()
		);
		render(<AgentActions />);
		fireEvent.click(
			screen.getByRole("button", { name: /update model and runtime/i })
		);
		expect(screen.getByText("1.1.1")).toBeInTheDocument();
		expect(screen.getByText("2.0.0-alpha")).toBeInTheDocument();
		expect(screen.queryByText("0.9.0")).not.toBeInTheDocument();
		fireEvent.click(
			screen.getAllByRole("button", { name: "Clear selection" })[0]
		);
		fireEvent.click(screen.getByRole("button", { name: /save model/i }));
		expect(mockUpdateAgent).toHaveBeenCalledWith(
			expect.objectContaining({
				externalId: "agent-from-list",
				params: expect.objectContaining({ model: "azure/gpt-4o" }),
			}),
			expect.any(Object)
		);
	});

	it("reports an Error and a non-Error update failure", () => {
		mockUpdateAgent.mockImplementation(
			(_args: unknown, opts: { onError?: (err: unknown) => void }) =>
				opts.onError?.(new Error("network down"))
		);
		const { rerender } = render(<AgentActions />);
		fireEvent.click(
			screen.getByRole("button", { name: /update model and runtime/i })
		);
		fireEvent.click(screen.getByRole("button", { name: /save model/i }));
		expect(
			screen.getByText("Failed to update agent: network down")
		).toBeInTheDocument();
		expect(screen.getByTestId("alert")).toHaveAttribute(
			"data-variant",
			"error"
		);

		mockUpdateAgent.mockImplementation(
			(_args: unknown, opts: { onError?: (err: unknown) => void }) =>
				opts.onError?.("nope")
		);
		rerender(<AgentActions />);
		fireEvent.click(screen.getByRole("button", { name: /save model/i }));
		expect(
			screen.getByText("Failed to update agent: Unknown error")
		).toBeInTheDocument();
	});

	it("shows busy labels, toggles the panel, and cancels it", () => {
		mockUseUpdateAgent.mockReturnValue({
			mutate: mockUpdateAgent,
			isPending: true,
		});
		const { rerender } = render(<AgentActions />);
		expect(
			screen.getByRole("button", { name: /update model and runtime/i })
		).toHaveAttribute("data-disabled", "true");
		expect(screen.getByText("Updating…")).toBeInTheDocument();

		mockUseUpdateAgent.mockReturnValue({
			mutate: mockUpdateAgent,
			isPending: false,
		});
		rerender(<AgentActions />);
		const toggle = screen.getByRole("button", {
			name: /update model and runtime/i,
		});
		fireEvent.click(toggle);
		expect(screen.getByLabelText(/update model options/i)).toBeInTheDocument();
		fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
		expect(
			screen.queryByLabelText(/update model options/i)
		).not.toBeInTheDocument();
		fireEvent.click(toggle);
		fireEvent.click(toggle);
		expect(
			screen.queryByLabelText(/update model options/i)
		).not.toBeInTheDocument();
	});

	it("uses the current agent when the bootstrap id matches", () => {
		mockUseAgentBootstrapStatus.mockReturnValue({
			agentExternalId: "agent-from-list",
		});
		mockUpdateAgent.mockImplementation(
			(_args: unknown, opts: { onSuccess?: () => void }) => opts.onSuccess?.()
		);
		render(<AgentActions />);
		fireEvent.click(
			screen.getByRole("button", { name: /update model and runtime/i })
		);
		fireEvent.click(screen.getAllByRole("button", { name: "Pick model" })[0]);
		fireEvent.click(screen.getByRole("button", { name: /save model/i }));
		expect(mockUpdateAgent).toHaveBeenCalledWith(
			expect.objectContaining({
				externalId: "agent-from-list",
				params: expect.objectContaining({
					model: "azure/gpt-4.1-mini",
					runtimeVersion: "1.1.1",
				}),
			}),
			expect.any(Object)
		);
	});

	it("does not borrow another agent's settings or target it when the bootstrap id is absent from the list", () => {
		mockUseAgentBootstrapStatus.mockReturnValue({
			agentExternalId: "agent-from-list",
		});
		mockUseAgentsList.mockReturnValue({
			data: [
				{
					externalId: "other-agent",
					name: "Other",
					model: "azure/gpt-4.1-mini",
				},
			],
		});
		render(<AgentActions />);
		expect(
			screen.getByRole("button", { name: /update model and runtime/i })
		).toHaveAttribute("data-disabled", "true");
		fireEvent.click(
			screen.getByRole("button", { name: /update model and runtime/i })
		);
		expect(screen.getAllByTestId("select")[0]).toHaveAttribute(
			"data-value",
			"azure/gpt-4o"
		);
		fireEvent.click(screen.getByRole("button", { name: /save model/i }));
		expect(mockUpdateAgent).not.toHaveBeenCalled();
	});

	it("offers no Delete Agent action", () => {
		render(<AgentActions />);
		expect(screen.queryByText("Delete Agent")).not.toBeInTheDocument();
		expect(
			screen.getByRole("button", { name: /update model and runtime/i })
		).toBeInTheDocument();
	});

	it("clears an update error when the model panel is toggled", () => {
		mockUpdateAgent.mockImplementation(
			(_args: unknown, opts: { onError?: (err: unknown) => void }) =>
				opts.onError?.(new Error("timeout"))
		);
		render(<AgentActions />);
		const toggle = screen.getByRole("button", {
			name: /update model and runtime/i,
		});
		fireEvent.click(toggle);
		fireEvent.click(screen.getByRole("button", { name: /save model/i }));
		expect(
			screen.getByText("Failed to update agent: timeout")
		).toBeInTheDocument();
		fireEvent.click(toggle);
		expect(
			screen.queryByText("Failed to update agent: timeout")
		).not.toBeInTheDocument();
		expect(
			screen.queryByLabelText(/update model options/i)
		).not.toBeInTheDocument();
	});

	it("uses the first supported model when the agent list has not loaded", () => {
		mockUseAgentsList.mockReturnValue({ data: undefined });
		mockUpdateAgent.mockImplementation(
			(_args: unknown, opts: { onSuccess?: () => void }) => opts.onSuccess?.()
		);
		render(<AgentActions />);
		fireEvent.click(
			screen.getByRole("button", { name: /update model and runtime/i })
		);
		fireEvent.click(screen.getByRole("button", { name: /save model/i }));
		expect(mockUpdateAgent).toHaveBeenCalledWith(
			{
				externalId: "agent-from-list",
				params: { model: "azure/gpt-4o", runtimeVersion: undefined },
			},
			expect.any(Object)
		);
	});
});
