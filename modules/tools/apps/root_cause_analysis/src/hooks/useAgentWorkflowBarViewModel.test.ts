import { QueryClientProvider } from "@tanstack/react-query";
import { renderHook } from "@testing-library/react";
import { type ComponentType, createElement, type ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";

import {
	AgentWorkflowBarViewModelContext,
	type AgentWorkflowBarViewModelContextType,
	useAgentWorkflowBarViewModel,
} from "@/hooks/useAgentWorkflowBarViewModel";
import { createMockNavigation } from "@/test/createMockNavigation";
import { createTestQueryClient } from "@/test/createTestQueryClient";

function createWrapper(
	navOverrides: Parameters<typeof createMockNavigation>[0] = {}
): ComponentType<{ children: ReactNode }> {
	const mockContext: AgentWorkflowBarViewModelContextType = {
		useNavigation: vi.fn(() => createMockNavigation(navOverrides)),
	};
	const queryClient = createTestQueryClient();
	return function Wrapper({ children }: { children: ReactNode }) {
		return createElement(
			QueryClientProvider,
			{ client: queryClient },
			createElement(
				AgentWorkflowBarViewModelContext.Provider,
				{ value: mockContext },
				children
			)
		);
	};
}

describe(useAgentWorkflowBarViewModel.name, () => {
	it("reports progressValue as 1 on step 1 even when an RCA draft is stored", () => {
		const sessionKey = "cdf_cdm:pump-001|id:abc";
		const wrapper = createWrapper({
			activeFlow: "investigation",
			currentPage: "equipment-overview",
			activeSessionKey: sessionKey,
			rcaCache: { [sessionKey]: "## Root Cause\nBearing wear" },
		});

		const { result } = renderHook(() => useAgentWorkflowBarViewModel(4), {
			wrapper,
		});

		expect(result.current.currentStepIndex).toBe(0);
		expect(result.current.maxReachableIndex).toBe(3);
		expect(result.current.progressValue).toBe(1);
		expect(result.current.progressPercent).toBe(25);
	});

	it("reports progressValue based on current step on step 2", () => {
		const sessionKey = "cdf_cdm:pump-001|id:abc";
		const wrapper = createWrapper({
			activeFlow: "investigation",
			currentPage: "data-retrieval",
			activeSessionKey: sessionKey,
			rcaCache: { [sessionKey]: "## Root Cause\nBearing wear" },
		});

		const { result } = renderHook(() => useAgentWorkflowBarViewModel(4), {
			wrapper,
		});

		expect(result.current.currentStepIndex).toBe(1);
		expect(result.current.progressValue).toBe(2);
		expect(result.current.progressPercent).toBe(50);
	});

	it("clamps progressValue to at least 1 when currentPage is not a workflow step", () => {
		const wrapper = createWrapper({
			activeFlow: "investigation",
			currentPage: "landing",
		});

		const { result } = renderHook(() => useAgentWorkflowBarViewModel(4), {
			wrapper,
		});

		expect(result.current.currentStepIndex).toBe(-1);
		expect(result.current.progressValue).toBe(1);
		expect(result.current.progressPercent).toBe(25);
	});
});
