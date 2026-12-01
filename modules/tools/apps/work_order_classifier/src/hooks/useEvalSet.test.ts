import { act, renderHook, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { ServiceContainer } from "../services/interfaces";
import { mockAnchor } from "../testing/mockFactories";
import type {
	ClassificationResult,
	ConfigData,
	FailureMode,
	WorkOrder,
} from "../types";
import { DEFAULT_CONFIG } from "../types";
import { createMockContainer } from "./__test-helpers__/createMockContainer";
import { createTestWrapper } from "./__test-helpers__/TestWrapper";

// ---- Mocks ----

const mockSdk = { project: "test-project" } as unknown;

// Host-shell SDK; the app does not provide CogniteClient through ServiceProvider.
vi.mock("@cognite/app-sdk/react", () => ({
	useCogniteSdk: () => mockSdk,
}));

// ConfigContext imports Aura at module scope; these hook tests render through ConfigStateProvider only.
vi.mock("@cognite/aura/components", () => ({
	Alert: () => null,
	AlertTitle: () => null,
	AlertDescription: () => null,
}));

const TEST_CONFIG: ConfigData = {
	...DEFAULT_CONFIG,
	failure_modes: [
		{
			name: "Bearing Failure",
			description: "Bearing worn",
			relevant_asset_classes: ["Pump"],
			externalId: "bearing_failure",
		},
	],
};

const configValue = {
	config: TEST_CONFIG,
	setConfig: vi.fn(),
	loadFromStorage: vi.fn(),
	saveToStorage: vi.fn(),
	isLoaded: true,
};

import { useEvalSet } from "./useEvalSet";

describe("useEvalSet", () => {
	let container: ServiceContainer;

	beforeEach(() => {
		vi.clearAllMocks();
		container = createMockContainer();
	});

	it("has correct initial state (evalSetSize is null before load)", () => {
		// Before the useEffect resolves, evalSetSize should be null
		vi.mocked(container.evalSet.getTestNames).mockReturnValue(
			new Promise(() => {})
		); // never resolves
		const { result } = renderHook(() => useEvalSet(), {
			wrapper: createTestWrapper(container, configValue),
		});

		expect(result.current.evalSetSize).toBeNull();
	});

	it("loads eval test names on mount via useEffect", async () => {
		vi.mocked(container.evalSet.getTestNames).mockResolvedValue(
			new Set(["test_wo_1", "test_wo_2"])
		);

		const { result } = renderHook(() => useEvalSet(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await waitFor(() => {
			expect(result.current.evalSetSize).toBe(2);
		});

		expect(container.evalSet.getTestNames).toHaveBeenCalled();
	});

	it("alreadyInEvalSet returns false when no test names loaded", () => {
		vi.mocked(container.evalSet.getTestNames).mockReturnValue(
			new Promise(() => {})
		); // never resolves
		const { result } = renderHook(() => useEvalSet(), {
			wrapper: createTestWrapper(container, configValue),
		});

		const workOrder: WorkOrder = { externalId: "WO-001", name: "Test WO" };
		expect(result.current.alreadyInEvalSet(workOrder)).toBe(false);
	});

	it("alreadyInEvalSet returns false when workOrder is null", async () => {
		vi.mocked(container.evalSet.getTestNames).mockResolvedValue(
			new Set(["work_order_WO-001"])
		);

		const { result } = renderHook(() => useEvalSet(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await waitFor(() => {
			expect(result.current.evalSetSize).toBe(1);
		});

		expect(result.current.alreadyInEvalSet(null)).toBe(false);
	});

	it("alreadyInEvalSet returns true when work order test name is in the set", async () => {
		vi.mocked(container.evalSet.getTestNames).mockResolvedValue(
			new Set(["work_order_WO-001"])
		);

		const { result } = renderHook(() => useEvalSet(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await waitFor(() => {
			expect(result.current.evalSetSize).toBe(1);
		});

		const workOrder: WorkOrder = { externalId: "WO-001", name: "Test" };
		expect(result.current.alreadyInEvalSet(workOrder)).toBe(true);
	});

	it("alreadyInEvalSet returns false when work order test name is not in the set", async () => {
		vi.mocked(container.evalSet.getTestNames).mockResolvedValue(
			new Set(["work_order_WO-001"])
		);

		const { result } = renderHook(() => useEvalSet(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await waitFor(() => {
			expect(result.current.evalSetSize).toBe(1);
		});

		const workOrder: WorkOrder = { externalId: "WO-999", name: "Other" };
		expect(result.current.alreadyInEvalSet(workOrder)).toBe(false);
	});

	it("addResultToEvalSet calls service and updates local state", async () => {
		vi.mocked(container.agents.getAgentDetails).mockResolvedValue({
			external_id: "test_agent_id",
			name: "Agent",
			model: "gpt-4",
		});
		vi.mocked(container.evalSet.addToEvalSet).mockResolvedValue({
			success: true,
			message: "Added!",
			test_name: "work_order_WO-001",
			total_tests: 1,
		});

		const { result } = renderHook(() => useEvalSet(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await waitFor(() => {
			expect(result.current.evalSetSize).toBe(0);
		});

		const workOrder: WorkOrder = {
			externalId: "WO-001",
			name: "Test WO",
			asset_class: "Pump",
		};
		const fm: FailureMode = {
			name: "Bearing Failure",
			description: "Bearing worn",
			relevant_asset_classes: ["Pump"],
			externalId: "bearing_failure",
		};
		const classResult: ClassificationResult = {
			failure_mode_name: "Bearing Failure",
			reasoning: "worn bearing",
		};

		let response: { success: boolean; message?: string } | undefined;
		await act(async () => {
			response = await result.current.addResultToEvalSet(
				workOrder,
				fm,
				classResult,
				"Pump noise"
			);
		});

		expect(response?.success).toBe(true);
		expect(container.evalSet.addToEvalSet).toHaveBeenCalledWith(
			TEST_CONFIG,
			workOrder,
			{ failure_mode_name: "Bearing Failure", reasoning: "worn bearing" },
			"Pump noise",
			"gpt-4",
			"test_agent_id"
		);

		// Local state should be updated with the new test name
		await waitFor(() => {
			expect(result.current.evalSetSize).toBe(1);
		});
	});

	it("downloadEvalYaml creates a blob and triggers download", async () => {
		vi.mocked(container.evalSet.getYamlContent).mockResolvedValue(
			"tests:\n  test_1:\n    steps: []"
		);

		const mockClick = vi.fn();
		const originalCreateElement = document.createElement.bind(document);
		const createElementSpy = vi
			.spyOn(document, "createElement")
			.mockImplementation((tag: string, options?: ElementCreationOptions) => {
				if (tag === "a") {
					return mockAnchor(mockClick);
				}
				return originalCreateElement(tag, options);
			});
		const mockCreateObjectURL = vi.fn().mockReturnValue("blob:test-url");
		const mockRevokeObjectURL = vi.fn();
		const originalURL = globalThis.URL;
		vi.stubGlobal("URL", {
			...originalURL,
			createObjectURL: mockCreateObjectURL,
			revokeObjectURL: mockRevokeObjectURL,
		});

		const { result } = renderHook(() => useEvalSet(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await act(async () => {
			await result.current.downloadEvalYaml();
		});

		expect(container.evalSet.getYamlContent).toHaveBeenCalled();
		expect(mockCreateObjectURL).toHaveBeenCalled();
		expect(mockClick).toHaveBeenCalled();
		expect(mockRevokeObjectURL).toHaveBeenCalledWith("blob:test-url");

		createElementSpy.mockRestore();
		vi.unstubAllGlobals();
	});

	it("downloadEvalYaml does nothing when content is null", async () => {
		vi.mocked(container.evalSet.getYamlContent).mockResolvedValue(null);

		const { result } = renderHook(() => useEvalSet(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await act(async () => {
			await result.current.downloadEvalYaml();
		});

		expect(container.evalSet.getYamlContent).toHaveBeenCalled();
	});
});
