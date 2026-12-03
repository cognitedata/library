import { beforeEach, describe, expect, it, vi } from "vitest";
import type {
	IAgentsService,
	IEvalSetService,
} from "../../services/interfaces";
import { mockAnchor } from "../../testing/mockFactories";
import type {
	ClassificationResult,
	ConfigData,
	FailureMode,
	WorkOrder,
} from "../../types";
import { DEFAULT_CONFIG } from "../../types";
import { EvalSetViewModel } from "../EvalSetViewModel";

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

function createMocks() {
	const evalSetService: IEvalSetService = {
		getTestNames: vi.fn().mockResolvedValue(new Set<string>()),
		getTestNameForWorkOrder: vi.fn(
			(wo: WorkOrder) => `work_order_${wo.externalId ?? "unknown"}`
		),
		addToEvalSet: vi.fn(),
		getYamlContent: vi.fn(),
	};
	const agents: IAgentsService = {
		getDefaultAgentExternalId: vi.fn().mockReturnValue("test_agent_id"),
		getDefaultAgentInstructions: vi.fn().mockReturnValue(""),
		getAgentDetails: vi.fn().mockResolvedValue({
			external_id: "test_agent_id",
			name: "Agent",
			model: "gpt-4",
		}),
		listAgents: vi.fn().mockResolvedValue([]),
		getSupportedModelNames: vi.fn().mockResolvedValue([]),
		getSupportedRuntimeVersions: vi.fn().mockResolvedValue([]),
		ensureDefaultAgent: vi
			.fn()
			.mockResolvedValue({ externalId: "test_agent_id" }),
		updateAgent: vi.fn().mockResolvedValue(true),
	};
	return { evalSetService, agents };
}

describe("EvalSetViewModel", () => {
	let mocks: ReturnType<typeof createMocks>;
	let vm: EvalSetViewModel;

	beforeEach(() => {
		mocks = createMocks();
		vm = new EvalSetViewModel(
			mocks.evalSetService,
			mocks.agents,
			() => TEST_CONFIG
		);
	});

	it("has correct initial state (evalSetSize is null before load)", () => {
		expect(vm.evalSetSize).toBeNull();
	});

	it("loadTestNames fetches and updates eval set size", async () => {
		vi.mocked(mocks.evalSetService.getTestNames).mockResolvedValue(
			new Set(["test_wo_1", "test_wo_2"])
		);

		await vm.loadTestNames();

		expect(vm.evalSetSize).toBe(2);
	});

	it("alreadyInEvalSet returns false when no test names loaded", () => {
		const workOrder: WorkOrder = { externalId: "WO-001", name: "Test WO" };
		expect(vm.alreadyInEvalSet(workOrder)).toBe(false);
	});

	it("alreadyInEvalSet returns false when workOrder is null", async () => {
		vi.mocked(mocks.evalSetService.getTestNames).mockResolvedValue(
			new Set(["work_order_WO-001"])
		);
		await vm.loadTestNames();
		expect(vm.alreadyInEvalSet(null)).toBe(false);
	});

	it("alreadyInEvalSet returns true when work order test name is in the set", async () => {
		vi.mocked(mocks.evalSetService.getTestNames).mockResolvedValue(
			new Set(["work_order_WO-001"])
		);
		await vm.loadTestNames();

		const workOrder: WorkOrder = { externalId: "WO-001", name: "Test" };
		expect(vm.alreadyInEvalSet(workOrder)).toBe(true);
	});

	it("alreadyInEvalSet returns false when work order test name is not in the set", async () => {
		vi.mocked(mocks.evalSetService.getTestNames).mockResolvedValue(
			new Set(["work_order_WO-001"])
		);
		await vm.loadTestNames();

		const workOrder: WorkOrder = { externalId: "WO-999", name: "Other" };
		expect(vm.alreadyInEvalSet(workOrder)).toBe(false);
	});

	it("addResultToEvalSet calls service and updates local state", async () => {
		vi.mocked(mocks.evalSetService.addToEvalSet).mockResolvedValue({
			success: true,
			message: "Added!",
			test_name: "work_order_WO-001",
			total_tests: 1,
		});

		await vm.loadTestNames();
		expect(vm.evalSetSize).toBe(0);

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
		const result: ClassificationResult = {
			failure_mode_name: "Bearing Failure",
			reasoning: "worn bearing",
		};

		const response = await vm.addResultToEvalSet(
			workOrder,
			fm,
			result,
			"Pump noise"
		);

		expect(response.success).toBe(true);
		expect(mocks.evalSetService.addToEvalSet).toHaveBeenCalledWith(
			TEST_CONFIG,
			workOrder,
			{ failure_mode_name: "Bearing Failure", reasoning: "worn bearing" },
			"Pump noise",
			"gpt-4",
			"test_agent_id"
		);
		expect(vm.evalSetSize).toBe(1);
	});

	it("downloadEvalYaml creates a blob and triggers download", async () => {
		vi.mocked(mocks.evalSetService.getYamlContent).mockResolvedValue(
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

		await vm.downloadEvalYaml();

		expect(mocks.evalSetService.getYamlContent).toHaveBeenCalled();
		expect(mockCreateObjectURL).toHaveBeenCalled();
		expect(mockClick).toHaveBeenCalled();
		expect(mockRevokeObjectURL).toHaveBeenCalledWith("blob:test-url");

		createElementSpy.mockRestore();
		vi.unstubAllGlobals();
	});

	it("downloadEvalYaml does nothing when content is null", async () => {
		vi.mocked(mocks.evalSetService.getYamlContent).mockResolvedValue(null);

		await vm.downloadEvalYaml();

		expect(mocks.evalSetService.getYamlContent).toHaveBeenCalled();
	});
});
