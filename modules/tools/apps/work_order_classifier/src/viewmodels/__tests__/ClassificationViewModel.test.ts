import { beforeEach, describe, expect, it, vi } from "vitest";
import type {
	IAgentsService,
	IClassifierService,
} from "../../services/interfaces";
import type {
	ClassificationResult,
	ConfigData,
	RawAgentResponse,
} from "../../types";
import { DEFAULT_CONFIG } from "../../types";
import { ClassificationViewModel } from "../ClassificationViewModel";

const TEST_CONFIG: ConfigData = {
	...DEFAULT_CONFIG,
	failure_modes: [
		{
			name: "Bearing Failure",
			description: "Bearing worn out",
			relevant_asset_classes: ["Pump"],
			externalId: "bearing_failure",
		},
	],
	asset_classes: [{ name: "Pump", description: "Pump equipment" }],
};

function createMocks() {
	const classifier: IClassifierService = {
		getWorkOrderById: vi.fn(),
		getWorkOrdersWithAssetFilter: vi.fn(),
		classifyWorkOrder: vi.fn(),
		extractResult: vi.fn(),
		updateClassification: vi.fn(),
	};
	const agents: IAgentsService = {
		getDefaultAgentExternalId: vi.fn().mockReturnValue("test_agent_id"),
		getDefaultAgentInstructions: vi.fn().mockReturnValue(""),
		getAgentDetails: vi.fn().mockResolvedValue(null),
		listAgents: vi.fn().mockResolvedValue([]),
		getSupportedModelNames: vi.fn().mockResolvedValue([]),
		getSupportedRuntimeVersions: vi.fn().mockResolvedValue([]),
		ensureDefaultAgent: vi
			.fn()
			.mockResolvedValue({ externalId: "test_agent_id" }),
		updateAgent: vi.fn().mockResolvedValue(true),
	};
	return { classifier, agents };
}

describe("ClassificationViewModel", () => {
	let mocks: ReturnType<typeof createMocks>;
	let vm: ClassificationViewModel;

	beforeEach(() => {
		mocks = createMocks();
		vm = new ClassificationViewModel(
			mocks.classifier,
			mocks.agents,
			() => TEST_CONFIG
		);
	});

	it("has correct initial state", () => {
		const state = vm.getSnapshot();
		expect(state.workOrderText).toBe("");
		expect(state.isClassifying).toBe(false);
		expect(state.classifyError).toBeNull();
		expect(state.classificationResults).toBeNull();
		expect(state.rawAgentResponse).toBeNull();
		expect(state.classifiedText).toBe("");
	});

	it("isConnected follows the connection probe", () => {
		expect(vm.isConnected).toBe(false);
		const connected = new ClassificationViewModel(
			mocks.classifier,
			mocks.agents,
			() => TEST_CONFIG,
			() => true
		);
		expect(connected.isConnected).toBe(true);
	});

	it("canClassifyManual is false when workOrderText is empty", () => {
		expect(vm.canClassifyManual).toBe(false);
	});

	it("canClassifyManual is true when text is set and failure modes exist", () => {
		vm.setWorkOrderText("Pump is making noise");
		expect(vm.canClassifyManual).toBe(true);
	});

	it("classify sets isClassifying during execution", async () => {
		let resolveClassify!: (value: RawAgentResponse) => void;
		vi.mocked(mocks.classifier.classifyWorkOrder).mockImplementation(
			() =>
				new Promise<RawAgentResponse>((resolve) => {
					resolveClassify = resolve;
				})
		);
		vi.mocked(mocks.classifier.extractResult).mockReturnValue({
			failure_mode_name: "Bearing Failure",
			reasoning: "test",
		});

		const promise = vm.classify("Pump noise", "Pump");
		expect(vm.getSnapshot().isClassifying).toBe(true);

		resolveClassify({ text: '{"failure_mode_external_id":"bearing_failure"}' });
		await promise;

		expect(vm.getSnapshot().isClassifying).toBe(false);
	});

	it("classify sets classificationResults on success", async () => {
		const rawResponse: RawAgentResponse = {
			text: '{"failure_mode_external_id":"bearing_failure","reasoning":"worn bearing"}',
		};
		const classificationResult: ClassificationResult = {
			failure_mode_external_id: "bearing_failure",
			failure_mode_name: "Bearing Failure",
			reasoning: "worn bearing",
		};

		vi.mocked(mocks.classifier.classifyWorkOrder).mockResolvedValue(
			rawResponse
		);
		vi.mocked(mocks.classifier.extractResult).mockReturnValue(
			classificationResult
		);

		await vm.classify("Pump is making noise", "Pump");

		expect(vm.getSnapshot().classificationResults).toEqual(
			classificationResult
		);
		expect(vm.getSnapshot().rawAgentResponse).toEqual(rawResponse);
		expect(vm.getSnapshot().classifiedText).toBe("Pump is making noise");
		expect(vm.getSnapshot().classifyError).toBeNull();
	});

	it("classify sets classifyError on failure", async () => {
		vi.mocked(mocks.classifier.classifyWorkOrder).mockRejectedValue(
			new Error("Agent unavailable")
		);

		await vm.classify("Pump noise", "Pump");

		expect(vm.getSnapshot().classifyError).toBe("Agent unavailable");
		expect(vm.getSnapshot().classificationResults).toBeNull();
		expect(vm.getSnapshot().isClassifying).toBe(false);
	});

	it("classify does nothing when text is empty", async () => {
		await vm.classify("", "Pump");
		expect(mocks.classifier.classifyWorkOrder).not.toHaveBeenCalled();
		expect(vm.getSnapshot().isClassifying).toBe(false);
	});

	it("writeBackClassification calls updateClassification", async () => {
		vi.mocked(mocks.classifier.updateClassification).mockResolvedValue({
			success: true,
		});

		const result = await vm.writeBackClassification(
			"WO-001",
			"bearing_failure"
		);

		expect(mocks.classifier.updateClassification).toHaveBeenCalledWith(
			TEST_CONFIG,
			"WO-001",
			"bearing_failure"
		);
		expect(result.success).toBe(true);
	});

	it("writeBackClassification propagates the service error message", async () => {
		vi.mocked(mocks.classifier.updateClassification).mockResolvedValue({
			success: false,
			error: "403 Missing dataModelInstances:write",
		});

		const result = await vm.writeBackClassification("WO-001", "fm");

		expect(result).toEqual({
			success: false,
			error: "403 Missing dataModelInstances:write",
		});
	});

	describe("out-of-order classify and clearResults", () => {
		function deferred() {
			let resolve!: (value: RawAgentResponse) => void;
			let reject!: (reason: Error) => void;
			const promise = new Promise<RawAgentResponse>((res, rej) => {
				resolve = res;
				reject = rej;
			});
			return { promise, resolve, reject };
		}

		it("ignores a slower first classify that resolves after a second one", async () => {
			const first = deferred();
			const second = deferred();
			vi.mocked(mocks.classifier.classifyWorkOrder)
				.mockReturnValueOnce(first.promise)
				.mockReturnValueOnce(second.promise);
			vi.mocked(mocks.classifier.extractResult).mockImplementation((raw) => ({
				failure_mode_name: raw.text,
			}));

			const p1 = vm.classify("first text", "Pump");
			const p2 = vm.classify("second text", "Pump");
			second.resolve({ text: "second result" });
			await p2;
			first.resolve({ text: "first result" });
			await p1;

			const state = vm.getSnapshot();
			expect(state.classificationResults).toEqual({
				failure_mode_name: "second result",
			});
			expect(state.classifiedText).toBe("second text");
			expect(state.isClassifying).toBe(false);
		});

		it("ignores a stale rejection after a newer classify succeeded", async () => {
			const first = deferred();
			vi.mocked(mocks.classifier.classifyWorkOrder)
				.mockReturnValueOnce(first.promise)
				.mockResolvedValueOnce({ text: "second result" });
			vi.mocked(mocks.classifier.extractResult).mockReturnValue({
				failure_mode_name: "Second",
			});

			const p1 = vm.classify("first text", "Pump");
			await vm.classify("second text", "Pump");
			first.reject(new Error("stale failure"));
			await p1;

			expect(vm.getSnapshot().classifyError).toBeNull();
			expect(vm.getSnapshot().classificationResults).toEqual({
				failure_mode_name: "Second",
			});
		});

		it("clearResults resets results and discards an in-flight classify", async () => {
			const pending = deferred();
			vi.mocked(mocks.classifier.classifyWorkOrder).mockReturnValue(
				pending.promise
			);
			vi.mocked(mocks.classifier.extractResult).mockReturnValue({
				failure_mode_name: "Late",
			});

			const promise = vm.classify("text", "Pump");
			vm.clearResults();
			expect(vm.getSnapshot().isClassifying).toBe(false);
			pending.resolve({ text: "late" });
			await promise;

			const state = vm.getSnapshot();
			expect(state.classificationResults).toBeNull();
			expect(state.rawAgentResponse).toBeNull();
			expect(state.classifiedText).toBe("");
			expect(state.classifyError).toBeNull();
			expect(state.isClassifying).toBe(false);
		});

		it("clearResults wipes a finished result and error", async () => {
			vi.mocked(mocks.classifier.classifyWorkOrder).mockResolvedValue({
				text: "ok",
			});
			vi.mocked(mocks.classifier.extractResult).mockReturnValue({
				failure_mode_name: "Done",
			});
			await vm.classify("text", "Pump");

			vm.clearResults();

			expect(vm.getSnapshot().classificationResults).toBeNull();
			expect(vm.getSnapshot().classifiedText).toBe("");
		});
	});

	it("notifies listeners on state changes", () => {
		const listener = vi.fn();
		vm.subscribe(listener);

		vm.setWorkOrderText("test");

		expect(listener).toHaveBeenCalledOnce();
	});
});
