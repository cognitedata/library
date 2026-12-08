import { act, renderHook } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { ServiceContainer } from "../services/interfaces";
import type {
	ClassificationResult,
	ConfigData,
	RawAgentResponse,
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
			description: "Bearing worn out",
			relevant_asset_classes: ["Pump"],
			externalId: "bearing_failure",
		},
	],
	asset_classes: [{ name: "Pump", description: "Pump equipment" }],
};

const configValue = {
	config: TEST_CONFIG,
	setConfig: vi.fn(),
	loadFromStorage: vi.fn(),
	saveToStorage: vi.fn(),
	isLoaded: true,
};

import { useClassification } from "./useClassification";

describe("useClassification", () => {
	let container: ServiceContainer;

	beforeEach(() => {
		vi.clearAllMocks();
		container = createMockContainer();
	});

	it("has correct initial state", () => {
		const { result } = renderHook(() => useClassification(), {
			wrapper: createTestWrapper(container, configValue),
		});

		expect(result.current.workOrderText).toBe("");
		expect(result.current.isClassifying).toBe(false);
		expect(result.current.classifyError).toBeNull();
		expect(result.current.classificationResults).toBeNull();
		expect(result.current.rawAgentResponse).toBeNull();
		expect(result.current.classifiedText).toBe("");
	});

	it("canClassifyManual is false when workOrderText is empty", () => {
		const { result } = renderHook(() => useClassification(), {
			wrapper: createTestWrapper(container, configValue),
		});

		expect(result.current.canClassifyManual).toBe(false);
	});

	it("canClassifyManual becomes true when workOrderText is set and failure modes exist", () => {
		const { result } = renderHook(() => useClassification(), {
			wrapper: createTestWrapper(container, configValue),
		});

		act(() => {
			result.current.setWorkOrderText("Pump is making noise");
		});

		// Default selectedAssetClass is "Unknown", which means all failure modes are returned
		expect(result.current.canClassifyManual).toBe(true);
	});

	it("classify sets isClassifying during execution", async () => {
		let resolveClassify!: (value: RawAgentResponse) => void;
		vi.mocked(container.classifier.classifyWorkOrder).mockImplementation(
			() =>
				new Promise<RawAgentResponse>((resolve) => {
					resolveClassify = resolve;
				})
		);
		vi.mocked(container.classifier.extractResult).mockReturnValue({
			failure_mode_name: "Bearing Failure",
			reasoning: "test",
		});

		const { result } = renderHook(() => useClassification(), {
			wrapper: createTestWrapper(container, configValue),
		});

		let classifyPromise: Promise<void> | undefined;
		act(() => {
			classifyPromise = result.current.classify("Pump noise", "Pump");
		});

		expect(result.current.isClassifying).toBe(true);

		await act(async () => {
			resolveClassify({
				text: '{"failure_mode_external_id":"bearing_failure"}',
			});
			await classifyPromise;
		});

		expect(result.current.isClassifying).toBe(false);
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

		vi.mocked(container.classifier.classifyWorkOrder).mockResolvedValue(
			rawResponse
		);
		vi.mocked(container.classifier.extractResult).mockReturnValue(
			classificationResult
		);

		const { result } = renderHook(() => useClassification(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await act(async () => {
			await result.current.classify("Pump is making noise", "Pump");
		});

		expect(result.current.classificationResults).toEqual(classificationResult);
		expect(result.current.rawAgentResponse).toEqual(rawResponse);
		expect(result.current.classifiedText).toBe("Pump is making noise");
		expect(result.current.classifyError).toBeNull();
	});

	it("classify sets classifyError on failure", async () => {
		vi.mocked(container.classifier.classifyWorkOrder).mockRejectedValue(
			new Error("Agent unavailable")
		);

		const { result } = renderHook(() => useClassification(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await act(async () => {
			await result.current.classify("Pump noise", "Pump");
		});

		expect(result.current.classifyError).toBe("Agent unavailable");
		expect(result.current.classificationResults).toBeNull();
		expect(result.current.isClassifying).toBe(false);
	});

	it("classify does nothing when text is empty", async () => {
		const { result } = renderHook(() => useClassification(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await act(async () => {
			await result.current.classify("", "Pump");
		});

		expect(container.classifier.classifyWorkOrder).not.toHaveBeenCalled();
		expect(result.current.isClassifying).toBe(false);
	});

	it("writeBackClassification calls updateClassification", async () => {
		vi.mocked(container.classifier.updateClassification).mockResolvedValue({
			success: true,
		});

		const { result } = renderHook(() => useClassification(), {
			wrapper: createTestWrapper(container, configValue),
		});

		let response: { success: boolean } | undefined;
		await act(async () => {
			response = await result.current.writeBackClassification(
				"WO-001",
				"bearing_failure"
			);
		});

		expect(container.classifier.updateClassification).toHaveBeenCalledWith(
			TEST_CONFIG,
			"WO-001",
			"bearing_failure"
		);
		expect(response?.success).toBe(true);
	});

	it("writeBackClassification returns the service error message", async () => {
		vi.mocked(container.classifier.updateClassification).mockResolvedValue({
			success: false,
			error: "403 Missing dataModelInstances:write",
		});

		const { result } = renderHook(() => useClassification(), {
			wrapper: createTestWrapper(container, configValue),
		});

		let response: { success: boolean; error?: string } | undefined;
		await act(async () => {
			response = await result.current.writeBackClassification(
				"WO-001",
				"bearing_failure"
			);
		});

		expect(response).toEqual({
			success: false,
			error: "403 Missing dataModelInstances:write",
		});
	});

	it("clearResults removes classification results", async () => {
		vi.mocked(container.classifier.classifyWorkOrder).mockResolvedValue({
			text: "{}",
		});
		vi.mocked(container.classifier.extractResult).mockReturnValue({
			failure_mode_name: "Bearing Failure",
		});
		const { result } = renderHook(() => useClassification(), {
			wrapper: createTestWrapper(container, configValue),
		});
		await act(async () => {
			await result.current.classify("Pump noise", "Pump");
		});
		expect(result.current.classificationResults).not.toBeNull();

		act(() => {
			result.current.clearResults();
		});

		expect(result.current.classificationResults).toBeNull();
		expect(result.current.classifiedText).toBe("");
	});
});
