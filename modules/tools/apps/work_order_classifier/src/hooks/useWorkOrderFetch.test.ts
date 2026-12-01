import { act, renderHook } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { ServiceContainer } from "../services/interfaces";
import type { ConfigData, WorkOrder } from "../types";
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
	model_space: "my_space",
	work_order_view_external_id: "WorkOrder",
	work_order_instance_space: "instances",
};

const configValue = {
	config: TEST_CONFIG,
	setConfig: vi.fn(),
	loadFromStorage: vi.fn(),
	saveToStorage: vi.fn(),
	isLoaded: true,
};

import { useWorkOrderFetch } from "./useWorkOrderFetch";

describe("useWorkOrderFetch", () => {
	let container: ServiceContainer;

	beforeEach(() => {
		vi.clearAllMocks();
		container = createMockContainer();
	});

	it("has correct initial state", () => {
		const { result } = renderHook(() => useWorkOrderFetch(), {
			wrapper: createTestWrapper(container, configValue),
		});

		expect(result.current.selectedWorkOrder).toBeNull();
		expect(result.current.recentWorkOrders).toEqual([]);
		expect(result.current.isFetching).toBe(false);
		expect(result.current.fetchError).toBeNull();
		expect(result.current.workOrderIdLookup).toBe("");
	});

	it("fetchById calls service and sets selectedWorkOrder", async () => {
		const workOrder: WorkOrder = {
			externalId: "WO-001",
			name: "Pump noise",
			text: "Pump is making noise",
			asset_class: "Pump",
		};
		vi.mocked(container.classifier.getWorkOrderById).mockResolvedValue(
			workOrder
		);

		const { result } = renderHook(() => useWorkOrderFetch(), {
			wrapper: createTestWrapper(container, configValue),
		});

		act(() => {
			result.current.setWorkOrderIdLookup("WO-001");
		});

		await act(async () => {
			await result.current.fetchById();
		});

		expect(container.classifier.getWorkOrderById).toHaveBeenCalledWith(
			TEST_CONFIG,
			"WO-001"
		);
		expect(result.current.selectedWorkOrder).toEqual(workOrder);
		expect(result.current.isFetching).toBe(false);
		expect(result.current.fetchError).toBeNull();
	});

	it("fetchById sets fetchError on failure", async () => {
		vi.mocked(container.classifier.getWorkOrderById).mockRejectedValue(
			new Error("Network error")
		);

		const { result } = renderHook(() => useWorkOrderFetch(), {
			wrapper: createTestWrapper(container, configValue),
		});

		act(() => {
			result.current.setWorkOrderIdLookup("WO-999");
		});

		await act(async () => {
			await result.current.fetchById();
		});

		expect(result.current.fetchError).toBe("Network error");
		expect(result.current.isFetching).toBe(false);
	});

	it("fetchById does nothing when workOrderIdLookup is empty", async () => {
		const { result } = renderHook(() => useWorkOrderFetch(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await act(async () => {
			await result.current.fetchById();
		});

		expect(container.classifier.getWorkOrderById).not.toHaveBeenCalled();
	});

	it("fetchRecent calls service and sets recentWorkOrders", async () => {
		const workOrders: WorkOrder[] = [
			{
				externalId: "WO-001",
				name: "WO 1",
				text: "text1",
				asset_class: "Pump",
			},
			{
				externalId: "WO-002",
				name: "WO 2",
				text: "text2",
				asset_class: "Valve",
			},
		];
		vi.mocked(
			container.classifier.getWorkOrdersWithAssetFilter
		).mockResolvedValue(workOrders);

		const { result } = renderHook(() => useWorkOrderFetch(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await act(async () => {
			await result.current.fetchRecent();
		});

		expect(
			container.classifier.getWorkOrdersWithAssetFilter
		).toHaveBeenCalledWith(
			TEST_CONFIG,
			100, // default recentLimit
			[] // default recentAssetClasses
		);
		expect(result.current.recentWorkOrders).toEqual(workOrders);
		expect(result.current.isFetching).toBe(false);
	});

	it("fetchRecent handles errors", async () => {
		vi.mocked(
			container.classifier.getWorkOrdersWithAssetFilter
		).mockRejectedValue(new Error("DMS timeout"));

		const { result } = renderHook(() => useWorkOrderFetch(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await act(async () => {
			await result.current.fetchRecent();
		});

		expect(result.current.fetchError).toBe("DMS timeout");
		expect(result.current.recentWorkOrders).toEqual([]);
		expect(result.current.isFetching).toBe(false);
	});

	it("fetchRecent passes updated recentLimit and recentAssetClasses", async () => {
		vi.mocked(
			container.classifier.getWorkOrdersWithAssetFilter
		).mockResolvedValue([]);

		const { result } = renderHook(() => useWorkOrderFetch(), {
			wrapper: createTestWrapper(container, configValue),
		});

		act(() => {
			result.current.setRecentLimit(50);
			result.current.setRecentAssetClasses(["Pump", "Valve"]);
		});

		await act(async () => {
			await result.current.fetchRecent();
		});

		expect(
			container.classifier.getWorkOrdersWithAssetFilter
		).toHaveBeenCalledWith(TEST_CONFIG, 50, ["Pump", "Valve"]);
	});
});
