import { beforeEach, describe, expect, it, vi } from "vitest";
import type { IClassifierService } from "../../services/interfaces";
import type { ConfigData, WorkOrder } from "../../types";
import { DEFAULT_CONFIG } from "../../types";
import { WorkOrderFetchViewModel } from "../WorkOrderFetchViewModel";

const TEST_CONFIG: ConfigData = {
	...DEFAULT_CONFIG,
	model_space: "my_space",
	work_order_view_external_id: "WorkOrder",
	work_order_instance_space: "instances",
};

function createMockClassifier(): IClassifierService {
	return {
		getWorkOrderById: vi.fn(),
		getWorkOrdersWithAssetFilter: vi.fn(),
		classifyWorkOrder: vi.fn(),
		extractResult: vi.fn(),
		updateClassification: vi.fn(),
	};
}

describe("WorkOrderFetchViewModel", () => {
	let classifier: IClassifierService;
	let vm: WorkOrderFetchViewModel;

	beforeEach(() => {
		classifier = createMockClassifier();
		vm = new WorkOrderFetchViewModel(classifier, () => TEST_CONFIG);
	});

	it("has correct initial state", () => {
		const state = vm.getSnapshot();
		expect(state.selectedWorkOrder).toBeNull();
		expect(state.recentWorkOrders).toEqual([]);
		expect(state.isFetching).toBe(false);
		expect(state.fetchError).toBeNull();
		expect(state.workOrderIdLookup).toBe("");
		expect(state.recentLimit).toBe(100);
	});

	it("fetchById calls service and sets selectedWorkOrder", async () => {
		const workOrder: WorkOrder = {
			externalId: "WO-001",
			name: "Pump noise",
			text: "Pump is making noise",
			asset_class: "Pump",
		};
		vi.mocked(classifier.getWorkOrderById).mockResolvedValue(workOrder);

		vm.setWorkOrderIdLookup("WO-001");
		await vm.fetchById();

		expect(classifier.getWorkOrderById).toHaveBeenCalledWith(
			TEST_CONFIG,
			"WO-001"
		);
		expect(vm.getSnapshot().selectedWorkOrder).toEqual(workOrder);
		expect(vm.getSnapshot().isFetching).toBe(false);
		expect(vm.getSnapshot().fetchError).toBeNull();
	});

	it("fetchById sets fetchError on failure", async () => {
		vi.mocked(classifier.getWorkOrderById).mockRejectedValue(
			new Error("Network error")
		);

		vm.setWorkOrderIdLookup("WO-999");
		await vm.fetchById();

		expect(vm.getSnapshot().fetchError).toBe("Network error");
		expect(vm.getSnapshot().isFetching).toBe(false);
	});

	it("fetchById does nothing when workOrderIdLookup is empty", async () => {
		await vm.fetchById();
		expect(classifier.getWorkOrderById).not.toHaveBeenCalled();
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
		vi.mocked(classifier.getWorkOrdersWithAssetFilter).mockResolvedValue(
			workOrders
		);

		await vm.fetchRecent();

		expect(classifier.getWorkOrdersWithAssetFilter).toHaveBeenCalledWith(
			TEST_CONFIG,
			100,
			[]
		);
		expect(vm.getSnapshot().recentWorkOrders).toEqual(workOrders);
		expect(vm.getSnapshot().isFetching).toBe(false);
	});

	it("fetchRecent handles errors", async () => {
		vi.mocked(classifier.getWorkOrdersWithAssetFilter).mockRejectedValue(
			new Error("DMS timeout")
		);

		await vm.fetchRecent();

		expect(vm.getSnapshot().fetchError).toBe("DMS timeout");
		expect(vm.getSnapshot().recentWorkOrders).toEqual([]);
	});

	it("fetchRecent uses updated recentLimit and recentAssetClasses", async () => {
		vi.mocked(classifier.getWorkOrdersWithAssetFilter).mockResolvedValue([]);

		vm.setRecentLimit(50);
		vm.setRecentAssetClasses(["Pump", "Valve"]);
		await vm.fetchRecent();

		expect(classifier.getWorkOrdersWithAssetFilter).toHaveBeenCalledWith(
			TEST_CONFIG,
			50,
			["Pump", "Valve"]
		);
	});

	it("fetchById sets a not-found error and clears the selection when the lookup returns null", async () => {
		vm.setSelectedWorkOrder({ externalId: "WO-OLD", name: "Old" });
		vi.mocked(classifier.getWorkOrderById).mockResolvedValue(null);

		vm.setWorkOrderIdLookup("  WO-404 ");
		await vm.fetchById();

		expect(vm.getSnapshot().selectedWorkOrder).toBeNull();
		expect(vm.getSnapshot().fetchError).toBe(
			'No matching work order found for "WO-404".'
		);
		expect(vm.getSnapshot().isFetching).toBe(false);
	});

	it("fetchById clears the previous selection when the lookup throws", async () => {
		vm.setSelectedWorkOrder({ externalId: "WO-OLD", name: "Old" });
		vi.mocked(classifier.getWorkOrderById).mockRejectedValue(new Error("boom"));

		vm.setWorkOrderIdLookup("WO-1");
		await vm.fetchById();

		expect(vm.getSnapshot().selectedWorkOrder).toBeNull();
		expect(vm.getSnapshot().fetchError).toBe("boom");
	});

	it("fetchRecent clears the selected work order", async () => {
		vm.setSelectedWorkOrder({ externalId: "WO-OLD", name: "Old" });
		vi.mocked(classifier.getWorkOrdersWithAssetFilter).mockResolvedValue([]);

		await vm.fetchRecent();

		expect(vm.getSnapshot().selectedWorkOrder).toBeNull();
	});

	it.each([
		["zero", 0],
		["negative", -3],
		["fractional", 2.5],
		["above the page limit", 1001],
	])(
		"fetchRecent rejects a %s recentLimit without calling the service",
		async (_label, limit) => {
			vm.setRecentLimit(limit);

			await vm.fetchRecent();

			expect(classifier.getWorkOrdersWithAssetFilter).not.toHaveBeenCalled();
			expect(vm.getSnapshot().fetchError).toBe(
				"Number to show must be a whole number between 1 and 1000."
			);
			expect(vm.getSnapshot().isFetching).toBe(false);
		}
	);

	it("fetchRecent accepts the page limit boundary", async () => {
		vi.mocked(classifier.getWorkOrdersWithAssetFilter).mockResolvedValue([]);
		vm.setRecentLimit(1000);

		await vm.fetchRecent();

		expect(classifier.getWorkOrdersWithAssetFilter).toHaveBeenCalledWith(
			TEST_CONFIG,
			1000,
			[]
		);
		expect(vm.getSnapshot().fetchError).toBeNull();
	});

	it("setRecentAssetClasses accepts a function updater", () => {
		vm.setRecentAssetClasses(["Pump"]);
		vm.setRecentAssetClasses((prev) => [...prev, "Valve"]);

		expect(vm.getSnapshot().recentAssetClasses).toEqual(["Pump", "Valve"]);
	});
});
