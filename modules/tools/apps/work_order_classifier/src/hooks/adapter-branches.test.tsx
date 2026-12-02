import { act, renderHook } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

const harness = vi.hoisted(() => {
	const listeners = new Set<() => void>();
	const classification = {
		workOrderText: "",
		selectedAssetClass: "",
		classificationResults: null,
		rawAgentResponse: null,
		classifiedText: "",
		isClassifying: false,
		classifyError: null,
	};
	const syncState = { cdfSyncStatus: "idle" as const, cdfSyncMessage: "" };
	const evalState: { evalTestNames: Set<string> | null } = {
		evalTestNames: null,
	};
	const fetchState = {
		selectedWorkOrder: null as { externalId: string } | null,
		recentWorkOrders: [] as { externalId: string }[],
		recentLimit: 10,
		recentAssetClasses: [] as string[],
		workOrderIdLookup: "",
		isFetching: false,
		fetchError: null as string | null,
	};
	const calls = {
		classify: vi.fn(async () => {}),
		writeBack: vi.fn(async () => ({ success: true })),
		clearResults: vi.fn(),
		setError: vi.fn(),
		syncToCdf: vi.fn(async () => {}),
		loadFromCdf: vi.fn(async () => {}),
		resetConfig: vi.fn(async () => {}),
		loadTestNames: vi.fn(async () => {}),
		alreadyInEvalSet: vi.fn(() => false),
		addResult: vi.fn(async () => ({ success: true })),
		downloadEvalYaml: vi.fn(async () => {}),
		fetchById: vi.fn(async () => {}),
		fetchRecent: vi.fn(async () => {}),
		setRecentAssetClasses: vi.fn(),
		setWorkOrderText: vi.fn(),
		setSelectedAssetClass: vi.fn(),
		setSelectedWorkOrder: vi.fn(),
		setRecentLimit: vi.fn(),
		setWorkOrderIdLookup: vi.fn(),
	};
	return {
		sdk: { project: "demo" } as { project: string } | null,
		listeners,
		classification,
		syncState,
		evalState,
		fetchState,
		calls,
		emit() {
			for (const listener of listeners) listener();
		},
	};
});

function store<T extends object>(snapshot: T) {
	return {
		subscribe(listener: () => void) {
			harness.listeners.add(listener);
			return () => harness.listeners.delete(listener);
		},
		getSnapshot: () => snapshot,
	};
}

// SDK doubles so tests do not construct CogniteClient.
vi.mock("@/utils/react", () => ({
	useSDK: () => ({ sdk: harness.sdk }),
}));

// Config hook double so the test does not load saved config.
vi.mock("./useConfig", () => ({
	useConfig: () => ({
		config: { model_space: "space" },
		setConfig: vi.fn(),
	}),
}));

// Service context double so the test controls CDF responses.
vi.mock("../contexts/ServiceContext", () => ({
	useServices: () => ({
		classifier: {},
		agents: {},
		config: {},
		evalSet: {},
	}),
}));

// Classification view-model double so classify and write-back are spies.
vi.mock("../viewmodels/ClassificationViewModel", () => ({
	ClassificationViewModel: class {
		canClassifyManual = true;
		isConnected = true;
		subscribe = store(harness.classification).subscribe;
		getSnapshot = store(harness.classification).getSnapshot;
		setWorkOrderText = harness.calls.setWorkOrderText;
		setSelectedAssetClass = harness.calls.setSelectedAssetClass;
		classify = harness.calls.classify;
		writeBackClassification = harness.calls.writeBack;
		clearResults = harness.calls.clearResults;
	},
}));

// Config-sync view-model double so CDF save, load, and reset are spies.
vi.mock("../viewmodels/ConfigSyncViewModel", () => ({
	ConfigSyncViewModel: class {
		subscribe = store(harness.syncState).subscribe;
		getSnapshot = store(harness.syncState).getSnapshot;
		setError = harness.calls.setError;
		syncToCdf = harness.calls.syncToCdf;
		loadFromCdf = harness.calls.loadFromCdf;
		resetConfig = harness.calls.resetConfig;
	},
}));

// Eval-set view-model double so add and download stay off the file API.
vi.mock("../viewmodels/EvalSetViewModel", () => ({
	EvalSetViewModel: class {
		subscribe = store(harness.evalState).subscribe;
		getSnapshot = () => harness.evalState;
		loadTestNames = harness.calls.loadTestNames;
		alreadyInEvalSet = harness.calls.alreadyInEvalSet;
		addResultToEvalSet = harness.calls.addResult;
		downloadEvalYaml = harness.calls.downloadEvalYaml;
	},
}));

// Fetch view-model double so lookup and recent-list calls are spies.
vi.mock("../viewmodels/WorkOrderFetchViewModel", () => ({
	WorkOrderFetchViewModel: class {
		subscribe = store(harness.fetchState).subscribe;
		getSnapshot = store(harness.fetchState).getSnapshot;
		setSelectedWorkOrder = harness.calls.setSelectedWorkOrder;
		setRecentLimit = harness.calls.setRecentLimit;
		setRecentAssetClasses = harness.calls.setRecentAssetClasses;
		setWorkOrderIdLookup = harness.calls.setWorkOrderIdLookup;
		fetchById = harness.calls.fetchById;
		fetchRecent = harness.calls.fetchRecent;
	},
}));

import { useClassification } from "./useClassification";
import { useConfigSync } from "./useConfigSync";
import { useEvalSet } from "./useEvalSet";
import { useWorkOrderFetch } from "./useWorkOrderFetch";

describe("hook adapters", () => {
	beforeEach(() => {
		harness.sdk = { project: "demo" };
		harness.evalState.evalTestNames = null;
		vi.clearAllMocks();
	});

	it("classifies and writes back when signed in, and no-ops when signed out", async () => {
		const signedIn = renderHook(() => useClassification());
		act(() => {
			signedIn.result.current.setWorkOrderText("pump");
			signedIn.result.current.setSelectedAssetClass("Pump");
		});
		await signedIn.result.current.classify("pump", "Pump");
		await signedIn.result.current.writeBackClassification("wo-1", "fm-1");
		expect(harness.calls.classify).toHaveBeenCalledWith("pump", "Pump");
		expect(harness.calls.writeBack).toHaveBeenCalledWith("wo-1", "fm-1");

		harness.sdk = null;
		const signedOut = renderHook(() => useClassification());
		await expect(
			signedOut.result.current.classify("x", "y")
		).resolves.toBeUndefined();
		await expect(
			signedOut.result.current.writeBackClassification("wo", "fm")
		).resolves.toEqual({
			success: false,
			error: "Not signed in. Sign in to save the classification to Cognite.",
		});
		expect(harness.calls.classify).toHaveBeenCalledTimes(1);

		signedIn.result.current.clearResults();
		expect(harness.calls.clearResults).toHaveBeenCalledOnce();
	});

	it("syncs, loads, and resets config, and reports when signed out", async () => {
		const signedIn = renderHook(() => useConfigSync());
		await signedIn.result.current.syncToCdf();
		await signedIn.result.current.loadFromCdf();
		await signedIn.result.current.resetConfig({} as never);
		expect(harness.calls.syncToCdf).toHaveBeenCalledOnce();
		expect(harness.calls.loadFromCdf).toHaveBeenCalledOnce();
		expect(harness.calls.resetConfig).toHaveBeenCalledOnce();

		harness.sdk = null;
		const signedOut = renderHook(() => useConfigSync());
		await signedOut.result.current.syncToCdf();
		await signedOut.result.current.loadFromCdf();
		expect(harness.calls.setError).toHaveBeenCalledWith(
			"Not signed in. Sign in to save config to Cognite."
		);
		expect(harness.calls.setError).toHaveBeenCalledWith(
			"Not signed in. Sign in to load config from Cognite."
		);
	});

	it("tracks eval-set membership and skips writes when signed out", async () => {
		const signedIn = renderHook(() => useEvalSet());
		expect(harness.calls.loadTestNames).toHaveBeenCalled();
		expect(signedIn.result.current.evalSetSize).toBeNull();
		expect(signedIn.result.current.alreadyInEvalSet(null)).toBe(false);

		harness.evalState = { evalTestNames: new Set(["WO-1"]) };
		act(() => harness.emit());
		expect(signedIn.result.current.evalSetSize).toBe(1);

		await signedIn.result.current.addResultToEvalSet(
			{ externalId: "WO-1" } as never,
			null,
			{} as never,
			"text"
		);
		await signedIn.result.current.downloadEvalYaml();
		expect(harness.calls.addResult).toHaveBeenCalled();
		expect(harness.calls.downloadEvalYaml).toHaveBeenCalled();

		harness.sdk = null;
		const signedOut = renderHook(() => useEvalSet());
		await expect(
			signedOut.result.current.addResultToEvalSet(
				{} as never,
				null,
				{} as never,
				""
			)
		).resolves.toEqual({ success: false, message: "Not authenticated" });
		await expect(
			signedOut.result.current.downloadEvalYaml()
		).resolves.toBeUndefined();
		expect(harness.calls.loadTestNames).toHaveBeenCalledTimes(1);
	});

	it("fetches work orders when signed in and skips fetch when signed out", async () => {
		const signedIn = renderHook(() => useWorkOrderFetch());
		act(() => {
			signedIn.result.current.setSelectedWorkOrder({
				externalId: "WO-1",
			} as never);
			signedIn.result.current.setRecentLimit(5);
			signedIn.result.current.setWorkOrderIdLookup("WO-1");
			signedIn.result.current.setRecentAssetClasses(["Pump"]);
			signedIn.result.current.setRecentAssetClasses((prev) => [
				...prev,
				"Valve",
			]);
		});
		await signedIn.result.current.fetchById();
		await signedIn.result.current.fetchRecent();
		expect(harness.calls.fetchById).toHaveBeenCalledOnce();
		expect(harness.calls.fetchRecent).toHaveBeenCalledOnce();
		expect(harness.calls.setRecentAssetClasses).toHaveBeenCalledWith(["Pump"]);

		harness.sdk = null;
		const signedOut = renderHook(() => useWorkOrderFetch());
		await expect(signedOut.result.current.fetchById()).resolves.toBeUndefined();
		await expect(
			signedOut.result.current.fetchRecent()
		).resolves.toBeUndefined();
		expect(harness.calls.fetchById).toHaveBeenCalledTimes(1);
	});
});
