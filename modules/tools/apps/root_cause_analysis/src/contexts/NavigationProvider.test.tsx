import { act, renderHook, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

// NavigationProvider uses useNavigationSessionPersistence which reads project from useCogniteSdk.
vi.mock("@cognite/app-sdk/react", () => ({
	useCogniteSdk: vi.fn(() => ({ project: "test-project" })),
}));

// NavigationProvider persists evidence and RCA layers to IndexedDB via investigationSessionStore.
vi.mock("@/services/investigationSessionStore", () => ({
	clearEvidenceAndRcaLayers: vi.fn(async () => undefined),
	deleteRcaLayer: vi.fn(async () => undefined),
	getSession: vi.fn(async () => null),
	touchSession: vi.fn(async () => undefined),
	upsertEvidenceLayer: vi.fn(async () => undefined),
	upsertRcaLayer: vi.fn(async () => undefined),
}));

import { NavigationProvider } from "@/contexts/NavigationProvider";
import { useNavigation } from "@/hooks/useNavigation";
import type { ParsedEvidence } from "@/services/dataRetrievalTypes";
import { buildInvestigationSessionKey } from "@/services/investigationSessionKey";
import {
	clearEvidenceAndRcaLayers,
	deleteRcaLayer,
	getSession,
	type InvestigationSessionRecord,
	touchSession,
	upsertEvidenceLayer,
	upsertRcaLayer,
} from "@/services/investigationSessionStore";
import {
	buildNavigationSessionStorageKey,
	type PersistedNavigationSnapshot,
} from "@/services/navigationSessionStore";
import { defined } from "@/test/defined";
import type { StartingPointData } from "@/types/startingPoint";
import { EMPTY_REMOVED_EVIDENCE } from "@/utils/curateEvidence";
import { evidenceItemKey } from "@/utils/evidenceItemKey";
import appJson from "../../app.json";

const STARTING_POINT: StartingPointData = {
	asset: { space: "sp_assets", externalId: "pump-101", name: "Pump 101" },
	problemDescription: "Bearing overheating",
};

const SECOND_STARTING_POINT: StartingPointData = {
	asset: { space: "sp_assets", externalId: "valve-202", name: "Valve 202" },
	problemDescription: "Pressure drop",
};

const SAMPLE_EVIDENCE: ParsedEvidence = {
	assets: [
		{
			space: "sp_assets",
			externalId: "pump-101",
			name: "Pump 101",
			type: "asset",
		},
	],
	timeSeries: [{ space: "sp_ts", externalId: "ts-temp" }],
	files: [],
	workOrders: [],
	notifications: [],
};

describe("NavigationProvider", () => {
	const wrapper: ComponentType<{ children: ReactNode }> = ({ children }) => (
		<NavigationProvider>{children}</NavigationProvider>
	);

	beforeEach(() => {
		vi.clearAllMocks();
		sessionStorage.clear();
	});

	it("initializes with landing defaults and empty caches", () => {
		const { result } = renderHook(() => useNavigation(), { wrapper });

		expect(result.current.currentPage).toBe("landing");
		expect(result.current.activeFlow).toBeNull();
		expect(result.current.startingPoint).toBeNull();
		expect(result.current.selectedAsset).toBeNull();
		expect(result.current.problemDescription).toBe("");
		expect(result.current.activeSessionKey).toBeNull();
		expect(result.current.investigationEvidenceCache).toEqual({});
		expect(result.current.rcaCache).toEqual({});
	});

	it("starts an investigation flow and derives session metadata", () => {
		const { result } = renderHook(() => useNavigation(), { wrapper });

		act(() => {
			result.current.startInvestigationFlow({ startingPoint: STARTING_POINT });
		});

		expect(result.current.currentPage).toBe("equipment-overview");
		expect(result.current.activeFlow).toBe("investigation");
		expect(result.current.selectedAsset).toEqual(STARTING_POINT.asset);
		expect(result.current.problemDescription).toBe("Bearing overheating");
		expect(result.current.activeSessionKey).not.toBeNull();
		expect(result.current.sessionInput).not.toBeNull();
	});

	it("manages navigation and entry modes for data retrieval and RCA", () => {
		const { result } = renderHook(() => useNavigation(), { wrapper });

		act(() => {
			result.current.navigate("incident");
		});
		expect(result.current.currentPage).toBe("incident");

		act(() => {
			result.current.beginDataRetrieval("run-fresh");
		});
		expect(result.current.currentPage).toBe("data-retrieval");
		expect(result.current.evidenceEntryMode).toBe("run-fresh");

		act(() => {
			result.current.clearEvidenceEntryMode();
		});
		expect(result.current.evidenceEntryMode).toBeNull();

		act(() => {
			result.current.beginRcaAnalysis("use-cached");
		});
		expect(result.current.currentPage).toBe("analysis-rca");
		expect(result.current.rcaEntryMode).toBe("use-cached");

		act(() => {
			result.current.clearRcaEntryMode();
		});
		expect(result.current.rcaEntryMode).toBeNull();
	});

	it("caches, curates, appends, and persists investigation evidence", async () => {
		const { result } = renderHook(() => useNavigation(), { wrapper });

		act(() => {
			result.current.startInvestigationFlow({ startingPoint: STARTING_POINT });
		});
		const sessionKey = result.current.activeSessionKey ?? "";

		act(() => {
			result.current.setInvestigationEvidence(sessionKey, SAMPLE_EVIDENCE);
		});

		expect(result.current.investigationEvidenceCache[sessionKey]).toEqual(
			SAMPLE_EVIDENCE
		);
		await waitFor(() => {
			expect(upsertEvidenceLayer).toHaveBeenCalled();
		});

		const tsKey = evidenceItemKey("sp_ts", "ts-temp");
		act(() => {
			result.current.removeEvidenceItems(sessionKey, [
				{ kind: "timeSeries", itemKey: tsKey },
			]);
		});
		expect(
			result.current.isEvidenceRemoved(sessionKey, "timeSeries", tsKey)
		).toBe(true);

		act(() => {
			result.current.restoreEvidenceItems(sessionKey, [
				{ kind: "timeSeries", itemKey: tsKey },
			]);
		});
		expect(
			result.current.isEvidenceRemoved(sessionKey, "timeSeries", tsKey)
		).toBe(false);

		act(() => {
			result.current.appendInvestigationEvidenceItem(sessionKey, "files", {
				space: "sp_files",
				externalId: "manual-1",
			});
			// Duplicate append should be ignored.
			result.current.appendInvestigationEvidenceItem(sessionKey, "files", {
				space: "sp_files",
				externalId: "manual-1",
			});
		});
		expect(
			result.current.investigationEvidenceCache[sessionKey]?.files
		).toEqual([{ space: "sp_files", externalId: "manual-1" }]);
	});

	it("caches and persists RCA text", async () => {
		const { result } = renderHook(() => useNavigation(), { wrapper });

		act(() => {
			result.current.startInvestigationFlow({ startingPoint: STARTING_POINT });
		});
		const sessionKey = result.current.activeSessionKey ?? "";

		act(() => {
			result.current.cacheRCA(sessionKey, "Root cause: lubrication failure");
		});

		expect(result.current.rcaCache[sessionKey]).toBe(
			"Root cause: lubrication failure"
		);
		await waitFor(() => {
			expect(upsertRcaLayer).toHaveBeenCalled();
		});
	});

	it("loads evidence and RCA from store and clears layers", async () => {
		const { result } = renderHook(() => useNavigation(), { wrapper });

		act(() => {
			result.current.startInvestigationFlow({ startingPoint: STARTING_POINT });
		});
		const sessionKey = result.current.activeSessionKey ?? "";

		const storedRecord: InvestigationSessionRecord = {
			schemaVersion: 2,
			key: sessionKey,
			meta: {
				assetSpace: STARTING_POINT.asset.space,
				assetExternalId: STARTING_POINT.asset.externalId,
				assetName: STARTING_POINT.asset.name,
				problemDescription: STARTING_POINT.problemDescription,
				savedAt: "2026-01-01T00:00:00.000Z",
				lastAccessedAt: "2026-01-01T00:00:00.000Z",
			},
			evidence: {
				data: SAMPLE_EVIDENCE,
				removed: EMPTY_REMOVED_EVIDENCE,
				completedAt: "2026-01-01T00:00:00.000Z",
			},
			rca: {
				text: "Persisted RCA",
				causeMapLevels: [],
				completedAt: "2026-01-01T00:00:00.000Z",
			},
		};
		vi.mocked(getSession).mockResolvedValue(storedRecord);

		let loadedEvidence = false;
		let loadedRca = false;
		await act(async () => {
			loadedEvidence = await result.current.loadEvidenceFromStore();
			loadedRca = await result.current.loadRcaFromStore();
		});

		expect(loadedEvidence).toBe(true);
		expect(loadedRca).toBe(true);
		expect(result.current.rcaCache[sessionKey]).toBe("Persisted RCA");
		expect(touchSession).toHaveBeenCalledWith(sessionKey);

		await act(async () => {
			await result.current.clearRcaLayerFromStore();
		});
		expect(result.current.rcaCache[sessionKey]).toBeUndefined();
		expect(deleteRcaLayer).toHaveBeenCalledWith(sessionKey);

		await act(async () => {
			await result.current.clearEvidenceAndRcaLayers();
		});
		expect(
			result.current.investigationEvidenceCache[sessionKey]
		).toBeUndefined();
		expect(clearEvidenceAndRcaLayers).toHaveBeenCalledWith(sessionKey);
	});

	it("clears previous session layers when updateStartingPoint changes session key", async () => {
		const { result } = renderHook(() => useNavigation(), { wrapper });

		act(() => {
			result.current.startInvestigationFlow({ startingPoint: STARTING_POINT });
		});
		const previousKey = result.current.activeSessionKey ?? "";

		await act(async () => {
			await result.current.updateStartingPoint(SECOND_STARTING_POINT);
		});

		expect(clearEvidenceAndRcaLayers).toHaveBeenCalledWith(previousKey);
		expect(result.current.selectedAsset).toEqual(SECOND_STARTING_POINT.asset);
	});

	it("resets all navigation state on resetFlow", () => {
		const { result } = renderHook(() => useNavigation(), { wrapper });

		act(() => {
			result.current.startInvestigationFlow({ startingPoint: STARTING_POINT });
			result.current.resetFlow();
		});

		expect(result.current.currentPage).toBe("landing");
		expect(result.current.activeFlow).toBeNull();
		expect(result.current.startingPoint).toBeNull();
		expect(result.current.investigationEvidenceCache).toEqual({});
		expect(result.current.rcaCache).toEqual({});
	});

	it("throws when useNavigation is used outside NavigationProvider", () => {
		expect(() => renderHook(() => useNavigation())).toThrow(
			"useNavigation must be used within NavigationProvider"
		);
	});

	it("hydrates evidence and RCA caches when restored page is report-generation (C06)", async () => {
		const navStorageKey = defined(
			buildNavigationSessionStorageKey(
				"test-project",
				(appJson as { externalId?: string }).externalId
			)
		);
		const sessionKey = defined(
			buildInvestigationSessionKey({
				assetSpace: STARTING_POINT.asset.space,
				assetExternalId: STARTING_POINT.asset.externalId,
				problemDescription: STARTING_POINT.problemDescription,
			})
		);
		const storedRecord: InvestigationSessionRecord = {
			schemaVersion: 2,
			key: sessionKey,
			meta: {
				assetSpace: STARTING_POINT.asset.space,
				assetExternalId: STARTING_POINT.asset.externalId,
				assetName: STARTING_POINT.asset.name,
				problemDescription: STARTING_POINT.problemDescription,
				savedAt: "2026-01-01T00:00:00.000Z",
				lastAccessedAt: "2026-01-01T00:00:00.000Z",
			},
			evidence: {
				data: {
					...SAMPLE_EVIDENCE,
					files: [{ space: "f", externalId: "d1", name: "Doc" }],
				},
				removed: EMPTY_REMOVED_EVIDENCE,
				completedAt: "2026-01-01T00:00:00.000Z",
			},
			rca: {
				text: "Stored RCA",
				causeMapLevels: [],
				completedAt: "2026-01-01T00:00:00.000Z",
			},
		};
		vi.mocked(getSession).mockResolvedValue(storedRecord);

		const snapshot: PersistedNavigationSnapshot = {
			schemaVersion: 2,
			savedAt: new Date().toISOString(),
			currentPage: "report-generation",
			activeFlow: "investigation",
			startingPoint: STARTING_POINT,
		};
		sessionStorage.setItem(navStorageKey, JSON.stringify(snapshot));

		const { result } = renderHook(() => useNavigation(), { wrapper });
		await waitFor(() =>
			expect(result.current.activeSessionKey).toBe(sessionKey)
		);

		await waitFor(() => {
			expect(result.current.rcaCache[sessionKey]).toBe("Stored RCA");
		});
		expect(result.current.currentPage).toBe("report-generation");
		expect(
			result.current.investigationEvidenceCache[sessionKey]?.files.length
		).toBe(1);
	});

	it("clears sessionStorage without rewriting a landing snapshot on resetFlow (C09)", async () => {
		const navStorageKey = defined(
			buildNavigationSessionStorageKey(
				"test-project",
				(appJson as { externalId?: string }).externalId
			)
		);
		const { result } = renderHook(() => useNavigation(), { wrapper });

		act(() => {
			result.current.startInvestigationFlow({ startingPoint: STARTING_POINT });
		});
		await new Promise((resolve) => setTimeout(resolve, 400));
		expect(sessionStorage.getItem(navStorageKey)).not.toBeNull();

		act(() => {
			result.current.resetFlow();
		});
		await new Promise((resolve) => setTimeout(resolve, 500));

		expect(sessionStorage.getItem(navStorageKey)).toBeNull();
	});

	it("clears IndexedDB session layers on resetFlow (C13)", async () => {
		const { result } = renderHook(() => useNavigation(), { wrapper });

		act(() => {
			result.current.startInvestigationFlow({ startingPoint: STARTING_POINT });
		});
		const sessionKey = defined(result.current.activeSessionKey);
		act(() => {
			result.current.setInvestigationEvidence(sessionKey, SAMPLE_EVIDENCE);
		});

		act(() => {
			result.current.resetFlow();
		});

		await waitFor(() => {
			expect(clearEvidenceAndRcaLayers).toHaveBeenCalledWith(sessionKey);
		});
	});
});
