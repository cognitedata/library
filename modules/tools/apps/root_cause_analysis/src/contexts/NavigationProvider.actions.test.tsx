import "fake-indexeddb/auto";

import { act, renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import { NavigationProvider } from "@/contexts/NavigationProvider";
import { useNavigation } from "@/hooks/useNavigation";
import { createEmptyParsedEvidence } from "@/services/dataRetrievalTypes";
import { buildInvestigationSessionKey } from "@/services/investigationSessionKey";
import {
	getSession,
	resetInvestigationDbForTests,
	upsertEvidenceLayer,
	upsertRcaLayer,
} from "@/services/investigationSessionStore";
import {
	buildNavigationSessionStorageKey,
	type PersistedNavigationSnapshot,
} from "@/services/navigationSessionStore";
import {
	commitCauseMapSnapshot,
	getCauseMapInspectionSnapshot,
	pushCauseMapLevel,
	resetCauseMap,
	restoreCauseMapSnapshots,
} from "@/stores/causeMapStore";
import { defined } from "@/test/defined";
import { instanceKey } from "@/utils/cdfDirectRef";
import { EMPTY_REMOVED_EVIDENCE } from "@/utils/curateEvidence";
import appJson from "../../app.json";

const asset = { space: "sp", externalId: "pump-001", name: "Pump A" };
const identity = {
	assetSpace: asset.space,
	assetExternalId: asset.externalId,
	problemDescription: "Leak",
};
const sessionKey = defined(buildInvestigationSessionKey(identity));
const doc = { space: "f", externalId: "doc-1", name: "Report" };
const docKey = instanceKey(doc);

function wrapper({ children }: { children: ReactNode }) {
	return <NavigationProvider>{children}</NavigationProvider>;
}

async function startFlow(problemDescription = "Leak") {
	const key = defined(
		buildInvestigationSessionKey({
			assetSpace: asset.space,
			assetExternalId: asset.externalId,
			problemDescription,
		})
	);
	const hook = renderHook(() => useNavigation(), { wrapper });
	act(() => {
		hook.result.current.startInvestigationFlow({
			startingPoint: { asset, problemDescription },
		});
	});
	await waitFor(() => expect(hook.result.current.activeSessionKey).toBe(key));
	return { ...hook, key };
}

describe("NavigationProvider actions", () => {
	beforeEach(() => {
		resetInvestigationDbForTests();
		resetCauseMap();
		sessionStorage.clear();
	});

	afterEach(() => {
		resetInvestigationDbForTests();
		resetCauseMap();
		sessionStorage.clear();
	});

	it("moves between pages and tracks the evidence and RCA entry modes", () => {
		const { result } = renderHook(() => useNavigation(), { wrapper });
		expect(result.current.currentPage).toBe("landing");

		act(() => result.current.navigate("incident"));
		expect(result.current.currentPage).toBe("incident");

		act(() => result.current.beginDataRetrieval("use-cached"));
		expect(result.current.currentPage).toBe("data-retrieval");
		expect(result.current.evidenceEntryMode).toBe("use-cached");
		act(() => result.current.clearEvidenceEntryMode());
		expect(result.current.evidenceEntryMode).toBeNull();

		act(() => result.current.beginRcaAnalysis("use-cached"));
		expect(result.current.currentPage).toBe("analysis-rca");
		expect(result.current.rcaEntryMode).toBe("use-cached");
		act(() => result.current.clearRcaEntryMode());
		expect(result.current.rcaEntryMode).toBeNull();
	});

	it("has nothing to load or fetch before an investigation starts", async () => {
		const { result } = renderHook(() => useNavigation(), { wrapper });

		expect(await result.current.fetchStoredSession()).toBeNull();
		expect(await result.current.loadEvidenceFromStore()).toBe(false);
		expect(await result.current.loadRcaFromStore()).toBe(false);
		await act(async () => {
			await result.current.clearEvidenceAndRcaLayers();
			await result.current.clearRcaLayerFromStore();
		});
	});

	it("stores evidence for the active session in memory and in IndexedDB, but only in memory for other sessions", async () => {
		const { result } = await startFlow();
		const evidence = { ...createEmptyParsedEvidence(), files: [doc] };

		act(() => {
			result.current.setInvestigationEvidence(sessionKey, evidence);
			result.current.setInvestigationEvidence("other-session", evidence);
		});

		expect(
			result.current.investigationEvidenceCache[sessionKey]?.files
		).toHaveLength(1);
		expect(
			result.current.investigationEvidenceCache["other-session"]?.files
		).toHaveLength(1);
		await waitFor(async () =>
			expect((await getSession(sessionKey))?.evidence?.data.files).toHaveLength(
				1
			)
		);
		expect(await getSession("other-session")).toBeNull();
	});

	it("removes and restores evidence items, ignoring no-ops", async () => {
		const { result } = await startFlow();
		act(() =>
			result.current.setInvestigationEvidence(sessionKey, {
				...createEmptyParsedEvidence(),
				files: [doc],
			})
		);

		act(() => {
			result.current.restoreEvidenceItems(sessionKey, [
				{ kind: "files", itemKey: docKey },
			]);
			result.current.removeEvidenceItems(sessionKey, []);
		});
		expect(result.current.isEvidenceRemoved(sessionKey, "files", docKey)).toBe(
			false
		);

		act(() =>
			result.current.removeEvidenceItems(sessionKey, [
				{ kind: "files", itemKey: docKey },
			])
		);
		expect(result.current.isEvidenceRemoved(sessionKey, "files", docKey)).toBe(
			true
		);
		await waitFor(async () =>
			expect((await getSession(sessionKey))?.evidence?.removed.files).toEqual([
				docKey,
			])
		);

		act(() => {
			result.current.removeEvidenceItems(sessionKey, [
				{ kind: "files", itemKey: docKey },
			]);
			result.current.restoreEvidenceItems(sessionKey, []);
			result.current.restoreEvidenceItems(sessionKey, [
				{ kind: "files", itemKey: "unknown" },
			]);
		});
		expect(result.current.removedFromEvidence[sessionKey]?.files).toEqual([
			docKey,
		]);

		act(() =>
			result.current.restoreEvidenceItems(sessionKey, [
				{ kind: "files", itemKey: docKey },
			])
		);
		expect(result.current.isEvidenceRemoved(sessionKey, "files", docKey)).toBe(
			false
		);
		expect(
			result.current.isEvidenceRemoved("no-such-session", "files", docKey)
		).toBe(false);
	});

	it("appends new evidence items once, restoring them if they were removed", async () => {
		const { result } = await startFlow();
		const relatedAsset = {
			space: "sp",
			externalId: "tag-1",
			name: "Tag",
			type: "asset" as const,
		};

		act(() =>
			result.current.appendInvestigationEvidenceItem(sessionKey, "files", doc)
		);
		expect(
			result.current.investigationEvidenceCache[sessionKey]
		).toBeUndefined();

		act(() =>
			result.current.setInvestigationEvidence(sessionKey, {
				...createEmptyParsedEvidence(),
				files: [doc],
			})
		);
		act(() =>
			result.current.removeEvidenceItems(sessionKey, [
				{ kind: "files", itemKey: docKey },
			])
		);
		act(() =>
			result.current.appendInvestigationEvidenceItem(sessionKey, "files", doc)
		);
		expect(
			result.current.investigationEvidenceCache[sessionKey]?.files
		).toHaveLength(1);
		expect(result.current.isEvidenceRemoved(sessionKey, "files", docKey)).toBe(
			false
		);

		const second = { space: "f", externalId: "doc-2", name: "Second" };
		act(() =>
			result.current.appendInvestigationEvidenceItem(
				sessionKey,
				"files",
				second
			)
		);
		expect(
			result.current.investigationEvidenceCache[sessionKey]?.files
		).toHaveLength(2);

		act(() => {
			result.current.appendInvestigationEvidenceItem(
				sessionKey,
				"assets",
				relatedAsset
			);
		});
		act(() => {
			result.current.appendInvestigationEvidenceItem(
				sessionKey,
				"assets",
				relatedAsset
			);
		});
		expect(
			result.current.investigationEvidenceCache[sessionKey]?.assets
		).toHaveLength(1);
	});

	it("caches the RCA text, persists it for the active session and clears it again", async () => {
		const { result } = await startFlow();
		act(() =>
			result.current.setInvestigationEvidence(sessionKey, {
				...createEmptyParsedEvidence(),
				files: [doc],
			})
		);

		act(() => result.current.cacheRCA("other-session", "elsewhere"));
		expect(result.current.rcaCache["other-session"]).toBe("elsewhere");
		expect(await getSession("other-session")).toBeNull();

		act(() => result.current.cacheRCA(sessionKey, "Root cause: seal wear"));
		await waitFor(async () =>
			expect((await getSession(sessionKey))?.rca?.text).toBe(
				"Root cause: seal wear"
			)
		);
		expect(await result.current.fetchStoredSession()).not.toBeNull();

		await act(async () => {
			await result.current.clearRcaLayerFromStore();
		});
		expect(result.current.rcaCache[sessionKey]).toBeUndefined();
		expect(await result.current.loadRcaFromStore()).toBe(false);

		await act(async () => {
			await result.current.clearEvidenceAndRcaLayers();
		});
		expect(
			result.current.investigationEvidenceCache[sessionKey]
		).toBeUndefined();
		expect(await result.current.loadEvidenceFromStore()).toBe(false);
	});

	it("resets the whole flow", async () => {
		const { result } = await startFlow();
		act(() => result.current.cacheRCA("other-session", "text"));

		act(() => result.current.resetFlow());

		expect(result.current.currentPage).toBe("landing");
		expect(result.current.activeFlow).toBeNull();
		expect(result.current.startingPoint).toBeNull();
		expect(result.current.rcaCache).toEqual({});
	});

	it("clears the previous session when the starting point changes to another problem", async () => {
		const { result } = await startFlow();
		act(() =>
			result.current.setInvestigationEvidence(sessionKey, {
				...createEmptyParsedEvidence(),
				files: [doc],
			})
		);
		await waitFor(async () =>
			expect(await getSession(sessionKey)).not.toBeNull()
		);

		await act(async () => {
			await result.current.updateStartingPoint({
				asset,
				problemDescription: "Different problem",
			});
		});

		expect(result.current.problemDescription).toBe("Different problem");
		expect(
			result.current.investigationEvidenceCache[sessionKey]
		).toBeUndefined();

		await act(async () => {
			await result.current.updateStartingPoint({
				asset,
				problemDescription: "Different problem",
			});
		});
		expect(result.current.problemDescription).toBe("Different problem");
	});

	it("loadEvidenceFromStore hydrates in-memory evidence cache", async () => {
		const input = {
			identity: {
				assetSpace: asset.space,
				assetExternalId: asset.externalId,
				problemDescription: "Leak detected",
			},
			assetName: asset.name,
		};
		const evidence = {
			...createEmptyParsedEvidence(),
			files: [doc],
		};
		await upsertEvidenceLayer(input, {
			data: evidence,
			removed: EMPTY_REMOVED_EVIDENCE,
		});

		const { result, key } = await startFlow("Leak detected");

		let loaded = false;
		await waitFor(async () => {
			loaded = await result.current.loadEvidenceFromStore();
			expect(loaded).toBe(true);
		});

		expect(result.current.investigationEvidenceCache[key]?.files).toHaveLength(
			1
		);
		const session = await getSession(key);
		expect(session?.evidence?.data.files[0]?.externalId).toBe("doc-1");
		expect(loaded).toBe(true);
	});

	it("cacheRCA and loadRcaFromStore round-trip cause map levels", async () => {
		const input = {
			identity: {
				assetSpace: asset.space,
				assetExternalId: asset.externalId,
				problemDescription: "Seal leak",
			},
			assetName: asset.name,
		};
		await upsertEvidenceLayer(input, {
			data: createEmptyParsedEvidence(),
			removed: EMPTY_REMOVED_EVIDENCE,
		});

		const { result, key } = await startFlow("Seal leak");

		const level = {
			name: "Equipment Class",
			selectedKey: "pump",
			evaluations: [
				{
					key: "pump",
					label: "Centrifugal pump",
					relevant: true,
					reason: "Asset type",
				},
			],
		};

		pushCauseMapLevel(level);
		commitCauseMapSnapshot(key);

		act(() => {
			result.current.cacheRCA(key, "# Saved RCA");
		});

		await waitFor(async () => {
			const session = await getSession(key);
			expect(session?.rca?.text).toBe("# Saved RCA");
			expect(session?.rca?.causeMapLevels).toHaveLength(1);
			expect(session?.rca?.causeMapLevels[0]?.evaluations[0]?.label).toBe(
				"Centrifugal pump"
			);
		});

		resetCauseMap();
		restoreCauseMapSnapshots({});
		expect(getCauseMapInspectionSnapshot(key)).toBeNull();

		await act(async () => {
			const loaded = await result.current.loadRcaFromStore();
			expect(loaded).toBe(true);
		});

		expect(getCauseMapInspectionSnapshot(key)).toEqual([level]);
		expect(result.current.rcaCache[key]).toBe("# Saved RCA");
	});

	it("clearEvidenceAndRcaLayers removes stored session layers", async () => {
		const input = {
			identity: {
				assetSpace: asset.space,
				assetExternalId: asset.externalId,
				problemDescription: "Overheat",
			},
			assetName: asset.name,
		};
		await upsertEvidenceLayer(input, {
			data: createEmptyParsedEvidence(),
			removed: EMPTY_REMOVED_EVIDENCE,
		});

		const { result, key } = await startFlow("Overheat");

		await waitFor(async () => {
			await result.current.clearEvidenceAndRcaLayers();
			const session = await getSession(key);
			expect(session).toBeNull();
		});
	});

	it("persists batch evidence removals for one session update", async () => {
		const evidence = {
			...createEmptyParsedEvidence(),
			files: [doc, { space: "f", externalId: "doc-2", name: "Checklist" }],
		};

		const { result, key } = await startFlow("Batch curation");

		act(() => {
			result.current.setInvestigationEvidence(key, evidence);
		});
		await waitFor(async () => {
			expect((await getSession(key))?.evidence?.data.files).toHaveLength(2);
		});

		act(() => {
			result.current.removeEvidenceItems(key, [
				{ kind: "files", itemKey: "f:doc-1" },
				{ kind: "files", itemKey: "f:doc-2" },
			]);
		});

		await waitFor(async () => {
			expect((await getSession(key))?.evidence?.removed.files).toEqual([
				"f:doc-1",
				"f:doc-2",
			]);
		});
	});

	it("hydrates evidence and RCA caches when restored page is report-generation (C06)", async () => {
		const navStorageKey = defined(
			buildNavigationSessionStorageKey(
				"test-project",
				(appJson as { externalId?: string }).externalId
			)
		);
		const input = {
			identity,
			assetName: asset.name,
		};
		await upsertEvidenceLayer(input, {
			data: { ...createEmptyParsedEvidence(), files: [doc] },
			removed: EMPTY_REMOVED_EVIDENCE,
		});
		await upsertRcaLayer(input, {
			text: "Stored RCA",
			causeMapLevels: [],
		});

		const snapshot: PersistedNavigationSnapshot = {
			schemaVersion: 2,
			savedAt: new Date().toISOString(),
			currentPage: "report-generation",
			activeFlow: "investigation",
			startingPoint: { asset, problemDescription: "Leak" },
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
		const { result } = await startFlow();
		await new Promise((resolve) => setTimeout(resolve, 400));
		expect(sessionStorage.getItem(navStorageKey)).not.toBeNull();

		act(() => {
			result.current.resetFlow();
		});
		await new Promise((resolve) => setTimeout(resolve, 500));

		expect(sessionStorage.getItem(navStorageKey)).toBeNull();
	});

	it("clears IndexedDB session layers on resetFlow (C13)", async () => {
		const { result, key } = await startFlow();
		act(() => {
			result.current.setInvestigationEvidence(key, {
				...createEmptyParsedEvidence(),
				files: [doc],
			});
		});
		await waitFor(async () => {
			expect(await getSession(key)).not.toBeNull();
		});

		act(() => {
			result.current.resetFlow();
		});

		await waitFor(async () => {
			expect(await getSession(key)).toBeNull();
		});
	});
});
