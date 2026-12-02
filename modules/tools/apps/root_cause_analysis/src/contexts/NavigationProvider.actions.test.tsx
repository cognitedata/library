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
} from "@/services/investigationSessionStore";
import { resetCauseMap } from "@/stores/causeMapStore";
import { defined } from "@/test/defined";
import { evidenceItemKey } from "@/utils/evidenceItemKey";

const asset = { space: "sp", externalId: "pump-001", name: "Pump A" };
const identity = {
	assetSpace: asset.space,
	assetExternalId: asset.externalId,
	problemDescription: "Leak",
};
const sessionKey = defined(buildInvestigationSessionKey(identity));
const doc = { space: "f", externalId: "doc-1", name: "Report" };
const docKey = evidenceItemKey(doc.space, doc.externalId);

function wrapper({ children }: { children: ReactNode }) {
	return <NavigationProvider>{children}</NavigationProvider>;
}

async function startFlow() {
	const hook = renderHook(() => useNavigation(), { wrapper });
	act(() => {
		hook.result.current.startInvestigationFlow({
			startingPoint: { asset, problemDescription: "Leak" },
		});
	});
	await waitFor(() =>
		expect(hook.result.current.activeSessionKey).toBe(sessionKey)
	);
	return hook;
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
});
