import { describe, expect, it } from "vitest";

import {
	computeEvidenceAfterAppend,
	computeRemovedEvidenceAfterRemove,
	computeRemovedEvidenceAfterRestore,
	INITIAL_NAVIGATION_STATE,
	navigationReducer,
	shouldAutoHydrateSnapshot,
} from "@/contexts/navigationReducer";
import type { ParsedEvidence } from "@/services/dataRetrievalTypes";
import type { PersistedNavigationSnapshot } from "@/services/navigationSessionStore";
import type { StartingPointData } from "@/types/startingPoint";
import { instanceKey } from "@/utils/cdfDirectRef";
import { EMPTY_REMOVED_EVIDENCE } from "@/utils/curateEvidence";

const STARTING_POINT: StartingPointData = {
	asset: { space: "sp_assets", externalId: "pump-101", name: "Pump 101" },
	problemDescription: "Bearing overheating",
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

describe("navigationReducer", () => {
	it("updates currentPage on navigate", () => {
		const next = navigationReducer(INITIAL_NAVIGATION_STATE, {
			type: "navigate",
			page: "equipment-overview",
		});
		expect(next.currentPage).toBe("equipment-overview");
	});

	it("starts an investigation flow and clears entry modes", () => {
		const seeded = {
			...INITIAL_NAVIGATION_STATE,
			evidenceEntryMode: "run-fresh" as const,
			rcaEntryMode: "use-cached" as const,
		};
		const next = navigationReducer(seeded, {
			type: "startInvestigationFlow",
			startingPoint: STARTING_POINT,
		});
		expect(next.startingPoint).toEqual(STARTING_POINT);
		expect(next.activeFlow).toBe("investigation");
		expect(next.currentPage).toBe("equipment-overview");
		expect(next.evidenceEntryMode).toBeNull();
		expect(next.rcaEntryMode).toBeNull();
	});

	it("sets and clears evidence and RCA entry modes", () => {
		const afterData = navigationReducer(INITIAL_NAVIGATION_STATE, {
			type: "beginDataRetrieval",
			mode: "use-cached",
		});
		expect(afterData.evidenceEntryMode).toBe("use-cached");
		expect(afterData.currentPage).toBe("data-retrieval");

		const clearedData = navigationReducer(afterData, {
			type: "clearEvidenceEntryMode",
		});
		expect(clearedData.evidenceEntryMode).toBeNull();

		const afterRca = navigationReducer(clearedData, {
			type: "beginRcaAnalysis",
			mode: "run-fresh",
		});
		expect(afterRca.rcaEntryMode).toBe("run-fresh");
		expect(afterRca.currentPage).toBe("analysis-rca");

		const clearedRca = navigationReducer(afterRca, {
			type: "clearRcaEntryMode",
		});
		expect(clearedRca.rcaEntryMode).toBeNull();
	});

	it("applies persisted snapshot and maps landing to incident", () => {
		const snapshot: PersistedNavigationSnapshot = {
			schemaVersion: 2,
			savedAt: "2026-12-07T00:00:00.000Z",
			currentPage: "landing",
			activeFlow: "investigation",
			startingPoint: STARTING_POINT,
		};
		const next = navigationReducer(INITIAL_NAVIGATION_STATE, {
			type: "applyPersistedSnapshot",
			snapshot,
		});
		expect(next.currentPage).toBe("incident");
		expect(next.activeFlow).toBe("investigation");
		expect(next.startingPoint).toEqual(STARTING_POINT);
		expect(next.evidenceEntryMode).toBeNull();
		expect(next.rcaEntryMode).toBeNull();
	});

	it("caches and clears session layers and RCA layer", () => {
		const key = "session-1";
		let state = navigationReducer(INITIAL_NAVIGATION_STATE, {
			type: "setInvestigationEvidence",
			sessionKey: key,
			evidence: SAMPLE_EVIDENCE,
		});
		state = navigationReducer(state, {
			type: "setRemovedEvidence",
			sessionKey: key,
			removed: {
				...EMPTY_REMOVED_EVIDENCE,
				timeSeries: [instanceKey({ space: "sp_ts", externalId: "ts-temp" })],
			},
		});
		state = navigationReducer(state, {
			type: "cacheRca",
			sessionKey: key,
			text: "Root cause text",
		});

		expect(state.investigationEvidenceCache[key]).toEqual(SAMPLE_EVIDENCE);
		expect(state.rcaCache[key]).toBe("Root cause text");

		const afterClearRca = navigationReducer(state, {
			type: "clearRcaLayer",
			sessionKey: key,
		});
		expect(afterClearRca.rcaCache[key]).toBeUndefined();
		expect(afterClearRca.investigationEvidenceCache[key]).toEqual(
			SAMPLE_EVIDENCE
		);

		const afterClearAll = navigationReducer(state, {
			type: "clearSessionLayers",
			sessionKey: key,
		});
		expect(afterClearAll.investigationEvidenceCache[key]).toBeUndefined();
		expect(afterClearAll.removedFromEvidence[key]).toBeUndefined();
		expect(afterClearAll.rcaCache[key]).toBeUndefined();
	});

	it("resets all state back to INITIAL_NAVIGATION_STATE", () => {
		const dirty = navigationReducer(INITIAL_NAVIGATION_STATE, {
			type: "startInvestigationFlow",
			startingPoint: STARTING_POINT,
		});
		const reset = navigationReducer(dirty, { type: "resetFlow" });
		expect(reset).toEqual(INITIAL_NAVIGATION_STATE);
	});
});

describe("evidence transition helpers", () => {
	it("computes removed evidence additions and returns null when unchanged", () => {
		const key = instanceKey({ space: "sp_ts", externalId: "ts-temp" });
		const first = computeRemovedEvidenceAfterRemove(EMPTY_REMOVED_EVIDENCE, [
			{ kind: "timeSeries", itemKey: key },
		]);
		expect(first?.timeSeries).toEqual([key]);

		const duplicate = computeRemovedEvidenceAfterRemove(
			first ?? EMPTY_REMOVED_EVIDENCE,
			[{ kind: "timeSeries", itemKey: key }]
		);
		expect(duplicate).toBeNull();
	});

	it("computes removed evidence restorations and returns null when unchanged", () => {
		const key = instanceKey({ space: "sp_ts", externalId: "ts-temp" });
		expect(
			computeRemovedEvidenceAfterRestore(undefined, [
				{ kind: "timeSeries", itemKey: key },
			])
		).toBeNull();

		const current = { ...EMPTY_REMOVED_EVIDENCE, timeSeries: [key] };
		const restored = computeRemovedEvidenceAfterRestore(current, [
			{ kind: "timeSeries", itemKey: key },
		]);
		expect(restored?.timeSeries).toEqual([]);
	});

	it("appends non-duplicate evidence items for assets and instance refs", () => {
		const appendedAsset = computeEvidenceAfterAppend(
			SAMPLE_EVIDENCE,
			"assets",
			{
				space: "sp_assets",
				externalId: "valve-202",
				name: "Valve 202",
				type: "asset",
			}
		);
		expect(appendedAsset?.assets).toHaveLength(2);

		const duplicateAsset = computeEvidenceAfterAppend(
			SAMPLE_EVIDENCE,
			"assets",
			{
				space: "sp_assets",
				externalId: "pump-101",
				name: "Pump 101",
				type: "asset",
			}
		);
		expect(duplicateAsset).toBeNull();

		const appendedFile = computeEvidenceAfterAppend(SAMPLE_EVIDENCE, "files", {
			space: "sp_files",
			externalId: "file-1",
		});
		expect(appendedFile?.files).toEqual([
			{ space: "sp_files", externalId: "file-1" },
		]);
	});

	it("detects snapshots that should auto-hydrate from IndexedDB", () => {
		expect(
			shouldAutoHydrateSnapshot({
				schemaVersion: 2,
				savedAt: "2026-12-07T00:00:00.000Z",
				currentPage: "data-retrieval",
				activeFlow: "investigation",
				startingPoint: STARTING_POINT,
			})
		).toBe(true);
		expect(
			shouldAutoHydrateSnapshot({
				schemaVersion: 2,
				savedAt: "2026-12-07T00:00:00.000Z",
				currentPage: "equipment-overview",
				activeFlow: "investigation",
				startingPoint: STARTING_POINT,
			})
		).toBe(false);
	});
});
