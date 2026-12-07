import { act, renderHook } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

// useNavigationPersistenceActions calls IndexedDB store helpers directly.
vi.mock("@/services/investigationSessionStore", () => ({
	clearEvidenceAndRcaLayers: vi.fn(async () => undefined),
	deleteRcaLayer: vi.fn(async () => undefined),
	getSession: vi.fn(async () => null),
	touchSession: vi.fn(async () => undefined),
	upsertEvidenceLayer: vi.fn(async () => undefined),
	upsertRcaLayer: vi.fn(async () => undefined),
}));

import { useNavigationPersistenceActions } from "@/contexts/useNavigationPersistenceActions";
import type { ParsedEvidence } from "@/services/dataRetrievalTypes";
import { buildSessionInput } from "@/services/investigationNavigation";
import {
	clearEvidenceAndRcaLayers,
	deleteRcaLayer,
	getSession,
	type InvestigationSessionRecord,
	touchSession,
	upsertEvidenceLayer,
	upsertRcaLayer,
} from "@/services/investigationSessionStore";
import type { StartingPointData } from "@/types/startingPoint";
import { EMPTY_REMOVED_EVIDENCE } from "@/utils/curateEvidence";

const STARTING_POINT: StartingPointData = {
	asset: { space: "sp_assets", externalId: "pump-101", name: "Pump 101" },
	problemDescription: "Bearing overheating",
};

const SESSION_INPUT = buildSessionInput(STARTING_POINT);
const SESSION_KEY = "sp_assets:pump-101";

const SAMPLE_EVIDENCE: ParsedEvidence = {
	assets: [
		{
			space: "sp_assets",
			externalId: "pump-101",
			name: "Pump 101",
			type: "asset",
		},
	],
	timeSeries: [],
	files: [],
	workOrders: [],
	notifications: [],
};

describe("useNavigationPersistenceActions", () => {
	beforeEach(() => {
		vi.clearAllMocks();
	});

	it("persists evidence layer only when sessionKey matches activeSessionKey", async () => {
		const dispatch = vi.fn();
		const evidenceRef = { current: { [SESSION_KEY]: SAMPLE_EVIDENCE } };

		const { result } = renderHook(() =>
			useNavigationPersistenceActions({
				activeSessionKey: SESSION_KEY,
				sessionInput: SESSION_INPUT,
				investigationEvidenceCacheRef: evidenceRef,
				removedFromEvidenceRef: { current: {} },
				dispatch,
			})
		);

		await act(async () => {
			await result.current.persistEvidenceLayer(
				"other-key",
				SAMPLE_EVIDENCE,
				EMPTY_REMOVED_EVIDENCE
			);
		});
		expect(upsertEvidenceLayer).not.toHaveBeenCalled();

		await act(async () => {
			await result.current.persistEvidenceLayer(
				SESSION_KEY,
				SAMPLE_EVIDENCE,
				EMPTY_REMOVED_EVIDENCE
			);
		});
		expect(upsertEvidenceLayer).toHaveBeenCalledWith(SESSION_INPUT, {
			data: SAMPLE_EVIDENCE,
			removed: EMPTY_REMOVED_EVIDENCE,
		});
	});

	it("loads evidence from store and dispatches hydrated state", async () => {
		const dispatch = vi.fn();
		const record: InvestigationSessionRecord = {
			schemaVersion: 2,
			key: SESSION_KEY,
			meta: {
				assetSpace: STARTING_POINT.asset.space,
				assetExternalId: STARTING_POINT.asset.externalId,
				assetName: STARTING_POINT.asset.name,
				problemDescription: STARTING_POINT.problemDescription,
				savedAt: "2026-12-07T00:00:00.000Z",
				lastAccessedAt: "2026-12-07T00:00:00.000Z",
			},
			evidence: {
				data: SAMPLE_EVIDENCE,
				removed: EMPTY_REMOVED_EVIDENCE,
				completedAt: "2026-12-07T00:00:00.000Z",
			},
		};
		vi.mocked(getSession).mockResolvedValueOnce(record);

		const { result } = renderHook(() =>
			useNavigationPersistenceActions({
				activeSessionKey: SESSION_KEY,
				sessionInput: SESSION_INPUT,
				investigationEvidenceCacheRef: { current: {} },
				removedFromEvidenceRef: { current: {} },
				dispatch,
			})
		);

		let loaded = false;
		await act(async () => {
			loaded = await result.current.loadEvidenceFromStore();
		});

		expect(loaded).toBe(true);
		expect(touchSession).toHaveBeenCalledWith(SESSION_KEY);
		expect(dispatch).toHaveBeenCalledWith(
			expect.objectContaining({ type: "setStartingPoint" })
		);
		expect(dispatch).toHaveBeenCalledWith(
			expect.objectContaining({
				type: "setInvestigationEvidence",
				sessionKey: SESSION_KEY,
			})
		);
		expect(dispatch).toHaveBeenCalledWith(
			expect.objectContaining({
				type: "setRemovedEvidence",
				sessionKey: SESSION_KEY,
			})
		);
	});

	it("persists RCA layer and clears RCA / session layers", async () => {
		const dispatch = vi.fn();

		const { result } = renderHook(() =>
			useNavigationPersistenceActions({
				activeSessionKey: SESSION_KEY,
				sessionInput: SESSION_INPUT,
				investigationEvidenceCacheRef: { current: {} },
				removedFromEvidenceRef: { current: {} },
				dispatch,
			})
		);

		await act(async () => {
			await result.current.persistRcaLayer(SESSION_KEY, "RCA findings");
		});
		expect(upsertRcaLayer).toHaveBeenCalledWith(SESSION_INPUT, {
			text: "RCA findings",
			causeMapLevels: [],
		});

		await act(async () => {
			await result.current.clearRcaLayerFromStore();
		});
		expect(dispatch).toHaveBeenCalledWith({
			type: "clearRcaLayer",
			sessionKey: SESSION_KEY,
		});
		expect(deleteRcaLayer).toHaveBeenCalledWith(SESSION_KEY);

		await act(async () => {
			await result.current.clearEvidenceAndRcaLayersFromStore();
		});
		expect(dispatch).toHaveBeenCalledWith({
			type: "clearSessionLayers",
			sessionKey: SESSION_KEY,
		});
		expect(clearEvidenceAndRcaLayers).toHaveBeenCalledWith(SESSION_KEY);
	});
});
