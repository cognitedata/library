import { renderHook } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { createEmptyParsedEvidence } from "@/services/dataRetrievalTypes";
import { createMockNavigation } from "@/test/createMockNavigation";
import {
	CuratedSessionEvidenceContext,
	type CuratedSessionEvidenceContextType,
	useCuratedSessionEvidence,
} from "./useCuratedSessionEvidence";

describe(useCuratedSessionEvidence.name, () => {
	let mockDeps: CuratedSessionEvidenceContextType;
	let wrapper: ComponentType<{ children: ReactNode }>;

	beforeEach(() => {
		const rawEvidence = {
			...createEmptyParsedEvidence(),
			files: [
				{ space: "sp", externalId: "file-1", name: "Manual" },
				{ space: "sp", externalId: "file-2", name: "Removed Manual" },
			],
			assets: [
				{
					space: "sp",
					externalId: "asset-2",
					name: "Related Valve",
					type: "equipment" as const,
				},
			],
		};

		const navValue = createMockNavigation({
			selectedAsset: { space: "sp", externalId: "asset-1", name: "Main Pump" },
			investigationEvidenceCache: { "session-1": rawEvidence },
			removedFromEvidence: {
				"session-1": {
					files: ["sp:file-2"],
					timeSeries: [],
					workOrders: [],
					notifications: [],
					assets: [],
				},
			},
		});

		mockDeps = {
			useNavigation: vi.fn(() => navValue),
			useInvestigationSessionKey: vi.fn(() => "session-1"),
		};

		wrapper = ({ children }) => (
			<CuratedSessionEvidenceContext.Provider value={mockDeps}>
				{children}
			</CuratedSessionEvidenceContext.Provider>
		);
	});

	it("returns curated evidence, sourceRefInstances and relatedAssets for a session key", () => {
		const { result } = renderHook(() => useCuratedSessionEvidence(), {
			wrapper,
		});

		expect(result.current.sessionKey).toBe("session-1");
		expect(result.current.curatedEvidence?.files).toHaveLength(1);
		expect(result.current.curatedEvidence?.files[0]?.externalId).toBe("file-1");
		expect(result.current.sourceRefInstances.files).toHaveLength(1);
		expect(result.current.sourceRefInstances.files?.[0]?.externalId).toBe(
			"file-1"
		);
		expect(
			result.current.relatedAssets.some((a) => a.externalId === "asset-2")
		).toBe(true);
	});
});
