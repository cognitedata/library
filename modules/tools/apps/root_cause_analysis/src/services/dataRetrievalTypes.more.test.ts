import { describe, expect, it } from "vitest";

import {
	buildEvidencePreviewTarget,
	buildEvidenceRetrievalBucketPromptLines,
	cdfSourceRefTypeToCacheKind,
	cdfSourceRefTypeToInstanceKind,
	createEmptyParsedEvidence,
	DATA_RETRIEVAL_REF_RESOURCE_DEFS,
	DATA_RETRIEVAL_TAB_KINDS,
	getEvidenceRetrievalAgentJsonKeys,
	getEvidenceTabMeta,
	getRefResourceBySourceRefType,
	getRefResourceDef,
	getRefResourceDefByTabKind,
	getRefResourceDefForPreviewTargetKind,
	hasAnyParsedEvidence,
	parsedEvidenceCountForTab,
	parseEvidenceAgentPayload,
	previewPluginIdForTab,
	previewTargetKindForRefResourceDef,
	rcaSourceRefAssetsFromEvidence,
	rcaSourceRefInstancesFromEvidence,
	tabKindForPreviewTargetKind,
} from "./dataRetrievalTypes";

const ref = { space: "sp", externalId: "x-1" };

describe("preview targets", () => {
	it("maps registry rows to preview target kinds", () => {
		expect(previewTargetKindForRefResourceDef(getRefResourceDef("files"))).toBe(
			"file"
		);
		expect(
			previewTargetKindForRefResourceDef(getRefResourceDef("timeSeries"))
		).toBe("timeSeries");
		expect(
			previewTargetKindForRefResourceDef(getRefResourceDef("workOrders"))
		).toBe("workOrder");
		expect(getRefResourceDefForPreviewTargetKind("notification").id).toBe(
			"notifications"
		);
	});

	it("builds preview targets for related assets and registry resources", () => {
		expect(
			buildEvidencePreviewTarget("assets", { ...ref, type: "asset" })
		).toEqual({
			kind: "relatedAsset",
			ref: { ...ref, type: "asset" },
		});
		expect(buildEvidencePreviewTarget("files", ref)).toEqual({
			kind: "file",
			ref,
		});
		expect(buildEvidencePreviewTarget("timeSeries", ref).kind).toBe(
			"timeSeries"
		);
	});

	it("maps preview target kinds back to their tab", () => {
		expect(tabKindForPreviewTargetKind("relatedAsset")).toBe("assets");
		expect(tabKindForPreviewTargetKind("file")).toBe("files");
		expect(tabKindForPreviewTargetKind("workOrder")).toBe("workOrders");
	});
});

describe("registry lookups", () => {
	it("resolves resources by source-ref type", () => {
		expect(getRefResourceBySourceRefType("timeseries").id).toBe("timeSeries");
		expect(cdfSourceRefTypeToInstanceKind("workorder")).toBe("workOrder");
		expect(cdfSourceRefTypeToCacheKind("notification")).toBe("notifications");
	});

	it("resolves plugins, definitions and tab metadata by tab", () => {
		expect(previewPluginIdForTab("assets")).toBe("relatedAsset");
		expect(previewPluginIdForTab("files")).toBe("files");
		expect(getRefResourceDefByTabKind("assets")).toBeNull();
		expect(getRefResourceDefByTabKind("notifications")?.id).toBe(
			"notifications"
		);
		expect(getEvidenceTabMeta("assets")).toBeDefined();
		for (const tab of DATA_RETRIEVAL_TAB_KINDS) {
			expect(getEvidenceTabMeta(tab)).toBeDefined();
		}
	});
});

describe("evidence helpers", () => {
	it("builds source-ref assets from the primary asset and evidence once each", () => {
		const evidence = {
			...createEmptyParsedEvidence(),
			assets: [
				{ space: "sp", externalId: "primary", type: "asset" as const },
				{ space: "sp", externalId: "child", type: "equipment" as const },
				{ space: "", externalId: "no-space", type: "asset" as const },
			],
		};

		const assets = rcaSourceRefAssetsFromEvidence(evidence, {
			space: "sp",
			externalId: "primary",
			name: "Pump",
			description: "Feed pump",
		});

		expect(assets.map((asset) => asset.externalId)).toEqual([
			"primary",
			"child",
		]);
		expect(assets[0]).toMatchObject({ name: "Pump", description: "Feed pump" });
		expect(rcaSourceRefAssetsFromEvidence(evidence, null)).toHaveLength(2);
		expect(
			rcaSourceRefAssetsFromEvidence(evidence, { space: "", externalId: "p" })
		).toHaveLength(2);
		expect(
			rcaSourceRefAssetsFromEvidence(createEmptyParsedEvidence(), {
				space: "sp",
				externalId: "p",
			})[0]
		).toEqual({ space: "sp", externalId: "p", type: "asset" });
	});

	it("exposes the instance lists that feed the RCA", () => {
		const evidence = { ...createEmptyParsedEvidence(), files: [ref] };

		expect(rcaSourceRefInstancesFromEvidence(evidence).files).toEqual([ref]);
	});

	it("counts evidence per tab and detects any evidence", () => {
		const empty = createEmptyParsedEvidence();
		expect(hasAnyParsedEvidence(empty)).toBe(false);
		expect(
			hasAnyParsedEvidence({ ...empty, assets: [{ ...ref, type: "asset" }] })
		).toBe(true);
		expect(hasAnyParsedEvidence({ ...empty, notifications: [ref] })).toBe(true);
		expect(
			parsedEvidenceCountForTab("assets", {
				...empty,
				assets: [{ ...ref, type: "asset" }],
			})
		).toBe(1);
		expect(
			parsedEvidenceCountForTab("files", { ...empty, files: [ref, ref] })
		).toBe(2);
	});
});

describe(parseEvidenceAgentPayload.name, () => {
	it("parses every registry list, accepting external_id and dropping invalid or duplicate rows", () => {
		const payload: Record<string, unknown> = {
			files: [
				{ space: "sp", externalId: "f1", name: "Manual", description: "pdf" },
				{ space: "sp", external_id: "f2" },
				{ space: "sp", externalId: "f1" },
				{ space: "", externalId: "no-space" },
				{ space: "sp" },
				null,
			],
			time_series: [{ space: "sp", externalId: "ts1" }],
			work_orders: "not a list",
		};

		const parsed = parseEvidenceAgentPayload(payload);

		expect(parsed.files.map((file) => file.externalId)).toEqual(["f1", "f2"]);
		expect(parsed.files[0]).toMatchObject({
			name: "Manual",
			description: "pdf",
		});
		expect(parsed.timeSeries).toHaveLength(1);
		expect(parsed.workOrders).toEqual([]);
	});

	it("hydrates related assets with the seed's space when the agent omitted it", () => {
		const payload = {
			related_entities: [{ externalId: "EQT-1", name: "Motor" }],
		};

		const withSeed = parseEvidenceAgentPayload(payload, {
			space: "seed-space",
			externalId: "p",
		});
		const withoutSeed = parseEvidenceAgentPayload(payload);

		expect(withSeed.assets).toEqual([
			{
				space: "seed-space",
				externalId: "EQT-1",
				name: "Motor",
				type: "equipment",
			},
		]);
		expect(withoutSeed.assets[0]?.space).toBe("");
	});
});

describe("agent prompt helpers", () => {
	it("lists every JSON key and one prompt line per bucket", () => {
		const keys = getEvidenceRetrievalAgentJsonKeys();

		expect(keys).toEqual([
			...DATA_RETRIEVAL_REF_RESOURCE_DEFS.map((def) => def.agentJsonKey),
			"related_entities",
		]);
		expect(buildEvidenceRetrievalBucketPromptLines().length).toBeGreaterThan(0);
	});
});
