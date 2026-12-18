import { describe, expect, it } from "vitest";

import {
	ALL_CDF_SOURCE_REF_TYPES,
	buildEvidencePreviewTarget,
	buildEvidenceRetrievalBucketPromptLines,
	cdfSourceRefTypeToCacheKind,
	cdfSourceRefTypeToInstanceKind,
	createEmptyParsedEvidence,
	createEmptyRemovedFromDataRetrieval,
	DATA_RETRIEVAL_REF_RESOURCE_DEFS,
	DATA_RETRIEVAL_TAB_KINDS,
	getEvidenceRetrievalAgentJsonKeys,
	getEvidenceTabMeta,
	getRefResourceBySourceRefType,
	getRefResourceDefByTabKind,
	getRefResourceDefForPreviewTargetKind,
	hasAnyParsedEvidence,
	isInstancePreviewKind,
	isRegistryCdfSourceRefType,
	isRelatedAssetSourceRefType,
	parsedEvidenceCountForTab,
	parseEvidenceAgentPayload,
	RCA_REF_RESOURCE_DEFS,
	RELATED_ENTITIES_AGENT_DEF,
	rcaSourceRefAssetsFromEvidence,
	rcaSourceRefInstancesFromEvidence,
	tabKindForPreviewTargetKind,
} from "./dataRetrievalTypes";

const ref = { space: "sp", externalId: "x-1" };

describe("dataRetrievalTypes", () => {
	it("createEmptyParsedEvidence includes all ref lists", () => {
		const empty = createEmptyParsedEvidence();
		for (const def of DATA_RETRIEVAL_REF_RESOURCE_DEFS) {
			expect(empty[def.id]).toEqual([]);
		}
		expect(empty.assets).toEqual([]);
	});

	it("createEmptyRemovedFromDataRetrieval includes registry ids and assets", () => {
		const removed = createEmptyRemovedFromDataRetrieval();
		for (const def of DATA_RETRIEVAL_REF_RESOURCE_DEFS) {
			expect(removed[def.id]).toEqual([]);
		}
		expect(removed.assets).toEqual([]);
	});

	it("rcaSourceRefInstancesFromEvidence includes all feedsRca buckets", () => {
		const evidence = {
			...createEmptyParsedEvidence(),
			workOrders: [{ space: "cdf_idm", externalId: "wo-1" }],
		};

		const instances = rcaSourceRefInstancesFromEvidence(evidence);
		for (const def of RCA_REF_RESOURCE_DEFS) {
			expect(instances[def.id]).toBe(evidence[def.id]);
		}
	});

	it("hasAnyParsedEvidence is true when any registry bucket or assets has items", () => {
		expect(hasAnyParsedEvidence(createEmptyParsedEvidence())).toBe(false);
		expect(
			hasAnyParsedEvidence({
				...createEmptyParsedEvidence(),
				notifications: [{ space: "cdf_idm", externalId: "n1" }],
			})
		).toBe(true);
		expect(
			hasAnyParsedEvidence({
				...createEmptyParsedEvidence(),
				assets: [{ space: "cdf_cdm", externalId: "a1", type: "asset" }],
			})
		).toBe(true);
	});

	it("parsedEvidenceCountForTab counts registry buckets and assets", () => {
		const evidence = {
			...createEmptyParsedEvidence(),
			files: [{ space: "s", externalId: "f1" }],
			assets: [{ space: "s", externalId: "a1", type: "asset" as const }],
		};
		expect(parsedEvidenceCountForTab("files", evidence)).toBe(1);
		expect(parsedEvidenceCountForTab("assets", evidence)).toBe(1);
		expect(parsedEvidenceCountForTab("timeSeries", evidence)).toBe(0);
	});

	it("isInstancePreviewKind matches generic instance preview kinds", () => {
		expect(isInstancePreviewKind("notification")).toBe(true);
		expect(isInstancePreviewKind("workOrder")).toBe(true);
		expect(isInstancePreviewKind("file")).toBe(false);
		expect(isInstancePreviewKind("timeSeries")).toBe(false);
	});

	it("preview routing maps registry resources and related assets to preview targets and tabs", () => {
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
		expect(buildEvidencePreviewTarget("notifications", ref)).toEqual({
			kind: "notification",
			ref,
		});
		expect(tabKindForPreviewTargetKind("relatedAsset")).toBe("assets");
		expect(tabKindForPreviewTargetKind("file")).toBe("files");
		expect(tabKindForPreviewTargetKind("notification")).toBe("notifications");
		expect(tabKindForPreviewTargetKind("workOrder")).toBe("workOrders");
		expect(getRefResourceDefForPreviewTargetKind("workOrder").id).toBe(
			"workOrders"
		);
		expect(getRefResourceDefForPreviewTargetKind("notification").id).toBe(
			"notifications"
		);
	});

	it("resolves resources by source-ref type and tab kind", () => {
		expect(getRefResourceBySourceRefType("timeseries").id).toBe("timeSeries");
		expect(cdfSourceRefTypeToInstanceKind("workorder")).toBe("workOrder");
		expect(cdfSourceRefTypeToCacheKind("notification")).toBe("notifications");
		expect(getRefResourceDefByTabKind("assets")).toBeNull();
		expect(getRefResourceDefByTabKind("notifications")?.id).toBe(
			"notifications"
		);
		for (const tab of DATA_RETRIEVAL_TAB_KINDS) {
			const meta = getEvidenceTabMeta(tab);
			expect(meta.label.length).toBeGreaterThan(0);
			expect(meta.icon.length).toBeGreaterThan(0);
		}
		expect(getEvidenceTabMeta("assets").icon).toBe("tool");
	});

	it("classifies asset and equipment cdf-source-ref segments", () => {
		expect(isRelatedAssetSourceRefType("asset")).toBe(true);
		expect(isRelatedAssetSourceRefType("equipment")).toBe(true);
		expect(isRelatedAssetSourceRefType("file")).toBe(false);
		expect(isRegistryCdfSourceRefType("notification")).toBe(true);
		expect(isRegistryCdfSourceRefType("asset")).toBe(false);
	});

	it("ALL_CDF_SOURCE_REF_TYPES includes registry and related asset segments", () => {
		expect(ALL_CDF_SOURCE_REF_TYPES).toContain("asset");
		expect(ALL_CDF_SOURCE_REF_TYPES).toContain("equipment");
		expect(ALL_CDF_SOURCE_REF_TYPES).toContain("timeseries");
	});

	it("rcaSourceRefAssetsFromEvidence merges primary asset and evidence assets without duplicates", () => {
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

	it("parseEvidenceAgentPayload parses every registry list, accepting external_id and dropping invalid or duplicate rows", () => {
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
			related_entities: [{ space: "s1", externalId: "eq1", type: "equipment" }],
		};

		const parsed = parseEvidenceAgentPayload(payload);

		expect(parsed.files.map((file) => file.externalId)).toEqual(["f1", "f2"]);
		expect(parsed.files[0]).toMatchObject({
			name: "Manual",
			description: "pdf",
		});
		expect(parsed.timeSeries).toHaveLength(1);
		expect(parsed.workOrders).toEqual([]);
		expect(parsed.assets[0]?.type).toBe("equipment");
	});

	it("parseEvidenceAgentPayload accepts legacy related_assets key and hydrates with seed space", () => {
		const legacyParsed = parseEvidenceAgentPayload({
			related_assets: [{ space: "s1", externalId: "a1", type: "asset" }],
		});
		expect(legacyParsed.assets[0]?.type).toBe("asset");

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

	it("agent prompt helpers list every JSON key and one prompt line per bucket", () => {
		const keys = getEvidenceRetrievalAgentJsonKeys();
		expect(keys).toEqual([
			...DATA_RETRIEVAL_REF_RESOURCE_DEFS.map((def) => def.agentJsonKey),
			"related_entities",
		]);

		const lines = buildEvidenceRetrievalBucketPromptLines();
		expect(lines.some((line) => line.includes("related_entities"))).toBe(true);
		expect(lines).toHaveLength(DATA_RETRIEVAL_REF_RESOURCE_DEFS.length + 1);
		expect(RELATED_ENTITIES_AGENT_DEF.parsedEvidenceKey).toBe("assets");
		expect(RELATED_ENTITIES_AGENT_DEF.agentJsonKeys).toContain(
			"related_assets"
		);
	});

	it("registry rows with feedsRca define rcaPrompt labels", () => {
		for (const def of RCA_REF_RESOURCE_DEFS) {
			expect(def.rcaPrompt?.sourceRefLinkLabel.length).toBeGreaterThan(0);
		}
	});

	it("caps files, time series, and related assets to configured evidence limits", () => {
		const files = Array.from({ length: 60 }, (_, i) => ({
			space: "s",
			externalId: `f${i}`,
		}));
		const timeSeries = Array.from({ length: 60 }, (_, i) => ({
			space: "s",
			externalId: `ts${i}`,
		}));
		const relatedEntities = Array.from({ length: 20 }, (_, i) => ({
			space: "s",
			externalId: `a${i}`,
			type: "asset",
		}));

		const parsed = parseEvidenceAgentPayload({
			files,
			time_series: timeSeries,
			related_entities: relatedEntities,
		});

		expect(parsed.files).toHaveLength(50);
		expect(parsed.timeSeries).toHaveLength(50);
		expect(parsed.assets).toHaveLength(15);
	});

	it("throws a typed error when payload has no recognised evidence key", () => {
		expect(() =>
			parseEvidenceAgentPayload({ error: "query tool failed" })
		).toThrow();
	});
});
