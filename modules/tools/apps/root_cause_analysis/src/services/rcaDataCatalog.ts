/**
 * Compact catalog of CDF instances available for RCA canvas population.
 */

import {
	DATA_RETRIEVAL_REF_RESOURCE_DEFS,
	type InstanceRef,
	type ParsedEvidence,
} from "@/services/dataRetrievalTypes";
import type { FileCategoryInfo } from "@/services/fileCategory";
import type { AgentAssetsAndEquipmentRef } from "@/services/relatedAssets";
import type { AssetSummary } from "@/types/asset";
import type { InstanceDirectRef } from "@/utils/cdfDirectRef";

export interface CatalogInstanceRef {
	space: string;
	externalId: string;
	name?: string;
	description?: string;
	sourceUnit?: string;
	sourceCreatedTime?: string;
	path?: string[];
	linkedAssetRefs?: InstanceDirectRef[];
	fileCategory?: FileCategoryInfo;
}

export interface TimeSeriesSelectionPromptEntry {
	space: string;
	externalId: string;
	name?: string;
	description?: string;
	sourceUnit?: string;
	linkedEquipment?: Array<{
		space: string;
		externalId: string;
		name?: string;
	}>;
}

export interface RcaDataCatalog {
	primaryAsset: CatalogInstanceRef;
	assetsAndEquipment: AgentAssetsAndEquipmentRef[];
	timeSeries: CatalogInstanceRef[];
	files: CatalogInstanceRef[];
	workOrders: CatalogInstanceRef[];
	notifications: CatalogInstanceRef[];
}

/** Strip layout-only fields before serializing catalog entries for the LLM. */
function toPromptCatalogRef(
	ref: CatalogInstanceRef
): Omit<CatalogInstanceRef, "linkedAssetRefs"> {
	const { linkedAssetRefs: _linkedAssetRefs, ...promptRef } = ref;
	return promptRef;
}

function toPromptCatalogRefs(
	refs: CatalogInstanceRef[]
): Array<Omit<CatalogInstanceRef, "linkedAssetRefs">> {
	return refs.map(toPromptCatalogRef);
}

function isEquipmentOrTagType(type: string | undefined): boolean {
	const key = (type ?? "").toLowerCase().replace(/[\s_-]+/g, "");
	return key === "equipment" || key === "equipmenttag";
}

function linkedEquipmentForTimeSeries(
	timeSeries: CatalogInstanceRef,
	catalog: RcaDataCatalog
): TimeSeriesSelectionPromptEntry["linkedEquipment"] {
	const assetByKey = new Map(
		catalog.assetsAndEquipment.map((asset) => [
			catalogInstanceKey(asset.space, asset.externalId),
			asset,
		])
	);

	const linked: NonNullable<TimeSeriesSelectionPromptEntry["linkedEquipment"]> =
		[];
	const seen = new Set<string>();

	for (const ref of timeSeries.linkedAssetRefs ?? []) {
		const key = catalogInstanceKey(ref.space, ref.externalId);
		if (seen.has(key)) continue;

		const asset = assetByKey.get(key);
		if (!asset || !isEquipmentOrTagType(asset.type)) continue;

		seen.add(key);
		linked.push({
			space: asset.space,
			externalId: asset.externalId,
			...(asset.name ? { name: asset.name } : {}),
		});
	}

	return linked.length > 0 ? linked : undefined;
}

/** Enriched time series entries for the canvas selection LLM prompt. */
export function formatTimeSeriesForSelectionPrompt(
	timeSeries: CatalogInstanceRef[],
	catalog: RcaDataCatalog
): TimeSeriesSelectionPromptEntry[] {
	return timeSeries.map((ts) => {
		const base = toPromptCatalogRef(ts);
		const linkedEquipment = linkedEquipmentForTimeSeries(ts, catalog);
		return {
			...base,
			...(linkedEquipment ? { linkedEquipment } : {}),
		};
	});
}

export function formatRcaDataCatalogForPrompt(catalog: RcaDataCatalog): string {
	return [
		`Primary asset: ${catalog.primaryAsset.space}:${catalog.primaryAsset.externalId}`,
		catalog.primaryAsset.name ? `  name: ${catalog.primaryAsset.name}` : "",
		"",
		`=== RELATED ASSETS AND EQUIPMENT (${catalog.assetsAndEquipment.length}) ===`,
		JSON.stringify(catalog.assetsAndEquipment, null, 2),
		"",
		`=== AVAILABLE TIME SERIES (${catalog.timeSeries.length}) ===`,
		JSON.stringify(toPromptCatalogRefs(catalog.timeSeries), null, 2),
		"",
		`=== AVAILABLE FILES (${catalog.files.length}) ===`,
		JSON.stringify(toPromptCatalogRefs(catalog.files), null, 2),
		"",
		`=== WORK ORDERS (${catalog.workOrders.length}) ===`,
		JSON.stringify(toPromptCatalogRefs(catalog.workOrders), null, 2),
		"",
		`=== NOTIFICATIONS (${catalog.notifications.length}) ===`,
		JSON.stringify(toPromptCatalogRefs(catalog.notifications), null, 2),
		"",
		"Use only space/externalId pairs from these lists. Work order IDs in prose may match externalId exactly or as a suffix.",
	]
		.filter(Boolean)
		.join("\n");
}

export function catalogInstanceKey(space: string, externalId: string): string {
	return `${space}:${externalId}`;
}

function isFunctionalLocation(type: string): boolean {
	const key = type.toLowerCase().replace(/[\s_-]+/g, "");
	return key === "functionallocation" || key === "floc";
}

function refsMatch(
	a: InstanceDirectRef,
	b: InstanceDirectRef | CatalogInstanceRef
): boolean {
	return a.space === b.space && a.externalId === b.externalId;
}

function pathSegmentKey(segment: string): string {
	return segment.trim();
}

function longestCommonPathPrefix(a: string[], b: string[]): number {
	const limit = Math.min(a.length, b.length);
	let i = 0;
	while (i < limit && pathSegmentKey(a[i]) === pathSegmentKey(b[i])) {
		i++;
	}
	return i;
}

function flocAsRef(
	floc: AgentAssetsAndEquipmentRef | CatalogInstanceRef
): CatalogInstanceRef {
	return {
		space: floc.space,
		externalId: floc.externalId,
		...(floc.name ? { name: floc.name } : {}),
		...("description" in floc && floc.description
			? { description: floc.description }
			: {}),
		...("path" in floc && floc.path ? { path: floc.path } : {}),
	};
}

function primaryPath(catalog: RcaDataCatalog): string[] {
	const fromPrimary = catalog.primaryAsset.path;
	if (fromPrimary && fromPrimary.length > 0) return fromPrimary;

	const match = catalog.assetsAndEquipment.find(
		(a) => isFunctionalLocation(a.type) && refsMatch(a, catalog.primaryAsset)
	);
	return match?.path ?? [catalog.primaryAsset.externalId];
}

function flocPath(
	catalog: RcaDataCatalog,
	floc: AgentAssetsAndEquipmentRef | CatalogInstanceRef
): string[] {
	if (floc.path && floc.path.length > 0) return floc.path;

	const match = catalog.assetsAndEquipment.find(
		(a) => refsMatch(a, floc) && a.path && a.path.length > 0
	);
	if (match?.path) return match.path;

	return [floc.externalId];
}

function parentChainDistance(
	catalog: RcaDataCatalog,
	floc: AgentAssetsAndEquipmentRef | CatalogInstanceRef
): number | null {
	const primary = catalog.primaryAsset;
	if (refsMatch(floc, primary)) return 0;

	const byKey = new Map(
		catalog.assetsAndEquipment.map((a) => [
			catalogInstanceKey(a.space, a.externalId),
			a,
		])
	);

	let current: AgentAssetsAndEquipmentRef | CatalogInstanceRef | undefined =
		"type" in floc
			? floc
			: byKey.get(catalogInstanceKey(floc.space, floc.externalId));
	let hops = 0;
	const seen = new Set<string>();

	while (current) {
		const key = catalogInstanceKey(current.space, current.externalId);
		if (seen.has(key)) return null;
		seen.add(key);

		if (refsMatch(current, primary)) return hops;

		const parentRef = "parentRef" in current ? current.parentRef : undefined;
		if (!parentRef) return null;

		hops++;
		current = byKey.get(
			catalogInstanceKey(parentRef.space, parentRef.externalId)
		);
	}

	return null;
}

/** Tree distance from primary via path arrays; falls back to parentRef hops. */
export function computePathDistanceFromPrimary(
	catalog: RcaDataCatalog,
	floc: AgentAssetsAndEquipmentRef | CatalogInstanceRef
): number {
	if (refsMatch(floc, catalog.primaryAsset)) return 0;

	const pPath = primaryPath(catalog);
	const fPath = flocPath(catalog, floc);

	if (pPath.length > 0 && fPath.length > 0) {
		const common = longestCommonPathPrefix(pPath, fPath);
		if (common > 0 || refsMatch(floc, catalog.primaryAsset)) {
			return pPath.length - common + (fPath.length - common);
		}
	}

	const chainDistance = parentChainDistance(catalog, floc);
	if (chainDistance != null) return chainDistance;

	return Number.MAX_SAFE_INTEGER;
}

export function getAllFlocsInCatalog(
	catalog: RcaDataCatalog
): AgentAssetsAndEquipmentRef[] {
	const seen = new Set<string>();
	const flocs: AgentAssetsAndEquipmentRef[] = [];

	const add = (ref: CatalogInstanceRef | AgentAssetsAndEquipmentRef) => {
		const key = catalogInstanceKey(ref.space, ref.externalId);
		if (seen.has(key)) return;
		seen.add(key);
		flocs.push({
			space: ref.space,
			externalId: ref.externalId,
			type: "functionalLocation",
			...(ref.name ? { name: ref.name } : {}),
			...("description" in ref && ref.description
				? { description: ref.description }
				: {}),
			...("path" in ref && ref.path ? { path: ref.path } : {}),
			...("parentRef" in ref && ref.parentRef
				? { parentRef: ref.parentRef }
				: {}),
		});
	};

	add(catalog.primaryAsset);

	for (const asset of catalog.assetsAndEquipment) {
		if (isFunctionalLocation(asset.type)) {
			add(asset);
		}
	}

	return flocs;
}

export function sortFlocsByPathDistance(
	catalog: RcaDataCatalog,
	flocs: AgentAssetsAndEquipmentRef[]
): AgentAssetsAndEquipmentRef[] {
	return [...flocs].sort((a, b) => {
		const distA = computePathDistanceFromPrimary(catalog, a);
		const distB = computePathDistanceFromPrimary(catalog, b);
		if (distA !== distB) return distA - distB;
		return a.externalId.localeCompare(b.externalId);
	});
}

/** Equipment directly under a FLOC. */
export function getDirectEquipmentForFloc(
	catalog: RcaDataCatalog,
	flocRef: CatalogInstanceRef
): AgentAssetsAndEquipmentRef[] {
	return catalog.assetsAndEquipment.filter(
		(asset) =>
			asset.type === "equipment" &&
			asset.parentRef != null &&
			refsMatch(asset.parentRef, flocRef)
	);
}

export interface FlocResourcePartition {
	flocRow: CatalogInstanceRef[];
}

type ResourceAnchorKind = "floc" | "equipment";

interface ResourceAnchor {
	flocKey: string;
	kind: ResourceAnchorKind;
	specificity: number;
}

function resourceAnchorSpecificity(kind: ResourceAnchorKind): number {
	switch (kind) {
		case "equipment":
			return 2;
		case "floc":
			return 1;
	}
}

function buildResourceAnchorMap(
	catalog: RcaDataCatalog
): Map<string, ResourceAnchor> {
	const anchors = new Map<string, ResourceAnchor>();

	for (const floc of getAllFlocsInCatalog(catalog)) {
		const flocKey = catalogInstanceKey(floc.space, floc.externalId);
		const flocRef = flocAsRef(floc);

		anchors.set(flocKey, {
			flocKey,
			kind: "floc",
			specificity: resourceAnchorSpecificity("floc"),
		});

		for (const equipment of getDirectEquipmentForFloc(catalog, flocRef)) {
			const equipKey = catalogInstanceKey(
				equipment.space,
				equipment.externalId
			);
			anchors.set(equipKey, {
				flocKey,
				kind: "equipment",
				specificity: resourceAnchorSpecificity("equipment"),
			});
		}
	}

	return anchors;
}

function bestAnchorForResource(
	resource: CatalogInstanceRef,
	anchors: Map<string, ResourceAnchor>
): ResourceAnchor | null {
	const refs = resource.linkedAssetRefs ?? [];
	let best: ResourceAnchor | null = null;

	for (const ref of refs) {
		const anchor = anchors.get(catalogInstanceKey(ref.space, ref.externalId));
		if (!anchor) continue;
		if (
			!best ||
			anchor.specificity > best.specificity ||
			(anchor.specificity === best.specificity &&
				anchor.flocKey.localeCompare(best.flocKey) < 0)
		) {
			best = anchor;
		}
	}

	return best;
}

/** Direct FLOC link for a resource — used to keep items on that FLOC box. */
function directFlocAnchorForKey(
	resource: CatalogInstanceRef,
	anchors: Map<string, ResourceAnchor>,
	flocKey: string
): ResourceAnchor | null {
	for (const ref of resource.linkedAssetRefs ?? []) {
		const anchor = anchors.get(catalogInstanceKey(ref.space, ref.externalId));
		if (anchor?.kind === "floc" && anchor.flocKey === flocKey) {
			return anchor;
		}
	}
	return null;
}

/** Most specific anchor for a resource within one FLOC box (row placement). */
function bestAnchorOnFloc(
	resource: CatalogInstanceRef,
	anchors: Map<string, ResourceAnchor>,
	flocKey: string
): ResourceAnchor | null {
	let best: ResourceAnchor | null = null;

	for (const ref of resource.linkedAssetRefs ?? []) {
		const anchor = anchors.get(catalogInstanceKey(ref.space, ref.externalId));
		if (!anchor || anchor.flocKey !== flocKey) continue;
		if (!best || anchor.specificity > best.specificity) {
			best = anchor;
		}
	}

	return best;
}

function allCatalogResources(catalog: RcaDataCatalog): CatalogInstanceRef[] {
	return [...catalog.files, ...catalog.timeSeries];
}

/** Assign files/time series to rows within a single FLOC box. */
export function partitionResourcesForFloc(
	catalog: RcaDataCatalog,
	floc: AgentAssetsAndEquipmentRef | CatalogInstanceRef,
	assignedKeys: Set<string>
): FlocResourcePartition {
	const flocRef = flocAsRef(floc);
	const flocKey = catalogInstanceKey(flocRef.space, flocRef.externalId);
	const anchors = buildResourceAnchorMap(catalog);
	const partition: FlocResourcePartition = { flocRow: [] };

	for (const resource of allCatalogResources(catalog)) {
		const resourceKey = catalogInstanceKey(resource.space, resource.externalId);
		if (assignedKeys.has(resourceKey)) continue;

		const directFlocAnchor = directFlocAnchorForKey(resource, anchors, flocKey);
		let anchor = directFlocAnchor
			? (bestAnchorOnFloc(resource, anchors, flocKey) ?? directFlocAnchor)
			: bestAnchorForResource(resource, anchors);

		if (!anchor) {
			anchor = {
				flocKey: catalogInstanceKey(
					catalog.primaryAsset.space,
					catalog.primaryAsset.externalId
				),
				kind: "floc",
				specificity: 1,
			};
		}

		if (anchor.flocKey !== flocKey) continue;

		assignedKeys.add(resourceKey);
		partition.flocRow.push(resource);
	}

	partition.flocRow.sort((a, b) => a.externalId.localeCompare(b.externalId));

	return partition;
}

/** Partition all files/time series across FLOC boxes (each resource once). */
export function partitionResourcesAcrossFlocs(
	catalog: RcaDataCatalog
): Map<string, FlocResourcePartition> {
	const sortedFlocs = sortFlocsByPathDistance(
		catalog,
		getAllFlocsInCatalog(catalog)
	);
	const assignedKeys = new Set<string>();
	const result = new Map<string, FlocResourcePartition>();

	for (const floc of sortedFlocs) {
		const key = catalogInstanceKey(floc.space, floc.externalId);
		result.set(key, partitionResourcesForFloc(catalog, floc, assignedKeys));
	}

	return result;
}

function isCatalogTimeSeries(
	ref: CatalogInstanceRef,
	catalog: RcaDataCatalog
): boolean {
	const key = catalogInstanceKey(ref.space, ref.externalId);
	return catalog.timeSeries.some(
		(ts) => catalogInstanceKey(ts.space, ts.externalId) === key
	);
}

function isCatalogFile(
	ref: CatalogInstanceRef,
	catalog: RcaDataCatalog
): boolean {
	const key = catalogInstanceKey(ref.space, ref.externalId);
	return catalog.files.some(
		(f) => catalogInstanceKey(f.space, f.externalId) === key
	);
}

function dedupeCatalogRefs(refs: CatalogInstanceRef[]): CatalogInstanceRef[] {
	const seen = new Set<string>();
	const out: CatalogInstanceRef[] = [];
	for (const ref of refs) {
		const key = catalogInstanceKey(ref.space, ref.externalId);
		if (seen.has(key)) continue;
		seen.add(key);
		out.push(ref);
	}
	return out;
}

/** All time series assigned to a FLOC partition. */
export function collectFlocTimeSeries(
	partition: FlocResourcePartition,
	catalog: RcaDataCatalog
): CatalogInstanceRef[] {
	return dedupeCatalogRefs(partition.flocRow)
		.filter((ref) => isCatalogTimeSeries(ref, catalog))
		.sort((a, b) => a.externalId.localeCompare(b.externalId));
}

/** All files assigned to a FLOC partition. */
export function collectFlocFiles(
	partition: FlocResourcePartition,
	catalog: RcaDataCatalog
): CatalogInstanceRef[] {
	return dedupeCatalogRefs(partition.flocRow)
		.filter((ref) => isCatalogFile(ref, catalog))
		.sort((a, b) => a.externalId.localeCompare(b.externalId));
}

function evidenceRefToCatalogRef(ref: InstanceRef): CatalogInstanceRef {
	return {
		space: ref.space,
		externalId: ref.externalId,
		...(ref.name ? { name: ref.name } : {}),
		...(ref.description ? { description: ref.description } : {}),
	};
}

/** Build a canvas catalog from investigation evidence cache (CDM v1). */
export function buildInvestigationRcaCatalog(
	primaryAsset: AssetSummary,
	evidence: ParsedEvidence
): RcaDataCatalog {
	const primaryName = primaryAsset.name.trim() || primaryAsset.externalId;

	const assetsAndEquipment: AgentAssetsAndEquipmentRef[] = evidence.assets.map(
		(asset) => ({
			space: asset.space,
			externalId: asset.externalId,
			type: asset.type === "equipment" ? "equipment" : "functionalLocation",
			...(asset.name ? { name: asset.name } : {}),
			...(asset.description ? { description: asset.description } : {}),
		})
	);

	const registryCatalogRefs = Object.fromEntries(
		DATA_RETRIEVAL_REF_RESOURCE_DEFS.map((def) => [
			def.id,
			evidence[def.id].map(evidenceRefToCatalogRef),
		])
	) as Pick<
		RcaDataCatalog,
		(typeof DATA_RETRIEVAL_REF_RESOURCE_DEFS)[number]["id"]
	>;

	return {
		primaryAsset: {
			space: primaryAsset.space,
			externalId: primaryAsset.externalId,
			name: primaryName,
		},
		assetsAndEquipment,
		...registryCatalogRefs,
	};
}
