/**
 * Registry of instance-ref resource types returned by the data retrieval agent.
 *
 * When adding a type, extend {@link DATA_RETRIEVAL_REF_RESOURCE_DEFS} and follow the
 * checklist in `SPEC.md` §9.2 (Adding an evidence type).
 */

import { resolveAppConfig } from "@/app-config/load";
import type { AppConfig } from "@/app-config/types";
import type { InstanceKind } from "@/services/cdfViews";
import type { FileCategoryInfo } from "@/services/fileCategory";
import {
	hydrateRelatedAssetRefs,
	parseRelatedAssetsFromAgentPayload,
	toEvidenceRelatedAssetRef,
} from "@/services/relatedAssets";
import type { RelatedAssetRef } from "@/types/evidence";
import {
	dedupeByKey,
	type InstanceDirectRef,
	instanceKey,
} from "@/utils/cdfDirectRef";

export interface InstanceRef {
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

/** cdf-source-ref URL segment for registry evidence types. */
export type RegistryCdfSourceRefType =
	| "timeseries"
	| "file"
	| "workorder"
	| "notification";

/** cdf-source-ref URL segment for related assets/equipment (non-registry). */
export type RelatedAssetSourceRefType = "asset" | "equipment";

/** cdf-source-ref URL segment (https://cdf-source-ref/<segment>/…). */
export type CdfSourceRefType =
	| RegistryCdfSourceRefType
	| RelatedAssetSourceRefType;

const RELATED_ASSET_SOURCE_REF_TYPES = [
	"asset",
	"equipment",
] as const satisfies readonly RelatedAssetSourceRefType[];

export function isRelatedAssetSourceRefType(
	type: CdfSourceRefType
): type is RelatedAssetSourceRefType {
	return type === "asset" || type === "equipment";
}

export function isRegistryCdfSourceRefType(
	type: CdfSourceRefType
): type is RegistryCdfSourceRefType {
	return !isRelatedAssetSourceRefType(type);
}

/** Icon key for evidence tabs — resolve to a React component in `evidenceTabUi.ts`. */
export type EvidenceTabIconKey =
	| "file"
	| "chart"
	| "clipboard"
	| "bell"
	| "tool";

export interface EvidenceTabMeta {
	icon: EvidenceTabIconKey;
	label: string;
}

type RcaPromptMeta = {
	sourceRefLinkLabel: string;
	sourceRefDisplayHint: string;
};

type DataRetrievalRefResourceDefShape = {
	readonly id: string;
	readonly agentJsonKey: string;
	readonly instanceKind: InstanceKind;
	readonly cdfSourceRefType: RegistryCdfSourceRefType;
	readonly feedsRca: boolean;
	readonly tab: EvidenceTabMeta;
	readonly rcaPrompt?: RcaPromptMeta;
};

const DATA_RETRIEVAL_REF_RESOURCE_DEFS_CONST = [
	{
		id: "files",
		agentJsonKey: "files",
		instanceKind: "file",
		cdfSourceRefType: "file",
		feedsRca: true,
		tab: {
			icon: "file",
			label: "Files",
		},
		rcaPrompt: {
			sourceRefLinkLabel: "Files",
			sourceRefDisplayHint: "Display Name - Description",
		},
	},
	{
		id: "timeSeries",
		agentJsonKey: "time_series",
		instanceKind: "timeSeries",
		cdfSourceRefType: "timeseries",
		feedsRca: true,
		tab: {
			icon: "chart",
			label: "Time series",
		},
		rcaPrompt: {
			sourceRefLinkLabel: "Timeseries",
			sourceRefDisplayHint: "Display Name - Description",
		},
	},
	{
		id: "workOrders",
		agentJsonKey: "work_orders",
		instanceKind: "workOrder",
		cdfSourceRefType: "workorder",
		feedsRca: true,
		tab: {
			icon: "clipboard",
			label: "Work orders",
		},
		rcaPrompt: {
			sourceRefLinkLabel: "Work Orders",
			sourceRefDisplayHint: "Display Name",
		},
	},
	{
		id: "notifications",
		agentJsonKey: "notifications",
		instanceKind: "notification",
		cdfSourceRefType: "notification",
		feedsRca: true,
		tab: {
			icon: "bell",
			label: "Notifications",
		},
		rcaPrompt: {
			sourceRefLinkLabel: "Notifications",
			sourceRefDisplayHint: "Display Name",
		},
	},
] as const satisfies readonly DataRetrievalRefResourceDefShape[];

/** Non-tab bucket: related hierarchy entities from the data-retrieval agent. */
export const RELATED_ENTITIES_AGENT_DEF = {
	agentJsonKeys: ["related_entities", "related_assets"] as const,
	parsedEvidenceKey: "assets" as const,
	promptLine:
		"- related_entities → CogniteAsset instances only; equipment-like children use the equipment type (legacy key: related_assets)",
} as const;

export type DataRetrievalRefResourceDef =
	(typeof DATA_RETRIEVAL_REF_RESOURCE_DEFS_CONST)[number];

/** `instanceKind` values rendered by the generic instance preview panel. */
export type InstancePreviewKind = Exclude<
	DataRetrievalRefResourceDef["instanceKind"],
	"file" | "timeSeries"
>;

export const DATA_RETRIEVAL_REF_RESOURCE_DEFS: readonly DataRetrievalRefResourceDef[] =
	DATA_RETRIEVAL_REF_RESOURCE_DEFS_CONST;

const INSTANCE_PREVIEW_KIND_SET = new Set<InstancePreviewKind>(
	DATA_RETRIEVAL_REF_RESOURCE_DEFS.map((def) => def.instanceKind).filter(
		(kind): kind is InstancePreviewKind =>
			kind !== "file" && kind !== "timeSeries"
	)
);

export function isInstancePreviewKind(
	value: string
): value is InstancePreviewKind {
	return INSTANCE_PREVIEW_KIND_SET.has(value as InstancePreviewKind);
}

/** Preview panel `kind` for registry ref resources (excludes related assets). */
export type RegistryPreviewTargetKind =
	DataRetrievalRefResourceDef["instanceKind"];

export type EvidencePreviewTarget =
	| { kind: RegistryPreviewTargetKind; ref: InstanceRef }
	| { kind: "relatedAsset"; ref: RelatedAssetRef };

export function getRefResourceDefForPreviewTargetKind(
	kind: RegistryPreviewTargetKind
): DataRetrievalRefResourceDef {
	const def = DATA_RETRIEVAL_REF_RESOURCE_DEFS.find(
		(candidate) => candidate.instanceKind === kind
	);
	if (!def) {
		throw new Error(`Unknown preview target kind: ${kind}`);
	}
	return def;
}

export function buildEvidencePreviewTarget(
	resourceKind: DataRetrievalResourceKind,
	ref: InstanceRef | RelatedAssetRef
): EvidencePreviewTarget {
	if (resourceKind === "assets") {
		return { kind: "relatedAsset", ref: ref as RelatedAssetRef };
	}
	const def = getRefResourceDef(resourceKind);
	return { kind: def.instanceKind, ref };
}

export function tabKindForPreviewTargetKind(
	kind: EvidencePreviewTarget["kind"]
): DataRetrievalTabKind {
	if (kind === "relatedAsset") {
		return "assets";
	}
	return getRefResourceDefForPreviewTargetKind(kind).id;
}

export const ALL_CDF_SOURCE_REF_TYPES: readonly CdfSourceRefType[] = [
	...DATA_RETRIEVAL_REF_RESOURCE_DEFS.map((def) => def.cdfSourceRefType),
	...RELATED_ASSET_SOURCE_REF_TYPES,
];

export type DataRetrievalRefResourceId =
	(typeof DATA_RETRIEVAL_REF_RESOURCE_DEFS_CONST)[number]["id"];

export type DataRetrievalResourceKind = DataRetrievalRefResourceId | "assets";

export type DataRetrievalTabKind = DataRetrievalResourceKind;

/** Tab chrome for related assets (not in {@link DATA_RETRIEVAL_REF_RESOURCE_DEFS}). */
const RELATED_ASSETS_EVIDENCE_TAB = {
	icon: "tool",
	label: "Related assets",
} as const satisfies EvidenceTabMeta;

export type ParsedEvidenceRefs = Record<
	DataRetrievalRefResourceId,
	InstanceRef[]
>;

export interface ParsedEvidence extends ParsedEvidenceRefs {
	assets: RelatedAssetRef[];
}

function createEmptyRefResourceMap<T>(): Record<
	DataRetrievalRefResourceId,
	T[]
> {
	const map = {} as Record<DataRetrievalRefResourceId, T[]>;
	for (const def of DATA_RETRIEVAL_REF_RESOURCE_DEFS) {
		map[def.id] = [];
	}
	return map;
}

export function createEmptyParsedEvidence(): ParsedEvidence {
	return {
		...createEmptyRefResourceMap<InstanceRef>(),
		assets: [],
	};
}

export function createEmptyRemovedFromDataRetrieval(): Record<
	DataRetrievalResourceKind,
	string[]
> {
	return { ...createEmptyRefResourceMap<string>(), assets: [] };
}

export function getRefResourceDef(
	id: DataRetrievalRefResourceId
): DataRetrievalRefResourceDef {
	const def = DATA_RETRIEVAL_REF_RESOURCE_DEFS.find((d) => d.id === id);
	if (!def) {
		throw new Error(`Unknown data retrieval ref resource: ${id}`);
	}
	return def;
}

export function getRefResourceBySourceRefType(
	type: RegistryCdfSourceRefType
): DataRetrievalRefResourceDef {
	const def = DATA_RETRIEVAL_REF_RESOURCE_DEFS.find(
		(d) => d.cdfSourceRefType === type
	);
	if (!def) {
		throw new Error(`Unknown cdf-source-ref type: ${type}`);
	}
	return def;
}

export function cdfSourceRefTypeToInstanceKind(
	type: RegistryCdfSourceRefType
): InstanceKind {
	return getRefResourceBySourceRefType(type).instanceKind;
}

export function cdfSourceRefTypeToCacheKind(
	type: RegistryCdfSourceRefType
): DataRetrievalRefResourceId {
	return getRefResourceBySourceRefType(type).id;
}

export interface PrimaryAssetSourceRef {
	space: string;
	externalId: string;
	name?: string;
	description?: string;
}

/** Related assets for RCA source-ref validation (primary asset + evidence.assets). */
export function rcaSourceRefAssetsFromEvidence(
	evidence: ParsedEvidence,
	primaryAsset?: PrimaryAssetSourceRef | null
): readonly RelatedAssetRef[] {
	const candidates: RelatedAssetRef[] = [];

	if (primaryAsset?.space && primaryAsset.externalId) {
		candidates.push({
			space: primaryAsset.space,
			externalId: primaryAsset.externalId,
			type: "asset",
			...(primaryAsset.name ? { name: primaryAsset.name } : {}),
			...(primaryAsset.description
				? { description: primaryAsset.description }
				: {}),
		});
	}

	for (const asset of evidence.assets) {
		if (asset.space && asset.externalId) {
			candidates.push(asset);
		}
	}

	return dedupeByKey(candidates, instanceKey);
}

export const RCA_REF_RESOURCE_DEFS = DATA_RETRIEVAL_REF_RESOURCE_DEFS.filter(
	(d) => d.feedsRca
);

export function getRefResourceDefByTabKind(
	tabKind: DataRetrievalTabKind
): DataRetrievalRefResourceDef | null {
	if (tabKind === "assets") {
		return null;
	}
	return DATA_RETRIEVAL_REF_RESOURCE_DEFS.find((d) => d.id === tabKind) ?? null;
}

/** Tab kinds shown on the Data Retrieval page (registry tabs + related assets). */
export const DATA_RETRIEVAL_TAB_KINDS: readonly DataRetrievalTabKind[] = [
	...DATA_RETRIEVAL_REF_RESOURCE_DEFS.map((d) => d.id),
	"assets",
];

export function getEvidenceTabMeta(tab: DataRetrievalTabKind): EvidenceTabMeta {
	if (tab === "assets") {
		return RELATED_ASSETS_EVIDENCE_TAB;
	}
	const def = getRefResourceDefByTabKind(tab);
	if (!def) {
		throw new Error(`Unknown evidence tab: ${tab}`);
	}
	return def.tab;
}

/** Ref lists for RCA source-ref badge validation (`ValidSourceRefsProvider`). */
export function rcaSourceRefInstancesFromEvidence(
	evidence: ParsedEvidence
): Partial<Record<DataRetrievalRefResourceId, readonly InstanceRef[]>> {
	const instances: Partial<
		Record<DataRetrievalRefResourceId, readonly InstanceRef[]>
	> = {};
	for (const def of RCA_REF_RESOURCE_DEFS) {
		instances[def.id] = evidence[def.id];
	}
	return instances;
}

export function parsedEvidenceCountForTab(
	tab: DataRetrievalTabKind,
	evidence: ParsedEvidence
): number {
	if (tab === "assets") {
		return evidence.assets.length;
	}
	return evidence[tab].length;
}

export function hasAnyParsedEvidence(evidence: ParsedEvidence): boolean {
	if (evidence.assets.length > 0) {
		return true;
	}
	return DATA_RETRIEVAL_REF_RESOURCE_DEFS.some(
		(def) => evidence[def.id].length > 0
	);
}

function toInstanceRef(item: unknown): InstanceRef | null {
	if (!item || typeof item !== "object") return null;
	const record = item as Record<string, unknown>;
	const space = typeof record.space === "string" ? record.space : "";
	const externalId =
		(typeof record.externalId === "string" ? record.externalId : null) ??
		(typeof record.external_id === "string" ? record.external_id : null);
	if (!space || !externalId) return null;

	return {
		space,
		externalId,
		name: typeof record.name === "string" ? record.name : undefined,
		description:
			typeof record.description === "string" ? record.description : undefined,
	};
}

function toRefs(value: unknown): InstanceRef[] {
	if (!Array.isArray(value)) return [];
	return dedupeByKey(
		value
			.map(toInstanceRef)
			.filter((item): item is InstanceRef => item !== null),
		instanceKey
	);
}

export class EvidenceAgentParseError extends Error {
	constructor(message = "Data retrieval agent returned an unparseable reply") {
		super(message);
		this.name = "EvidenceAgentParseError";
	}
}

const RECOGNISED_EVIDENCE_JSON_KEYS: readonly string[] = [
	...DATA_RETRIEVAL_REF_RESOURCE_DEFS.map((def) => def.agentJsonKey),
	...RELATED_ENTITIES_AGENT_DEF.agentJsonKeys,
];

export function parseEvidenceAgentPayload(
	payload: Record<string, unknown>,
	seed?: { space: string; externalId: string },
	config?: AppConfig
): ParsedEvidence {
	const hasRecognisedKey = RECOGNISED_EVIDENCE_JSON_KEYS.some(
		(key) => key in payload
	);
	if (!hasRecognisedKey) {
		throw new EvidenceAgentParseError(
			"Data retrieval agent reply contained no recognised evidence keys"
		);
	}

	const { limits } = resolveAppConfig(config);
	const result = createEmptyParsedEvidence();

	for (const def of DATA_RETRIEVAL_REF_RESOURCE_DEFS) {
		const refs = toRefs(payload[def.agentJsonKey]);
		if (def.id === "files") {
			result[def.id] = refs.slice(0, limits.evidenceMaxFiles);
		} else if (def.id === "timeSeries") {
			result[def.id] = refs.slice(0, limits.evidenceMaxTimeSeries);
		} else {
			result[def.id] = refs;
		}
	}

	const relatedParsed = parseRelatedAssetsFromAgentPayload(payload);
	const hydrated = seed
		? hydrateRelatedAssetRefs(relatedParsed, seed)
		: relatedParsed;
	result.assets = dedupeByKey(
		hydrated.map(toEvidenceRelatedAssetRef),
		instanceKey
	).slice(0, limits.evidenceMaxRelated);

	return result;
}

export function getEvidenceRetrievalAgentJsonKeys(): string[] {
	return [
		...DATA_RETRIEVAL_REF_RESOURCE_DEFS.map((def) => def.agentJsonKey),
		RELATED_ENTITIES_AGENT_DEF.agentJsonKeys[0],
	];
}

export function buildEvidenceRetrievalBucketPromptLines(): string[] {
	return [
		...DATA_RETRIEVAL_REF_RESOURCE_DEFS.map(
			(def) => `- ${def.agentJsonKey} → ${def.instanceKind} instances only`
		),
		RELATED_ENTITIES_AGENT_DEF.promptLine,
	];
}
