/**
 * Registry of instance-ref resource types returned by the data retrieval agent.
 *
 * When adding a type, extend {@link DATA_RETRIEVAL_REF_RESOURCE_DEFS} and follow the
 * checklist in `specs/004-data-retrieval/spec.md` (Registry section).
 */

import type { InstanceKind, RelatedAssetInstanceType } from '@/services/cdfViews';
import type { EnrichedInstance } from '@/services/fetchInstanceDetails';
import type { FileCategoryInfo } from '@/services/fileCategory';
import {
  hydrateRelatedAssetRefs,
  parseRelatedAssetsFromAgentPayload,
  toEvidenceRelatedAssetRef,
} from '@/services/relatedAssets';
import type { RelatedAssetRef } from '@/types/evidence';

export interface InstanceRef {
  space: string;
  externalId: string;
  name?: string;
  description?: string;
  sourceUnit?: string;
  fileCategory?: FileCategoryInfo;
  /** App-assigned category when CDF has no CogniteFileCategory. */
  syntheticFileCategory?: FileCategoryInfo;
}

/** cdf-source-ref URL segment for registry evidence types. */
export type RegistryCdfSourceRefType = 'timeseries' | 'file' | 'workorder' | 'notification';

/** cdf-source-ref URL segment for related assets/equipment (non-registry). */
export type RelatedAssetSourceRefType = 'asset' | 'equipment';

/** cdf-source-ref URL segment (https://cdf-source-ref/<segment>/…). */
export type CdfSourceRefType = RegistryCdfSourceRefType | RelatedAssetSourceRefType;

export const RELATED_ASSET_SOURCE_REF_TYPES = ['asset', 'equipment'] as const satisfies readonly RelatedAssetSourceRefType[];

export function isRelatedAssetSourceRefType(
  type: CdfSourceRefType,
): type is RelatedAssetSourceRefType {
  return type === 'asset' || type === 'equipment';
}

export function isRegistryCdfSourceRefType(
  type: CdfSourceRefType,
): type is RegistryCdfSourceRefType {
  return !isRelatedAssetSourceRefType(type);
}

export function sourceRefTypeToRelatedAssetInstanceType(
  type: RelatedAssetSourceRefType,
): RelatedAssetInstanceType {
  return type;
}

export type PreviewTier = 'instance' | 'custom';

/** Icon key for evidence tabs — resolve to a React component in `evidenceTabUi.ts`. */
export type EvidenceTabIconKey = 'file' | 'chart' | 'clipboard' | 'bell' | 'tool';

export interface EvidenceTabMeta {
  icon: EvidenceTabIconKey;
  label: string;
  emptyLabel: string;
}

/** Shape used by `satisfies` on the registry const (avoids circular tabKind types). */
type PreviewDefMetaShape = {
  tier: PreviewTier;
  tabKind?: string;
  customPluginId?: 'file' | 'chart';
};

type RcaPromptMeta = {
  sectionLabel: string;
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
  readonly preview: PreviewDefMetaShape;
  readonly rcaPrompt?: RcaPromptMeta;
};

const DATA_RETRIEVAL_REF_RESOURCE_DEFS_CONST = [
  {
    id: 'files',
    agentJsonKey: 'files',
    instanceKind: 'file',
    cdfSourceRefType: 'file',
    feedsRca: true,
    tab: {
      icon: 'file',
      label: 'Files',
      emptyLabel: 'No files were returned for this asset.',
    },
    preview: { tier: 'custom', tabKind: 'files', customPluginId: 'file' },
    rcaPrompt: {
      sectionLabel: 'FILES',
      sourceRefLinkLabel: 'Files',
      sourceRefDisplayHint: 'Display Name - Description',
    },
  },
  {
    id: 'timeSeries',
    agentJsonKey: 'time_series',
    instanceKind: 'timeSeries',
    cdfSourceRefType: 'timeseries',
    feedsRca: true,
    tab: {
      icon: 'chart',
      label: 'Time series',
      emptyLabel: 'No time series were returned for this asset.',
    },
    preview: {
      tier: 'custom',
      tabKind: 'timeSeries',
      customPluginId: 'chart',
    },
    rcaPrompt: {
      sectionLabel: 'TIME SERIES',
      sourceRefLinkLabel: 'Timeseries',
      sourceRefDisplayHint: 'Display Name - Description',
    },
  },
  {
    id: 'workOrders',
    agentJsonKey: 'work_orders',
    instanceKind: 'workOrder',
    cdfSourceRefType: 'workorder',
    feedsRca: true,
    tab: {
      icon: 'clipboard',
      label: 'Work orders',
      emptyLabel: 'No work orders were returned for this asset.',
    },
    preview: { tier: 'instance', tabKind: 'workOrders' },
    rcaPrompt: {
      sectionLabel: 'WORK ORDERS',
      sourceRefLinkLabel: 'Work Orders',
      sourceRefDisplayHint: 'Display Name',
    },
  },
  {
    id: 'notifications',
    agentJsonKey: 'notifications',
    instanceKind: 'notification',
    cdfSourceRefType: 'notification',
    feedsRca: true,
    tab: {
      icon: 'bell',
      label: 'Notifications',
      emptyLabel: 'No notifications were returned for this asset.',
    },
    preview: { tier: 'instance', tabKind: 'notifications' },
    rcaPrompt: {
      sectionLabel: 'NOTIFICATIONS',
      sourceRefLinkLabel: 'Notifications',
      sourceRefDisplayHint: 'Display Name',
    },
  },
] as const satisfies readonly DataRetrievalRefResourceDefShape[];

/** Non-tab bucket: related hierarchy entities from the data-retrieval agent. */
export const RELATED_ENTITIES_AGENT_DEF = {
  agentJsonKeys: ['related_entities', 'related_assets'] as const,
  parsedEvidenceKey: 'assets' as const,
  promptLine:
    '- related_entities → CogniteAsset instances only; equipment-like children use the equipment type (legacy key: related_assets)',
} as const;

export type DataRetrievalRefResourceDef =
  (typeof DATA_RETRIEVAL_REF_RESOURCE_DEFS_CONST)[number];

/** `instanceKind` values for registry rows with `preview.tier: 'instance'`. */
export type InstancePreviewKind = Extract<
  DataRetrievalRefResourceDef,
  { preview: { tier: 'instance' } }
>['instanceKind'];

export const DATA_RETRIEVAL_REF_RESOURCE_DEFS: readonly DataRetrievalRefResourceDef[] =
  DATA_RETRIEVAL_REF_RESOURCE_DEFS_CONST;


export const INSTANCE_PREVIEW_RESOURCE_DEFS = DATA_RETRIEVAL_REF_RESOURCE_DEFS.filter(
  (def): def is DataRetrievalRefResourceDef & { preview: { tier: 'instance' } } =>
    def.preview.tier === 'instance',
);

const INSTANCE_PREVIEW_KIND_SET = new Set<InstancePreviewKind>(
  INSTANCE_PREVIEW_RESOURCE_DEFS.map((def) => def.instanceKind as InstancePreviewKind),
);

export function isInstancePreviewKind(value: string): value is InstancePreviewKind {
  return INSTANCE_PREVIEW_KIND_SET.has(value as InstancePreviewKind);
}

/** Preview panel `kind` for registry ref resources (excludes related assets). */
export type RegistryPreviewTargetKind = 'file' | 'timeSeries' | InstancePreviewKind;

export type EvidencePreviewTarget =
  | { kind: RegistryPreviewTargetKind; ref: InstanceRef }
  | { kind: 'relatedAsset'; ref: RelatedAssetRef };

export function previewTargetKindForRefResourceDef(
  def: DataRetrievalRefResourceDef,
): RegistryPreviewTargetKind {
  if (def.preview.tier === 'custom') {
    return def.preview.customPluginId === 'chart' ? 'timeSeries' : 'file';
  }
  return def.instanceKind;
}

export function getRefResourceDefForPreviewTargetKind(
  kind: RegistryPreviewTargetKind,
): DataRetrievalRefResourceDef {
  const def = DATA_RETRIEVAL_REF_RESOURCE_DEFS.find(
    (candidate) => previewTargetKindForRefResourceDef(candidate) === kind,
  );
  if (!def) {
    throw new Error(`Unknown preview target kind: ${kind}`);
  }
  return def;
}

export function buildEvidencePreviewTarget(
  resourceKind: DataRetrievalResourceKind,
  ref: InstanceRef | RelatedAssetRef,
): EvidencePreviewTarget {
  if (resourceKind === 'assets') {
    return { kind: 'relatedAsset', ref: ref as RelatedAssetRef };
  }
  const def = getRefResourceDef(resourceKind);
  return { kind: previewTargetKindForRefResourceDef(def), ref };
}

export function tabKindForPreviewTargetKind(
  kind: EvidencePreviewTarget['kind'],
): DataRetrievalTabKind {
  if (kind === 'relatedAsset') {
    return 'assets';
  }
  const tabKind = getRefResourceDefForPreviewTargetKind(kind).preview.tabKind;
  if (!tabKind) {
    throw new Error(`Preview target kind has no tab: ${kind}`);
  }
  return tabKind;
}

export const ALL_CDF_SOURCE_REF_TYPES: readonly CdfSourceRefType[] = [
  ...DATA_RETRIEVAL_REF_RESOURCE_DEFS.map((def) => def.cdfSourceRefType),
  ...RELATED_ASSET_SOURCE_REF_TYPES,
];

export type DataRetrievalRefResourceId =
  (typeof DATA_RETRIEVAL_REF_RESOURCE_DEFS_CONST)[number]['id'];

export type DataRetrievalResourceKind = DataRetrievalRefResourceId | 'assets';

export type DataRetrievalTabKind = DataRetrievalResourceKind;

export interface PreviewDefMeta {
  tier: PreviewTier;
  tabKind?: DataRetrievalTabKind;
  customPluginId?: 'file' | 'chart';
}

/** Tab chrome for related assets (not in {@link DATA_RETRIEVAL_REF_RESOURCE_DEFS}). */
export const RELATED_ASSETS_EVIDENCE_TAB = {
  icon: 'tool',
  label: 'Related assets',
  emptyLabel: 'No related equipment or assets were returned.',
} as const satisfies EvidenceTabMeta;

export interface ParsedEvidenceRefs {
  files: InstanceRef[];
  timeSeries: InstanceRef[];
  workOrders: InstanceRef[];
  notifications: InstanceRef[];
}

export interface ParsedEvidence extends ParsedEvidenceRefs {
  assets: RelatedAssetRef[];
}

export interface EnrichedEvidenceRefs {
  files: EnrichedInstance[];
  timeSeries: EnrichedInstance[];
  workOrders: EnrichedInstance[];
  notifications: EnrichedInstance[];
}

export interface EnrichedEvidence extends EnrichedEvidenceRefs {
  assets: RelatedAssetRef[];
}

export type RefResourceListId = keyof EnrichedEvidenceRefs;

type AssertRegistryMatchesParsedRefs =
  DataRetrievalRefResourceId extends keyof ParsedEvidenceRefs
    ? keyof ParsedEvidenceRefs extends DataRetrievalRefResourceId
      ? true
      : never
    : never;

type AssertRegistryMatchesEnrichedRefs =
  DataRetrievalRefResourceId extends keyof EnrichedEvidenceRefs
    ? keyof EnrichedEvidenceRefs extends DataRetrievalRefResourceId
      ? true
      : never
    : never;

type _RegistrySyncCheck = [
  AssertRegistryMatchesParsedRefs,
  AssertRegistryMatchesEnrichedRefs,
] extends [true, true]
  ? true
  : never;

type _EnsureRegistrySync = _RegistrySyncCheck;
const _registrySyncCheck = true satisfies _EnsureRegistrySync;
void _registrySyncCheck;

type AssertRegistryInstanceKindsInViews =
  DataRetrievalRefResourceDef['instanceKind'] extends InstanceKind ? true : never;

const _instanceKindSyncCheck = true satisfies AssertRegistryInstanceKindsInViews;
void _instanceKindSyncCheck;

function createEmptyParsedRefs(): ParsedEvidenceRefs {
  const refs = {} as ParsedEvidenceRefs;
  for (const def of DATA_RETRIEVAL_REF_RESOURCE_DEFS) {
    refs[def.id] = [];
  }
  return refs;
}

function createEmptyRefResourceKeyLists(): Record<DataRetrievalRefResourceId, string[]> {
  const lists = {} as Record<DataRetrievalRefResourceId, string[]>;
  for (const def of DATA_RETRIEVAL_REF_RESOURCE_DEFS) {
    lists[def.id] = [];
  }
  return lists;
}

export function createEmptyParsedEvidence(): ParsedEvidence {
  return {
    ...createEmptyParsedRefs(),
    assets: [],
  };
}

export function createEmptyRemovedFromDataRetrieval(): Record<
  DataRetrievalResourceKind,
  string[]
> {
  return { ...createEmptyRefResourceKeyLists(), assets: [] };
}

export function getRefResourceDef(id: DataRetrievalRefResourceId): DataRetrievalRefResourceDef {
  const def = DATA_RETRIEVAL_REF_RESOURCE_DEFS.find((d) => d.id === id);
  if (!def) {
    throw new Error(`Unknown data retrieval ref resource: ${id}`);
  }
  return def;
}

export function getRefResourceBySourceRefType(
  type: RegistryCdfSourceRefType,
): DataRetrievalRefResourceDef {
  const def = DATA_RETRIEVAL_REF_RESOURCE_DEFS.find((d) => d.cdfSourceRefType === type);
  if (!def) {
    throw new Error(`Unknown cdf-source-ref type: ${type}`);
  }
  return def;
}

export function cdfSourceRefTypeToInstanceKind(type: RegistryCdfSourceRefType): InstanceKind {
  return getRefResourceBySourceRefType(type).instanceKind;
}

export function cdfSourceRefTypeToCacheKind(
  type: RegistryCdfSourceRefType,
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
  primaryAsset?: PrimaryAssetSourceRef | null,
): readonly RelatedAssetRef[] {
  const seen = new Set<string>();
  const result: RelatedAssetRef[] = [];

  const add = (ref: RelatedAssetRef) => {
    if (!ref.space || !ref.externalId) return;
    const key = `${ref.space}:${ref.externalId}`;
    if (seen.has(key)) return;
    seen.add(key);
    result.push(ref);
  };

  if (primaryAsset?.space && primaryAsset.externalId) {
    add({
      space: primaryAsset.space,
      externalId: primaryAsset.externalId,
      type: 'asset',
      ...(primaryAsset.name ? { name: primaryAsset.name } : {}),
      ...(primaryAsset.description ? { description: primaryAsset.description } : {}),
    });
  }

  for (const asset of evidence.assets) {
    add(asset);
  }

  return result;
}

export const RCA_REF_RESOURCE_DEFS = DATA_RETRIEVAL_REF_RESOURCE_DEFS.filter((d) => d.feedsRca);

export type PreviewPluginId = DataRetrievalRefResourceId | 'relatedAsset';

export function previewPluginIdForTab(tabKind: DataRetrievalTabKind): PreviewPluginId {
  if (tabKind === 'assets') {
    return 'relatedAsset';
  }
  const def = DATA_RETRIEVAL_REF_RESOURCE_DEFS.find(
    (d) => 'tabKind' in d.preview && d.preview.tabKind === tabKind,
  );
  if (!def) {
    throw new Error(`No preview plugin for tab: ${tabKind}`);
  }
  return def.id;
}

export function getRefResourceDefByTabKind(
  tabKind: DataRetrievalTabKind,
): DataRetrievalRefResourceDef | null {
  if (tabKind === 'assets') {
    return null;
  }
  return (
    DATA_RETRIEVAL_REF_RESOURCE_DEFS.find(
      (d) => 'tabKind' in d.preview && d.preview.tabKind === tabKind,
    ) ?? null
  );
}

/** Tab kinds shown on the Data Retrieval page (registry tabs + related assets). */
export const DATA_RETRIEVAL_TAB_KINDS: readonly DataRetrievalTabKind[] = [
  ...DATA_RETRIEVAL_REF_RESOURCE_DEFS.filter(
    (d): d is DataRetrievalRefResourceDef & { preview: { tabKind: DataRetrievalTabKind } } =>
      'tabKind' in d.preview && d.preview.tabKind !== undefined,
  ).map((d) => d.preview.tabKind),
  'assets',
];

export function getEvidenceTabMeta(tab: DataRetrievalTabKind): EvidenceTabMeta {
  if (tab === 'assets') {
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
  evidence: ParsedEvidence,
): Partial<Record<DataRetrievalRefResourceId, readonly InstanceRef[]>> {
  const instances: Partial<Record<DataRetrievalRefResourceId, readonly InstanceRef[]>> = {};
  for (const def of RCA_REF_RESOURCE_DEFS) {
    instances[def.id] = evidence[def.id];
  }
  return instances;
}

export function parsedEvidenceCountForTab(
  tab: DataRetrievalTabKind,
  evidence: ParsedEvidence,
): number {
  if (tab === 'assets') {
    return evidence.assets.length;
  }
  return evidence[tab].length;
}

export function hasAnyParsedEvidence(evidence: ParsedEvidence): boolean {
  if (evidence.assets.length > 0) {
    return true;
  }
  return DATA_RETRIEVAL_REF_RESOURCE_DEFS.some((def) => evidence[def.id].length > 0);
}

function toInstanceRef(item: unknown): InstanceRef | null {
  if (!item || typeof item !== 'object') return null;
  const record = item as Record<string, unknown>;
  const space = typeof record.space === 'string' ? record.space : '';
  const externalId =
    (typeof record.externalId === 'string' ? record.externalId : null) ??
    (typeof record.external_id === 'string' ? record.external_id : null);
  if (!space || !externalId) return null;

  return {
    space,
    externalId,
    name: typeof record.name === 'string' ? record.name : undefined,
    description: typeof record.description === 'string' ? record.description : undefined,
  };
}

function dedupeRefs<T extends InstanceRef>(items: T[]): T[] {
  const seen = new Set<string>();
  const result: T[] = [];
  for (const item of items) {
    const key = `${item.space}:${item.externalId}`;
    if (seen.has(key)) continue;
    seen.add(key);
    result.push(item);
  }
  return result;
}

function toRefs(value: unknown): InstanceRef[] {
  if (!Array.isArray(value)) return [];
  return dedupeRefs(
    value.map(toInstanceRef).filter((item): item is InstanceRef => item !== null),
  );
}

export function parseEvidenceAgentPayload(
  payload: Record<string, unknown>,
  seed?: { space: string; externalId: string },
): ParsedEvidence {
  const result = createEmptyParsedEvidence();

  for (const def of DATA_RETRIEVAL_REF_RESOURCE_DEFS) {
    result[def.id] = toRefs(payload[def.agentJsonKey]);
  }

  const relatedParsed = parseRelatedAssetsFromAgentPayload(payload);
  const hydrated = seed ? hydrateRelatedAssetRefs(relatedParsed, seed) : relatedParsed;
  result.assets = dedupeRefs(hydrated.map(toEvidenceRelatedAssetRef));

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
      (def) => `- ${def.agentJsonKey} → ${def.instanceKind} instances only`,
    ),
    RELATED_ENTITIES_AGENT_DEF.promptLine,
  ];
}
