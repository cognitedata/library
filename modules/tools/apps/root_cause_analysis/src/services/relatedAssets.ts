/**
 * Related hierarchy entities returned by the data-retrieval agent
 * (`related_entities` / legacy `related_assets`).
 */

import type { RelatedAssetInstanceType } from '@/services/cdfViews';
import type { InstanceRef } from '@/services/dataRetrievalTypes';
import type { RelatedAssetRef } from '@/types/evidence';
import type { InstanceDirectRef } from '@/utils/cdfDirectRef';

export type { InstanceDirectRef };

export type RelatedEntityType = 'asset' | 'floc' | 'equipmentTag' | 'equipment';

/** Agent-parsed related entity before mapping to a CDF view type. */
export interface ParsedRelatedEntityRef extends InstanceRef {
  entityType?: RelatedEntityType;
}

export interface EnrichedRelatedAsset extends ParsedRelatedEntityRef {
  entityType: RelatedEntityType;
  properties: Record<string, unknown>;
}

export const RELATED_ENTITY_LABELS: Record<RelatedEntityType, string> = {
  asset: 'Asset',
  floc: 'FLOC',
  equipmentTag: 'Equipment Tag',
  equipment: 'Equipment',
};

export interface RelatedEntityTypeDef {
  readonly entityType: RelatedEntityType;
  readonly agentTypes: readonly string[];
  readonly nestedJsonKeys: readonly string[];
  readonly relatedAssetInstanceType: RelatedAssetInstanceType;
  readonly cdfSourceRefType?: 'asset' | 'equipment';
}

const RELATED_ENTITY_TYPE_DEFS_CONST = [
  {
    entityType: 'asset',
    agentTypes: ['asset'],
    nestedJsonKeys: [],
    relatedAssetInstanceType: 'asset',
    cdfSourceRefType: 'asset',
  },
  {
    entityType: 'equipment',
    agentTypes: ['equipment'],
    nestedJsonKeys: ['equipment'],
    relatedAssetInstanceType: 'equipment',
    cdfSourceRefType: 'equipment',
  },
  {
    entityType: 'floc',
    agentTypes: ['functionallocation', 'functionalLocation'],
    nestedJsonKeys: ['functional_locations', 'functionalLocations'],
    relatedAssetInstanceType: 'asset',
  },
  {
    entityType: 'equipmentTag',
    agentTypes: ['equipmenttag', 'equipmentTag'],
    nestedJsonKeys: ['equipment_tags', 'equipmentTags'],
    relatedAssetInstanceType: 'asset',
  },
] as const satisfies readonly RelatedEntityTypeDef[];

export const RELATED_ENTITY_TYPE_DEFS: readonly RelatedEntityTypeDef[] =
  RELATED_ENTITY_TYPE_DEFS_CONST;

const AGENT_TYPE_TO_ENTITY_TYPE = new Map<string, RelatedEntityType>(
  RELATED_ENTITY_TYPE_DEFS.flatMap((def) =>
    def.agentTypes.map((agentType) => [
      agentType.toLowerCase().replace(/[\s_-]+/g, ''),
      def.entityType,
    ]),
  ),
);

/** @deprecated Use {@link RELATED_ENTITY_TYPE_DEFS} */
export const AGENT_ASSET_TYPE: Record<RelatedEntityType, string> = {
  asset: 'asset',
  floc: 'functionalLocation',
  equipmentTag: 'equipmentTag',
  equipment: 'equipment',
};

export interface AgentAssetsAndEquipmentRef {
  space: string;
  externalId: string;
  type: string;
  name?: string;
  description?: string;
  parentRef?: InstanceDirectRef;
  /** Functional-location hierarchy path (external ids), when available from CDF. */
  path?: string[];
}

export function toAgentAssetType(entityType: RelatedEntityType): string {
  return AGENT_ASSET_TYPE[entityType];
}

export function toAgentAssetsAndEquipmentRef(
  asset: EnrichedRelatedAsset,
): AgentAssetsAndEquipmentRef {
  return {
    space: asset.space,
    externalId: asset.externalId,
    type: toAgentAssetType(asset.entityType),
    ...(asset.name ? { name: asset.name } : {}),
    ...(asset.description ? { description: asset.description } : {}),
  };
}

export function normalizeEntityType(raw: unknown): RelatedEntityType | undefined {
  if (typeof raw !== 'string' || !raw.trim()) return undefined;
  const key = raw.trim().toLowerCase().replace(/[\s_-]+/g, '');
  return AGENT_TYPE_TO_ENTITY_TYPE.get(key);
}

/** When the agent omits `type`, infer from common external-id prefixes. */
export function inferEntityTypeFromExternalId(
  externalId: string,
): RelatedEntityType | undefined {
  const id = externalId.trim().toUpperCase();
  if (id.startsWith('EQTAG-') || id.startsWith('EQTAG')) {
    return 'equipmentTag';
  }
  if (id.startsWith('EQT-') || id.startsWith('EQT')) {
    return 'equipment';
  }
  if (id.startsWith('CXR-') || id.startsWith('FLOC-') || id.includes('FLOC')) {
    return 'floc';
  }
  return undefined;
}

export function resolveRelatedEntityType(
  explicitType: unknown,
  externalId: string,
): RelatedEntityType | undefined {
  return normalizeEntityType(explicitType) ?? inferEntityTypeFromExternalId(externalId);
}

export function entityTypeFromViewExternalId(
  viewExternalId: string | undefined,
): RelatedEntityType | undefined {
  if (!viewExternalId) return undefined;
  const key = viewExternalId.replace(/[\s_-]+/g, '').toLowerCase();
  return AGENT_TYPE_TO_ENTITY_TYPE.get(key);
}

export function getRelatedAssetInstanceType(
  entityType: RelatedEntityType,
): RelatedAssetInstanceType {
  const def = RELATED_ENTITY_TYPE_DEFS.find((candidate) => candidate.entityType === entityType);
  if (!def) {
    throw new Error(`No related asset instance type for entity: ${entityType}`);
  }
  return def.relatedAssetInstanceType;
}

export function toEvidenceRelatedAssetRef(ref: ParsedRelatedEntityRef): RelatedAssetRef {
  const entityType =
    ref.entityType ?? inferEntityTypeFromExternalId(ref.externalId) ?? 'asset';
  return {
    space: ref.space,
    externalId: ref.externalId,
    ...(ref.name ? { name: ref.name } : {}),
    ...(ref.description ? { description: ref.description } : {}),
    type: getRelatedAssetInstanceType(entityType),
  };
}

function toRelatedRef(item: unknown): ParsedRelatedEntityRef | null {
  if (!item || typeof item !== 'object') return null;
  const record = item as Record<string, unknown>;
  const space = typeof record.space === 'string' ? record.space : '';
  const externalId =
    (typeof record.externalId === 'string' ? record.externalId : null) ??
    (typeof record.external_id === 'string' ? record.external_id : null) ??
    (typeof record.name === 'string' && record.name.trim() ? record.name.trim() : null);
  if (!externalId) return null;

  const name = typeof record.name === 'string' ? record.name : undefined;
  const description =
    typeof record.description === 'string' ? record.description : undefined;
  const entityType = resolveRelatedEntityType(record.type, externalId);

  return {
    space,
    externalId,
    ...(name ? { name } : {}),
    ...(description ? { description } : {}),
    ...(entityType ? { entityType } : {}),
  };
}

export function toFallbackEnrichedRelatedAsset(
  ref: ParsedRelatedEntityRef,
): EnrichedRelatedAsset {
  const entityType =
    ref.entityType ?? inferEntityTypeFromExternalId(ref.externalId) ?? 'asset';
  return {
    space: ref.space,
    externalId: ref.externalId,
    name: ref.name ?? ref.externalId,
    description: ref.description,
    entityType,
    properties: {},
  };
}

function mergeRelatedAssetRefs(
  ...lists: Array<ParsedRelatedEntityRef[] | undefined>
): ParsedRelatedEntityRef[] {
  const seen = new Set<string>();
  const refs: ParsedRelatedEntityRef[] = [];

  for (const list of lists) {
    if (!list) continue;
    for (const ref of list) {
      const key = `${ref.space}:${ref.externalId}`;
      if (seen.has(key)) continue;
      seen.add(key);
      refs.push(ref);
    }
  }

  return refs;
}

function parseRelatedAssetList(
  items: unknown,
  defaultEntityType?: RelatedEntityType,
): ParsedRelatedEntityRef[] {
  if (!Array.isArray(items)) return [];

  const seen = new Set<string>();
  const refs: ParsedRelatedEntityRef[] = [];

  for (const item of items) {
    const ref = toRelatedRef(item);
    if (!ref) continue;
    if (!ref.entityType && defaultEntityType) {
      ref.entityType = defaultEntityType;
    }
    const key = `${ref.space}:${ref.externalId}`;
    if (seen.has(key)) continue;
    seen.add(key);
    refs.push(ref);
  }

  return refs;
}

function parseRelatedEntitiesField(value: unknown): ParsedRelatedEntityRef[] {
  if (Array.isArray(value)) {
    return parseRelatedAssetList(value);
  }
  if (!value || typeof value !== 'object') return [];

  const record = value as Record<string, unknown>;
  const parts: ParsedRelatedEntityRef[][] = [];

  for (const def of RELATED_ENTITY_TYPE_DEFS) {
    for (const key of def.nestedJsonKeys) {
      const list = record[key];
      if (Array.isArray(list)) {
        parts.push(parseRelatedAssetList(list, def.entityType));
      }
    }
  }

  if (Array.isArray(record.expanded_entities)) {
    parts.push(parseRelatedAssetList(record.expanded_entities));
  }

  return mergeRelatedAssetRefs(...parts);
}

function parsePrimaryFlocRef(value: unknown): ParsedRelatedEntityRef | null {
  if (!value || typeof value !== 'object') return null;
  const ref = toRelatedRef(value);
  if (!ref) return null;
  return { ...ref, entityType: ref.entityType ?? 'floc' };
}

export function parseRelatedAssetsFromAgentPayload(
  parsed: Record<string, unknown>,
): ParsedRelatedEntityRef[] {
  const relatedEntities = parsed.related_entities ?? parsed.related_assets;
  const primaryFloc = parsePrimaryFlocRef(parsed.primary_floc);
  return mergeRelatedAssetRefs(
    parseRelatedEntitiesField(relatedEntities),
    parseRelatedAssetList(parsed.expanded_entities),
    parseRelatedAssetList(parsed.functional_locations, 'floc'),
    primaryFloc ? [primaryFloc] : undefined,
  );
}

/**
 * Backfill instance space on agent-parsed related assets when the LLM omitted
 * `space` (common for primary_floc / related_entities). Uses the navigation
 * primary asset's instance space — not a CDF default.
 */
export function hydrateRelatedAssetRefs(
  assets: ParsedRelatedEntityRef[],
  primary: { space: string; externalId: string },
): ParsedRelatedEntityRef[] {
  const primarySpace = primary.space.trim();
  if (!primarySpace) return assets;

  return assets.map((ref) =>
    ref.space.trim() ? ref : { ...ref, space: primarySpace },
  );
}
