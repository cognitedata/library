/**
 * Compact catalog of CDF instances available for RCA canvas population.
 */

import type { CachedSourceRefs } from '@/hooks/useCachedSourceRefs';
import {
  DATA_RETRIEVAL_REF_RESOURCE_DEFS,
  type InstanceRef,
  type ParsedEvidence,
} from '@/services/dataRetrievalTypes';
import type { EnrichedInstance } from '@/services/fetchInstanceDetails';
import type { FileCategoryInfo } from '@/services/fileCategory';
import type { ResolvedAssetResult } from '@/services/notificationAssetAgent';
import {
  buildEquipmentTagLinks,
  type EquipmentTagLink,
} from '@/services/rcaCanvasLayoutOrdering';
import {
  type AgentAssetsAndEquipmentRef,
  type EnrichedRelatedAsset,
  toAgentAssetsAndEquipmentRef,
} from '@/services/relatedAssets';
import type { AssetSummary } from '@/types/asset';
import { type InstanceDirectRef, parseInstanceDirectRef } from '@/utils/cdfDirectRef';

const MAX_TIME_SERIES = 120;

/** Max time series placed in the primary-asset section of the RCA canvas. */
export const MAX_RCA_CANVAS_SUPPLEMENTARY_TIME_SERIES = 50;

/** Max files placed on the RCA industrial canvas (also surfaced in Data Retrieval UI). */
export const MAX_RCA_CANVAS_FILES = 80;

const MAX_WORK_ORDERS = 200;
const MAX_NOTIFICATIONS = 200;
const MAX_INCIDENTS = 200;
const MAX_RELATED_ASSETS = 80;
const MAX_LIMS_SAMPLE_POINTS = 40;
const MAX_LIMS_RESULTS = 120;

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

export interface LimsCatalogInstanceRef extends CatalogInstanceRef {
  /** Copied from EnrichedInstance.sourceSamplePoint when building the catalog. */
  sourceSamplePoint?: InstanceRef;
  value?: string | number;
  rawResult?: string;
  onSpec?: boolean;
  outOfRange?: boolean;
}

export interface LimsResultsBySamplePoint {
  samplePoint: CatalogInstanceRef;
  results: LimsCatalogInstanceRef[];
}

export type { EquipmentTagLink } from '@/services/rcaCanvasLayoutOrdering';
export type { InstanceDirectRef } from '@/utils/cdfDirectRef';

export interface RcaDataCatalog {
  primaryAsset: CatalogInstanceRef;
  assetsAndEquipment: AgentAssetsAndEquipmentRef[];
  equipmentTagLinks: EquipmentTagLink[];
  timeSeries: CatalogInstanceRef[];
  files: CatalogInstanceRef[];
  workOrders: CatalogInstanceRef[];
  notifications: CatalogInstanceRef[];
  incidents: CatalogInstanceRef[];
  limsSamplePoints: CatalogInstanceRef[];
  limsResults: LimsCatalogInstanceRef[];
}

function catalogLinkedAssetRefs(instance: EnrichedInstance): InstanceDirectRef[] {
  const refs = instance.linkedAssetRefs ? [...instance.linkedAssetRefs] : [];
  const functionalLocation = parseInstanceDirectRef(
    instance.properties.functionalLocation,
  );
  if (functionalLocation) {
    const key = catalogInstanceKey(
      functionalLocation.space,
      functionalLocation.externalId,
    );
    if (!refs.some((ref) => catalogInstanceKey(ref.space, ref.externalId) === key)) {
      refs.push(functionalLocation);
    }
  }
  return refs;
}

function catalogSourceUnit(instance: EnrichedInstance): string | undefined {
  if (instance.sourceUnit?.trim()) return instance.sourceUnit.trim();
  const props = instance.properties;
  if (typeof props.sourceUnit === 'string' && props.sourceUnit.trim()) {
    return props.sourceUnit.trim();
  }
  if (typeof props.engunits === 'string' && props.engunits.trim()) {
    return props.engunits.trim();
  }
  return undefined;
}

function toCatalogRef(instance: EnrichedInstance): CatalogInstanceRef {
  const sourceCreatedTime = instance.properties.sourceCreatedTime;
  const linkedAssetRefs = catalogLinkedAssetRefs(instance);
  const sourceUnit = catalogSourceUnit(instance);
  return {
    space: instance.space,
    externalId: instance.externalId,
    ...(instance.name ? { name: instance.name } : {}),
    ...(instance.description ? { description: instance.description } : {}),
    ...(sourceUnit ? { sourceUnit } : {}),
    ...(typeof sourceCreatedTime === 'string' && sourceCreatedTime.trim()
      ? { sourceCreatedTime }
      : {}),
    ...(linkedAssetRefs.length > 0 ? { linkedAssetRefs } : {}),
    ...(instance.fileCategory ? { fileCategory: instance.fileCategory } : {}),
  };
}

function toLimsCatalogRef(instance: EnrichedInstance): LimsCatalogInstanceRef {
  const base = toCatalogRef(instance);
  const props = instance.properties;
  return {
    ...base,
    ...(instance.sourceSamplePoint
      ? { sourceSamplePoint: instance.sourceSamplePoint }
      : {}),
    ...(props.value != null ? { value: props.value as string | number } : {}),
    ...(typeof props.rawResult === 'string' ? { rawResult: props.rawResult } : {}),
    ...(typeof props.onSpec === 'boolean' ? { onSpec: props.onSpec } : {}),
    ...(typeof props.outOfRange === 'boolean'
      ? { outOfRange: props.outOfRange }
      : {}),
  };
}

/** Normalize a CDF asset path to external-id segments. */
export function parseAssetPath(value: unknown): string[] | undefined {
  if (!Array.isArray(value) || value.length === 0) return undefined;

  const segments: string[] = [];
  for (const item of value) {
    if (typeof item === 'string' && item.trim()) {
      segments.push(item.trim());
      continue;
    }
    const ref = parseInstanceDirectRef(item);
    if (ref) {
      segments.push(ref.externalId);
    }
  }

  return segments.length > 0 ? segments : undefined;
}

export function buildRcaDataCatalog(
  resolvedAsset: ResolvedAssetResult,
  sourceRefs: CachedSourceRefs,
): RcaDataCatalog {
  const nameProp = resolvedAsset.properties.name;
  const descProp = resolvedAsset.properties.description;
  const primaryName =
    typeof nameProp === 'string'
      ? nameProp
      : typeof descProp === 'string'
        ? descProp
        : undefined;

  const relatedAssets = sourceRefs.assets.slice(0, MAX_RELATED_ASSETS);
  const assetsAndEquipment = relatedAssets.map((a: EnrichedRelatedAsset) => {
    const ref = toAgentAssetsAndEquipmentRef(a);
    const parentRef = parseInstanceDirectRef(a.properties.parent);
    const path = parseAssetPath(a.properties.path);
    return {
      ...ref,
      ...(parentRef ? { parentRef } : {}),
      ...(path ? { path } : {}),
    };
  });

  const primaryPath = parseAssetPath(resolvedAsset.properties.path);

  return {
    primaryAsset: {
      space: resolvedAsset.space,
      externalId: resolvedAsset.external_id,
      ...(primaryName ? { name: primaryName } : {}),
      ...(primaryPath ? { path: primaryPath } : {}),
    },
    assetsAndEquipment,
    equipmentTagLinks: buildEquipmentTagLinks(relatedAssets),
    timeSeries: sourceRefs.timeSeries
      .slice(0, MAX_TIME_SERIES)
      .map(toCatalogRef),
    files: sourceRefs.files.slice(0, MAX_RCA_CANVAS_FILES).map(toCatalogRef),
    workOrders: sourceRefs.workOrders
      .slice(0, MAX_WORK_ORDERS)
      .map(toCatalogRef),
    notifications: sourceRefs.notifications
      .slice(0, MAX_NOTIFICATIONS)
      .map(toCatalogRef),
    incidents: sourceRefs.incidents
      .slice(0, MAX_INCIDENTS)
      .map(toCatalogRef),
    limsSamplePoints: sourceRefs.limsSamplePoints
      .slice(0, MAX_LIMS_SAMPLE_POINTS)
      .map(toCatalogRef),
    limsResults: sourceRefs.limsResults
      .slice(0, MAX_LIMS_RESULTS)
      .map(toLimsCatalogRef),
  };
}

/** User-facing warning when the active file count exceeds the RCA canvas cap. */
export function buildRcaCanvasFileLimitWarning(
  activeFileCount: number,
  limit: number = MAX_RCA_CANVAS_FILES,
): string | null {
  if (activeFileCount <= limit) return null;
  const excess = activeFileCount - limit;
  return `The RCA industrial canvas can include at most ${limit} files. You currently have ${activeFileCount} active files — remove at least ${excess} on the Files tab before exporting your canvas.`;
}

/** Strip layout-only fields before serializing catalog entries for the LLM. */
function toPromptCatalogRef(
  ref: CatalogInstanceRef,
): Omit<CatalogInstanceRef, 'linkedAssetRefs'> {
  const { linkedAssetRefs: _linkedAssetRefs, ...promptRef } = ref;
  return promptRef;
}

function toPromptCatalogRefs(
  refs: CatalogInstanceRef[],
): Array<Omit<CatalogInstanceRef, 'linkedAssetRefs'>> {
  return refs.map(toPromptCatalogRef);
}

function isEquipmentOrTagType(type: string | undefined): boolean {
  const key = (type ?? '').toLowerCase().replace(/[\s_-]+/g, '');
  return key === 'equipment' || key === 'equipmenttag';
}

function linkedEquipmentForTimeSeries(
  timeSeries: CatalogInstanceRef,
  catalog: RcaDataCatalog,
): TimeSeriesSelectionPromptEntry['linkedEquipment'] {
  const assetByKey = new Map(
    catalog.assetsAndEquipment.map((asset) => [
      catalogInstanceKey(asset.space, asset.externalId),
      asset,
    ]),
  );

  const linked: NonNullable<TimeSeriesSelectionPromptEntry['linkedEquipment']> =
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
  catalog: RcaDataCatalog,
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
    catalog.primaryAsset.name
      ? `  name: ${catalog.primaryAsset.name}`
      : '',
    '',
    `=== RELATED ASSETS AND EQUIPMENT (${catalog.assetsAndEquipment.length}) ===`,
    JSON.stringify(catalog.assetsAndEquipment, null, 2),
    '',
    `=== AVAILABLE TIME SERIES (${catalog.timeSeries.length}) ===`,
    JSON.stringify(toPromptCatalogRefs(catalog.timeSeries), null, 2),
    '',
    `=== AVAILABLE FILES (${catalog.files.length}) ===`,
    JSON.stringify(toPromptCatalogRefs(catalog.files), null, 2),
    '',
    `=== WORK ORDERS (${catalog.workOrders.length}) ===`,
    JSON.stringify(toPromptCatalogRefs(catalog.workOrders), null, 2),
    '',
    `=== NOTIFICATIONS (${catalog.notifications.length}) ===`,
    JSON.stringify(toPromptCatalogRefs(catalog.notifications), null, 2),
    '',
    `=== INCIDENTS (${catalog.incidents.length}) ===`,
    JSON.stringify(toPromptCatalogRefs(catalog.incidents), null, 2),
    '',
    `=== LIMS SAMPLE POINTS (${catalog.limsSamplePoints.length}) ===`,
    JSON.stringify(toPromptCatalogRefs(catalog.limsSamplePoints), null, 2),
    '',
    `=== LIMS RESULTS (${catalog.limsResults.length}) ===`,
    JSON.stringify(
      catalog.limsResults.map((ref) => {
        const { linkedAssetRefs: _linkedAssetRefs, ...promptRef } = ref;
        return promptRef;
      }),
      null,
      2,
    ),
    '',
    'Use only space/externalId pairs from these lists. Work order IDs in prose may match externalId exactly or as a suffix.',
  ]
    .filter(Boolean)
    .join('\n');
}

export function catalogInstanceKey(space: string, externalId: string): string {
  return `${space}:${externalId}`;
}

export function groupLimsResultsBySamplePoint(
  catalog: RcaDataCatalog,
): LimsResultsBySamplePoint[] {
  return catalog.limsSamplePoints
    .map((samplePoint) => ({
      samplePoint,
      results: catalog.limsResults
        .filter(
          (result) =>
            result.sourceSamplePoint?.space === samplePoint.space &&
            result.sourceSamplePoint?.externalId === samplePoint.externalId,
        )
        .sort((a, b) => a.externalId.localeCompare(b.externalId)),
    }))
    .sort((a, b) =>
      (a.samplePoint.name ?? a.samplePoint.externalId).localeCompare(
        b.samplePoint.name ?? b.samplePoint.externalId,
      ),
    );
}

export function catalogPrimaryKey(catalog: RcaDataCatalog): string {
  return catalogInstanceKey(
    catalog.primaryAsset.space,
    catalog.primaryAsset.externalId,
  );
}

function isFunctionalLocation(type: string): boolean {
  const key = type.toLowerCase().replace(/[\s_-]+/g, '');
  return key === 'functionallocation' || key === 'floc';
}

function refsMatch(
  a: InstanceDirectRef,
  b: InstanceDirectRef | CatalogInstanceRef,
): boolean {
  return (
    a.space === b.space &&
    a.externalId === b.externalId
  );
}

export function getDirectChildFlocs(
  catalog: RcaDataCatalog,
): AgentAssetsAndEquipmentRef[] {
  const primary = catalog.primaryAsset;
  return catalog.assetsAndEquipment
    .filter(
      (asset) =>
        isFunctionalLocation(asset.type) &&
        asset.parentRef != null &&
        refsMatch(asset.parentRef, primary) &&
        !refsMatch(asset, primary),
    )
    .sort((a, b) => a.externalId.localeCompare(b.externalId));
}

export interface EquipmentPairForFloc {
  tag: AgentAssetsAndEquipmentRef;
  equipment: AgentAssetsAndEquipmentRef;
}

export function getEquipmentPairsForFloc(
  catalog: RcaDataCatalog,
  flocRef: CatalogInstanceRef,
): EquipmentPairForFloc[] {
  const tags = catalog.assetsAndEquipment.filter(
    (asset) =>
      asset.type === 'equipmentTag' &&
      asset.parentRef != null &&
      refsMatch(asset.parentRef, flocRef),
  );

  const assetByKey = new Map(
    catalog.assetsAndEquipment.map((a) => [
      catalogInstanceKey(a.space, a.externalId),
      a,
    ]),
  );

  const pairs: EquipmentPairForFloc[] = [];

  for (const tag of tags) {
    const link = catalog.equipmentTagLinks.find(
      (l) =>
        l.tagSpace === tag.space && l.tagExternalId === tag.externalId,
    );
    if (!link) continue;

    const equipment = assetByKey.get(
      catalogInstanceKey(link.equipmentSpace, link.equipmentExternalId),
    );
    if (!equipment || equipment.type !== 'equipment') continue;

    pairs.push({ tag, equipment });
  }

  return pairs.sort((a, b) =>
    a.tag.externalId.localeCompare(b.tag.externalId),
  );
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
  floc: AgentAssetsAndEquipmentRef | CatalogInstanceRef,
): CatalogInstanceRef {
  return {
    space: floc.space,
    externalId: floc.externalId,
    ...(floc.name ? { name: floc.name } : {}),
    ...('description' in floc && floc.description
      ? { description: floc.description }
      : {}),
    ...('path' in floc && floc.path ? { path: floc.path } : {}),
  };
}

function primaryPath(catalog: RcaDataCatalog): string[] {
  const fromPrimary = catalog.primaryAsset.path;
  if (fromPrimary && fromPrimary.length > 0) return fromPrimary;

  const match = catalog.assetsAndEquipment.find(
    (a) =>
      isFunctionalLocation(a.type) &&
      refsMatch(a, catalog.primaryAsset),
  );
  return match?.path ?? [catalog.primaryAsset.externalId];
}

function flocPath(
  catalog: RcaDataCatalog,
  floc: AgentAssetsAndEquipmentRef | CatalogInstanceRef,
): string[] {
  if (floc.path && floc.path.length > 0) return floc.path;

  const match = catalog.assetsAndEquipment.find(
    (a) => refsMatch(a, floc) && a.path && a.path.length > 0,
  );
  if (match?.path) return match.path;

  return [floc.externalId];
}

function parentChainDistance(
  catalog: RcaDataCatalog,
  floc: AgentAssetsAndEquipmentRef | CatalogInstanceRef,
): number | null {
  const primary = catalog.primaryAsset;
  if (refsMatch(floc, primary)) return 0;

  const byKey = new Map(
    catalog.assetsAndEquipment.map((a) => [
      catalogInstanceKey(a.space, a.externalId),
      a,
    ]),
  );

  let current: AgentAssetsAndEquipmentRef | CatalogInstanceRef | undefined =
    'type' in floc ? floc : byKey.get(catalogInstanceKey(floc.space, floc.externalId));
  let hops = 0;
  const seen = new Set<string>();

  while (current) {
    const key = catalogInstanceKey(current.space, current.externalId);
    if (seen.has(key)) return null;
    seen.add(key);

    if (refsMatch(current, primary)) return hops;

    const parentRef =
      'parentRef' in current ? current.parentRef : undefined;
    if (!parentRef) return null;

    hops++;
    current = byKey.get(catalogInstanceKey(parentRef.space, parentRef.externalId));
  }

  return null;
}

/** Tree distance from primary via path arrays; falls back to parentRef hops. */
export function computePathDistanceFromPrimary(
  catalog: RcaDataCatalog,
  floc: AgentAssetsAndEquipmentRef | CatalogInstanceRef,
): number {
  if (refsMatch(floc, catalog.primaryAsset)) return 0;

  const pPath = primaryPath(catalog);
  const fPath = flocPath(catalog, floc);

  if (pPath.length > 0 && fPath.length > 0) {
    const common = longestCommonPathPrefix(pPath, fPath);
    if (common > 0 || refsMatch(floc, catalog.primaryAsset)) {
      return (pPath.length - common) + (fPath.length - common);
    }
  }

  const chainDistance = parentChainDistance(catalog, floc);
  if (chainDistance != null) return chainDistance;

  return Number.MAX_SAFE_INTEGER;
}

export function getAllFlocsInCatalog(
  catalog: RcaDataCatalog,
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
      type: 'functionalLocation',
      ...(ref.name ? { name: ref.name } : {}),
      ...('description' in ref && ref.description
        ? { description: ref.description }
        : {}),
      ...('path' in ref && ref.path ? { path: ref.path } : {}),
      ...('parentRef' in ref && ref.parentRef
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
  flocs: AgentAssetsAndEquipmentRef[],
): AgentAssetsAndEquipmentRef[] {
  return [...flocs].sort((a, b) => {
    const distA = computePathDistanceFromPrimary(catalog, a);
    const distB = computePathDistanceFromPrimary(catalog, b);
    if (distA !== distB) return distA - distB;
    return a.externalId.localeCompare(b.externalId);
  });
}

/** Equipment under a FLOC that is not part of a tag/equipment pair row. */
export function getDirectEquipmentForFloc(
  catalog: RcaDataCatalog,
  flocRef: CatalogInstanceRef,
): AgentAssetsAndEquipmentRef[] {
  const pairedEquipmentKeys = new Set(
    getEquipmentPairsForFloc(catalog, flocRef).map((p) =>
      catalogInstanceKey(p.equipment.space, p.equipment.externalId),
    ),
  );

  return catalog.assetsAndEquipment.filter((asset) => {
    if (asset.type !== 'equipment') return false;
    const key = catalogInstanceKey(asset.space, asset.externalId);
    if (pairedEquipmentKeys.has(key)) return false;

    if (asset.parentRef != null && refsMatch(asset.parentRef, flocRef)) {
      return true;
    }

    const links = catalog.equipmentTagLinks.filter(
      (l) =>
        l.equipmentSpace === asset.space &&
        l.equipmentExternalId === asset.externalId,
    );
    return links.some((link) => {
      const tag = catalog.assetsAndEquipment.find(
        (a) =>
          a.type === 'equipmentTag' &&
          a.space === link.tagSpace &&
          a.externalId === link.tagExternalId &&
          a.parentRef != null &&
          refsMatch(a.parentRef, flocRef),
      );
      return tag != null;
    });
  });
}

export interface FlocResourcePartition {
  flocRow: CatalogInstanceRef[];
  equipmentRows: Array<{
    pair: EquipmentPairForFloc;
    resources: CatalogInstanceRef[];
  }>;
}

type ResourceAnchorKind = 'floc' | 'tag' | 'equipment';

interface ResourceAnchor {
  flocKey: string;
  kind: ResourceAnchorKind;
  pair?: EquipmentPairForFloc;
  specificity: number;
}

function resourceAnchorSpecificity(kind: ResourceAnchorKind): number {
  switch (kind) {
    case 'equipment':
      return 3;
    case 'tag':
      return 2;
    case 'floc':
      return 1;
  }
}

function buildResourceAnchorMap(
  catalog: RcaDataCatalog,
): Map<string, ResourceAnchor> {
  const anchors = new Map<string, ResourceAnchor>();

  for (const floc of getAllFlocsInCatalog(catalog)) {
    const flocKey = catalogInstanceKey(floc.space, floc.externalId);
    const flocRef = flocAsRef(floc);

    anchors.set(flocKey, {
      flocKey,
      kind: 'floc',
      specificity: resourceAnchorSpecificity('floc'),
    });

    for (const pair of getEquipmentPairsForFloc(catalog, flocRef)) {
      const tagKey = catalogInstanceKey(pair.tag.space, pair.tag.externalId);
      const equipKey = catalogInstanceKey(
        pair.equipment.space,
        pair.equipment.externalId,
      );
      anchors.set(tagKey, {
        flocKey,
        kind: 'tag',
        pair,
        specificity: resourceAnchorSpecificity('tag'),
      });
      anchors.set(equipKey, {
        flocKey,
        kind: 'equipment',
        pair,
        specificity: resourceAnchorSpecificity('equipment'),
      });
    }

    for (const equipment of getDirectEquipmentForFloc(catalog, flocRef)) {
      const equipKey = catalogInstanceKey(equipment.space, equipment.externalId);
      anchors.set(equipKey, {
        flocKey,
        kind: 'equipment',
        specificity: resourceAnchorSpecificity('equipment'),
      });
    }
  }

  return anchors;
}

function bestAnchorForResource(
  resource: CatalogInstanceRef,
  anchors: Map<string, ResourceAnchor>,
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
  flocKey: string,
): ResourceAnchor | null {
  for (const ref of resource.linkedAssetRefs ?? []) {
    const anchor = anchors.get(catalogInstanceKey(ref.space, ref.externalId));
    if (anchor?.kind === 'floc' && anchor.flocKey === flocKey) {
      return anchor;
    }
  }
  return null;
}

/** Most specific anchor for a resource within one FLOC box (row placement). */
function bestAnchorOnFloc(
  resource: CatalogInstanceRef,
  anchors: Map<string, ResourceAnchor>,
  flocKey: string,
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

function allCatalogResources(
  catalog: RcaDataCatalog,
): CatalogInstanceRef[] {
  return [...catalog.files, ...catalog.timeSeries];
}

function emptyPartition(
  catalog: RcaDataCatalog,
  flocRef: CatalogInstanceRef,
): FlocResourcePartition {
  return {
    flocRow: [],
    equipmentRows: getEquipmentPairsForFloc(catalog, flocRef).map((pair) => ({
      pair,
      resources: [],
    })),
  };
}

/** Assign files/time series to rows within a single FLOC box. */
export function partitionResourcesForFloc(
  catalog: RcaDataCatalog,
  floc: AgentAssetsAndEquipmentRef | CatalogInstanceRef,
  assignedKeys: Set<string>,
): FlocResourcePartition {
  const flocRef = flocAsRef(floc);
  const flocKey = catalogInstanceKey(flocRef.space, flocRef.externalId);
  const anchors = buildResourceAnchorMap(catalog);
  const partition = emptyPartition(catalog, flocRef);

  const equipmentRowByEquipKey = new Map(
    partition.equipmentRows.map((row) => [
      catalogInstanceKey(row.pair.equipment.space, row.pair.equipment.externalId),
      row,
    ]),
  );

  for (const resource of allCatalogResources(catalog)) {
    const resourceKey = catalogInstanceKey(resource.space, resource.externalId);
    if (assignedKeys.has(resourceKey)) continue;

    const directFlocAnchor = directFlocAnchorForKey(resource, anchors, flocKey);
    let anchor = directFlocAnchor
      ? bestAnchorOnFloc(resource, anchors, flocKey) ?? directFlocAnchor
      : bestAnchorForResource(resource, anchors);

    if (!anchor) {
      anchor = {
        flocKey: catalogInstanceKey(
          catalog.primaryAsset.space,
          catalog.primaryAsset.externalId,
        ),
        kind: 'floc',
        specificity: 1,
      };
    }

    if (anchor.flocKey !== flocKey) continue;

    assignedKeys.add(resourceKey);

    if (anchor.kind === 'floc') {
      partition.flocRow.push(resource);
      continue;
    }

    const pair = anchor.pair;
    if (!pair) {
      partition.flocRow.push(resource);
      continue;
    }

    const row = equipmentRowByEquipKey.get(
      catalogInstanceKey(pair.equipment.space, pair.equipment.externalId),
    );
    if (row) {
      row.resources.push(resource);
    } else {
      partition.flocRow.push(resource);
    }
  }

  partition.flocRow.sort((a, b) => a.externalId.localeCompare(b.externalId));
  for (const row of partition.equipmentRows) {
    row.resources.sort((a, b) => a.externalId.localeCompare(b.externalId));
  }

  return partition;
}

/** Partition all files/time series across FLOC boxes (each resource once). */
export function partitionResourcesAcrossFlocs(
  catalog: RcaDataCatalog,
): Map<string, FlocResourcePartition> {
  const sortedFlocs = sortFlocsByPathDistance(
    catalog,
    getAllFlocsInCatalog(catalog),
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
  catalog: RcaDataCatalog,
): boolean {
  const key = catalogInstanceKey(ref.space, ref.externalId);
  return catalog.timeSeries.some(
    (ts) => catalogInstanceKey(ts.space, ts.externalId) === key,
  );
}

function isCatalogFile(
  ref: CatalogInstanceRef,
  catalog: RcaDataCatalog,
): boolean {
  const key = catalogInstanceKey(ref.space, ref.externalId);
  return catalog.files.some(
    (f) => catalogInstanceKey(f.space, f.externalId) === key,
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

/** All time series assigned to a FLOC partition (floc row + equipment rows). */
export function collectFlocTimeSeries(
  partition: FlocResourcePartition,
  catalog: RcaDataCatalog,
): CatalogInstanceRef[] {
  const candidates = [
    ...partition.flocRow,
    ...partition.equipmentRows.flatMap((row) => row.resources),
  ];
  return dedupeCatalogRefs(candidates)
    .filter((ref) => isCatalogTimeSeries(ref, catalog))
    .sort((a, b) => a.externalId.localeCompare(b.externalId));
}

/** All files assigned to a FLOC partition (floc row + equipment rows). */
export function collectFlocFiles(
  partition: FlocResourcePartition,
  catalog: RcaDataCatalog,
): CatalogInstanceRef[] {
  const candidates = [
    ...partition.flocRow,
    ...partition.equipmentRows.flatMap((row) => row.resources),
  ];
  return dedupeCatalogRefs(candidates)
    .filter((ref) => isCatalogFile(ref, catalog))
    .sort((a, b) => a.externalId.localeCompare(b.externalId));
}

/** Assign each incident to one FLOC by functionalLocation (fallback: primary). */
export function partitionIncidentsAcrossFlocs(
  catalog: RcaDataCatalog,
): Map<string, CatalogInstanceRef[]> {
  const flocs = getAllFlocsInCatalog(catalog);
  const flocKeys = new Set(
    flocs.map((f) => catalogInstanceKey(f.space, f.externalId)),
  );
  const primaryKey = catalogInstanceKey(
    catalog.primaryAsset.space,
    catalog.primaryAsset.externalId,
  );
  const result = new Map<string, CatalogInstanceRef[]>();

  for (const floc of flocs) {
    result.set(catalogInstanceKey(floc.space, floc.externalId), []);
  }

  for (const incident of catalog.incidents) {
    let targetKey = primaryKey;
    for (const ref of incident.linkedAssetRefs ?? []) {
      const key = catalogInstanceKey(ref.space, ref.externalId);
      if (flocKeys.has(key)) {
        targetKey = key;
        break;
      }
    }
    const bucket = result.get(targetKey);
    if (bucket) {
      bucket.push(incident);
    }
  }

  for (const incidents of result.values()) {
    incidents.sort((a, b) => a.externalId.localeCompare(b.externalId));
  }

  return result;
}

export const UNASSIGNED_FLOC_LABEL = 'Unassigned';

export interface FlocResourceDisplayRow<T = CatalogInstanceRef> {
  key: string;
  label: string;
  items: T[];
}

export function flocDisplayLabel(
  floc: AgentAssetsAndEquipmentRef | CatalogInstanceRef,
): string {
  if (floc.name?.trim()) return floc.name.trim();
  return floc.externalId;
}

/** Group time series by FLOC using the same partition rules as the RCA canvas. */
export function buildTimeSeriesFlocDisplayRows(
  resolvedAsset: ResolvedAssetResult,
  timeSeries: EnrichedInstance[],
  assets: EnrichedRelatedAsset[],
): FlocResourceDisplayRow<EnrichedInstance>[] {
  if (timeSeries.length === 0) return [];

  const catalog = buildRcaDataCatalog(resolvedAsset, {
    assets,
    files: [],
    timeSeries,
    workOrders: [],
    notifications: [],
    incidents: [],
    limsSamplePoints: [],
    limsResults: [],
    limitsMap: {},
  });

  const timeSeriesByKey = new Map(
    timeSeries.map((ts) => [catalogInstanceKey(ts.space, ts.externalId), ts]),
  );
  const partitions = partitionResourcesAcrossFlocs(catalog);
  const sortedFlocs = sortFlocsByPathDistance(
    catalog,
    getAllFlocsInCatalog(catalog),
  );
  const assignedKeys = new Set<string>();
  const rows: FlocResourceDisplayRow<EnrichedInstance>[] = [];

  for (const floc of sortedFlocs) {
    const flocKey = catalogInstanceKey(floc.space, floc.externalId);
    const partition = partitions.get(flocKey);
    if (!partition) continue;

    const items: EnrichedInstance[] = [];
    for (const ref of collectFlocTimeSeries(partition, catalog)) {
      const refKey = catalogInstanceKey(ref.space, ref.externalId);
      const ts = timeSeriesByKey.get(refKey);
      if (!ts) continue;
      items.push(ts);
      assignedKeys.add(refKey);
    }

    if (items.length > 0) {
      rows.push({
        key: flocKey,
        label: flocDisplayLabel(floc),
        items,
      });
    }
  }

  const unassigned = timeSeries
    .filter(
      (ts) => !assignedKeys.has(catalogInstanceKey(ts.space, ts.externalId)),
    )
    .sort((a, b) => a.externalId.localeCompare(b.externalId));

  if (unassigned.length > 0) {
    rows.push({
      key: '__unassigned__',
      label: UNASSIGNED_FLOC_LABEL,
      items: unassigned,
    });
  }

  return rows;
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
  evidence: ParsedEvidence,
): RcaDataCatalog {
  const primaryName =
    primaryAsset.name.trim() || primaryAsset.externalId;

  const assetsAndEquipment: AgentAssetsAndEquipmentRef[] =
    evidence.assets.map((asset) => ({
      space: asset.space,
      externalId: asset.externalId,
      type: asset.type === 'equipment' ? 'equipment' : 'functionalLocation',
      ...(asset.name ? { name: asset.name } : {}),
      ...(asset.description ? { description: asset.description } : {}),
    }));

  const registryCatalogRefs = Object.fromEntries(
    DATA_RETRIEVAL_REF_RESOURCE_DEFS.map((def) => [
      def.id,
      evidence[def.id].map(evidenceRefToCatalogRef),
    ]),
  ) as Pick<
    RcaDataCatalog,
    (typeof DATA_RETRIEVAL_REF_RESOURCE_DEFS)[number]['id']
  >;

  return {
    primaryAsset: {
      space: primaryAsset.space,
      externalId: primaryAsset.externalId,
      name: primaryName,
    },
    assetsAndEquipment,
    equipmentTagLinks: [],
    ...registryCatalogRefs,
    incidents: [],
    limsSamplePoints: [],
    limsResults: [],
  };
}
