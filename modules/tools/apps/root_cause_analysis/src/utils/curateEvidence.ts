import {
  DATA_RETRIEVAL_REF_RESOURCE_DEFS,
  createEmptyParsedEvidence,
  createEmptyRemovedFromDataRetrieval,
  type DataRetrievalResourceKind,
  type InstanceRef,
  type ParsedEvidence,
  type ParsedEvidenceRefs,
} from '@/services/dataRetrievalTypes';
import type { RelatedAssetRef } from '@/types/evidence';
import { evidenceItemKey } from '@/utils/evidenceItemKey';

export type EvidenceKind = DataRetrievalResourceKind;

export type RemovedEvidence = Record<DataRetrievalResourceKind, string[]>;

export const EMPTY_REMOVED_EVIDENCE: RemovedEvidence = createEmptyRemovedFromDataRetrieval();

function isRemoved(
  removed: RemovedEvidence,
  kind: EvidenceKind,
  item: InstanceRef,
): boolean {
  const key = evidenceItemKey(item.space, item.externalId);
  return removed[kind].includes(key);
}

function filterList<T extends InstanceRef>(
  items: T[],
  kind: EvidenceKind,
  removed: RemovedEvidence,
): T[] {
  return items.filter((item) => !isRemoved(removed, kind, item));
}

/** Return evidence with user-removed rows excluded. */
export function curateEvidence(
  evidence: ParsedEvidence,
  removed: RemovedEvidence = EMPTY_REMOVED_EVIDENCE,
): ParsedEvidence {
  const normalized: ParsedEvidence = {
    ...createEmptyParsedEvidence(),
    ...evidence,
    assets: evidence.assets ?? [],
  };

  const curatedRefs = {} as ParsedEvidenceRefs;
  for (const def of DATA_RETRIEVAL_REF_RESOURCE_DEFS) {
    curatedRefs[def.id] = filterList(normalized[def.id], def.id, removed);
  }

  return {
    ...curatedRefs,
    assets: filterList(normalized.assets, 'assets', removed),
  };
}

export function getCuratedEvidenceForCache(
  cacheKey: string,
  evidence: ParsedEvidence,
  removedFromEvidence: Record<string, RemovedEvidence>,
): ParsedEvidence {
  return curateEvidence(evidence, removedFromEvidence[cacheKey]);
}

export type EvidenceItem = InstanceRef | RelatedAssetRef;
