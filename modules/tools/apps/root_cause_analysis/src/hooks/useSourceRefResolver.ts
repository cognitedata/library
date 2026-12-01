import { useCogniteSdk } from '@cognite/app-sdk/react';
import { useCallback, useRef } from 'react';

import { useNavigation } from '@/hooks/useNavigation';
import {
  cdfSourceRefTypeToCacheKind,
  isRelatedAssetSourceRefType,
  isRegistryCdfSourceRefType,
} from '@/services/dataRetrievalTypes';
import { enrichedToInstanceRef } from '@/services/fetchInstanceDetails';
import {
  type ParsedCdfSourceRef,
  resolveSourceRefsBatch,
  sourceRefLookupKey,
} from '@/services/resolveSourceRefInstance';

export interface UseSourceRefResolverResult {
  ensureResolved: (ref: ParsedCdfSourceRef) => void;
}

/**
 * Lazily resolve cdf-source-ref targets missing from the data retrieval cache.
 * On success, instances are merged into the investigation evidence cache.
 */
export function useSourceRefResolver(
  sessionKey: string | null | undefined,
): UseSourceRefResolverResult {
  const sdk = useCogniteSdk();
  const { investigationEvidenceCache, appendInvestigationEvidenceItem } = useNavigation();

  const pendingKeys = useRef(new Set<string>());
  const failedKeys = useRef(new Set<string>());
  const queuedRefs = useRef<ParsedCdfSourceRef[]>([]);
  const flushScheduled = useRef(false);

  const flushQueue = useCallback(async () => {
    flushScheduled.current = false;
    if (!sessionKey || !sdk) {
      queuedRefs.current = [];
      return;
    }

    const batch = queuedRefs.current.splice(0);
    if (batch.length === 0) return;

    try {
      const { registry, relatedAssets } = await resolveSourceRefsBatch(sdk, batch);

      for (const ref of batch) {
        const key = sourceRefLookupKey(ref.type, ref.space, ref.externalId);

        if (isRelatedAssetSourceRefType(ref.type)) {
          const resolved = relatedAssets.get(key);
          if (!resolved) {
            failedKeys.current.add(key);
            continue;
          }
          appendInvestigationEvidenceItem(sessionKey, 'assets', resolved.ref);
          continue;
        }

        if (!isRegistryCdfSourceRefType(ref.type)) {
          failedKeys.current.add(key);
          continue;
        }

        const instance = registry.get(key);
        if (!instance) {
          failedKeys.current.add(key);
          continue;
        }

        const kind = cdfSourceRefTypeToCacheKind(ref.type);
        appendInvestigationEvidenceItem(sessionKey, kind, enrichedToInstanceRef(instance));
      }
    } catch {
      for (const ref of batch) {
        failedKeys.current.add(sourceRefLookupKey(ref.type, ref.space, ref.externalId));
      }
    } finally {
      for (const ref of batch) {
        pendingKeys.current.delete(sourceRefLookupKey(ref.type, ref.space, ref.externalId));
      }
    }
  }, [sessionKey, sdk, appendInvestigationEvidenceItem]);

  const scheduleFlush = useCallback(() => {
    if (flushScheduled.current) return;
    flushScheduled.current = true;
    queueMicrotask(() => {
      void flushQueue();
    });
  }, [flushQueue]);

  const ensureResolved = useCallback(
    (ref: ParsedCdfSourceRef) => {
      const key = sourceRefLookupKey(ref.type, ref.space, ref.externalId);
      if (pendingKeys.current.has(key) || failedKeys.current.has(key)) {
        return;
      }
      if (!sessionKey || !sdk) return;
      if (!investigationEvidenceCache[sessionKey]) return;

      pendingKeys.current.add(key);
      queuedRefs.current.push(ref);
      scheduleFlush();
    },
    [sessionKey, sdk, investigationEvidenceCache, scheduleFlush],
  );

  return { ensureResolved };
}
