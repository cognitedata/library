import type { CogniteClient } from '@cognite/sdk';
import { useState, useEffect, useRef } from 'react';

import { resolveFileDownloadConfig } from './fileResolution';
import { inferMimeTypeFromUrl } from './mimeTypes';
import type { FileSource, UseFileResolverResult } from './types';

import { useStableByKey } from '@/hooks/useStableByKey';

// ============================================================================
// Helpers
// ============================================================================

function getSourceKey(source: FileSource): string {
  switch (source.type) {
    case 'instanceId':
      return `inst:${source.space}/${source.externalId}`;
    case 'internalId':
      return `id:${source.id}`;
    case 'url':
      return `url:${source.url}\0${source.mimeType ?? ''}`;
  }
}

const INITIAL: UseFileResolverResult = {
  isLoading: true,
  error: null,
};

// ============================================================================
// Hook
// ============================================================================

/**
 * Resolves a {@link FileSource} to a download URL and MIME type.
 *
 * - `url` sources are returned directly (no client needed).
 * - `internalId` and `instanceId` sources use the CogniteClient to fetch
 *   metadata and resolve a download URL (with caching).
 */
export function useFileResolver(
  source: FileSource,
  client?: CogniteClient,
): UseFileResolverResult {
  const [result, setResult] = useState<UseFileResolverResult>(INITIAL);
  // Callers may pass a fresh source object every render; only re-resolve when its contents change.
  const stableSource = useStableByKey(source, getSourceKey(source));
  const cancelRef = useRef(0);
  const clientRef = useRef(client);

  useEffect(() => {
    clientRef.current = client;
  }, [client]);

  useEffect(() => {
    const id = ++cancelRef.current;
    const cancelled = () => id !== cancelRef.current;

    async function resolve() {
      setResult((prev) =>
        prev.url || prev.pdfData
          ? { ...prev, isLoading: true, error: null }
          : INITIAL,
      );

      try {
        // ----- URL source: no client needed -----
        if (stableSource.type === 'url') {
          const mimeType = stableSource.mimeType ?? inferMimeTypeFromUrl(stableSource.url);
          if (cancelled()) return;
          setResult({
            url: stableSource.url,
            mimeType: mimeType ?? '',
            isLoading: false,
            error: null,
          });
          return;
        }

        // ----- CDF sources: client is required -----
        const activeClient = clientRef.current;
        if (!activeClient) {
          throw new Error(
            'CogniteClient is required for instanceId and internalId sources',
          );
        }

        // Build the lookup identifier the SDK expects
        const idParam =
          stableSource.type === 'internalId'
            ? { id: stableSource.id }
            : {
                instanceId: {
                  space: stableSource.space,
                  externalId: stableSource.externalId,
                },
              };

        const [fileInfo] = await activeClient.files.retrieve([idParam]);
        if (cancelled()) return;

        const resolved = await resolveFileDownloadConfig(activeClient, fileInfo);
        if (cancelled()) return;

        // Derive instanceId — prefer the one returned by the API,
        // fall back to what the caller passed for instanceId sources.
        const instanceId = fileInfo.instanceId
          ? {
              space: fileInfo.instanceId.space,
              externalId: fileInfo.instanceId.externalId,
            }
          : stableSource.type === 'instanceId'
            ? { space: stableSource.space, externalId: stableSource.externalId }
            : undefined;

        setResult({
          url: resolved.url,
          pdfData: resolved.pdfData,
          mimeType: resolved.mimeType,
          fileInfo,
          instanceId,
          isLoading: false,
          error: null,
        });
      } catch (err) {
        if (cancelled()) return;
        setResult({
          isLoading: false,
          error: err instanceof Error ? err : new Error(String(err)),
        });
      }
    }

    resolve();
  }, [stableSource]);

  return result;
}
