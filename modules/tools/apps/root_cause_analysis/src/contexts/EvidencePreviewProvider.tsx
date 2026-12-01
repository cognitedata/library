import {
  type ReactNode,
  useCallback,
  useEffect,
  useMemo,
  useState,
} from 'react';

import { prefetchPdfRenderer } from '@/cognite-file-viewer/loadPdfRenderer';
import {
  EvidencePreviewContext,
  type EvidencePreviewContextValue,
  type EvidencePreviewTarget,
  previewKey,
} from '@/hooks/useEvidencePreview';

export function EvidencePreviewProvider({ children }: { children: ReactNode }) {
  const [preview, setPreview] = useState<EvidencePreviewTarget | null>(null);

  useEffect(() => {
    const prefetch = () => prefetchPdfRenderer();
    if (typeof requestIdleCallback === 'function') {
      const id = requestIdleCallback(prefetch);
      return () => cancelIdleCallback(id);
    }
    const id = window.setTimeout(prefetch, 0);
    return () => clearTimeout(id);
  }, []);

  const openPreview = useCallback((target: EvidencePreviewTarget) => {
    setPreview(target);
  }, []);

  const closePreview = useCallback(() => {
    setPreview(null);
  }, []);

  const togglePreview = useCallback((target: EvidencePreviewTarget) => {
    setPreview((current) =>
      current && previewKey(current) === previewKey(target) ? null : target,
    );
  }, []);

  const isPreviewOpen = useCallback(
    (target: EvidencePreviewTarget) =>
      preview !== null && previewKey(preview) === previewKey(target),
    [preview],
  );

  const value = useMemo<EvidencePreviewContextValue>(
    () => ({
      preview,
      openPreview,
      closePreview,
      togglePreview,
      isPreviewOpen,
    }),
    [preview, openPreview, closePreview, togglePreview, isPreviewOpen],
  );

  return (
    <EvidencePreviewContext.Provider value={value}>{children}</EvidencePreviewContext.Provider>
  );
}
