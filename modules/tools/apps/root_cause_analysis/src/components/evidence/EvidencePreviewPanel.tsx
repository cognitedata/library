import { EvidencePreviewChrome } from './EvidencePreviewChrome';
import { ResizeHandle } from '@/components/layout/ResizeHandle';

import { useEvidencePreview } from '@/hooks/useEvidencePreview';
import { useResizablePanel } from '@/hooks/useResizablePanel';


export function EvidencePreviewPanel() {
  const { preview, closePreview } = useEvidencePreview();
  const { width, isResizing, resizeRef, startResize, resizeBy } = useResizablePanel({
    minWidth: 320,
    maxWidth: 720,
    defaultWidth: 420,
    storageKey: 'evidence-preview-panel-width',
    resizeFrom: 'left',
  });

  if (!preview) return null;

  return (
    <aside
      className="relative flex h-full shrink-0 flex-col border-l border-border bg-background"
      style={{ width }}
      aria-label="Evidence preview"
    >
      <ResizeHandle
        ref={resizeRef}
        label="Resize evidence preview"
        edge="left"
        isResizing={isResizing}
        onMouseDown={startResize}
        onResizeBy={resizeBy}
        className="hover:bg-primary/30"
        activeClassName="bg-primary/40"
      />
      <EvidencePreviewChrome
        preview={preview}
        onClose={closePreview}
        className="px-4 py-3"
      />
    </aside>
  );
}
