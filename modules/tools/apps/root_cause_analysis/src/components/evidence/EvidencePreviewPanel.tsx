import { EvidencePreviewChrome } from './EvidencePreviewChrome';

import { useEvidencePreview } from '@/hooks/useEvidencePreview';
import { useResizablePanel } from '@/hooks/useResizablePanel';


export function EvidencePreviewPanel() {
  const { preview, closePreview } = useEvidencePreview();
  const { width, isResizing, resizeRef, startResize } = useResizablePanel({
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
      <div
        ref={resizeRef}
        onMouseDown={startResize}
        title="Drag to resize"
        className={`absolute top-0 left-0 z-10 h-full w-1.5 cursor-ew-resize hover:bg-primary/30 ${
          isResizing ? 'bg-primary/40' : ''
        }`}
      />
      <EvidencePreviewChrome
        preview={preview}
        onClose={closePreview}
        className="px-4 py-3"
      />
    </aside>
  );
}
