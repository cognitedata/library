import type { MouseEvent, RefObject } from 'react';

import { EvidencePreviewChrome } from '@/components/evidence/EvidencePreviewChrome';
import { ResizeHandle } from '@/components/layout/ResizeHandle';
import { useEvidencePreview } from '@/hooks/useEvidencePreview';

export interface RcaEvidencePanelProps {
  width: number;
  resizeRef: RefObject<HTMLButtonElement | null>;
  startResize: (event: MouseEvent) => void;
  onResizeBy: (deltaPx: number) => void;
  isResizing: boolean;
  onClose: () => void;
}

export function RcaEvidencePanel({
  width,
  resizeRef,
  startResize,
  onResizeBy,
  isResizing,
  onClose,
}: RcaEvidencePanelProps) {
  const { preview } = useEvidencePreview();

  if (!preview) {
    return null;
  }

  return (
    <aside
      className="relative flex h-full min-h-0 shrink-0 flex-col overflow-hidden border-l border-border bg-background"
      style={{ width }}
      aria-label="Evidence preview"
    >
      <ResizeHandle
        ref={resizeRef}
        label="Resize evidence preview"
        edge="left"
        isResizing={isResizing}
        onMouseDown={startResize}
        onResizeBy={onResizeBy}
        className="hover:bg-blue-400/30"
        activeClassName="bg-blue-400/40"
      />
      <EvidencePreviewChrome preview={preview} onClose={onClose} className="px-4 py-3" />
    </aside>
  );
}
