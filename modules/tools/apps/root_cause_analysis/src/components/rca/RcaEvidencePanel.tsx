import type { MouseEvent, RefObject } from 'react';

import { EvidencePreviewChrome } from '@/components/evidence/EvidencePreviewChrome';
import { useEvidencePreview } from '@/hooks/useEvidencePreview';

export interface RcaEvidencePanelProps {
  width: number;
  resizeRef: RefObject<HTMLDivElement | null>;
  startResize: (event: MouseEvent) => void;
  isResizing: boolean;
  onClose: () => void;
}

export function RcaEvidencePanel({
  width,
  resizeRef,
  startResize,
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
      <div
        ref={resizeRef}
        onMouseDown={startResize}
        title="Drag to resize"
        className={`absolute top-0 left-0 z-10 h-full w-1.5 cursor-ew-resize hover:bg-blue-400/30 ${
          isResizing ? 'bg-blue-400/40' : ''
        }`}
      />
      <EvidencePreviewChrome preview={preview} onClose={onClose} className="px-4 py-3" />
    </aside>
  );
}
