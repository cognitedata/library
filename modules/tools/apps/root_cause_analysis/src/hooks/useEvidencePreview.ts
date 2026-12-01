import { createContext, useContext } from 'react';

import {
  type DataRetrievalTabKind,
  type EvidencePreviewTarget,
  tabKindForPreviewTargetKind,
} from '@/services/dataRetrievalTypes';
import { evidenceItemKey } from '@/utils/evidenceItemKey';

export type { EvidencePreviewTarget } from '@/services/dataRetrievalTypes';

export type EvidenceTab = DataRetrievalTabKind;

export function previewKey(target: EvidencePreviewTarget): string {
  return `${target.kind}:${evidenceItemKey(target.ref.space, target.ref.externalId)}`;
}

export function evidenceTabForPreviewTarget(target: EvidencePreviewTarget): EvidenceTab {
  return tabKindForPreviewTargetKind(target.kind);
}

export interface EvidencePreviewContextValue {
  preview: EvidencePreviewTarget | null;
  openPreview: (target: EvidencePreviewTarget) => void;
  closePreview: () => void;
  togglePreview: (target: EvidencePreviewTarget) => void;
  isPreviewOpen: (target: EvidencePreviewTarget) => boolean;
}

export const EvidencePreviewContext = createContext<EvidencePreviewContextValue | null>(null);

export function useEvidencePreview(): EvidencePreviewContextValue {
  const context = useContext(EvidencePreviewContext);
  if (!context) {
    throw new Error('useEvidencePreview must be used within EvidencePreviewProvider');
  }
  return context;
}
