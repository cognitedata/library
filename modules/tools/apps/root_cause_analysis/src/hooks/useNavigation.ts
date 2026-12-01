import { createContext, useContext } from 'react';

import type { ParsedEvidence, InstanceRef } from '@/services/dataRetrievalTypes';
import type { SessionInput } from '@/services/investigationNavigation';
import type { InvestigationSessionRecord } from '@/services/investigationSessionStore';
import type { AssetSummary } from '@/types/asset';
import type { RelatedAssetRef } from '@/types/evidence';
import type { Page, WorkflowType } from '@/types/navigation';
import type { StartingPointData } from '@/types/startingPoint';
import type { EvidenceKind, RemovedEvidence } from '@/utils/curateEvidence';

export interface StartInvestigationFlowOptions {
  startingPoint: StartingPointData;
}

export type InvestigationEntryMode = 'run-fresh' | 'use-cached';

export type EvidenceEntryMode = InvestigationEntryMode;

export type RcaEntryMode = InvestigationEntryMode;

export interface EvidenceItemChange {
  kind: EvidenceKind;
  itemKey: string;
}

export interface NavigationContextType {
  currentPage: Page;
  navigate: (page: Page) => void;
  activeFlow: WorkflowType;
  startingPoint: StartingPointData | null;
  problemDescription: string;
  selectedAsset: AssetSummary | null;
  activeSessionKey: string | null;
  sessionInput: SessionInput | null;
  investigationEvidenceCache: Record<string, ParsedEvidence>;
  removedFromEvidence: Record<string, RemovedEvidence>;
  rcaCache: Record<string, string>;
  evidenceEntryMode: EvidenceEntryMode | null;
  rcaEntryMode: RcaEntryMode | null;
  startInvestigationFlow: (options: StartInvestigationFlowOptions) => void;
  setInvestigationEvidence: (sessionKey: string, evidence: ParsedEvidence) => void;
  appendInvestigationEvidenceItem: (
    sessionKey: string,
    kind: EvidenceKind,
    item: InstanceRef | RelatedAssetRef,
  ) => void;
  removeEvidenceItems: (sessionKey: string, changes: EvidenceItemChange[]) => void;
  restoreEvidenceItems: (sessionKey: string, changes: EvidenceItemChange[]) => void;
  isEvidenceRemoved: (sessionKey: string, kind: EvidenceKind, itemKey: string) => boolean;
  cacheRCA: (sessionKey: string, text: string) => void;
  resetFlow: () => void;
  updateStartingPoint: (startingPoint: StartingPointData) => Promise<void>;
  fetchStoredSession: () => Promise<InvestigationSessionRecord | null>;
  loadEvidenceFromStore: () => Promise<boolean>;
  loadRcaFromStore: () => Promise<boolean>;
  clearEvidenceAndRcaLayers: () => Promise<void>;
  clearRcaLayerFromStore: () => Promise<void>;
  beginDataRetrieval: (mode: EvidenceEntryMode) => void;
  clearEvidenceEntryMode: () => void;
  beginRcaAnalysis: (mode: RcaEntryMode) => void;
  clearRcaEntryMode: () => void;
}

export const NavigationContext = createContext<NavigationContextType | null>(null);

export function useNavigation(): NavigationContextType {
  const context = useContext(NavigationContext);
  if (!context) {
    throw new Error('useNavigation must be used within NavigationProvider');
  }
  return context;
}
