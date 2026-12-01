import { vi } from 'vitest';

import type { NavigationContextType } from '@/hooks/useNavigation';

export function createMockNavigation(
  overrides: Partial<NavigationContextType> = {},
): NavigationContextType {
  return {
    navigate: vi.fn(),
    activeFlow: 'investigation',
    startingPoint: null,
    problemDescription: '',
    selectedAsset: null,
    activeSessionKey: null,
    sessionInput: null,
    investigationEvidenceCache: {},
    removedFromEvidence: {},
    rcaCache: {},
    evidenceEntryMode: null,
    rcaEntryMode: null,
    currentPage: 'equipment-overview',
    startInvestigationFlow: vi.fn(),
    setInvestigationEvidence: vi.fn(),
    appendInvestigationEvidenceItem: vi.fn(),
    removeEvidenceItems: vi.fn(),
    restoreEvidenceItems: vi.fn(),
    isEvidenceRemoved: vi.fn(() => false),
    cacheRCA: vi.fn(),
    resetFlow: vi.fn(),
    updateStartingPoint: vi.fn(async () => undefined),
    fetchStoredSession: vi.fn(async () => null),
    loadEvidenceFromStore: vi.fn(async () => false),
    loadRcaFromStore: vi.fn(async () => false),
    clearEvidenceAndRcaLayers: vi.fn(async () => undefined),
    clearRcaLayerFromStore: vi.fn(async () => undefined),
    beginDataRetrieval: vi.fn(),
    clearEvidenceEntryMode: vi.fn(),
    beginRcaAnalysis: vi.fn(),
    clearRcaEntryMode: vi.fn(),
    ...overrides,
  };
}
