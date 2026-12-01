import 'fake-indexeddb/auto';

import { act, renderHook, waitFor } from '@testing-library/react';
import type { ReactNode } from 'react';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import { NavigationProvider } from '@/contexts/NavigationProvider';
import { useNavigation } from '@/hooks/useNavigation';
import { createEmptyParsedEvidence } from '@/services/dataRetrievalTypes';
import { buildInvestigationSessionKey } from '@/services/investigationSessionKey';
import {
  getSession,
  resetInvestigationDbForTests,
  upsertEvidenceLayer,
} from '@/services/investigationSessionStore';
import {
  commitCauseMapSnapshot,
  getCauseMapInspectionSnapshot,
  pushCauseMapLevel,
  resetCauseMap,
  restoreCauseMapSnapshots,
} from '@/stores/causeMapStore';
import { EMPTY_REMOVED_EVIDENCE } from '@/utils/curateEvidence';
import { defined } from '@/test/defined';

const asset = {
  space: 'sp',
  externalId: 'pump-001',
  name: 'Pump A',
};

function wrapper({ children }: { children: ReactNode }) {
  return <NavigationProvider>{children}</NavigationProvider>;
}

describe('NavigationProvider persistence', () => {
  beforeEach(() => {
    resetInvestigationDbForTests();
    resetCauseMap();
    sessionStorage.clear();
  });

  afterEach(() => {
    resetInvestigationDbForTests();
    resetCauseMap();
    sessionStorage.clear();
  });

  it('loadEvidenceFromStore hydrates in-memory evidence cache', async () => {
    const input = {
      identity: {
        assetSpace: asset.space,
        assetExternalId: asset.externalId,
        problemDescription: 'Leak detected',
      },
      assetName: asset.name,
    };
    const key = defined(buildInvestigationSessionKey(input.identity));
    const evidence = {
      ...createEmptyParsedEvidence(),
      files: [{ space: 'f', externalId: 'doc-1', name: 'Report' }],
    };
    await upsertEvidenceLayer(input, {
      data: evidence,
      removed: EMPTY_REMOVED_EVIDENCE,
    });

    const { result } = renderHook(() => useNavigation(), { wrapper });

    act(() => {
      result.current.startInvestigationFlow({
        startingPoint: {
          asset,
          problemDescription: 'Leak detected',
        },
      });
    });

    await waitFor(() => expect(result.current.activeSessionKey).toBe(key));

    let loaded = false;
    await waitFor(async () => {
      loaded = await result.current.loadEvidenceFromStore();
      expect(loaded).toBe(true);
    });

    expect(result.current.investigationEvidenceCache[key]?.files).toHaveLength(1);
    const session = await getSession(key);
    expect(session?.evidence?.data.files[0]?.externalId).toBe('doc-1');
    expect(loaded).toBe(true);
  });

  it('cacheRCA and loadRcaFromStore round-trip cause map levels', async () => {
    const input = {
      identity: {
        assetSpace: asset.space,
        assetExternalId: asset.externalId,
        problemDescription: 'Seal leak',
      },
      assetName: asset.name,
    };
    const key = defined(buildInvestigationSessionKey(input.identity));
    await upsertEvidenceLayer(input, {
      data: createEmptyParsedEvidence(),
      removed: EMPTY_REMOVED_EVIDENCE,
    });

    const { result } = renderHook(() => useNavigation(), { wrapper });

    act(() => {
      result.current.startInvestigationFlow({
        startingPoint: {
          asset,
          problemDescription: 'Seal leak',
        },
      });
    });

    await waitFor(() => expect(result.current.activeSessionKey).toBe(key));

    const level = {
      name: 'Equipment Class',
      selectedKey: 'pump',
      evaluations: [
        {
          key: 'pump',
          label: 'Centrifugal pump',
          relevant: true,
          reason: 'Asset type',
        },
      ],
    };

    pushCauseMapLevel(level);
    commitCauseMapSnapshot(key);

    act(() => {
      result.current.cacheRCA(key, '# Saved RCA');
    });

    await waitFor(async () => {
      const session = await getSession(key);
      expect(session?.rca?.text).toBe('# Saved RCA');
      expect(session?.rca?.causeMapLevels).toHaveLength(1);
      expect(session?.rca?.causeMapLevels[0]?.evaluations[0]?.label).toBe(
        'Centrifugal pump',
      );
    });

    resetCauseMap();
    restoreCauseMapSnapshots({});
    expect(getCauseMapInspectionSnapshot(key)).toBeNull();

    await act(async () => {
      const loaded = await result.current.loadRcaFromStore();
      expect(loaded).toBe(true);
    });

    expect(getCauseMapInspectionSnapshot(key)).toEqual([level]);
    expect(result.current.rcaCache[key]).toBe('# Saved RCA');
  });

  it('clearEvidenceAndRcaLayers removes stored session layers', async () => {
    const input = {
      identity: {
        assetSpace: asset.space,
        assetExternalId: asset.externalId,
        problemDescription: 'Overheat',
      },
      assetName: asset.name,
    };
    const key = defined(buildInvestigationSessionKey(input.identity));
    await upsertEvidenceLayer(input, {
      data: createEmptyParsedEvidence(),
      removed: EMPTY_REMOVED_EVIDENCE,
    });

    const { result } = renderHook(() => useNavigation(), { wrapper });
    act(() => {
      result.current.startInvestigationFlow({
        startingPoint: {
          asset,
          problemDescription: 'Overheat',
        },
      });
    });

    await waitFor(() => expect(result.current.activeSessionKey).toBe(key));

    await waitFor(async () => {
      await result.current.clearEvidenceAndRcaLayers();
      const session = await getSession(key);
      expect(session).toBeNull();
    });
  });

  it('persists batch evidence removals for one session update', async () => {
    const input = {
      identity: {
        assetSpace: asset.space,
        assetExternalId: asset.externalId,
        problemDescription: 'Batch curation',
      },
      assetName: asset.name,
    };
    const key = defined(buildInvestigationSessionKey(input.identity));
    const evidence = {
      ...createEmptyParsedEvidence(),
      files: [
        { space: 'f', externalId: 'doc-1', name: 'Report' },
        { space: 'f', externalId: 'doc-2', name: 'Checklist' },
      ],
    };

    const { result } = renderHook(() => useNavigation(), { wrapper });
    act(() => {
      result.current.startInvestigationFlow({
        startingPoint: {
          asset,
          problemDescription: 'Batch curation',
        },
      });
    });

    await waitFor(() => expect(result.current.activeSessionKey).toBe(key));

    act(() => {
      result.current.setInvestigationEvidence(key, evidence);
    });
    await waitFor(async () => {
      expect((await getSession(key))?.evidence?.data.files).toHaveLength(2);
    });

    act(() => {
      result.current.removeEvidenceItems(key, [
        { kind: 'files', itemKey: 'f:doc-1' },
        { kind: 'files', itemKey: 'f:doc-2' },
      ]);
    });

    await waitFor(async () => {
      expect((await getSession(key))?.evidence?.removed.files).toEqual(['f:doc-1', 'f:doc-2']);
    });
  });
});
