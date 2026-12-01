import 'fake-indexeddb/auto';

import { afterEach, beforeEach, describe, expect, it } from 'vitest';

import { createEmptyParsedEvidence } from '@/services/dataRetrievalTypes';
import type { SessionInput } from '@/services/investigationNavigation';
import { buildInvestigationSessionKey } from '@/services/investigationSessionKey';
import {
  MAX_INVESTIGATION_SESSIONS,
  clearEvidenceAndRcaLayers,
  deleteRcaLayer,
  getSession,
  listSessions,
  resetInvestigationDbForTests,
  upsertEvidenceLayer,
  upsertRcaLayer,
} from '@/services/investigationSessionStore';
import { EMPTY_REMOVED_EVIDENCE } from '@/utils/curateEvidence';
import { defined } from '@/test/defined';

function makeSessionInput(suffix: string): SessionInput {
  return {
    identity: {
      assetSpace: 'sp',
      assetExternalId: `PUMP-${suffix}`,
      problemDescription: `Problem ${suffix}`,
    },
    assetName: `Pump ${suffix}`,
  };
}

async function wipeAllSessions(): Promise<void> {
  const sessions = await listSessions();
  await Promise.all(sessions.map((session) => clearEvidenceAndRcaLayers(session.key)));
}

describe('investigationSessionStore', () => {
  beforeEach(async () => {
    resetInvestigationDbForTests();
    await wipeAllSessions();
  });

  afterEach(() => {
    resetInvestigationDbForTests();
  });

  it('persists independent evidence and RCA layers for the same session', async () => {
    const input = makeSessionInput('1');
    const key = defined(buildInvestigationSessionKey(input.identity));

    await upsertEvidenceLayer(input, {
      data: createEmptyParsedEvidence(),
      removed: EMPTY_REMOVED_EVIDENCE,
    });
    await upsertRcaLayer(input, {
      text: 'Bearing wear',
      causeMapLevels: [],
    });

    const loaded = await getSession(key);
    expect(loaded?.evidence).toBeDefined();
    expect(loaded?.rca?.text).toBe('Bearing wear');
  });

  it('coalesces concurrent writes for the same session', async () => {
    const input = makeSessionInput('coalesce');

    await Promise.all([
      upsertRcaLayer(input, { text: 'First result', causeMapLevels: [] }),
      upsertRcaLayer(input, { text: 'Latest result', causeMapLevels: [] }),
    ]);

    const session = await getSession(defined(buildInvestigationSessionKey(input.identity)));
    expect(session?.rca?.text).toBe('Latest result');
  });

  it('persists display fields in session meta for rehydration', async () => {
    const input: SessionInput = {
      ...makeSessionInput('props'),
      assetDescription: 'Feed pump tag',
      assetSourceId: 'SRC-1',
    };
    const key = defined(buildInvestigationSessionKey(input.identity));

    await upsertEvidenceLayer(input, {
      data: createEmptyParsedEvidence(),
      removed: EMPTY_REMOVED_EVIDENCE,
    });

    const session = await getSession(key);
    expect(session?.meta.assetName).toBe('Pump props');
    expect(session?.meta.assetDescription).toBe('Feed pump tag');
    expect(session?.meta.assetSourceId).toBe('SRC-1');
  });

  it('evicts oldest session when more than MAX_INVESTIGATION_SESSIONS exist', async () => {
    const oldest = makeSessionInput('00');
    await upsertEvidenceLayer(oldest, {
      data: createEmptyParsedEvidence(),
      removed: EMPTY_REMOVED_EVIDENCE,
    });

    await new Promise((resolve) => setTimeout(resolve, 20));

    for (let i = 1; i <= MAX_INVESTIGATION_SESSIONS; i++) {
      const input = makeSessionInput(String(i).padStart(2, '0'));
      await upsertEvidenceLayer(input, {
        data: createEmptyParsedEvidence(),
        removed: EMPTY_REMOVED_EVIDENCE,
      });
    }

    const sessions = await listSessions();
    expect(sessions).toHaveLength(MAX_INVESTIGATION_SESSIONS);
    const keys = sessions.map((s) => s.key);
    expect(keys).not.toContain(buildInvestigationSessionKey(oldest.identity));
    expect(keys.some((k) => k.includes('PUMP-10'))).toBe(true);
  });

  it('deleteRcaLayer removes RCA while keeping evidence', async () => {
    const input = makeSessionInput('rca-only');
    const key = defined(buildInvestigationSessionKey(input.identity));
    await upsertEvidenceLayer(input, {
      data: createEmptyParsedEvidence(),
      removed: EMPTY_REMOVED_EVIDENCE,
    });
    await upsertRcaLayer(input, {
      text: 'Keep evidence',
      causeMapLevels: [],
    });

    await deleteRcaLayer(key);

    const session = await getSession(key);
    expect(session?.evidence).toBeDefined();
    expect(session?.rca).toBeUndefined();
  });

  it('clearEvidenceAndRcaLayers removes both layers', async () => {
    const input = makeSessionInput('rca-inv');
    const key = defined(buildInvestigationSessionKey(input.identity));
    await upsertEvidenceLayer(input, {
      data: createEmptyParsedEvidence(),
      removed: EMPTY_REMOVED_EVIDENCE,
    });
    await upsertRcaLayer(input, {
      text: 'Stale RCA',
      causeMapLevels: [],
    });

    await clearEvidenceAndRcaLayers(key);

    const session = await getSession(key);
    expect(session).toBeNull();
  });

  it('does not recreate a session when clearing during a debounced write', async () => {
    const input = makeSessionInput('pending-delete');
    const key = defined(buildInvestigationSessionKey(input.identity));

    await upsertEvidenceLayer(input, {
      data: createEmptyParsedEvidence(),
      removed: EMPTY_REMOVED_EVIDENCE,
    });

    const pendingWrite = upsertRcaLayer(input, {
      text: 'Should be deleted',
      causeMapLevels: [],
    });

    const pendingWriteExpectation = expect(pendingWrite).rejects.toThrow(
      'Session write canceled because session was deleted',
    );
    await new Promise((resolve) => setTimeout(resolve, 10));

    await clearEvidenceAndRcaLayers(key);

    await pendingWriteExpectation;
    await new Promise((resolve) => setTimeout(resolve, 120));
    expect(await getSession(key)).toBeNull();
  });
});
