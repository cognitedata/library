import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';

import { StartDataRetrievalButton } from '@/components/investigation/StartDataRetrievalButton';
import { useInvestigationSessionKey } from '@/hooks/useInvestigationSessionKey';
import { useNavigation } from '@/hooks/useNavigation';
import { createEmptyParsedEvidence } from '@/services/dataRetrievalTypes';
import { buildInvestigationSessionKey } from '@/services/investigationSessionKey';
import {
  INVESTIGATION_SESSION_SCHEMA_VERSION,
  type InvestigationSessionRecord,
} from '@/services/investigationSessionStore';
import { createMockNavigation } from '@/test/createMockNavigation';
import { defined } from '@/test/defined';

vi.mock('@/hooks/useNavigation');
vi.mock('@/hooks/useInvestigationSessionKey');

const mockUseNavigation = vi.mocked(useNavigation);
const mockUseInvestigationSessionKey = vi.mocked(useInvestigationSessionKey);

const selectedAsset = { space: 'cdf_cdm', externalId: 'pump-1', name: 'Pump 1' };
const problemDescription = 'High vibration';
const sessionKey = defined(buildInvestigationSessionKey({
  assetSpace: selectedAsset.space,
  assetExternalId: selectedAsset.externalId,
  problemDescription,
}));

function createStoredSessionWithEvidence(): InvestigationSessionRecord {
  return {
    key: sessionKey,
    schemaVersion: INVESTIGATION_SESSION_SCHEMA_VERSION,
    meta: {
      assetSpace: selectedAsset.space,
      assetExternalId: selectedAsset.externalId,
      problemDescription,
      assetName: selectedAsset.name,
      savedAt: '2026-07-01T12:00:00.000Z',
      lastAccessedAt: '2026-07-01T12:00:00.000Z',
    },
    evidence: {
      data: createEmptyParsedEvidence(),
      removed: {
        files: [],
        timeSeries: [],
        workOrders: [],
        notifications: [],
        assets: []
      },
      completedAt: '2026-07-01T12:00:00.000Z',
    },
  };
}

describe(StartDataRetrievalButton.name, () => {
  it('starts fresh data retrieval when no cache exists', async () => {
    const beginDataRetrieval = vi.fn();
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        beginDataRetrieval,
        fetchStoredSession: vi.fn(async () => null),
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);

    render(<StartDataRetrievalButton />);

    const startButton = await waitFor(() =>
      screen.getByRole('button', { name: /start data retrieval/i }),
    );
    await userEvent.click(startButton);
    expect(beginDataRetrieval).toHaveBeenCalledWith('run-fresh');
  });

  it('continues with cached evidence as the primary action when stored evidence exists', async () => {
    const beginDataRetrieval = vi.fn();
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        beginDataRetrieval,
        fetchStoredSession: vi.fn(async () => createStoredSessionWithEvidence()),
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);

    render(<StartDataRetrievalButton />);

    const continueButton = await waitFor(() =>
      screen.getByRole('button', { name: /continue to data retrieval/i }),
    );
    await userEvent.click(continueButton);
    expect(beginDataRetrieval).toHaveBeenCalledWith('use-cached');
  });

  it('offers run fresh in the split menu when stored evidence exists', async () => {
    const beginDataRetrieval = vi.fn();
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        beginDataRetrieval,
        fetchStoredSession: vi.fn(async () => createStoredSessionWithEvidence()),
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);

    render(<StartDataRetrievalButton />);

    await waitFor(() => {
      expect(screen.getByRole('button', { name: 'Data retrieval options' })).toBeInTheDocument();
    });
    await userEvent.click(screen.getByRole('button', { name: 'Data retrieval options' }));
    await userEvent.click(screen.getByRole('menuitem', { name: /run fresh data retrieval/i }));
    expect(beginDataRetrieval).toHaveBeenCalledWith('run-fresh');
  });
});
