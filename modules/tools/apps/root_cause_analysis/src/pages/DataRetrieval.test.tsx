import { useCogniteSdk } from '@cognite/app-sdk/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { NavigationProvider } from '@/contexts/NavigationProvider';
import { useAgentAvailability } from '@/hooks/useAgentAvailability';
import { useEvidenceRetrieval } from '@/hooks/useEvidenceRetrieval';
import { useInvestigationSessionKey } from '@/hooks/useInvestigationSessionKey';
import { useNavigation } from '@/hooks/useNavigation';
import { DataRetrieval } from '@/pages/DataRetrieval';
import type { ParsedEvidence } from '@/services/dataRetrievalTypes'; 
import { buildInvestigationSessionKey } from '@/services/investigationSessionKey';
import { createMockNavigation } from '@/test/createMockNavigation';

import '@/test/mockStreamingText';
import { defined } from '@/test/defined';

vi.mock('@/hooks/useEvidenceRetrieval');
vi.mock('@/hooks/useAgentAvailability');
vi.mock('@/hooks/useNavigation');
vi.mock('@/hooks/useInvestigationSessionKey');
vi.mock('@/services/enrichEvidence', () => ({
  enrichEvidence: vi.fn(async (_sdk, evidence: ParsedEvidence) => evidence),
}));

const mockUseEvidenceRetrieval = vi.mocked(useEvidenceRetrieval);
const mockUseAgentAvailability = vi.mocked(useAgentAvailability);
const mockUseNavigation = vi.mocked(useNavigation);
const mockUseInvestigationSessionKey = vi.mocked(useInvestigationSessionKey);
const mockUseCogniteSdk = vi.mocked(useCogniteSdk);

const selectedAsset = {
  space: 'cdf_cdm',
  externalId: 'pump-001',
  name: 'Pump 001',
  sourceId: 'SRC-1',
};

const problemDescription = 'Leak detected';

const sessionKey = defined(buildInvestigationSessionKey({
  assetSpace: selectedAsset.space,
  assetExternalId: selectedAsset.externalId,
  problemDescription,
}));

const evidence: ParsedEvidence = {
  files: [{ space: 'cdf_cdm', externalId: 'file-1', name: 'Manual' }],
  timeSeries: [{ space: 'cdf_cdm', externalId: 'ts-1', name: 'Pressure' }],
  workOrders: [],
  notifications: [],
  assets: [
    {
      space: 'cdf_cdm',
      externalId: 'eq-1',
      name: 'Motor',
      type: 'equipment' as const,
    },
  ],
};

function renderPage() {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  return render(
    <QueryClientProvider client={queryClient}>
      <NavigationProvider>
        <DataRetrieval />
      </NavigationProvider>
    </QueryClientProvider>,
  );
}

function mockInvestigationNavigation(
  overrides: Parameters<typeof createMockNavigation>[0] = {},
) {
  mockUseNavigation.mockReturnValue(
    createMockNavigation({
      activeFlow: 'investigation',
      selectedAsset,
      problemDescription,
      activeSessionKey: sessionKey,
      investigationEvidenceCache: { [sessionKey]: evidence },
      ...overrides,
    }),
  );
  mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
}

describe('DataRetrieval', () => {
  beforeEach(() => {
    mockUseCogniteSdk.mockReturnValue(null as never);
    mockUseAgentAvailability.mockReturnValue({
      data: { ok: true, issues: [] },
      isError: false,
      error: null,
      isFetching: false,
      refetch: vi.fn(),
    } as never);
  });

  it('shows guidance when no investigation is active', () => {
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        activeFlow: null,
        selectedAsset: null,
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(null);
    mockUseEvidenceRetrieval.mockReturnValue({
      data: undefined,
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();
    expect(screen.getByText(/start an investigation/i)).toBeInTheDocument();
  });

  it('places continue in the header and evidence type tabs with counts', async () => {
    const beginRcaAnalysis = vi.fn();
    mockInvestigationNavigation({ beginRcaAnalysis });
    mockUseEvidenceRetrieval.mockReturnValue({
      data: { evidence, conversation: [] },
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    expect(screen.queryByRole('heading', { name: 'Data retrieval' })).not.toBeInTheDocument();
    expect(screen.getByText('Pump 001')).toBeInTheDocument();
    expect(screen.getByText('pump-001')).toBeInTheDocument();
    expect(screen.getByText('Problem description')).toBeInTheDocument();
    expect(screen.getByText(/Leak detected/)).toBeInTheDocument();

    const continueButton = await waitFor(() =>
      screen.getByRole('button', { name: /continue to rca analysis/i }),
    );
    expect(continueButton).toBeInTheDocument();
    await userEvent.click(continueButton);
    expect(beginRcaAnalysis).toHaveBeenCalledWith('run-fresh');
    expect(screen.getByTestId('evidence-tab-bar')).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /files/i })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /time series/i })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /related assets/i })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Check all' })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Uncheck all' })).not.toBeInTheDocument();
  });

  it('shows the removed-evidence toggle only for the active tab', async () => {
    const user = userEvent.setup();
    const removedFromEvidence = {
      [sessionKey]: {
        files: ['cdf_cdm:file-1'],
        timeSeries: [],
        assets: [],
        workOrders: [],
        notifications: [],
      },
    };
    mockInvestigationNavigation({
      removedFromEvidence,
      isEvidenceRemoved: vi.fn((_key, kind, key) => {
        return kind === 'files' && key === 'cdf_cdm:file-1';
      }),
    });
    mockUseEvidenceRetrieval.mockReturnValue({
      data: { evidence, conversation: [] },
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    expect(screen.queryByText('Manual')).not.toBeInTheDocument();
    const showRemovedButton = screen.getByRole('button', { name: 'Show all evidence' });
    expect(showRemovedButton).toBeInTheDocument();
    expect(screen.getByTestId('evidence-tab-bar')).not.toContainElement(showRemovedButton);

    await user.click(screen.getByRole('tab', { name: /time series/i }));
    expect(screen.queryByRole('button', { name: 'Show all evidence' })).not.toBeInTheDocument();
    expect(
      screen.queryByRole('button', { name: 'Show only included evidence' }),
    ).not.toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /files/i }));
    expect(screen.getByRole('button', { name: 'Show all evidence' })).toBeInTheDocument();

    const showRemovedButtonAgain = screen.getByRole('button', { name: 'Show all evidence' });
    await user.hover(showRemovedButtonAgain);
    expect(
      await screen.findByText(
        'Shows included and excluded evidence. Excluded evidence remains out of the RCA.',
      ),
    ).toBeInTheDocument();

    await user.unhover(showRemovedButtonAgain);
    await user.click(showRemovedButtonAgain);

    expect(screen.getByText('Manual')).toBeInTheDocument();
    const hideRemovedButton = screen.getByRole('button', {
      name: 'Show only included evidence',
    });
    expect(hideRemovedButton).toBeInTheDocument();

    await user.hover(hideRemovedButton);
    expect(
      await screen.findByText(
        'Shows only evidence included in the RCA.',
      ),
    ).toBeInTheDocument();
  });

  it('does not show removed toggle when nothing has been removed', () => {
    mockInvestigationNavigation();
    mockUseEvidenceRetrieval.mockReturnValue({
      data: { evidence, conversation: [] },
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    expect(screen.queryByRole('button', { name: /show removed/i })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /hide removed/i })).not.toBeInTheDocument();
  });

  it('keeps removed-evidence visibility state scoped to each tab', async () => {
    const user = userEvent.setup();
    const removedFromEvidence = {
      [sessionKey]: {
        files: ['cdf_cdm:file-1'],
        timeSeries: ['cdf_cdm:ts-1'],
        assets: [],
        workOrders: [],
        notifications: [],
      },
    };
    mockInvestigationNavigation({
      removedFromEvidence,
      isEvidenceRemoved: vi.fn((_key, kind, key) => {
        return (
          (kind === 'files' && key === 'cdf_cdm:file-1') ||
          (kind === 'timeSeries' && key === 'cdf_cdm:ts-1')
        );
      }),
    });
    mockUseEvidenceRetrieval.mockReturnValue({
      data: { evidence, conversation: [] },
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    await user.click(screen.getByRole('button', { name: 'Show all evidence' }));
    expect(
      screen.getByRole('button', { name: 'Show only included evidence' }),
    ).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /time series/i }));
    expect(screen.getByRole('button', { name: 'Show all evidence' })).toBeInTheDocument();
    expect(
      screen.queryByRole('button', { name: 'Show only included evidence' }),
    ).not.toBeInTheDocument();
    expect(screen.queryByText('Pressure')).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Show all evidence' }));
    expect(screen.getByText('Pressure')).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /files/i }));
    expect(
      screen.getByRole('button', { name: 'Show only included evidence' }),
    ).toBeInTheDocument();
  });

  it('shows notification starting point details in the header', async () => {
    mockInvestigationNavigation({
      startingPoint: {
        asset: selectedAsset,
        problemDescription,
        notification: {
          space: 'ops',
          externalId: 'notif-001',
          title: 'Vibration alarm',
          description: 'Exceeded threshold',
        },
      },
    });
    mockUseEvidenceRetrieval.mockReturnValue({
      data: { evidence, conversation: [] },
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    expect(screen.getByText('Vibration alarm')).toBeInTheDocument();
    expect(screen.getByText('notif-001')).toBeInTheDocument();
    expect(screen.getByText('Problem description')).toBeInTheDocument();
    expect(screen.getByText(/Leak detected/)).toBeInTheDocument();
  });

  it('shows loading state while agent retrieval is in progress', async () => {
    mockInvestigationNavigation({
      investigationEvidenceCache: {},
      loadEvidenceFromStore: vi.fn(async () => false),
    });
    mockUseEvidenceRetrieval.mockReturnValue({
      data: undefined,
      conversation: null,
      isLoading: true,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    await waitFor(() => {
      expect(screen.getByText(/running data retrieval agent/i)).toBeInTheDocument();
    });
    expect(screen.queryByTestId('evidence-tab-bar')).not.toBeInTheDocument();
  });

  it('shows error state with retry action', async () => {
    const user = userEvent.setup();
    const refetch = vi.fn();
    mockInvestigationNavigation({ investigationEvidenceCache: {} });
    mockUseEvidenceRetrieval.mockReturnValue({
      data: undefined,
      conversation: null,
      isLoading: false,
      error: new Error('Agent unavailable'),
      refetch,
      isFetching: false,
    } as never);

    renderPage();

    await waitFor(() => {
      expect(screen.getByText(/evidence retrieval failed/i)).toBeInTheDocument();
    });
    expect(screen.getByText('Agent unavailable')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /retry/i }));
    expect(refetch).toHaveBeenCalled();
  });

  it('shows agent availability errors instead of a silent empty state', async () => {
    const refetchAgentAvailability = vi.fn();
    mockInvestigationNavigation({
      investigationEvidenceCache: {},
      loadEvidenceFromStore: vi.fn(async () => false),
    });
    mockUseAgentAvailability.mockReturnValue({
      data: {
        ok: false,
        issues: [{ kind: 'request', message: 'Agent lookup failed: 401' }],
      },
      isError: false,
      error: null,
      isFetching: false,
      refetch: refetchAgentAvailability,
    } as never);
    mockUseEvidenceRetrieval.mockReturnValue({
      data: undefined,
      conversation: null,
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    await waitFor(() => {
      expect(screen.getByText(/cannot run data retrieval agent/i)).toBeInTheDocument();
    });
    expect(screen.getByText(/agent lookup failed: 401/i)).toBeInTheDocument();
    expect(screen.queryByTestId('evidence-tab-bar')).not.toBeInTheDocument();
  });

  it('shows incomplete retrieval state when the agent never returns evidence', async () => {
    const refetch = vi.fn();
    mockInvestigationNavigation({
      investigationEvidenceCache: {},
      loadEvidenceFromStore: vi.fn(async () => false),
    });
    mockUseEvidenceRetrieval.mockReturnValue({
      data: undefined,
      conversation: null,
      isLoading: false,
      error: null,
      refetch,
      isFetching: false,
    } as never);

    renderPage();

    await waitFor(() => {
      expect(screen.getByText(/evidence retrieval did not complete/i)).toBeInTheDocument();
    });
    expect(screen.queryByTestId('evidence-tab-bar')).not.toBeInTheDocument();
  });

  it('loads cached evidence when entry mode is use-cached', async () => {
    const loadEvidenceFromStore = vi.fn(async () => true);
    const clearEvidenceEntryMode = vi.fn();
    mockInvestigationNavigation({
      evidenceEntryMode: 'use-cached',
      loadEvidenceFromStore,
      clearEvidenceEntryMode,
      investigationEvidenceCache: {},
    });
    mockUseEvidenceRetrieval.mockReturnValue({
      data: undefined,
      conversation: null,
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    await waitFor(() => {
      expect(loadEvidenceFromStore).toHaveBeenCalled();
      expect(clearEvidenceEntryMode).toHaveBeenCalled();
    });
  });

  it('clears evidence when entry mode is run-fresh', async () => {
    const clearEvidenceAndRcaLayers = vi.fn(async () => undefined);
    const clearEvidenceEntryMode = vi.fn();
    const loadEvidenceFromStore = vi.fn(async () => false);
    mockInvestigationNavigation({
      evidenceEntryMode: 'run-fresh',
      clearEvidenceAndRcaLayers,
      clearEvidenceEntryMode,
      investigationEvidenceCache: {},
      loadEvidenceFromStore,
    });
    mockUseEvidenceRetrieval.mockReturnValue({
      data: undefined,
      conversation: null,
      isLoading: true,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    const view = renderPage();

    await waitFor(() => {
      expect(clearEvidenceAndRcaLayers).toHaveBeenCalled();
      expect(clearEvidenceEntryMode).toHaveBeenCalled();
    });

    mockInvestigationNavigation({
      evidenceEntryMode: null,
      clearEvidenceAndRcaLayers,
      clearEvidenceEntryMode,
      investigationEvidenceCache: {},
      loadEvidenceFromStore,
    });
    view.rerender(
      <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
        <NavigationProvider>
          <DataRetrieval />
        </NavigationProvider>
      </QueryClientProvider>,
    );

    await waitFor(() => {
      expect(screen.getByText(/running data retrieval agent/i)).toBeInTheDocument();
    });
    expect(screen.queryByText(/loading saved evidence/i)).not.toBeInTheDocument();
    expect(loadEvidenceFromStore).not.toHaveBeenCalled();
  });

  it('opens preview beside starting points without nesting it in the evidence panel', async () => {
    const user = userEvent.setup();
    mockInvestigationNavigation();
    mockUseEvidenceRetrieval.mockReturnValue({
      data: { evidence, conversation: [] },
      isLoading: false,
      error: null,
      refetch: vi.fn(),
      isFetching: false,
    } as never);

    renderPage();

    const layout = screen.getByTestId('data-retrieval-layout');
    const mainColumn = screen.getByTestId('data-retrieval-main-column');

    expect(screen.getByText('Pump 001')).toBeInTheDocument();
    expect(screen.queryByLabelText('Evidence preview')).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /manual/i }));

    const preview = screen.getByLabelText('Evidence preview');
    expect(preview).toBeInTheDocument();
    expect(layout).toContainElement(preview);
    expect(mainColumn).not.toContainElement(preview);
    expect(screen.getByText('Pump 001')).toBeInTheDocument();
  });
});
