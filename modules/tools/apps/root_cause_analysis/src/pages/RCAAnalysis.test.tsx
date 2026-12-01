import { act, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi, beforeEach } from 'vitest';

import { useAskAtlasPaia } from '@/hooks/useAskAtlasPaia';
import { useInvestigationSessionKey } from '@/hooks/useInvestigationSessionKey';
import { useNavigation } from '@/hooks/useNavigation';
import { useRCAAgent } from '@/hooks/useRCAAgent';
import { RCAAnalysis } from '@/pages/RCAAnalysis';
import { createEmptyParsedEvidence } from '@/services/dataRetrievalTypes';
import { buildInvestigationSessionKey } from '@/services/investigationSessionKey';
import { restoreCauseMapSnapshots, resetCauseMap } from '@/stores/causeMapStore';
import { createMockNavigation } from '@/test/createMockNavigation';

import '@/test/mockStreamingText';
import { defined } from '@/test/defined';

vi.mock('@/hooks/useRCAAgent');
vi.mock('@/hooks/useAskAtlasPaia');
vi.mock('@/hooks/useCauseMapStore', async (importOriginal) => importOriginal());
vi.mock('@/hooks/useNavigation');
vi.mock('@/hooks/useInvestigationSessionKey');

const mockUseRCAAgent = vi.mocked(useRCAAgent);
const mockUseAskAtlasPaia = vi.mocked(useAskAtlasPaia);
const mockUseNavigation = vi.mocked(useNavigation);
const mockUseInvestigationSessionKey = vi.mocked(useInvestigationSessionKey);

const selectedAsset = { space: 'cdf_cdm', externalId: 'pump-1', name: 'Pump 1' };
const problemDescription = 'High vibration';
const sessionKey = defined(buildInvestigationSessionKey({
  assetSpace: selectedAsset.space,
  assetExternalId: selectedAsset.externalId,
  problemDescription,
}));

describe('RCAAnalysis', () => {
  beforeEach(() => {
    resetCauseMap();
    mockUseAskAtlasPaia.mockReturnValue({
      canAskAtlas: false,
      isOpening: false,
      error: null,
      openAskAtlas: vi.fn(async () => undefined),
      clearError: vi.fn(),
    });
  });

  it('prompts user to run data retrieval when evidence is not cached', async () => {
    const loadEvidenceFromStore = vi.fn(async () => false);
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        currentPage: 'analysis-rca',
        loadEvidenceFromStore,
        fetchStoredSession: vi.fn(async () => null),
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
    mockUseRCAAgent.mockReturnValue({
      rcaText: null,
      conversation: null,
      isLoading: false,
      progressMessage: null,
      error: null,
      retry: vi.fn(),
      rcaAgentRunning: false,
    });

    render(<RCAAnalysis />);
    await waitFor(() => {
      expect(loadEvidenceFromStore).toHaveBeenCalled();
    });
    expect(screen.getByText(/no evidence corpus cached/i)).toBeInTheDocument();
  });

  it('shows loading state while hydrating saved evidence on reload', async () => {
    let resolveLoad: ((value: boolean) => void) | undefined;
    const loadEvidenceFromStore = vi.fn(
      () =>
        new Promise<boolean>((resolve) => {
          resolveLoad = resolve;
        }),
    );

    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        currentPage: 'analysis-rca',
        loadEvidenceFromStore,
        fetchStoredSession: vi.fn(async () => null),
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
    mockUseRCAAgent.mockReturnValue({
      rcaText: null,
      conversation: null,
      isLoading: false,
      progressMessage: null,
      error: null,
      retry: vi.fn(),
      rcaAgentRunning: false,
    });

    render(<RCAAnalysis />);

    expect(screen.getByText(/loading saved evidence/i)).toBeInTheDocument();

    await act(async () => {
      resolveLoad?.(false);
    });

    await waitFor(() => {
      expect(screen.getByText(/no evidence corpus cached/i)).toBeInTheDocument();
    });
  });

  it('renders RCA content after saved evidence hydrates into memory', async () => {
    let evidenceCache: Record<string, ReturnType<typeof createEmptyParsedEvidence>> = {};
    let resolveLoad: (() => void) | undefined;
    const loadEvidenceFromStore = vi.fn(
      () =>
        new Promise<boolean>((resolve) => {
          resolveLoad = () => {
            evidenceCache = { [sessionKey]: createEmptyParsedEvidence() };
            resolve(true);
          };
        }),
    );

    mockUseNavigation.mockImplementation(() =>
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        currentPage: 'analysis-rca',
        investigationEvidenceCache: evidenceCache,
        loadEvidenceFromStore,
        loadRcaFromStore: vi.fn(async () => false),
        rcaEntryMode: null,
        clearRcaEntryMode: vi.fn(),
        fetchStoredSession: vi.fn(async () => null),
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
    mockUseRCAAgent.mockReturnValue({
      rcaText: '# Draft',
      conversation: null,
      isLoading: false,
      progressMessage: null,
      error: null,
      retry: vi.fn(),
      rcaAgentRunning: false,
    });

    const { rerender } = render(<RCAAnalysis />);

    expect(screen.getByText(/loading saved evidence/i)).toBeInTheDocument();

    await act(async () => {
      resolveLoad?.();
    });

    rerender(<RCAAnalysis />);

    await waitFor(() => {
      expect(screen.getByRole('heading', { level: 1, name: 'Draft' })).toBeInTheDocument();
    });
    expect(screen.queryByText(/no evidence corpus cached/i)).not.toBeInTheDocument();
  });

  it('renders the RCA draft as markdown', () => {
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        investigationEvidenceCache: {
          [sessionKey]: { files: [], timeSeries: [], assets: [], workOrders: [], notifications: [] },
        },
        currentPage: 'analysis-rca',
        fetchStoredSession: vi.fn(async () => null),
        loadRcaFromStore: vi.fn(async () => false),
        rcaEntryMode: null,
        clearRcaEntryMode: vi.fn(),
        rcaCache: {},
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
    mockUseRCAAgent.mockReturnValue({
      rcaText: '# Executive Summary\n\nPump bearing wear identified.',
      conversation: null,
      isLoading: false,
      progressMessage: null,
      error: null,
      retry: vi.fn(),
      rcaAgentRunning: false,
    });

    render(<RCAAnalysis />);
    expect(screen.getByRole('heading', { level: 1, name: 'Executive Summary' })).toBeInTheDocument();
    expect(screen.getByText('Pump bearing wear identified.')).toBeInTheDocument();
    expect(screen.getByTestId('rca-report-scroll-region')).toHaveClass('overflow-y-auto');
  });

  it('calls openAskAtlas when Ask Atlas is clicked', async () => {
    const user = userEvent.setup();
    const openAskAtlas = vi.fn(async () => undefined);
    mockUseAskAtlasPaia.mockReturnValue({
      canAskAtlas: true,
      isOpening: false,
      error: null,
      openAskAtlas,
      clearError: vi.fn(),
    });
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        investigationEvidenceCache: {
          [sessionKey]: { files: [], timeSeries: [], assets: [], workOrders: [], notifications: [] },
        },
        currentPage: 'analysis-rca',
        fetchStoredSession: vi.fn(async () => null),
        loadRcaFromStore: vi.fn(async () => false),
        rcaEntryMode: null,
        clearRcaEntryMode: vi.fn(),
        rcaCache: {},
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
    mockUseRCAAgent.mockReturnValue({
      rcaText: '# Executive Summary\n\nPump bearing wear identified.',
      conversation: null,
      isLoading: false,
      progressMessage: null,
      error: null,
      retry: vi.fn(),
      rcaAgentRunning: false,
    });

    render(<RCAAnalysis />);
    await user.click(screen.getByRole('button', { name: /ask atlas/i }));

    expect(openAskAtlas).toHaveBeenCalledWith({
      sessionKey,
      rcaText: '# Executive Summary\n\nPump bearing wear identified.',
    });
  });

  it('shows Ask Atlas when Fusion host API is available', () => {
    const openAskAtlas = vi.fn(async () => undefined);
    mockUseAskAtlasPaia.mockReturnValue({
      canAskAtlas: true,
      isOpening: false,
      error: null,
      openAskAtlas,
      clearError: vi.fn(),
    });
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        investigationEvidenceCache: {
          [sessionKey]: { files: [], timeSeries: [], assets: [], workOrders: [], notifications: [] },
        },
        currentPage: 'analysis-rca',
        fetchStoredSession: vi.fn(async () => null),
        loadRcaFromStore: vi.fn(async () => false),
        rcaEntryMode: null,
        clearRcaEntryMode: vi.fn(),
        rcaCache: {},
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
    mockUseRCAAgent.mockReturnValue({
      rcaText: '# Executive Summary\n\nPump bearing wear identified.',
      conversation: null,
      isLoading: false,
      progressMessage: null,
      error: null,
      retry: vi.fn(),
      rcaAgentRunning: false,
    });

    render(<RCAAnalysis />);
    expect(screen.getByRole('button', { name: /ask atlas/i })).toBeInTheDocument();
  });

  it('does not show an evidence preview panel until a source ref is selected', async () => {
    const user = userEvent.setup();
    const tsSpace = 'sp_ts';
    const tsExternalId = 'ts-1';
    const tsName = 'PI-PRESSURE';
    const tsHref = `https://cdf-source-ref/timeseries/${encodeURIComponent(tsSpace)}/${encodeURIComponent(tsExternalId)}`;

    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        investigationEvidenceCache: {
          [sessionKey]: {
            files: [],
            timeSeries: [{ space: tsSpace, externalId: tsExternalId, name: tsName }],
            assets: [],
            workOrders: [],
            notifications: [],
          },
        },
        currentPage: 'analysis-rca',
        fetchStoredSession: vi.fn(async () => null),
        loadRcaFromStore: vi.fn(async () => false),
        rcaEntryMode: null,
        clearRcaEntryMode: vi.fn(),
        rcaCache: {},
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
    mockUseRCAAgent.mockReturnValue({
      rcaText: `# Executive Summary\n\nSee [${tsName}](${tsHref}) for pressure data.`,
      conversation: null,
      isLoading: false,
      progressMessage: null,
      error: null,
      retry: vi.fn(),
      rcaAgentRunning: false,
    });

    render(<RCAAnalysis />);

    expect(screen.queryByLabelText('Evidence preview')).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: tsName }));
    expect(screen.getByLabelText('Evidence preview')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Close preview' }));
    expect(screen.queryByLabelText('Evidence preview')).not.toBeInTheDocument();
  });

  it('shows loading progress while the RCA agent runs', () => {
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        investigationEvidenceCache: {
          [sessionKey]: { files: [], timeSeries: [], assets: [], workOrders: [], notifications: [] },
        },
        currentPage: 'analysis-rca',
        fetchStoredSession: vi.fn(async () => null),
        loadRcaFromStore: vi.fn(async () => false),
        rcaEntryMode: null,
        clearRcaEntryMode: vi.fn(),
        rcaCache: {},
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
    mockUseRCAAgent.mockReturnValue({
      rcaText: null,
      conversation: null,
      isLoading: true,
      progressMessage: 'Classifying root causes…',
      error: null,
      retry: vi.fn(),
      rcaAgentRunning: true,
    });

    render(<RCAAnalysis />);

    expect(screen.getByText('Classifying root causes…')).toBeInTheDocument();
  });

  it('shows retry UI when the RCA agent fails', async () => {
    const retry = vi.fn();
    const user = userEvent.setup();

    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        activeFlow: 'investigation',
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        investigationEvidenceCache: {
          [sessionKey]: { files: [], timeSeries: [], assets: [], workOrders: [], notifications: [] },
        },
        currentPage: 'analysis-rca',
        fetchStoredSession: vi.fn(async () => null),
        loadRcaFromStore: vi.fn(async () => false),
        clearRcaLayerFromStore: vi.fn(async () => undefined),
        rcaEntryMode: null,
        clearRcaEntryMode: vi.fn(),
        rcaCache: {},
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
    mockUseRCAAgent.mockReturnValue({
      rcaText: null,
      conversation: null,
      isLoading: false,
      progressMessage: null,
      error: new Error('Agent unavailable'),
      retry,
      rcaAgentRunning: false,
    });

    render(<RCAAnalysis />);

    expect(screen.getByText('Agent unavailable')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /retry/i }));
    expect(retry).toHaveBeenCalled();
  });

  it('can reopen the cause map sidebar after closing it', async () => {
    const user = userEvent.setup();

    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        investigationEvidenceCache: {
          [sessionKey]: { files: [], timeSeries: [], assets: [], workOrders: [], notifications: [] },
        },
        currentPage: 'analysis-rca',
        fetchStoredSession: vi.fn(async () => null),
        loadRcaFromStore: vi.fn(async () => false),
        rcaEntryMode: null,
        clearRcaEntryMode: vi.fn(),
        rcaCache: {},
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
    mockUseRCAAgent.mockReturnValue({
      rcaText: '# Executive Summary\n\nPump bearing wear identified.',
      conversation: null,
      isLoading: false,
      progressMessage: null,
      error: null,
      retry: vi.fn(),
      rcaAgentRunning: false,
    });

    render(<RCAAnalysis />);

    const header = screen.getByRole('heading', { name: 'ISO 14224 Cause Map' }).closest('header');
    expect(header).not.toBeNull();
    await user.click(within(header as HTMLElement).getByRole('button'));
    expect(screen.queryByText(/no cause map data/i)).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /cause map details/i }));
    expect(screen.getByText(/no cause map data/i)).toBeInTheDocument();
  });

  it('renders restored cause map levels from inspection snapshot', () => {
    const restoredLevel = {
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
    restoreCauseMapSnapshots({ [sessionKey]: [restoredLevel] });

    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        investigationEvidenceCache: {
          [sessionKey]: { files: [], timeSeries: [], assets: [], workOrders: [], notifications: [] },
        },
        currentPage: 'analysis-rca',
        fetchStoredSession: vi.fn(async () => null),
        loadRcaFromStore: vi.fn(async () => false),
        rcaEntryMode: null,
        clearRcaEntryMode: vi.fn(),
        rcaCache: { [sessionKey]: '# Saved RCA' },
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
    mockUseRCAAgent.mockReturnValue({
      rcaText: '# Saved RCA',
      conversation: null,
      isLoading: false,
      progressMessage: null,
      error: null,
      retry: vi.fn(),
      rcaAgentRunning: false,
    });

    render(<RCAAnalysis />);

    expect(screen.getByText('Centrifugal pump')).toBeInTheDocument();
  });
});
