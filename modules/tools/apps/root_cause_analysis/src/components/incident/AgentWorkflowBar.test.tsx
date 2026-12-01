import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';

import { AgentWorkflowBar } from './AgentWorkflowBar';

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

const mockUseNavigation = vi.mocked(useNavigation);

const selectedAsset = { space: 'cdf_cdm', externalId: 'pump-1', name: 'Pump 1' };
const problemDescription = 'High vibration';
const sessionKey = defined(buildInvestigationSessionKey({
  assetSpace: selectedAsset.space,
  assetExternalId: selectedAsset.externalId,
  problemDescription,
}));

function createStoredSessionWithEvidenceAndRca(): InvestigationSessionRecord {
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
        assets: [],
      },
      completedAt: '2026-07-01T12:00:00.000Z',
    },
    rca: {
      text: '# RCA draft',
      causeMapLevels: [],
      completedAt: '2026-07-01T13:00:00.000Z',
    },
  };
}

describe(AgentWorkflowBar.name, () => {
  it('renders investigation workflow steps', () => {
    mockUseNavigation.mockReturnValue(createMockNavigation({ currentPage: 'analysis-rca' }));

    render(<AgentWorkflowBar />);
    expect(screen.getByRole('navigation', { name: 'Investigation workflow' })).toBeInTheDocument();
    expect(screen.getByText('Equipment Overview')).toBeInTheDocument();
    expect(screen.getByText('Data Retrieval')).toBeInTheDocument();
    expect(screen.getByText('RCA Analysis')).toBeInTheDocument();
    expect(screen.getByText('Report Export')).toBeInTheDocument();
  });

  it('spans the full content width with page gutters', () => {
    mockUseNavigation.mockReturnValue(createMockNavigation({ currentPage: 'equipment-overview' }));

    render(<AgentWorkflowBar />);

    expect(screen.getByTestId('workflow-bar-container')).toHaveClass('w-full', 'px-6');
  });

  it('marks the current step and shows matching progress', () => {
    mockUseNavigation.mockReturnValue(createMockNavigation({ currentPage: 'analysis-rca' }));

    render(<AgentWorkflowBar />);

    const currentStep = screen.getByRole('button', { name: /RCA Analysis/i });
    expect(currentStep).toHaveAttribute('aria-current', 'step');
    expect(currentStep).toHaveClass('bg-(--workflow-step-current-background)');
    expect(screen.getByText('Step 3 of 4')).toHaveClass('sr-only');
    expect(screen.getByTestId('workflow-progress')).toHaveStyle({ width: '75%' });
    expect(screen.getByRole('progressbar', { name: 'Investigation workflow progress' })).toHaveAttribute(
      'aria-valuenow',
      '3',
    );
    expect(screen.getByRole('button', { name: /Equipment Overview/i })).toHaveClass(
      'bg-secondary-background',
    );
    expect(screen.getByRole('button', { name: /Equipment Overview/i })).not.toHaveAttribute(
      'data-unreachable',
    );
    expect(screen.getByRole('button', { name: /Report Export/i })).toHaveClass(
      'bg-(--workflow-step-unreachable-background,var(--muted-background))',
    );
    expect(screen.getByRole('button', { name: /Report Export/i })).toHaveAttribute(
      'data-unreachable',
      '',
    );
  });

  it('keeps report export disabled while RCA is still in progress', () => {
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        currentPage: 'analysis-rca',
        activeSessionKey: sessionKey,
        investigationEvidenceCache: {
          [sessionKey]: createEmptyParsedEvidence(),
        },
      }),
    );

    render(<AgentWorkflowBar />);

    expect(screen.getByRole('button', { name: /Report Export/i })).toBeDisabled();
  });

  it('enables report export when stored RCA text exists before memory hydration', async () => {
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        currentPage: 'analysis-rca',
        activeSessionKey: sessionKey,
        investigationEvidenceCache: {
          [sessionKey]: createEmptyParsedEvidence(),
        },
        fetchStoredSession: vi.fn(async () => createStoredSessionWithEvidenceAndRca()),
      }),
    );

    render(<AgentWorkflowBar />);

    expect(await screen.findByRole('button', { name: /Report Export/i })).toBeEnabled();
    expect(screen.getByTestId('workflow-progress')).toHaveStyle({ width: '100%' });
  });

  it('enables report export once RCA output is cached in memory', async () => {
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        currentPage: 'analysis-rca',
        activeSessionKey: sessionKey,
        rcaCache: { [sessionKey]: '# RCA draft' },
        fetchStoredSession: vi.fn(
          (): Promise<InvestigationSessionRecord | null> => new Promise(() => {}),
        ),
      }),
    );

    render(<AgentWorkflowBar />);

    expect(await screen.findByRole('button', { name: /Report Export/i })).toBeEnabled();
    expect(screen.getByTestId('workflow-progress')).toHaveStyle({ width: '100%' });
  });

  it('allows forward navigation when cached evidence and RCA exist', async () => {
    const user = userEvent.setup();
    const navigate = vi.fn();
    const fetchStoredSession = vi.fn(async () => createStoredSessionWithEvidenceAndRca());

    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        currentPage: 'equipment-overview',
        activeSessionKey: sessionKey,
        navigate,
        fetchStoredSession,
      }),
    );

    render(<AgentWorkflowBar />);

    const rcaStep = await screen.findByRole('button', { name: /RCA Analysis/i });
    await waitFor(() => expect(rcaStep).toBeEnabled());

    await user.click(rcaStep);
    expect(navigate).toHaveBeenCalledWith('analysis-rca');
  });

  it('hydrates stored evidence before navigating forward from equipment overview', async () => {
    const user = userEvent.setup();
    const navigate = vi.fn();
    const loadEvidenceFromStore = vi.fn(async () => true);
    const fetchStoredSession = vi.fn(async () => createStoredSessionWithEvidenceAndRca());

    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        currentPage: 'equipment-overview',
        activeSessionKey: sessionKey,
        navigate,
        fetchStoredSession,
        loadEvidenceFromStore,
      }),
    );

    render(<AgentWorkflowBar />);

    const dataStep = await screen.findByRole('button', { name: /Data Retrieval/i });
    await waitFor(() => expect(dataStep).toBeEnabled());

    await user.click(dataStep);

    await waitFor(() => expect(loadEvidenceFromStore).toHaveBeenCalled());
    expect(navigate).toHaveBeenCalledWith('data-retrieval');
  });

  it('keeps later steps disabled when no cached progress exists', async () => {
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        currentPage: 'equipment-overview',
        activeSessionKey: sessionKey,
        fetchStoredSession: vi.fn(async () => null),
      }),
    );

    render(<AgentWorkflowBar />);

    await waitFor(() => {
      expect(screen.getByRole('button', { name: /Data Retrieval/i })).toBeDisabled();
    });
    expect(screen.getByRole('button', { name: /RCA Analysis/i })).toBeDisabled();
    expect(screen.getByRole('button', { name: /Report Export/i })).toBeDisabled();
  });

  it('shows full progress when RCA is cached but user is on equipment overview', async () => {
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        currentPage: 'equipment-overview',
        activeSessionKey: sessionKey,
        fetchStoredSession: vi.fn(async () => createStoredSessionWithEvidenceAndRca()),
      }),
    );

    render(<AgentWorkflowBar />);

    await waitFor(() => {
      expect(screen.getByTestId('workflow-progress')).toHaveStyle({ width: '100%' });
    });
    expect(screen.getByRole('progressbar', { name: 'Investigation workflow progress' })).toHaveAttribute(
      'aria-valuenow',
      '4',
    );
  });

  it('confirms before starting a new RCA', async () => {
    const user = userEvent.setup();
    const resetFlow = vi.fn();
    mockUseNavigation.mockReturnValue(createMockNavigation({ resetFlow }));

    render(<AgentWorkflowBar />);

    await user.click(screen.getByRole('button', { name: 'New RCA' }));

    expect(screen.getByRole('dialog')).toBeInTheDocument();
    expect(screen.getByText('Start a new RCA?')).toBeInTheDocument();
    expect(resetFlow).not.toHaveBeenCalled();

    await user.click(screen.getByRole('button', { name: 'Start New RCA' }));

    expect(resetFlow).toHaveBeenCalledOnce();
  });

  it('does not reset when the new RCA confirmation is canceled', async () => {
    const user = userEvent.setup();
    const resetFlow = vi.fn();
    mockUseNavigation.mockReturnValue(createMockNavigation({ resetFlow }));

    render(<AgentWorkflowBar />);

    await user.click(screen.getByRole('button', { name: 'New RCA' }));
    await user.click(screen.getByRole('button', { name: 'Cancel' }));

    expect(resetFlow).not.toHaveBeenCalled();
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });
});
