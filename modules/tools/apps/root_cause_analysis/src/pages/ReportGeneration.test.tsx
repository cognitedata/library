import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';

import { useInvestigationSessionKey } from '@/hooks/useInvestigationSessionKey';
import { useNavigation } from '@/hooks/useNavigation';
import { useRcaCanvasExportViewModel } from '@/hooks/useRcaCanvasExportViewModel';
import { ReportGeneration } from '@/pages/ReportGeneration';
import { buildInvestigationSessionKey } from '@/services/investigationSessionKey';
import { createMockNavigation } from '@/test/createMockNavigation';

import '@/test/mockStreamingText';
import { defined } from '@/test/defined';

vi.mock('@/hooks/useNavigation');
vi.mock('@/hooks/useInvestigationSessionKey');
vi.mock('@/hooks/useRcaCanvasExportViewModel');

const mockUseNavigation = vi.mocked(useNavigation);
const mockUseInvestigationSessionKey = vi.mocked(useInvestigationSessionKey);
const mockUseRcaCanvasExportViewModel = vi.mocked(useRcaCanvasExportViewModel);

const idleCanvasExport = {
  status: 'idle' as const,
  progress: null,
  conflict: null,
  defaultCanvasName: null,
  suggestedNewName: null,
  result: null,
  error: null,
  populateWarnings: [],
  isBusy: false,
  canOverwrite: false,
  isConflictDialogOpen: false,
  showOpenPrompt: false,
  startCreate: vi.fn(),
  confirmOverwrite: vi.fn(),
  confirmNewName: vi.fn(),
  cancelConflict: vi.fn(),
  dismissOpenPrompt: vi.fn(),
  openResultCanvas: vi.fn(() => false),
  reset: vi.fn(),
};

const selectedAsset = {
  space: 'cdf_cdm',
  externalId: 'pump-1',
  name: 'Feed Pump',
  sourceId: 'P-2201A',
  description: 'Main seawater pump',
};

const problemDescription = 'High vibration on bearing';

const sessionKey = defined(buildInvestigationSessionKey({
  assetSpace: selectedAsset.space,
  assetExternalId: selectedAsset.externalId,
  problemDescription,
}));

describe('ReportGeneration', () => {
  beforeEach(() => {
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);
    mockUseRcaCanvasExportViewModel.mockReturnValue(idleCanvasExport);
  });

  it('prompts user to complete RCA when no draft is cached', () => {
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset: { space: 'cdf_cdm', externalId: 'pump-1', name: 'Pump 1' },
        problemDescription: 'High vibration',
        activeSessionKey: sessionKey,
        currentPage: 'report-generation',
      }),
    );
    mockUseInvestigationSessionKey.mockReturnValue(sessionKey);

    render(<ReportGeneration />);
    expect(screen.getByText(/no rca draft is cached/i)).toBeInTheDocument();
  });

  it('renders report sections and triggers print on download', async () => {    const user = userEvent.setup();
    const printSpy = vi.spyOn(window, 'print').mockImplementation(() => {});

    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        investigationEvidenceCache: {
          [sessionKey]: {
            files: [{ space: 'cdf_cdm', externalId: 'file-1', name: 'Report' }],
            timeSeries: [],
            assets: [],
            workOrders: [],
            notifications: [],
          },
        },
        rcaCache: {
          [sessionKey]: '# Executive Summary\n\nBearing wear identified.',
        },
        currentPage: 'report-generation',
      }),
    );

    render(<ReportGeneration />);

    expect(screen.getByRole('heading', { name: /investigation report/i })).toBeInTheDocument();
    expect(screen.getByText('High vibration on bearing')).toBeInTheDocument();
    expect(screen.getByText('Feed Pump')).toBeInTheDocument();
    expect(screen.getByText(/Source ID: P-2201A/)).toBeInTheDocument();
    expect(screen.getByRole('heading', { level: 1, name: 'Executive Summary' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /open in industrial canvas/i })).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /download pdf/i }));
    expect(printSpy).toHaveBeenCalled();

    printSpy.mockRestore();
  });

  it('allows the report to flow across multiple printed pages', () => {
    // Arrange
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        investigationEvidenceCache: {
          [sessionKey]: {
            files: [{ space: 'cdf_cdm', externalId: 'file-1', name: 'Report' }],
            timeSeries: [],
            assets: [],
            workOrders: [],
            notifications: [],
          },
        },
        rcaCache: {
          [sessionKey]: '# Executive Summary\n\nBearing wear identified.',
        },
        currentPage: 'report-generation',
      }),
    );

    // Act
    const { container } = render(<ReportGeneration />);

    // Assert — scroll region must not constrain height or clip in print
    const scrollRegion = container.querySelector(
      '.report-export-document',
    )?.parentElement;
    expect(scrollRegion).not.toBeNull();
    expect(scrollRegion?.className).toContain('print:overflow-visible');
    expect(scrollRegion?.className).toContain('print:h-auto');
    expect(scrollRegion?.className).toContain('print:flex-none');

    // Assert — the RCA body section must allow page breaks (no avoid-page)
    const sections = container.querySelectorAll('article section');
    expect(sections.length).toBeGreaterThan(0);
    sections.forEach((section) => {
      expect(section.className).not.toContain(
        'print:break-inside-avoid-page',
      );
    });
  });

  it('shows the intake notification in the report header when present', () => {
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        startingPoint: {
          asset: selectedAsset,
          problemDescription,
          notification: {
            space: 'ops',
            externalId: 'notif-001',
            title: 'Vibration alarm',
            description: 'Exceeded threshold',
            dueDate: '2026-07-01',
          },
        },
        activeSessionKey: sessionKey,
        investigationEvidenceCache: {
          [sessionKey]: {
            files: [{ space: 'cdf_cdm', externalId: 'file-1', name: 'Report' }],
            timeSeries: [],
            assets: [],
            workOrders: [],
            notifications: [],
          },
        },
        rcaCache: {
          [sessionKey]: '# Executive Summary\n\nBearing wear identified.',
        },
        currentPage: 'report-generation',
      }),
    );

    render(<ReportGeneration />);

    expect(screen.getByRole('heading', { name: 'Notification' })).toBeInTheDocument();
    expect(screen.getByText('Vibration alarm')).toBeInTheDocument();
    expect(screen.getByText('Exceeded threshold')).toBeInTheDocument();
    expect(screen.getByText('Date: 2026-07-01')).toBeInTheDocument();
    expect(screen.getByText('ops:notif-001')).toBeInTheDocument();
  });

  it('shows canvas export progress in a modal instead of the page body', () => {
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        activeSessionKey: sessionKey,
        investigationEvidenceCache: {
          [sessionKey]: {
            files: [{ space: 'cdf_cdm', externalId: 'file-1', name: 'Report' }],
            timeSeries: [],
            assets: [],
            workOrders: [],
            notifications: [],
          },
        },
        rcaCache: {
          [sessionKey]: '# Executive Summary\n\nBearing wear identified.',
        },
        currentPage: 'report-generation',
      }),
    );

    mockUseRcaCanvasExportViewModel.mockReturnValue({
      ...idleCanvasExport,
      isBusy: true,
      progress: {
        message: 'Analyzing RCA layout and selecting evidence…',
        percent: 42,
      },
    });

    render(<ReportGeneration />);

    expect(
      screen.getByRole('dialog', { name: /preparing industrial canvas/i }),
    ).toBeInTheDocument();
    expect(
      screen.getByText(/this may take a moment while evidence is placed on the canvas/i),
    ).toBeInTheDocument();
    expect(
      screen.getByText('Analyzing RCA layout and selecting evidence…'),
    ).toBeInTheDocument();
    expect(screen.getAllByRole('status')).toHaveLength(1);
  });

  it('opens an existing canvas link when export already succeeded', async () => {
    const user = userEvent.setup();
    const openResultCanvas = vi.fn(() => true);

    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        selectedAsset,
        problemDescription,
        startingPoint: {
          asset: selectedAsset,
          problemDescription,
        },
        activeSessionKey: sessionKey,
        investigationEvidenceCache: {
          [sessionKey]: {
            files: [{ space: 'cdf_cdm', externalId: 'file-1', name: 'Report' }],
            timeSeries: [],
            assets: [],
            workOrders: [],
            notifications: [],
          },
        },
        rcaCache: {
          [sessionKey]: '# Executive Summary\n\nBearing wear identified.',
        },
        currentPage: 'report-generation',
      }),
    );

    mockUseRcaCanvasExportViewModel.mockReturnValue({
      ...idleCanvasExport,
      status: 'success',
      result: {
        canvasId: 'canvas-existing',
        canvasLink: 'https://fusion.test/canvas/canvas-existing',
      },
      openResultCanvas,
    });

    render(<ReportGeneration />);

    await user.click(screen.getByRole('button', { name: /open in industrial canvas/i }));

    expect(openResultCanvas).toHaveBeenCalled();
    expect(idleCanvasExport.startCreate).not.toHaveBeenCalled();
  });
});
