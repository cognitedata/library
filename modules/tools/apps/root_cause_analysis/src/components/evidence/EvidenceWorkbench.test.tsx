import { fireEvent, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { EvidenceWorkbench } from '@/components/evidence/EvidenceWorkbench';
import { useEvidencePreview } from '@/hooks/useEvidencePreview';
import { useNavigation } from '@/hooks/useNavigation';
import type { ParsedEvidence } from '@/services/dataRetrievalTypes';
import { createMockNavigation } from '@/test/createMockNavigation';

vi.mock('@/hooks/useNavigation');
vi.mock('@/hooks/useEvidencePreview');
vi.mock('@/components/evidence/EvidencePreviewContent', () => ({
  EvidencePreviewContent: () => <div data-testid="evidence-preview-content" />,
}));

const mockUseNavigation = vi.mocked(useNavigation);
const mockUseEvidencePreview = vi.mocked(useEvidencePreview);

const cacheKey = 'session-1';
const evidence: ParsedEvidence = {
  files: [
    {
      space: 'cdf_cdm',
      externalId: 'file-1',
      name: 'Manual',
      description: 'Pump manual',
    },
  ],
  timeSeries: [
    {
      space: 'cdf_cdm',
      externalId: 'ts-1',
      name: 'Pressure',
      description: 'Discharge pressure',
    },
  ],
  workOrders: [],
  notifications: [],
  assets: [
    {
      space: 'cdf_cdm',
      externalId: 'eq-1',
      name: 'Motor',
      type: 'equipment',
    },
  ],
};

describe(EvidenceWorkbench.name, () => {
  const togglePreview = vi.fn();
  const closePreview = vi.fn();
  const removeEvidenceItems = vi.fn();
  const restoreEvidenceItems = vi.fn();

  beforeEach(() => {
    togglePreview.mockReset();
    closePreview.mockReset();
    removeEvidenceItems.mockReset();
    restoreEvidenceItems.mockReset();

    mockUseEvidencePreview.mockReturnValue({
      preview: null,
      openPreview: vi.fn(),
      closePreview,
      togglePreview,
      isPreviewOpen: vi.fn(() => false),
    });

    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        removedFromEvidence: {},
        removeEvidenceItems,
        restoreEvidenceItems,
        isEvidenceRemoved: vi.fn(() => false),
      }),
    );
  });

  it('renders empty state for a tab with no items', () => {
    render(
      <EvidenceWorkbench
        cacheKey={cacheKey}
        evidence={{ ...evidence, workOrders: [] }}
        activeTab="workOrders"
      />,
    );

    expect(screen.getByText(/no work orders were returned/i)).toBeInTheDocument();
  });

  it('renders related assets and toggles preview on row click', async () => {
    const user = userEvent.setup();

    render(
      <EvidenceWorkbench cacheKey={cacheKey} evidence={evidence} activeTab="assets" />,
    );

    expect(screen.getByText('Motor')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /motor/i }));

    expect(togglePreview).toHaveBeenCalledWith(
      expect.objectContaining({
        kind: 'relatedAsset',
        ref: expect.objectContaining({ externalId: 'eq-1' }),
      }),
    );
  });

  it('renders a select-all checkbox for a flat evidence tab', async () => {
    const user = userEvent.setup();
    const flatEvidence = {
      ...createEvidenceWithAllKinds(),
      timeSeries: [
        { space: 'cdf_cdm', externalId: 'ts-1', name: 'Pressure' },
        { space: 'cdf_cdm', externalId: 'ts-2', name: 'Temperature' },
        { space: 'cdf_cdm', externalId: 'ts-3', name: 'Flow' },
        { space: 'cdf_cdm', externalId: 'ts-4', name: 'Level' },
      ],
    };

    render(
      <EvidenceWorkbench
        cacheKey={cacheKey}
        evidence={flatEvidence}
        activeTab="timeSeries"
        onShowRemovedChange={vi.fn()}
      />,
    );

    const checkbox = screen.getByRole('checkbox', {
      name: 'Include all Time series in RCA',
    });
    expect(checkbox).toBeChecked();

    await user.click(checkbox);

    expect(removeEvidenceItems).toHaveBeenCalledWith(cacheKey, [
      { kind: 'timeSeries', itemKey: 'cdf_cdm:ts-1' },
      { kind: 'timeSeries', itemKey: 'cdf_cdm:ts-2' },
      { kind: 'timeSeries', itemKey: 'cdf_cdm:ts-3' },
      { kind: 'timeSeries', itemKey: 'cdf_cdm:ts-4' },
    ]);
  });

  it('shows the selected count and tooltip for partially curated flat evidence', async () => {
    const user = userEvent.setup();
    const flatEvidence = {
      ...createEvidenceWithAllKinds(),
      timeSeries: [
        { space: 'cdf_cdm', externalId: 'ts-1', name: 'Pressure' },
        { space: 'cdf_cdm', externalId: 'ts-2', name: 'Temperature' },
        { space: 'cdf_cdm', externalId: 'ts-3', name: 'Flow' },
        { space: 'cdf_cdm', externalId: 'ts-4', name: 'Level' },
      ],
    };
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        removedFromEvidence: {
          [cacheKey]: {
            files: [],
            timeSeries: ['cdf_cdm:ts-1'],
            assets: [],
            workOrders: [],
            notifications: [],
          },
        },
        removeEvidenceItems,
        restoreEvidenceItems,
        isEvidenceRemoved: vi.fn(
          (_key, kind, itemKey) =>
            kind === 'timeSeries' && itemKey === 'cdf_cdm:ts-1',
        ),
      }),
    );

    render(
      <EvidenceWorkbench
        cacheKey={cacheKey}
        evidence={flatEvidence}
        activeTab="timeSeries"
        onShowRemovedChange={vi.fn()}
      />,
    );

    expect(
      screen.getByRole('checkbox', { name: 'Include all Time series in RCA' }),
    ).toHaveProperty('indeterminate', true);
    const selectedCount = screen.getByText('3/4');
    expect(selectedCount).toBeInTheDocument();
    const curationControls = screen.getByTestId('evidence-curation-controls');
    expect(curationControls).toContainElement(selectedCount);
    expect(curationControls).toContainElement(
      screen.getByRole('button', { name: 'Show all evidence' }),
    );

    await user.hover(selectedCount);
    expect(
      await screen.findByText(
        '3 of 4 available time series will be used in the root cause analysis.',
      ),
    ).toBeInTheDocument();
  });

  it.each(['files', 'timeSeries', 'notifications', 'workOrders', 'assets'] as const)(
    'does not render redundant check-all controls for the %s tab',
    (activeTab) => {
      render(
        <EvidenceWorkbench
          cacheKey={cacheKey}
          evidence={createEvidenceWithAllKinds()}
          activeTab={activeTab}
        />,
      );

      expect(screen.queryByRole('button', { name: 'Check all' })).not.toBeInTheDocument();
      expect(screen.queryByRole('button', { name: 'Uncheck all' })).not.toBeInTheDocument();
    },
  );

  it('keeps a category open when one of several files is removed', async () => {
    const user = userEvent.setup();
    const categorizedEvidence: ParsedEvidence = {
      ...evidence,
      files: [
        {
          space: 'models',
          externalId: 'file-1',
          name: 'Manual',
          fileCategory: {
            space: 'models',
            externalId: 'manuals',
            name: 'Manuals',
          },
        },
        {
          space: 'models',
          externalId: 'file-2',
          name: 'Checklist',
          fileCategory: {
            space: 'models',
            externalId: 'manuals',
            name: 'Manuals',
          },
        },
      ],
    };

    render(
      <EvidenceWorkbench
        cacheKey={cacheKey}
        evidence={categorizedEvidence}
        activeTab="files"
      />,
    );

    expect(screen.getByText('Manual')).toBeInTheDocument();
    await user.click(screen.getAllByRole('button', { name: 'Remove from investigation' })[0]);

    expect(removeEvidenceItems).toHaveBeenCalledWith(cacheKey, [
      { kind: 'files', itemKey: 'models:file-1' },
    ]);
    expect(screen.getByRole('button', { name: 'Manuals' })).toHaveAttribute(
      'aria-expanded',
      'true',
    );
  });

  it('keeps a category open when its last file is removed', async () => {
    const user = userEvent.setup();

    render(
      <EvidenceWorkbench
        cacheKey={cacheKey}
        evidence={{
          ...evidence,
          files: [
            {
              space: 'models',
              externalId: 'file-1',
              name: 'Manual',
              fileCategory: {
                space: 'models',
                externalId: 'manuals',
                name: 'Manuals',
              },
            },
          ],
        }}
        activeTab="files"
      />,
    );

    await user.click(screen.getByRole('button', { name: 'Remove from investigation' }));

    expect(screen.getByRole('button', { name: 'Manuals' })).toHaveAttribute(
      'aria-expanded',
      'true',
    );
  });

  it('shows selected and total counts for partially curated categories', () => {
    const categorizedEvidence = createCategorizedEvidence();
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        removedFromEvidence: {
          [cacheKey]: {
            files: ['models:file-2'],
            timeSeries: [],
            assets: [],
            workOrders: [],
            notifications: [],
          },
        },
        removeEvidenceItems,
        restoreEvidenceItems,
        isEvidenceRemoved: vi.fn(
          (_key, kind, itemKey) => kind === 'files' && itemKey === 'models:file-2',
        ),
      }),
    );

    render(
      <EvidenceWorkbench
        cacheKey={cacheKey}
        evidence={categorizedEvidence}
        activeTab="files"
      />,
    );

    expect(screen.getByText('2/3')).toBeInTheDocument();
    expect(
      screen.getByRole('checkbox', { name: 'Include Manuals in RCA' }),
    ).toHaveProperty('indeterminate', true);
  });

  it('shows zero selected files instead of an empty retrieval state', () => {
    const categorizedEvidence = createCategorizedEvidence();
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        removedFromEvidence: {
          [cacheKey]: {
            files: ['models:file-1', 'models:file-2', 'models:file-3'],
            timeSeries: [],
            assets: [],
            workOrders: [],
            notifications: [],
          },
        },
        removeEvidenceItems,
        restoreEvidenceItems,
        isEvidenceRemoved: vi.fn(
          (_key, kind) => kind === 'files',
        ),
      }),
    );

    render(
      <EvidenceWorkbench
        cacheKey={cacheKey}
        evidence={categorizedEvidence}
        activeTab="files"
      />,
    );

    expect(screen.getByText('0/3')).toBeInTheDocument();
    expect(screen.queryByText(/no files were returned for this asset/i)).not.toBeInTheDocument();
  });

  it('excludes a whole category with one batch update', async () => {
    const user = userEvent.setup();
    const categorizedEvidence = createCategorizedEvidence();

    render(
      <EvidenceWorkbench
        cacheKey={cacheKey}
        evidence={categorizedEvidence}
        activeTab="files"
      />,
    );

    await user.click(screen.getByRole('checkbox', { name: 'Include Manuals in RCA' }));

    expect(removeEvidenceItems).toHaveBeenCalledWith(cacheKey, [
      { kind: 'files', itemKey: 'models:file-1' },
      { kind: 'files', itemKey: 'models:file-2' },
      { kind: 'files', itemKey: 'models:file-3' },
    ]);
    expect(screen.getByRole('button', { name: 'Manuals' })).toHaveAttribute(
      'aria-expanded',
      'true',
    );
  });

  it('restores only excluded files with one batch update', async () => {
    const user = userEvent.setup();
    const categorizedEvidence = createCategorizedEvidence();
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        removedFromEvidence: {
          [cacheKey]: {
            files: ['models:file-2'],
            timeSeries: [],
            assets: [],
            workOrders: [],
            notifications: [],
          },
        },
        removeEvidenceItems,
        restoreEvidenceItems,
        isEvidenceRemoved: vi.fn(
          (_key, kind, itemKey) => kind === 'files' && itemKey === 'models:file-2',
        ),
      }),
    );

    render(
      <EvidenceWorkbench
        cacheKey={cacheKey}
        evidence={categorizedEvidence}
        activeTab="files"
      />,
    );

    await user.click(screen.getByRole('checkbox', { name: 'Include Manuals in RCA' }));

    expect(restoreEvidenceItems).toHaveBeenCalledWith(cacheKey, [
      { kind: 'files', itemKey: 'models:file-2' },
    ]);
  });

  it('closes an active preview when excluding its file through a group control', async () => {
    const user = userEvent.setup();
    const categorizedEvidence = createCategorizedEvidence();
    mockUseEvidencePreview.mockReturnValue({
      preview: {
        kind: 'file',
        ref: categorizedEvidence.files[1],
      },
      openPreview: vi.fn(),
      closePreview,
      togglePreview,
      isPreviewOpen: vi.fn(() => false),
    });

    render(
      <EvidenceWorkbench
        cacheKey={cacheKey}
        evidence={categorizedEvidence}
        activeTab="files"
      />,
    );

    await user.click(screen.getByRole('checkbox', { name: 'Include Manuals in RCA' }));

    expect(closePreview).toHaveBeenCalledOnce();
  });

  it('styles file category headings with the app header theme color', () => {
    const categorizedEvidence: ParsedEvidence = {
      ...evidence,
      files: [
        {
          space: 'cdf_cdm',
          externalId: 'file-1',
          name: 'Manual',
          fileCategory: {
            space: 'models',
            externalId: 'basis-of-design',
            name: 'Basis of Design',
          },
        },
      ],
    };

    render(
      <EvidenceWorkbench
        cacheKey={cacheKey}
        evidence={categorizedEvidence}
        activeTab="files"
      />,
    );

    const label = screen.getByText('Basis of Design');
    expect(label).toHaveClass('text-(--app-header-background)');
    expect(label).not.toHaveClass('text-emerald-700');
  });

  it('shows restore control for removed items', async () => {
    const user = userEvent.setup();
    mockUseNavigation.mockReturnValue(
      createMockNavigation({
        removedFromEvidence: {
          [cacheKey]: {
            files: [],
            timeSeries: ['cdf_cdm:ts-1'],
            assets: [],
            workOrders: [],
            notifications: [],
          },
        },
        restoreEvidenceItems,
        isEvidenceRemoved: vi.fn((_key, kind, itemKey) => {
          return kind === 'timeSeries' && itemKey === 'cdf_cdm:ts-1';
        }),
      }),
    );

    render(
      <EvidenceWorkbench
        cacheKey={cacheKey}
        evidence={evidence}
        activeTab="timeSeries"
        showRemoved
      />,
    );

    const restoreButton = screen.getByRole('button', { name: 'Use in RCA' });
    await user.hover(restoreButton);
    expect(await screen.findByText('Use in RCA')).toBeInTheDocument();

    fireEvent.click(restoreButton);
    expect(restoreEvidenceItems).toHaveBeenCalledWith(cacheKey, [
      { kind: 'timeSeries', itemKey: 'cdf_cdm:ts-1' },
    ]);
  });

  it('renders inline preview content when selected with inline layout', () => {
    mockUseEvidencePreview.mockReturnValue({
      preview: {
        kind: 'timeSeries',
        ref: { space: 'cdf_cdm', externalId: 'ts-1', name: 'Pressure' },
      },
      openPreview: vi.fn(),
      closePreview: vi.fn(),
      togglePreview,
      isPreviewOpen: vi.fn(
        (target) =>
          target.kind === 'timeSeries' && target.ref.externalId === 'ts-1',
      ),
    });

    render(
      <EvidenceWorkbench
        cacheKey={cacheKey}
        evidence={evidence}
        activeTab="timeSeries"
        previewLayout="inline"
      />,
    );

    expect(screen.getByTestId('evidence-preview-content')).toBeInTheDocument();
    expect(screen.queryByRole('link', { name: /open in cognite fusion/i })).not.toBeInTheDocument();
  });
});

function createCategorizedEvidence(): ParsedEvidence {
  return {
    ...evidence,
    files: [
      {
        space: 'models',
        externalId: 'file-1',
        name: 'Manual',
        fileCategory: {
          space: 'models',
          externalId: 'manuals',
          name: 'Manuals',
        },
      },
      {
        space: 'models',
        externalId: 'file-2',
        name: 'Checklist',
        fileCategory: {
          space: 'models',
          externalId: 'manuals',
          name: 'Manuals',
        },
      },
      {
        space: 'models',
        externalId: 'file-3',
        name: 'Drawing',
        fileCategory: {
          space: 'models',
          externalId: 'manuals',
          name: 'Manuals',
        },
      },
    ],
  };
}

function createEvidenceWithAllKinds(): ParsedEvidence {
  return {
    ...evidence,
    timeSeries: [{ space: 'cdf_cdm', externalId: 'ts-1', name: 'Pressure' }],
    notifications: [
      {
        space: 'ops',
        externalId: 'notification-1',
        name: 'High vibration',
      },
    ],
    workOrders: [
      {
        space: 'ops',
        externalId: 'work-order-1',
        name: 'Inspect pump',
      },
    ],
  };
}
