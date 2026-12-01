import { render, screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import { EvidencePreviewPanel } from './EvidencePreviewPanel';

import { useEvidencePreview } from '@/hooks/useEvidencePreview';

vi.mock('@/hooks/useEvidencePreview', () => ({
  useEvidencePreview: vi.fn(),
}));

const mockStartResize = vi.fn();
const mockUseResizablePanel = vi.fn(() => ({
  width: 420,
  isResizing: false,
  resizeRef: { current: null },
  startResize: mockStartResize,
}));

vi.mock('@/hooks/useResizablePanel', () => ({
  useResizablePanel: () => mockUseResizablePanel(),
}));

vi.mock('@/components/evidence/EvidencePreviewContent', () => ({
  EvidencePreviewContent: () => <div>Preview body</div>,
}));

vi.mock('@/utils/evidenceFusionUrl', () => ({
  getEvidencePreviewFusionUrl: vi.fn(() => 'https://fusion.test/dms-file'),
}));

const mockUseEvidencePreview = vi.mocked(useEvidencePreview);

describe(EvidencePreviewPanel.name, () => {
  it('shows Open in Cognite Fusion link when preview is open', () => {
    mockUseEvidencePreview.mockReturnValue({
      preview: {
        kind: 'file',
        ref: { space: 'cdf_cdm', externalId: 'file-1', name: 'Manual' },
      },
      closePreview: vi.fn(),
      openPreview: vi.fn(),
      togglePreview: vi.fn(),
      isPreviewOpen: vi.fn(),
    });

    render(<EvidencePreviewPanel />);

    expect(
      screen.getByRole('link', { name: /open in cognite fusion/i }),
    ).toHaveAttribute('href', 'https://fusion.test/dms-file');
  });

  it('applies resizing styles and wires resize handle', () => {
    mockUseResizablePanel.mockReturnValue({
      width: 500,
      isResizing: true,
      resizeRef: { current: null },
      startResize: mockStartResize,
    });
    mockUseEvidencePreview.mockReturnValue({
      preview: {
        kind: 'file',
        ref: { space: 'cdf_cdm', externalId: 'file-1', name: 'Manual' },
      },
      closePreview: vi.fn(),
      openPreview: vi.fn(),
      togglePreview: vi.fn(),
      isPreviewOpen: vi.fn(),
    });

    render(<EvidencePreviewPanel />);

    const panel = screen.getByLabelText('Evidence preview');
    expect(panel).toHaveStyle({ width: '500px' });
    expect(panel.querySelector('.bg-primary\\/40')).toBeInTheDocument();
  });

  it('renders nothing when preview is closed', () => {
    mockUseEvidencePreview.mockReturnValue({
      preview: null,
      closePreview: vi.fn(),
      openPreview: vi.fn(),
      togglePreview: vi.fn(),
      isPreviewOpen: vi.fn(),
    });

    const { container } = render(<EvidencePreviewPanel />);
    expect(container).toBeEmptyDOMElement();
  });
});
