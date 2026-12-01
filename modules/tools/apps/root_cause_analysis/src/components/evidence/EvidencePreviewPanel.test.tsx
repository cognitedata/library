import { fireEvent, render, screen } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { EvidencePreviewPanel } from './EvidencePreviewPanel';

import { useEvidencePreview } from '@/hooks/useEvidencePreview';
import { getEvidencePreviewFusionUrl } from '@/utils/evidenceFusionUrl';

vi.mock('@/hooks/useEvidencePreview', () => ({
  useEvidencePreview: vi.fn(),
}));

const mockStartResize = vi.fn();
const mockResizeBy = vi.fn();
const mockUseResizablePanel = vi.fn(() => ({
  width: 420,
  isResizing: false,
  resizeRef: { current: null },
  startResize: mockStartResize,
  resizeBy: mockResizeBy,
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
  beforeEach(() => {
    vi.mocked(getEvidencePreviewFusionUrl).mockReturnValue('https://fusion.test/dms-file');
  });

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

  it('hides the Open in Cognite Fusion link when no Fusion URL can be built', () => {
    vi.mocked(getEvidencePreviewFusionUrl).mockReturnValue(null);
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

    expect(screen.queryByRole('link', { name: /open in cognite fusion/i })).not.toBeInTheDocument();
  });

  it('applies resizing styles and wires resize handle', () => {
    mockUseResizablePanel.mockReturnValue({
      width: 500,
      isResizing: true,
      resizeRef: { current: null },
      startResize: mockStartResize,
      resizeBy: mockResizeBy,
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

    const handle = screen.getByRole('button', { name: 'Resize evidence preview' });
    fireEvent.mouseDown(handle);
    expect(mockStartResize).toHaveBeenCalled();
    fireEvent.keyDown(handle, { key: 'ArrowLeft' });
    expect(mockResizeBy).toHaveBeenCalledWith(16);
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
