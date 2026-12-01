import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { SourceRefLink, ValidSourceRefsProvider } from './SourceRefLink';

import { EvidencePreviewProvider } from '@/contexts/EvidencePreviewProvider';
import type { useEvidencePreview } from '@/hooks/useEvidencePreview';

const mockOpenPreview = vi.fn();
const mockEnsureResolved = vi.fn();

vi.mock('@/hooks/useEvidencePreview', async (importOriginal) => {
  const actual = await importOriginal<typeof useEvidencePreview>();
  return {
    ...actual,
    useEvidencePreview: () => ({
      preview: null,
      openPreview: mockOpenPreview,
      closePreview: vi.fn(),
      togglePreview: vi.fn(),
      isPreviewOpen: () => false,
    }),
  };
});

vi.mock('@/hooks/useSourceRefResolver', () => ({
  useSourceRefResolver: () => ({ ensureResolved: mockEnsureResolved }),
}));

const TS_SPACE = 'sp_test';
const TS_EXTERNAL_ID = 'TS-001';
const TS_NAME = 'PI-PRESSURE';
const TS_HREF = `https://cdf-source-ref/timeseries/${encodeURIComponent(TS_SPACE)}/${encodeURIComponent(TS_EXTERNAL_ID)}`;

function renderWithProvider(
  instances: Parameters<typeof ValidSourceRefsProvider>[0]['instances'] = {},
  relatedAssets: Parameters<typeof ValidSourceRefsProvider>[0]['relatedAssets'] = [],
) {
  return render(
    <EvidencePreviewProvider>
      <ValidSourceRefsProvider
        instances={instances}
        relatedAssets={relatedAssets}
        sessionKey="session-1"
      >
        <SourceRefLink href={TS_HREF}>PressureTag</SourceRefLink>
      </ValidSourceRefsProvider>
    </EvidencePreviewProvider>,
  );
}

describe(SourceRefLink.name, () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it('opens time series preview when the ref is in the evidence cache', async () => {
    renderWithProvider({
      timeSeries: [{ externalId: TS_EXTERNAL_ID, space: TS_SPACE, name: TS_NAME }],
    });

    await userEvent.click(screen.getByRole('button', { name: TS_NAME }));

    expect(mockOpenPreview).toHaveBeenCalledWith({
      kind: 'timeSeries',
      ref: { space: TS_SPACE, externalId: TS_EXTERNAL_ID, name: TS_NAME },
    });
  });

  it('renders plain text when the ref is not in the evidence cache', () => {
    renderWithProvider();

    expect(screen.queryByRole('button')).toBeNull();
    expect(screen.getByText('PressureTag')).toBeInTheDocument();
    expect(mockEnsureResolved).toHaveBeenCalled();
  });

  it('opens notification preview for notification cdf-source-ref links', async () => {
    const space = 'cdf_cdm';
    const externalId = 'notif-1';
    const name = 'High vibration';
    const href = `https://cdf-source-ref/notification/${encodeURIComponent(space)}/${encodeURIComponent(externalId)}`;

    render(
      <EvidencePreviewProvider>
        <ValidSourceRefsProvider
          instances={{
            notifications: [{ space, externalId, name }],
          }}
          sessionKey="session-1"
        >
          <SourceRefLink href={href}>{name}</SourceRefLink>
        </ValidSourceRefsProvider>
      </EvidencePreviewProvider>,
    );

    await userEvent.click(screen.getByRole('button', { name }));

    expect(mockOpenPreview).toHaveBeenCalledWith({
      kind: 'notification',
      ref: { space, externalId, name },
    });
  });

  it('opens related asset preview for asset cdf-source-ref links', async () => {
    const space = 'cdf_cdm';
    const externalId = 'pump-1';
    const name = 'Feed Pump';
    const href = `https://cdf-source-ref/asset/${encodeURIComponent(space)}/${encodeURIComponent(externalId)}`;

    render(
      <EvidencePreviewProvider>
        <ValidSourceRefsProvider
          relatedAssets={[{ space, externalId, type: 'asset', name }]}
          sessionKey="session-1"
        >
          <SourceRefLink href={href}>{name}</SourceRefLink>
        </ValidSourceRefsProvider>
      </EvidencePreviewProvider>,
    );

    await userEvent.click(screen.getByRole('button', { name }));

    expect(mockOpenPreview).toHaveBeenCalledWith({
      kind: 'relatedAsset',
      ref: { space, externalId, type: 'asset', name },
    });
  });

  it('uses resolved equipment type when asset link matched equipment in cache', async () => {
    const space = 'cdf_cdm';
    const externalId = 'eq-1';
    const name = 'Compressor';
    const href = `https://cdf-source-ref/asset/${encodeURIComponent(space)}/${encodeURIComponent(externalId)}`;

    render(
      <EvidencePreviewProvider>
        <ValidSourceRefsProvider
          relatedAssets={[{ space, externalId, type: 'equipment', name }]}
          sessionKey="session-1"
        >
          <SourceRefLink href={href}>{name}</SourceRefLink>
        </ValidSourceRefsProvider>
      </EvidencePreviewProvider>,
    );

    await userEvent.click(screen.getByRole('button', { name }));

    expect(mockOpenPreview).toHaveBeenCalledWith({
      kind: 'relatedAsset',
      ref: { space, externalId, type: 'equipment', name },
    });
  });
});
