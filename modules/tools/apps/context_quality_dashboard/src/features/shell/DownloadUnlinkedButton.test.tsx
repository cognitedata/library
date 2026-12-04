import { screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import type { ExportService, UnlinkedFileGroup } from '../../services/ExportService';
import { createMockServices } from '../../services/mock/createMockServices';
import { renderOverview } from '../../test/renderOverview';

import { DownloadUnlinkedButton } from './DownloadUnlinkedButton';

const FILES: UnlinkedFileGroup[] = [
  { dimension: 'asset-hierarchy', files: [{ externalId: 'cq-unlinked-asset-hierarchy-r1-001.xlsx', part: 1 }] },
  {
    dimension: 'files',
    files: [
      { externalId: 'cq-unlinked-files-r1-001.xlsx', part: 1 },
      { externalId: 'cq-unlinked-files-r1-002.xlsx', part: 2 },
    ],
  },
  { dimension: 'configured', files: [{ externalId: 'cq-unlinked-configured-r1-001.xlsx', part: 1 }] },
];

describe(DownloadUnlinkedButton.name, () => {
  const click = vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(() => undefined);

  beforeEach(() => {
    localStorage.setItem('context-quality-dashboard.language', 'en');
  });

  afterEach(() => {
    click.mockClear();
  });

  it('lists the files of each dimension, with a part for each file when a dimension has several', async () => {
    renderButton({ listUnlinkedFiles: async () => FILES });

    await userEvent.click(screen.getByTestId('download-unlinked'));

    const dialog = await screen.findByTestId('download-unlinked-dialog');
    expect(within(dialog).getByText('Asset Hierarchy')).toBeInTheDocument();
    expect(within(dialog).getByText('Configured metrics')).toBeInTheDocument();
    expect(within(dialog).getByTestId('download-unlinked-file-cq-unlinked-asset-hierarchy-r1-001.xlsx')).toHaveTextContent('Download');
    expect(within(dialog).getByTestId('download-unlinked-file-cq-unlinked-files-r1-001.xlsx')).toHaveTextContent('Part 1');
    expect(within(dialog).getByTestId('download-unlinked-file-cq-unlinked-files-r1-002.xlsx')).toHaveTextContent('Part 2');
  });

  it('downloads the file that was chosen', async () => {
    const getDownloadUrl = vi.fn(async (_externalId: string) => 'https://dl.example.test/x');
    renderButton({ listUnlinkedFiles: async () => FILES, getDownloadUrl });

    await userEvent.click(screen.getByTestId('download-unlinked'));
    await userEvent.click(await screen.findByTestId('download-unlinked-file-cq-unlinked-files-r1-002.xlsx'));

    await waitFor(() => expect(click).toHaveBeenCalledTimes(1));
    expect(getDownloadUrl).toHaveBeenCalledWith('cq-unlinked-files-r1-002.xlsx');
  });

  it('says so when no run has written a file, and shows no list', async () => {
    renderButton({ listUnlinkedFiles: async () => [] });

    await userEvent.click(screen.getByTestId('download-unlinked'));

    await waitFor(() => expect(screen.getByTestId('download-unlinked')).toHaveTextContent('No Excel files yet'));
    expect(screen.queryByTestId('download-unlinked-dialog')).not.toBeInTheDocument();
  });

  it('says so when the files cannot be listed, and tries again on the next click', async () => {
    const listUnlinkedFiles = vi
      .fn<ExportService['listUnlinkedFiles']>()
      .mockRejectedValueOnce(new Error('offline'))
      .mockResolvedValue(FILES);
    renderButton({ listUnlinkedFiles });

    await userEvent.click(screen.getByTestId('download-unlinked'));
    await waitFor(() => expect(screen.getByTestId('download-unlinked')).toHaveTextContent('Download failed, retry'));
    await userEvent.click(screen.getByTestId('download-unlinked'));

    expect(await screen.findByTestId('download-unlinked-dialog')).toBeInTheDocument();
  });

  it('says so in the list when the link for a file cannot be made', async () => {
    renderButton({
      listUnlinkedFiles: async () => FILES,
      getDownloadUrl: async () => {
        throw new Error('gone');
      },
    });

    await userEvent.click(screen.getByTestId('download-unlinked'));
    await userEvent.click(await screen.findByTestId('download-unlinked-file-cq-unlinked-files-r1-001.xlsx'));

    expect(await screen.findByRole('alert')).toHaveTextContent('could not be created');
    expect(click).not.toHaveBeenCalled();
  });
});

function renderButton(overrides: Partial<ExportService>) {
  const services = createMockServices({ latency: 0 });
  const exportService: ExportService = {
    listUnlinkedFiles: async () => [],
    getDownloadUrl: async () => {
      throw new Error('not expected');
    },
    ...overrides,
  };
  return renderOverview(<DownloadUnlinkedButton />, { services: { ...services, exportService } });
}
