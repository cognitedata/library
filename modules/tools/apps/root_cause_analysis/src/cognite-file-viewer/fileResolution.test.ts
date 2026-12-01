import { beforeEach, describe, expect, it, vi } from 'vitest';

import {
  clearAllFileCache,
  resolveFileDownloadConfig,
} from '@/cognite-file-viewer/fileResolution';
import {
  DocumentMimeType,
  ImageMimeType,
  isTiffFile,
  OutlookMessageMimeType,
} from '@/cognite-file-viewer/mimeTypes';

describe(isTiffFile.name, () => {
  it('detects TIFF by extension and mime type', () => {
    expect(isTiffFile({ name: 'scan.tiff' })).toBe(true);
    expect(isTiffFile({ mimeType: 'image/tif' })).toBe(true);
    expect(isTiffFile({ name: 'photo.png', mimeType: 'image/png' })).toBe(false);
  });
});

describe(resolveFileDownloadConfig.name, () => {
  beforeEach(() => {
    clearAllFileCache();
    vi.restoreAllMocks();
  });

  it('fetches authenticated PDF bytes for Office documents', async () => {
    const pdfBytes = new Uint8Array([1, 2, 3]);

    const client = {
      project: 'test-project',
      post: vi.fn(),
      documents: {
        preview: {
          documentAsPdf: vi.fn().mockResolvedValue(pdfBytes.buffer),
        },
      },
    };

    const resolved = await resolveFileDownloadConfig(client as never, {
      id: 99,
      name: 'report.docx',
      mimeType:
        'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
      uploaded: true,
      lastUpdatedTime: new Date(),
      createdTime: new Date(),
    });

    expect(client.documents.preview.documentAsPdf).toHaveBeenCalledWith(99);
    expect(resolved).toEqual({
      pdfData: new Uint8Array([1, 2, 3]),
      mimeType: DocumentMimeType.PDF,
    });
  });

  it('uses extended download links for native PDFs', async () => {
    const client = {
      project: 'test-project',
      authenticate: vi.fn().mockResolvedValue('token'),
      post: vi.fn().mockResolvedValue({
        data: { items: [{ downloadUrl: 'https://cdf.test/download.pdf' }] },
      }),
      documents: {
        preview: {
          documentAsPdf: vi.fn(),
        },
      },
    };

    const resolved = await resolveFileDownloadConfig(client as never, {
      id: 42,
      name: 'report.pdf',
      mimeType: DocumentMimeType.PDF,
      uploaded: true,
      lastUpdatedTime: new Date(),
      createdTime: new Date(),
    });

    expect(client.post).toHaveBeenCalledOnce();
    expect(client.documents.preview.documentAsPdf).not.toHaveBeenCalled();
    expect(resolved).toEqual({
      url: 'https://cdf.test/download.pdf',
      mimeType: DocumentMimeType.PDF,
    });
  });

  it('uses extended download links for TIFF files', async () => {
    const client = {
      project: 'test-project',
      authenticate: vi.fn().mockResolvedValue('token'),
      post: vi.fn().mockResolvedValue({
        data: { items: [{ downloadUrl: 'https://cdf.test/download.tiff' }] },
      }),
      documents: {
        preview: {
          documentAsImage: vi.fn(),
          documentAsPdf: vi.fn(),
        },
      },
    };

    const resolved = await resolveFileDownloadConfig(client as never, {
      id: 7,
      name: 'scan.tiff',
      mimeType: ImageMimeType.TIFF,
      uploaded: true,
      lastUpdatedTime: new Date(),
      createdTime: new Date(),
    });

    expect(client.post).toHaveBeenCalledOnce();
    expect(client.documents.preview.documentAsImage).not.toHaveBeenCalled();
    expect(resolved).toEqual({
      url: 'https://cdf.test/download.tiff',
      mimeType: ImageMimeType.TIFF,
    });
  });

  it('uses extended download links for Outlook .msg files', async () => {
    const client = {
      project: 'test-project',
      authenticate: vi.fn().mockResolvedValue('token'),
      post: vi.fn().mockResolvedValue({
        data: { items: [{ downloadUrl: 'https://cdf.test/download.msg' }] },
      }),
      documents: {
        preview: {
          documentAsPdf: vi.fn(),
        },
      },
    };

    const resolved = await resolveFileDownloadConfig(client as never, {
      id: 12,
      name: 'RE F7507 heater trip - GM7512A trip.msg',
      mimeType: OutlookMessageMimeType.MSG,
      uploaded: true,
      lastUpdatedTime: new Date(),
      createdTime: new Date(),
    });

    expect(client.post).toHaveBeenCalledOnce();
    expect(client.documents.preview.documentAsPdf).not.toHaveBeenCalled();
    expect(resolved).toEqual({
      url: 'https://cdf.test/download.msg',
      mimeType: OutlookMessageMimeType.MSG,
    });
  });
});
