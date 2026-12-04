import type { ExportService, UnlinkedFileGroup } from '../ExportService';

/** The demo dataset has no run that wrote any file. */
export class MockExportService implements ExportService {
  async listUnlinkedFiles(): Promise<UnlinkedFileGroup[]> {
    return [];
  }

  async getDownloadUrl(): Promise<string> {
    throw new Error('The demo dataset has no files to download.');
  }
}
