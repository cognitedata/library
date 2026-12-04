/** One file of the export of a dimension: the files are numbered, because a dimension with many items has several. */
export type UnlinkedFile = { externalId: string; part: number };

/** The files that hold the unlinked items of one dimension (`configured` is the configured links). */
export type UnlinkedFileGroup = { dimension: string; files: UnlinkedFile[] };

/** The Excel files of every unlinked item that the runs wrote to Files, as links the browser can open. */
export interface ExportService {
  /**
   * The files of each dimension, from the newest export of it that wrote all of its files, in the order of the
   * dashboard. Empty when no run has written any.
   */
  listUnlinkedFiles(): Promise<UnlinkedFileGroup[]>;
  /** A short-lived download link for one of the files. */
  getDownloadUrl(externalId: string): Promise<string>;
}
