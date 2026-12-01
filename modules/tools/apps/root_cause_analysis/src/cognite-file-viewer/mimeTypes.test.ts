import { describe, expect, it } from 'vitest';

import {
  getViewerType,
  isOutlookMsgFile,
  OutlookMessageMimeType,
} from '@/cognite-file-viewer/mimeTypes';

describe(isOutlookMsgFile.name, () => {
  it('detects Outlook messages by mime type and extension', () => {
    expect(
      isOutlookMsgFile({
        mimeType: OutlookMessageMimeType.MSG,
        name: 'report.msg',
      }),
    ).toBe(true);
    expect(isOutlookMsgFile({ name: 'trip.msg' })).toBe(true);
    expect(isOutlookMsgFile({ name: 'report.pdf' })).toBe(false);
  });
});

describe(getViewerType.name, () => {
  it('routes Outlook messages to the email viewer', () => {
    expect(getViewerType(OutlookMessageMimeType.MSG)).toBe('email');
  });
});
