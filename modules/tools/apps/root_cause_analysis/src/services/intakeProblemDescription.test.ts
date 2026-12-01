import { describe, expect, it } from 'vitest';

import {
  buildNotificationProblemDescriptionLines,
  buildProblemDescriptionFromNotification,
  notificationHasLinkedAsset,
} from '@/services/intakeProblemDescription';
import type { StartingPointNotification } from '@/types/startingPoint';

describe('intakeProblemDescription', () => {
  const notification: StartingPointNotification = {
    space: 'cdf_idm',
    externalId: 'NOTIF-1',
    title: 'High vibration alarm',
    description: 'Bearing temperature exceeded threshold',
    dueDate: '2026-07-01',
    problemDescriptionLines: ['Start time: 2026-07-01'],
  };

  it('builds problem description from title, description, and due date', () => {
    expect(buildProblemDescriptionFromNotification(notification)).toBe(
      'High vibration alarm\n\nBearing temperature exceeded threshold\n\nStart time: 2026-07-01',
    );
  });

  it('omits duplicate description when it matches title', () => {
    expect(
      buildProblemDescriptionFromNotification({
        ...notification,
        description: 'High vibration alarm',
      }),
    ).toBe('High vibration alarm\n\nStart time: 2026-07-01');
  });

  it('builds configured problem-description lines from raw view properties', () => {
    expect(
      buildNotificationProblemDescriptionLines({
        scheduledStartTime: '2026-07-01T08:00:00Z',
      }),
    ).toEqual(['Start time: 2026-07-01']);
  });

  it('detects linked asset refs', () => {
    expect(notificationHasLinkedAsset(notification)).toBe(false);
    expect(
      notificationHasLinkedAsset({
        ...notification,
        assetRef: { space: 'cdf_cdm', externalId: 'pump-1' },
      }),
    ).toBe(true);
  });
});
