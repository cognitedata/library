import { getNotificationIntakeDisplay } from '@/services/cdfViews';
import type { StartingPointNotification } from '@/types/startingPoint';

export function readNotificationIntakeDate(
  rawProps: Record<string, unknown>,
): string | undefined {
  const { dateProperties } = getNotificationIntakeDisplay();
  for (const property of dateProperties) {
    const value = rawProps[property];
    if (typeof value === 'string' && value.trim()) {
      return value.trim().slice(0, 10);
    }
  }
  return undefined;
}

export function buildNotificationProblemDescriptionLines(
  rawProps: Record<string, unknown>,
): string[] {
  const { dateLabel } = getNotificationIntakeDisplay();
  const date = readNotificationIntakeDate(rawProps);
  return date ? [`${dateLabel}: ${date}`] : [];
}

export function buildProblemDescriptionFromNotification(
  notification: StartingPointNotification,
): string {
  const parts: string[] = [];
  const title = notification.title.trim();
  const description = notification.description.trim();

  if (title) {
    parts.push(title);
  }
  if (description && description !== title) {
    parts.push(description);
  }
  if (notification.problemDescriptionLines?.length) {
    parts.push(...notification.problemDescriptionLines);
  }
  return parts.join('\n\n');
}

export function notificationHasLinkedAsset(notification: StartingPointNotification): boolean {
  return Boolean(notification.assetRef?.space && notification.assetRef.externalId);
}
