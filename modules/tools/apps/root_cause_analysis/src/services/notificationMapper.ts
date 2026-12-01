import type { CdfListNode } from '@/services/cdfInstanceQuery';
import { readViewNodeProperties } from '@/services/cdfInstanceQuery';
import { NOTIFICATION_VIEW } from '@/services/cdfViews';
import {
  buildNotificationProblemDescriptionLines,
  readNotificationIntakeDate,
} from '@/services/intakeProblemDescription';
import type { StartingPointNotification } from '@/types/startingPoint';

function readAssetRef(
  rawProps: Record<string, unknown>,
): { space: string; externalId: string } | undefined {
  const assetRaw = rawProps.asset;
  if (
    assetRaw != null &&
    typeof assetRaw === 'object' &&
    !Array.isArray(assetRaw) &&
    typeof (assetRaw as Record<string, unknown>).space === 'string' &&
    typeof (assetRaw as Record<string, unknown>).externalId === 'string'
  ) {
    return {
      space: (assetRaw as { space: string; externalId: string }).space,
      externalId: (assetRaw as { space: string; externalId: string }).externalId,
    };
  }
  return undefined;
}

export function mapNodeToStartingPointNotification(node: CdfListNode): StartingPointNotification {
  const rawProps = readViewNodeProperties(node, NOTIFICATION_VIEW);
  const name = typeof rawProps.name === 'string' ? rawProps.name.trim() : '';
  const description =
    typeof rawProps.description === 'string' ? rawProps.description.trim() : '';
  const title = name || description || node.externalId;
  const dueDate = readNotificationIntakeDate(rawProps);
  const problemDescriptionLines = buildNotificationProblemDescriptionLines(rawProps);

  return {
    space: node.space,
    externalId: node.externalId,
    title,
    description: description || title,
    ...(dueDate ? { dueDate } : {}),
    ...(problemDescriptionLines.length > 0 ? { problemDescriptionLines } : {}),
    ...(readAssetRef(rawProps) ? { assetRef: readAssetRef(rawProps) } : {}),
  };
}
