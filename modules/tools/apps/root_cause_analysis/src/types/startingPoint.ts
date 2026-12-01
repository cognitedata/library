import type { AssetSummary } from '@/types/asset';

/**
 * Notification chosen at investigation intake.
 * Add sibling types (e.g. impact incidents) alongside {@link StartingPointData}.
 */
export interface StartingPointNotification {
  space: string;
  externalId: string;
  title: string;
  description: string;
  dueDate?: string;
  /** Extra lines appended to intake problem description (from view intake config). */
  problemDescriptionLines?: readonly string[];
  assetRef?: { space: string; externalId: string };
}

/**
 * Everything the user supplies when starting an RCA investigation.
 * New starting-point kinds extend this interface so they flow through navigation,
 * session persistence, and agent context without ad-hoc fields.
 */
export interface StartingPointData {
  asset: AssetSummary;
  problemDescription: string;
  notification?: StartingPointNotification;
}

export function hasStartingPointNotification(
  data: StartingPointData,
): data is StartingPointData & { notification: StartingPointNotification } {
  return data.notification !== undefined;
}
