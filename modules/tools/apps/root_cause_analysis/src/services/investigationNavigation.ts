import type { ParsedEvidence } from '@/services/dataRetrievalTypes';
import {
  STARTING_POINT_IDENTITY_DEFS,
  type IntakeIdentity,
  buildInvestigationSessionKey,
} from '@/services/investigationSessionKey';
import type { InvestigationSessionMeta } from '@/services/investigationSessionStore';
import type { AssetSummary } from '@/types/asset';
import type { Page } from '@/types/navigation';
import type { StartingPointData, StartingPointNotification } from '@/types/startingPoint';

/** Investigation workflow step index (intake is 0 but not shown in workflow bar). */
export function getInvestigationStepIndex(page: Page): number {
  switch (page) {
    case 'incident':
      return 0;
    case 'equipment-overview':
      return 1;
    case 'data-retrieval':
      return 2;
    case 'analysis-rca':
      return 3;
    case 'report-generation':
      return 4;
    default:
      return -1;
  }
}

/** 0-based index for the workflow bar (equipment = 0 … report = 3). Returns -1 if not on a bar step. */
export function getWorkflowBarStepIndex(page: Page): number {
  const stepIndex = getInvestigationStepIndex(page);
  return stepIndex >= 1 ? stepIndex - 1 : -1;
}

/**
 * Furthest workflow-bar step the user may open (0–3), from cached layers and visit position.
 */
export function getMaxReachableWorkflowBarIndex(
  currentBarIndex: number,
  hasEvidence: boolean,
  hasRca: boolean,
): number {
  let layerReach = 0;
  if (hasEvidence) layerReach = 1;
  if (hasRca) layerReach = 3;
  return Math.max(Math.max(0, currentBarIndex), layerReach);
}

/** Trimmed RCA draft for a session key, when present in the in-memory cache. */
export function getSessionRcaText(
  sessionKey: string | null,
  rcaCache: Record<string, string>,
): string | undefined {
  if (!sessionKey) return undefined;
  const text = rcaCache[sessionKey]?.trim();
  return text || undefined;
}

/** True when the session has produced or persisted RCA text (not merely in progress). */
export function hasRcaOutput(
  memoryRca: string | undefined,
  hasStoredRca: boolean,
): boolean {
  return Boolean(memoryRca?.trim()) || hasStoredRca;
}

/** Workflow-bar gate: unlock report export when RCA text exists in memory or storage. */
export function hasInvestigationRcaDraft(
  sessionKey: string | null,
  rcaCache: Record<string, string>,
  hasStoredRca: boolean,
): boolean {
  return hasRcaOutput(getSessionRcaText(sessionKey, rcaCache), hasStoredRca);
}

/** Serializable session input: identity + display-only restore helpers. */
export interface SessionInput {
  identity: IntakeIdentity;
  assetName: string;
  assetDescription?: string;
  assetSourceId?: string;
  notification?: StartingPointNotification;
}

export function startingPointToIdentity(data: StartingPointData): IntakeIdentity {
  const identity: IntakeIdentity = {
    assetSpace: '',
    assetExternalId: '',
    problemDescription: '',
  };

  for (const def of STARTING_POINT_IDENTITY_DEFS) {
    if (def.kind === 'scalar' && def.identityKey === 'problemDescription') {
      identity.problemDescription = data.problemDescription;
      continue;
    }

    if (def.kind === 'instanceRef' && def.id === 'asset') {
      identity.assetSpace = data.asset.space;
      identity.assetExternalId = data.asset.externalId;
      continue;
    }

    if (def.kind === 'instanceRef' && def.id === 'notification' && data.notification) {
      identity.notificationSpace = data.notification.space;
      identity.notificationExternalId = data.notification.externalId;
    }
  }

  return identity;
}

export function buildSessionInput(startingPoint: StartingPointData | null): SessionInput | null {
  if (!startingPoint) return null;

  return {
    identity: startingPointToIdentity(startingPoint),
    assetName: startingPoint.asset.name,
    assetDescription: startingPoint.asset.description,
    assetSourceId: startingPoint.asset.sourceId,
    notification: startingPoint.notification,
  };
}

export function resolveActiveSessionKey(startingPoint: StartingPointData | null): string | null {
  if (!startingPoint) return null;
  return buildInvestigationSessionKey(startingPointToIdentity(startingPoint));
}

export function hasInvestigationProgress(
  sessionKey: string | null,
  evidenceCache: Record<string, ParsedEvidence>,
  rcaCache: Record<string, string>,
): boolean {
  if (!sessionKey) return false;
  return Boolean(evidenceCache[sessionKey] || rcaCache[sessionKey]);
}

export function selectedAssetFromSessionMeta(meta: InvestigationSessionMeta): AssetSummary {
  return {
    space: meta.assetSpace,
    externalId: meta.assetExternalId,
    name: meta.assetName,
    description: meta.assetDescription,
    sourceId: meta.assetSourceId,
  };
}

export function startingPointFromSessionMeta(meta: InvestigationSessionMeta): StartingPointData {
  const asset = selectedAssetFromSessionMeta(meta);
  const notification =
    meta.notificationSpace && meta.notificationExternalId && meta.notification
      ? meta.notification
      : undefined;

  return {
    asset,
    problemDescription: meta.problemDescription,
    ...(notification ? { notification } : {}),
  };
}
