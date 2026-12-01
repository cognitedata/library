/**
 * sessionStorage persistence for navigation / workflow shell state.
 * Heavy evidence and RCA payloads remain in IndexedDB (investigationSessionStore).
 */

import type { AssetSummary } from '@/types/asset';
import type { Page, WorkflowType } from '@/types/navigation';
import type { StartingPointData } from '@/types/startingPoint';
import { sanitizeForKey } from '@/utils/sanitizeForKey';

export const NAVIGATION_SESSION_SCHEMA_VERSION = 2 as const;
export const NAVIGATION_SESSION_KEY_PREFIX = 'rca-template-nav-session';

const VALID_PAGES = new Set<Page>([
  'landing',
  'incident',
  'equipment-overview',
  'data-retrieval',
  'analysis-rca',
  'report-generation',
]);

export interface PersistedNavigationSnapshot {
  schemaVersion: typeof NAVIGATION_SESSION_SCHEMA_VERSION;
  savedAt: string;
  currentPage: Page;
  activeFlow: WorkflowType;
  startingPoint: StartingPointData | null;
}

export interface NavigationPersistedState {
  currentPage: Page;
  activeFlow: WorkflowType;
  startingPoint: StartingPointData | null;
}

export function buildNavigationSessionStorageKey(
  project?: string,
  appId?: string,
  userIdentifier?: string,
): string | null {
  if (!project?.trim()) return null;

  const parts = [NAVIGATION_SESSION_KEY_PREFIX, sanitizeForKey(project.trim())];
  if (appId?.trim()) {
    parts.push(sanitizeForKey(appId.trim()));
  }
  if (userIdentifier?.trim()) {
    parts.push(sanitizeForKey(userIdentifier.trim()));
  }
  return parts.join('-');
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isAssetSummary(value: unknown): value is AssetSummary {
  if (!isRecord(value)) return false;
  return (
    typeof value.space === 'string' &&
    typeof value.externalId === 'string' &&
    typeof value.name === 'string'
  );
}

function isStartingPointNotification(value: unknown): value is NonNullable<
  StartingPointData['notification']
> {
  if (!isRecord(value)) return false;
  return (
    typeof value.space === 'string' &&
    typeof value.externalId === 'string' &&
    typeof value.title === 'string' &&
    typeof value.description === 'string'
  );
}

function isStartingPoint(value: unknown): value is StartingPointData {
  if (!isRecord(value)) return false;
  if (!isAssetSummary(value.asset)) return false;
  if (typeof value.problemDescription !== 'string') return false;
  if (value.notification !== undefined && !isStartingPointNotification(value.notification)) {
    return false;
  }
  return true;
}

export function parseNavigationSnapshot(raw: string): PersistedNavigationSnapshot | null {
  try {
    const parsed: unknown = JSON.parse(raw);
    if (!isRecord(parsed)) return null;
    if (typeof parsed.savedAt !== 'string') return null;
    if (typeof parsed.currentPage !== 'string' || !VALID_PAGES.has(parsed.currentPage as Page)) {
      return null;
    }
    if (parsed.activeFlow !== null && parsed.activeFlow !== 'investigation') {
      return null;
    }

    if (parsed.schemaVersion !== NAVIGATION_SESSION_SCHEMA_VERSION) {
      return null;
    }

    if (parsed.startingPoint === null) {
      return {
        schemaVersion: NAVIGATION_SESSION_SCHEMA_VERSION,
        savedAt: parsed.savedAt,
        currentPage: parsed.currentPage as Page,
        activeFlow: parsed.activeFlow as WorkflowType,
        startingPoint: null,
      };
    }

    if (isStartingPoint(parsed.startingPoint)) {
      return {
        schemaVersion: NAVIGATION_SESSION_SCHEMA_VERSION,
        savedAt: parsed.savedAt,
        currentPage: parsed.currentPage as Page,
        activeFlow: parsed.activeFlow as WorkflowType,
        startingPoint: parsed.startingPoint,
      };
    }

    return null;
  } catch {
    return null;
  }
}

export function loadNavigationSnapshot(storageKey: string): PersistedNavigationSnapshot | null {
  if (typeof sessionStorage === 'undefined') return null;
  try {
    const raw = sessionStorage.getItem(storageKey);
    if (!raw) return null;
    const snapshot = parseNavigationSnapshot(raw);
    if (!snapshot) {
      sessionStorage.removeItem(storageKey);
    }
    return snapshot;
  } catch {
    return null;
  }
}

export function saveNavigationSnapshot(
  storageKey: string,
  snapshot: PersistedNavigationSnapshot,
): void {
  if (typeof sessionStorage === 'undefined') return;
  try {
    sessionStorage.setItem(storageKey, JSON.stringify(snapshot));
  } catch {
    // sessionStorage may be unavailable or full — navigation still works in memory
  }
}

export function clearNavigationSnapshot(storageKey: string): void {
  if (typeof sessionStorage === 'undefined') return;
  try {
    sessionStorage.removeItem(storageKey);
  } catch {
    // ignore
  }
}

export function createNavigationSnapshot(
  state: NavigationPersistedState,
): PersistedNavigationSnapshot {
  return {
    schemaVersion: NAVIGATION_SESSION_SCHEMA_VERSION,
    savedAt: new Date().toISOString(),
    currentPage: state.currentPage,
    activeFlow: state.activeFlow,
    startingPoint: state.startingPoint,
  };
}
