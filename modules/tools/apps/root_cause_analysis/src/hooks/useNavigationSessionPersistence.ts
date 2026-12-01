import { useCogniteSdk } from '@cognite/app-sdk/react';
import { useCallback, useEffect, useState } from 'react';

import appJson from '../../app.json';

import {
  buildNavigationSessionStorageKey,
  clearNavigationSnapshot,
  createNavigationSnapshot,
  loadNavigationSnapshot,
  saveNavigationSnapshot,
  type NavigationPersistedState,
  type PersistedNavigationSnapshot,
} from '@/services/navigationSessionStore';

const PERSIST_DEBOUNCE_MS = 300;

export interface UseNavigationSessionPersistenceOptions {
  state: NavigationPersistedState;
  applySnapshot: (snapshot: PersistedNavigationSnapshot) => void;
  onSessionRestored?: () => void;
}

function getInitialRestoreState(storageKey: string | null) {
  const snapshot = storageKey ? loadNavigationSnapshot(storageKey) : null;
  return {
    storageKey,
    snapshot,
    appliedStorageKey: storageKey && !snapshot ? storageKey : null,
  };
}

export function useNavigationSessionPersistence({
  state,
  applySnapshot,
  onSessionRestored,
}: UseNavigationSessionPersistenceOptions) {
  const sdk = useCogniteSdk();
  const storageKey = buildNavigationSessionStorageKey(
    sdk?.project,
    (appJson as { externalId?: string }).externalId,
  );

  const [restoreState, setRestoreState] = useState(() => getInitialRestoreState(storageKey));

  if (restoreState.storageKey !== storageKey) {
    setRestoreState(getInitialRestoreState(storageKey));
  }

  const isRestoreComplete = !storageKey || restoreState.appliedStorageKey === storageKey;

  useEffect(() => {
    if (!storageKey || restoreState.storageKey !== storageKey || !restoreState.snapshot) {
      return;
    }
    if (restoreState.appliedStorageKey === storageKey) {
      return;
    }

    applySnapshot(restoreState.snapshot);
    onSessionRestored?.();
    queueMicrotask(() => {
      setRestoreState((prev) =>
        prev.appliedStorageKey === storageKey
          ? prev
          : { ...prev, appliedStorageKey: storageKey },
      );
    });
  }, [
    storageKey,
    restoreState.storageKey,
    restoreState.snapshot,
    restoreState.appliedStorageKey,
    applySnapshot,
    onSessionRestored,
  ]);

  useEffect(() => {
    if (!storageKey || !isRestoreComplete) return;

    const timer = window.setTimeout(() => {
      saveNavigationSnapshot(storageKey, createNavigationSnapshot(state));
    }, PERSIST_DEBOUNCE_MS);

    return () => window.clearTimeout(timer);
  }, [storageKey, isRestoreComplete, state]);

  const clearSession = useCallback(() => {
    if (storageKey) {
      clearNavigationSnapshot(storageKey);
    }
  }, [storageKey]);

  return { clearSession, storageKey };
}
