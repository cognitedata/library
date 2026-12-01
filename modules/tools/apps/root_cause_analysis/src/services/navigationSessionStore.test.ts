import { afterEach, describe, expect, it } from 'vitest';

import {
  NAVIGATION_SESSION_SCHEMA_VERSION,
  buildNavigationSessionStorageKey,
  clearNavigationSnapshot,
  createNavigationSnapshot,
  loadNavigationSnapshot,
  parseNavigationSnapshot,
  saveNavigationSnapshot,
} from '@/services/navigationSessionStore';

const baseState = {
  currentPage: 'data-retrieval' as const,
  activeFlow: 'investigation' as const,
  startingPoint: {
    asset: {
      space: 'sp',
      externalId: 'pump-001',
      name: 'Pump A',
    },
    problemDescription: 'High vibration',
  },
};

describe('navigationSessionStore', () => {
  afterEach(() => {
    sessionStorage.clear();
  });

  it('buildNavigationSessionStorageKey requires project', () => {
    expect(buildNavigationSessionStorageKey()).toBeNull();
    expect(buildNavigationSessionStorageKey('my-proj')).toBe(
      'rca-template-nav-session-my-proj',
    );
    expect(
      buildNavigationSessionStorageKey('my-proj', 'my-app', 'user@example.com'),
    ).toBe('rca-template-nav-session-my-proj-my-app-user@example.com');
  });

  it('round-trips snapshot through sessionStorage', () => {
    const key = 'rca-template-nav-session-test';
    const snapshot = createNavigationSnapshot(baseState);
    saveNavigationSnapshot(key, snapshot);

    const loaded = loadNavigationSnapshot(key);
    expect(loaded).toEqual(snapshot);
  });

  it('clearNavigationSnapshot removes stored data', () => {
    const key = 'rca-template-nav-session-test';
    saveNavigationSnapshot(key, createNavigationSnapshot(baseState));
    clearNavigationSnapshot(key);
    expect(loadNavigationSnapshot(key)).toBeNull();
  });

  it('parseNavigationSnapshot rejects invalid schema version', () => {
    const raw = JSON.stringify({
      ...createNavigationSnapshot(baseState),
      schemaVersion: 99,
    });
    expect(parseNavigationSnapshot(raw)).toBeNull();
  });

  it('parseNavigationSnapshot rejects invalid page', () => {
    const raw = JSON.stringify({
      ...createNavigationSnapshot(baseState),
      currentPage: 'not-a-page',
    });
    expect(parseNavigationSnapshot(raw)).toBeNull();
  });

  it('loadNavigationSnapshot removes corrupt entries', () => {
    const key = 'rca-template-nav-session-test';
    sessionStorage.setItem(key, '{not-json');
    expect(loadNavigationSnapshot(key)).toBeNull();
    expect(sessionStorage.getItem(key)).toBeNull();
  });

  it('uses schema version 2', () => {
    expect(createNavigationSnapshot(baseState).schemaVersion).toBe(
      NAVIGATION_SESSION_SCHEMA_VERSION,
    );
  });
});
