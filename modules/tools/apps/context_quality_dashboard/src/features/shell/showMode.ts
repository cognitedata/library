import type { HostSyncedState, PageId } from '../../app/state/types';

import { TAB_PAGE_IDS } from './pageIds';

type Show = HostSyncedState['show'];

/** Whether the default dimensions are shown: for both, and for default. */
export function showsDefault(show: Show): boolean {
  return show !== 'configured';
}

/** Whether the configured metrics are shown: for both, and for configured. */
export function showsConfigured(show: Show): boolean {
  return show !== 'default';
}

/**
 * The page tabs for a choice of what to show. Issues are found in the default dimensions, so configured only leaves
 * that tab out; Dimensions stays, because the configured views are read there.
 */
export function visibleTabs(show: Show): readonly PageId[] {
  return show === 'configured' ? TAB_PAGE_IDS.filter((page) => page !== 'issues') : TAB_PAGE_IDS;
}
