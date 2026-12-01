import { useSyncExternalStore } from 'react';

import {
  type CauseMapState,
  getCauseMapSnapshot,
  subscribeCauseMap,
} from '@/stores/causeMapStore';

export function useCauseMapStore(): CauseMapState {
  return useSyncExternalStore(subscribeCauseMap, getCauseMapSnapshot);
}
