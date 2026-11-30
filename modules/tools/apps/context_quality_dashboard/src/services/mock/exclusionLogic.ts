import type { FileRecord, TimeSeries } from '../../types';

export function isSyntheticTimeSeries(ts: TimeSeries): boolean {
  return ts.kind === 'calculated' || ts.kind === 'virtual';
}

export function isEligibleTimeSeries(ts: TimeSeries): boolean {
  return !isSyntheticTimeSeries(ts);
}

export function isEligibleFile(file: FileRecord): boolean {
  return !file.isLocationCentric && !file.userExcluded;
}

export function percent(linked: number, total: number): number {
  if (total === 0) {
    return 0;
  }
  return Math.round((linked / total) * 100);
}
