import { useQuery } from '@tanstack/react-query';
import { useMemo } from 'react';

import { useQualityDashboardService } from '../../services/useServices';

import type { SelectedLink } from './runRequest';
import { linksOfRunConfiguration } from './runSetup';

/**
 * The configured links that are current on the dashboard now: every link, from the run that last measured it. Empty
 * when no run has measured any; null while they are read and when they cannot be read, which is not the same.
 */
export function useCurrentConfiguredLinks(): readonly SelectedLink[] | null {
  const service = useQualityDashboardService();
  const latest = useQuery({
    queryKey: ['latestRunConfiguration'],
    queryFn: () => service.getLatestRunConfiguration(),
  });
  return useMemo(() => (latest.isSuccess ? linksOfRunConfiguration(latest.data) : null), [latest.isSuccess, latest.data]);
}
