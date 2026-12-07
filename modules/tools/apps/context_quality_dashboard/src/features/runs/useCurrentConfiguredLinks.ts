import { useQuery } from '@tanstack/react-query';
import { useMemo } from 'react';

import { useQualityDashboardService } from '../../services/useServices';

import type { SelectedLink } from './runRequest';
import { linksOfRunConfiguration } from './runSetup';

/**
 * The configured links that are current on the dashboard now: every link, from the run that last measured it. Empty
 * while they are read, when they cannot be read, and when no run has measured any.
 */
export function useCurrentConfiguredLinks(): readonly SelectedLink[] {
  const service = useQualityDashboardService();
  const latest = useQuery({
    queryKey: ['latestRunConfiguration'],
    queryFn: () => service.getLatestRunConfiguration(),
  });
  return useMemo(() => linksOfRunConfiguration(latest.data), [latest.data]);
}
