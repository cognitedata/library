import { useQuery } from '@tanstack/react-query';

import { useQualityDashboardService } from '../../services/useServices';
import type { ConfiguredMetricKey, SliceFilters } from '../../types';
import { sliceFiltersQueryKey } from '../../types/sliceFiltersQueryKey';
import { configuredMetricKeyId } from '../overview/configuredMetricKey';

export function useConfiguredBreakdownsViewModel(metricKey: ConfiguredMetricKey, filters: SliceFilters) {
  const service = useQualityDashboardService();
  return useQuery({
    queryKey: ['configuredMetrics', 'breakdowns', configuredMetricKeyId(metricKey), ...sliceFiltersQueryKey(filters)],
    queryFn: () => service.getConfiguredBreakdowns(metricKey, filters),
  });
}
