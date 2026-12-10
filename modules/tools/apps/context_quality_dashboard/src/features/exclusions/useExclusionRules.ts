import { useQuery } from '@tanstack/react-query';

import { useQualityDashboardService } from '../../services/useServices';
import type { ExclusionRulesDto } from '../../types';

/** The exclusion rules the current runs used; undefined while they are read or when they could not be. */
export function useExclusionRules(): ExclusionRulesDto | undefined {
  const service = useQualityDashboardService();
  const query = useQuery({ queryKey: ['exclusionRules'], queryFn: () => service.getExclusionRules() });
  return query.data;
}
