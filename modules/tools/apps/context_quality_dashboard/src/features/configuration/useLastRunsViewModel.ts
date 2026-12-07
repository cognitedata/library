import { useQuery } from '@tanstack/react-query';
import { createContext, useContext, useMemo } from 'react';

import type { LanguageCode } from '../../i18n/messages';
import { useLanguage } from '../../i18n/useLanguage';
import { useQualityDashboardService } from '../../services/useServices';
import type { ConfiguredLinkRunDto, DimensionId } from '../../types';
import { formatLastSuccessfulRun } from '../shell/formatLastSuccessfulRun';
import { useQualityOperations } from '../shell/useQualityOperations';

import { buildLastRuns, type LastRuns } from './lastRuns';

const NO_LINKS: readonly ConfiguredLinkRunDto[] = [];

function useDimensionRuns(): Partial<Record<DimensionId, string>> | undefined {
  return useQualityOperations().runStatus?.dimensionRuns;
}

function useLinkRuns(): readonly ConfiguredLinkRunDto[] {
  const service = useQualityDashboardService();
  const query = useQuery({ queryKey: ['configuredLinkRuns'], queryFn: () => service.getConfiguredLinkRuns() });
  return query.data ?? NO_LINKS;
}

const defaultDeps = { useDimensionRuns, useLinkRuns };
export type LastRunsViewModelDeps = typeof defaultDeps;
export const LastRunsViewModelContext = createContext<LastRunsViewModelDeps>(defaultDeps);

export type LastRunsViewModel = {
  t: (key: string) => string;
  language: LanguageCode;
  lastRuns: LastRuns;
  /** A time of a run, as the dashboard writes it elsewhere. */
  formatTime: (iso: string) => string;
};

export function useLastRunsViewModel(): LastRunsViewModel {
  const { useDimensionRuns: useRuns, useLinkRuns: useLinks } = useContext(LastRunsViewModelContext);
  const { t, language } = useLanguage();
  const dimensionRuns = useRuns();
  const links = useLinks();
  const lastRuns = useMemo(() => buildLastRuns(dimensionRuns, links), [dimensionRuns, links]);
  return {
    t,
    language,
    lastRuns,
    formatTime: (iso) => formatLastSuccessfulRun(iso, language === 'ja' ? 'ja-JP' : 'en-GB'),
  };
}
