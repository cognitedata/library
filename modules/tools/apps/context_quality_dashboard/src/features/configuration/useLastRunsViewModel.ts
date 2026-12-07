import { useQuery } from '@tanstack/react-query';
import { createContext, useContext, useMemo } from 'react';

import { interpolate } from '../../i18n/interpolate';
import type { LanguageCode } from '../../i18n/messages';
import { useLanguage } from '../../i18n/useLanguage';
import { useQualityDashboardService } from '../../services/useServices';
import type { ConfiguredLinkRunDto, DimensionId, ExclusionRulesDto } from '../../types';
import { useExclusionRules } from '../exclusions/useExclusionRules';
import { formatLastSuccessfulRun } from '../shell/formatLastSuccessfulRun';
import { useQualityOperations } from '../shell/useQualityOperations';


import { buildLastRuns, type LastRuns, type RuleSummary } from './lastRuns';

const NO_LINKS: readonly ConfiguredLinkRunDto[] = [];

function useDimensionRuns(): Partial<Record<DimensionId, string>> | undefined {
  return useQualityOperations().runStatus?.dimensionRuns;
}

function useLinkRuns(): readonly ConfiguredLinkRunDto[] {
  const service = useQualityDashboardService();
  const query = useQuery({ queryKey: ['configuredLinkRuns'], queryFn: () => service.getConfiguredLinkRuns() });
  return query.data ?? NO_LINKS;
}

const defaultDeps = { useDimensionRuns, useLinkRuns, useRules: useExclusionRules };
export type LastRunsViewModelDeps = typeof defaultDeps;
export const LastRunsViewModelContext = createContext<LastRunsViewModelDeps>(defaultDeps);

export type LastRunsViewModel = {
  t: (key: string) => string;
  language: LanguageCode;
  lastRuns: LastRuns;
  /** A time of a run, as the dashboard writes it elsewhere. */
  formatTime: (iso: string) => string;
  /** The rules a result was measured under, in words: none, or how many and where they came from. */
  describeRules: (rules: RuleSummary) => string;
};

export function useLastRunsViewModel(): LastRunsViewModel {
  const { useDimensionRuns: useRuns, useLinkRuns: useLinks, useRules } = useContext(LastRunsViewModelContext);
  const { t, language } = useLanguage();
  const dimensionRuns = useRuns();
  const links = useLinks();
  const rules: ExclusionRulesDto | undefined = useRules();
  const lastRuns = useMemo(() => buildLastRuns(dimensionRuns, links, rules), [dimensionRuns, links, rules]);
  return {
    t,
    language,
    lastRuns,
    formatTime: (iso) => formatLastSuccessfulRun(iso, language === 'ja' ? 'ja-JP' : 'en-GB'),
    describeRules: (counts) => {
      if (counts.applied === 0) {
        return t('lastRuns.rules.none');
      }
      const parts = [
        counts.deployment > 0 ? interpolate(t('lastRuns.rules.fromDeployment'), { count: String(counts.deployment) }) : null,
        counts.file > 0 ? interpolate(t('lastRuns.rules.fromFile'), { count: String(counts.file) }) : null,
        counts.unknown > 0 ? interpolate(t('lastRuns.rules.unknownSource'), { count: String(counts.unknown) }) : null,
      ].filter((part): part is string => part !== null);
      return interpolate(t('lastRuns.rules.applied'), { count: String(counts.applied), parts: parts.join(', ') });
    },
  };
}
