import { Alert, AlertDescription } from '@cognite/aura/components/alert';

import { interpolate } from '../../i18n/interpolate';
import type { ExclusionRulesDto } from '../../types';

import {
  backendMayNotSupportRules,
  describeRule,
  describeRuleResult,
  differingGroupsText,
  groupName,
  hasTimeSeriesRule,
  ruleName,
} from './exclusionRulesPresentation';

type Translate = (key: string) => string;

type PanelProps = {
  rules: ExclusionRulesDto;
  /** How many file rules the last run started here was sent: when it had some and no run reports any, a flag says why. */
  sentRuleCount: number;
  t: Translate;
};

/** The exclusion rules the latest runs used, each with what it did, so that a denominator is never a surprise. */
export function ExclusionRulesPanel({ rules, sentRuleCount, t }: PanelProps) {
  return (
    <div className="space-y-3" data-testid="exclusion-rules-panel">
      <p className="text-xs text-muted-foreground">{t('exclusionRules.hint')}</p>
      {rules.groups.length === 0 && rules.incomplete !== true ? <p className="text-sm">{t('exclusionRules.none')}</p> : null}
      {rules.incomplete === true ? (
        <p className="text-sm" data-testid="exclusion-rules-incomplete">
          {t('exclusionRules.incomplete')}
        </p>
      ) : null}
      {backendMayNotSupportRules(sentRuleCount, rules) ? (
        <Alert variant="warning" data-testid="exclusion-rules-backend-flag">
          <AlertDescription>{t('exclusionRules.backendFlag')}</AlertDescription>
        </Alert>
      ) : null}
      {rules.differs ? <p className="text-sm">{interpolate(t('exclusionRules.differs'), { groups: differingGroupsText(rules, t) })}</p> : null}
      {rules.groups.map((group, groupIndex) => (
        <div key={`${String(groupIndex)}-${group.dimensionIds.join(',')}`} className="space-y-1" data-testid="exclusion-rules-group">
          {rules.differs ? (
            <p className="text-xs font-medium">
              {interpolate(t('exclusionRules.usedFor'), { dimensions: groupName(group, t) })}
            </p>
          ) : null}
          {group.rules.length === 0 ? (
            <p className="text-sm">{t('exclusionRules.noRules')}</p>
          ) : (
            <ul className="space-y-1 text-sm">
              {group.rules.map((rule, index) => (
                <li key={`${rule.label}-${String(index)}`} className="flex flex-wrap items-baseline gap-x-3">
                  <span className="font-medium">{ruleName(rule, t)}</span>
                  <span className="text-muted-foreground">{describeRule(rule, t)}</span>
                  <span>{describeRuleResult(rule, t)}</span>
                </li>
              ))}
            </ul>
          )}
        </div>
      ))}
      {hasTimeSeriesRule(rules) ? (
        <p className="text-xs text-muted-foreground" data-testid="exclusion-rules-ts-hint">
          {t('exclusionRules.timeSeriesHint')}
        </p>
      ) : null}
    </div>
  );
}

/** One line for the Overview when its dimensions were measured under different rules: the figures are not like for like. */
export function ExclusionRulesNote({ rules, t }: { rules: ExclusionRulesDto; t: Translate }) {
  if (!rules.differs) {
    return null;
  }
  return (
    <p className="text-xs text-muted-foreground" data-testid="exclusion-rules-note">
      {interpolate(t('exclusionRules.note'), { groups: differingGroupsText(rules, t) })}
    </p>
  );
}
