import { interpolate } from '../../i18n/interpolate';
import type { ExclusionRuleDto, ExclusionRuleGroupDto, ExclusionRulesDto } from '../../types';

type Translate = (key: string) => string;

/** The rule's label; a rule that was written without one is named so. */
export function ruleName(rule: ExclusionRuleDto, t: Translate): string {
  return rule.label === '' ? t('exclusionRules.unnamed') : rule.label;
}

/** What the rule does, in the words of the file: `assets: name startsWith "TEST-"`. Empty for a rule too broken to read. */
export function describeRule(rule: ExclusionRuleDto, t: Translate): string {
  const condition = [rule.field, rule.operator, rule.value === null ? null : `"${rule.value}"`]
    .filter((part): part is string => part !== null)
    .join(' ');
  if (rule.appliesTo === null) {
    return condition;
  }
  if (condition === '') {
    return rule.appliesTo;
  }
  return interpolate(t('exclusionRules.rule'), { appliesTo: rule.appliesTo, condition });
}

/** What the rule did: how many entities it excluded, that it matched nothing, or why it was skipped. */
export function describeRuleResult(rule: ExclusionRuleDto, t: Translate): string {
  if (rule.status === 'skipped') {
    return rule.reason === null || rule.reason === ''
      ? t('exclusionRules.skippedNoReason')
      : interpolate(t('exclusionRules.skipped'), { reason: rule.reason });
  }
  if (rule.matchedNothing) {
    return t('exclusionRules.matchedNothing');
  }
  return rule.excluded === null
    ? ''
    : interpolate(t('exclusionRules.excluded'), { count: rule.excluded.toLocaleString('en-US') });
}

/** A time series that a rule excludes still counts towards "asset has a time series", so rules for them carry a hint. */
export function hasTimeSeriesRule(rules: ExclusionRulesDto): boolean {
  return rules.groups.some((group) =>
    group.rules.some((rule) => rule.status === 'applied' && rule.appliesTo === 'timeSeries')
  );
}

/**
 * The last run started here was sent file rules, and the current runs report none: a backend from before this feature
 * ignores the rules without saying so. A run sent no rules (a rerun with the defaults) cannot report any, and runs
 * whose rule rows have not arrived yet are not "none".
 */
export function backendMayNotSupportRules(sentRuleCount: number, rules: ExclusionRulesDto): boolean {
  return sentRuleCount > 0 && rules.groups.length === 0 && rules.incomplete !== true;
}

/** What a group of rules was used for: its dimensions, and the configured metrics when its run is current for them. */
export function groupScopeText(group: ExclusionRuleGroupDto, t: Translate): string {
  return [
    ...group.dimensionIds.map((id) => t(`dimension.${id}`)),
    ...(group.configured === true ? [t('exclusionRules.configuredMetrics')] : []),
  ].join(', ');
}

/** Each set of rules, with the dimensions that were measured under it: `Files, Time Series: 2 rule(s)`. */
export function differingGroupsText(rules: ExclusionRulesDto, t: Translate): string {
  return rules.groups
    .map((group) => {
      const names = groupScopeText(group, t);
      const count =
        group.rules.length === 0
          ? t('exclusionRules.noRules')
          : interpolate(t('exclusionRules.ruleCount'), { count: String(group.rules.length) });
      return `${names}: ${count}`;
    })
    .join('; ');
}
