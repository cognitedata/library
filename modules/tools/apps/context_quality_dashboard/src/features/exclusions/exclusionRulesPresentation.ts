import { interpolate } from '../../i18n/interpolate';
import type { ExclusionRuleDto, ExclusionRulesDto } from '../../types';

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
 * A file with rules, and runs that report none: the file's rules go in the run's input, and a backend from before this
 * feature ignores them without saying so. (It may also be that the file was not run yet.)
 */
export function backendMayNotSupportRules(fileRuleCount: number, rules: ExclusionRulesDto): boolean {
  return fileRuleCount > 0 && rules.groups.length === 0;
}

/** Each set of rules, with the dimensions that were measured under it: `Files, Time Series: 2 rule(s)`. */
export function differingGroupsText(rules: ExclusionRulesDto, t: Translate): string {
  return rules.groups
    .map((group) => {
      const names = group.dimensionIds.map((id) => t(`dimension.${id}`)).join(', ');
      const count =
        group.rules.length === 0
          ? t('exclusionRules.noRules')
          : interpolate(t('exclusionRules.ruleCount'), { count: String(group.rules.length) });
      return `${names}: ${count}`;
    })
    .join('; ');
}
