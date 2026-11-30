import { useLanguage } from '../../i18n/useLanguage';
import { sectionHeadingClassName } from '../shell/sectionHeading';

import { ExclusionRulesNote, ExclusionRulesPanel } from './ExclusionRulesPanel';
import { useExclusionRules } from './useExclusionRules';

/** The Configuration page's list of the rules the latest runs used. `fileRuleCount` is the rules in the editor's file. */
export function ExclusionRulesSection({ fileRuleCount }: { fileRuleCount: number }) {
  const { t } = useLanguage();
  const rules = useExclusionRules();
  if (rules === undefined) {
    return null;
  }
  return (
    <section aria-label={t('exclusionRules.title')} className="space-y-3">
      <h2 className={sectionHeadingClassName}>{t('exclusionRules.title')}</h2>
      <ExclusionRulesPanel rules={rules} fileRuleCount={fileRuleCount} t={t} />
    </section>
  );
}

/** The Overview's note that its dimensions were measured under different rules. */
export function OverviewExclusionRulesNote() {
  const { t } = useLanguage();
  const rules = useExclusionRules();
  return rules === undefined ? null : <ExclusionRulesNote rules={rules} t={t} />;
}
