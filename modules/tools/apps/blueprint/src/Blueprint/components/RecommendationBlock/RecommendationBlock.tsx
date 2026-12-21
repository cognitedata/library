import { MetaValue } from "@/Blueprint/AssetCard/elements";
import {
  RuleColorSwatch,
  RuleSummaryRow,
  RulesSection,
  SectionTitle,
} from "@/Blueprint/TimeSeriesCard/elements";
import type { BlueprintDefinition, RuleOutput } from "@/Blueprint/typings";
import { EMPTY_CARD_FIELD_VALUE } from "@/Blueprint/utils/card-field-display";
import { RULE_DETAIL_FIELDS, RULE_DETAIL_KEYS } from "@/Blueprint/utils/card-field-groups";
import { sortByListOrder } from "@/Blueprint/utils/list-order";
import {
  type AssignedRuleDetails,
  type RuleDetailValues,
  resolveRuleDetailValues,
  selectAssignedRuleDetails,
} from "@/Blueprint/utils/rule-detail-values";
import { normalizeTsCanvasFill } from "@/Blueprint/utils/rule-thresholds";
import { cn } from "@/utils/ui";

const isUrl = (value: string) => value.startsWith("http://") || value.startsWith("https://");

function RuleDetailValue({ fieldKey, value }: { fieldKey: string; value: string | undefined }) {
  if (!value) {
    return <span className="text-[var(--cogs-text-tertiary)]">{EMPTY_CARD_FIELD_VALUE}</span>;
  }
  if (fieldKey === RULE_DETAIL_KEYS.documentReference && isUrl(value)) {
    return (
      <a
        href={value}
        target="_blank"
        rel="noopener noreferrer"
        className="break-all text-[var(--cogs-interactive-primary-default,#0066cc)] underline"
      >
        {value}
      </a>
    );
  }
  return <span className="text-[var(--cogs-text-primary)] leading-snug">{value}</span>;
}

/** Rule details of one applied rule, for each rule-detail field in `visibleFields`. */
export function RecommendationBlock({
  values,
  visibleFields,
  className,
}: {
  values: RuleDetailValues;
  /** Visible card field keys; keys that aren't rule details are ignored. */
  visibleFields: readonly string[];
  className?: string;
}) {
  const fields = RULE_DETAIL_FIELDS.filter((field) => visibleFields.includes(field.key));
  if (fields.length === 0) {
    return null;
  }

  return (
    <div
      className={cn(
        "mt-1 rounded border border-[var(--cogs-greyscale-grey2)] bg-[var(--cogs-greyscale-grey0)] px-2 py-1.5 text-xs text-[var(--cogs-text-secondary)]",
        className
      )}
    >
      {fields.map((field) => (
        <div key={field.key} className="mb-1.5 last:mb-0">
          <span className="mb-0.5 block text-[10px] font-semibold uppercase tracking-wide text-[var(--cogs-text-tertiary)]">
            {field.label}
          </span>
          <RuleDetailValue fieldKey={field.key} value={values[field.key]} />
        </div>
      ))}
    </div>
  );
}

/** True when at least one rule detail (basis, reference, ...) is turned on. */
export function hasVisibleRuleDetail(visibleFields: readonly string[]): boolean {
  return RULE_DETAIL_FIELDS.some((field) => visibleFields.includes(field.key));
}

/**
 * "Applied rules" list (fired rules, when `showFired`) and the rule details turned on in
 * `visibleFields`. Turned-on details always show: for every enabled rule that applies to the shape
 * (read from the rule definition), not only for the rules that fired.
 */
export function AppliedRulesRecommendationsSection({
  blueprint,
  ruleOutputs,
  visibleFields,
  showFired = true,
  shapeId,
  context,
  timeSeriesExternalId,
}: {
  blueprint?: BlueprintDefinition;
  ruleOutputs?: RuleOutput[];
  visibleFields: readonly string[];
  /** Whether the "Applied rules" section is turned on. */
  showFired?: boolean;
  shapeId?: string;
  context?: "Asset" | "Time Series";
  timeSeriesExternalId?: string | null;
}) {
  // In the order of the Rules tab, not the order evaluation returned them in.
  const appliedOutputs = sortByListOrder(
    (ruleOutputs ?? []).filter((o): o is RuleOutput & { id: string } => Boolean(o.id) && !o.error),
    (o) => o.id,
    blueprint?.ruleGroups
  );
  const detailsOn = hasVisibleRuleDetail(visibleFields);
  const visibleDetailFields = RULE_DETAIL_FIELDS.filter((field) =>
    visibleFields.includes(field.key)
  );

  const assignedRules =
    detailsOn && context
      ? selectAssignedRuleDetails(blueprint, shapeId, context, timeSeriesExternalId)
      : [];
  const alreadyShown = ({ group, rule, values }: AssignedRuleDetails) =>
    showFired &&
    appliedOutputs.some(
      (o) =>
        o.id === group.id &&
        ((o.expression ?? "") === rule.expression ||
          JSON.stringify(resolveRuleDetailValues(o, group)) === JSON.stringify(values))
    );
  const detailRules = assignedRules.filter((entry) => !alreadyShown(entry));
  const detailEntries = detailRules.filter(({ values }) =>
    visibleDetailFields.some((field) => Boolean(values[field.key]))
  );

  return (
    <div>
      {showFired && (
        <>
          <SectionTitle>Applied rules</SectionTitle>
          {appliedOutputs.length === 0 ? (
            <MetaValue $empty>{EMPTY_CARD_FIELD_VALUE}</MetaValue>
          ) : (
            <RulesSection>
              {appliedOutputs.map((o) => {
                const ruleGroup = blueprint?.ruleGroups?.find((rg) => rg.id === o.id);
                const label = ruleGroup?.name ?? o.id;
                const color =
                  typeof o.fill === "string" && o.fill.length > 0
                    ? (normalizeTsCanvasFill(o.fill) ?? o.fill)
                    : "var(--cogs-greyscale-grey4)";

                return (
                  <div key={o.id} className="flex min-w-0 flex-col gap-0.5">
                    <RuleSummaryRow>
                      <RuleColorSwatch $color={color} title={o.expression} />
                      <span className="min-w-0 flex-1 break-words line-clamp-2" title={label}>
                        {label}
                      </span>
                    </RuleSummaryRow>
                    <RecommendationBlock
                      values={resolveRuleDetailValues(o, ruleGroup)}
                      visibleFields={visibleFields}
                    />
                  </div>
                );
              })}
            </RulesSection>
          )}
        </>
      )}
      {detailsOn && (showFired ? detailEntries.length > 0 : true) && (
        <div className={showFired ? "mt-2" : undefined}>
          <SectionTitle>Rule details</SectionTitle>
          {detailEntries.length === 0 ? (
            <MetaValue $empty>{EMPTY_CARD_FIELD_VALUE}</MetaValue>
          ) : (
            <RulesSection>
              {detailEntries.map(({ group, rule, values }) => {
                const label = rule.name?.trim() || rule.expression;
                return (
                  <div key={`${group.id}:${rule.id}`} className="flex min-w-0 flex-col gap-0.5">
                    <RuleSummaryRow>
                      <span
                        className="min-w-0 flex-1 break-words line-clamp-2"
                        title={`${group.name}: ${rule.expression}`}
                      >
                        {group.name} · {label}
                      </span>
                    </RuleSummaryRow>
                    <RecommendationBlock values={values} visibleFields={visibleFields} />
                  </div>
                );
              })}
            </RulesSection>
          )}
        </div>
      )}
    </div>
  );
}
