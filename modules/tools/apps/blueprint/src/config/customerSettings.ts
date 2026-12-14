/**
 * Customer-specific behaviour, set in `app.json` `customerConfig` next to the customer file paths.
 * Every setting is optional and defaults to "off", so the template behaves the same for every
 * customer until one is set.
 *
 *   - `reportRiskSections`: the Equipment Risk Summary sections of generated reports. Each section
 *     lists the rule groups (by display name) whose Critical/Warning assets it collects.
 *   - `hiddenTimeSeriesPrefixes`: externalId prefixes of duplicate time series copies. A series
 *     whose externalId starts with one of them is hidden when the same id without the prefix
 *     exists, and always loses to it when both match.
 *   - `rulesImportSheetNames`: worksheet names the Rule Library import picks first (case-insensitive).
 *     Without them it starts on the workbook's first sheet.
 */
import bundledAppJson from "../../app.json";

export type ReportRiskSection = Readonly<{
  /** Stable key for the section. */
  id: string;
  /** Key in the report data's `equipmentRiskSummary` and the section's name in report prose. */
  sectionLabel: string;
  /** `####` line under `### Equipment Risk Summary`. */
  reportSubheading: string;
  /** Rule group display names that feed this section (case-insensitive exact match). */
  ruleGroupNames: readonly string[];
  /** Rule names that count as critical when the fill colour can't tell (e.g. a value stored as "1"). */
  criticalRuleNames: readonly string[];
  /** Rule names that count as warning when the fill colour can't tell. */
  warningRuleNames: readonly string[];
}>;

function stringList(value: unknown): string[] {
  if (!Array.isArray(value)) return [];
  return value
    .filter((item): item is string => typeof item === "string")
    .map((item) => item.trim())
    .filter(Boolean);
}

function text(value: unknown): string {
  return typeof value === "string" ? value.trim() : "";
}

export function parseReportRiskSections(raw: unknown): ReportRiskSection[] {
  if (!Array.isArray(raw)) return [];
  const seen = new Set<string>();
  const sections: ReportRiskSection[] = [];
  for (const entry of raw) {
    if (!entry || typeof entry !== "object") continue;
    const record = entry as Record<string, unknown>;
    const id = text(record.id);
    const sectionLabel = text(record.sectionLabel);
    const ruleGroupNames = stringList(record.ruleGroupNames);
    if (!id || !sectionLabel || ruleGroupNames.length === 0 || seen.has(id)) continue;
    seen.add(id);
    sections.push({
      id,
      sectionLabel,
      reportSubheading: text(record.reportSubheading) || sectionLabel,
      ruleGroupNames,
      criticalRuleNames: stringList(record.criticalRuleNames),
      warningRuleNames: stringList(record.warningRuleNames),
    });
  }
  return sections;
}

export function parseHiddenTimeSeriesPrefixes(raw: unknown): string[] {
  return [...new Set(stringList(raw).map((prefix) => prefix.toLowerCase()))];
}

export function parseRulesImportSheetNames(raw: unknown): string[] {
  const seen = new Set<string>();
  return stringList(raw).filter((name) => {
    const key = name.toUpperCase();
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

const customerConfig = (bundledAppJson as { customerConfig?: Record<string, unknown> })
  .customerConfig;

const reportRiskSections = parseReportRiskSections(customerConfig?.reportRiskSections);
const hiddenTimeSeriesPrefixes = parseHiddenTimeSeriesPrefixes(
  customerConfig?.hiddenTimeSeriesPrefixes
);
const rulesImportSheetNames = parseRulesImportSheetNames(customerConfig?.rulesImportSheetNames);

export function getReportRiskSections(): readonly ReportRiskSection[] {
  return reportRiskSections;
}

export function getHiddenTimeSeriesPrefixes(): readonly string[] {
  return hiddenTimeSeriesPrefixes;
}

export function getRulesImportSheetNames(): readonly string[] {
  return rulesImportSheetNames;
}
