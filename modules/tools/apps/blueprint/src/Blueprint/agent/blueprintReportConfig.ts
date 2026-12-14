/**
 * Equipment Risk Summary sections of generated reports.
 *
 * The sections come from `app.json` `customerConfig.reportRiskSections` (see
 * `src/config/customerSettings.ts`). With none configured, reports have no Equipment Risk Summary.
 *
 * Matching: case-insensitive exact match on rule group display name (trimmed). List every alias a
 * blueprint uses (e.g. library import duplicates) in `ruleGroupNames`.
 */
import { type ReportRiskSection, getReportRiskSections } from "@/config/customerSettings";

export type BlueprintReportEquipmentRiskSlot = ReportRiskSection;

/** The configured sections, in report order. */
export function getBlueprintReportEquipmentRiskSlots(): readonly BlueprintReportEquipmentRiskSlot[] {
  return getReportRiskSections();
}

export function normalizeRuleGroupNameForReport(name: string): string {
  return name.trim().toLowerCase().replace(/\s+/g, " ");
}

/** Maps a live `ruleGroupName` to a configured section id, or null if no section lists it. */
export function matchBlueprintReportEquipmentRiskSlot(
  ruleGroupName: string | undefined,
  slots: readonly BlueprintReportEquipmentRiskSlot[] = getBlueprintReportEquipmentRiskSlots()
): string | null {
  if (!ruleGroupName?.trim()) return null;
  const n = normalizeRuleGroupNameForReport(ruleGroupName);
  for (const slot of slots) {
    if (slot.ruleGroupNames.some((rg) => normalizeRuleGroupNameForReport(rg) === n)) {
      return slot.id;
    }
  }
  return null;
}

/** Returns the section for a given id, or null. */
export function getBlueprintReportEquipmentRiskSlot(
  id: string | null,
  slots: readonly BlueprintReportEquipmentRiskSlot[] = getBlueprintReportEquipmentRiskSlots()
): BlueprintReportEquipmentRiskSlot | null {
  if (!id) return null;
  return slots.find((s) => s.id === id) ?? null;
}

/** Labels for tool/agent copy — derived from config so prompts stay in sync. */
export function blueprintReportEquipmentRiskSectionLabels(
  slots: readonly BlueprintReportEquipmentRiskSlot[] = getBlueprintReportEquipmentRiskSlots()
): string[] {
  return slots.map((s) => s.sectionLabel);
}

/** `####` lines for the report template tool description. */
export function blueprintReportEquipmentRiskHeadingLines(
  slots: readonly BlueprintReportEquipmentRiskSlot[] = getBlueprintReportEquipmentRiskSlots()
): string[] {
  return slots.map(
    (s) =>
      `#### ${s.reportSubheading} — reference equipment (operational names) with Critical and Warning rules in rule group **${s.sectionLabel}** (data from \`equipmentRiskSummary["${s.sectionLabel}"]\`, or *none*).`
  );
}
