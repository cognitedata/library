import { type ClientTool, createClientTool } from "@/services/atlas-agent/agentTools";
import {
  blueprintReportEquipmentRiskHeadingLines,
  blueprintReportEquipmentRiskSectionLabels,
} from "./blueprintReportConfig";

const reportEquipmentRiskLabelList = blueprintReportEquipmentRiskSectionLabels();
const hasEquipmentRiskSections = reportEquipmentRiskLabelList.length > 0;
const reportEquipmentRiskLabels = reportEquipmentRiskLabelList.join(" | ");
/** The Equipment Risk Summary only exists when `customerConfig.reportRiskSections` lists sections. */
const equipmentRiskSummaryField = hasEquipmentRiskSections
  ? `equipmentRiskSummary (keys: ${reportEquipmentRiskLabels} — asset rows only; each lists equipment on Critical/Warning segments from the matching rule group name), `
  : "";
const equipmentRiskSummaryGuidance = hasEquipmentRiskSections
  ? ` equipmentRiskSummary lists assets (operational labels) on adverse segments for the configured rule groups (${reportEquipmentRiskLabels}). Cite the sectionLabel keys in prose.`
  : "";

const bindingProps = {
  space: { type: "string", description: "DMS view space" },
  view: { type: "string", description: "View externalId" },
  version: { type: "string", description: "View version (e.g. v1)" },
  property: {
    type: "string",
    description:
      'Exact DMS property identifier (same string as the "name" field from get_view_properties), OR the synthetic timeseries variable `latest_value` for most-recent datapoint rules (not listed by get_view_properties — use with extractor CURRENT_VALUE). Must match the schema — never a human-readable label or paraphrase.',
  },
  extractor: {
    type: "string",
    enum: ["CURRENT_VALUE", "TIMESTAMP", "NAME", "METADATA"],
    description: "How to read the bound field",
  },
  subExtractor: {
    type: "string",
    description: "Required when extractor is METADATA — metadata key",
  },
} as const;

const ruleItemProps = {
  name: {
    type: "string",
    description:
      "Short human-readable rule label shown in the rules list (e.g. Priority 1, High risk, Overdue work orders)",
  },
  expression: { type: "string", description: "Filtrex expression using binding property names" },
  fill: {
    type: "string",
    description:
      "CSS color when rule matches. Use #22c55e (safe/in-range green) or #ef4444 (breach/red).",
  },
  stroke: { type: "string", description: "Optional outline color" },
  strokeWidth: { type: "number", description: "Optional outline width" },
  text: { type: "string", description: "Optional overlay text" },
  propertyBinding: {
    type: "object",
    description: "Single binding (wrapped as one-element array on the rule)",
    properties: bindingProps,
    required: ["space", "view", "version", "property", "extractor"],
  },
  relationView: {
    type: "object",
    description:
      "Optional. Related entity view for reverse-direct relation rules (e.g. WorkOrder). Required with relationLinkProperty for relation rules.",
    properties: {
      space: { type: "string", description: "Relation view space" },
      externalId: { type: "string", description: "Relation view externalId" },
      version: { type: "string", description: "Relation view version (e.g. v1)" },
    },
    required: ["space", "externalId", "version"],
  },
  relationLinkProperty: {
    type: "string",
    description:
      'Property on the relation view that links back to the asset (e.g. "asset"). Required with relationView for relation rules.',
  },
  relationFilterCondition: {
    type: "string",
    description:
      'Optional filter for ANY/ALL aggregations on related instances (e.g. status == "Overdue").',
  },
} as const;

export const getBlueprintContextTool = createClientTool(
  "get_blueprint_context",
  "Returns the full blueprint rule hierarchy, tag counts, bindings, and tag-to-rule assignments. Use for detailed structure.",
  {},
  []
);

export const getBlueprintReportDataTool = createClientTool(
  "get_blueprint_report_data",
  [
    "Call this BEFORE generating a blueprint report, risk summary, or recommendations. This is the ONLY data source for report risk content — do not call get_rule_evaluation_summary or get_canvas_asset_groups.",
    `Returns JSON: blueprintOverview (unique asset, time series, and relation rule group counts in stats), ${equipmentRiskSummaryField}alertingRules (flat array of all fired rule variants — each entry: ruleGroupName, ruleName, expression, fill, optional metadata, assets[] operational labels, timeseries[] names; relation rule group entries also carry isRelationGroup: true and relationCount: N — count of related instances that triggered the rule; expressions use aggregation context keys e.g. workOrders_count > 0, not raw DMS property values; sorted alerting fills first). alertingRulesTotalCount, alertingRulesReturnedCount, alertingRulesTruncated, alertingTotalUniqueAssets, alertingTotalUniqueTimeseries, alertingRelationRuleCount (fired relation rule variants in alertingRules), alertingRelationRuleGroupCount (distinct relation rule groups with at least one fired variant), alertingTotalUniqueAssetsWithRelationAlerts (unique operational asset labels on relation-based alertingRules entries) for size context. Disabled rule groups (scalar and relation) are on-demand evaluated via live DMS queries and merged into alertingRules — blueprint toggle state does not gate report inclusion. disabledRelationGroupsSkipped lists relation groups whose on-demand evaluation failed (not groups that simply had zero matches). A relation group missing from alertingRules and from disabledRelationGroupsSkipped means no tags were assigned or no rules fired. evaluationErrors, commentThreads (open unresolved threads per anchor — resource label, threadText includes root + replies, replyCount, rootCreatedAt; capped; see commentThreadsTotalCount, commentThreadsReturnedCount, commentThreadsTruncated), notes (noAlertingShapes, noTimeseriesOnCanvas, optional timeseriesReportingHint). Use alertingRules as the primary source for ## 2) Risks & Recommendations — iterate by rule variant, not by asset. If alertingRulesTruncated is true, some asset/TS rows were dropped before aggregation (alertingTotalUniqueAssets vs returned rule count). Do not discuss data staleness or recency.`,
    "Do NOT print Cognite external ids, DMS ids, shape UUIDs, rule group ids, DMS space names, view externalIds, or any internal technical identifiers in user-facing text — use human-readable names from the payload. Do not emit a 'Space / External ID' line or any metadata block listing configured views.",
    "",
    'Framing: describe the blueprint as a workspace that links assets and time series to extract actionable insights — not a "digital twin" and not a full plant model.',
    "",
    `Good vs adverse outcomes: Do not infer risk from fill/highlight color alone. Read ruleName, ruleGroupName, expression, and metadata on each alertingRules entry — some rules mean adverse when true, others when false; classify from labels and text, not color.${equipmentRiskSummaryGuidance} Lean toward flagging.`,
    "Discussion: commentThreads are open threads (newest root first) with root + replies in threadText — summarize in ## 4) Discussion and carry unresolved items into ## 3) Action Items.",
    "",
    "Report output (Markdown, rendered in chat):",
    "- One `#` title. Four `##` section headings only: `## 1) Blueprint Overview`, `## 2) Risks & Recommendations`, `## 3) Action Items`, `## 4) Discussion`. Add `---` between each `##` block.",
    "- **Section 1 (Overview) — must render as normal body text:** after `## 1) Blueprint Overview` write only **plain paragraphs** and/or a simple **`-` bullet list** of counts. Do **not** use `###`, `####`, or any extra `##` inside section 1. Do not use a bold-only line that acts like a subheading. The overview should read in the same font size/weight as normal message body copy — it must look **smaller/lighter** than the four `##` section headers above, not the same as them.",
    `- **Section 2 —** **Heading / hierarchy (Markdown),** \`##\` = document sections; \`###\` = major sub-parts (${hasEquipmentRiskSections ? "Equipment Risk Summary, " : ""}Key Risks & Recommendations); \`####\` = one line per key risk theme; \`**Condition:**\` etc. as bold inside normal body text. Never a \`###\`/\`####\` per asset; group by theme.`,
    "- Use Title Case for the document title and the four `##` headings. Do not use ALL CAPS for the four field names.",
    "",
    "Required structure:",
    "# Blueprint Report: {blueprint name from loaded blueprint}",
    "---",
    "## 1) Blueprint Overview",
    "(Then normal-paragraph text only, no sub-headings — see rule above.) Brief: unique asset count, unique time series count, and relation rule group count from blueprintOverview.stats; when relation groups fired, also cite alertingRelationRuleCount, alertingRelationRuleGroupCount, and alertingTotalUniqueAssetsWithRelationAlerts from the payload root. No total tag count, no per-tag inventory. No stale-data discussion.",
    "---",
    "## 2) Risks & Recommendations",
    ...(hasEquipmentRiskSections
      ? ["### Equipment Risk Summary (required)", ...blueprintReportEquipmentRiskHeadingLines()]
      : []),
    `### Key Risks & Recommendations (required) — this \`###\` heading is the main bucket for the rest; make it the **largest** subsection under \`## 2\`${hasEquipmentRiskSections ? " (same as `### Equipment Risk Summary` — both are `###`)" : ""}.`,
    "For each distinct adverse risk **theme** across the blueprint (iterate alertingRules — not per asset): one block in this form:",
    "#### {Key risk theme} — e.g. `#### High delta P exceedance` (use Title Case; this `####` is the **key risk theme** line — more prominent than the field labels below it).",
    "Then one short {Theme summary} sentence (not a heading), e.g. two time series are showing a pressure drop above the limit, which could indicate equipment damage.",
    "Then, each on its own line, with value on the following line(s) and a blank line between each pair — the four labels in **bold** (visually a step down from the `####` key risk theme):",
    "**Condition:**",
    "**Engineering Basis:**",
    "**Reference:**",
    "**Recommendation:**",
    'Omit a field if there is no content. Cover all remaining material themes (e.g. high delta P when present, work order backlog, equipment health); merge alertingRules entries with the same risk level into one block when appropriate. Do not repeat a separate "detailed findings" label — everything lives under `### Key Risks & Recommendations` using the pattern above.',
    "Comprehensive: use every alertingRules entry where fill is adverse (red/orange). Each entry is already grouped by rule variant — use assets[] and timeseries[] as the affected equipment list. Merge entries that share the same ruleGroupName and risk level when writing #### theme blocks.",
    "---",
    "## 3) Action Items",
    "Numbered list of next steps; include even if brief. **Incorporate unresolved items from `commentThreads`** (collaboration / follow-ups) alongside engineering or operational actions.",
    "---",
    "## 4) Discussion",
    "Summarize open collaboration from the commentThreads array: each threadText includes the root topic plus replies — capture decisions, follow-ups, and what remains open. If commentThreads is empty, one short sentence stating there is no open discussion. If commentThreadsTruncated is true, note how many threads were omitted (commentThreadsTotalCount minus commentThreadsReturnedCount).",
    "If a section is empty, one short sentence. If there is nothing to report in a section, write one short sentence stating that.",
  ].join("\n"),
  {},
  []
);

export const getViewPropertiesTool = createClientTool(
  "get_view_properties",
  [
    'Lists exact property "name" identifiers for a DMS view (TOON tabular: name,typeKind). MANDATORY before create_rule_group when introducing any binding not already listed verbatim in [Blueprint Context]. Exception: timeseries latest-reading rules use synthetic property `latest_value` (not in this list) with extractor CURRENT_VALUE — do not call this tool just to find latest_value.',
    "For equipment property questions (e.g. risk ranking, criticality, likelihood of failure): call this on the Asset view only when the exact property id is unknown and no catalog rule group covers the question — use exact name column ids for subsequent filters. Ask the user if it is unclear which of several similar properties they mean (e.g. current vs design value).",
    "For rules about **asset/equipment name** vs a literal string, call this on the **Asset** view from app settings first—pick the real name field and use extractor NAME where appropriate.",
    'Natural-language phrases are never valid property values — only identifiers from this response ("name" column). Pick only the ids you will put in return_properties (max 5 per Asset view query).',
  ].join("\n"),
  {
    space: { type: "string", description: "View space" },
    externalId: { type: "string", description: "View externalId" },
    version: { type: "string", description: "View version" },
  },
  ["space", "externalId", "version"]
);

export const createRuleGroupTool = createClientTool(
  "create_rule_group",
  [
    "Prepare preview to create a rule group (user must confirm). Optionally attach to a bundle by name. Set assignTarget to say where the group applies: all | all_asset_shapes | all_timeseries_shapes for every shape its rules run on, or specific with assignResourceExternalIds for only those assets / time series. The user sees and can change this in Applies to before creating.",
    "",
    "Bindings: propertyBinding.property must be the exact DMS identifier from get_view_properties or already listed in [Blueprint Context] for an identical use case.",
    'Relation rules (work orders, notifications, linked entities): set propertyBinding.property to a short camelCase base name (e.g. workOrders). Expression must use suffixed context keys: {property}_count, {property}_any, {property}_all, {property}_none, {property}_min, or {property}_max (e.g. workOrders_count > 0, workOrders_any == true). Set relationView + relationLinkProperty on the rule item. For ANY/ALL/NONE with a filter, set relationFilterCondition (e.g. status == "Overdue"). Multi-condition example: workOrders_count > 5 and workOrders_any == true.',
    'Complement / "if not" case: prefer `{property}_none == true` (no matching instances) over `{property}_any == false` — use the SAME relationFilterCondition on both branches — e.g. red = `activities_any == true` + filter `Status == "COMP"`; green = `activities_none == true` + same filter. Rule evaluation applies the filter first, then checks the aggregation result.',
    "For relationFilterCondition: call get_view_properties on the **relationView** (e.g. WorkOrder) and use the exact property id from the name column — casing matters (`Status` not `status`).",
    "When the user asks to compare **name** to a string (e.g. equals / not equal to 'test'), they mean the **linked asset's** name: use the **Asset** view from config, call get_view_properties for that view, and bind the name field—usually extractor **NAME**. Do **not** pick a property that only appears in the \"Verbatim bindings\" list from other rule groups (e.g. risk / likelihood / economic fields) unless the user asked for that metric.",
    "For **timeseries** numeric threshold / range / latest-reading rules (e.g. latest value, current reading, between X and Y): bind property **latest_value** with extractor **CURRENT_VALUE** on the Time Series view from config. Expression variables must use `latest_value` (e.g. `latest_value >= 20 && latest_value <= 100`). Do **not** use name, externalId, or other DMS metadata fields for sensor value comparisons — those are not datapoint readings.",
    "Rule group **name** (the `name` parameter): short title summarizing the *full* user intent (both branches if green/red), not one cherry-picked phrase.",
    "Each rule in `rules` must include a short `name` label (e.g. Priority 1, High risk) shown in the rules sidebar — distinct from the group title.",
  ].join("\n"),
  {
    name: {
      type: "string",
      description:
        'Concise group title reflecting the whole scenario (e.g. "Asset name vs test (red/green)"), not a single partial condition',
    },
    bundleName: {
      type: "string",
      description: "Optional existing bundle name to add this group into",
    },
    assignTarget: {
      type: "string",
      enum: ["all_asset_shapes", "all_timeseries_shapes", "all", "specific"],
      description:
        "Optional. Where the group applies. all / all_asset_shapes / all_timeseries_shapes: every shape of the kinds its rules run on. specific: only the resources in assignResourceExternalIds.",
    },
    assignResourceExternalIds: {
      type: "array",
      items: { type: "string" },
      description:
        "With assignTarget specific: externalIds of the assets or time series the group applies to (matched by externalId in any space).",
    },
    rules: {
      type: "array",
      description: "Ordered rules (first match wins)",
      items: {
        type: "object",
        properties: ruleItemProps,
        required: ["expression", "fill", "propertyBinding"],
      },
    },
  },
  ["name", "rules"]
);

export const getCommentThreadsTool = createClientTool(
  "get_comment_threads",
  [
    "Returns a list of open comment threads, optionally filtered by asset name. Each thread includes root + all replies in threadText.",
    "Returns up to 100 threads (newest first). Response includes totalCount, returnedCount, and truncated — state the count clearly when summarizing discussion for the user.",
  ].join(" "),
  {
    assetName: { type: "string", description: "Optional asset or label substring filter" },
  },
  []
);

/** Create-rule modal: minimal write + schema discovery (3 client tools; Atlas allows ~15 per session with server tools). */
export const BLUEPRINT_CREATE_RULE_TOOLS: ClientTool[] = [
  getViewPropertiesTool,
  createRuleGroupTool,
  getBlueprintContextTool,
];

/** Reports modal: one-shot generation per run. Use get_blueprint_report_data only for risk data. */
export const BLUEPRINT_REPORT_TOOLS: ClientTool[] = [
  getBlueprintReportDataTool,
  getCommentThreadsTool,
];
