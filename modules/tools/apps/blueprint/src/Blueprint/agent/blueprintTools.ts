import { getCustomerVocabulary } from "@/config/loadCustomerConfig";
import { type ClientTool, createClientTool } from "@/services/atlas-agent/agentTools";
import {
  blueprintReportEquipmentRiskHeadingLines,
  blueprintReportEquipmentRiskSectionLabels,
} from "./blueprintReportConfig";
import { buildVocabToolHint } from "./customerVocabulary";

const customerVocabulary = getCustomerVocabulary();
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

export const getRuleEvaluationSummaryTool = createClientTool(
  "get_rule_evaluation_summary",
  "Returns per-rule-group alerting vs other fill counts and fill-color breakdown for CURRENTLY ENABLED rule groups only. WARNING: disabled rule groups return no data here — use evaluate_rule_group instead. This tool is for a quick overview of enabled groups already evaluated on the blueprint. Do NOT use this to conclude that assets have no rule matches — it will always appear empty for disabled groups.",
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

export const queryCanvasAssetPropertiesTool = createClientTool(
  "query_canvas_asset_properties",
  [
    "Optional — live blueprint / unsaved stamps only. Use only for properties not covered by any rule group. For rule-bound values use evaluate_rule_group instead.",
    "Scopes to unique equipment assets on the live blueprint (deduped coreAssetExternalId; FILE_URL excluded). Pass properties[] from get_view_properties. TOON tabular response.",
    `Default limit ${10} rows (max 200). Use filterProperty + filterValue when filtering (exact property id from get_view_properties).`,
    "If totalCount > returnedCount, state both counts — the list may be truncated.",
  ].join(" "),
  {
    properties: {
      type: "array",
      items: { type: "string" },
      description:
        "DMS property identifiers to return (exact names from get_view_properties). space/externalId/name/description are always included.",
    },
    filterProperty: {
      type: "string",
      description: "Optional. Property id for an equals filter (same view as Asset config).",
    },
    filterValue: {
      type: "string",
      description: "Optional. Value for filterProperty (string or number as text).",
    },
    limit: {
      type: "number",
      description: `Max rows to return (default ${10}, max 200).`,
    },
  },
  ["properties"]
);

export const getCanvasScopedResourceIdsTool = createClientTool(
  "get_canvas_scoped_resource_ids",
  [
    "Returns full blueprint scope counts (no ID arrays): total tags, equipment tag rows (drawing + asset-linked, FILE_URL excluded), unique deduped equipment asset ids, and timeseries counts.",
    "Use for tag vs unique asset counts — not required before DMS equipment property queries.",
    "For rule-bound property values use evaluate_rule_group instead of server scope queries.",
  ].join(" "),
  {},
  []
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

export const createRuleBundleTool = createClientTool(
  "create_rule_bundle",
  "Prepare preview to create a rule bundle and optionally attach existing groups by name.",
  {
    name: { type: "string" },
    description: { type: "string" },
    bulkApply: {
      type: "boolean",
      description: "When true, disabling bundle disables all member groups",
    },
    ruleGroupNames: {
      type: "array",
      items: { type: "string" },
      description: "Existing blueprint rule group names to include",
    },
  },
  ["name"]
);

export const assignRuleGroupToShapesTool = createClientTool(
  "assign_rule_group_to_shapes",
  "Prepare preview to set where a rule group applies: every shape its rules run on (all, all_asset_shapes, all_timeseries_shapes), or only specific assets / time series (specific, with resourceExternalIds). This replaces the group's previous scope.",
  {
    ruleGroupName: { type: "string" },
    target: {
      type: "string",
      enum: ["all_asset_shapes", "all_timeseries_shapes", "all", "specific"],
    },
    resourceExternalIds: {
      type: "array",
      items: { type: "string" },
      description:
        "With target specific: externalIds of the assets or time series the group applies to (matched by externalId in any space).",
    },
  },
  ["ruleGroupName", "target"]
);

export const toggleRuleGroupTool = createClientTool(
  "toggle_rule_group",
  "Prepare preview to enable or disable a rule group on this blueprint.",
  {
    ruleGroupName: { type: "string" },
    enabled: { type: "boolean" },
  },
  ["ruleGroupName", "enabled"]
);

export const toggleRuleBundleTool = createClientTool(
  "toggle_rule_bundle",
  "Prepare preview to enable or disable a rule bundle on this blueprint.",
  {
    bundleName: { type: "string" },
    enabled: { type: "boolean" },
  },
  ["bundleName", "enabled"]
);

export const unlinkRuleGroupTool = createClientTool(
  "unlink_rule_group",
  "Prepare preview to remove a rule group from this blueprint only. The group, its rules, and bindings remain in DMS and can be imported into other blueprints. There is no permanent delete via this agent.",
  {
    ruleGroupName: { type: "string" },
  },
  ["ruleGroupName"]
);

export const getCanvasAssetGroupsTool = createClientTool(
  "get_canvas_asset_groups",
  [
    "ALWAYS call this tool when the user asks about parallel trains, parallel equipment, similar equipment pairs, or wants to compare assets side-by-side. Returns a list of asset groups by naming pattern (stripping trailing suffix: E-803A/B/C → group 'E-803') or spatial proximity.",
    "Each group includes per-asset externalId (pass to evaluate_rule_group assetExternalIds), alertingFill (red/orange blueprint fill; ENABLED groups only), related nearby TS tags, divergent:true when members differ, and assignedRuleGroupNames. For property/rule comparisons you MUST call evaluate_rule_group for each relevant group name — not alertingFill/statusNote alone.",
    "Returns up to 500 groups. Response includes totalCount, returnedCount, and truncated — use these when stating how many groups or assets were found.",
    "Use statusNote and matchedRule when describing individual assets. Do NOT infer parallel trains from rule group names in the preamble.",
  ].join(" "),
  {
    pattern: { type: "string", description: "Optional filter substring for asset names" },
    groupBy: {
      type: "string",
      enum: ["name_prefix", "spatial"],
      description: "name_prefix (default) or spatial (80px proximity)",
    },
  },
  []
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

export const updateRuleTool = createClientTool(
  "update_rule",
  "Prepare preview to patch one rule in a group by zero-based index (expression / fill / text only). If the new expression references a variable not already bound on that rule and not listed verbatim under [Blueprint Context], call get_view_properties first for the correct view and confirm the exact property identifier with the user before previewing.",
  {
    ruleGroupName: { type: "string" },
    ruleIndex: { type: "number", description: "0-based index in the group rules array" },
    expression: { type: "string" },
    fill: { type: "string" },
    text: { type: "string" },
  },
  ["ruleGroupName", "ruleIndex"]
);

export const evaluateRuleGroupTool = createClientTool(
  "evaluate_rule_group",
  `SINGLE-GROUP ONLY: Do not use for multi-condition questions — when the user's question references more than one rule group condition (e.g. "equipment with X = a AND Y = b"), use query_rule_group_intersection instead.

Evaluates a rule group's expressions against live DMS + CDF data for all assigned tags. Works for BOTH enabled and disabled groups.

SCALAR groups: evaluates property/time-series expressions. matches include resolvedValues (e.g. {corrosionRate: 7.1}).

RELATION groups (work orders, notifications, linked entities): supported — routes to reverse-direct relation fetch. Response includes isRelationGroup: true. matches[].externalId is the blueprint asset coreAssetExternalId (e.g. Asset Information-*), NOT linked DMS instance ids (e.g. MX-WO-*). Each match may include relationCount (filtered linked-instance count). Use matches[].externalId for asset source tiles and blueprint navigation. For multi-group risk reports prefer get_blueprint_report_data; use this tool when the user asks which equipment matches one relation rule group.

TOP-N QUESTIONS (SCALAR ONLY, MANDATORY): When the user asks for top/bottom/highest/lowest N by any scalar property value, you MUST pass topN=N and sortByResolvedValueField=<resolvedValues key>. NEVER receive a full result set and rank mentally — matches are sorted alphabetically by name, not by value. The response sortedByResolvedValueField may differ from your input when the server fuzzy-matches a similar key (e.g. corrosionRate → corrosionRateMpy). After topN, pass matches[].externalId as assetExternalIds on every follow-up evaluate_rule_group in the same turn.

USE THIS TOOL for single-group evaluation (scalar or relation), risk comparisons, and parallel train comparisons. Do NOT use get_rule_evaluation_summary as a substitute — it only reflects enabled groups. Typical workflow: (1) get_canvas_asset_groups to find assets, OR pass assetNames from the user's question, (2) pick exact ruleGroupName from preamble Rule group catalog, (3) call this tool once per group — parallel calls OK.

For assets named in the user's question, pass assetNames directly — do NOT resolve names via other tools first. The handler resolves names to blueprint tags server-side. matches[].externalId is the blueprint asset id for navigation and scoping (assetExternalIds on follow-up calls).

Returns per tag: name, externalId, matchedRule (the rule name that fired, e.g. "Critical", "CR > 5"), resolvedValues for scalar groups; relation groups also return relationCount when applicable.

IMPORTANT: ruleGroupName must be an exact catalog name (e.g. "Likelihood of Failure" is a group; "Likelihood A" may be a rule label inside it). Do NOT call query_blueprint listviews/getviewschema/searchinstances for name lookup. For multi-group comparisons, call this tool once per catalog name.

THRESHOLD FILTERING: Use resolvedValues to apply finer conditions WITHIN this single group's results (e.g. group fires at CR > 0 but user wants CR > 5). Treat resolvedValues entries as numbers when comparing. Do NOT use resolvedValues from this call to substitute for evaluating another rule group.

Format normalization (RC1 vs "1") is handled in the server when expressionMatchCount is 0; check normalizedMatchCount — non-zero means format normalization recovered matches.

If the tool returns an error containing "still initializing", call it again immediately — the blueprint was not yet ready on the first attempt.

After get_canvas_asset_groups, pass assets[].externalId as assetExternalIds when evaluating a specific group — do NOT run full-blueprint eval when you have a known asset list.

For top-N questions: pass topN and sortByResolvedValueField — server sorts numerically (descending) and returns only the top N rows. Check sortedByResolvedValueField in the response for the actual key used.

Returns all matched shapes in a single call. Response includes totalCount, returnedCount, and truncated. If truncated=true (extremely rare — requires >2000 matches), tell the user to narrow the filter. Do NOT call again with an offset.

${buildVocabToolHint(customerVocabulary)}`,
  {
    ruleGroupName: {
      type: "string",
      description: "Exact rule group name from preamble Rule group catalog",
    },
    assetExternalIds: {
      type: "array",
      items: { type: "string" },
      description:
        "Optional. Scope evaluation to these asset/TS externalIds only. From get_canvas_asset_groups (assets[].externalId) or from a prior topN evaluate_rule_group (matches[].externalId). Required on follow-up evals in the same turn after topN.",
    },
    assetNames: {
      type: "array",
      items: { type: "string" },
      description:
        "Optional. Scope to blueprint tags whose coreAssetName matches these names (exact match). If user wrote 'label (CANONICAL)', use the canonical form in parentheses. Server resolves to externalIds — do not pass stale externalIds from session history.",
    },
    topN: {
      type: "number",
      description:
        "Required for top/bottom/highest/lowest N questions. Return only the top N matches after sortByResolvedValueField (descending). Always combine with sortByResolvedValueField.",
    },
    sortByResolvedValueField: {
      type: "string",
      description:
        "Required for top-N questions. Sort matches by this resolvedValues field (numeric, descending) before topN. May fuzzy-match to a similar key — check sortedByResolvedValueField in the response for the actual key used.",
    },
  },
  ["ruleGroupName"]
);

export const queryRuleGroupIntersectionTool = createClientTool(
  "query_rule_group_intersection",
  `ONLY use with 2 or more conditions. For a single rule group, use evaluate_rule_group instead.

Use when the user's question involves multiple conditions across different SCALAR rule groups (e.g. "equipment with Operating Temperature > 300F AND Operating Pressure > 500 psig"). This tool evaluates each group, finds the intersection by equipment externalId, applies your filters server-side, and returns ONLY tags that match ALL conditions. Do NOT pass relation rule groups here — they produce relationCount, not resolved scalar values. Never manually filter or re-rank the results.

Use exact group names from the preamble Rule group catalog.

THRESHOLD FILTERING (e.g. "temperature > 300F", "pressure > 1500 psig"):
Pass resolvedValueFilter in conditions[]. Specify propertyKey and comparison operator:
  conditions: [{
    ruleGroupName: "Operating Pressure",
    resolvedValueFilter: { propertyKey: "operatingPressure", gt: 500 }
  }]
Operators supported: gt, gte, lt, lte (no equals). Report the result count directly.

CATEGORICAL FILTERING (e.g. "Risk = 2", "Likelihood = A"):
Use ruleNameFilter to match tags where the NAMED rule fired:
  conditions: [{ ruleGroupName: "Safety Risk Current", ruleNameFilter: "2" }]
The exact rule name is in availableRuleNames from a prior evaluate_rule_group call.

INTERSECTION ONLY (no filters):
Omit resolvedValueFilter and ruleNameFilter to get all shapes present in all groups.

Result structure: matchedShapes (already filtered), matchCount, summary (expressions[], rawIntersectionCount, totalIntersection), groupBreakdown (diagnostics). Each matchedShape includes name, externalId, resolvedValues per group.

DIAGNOSING FAILURES:
- If warning is present on a group: property bindings not resolving — do NOT retry. Suggest a combined rule group if one exists.
- If a group returns 0 matches and shapesWithData > 0: rule conditions exist but no shapes met them — expected, not an error.`,
  {
    conditions: {
      type: "array",
      description: "One entry per rule group condition",
      items: {
        type: "object",
        properties: {
          ruleGroupName: {
            type: "string",
            description: "Exact rule group name from preamble Rule group catalog",
          },
          ruleNameFilter: {
            type: "string",
            description:
              "For categorical rules: filter to tags where the NAMED rule fired (case-insensitive). Use for 'Risk = 2', 'Likelihood = A', 'Criticality = High'.",
          },
          resolvedValueFilter: {
            type: "object",
            description:
              "For threshold rules: filter by resolved numeric value. Format: {propertyKey: string, gt?: number, gte?: number, lt?: number, lte?: number}. Example: {propertyKey: 'operatingPressure', gt: 500}.",
            properties: {
              propertyKey: {
                type: "string",
                description:
                  "Binding property name (from get_view_properties or prior evaluate_rule_group).",
              },
              gt: { type: "number", description: "Greater than" },
              gte: { type: "number", description: "Greater than or equal" },
              lt: { type: "number", description: "Less than" },
              lte: { type: "number", description: "Less than or equal" },
            },
          },
        },
        required: ["ruleGroupName"],
      },
    },
  },
  ["conditions"]
);

export const getTimeseriesValuesTool = createClientTool(
  "get_timeseries_values",
  [
    "## MODE A — Current Values (default)",
    "When called WITHOUT lookbackHours: returns the latest datapoint per TS tag.",
    "Set includePrevious: true to also fetch the immediately-preceding datapoint and compute delta (current minus previous).",
    "Use for: 'what is the current reading', 'compare last two readings', 'which tags changed the most'.",
    "",
    "## MODE B — Historical Exceedances (set lookbackHours)",
    "When called WITH lookbackHours: fetches up to datapointLimit raw datapoints over that window and evaluates EACH point against the rule group thresholds assigned to each TS tag.",
    "Returns per tag: totalDatapoints checked, exceedanceCount, and an exceedances list with: timestamp (ISO 8601), value, ruleName, ruleExpression (the exact limit that fired), and rule metadata (basis, reference, remediation — relay these fields directly to explain how to address the exceedance).",
    "Use for: 'how many exceedances in the last N months', 'any operating limit violations', 'when did pressure exceed its limit', 'show violations over time'.",
    "IMPORTANT in Mode B: datapointLimit caps raw points per TS (default 500, max 1000). For ~6 months of hourly data use datapointLimit: 1000.",
    "IMPORTANT in Mode B: if ruleGroupName is omitted, rule groups are auto-detected from the blueprint's tag assignments — no separate lookup needed.",
    "IMPORTANT in Mode B: TS tags with no assigned rule groups are returned with exceedanceCount: 0 and noRuleGroups: true — tell the user no rules are assigned rather than claiming no violations occurred.",
    "Mode B discovery OR summary table ('any violations', 'table with count/limit/last value/basis'): summaryOnly=true, violationsOnly=true. Detail ('all timestamps', 'every violation time on tag X'): summaryOnly=false. summaryOnly=true provides count, first/last value, basis, and ruleExpression — sufficient for summary tables.",
    "Mode B result includes totalItemsWithExceedances — verify your response covers every item with exceedanceCount > 0.",
    "",
    "IMPORTANT: nameFilter is a raw text match on the tag externalId or display name — NOT a semantic search. Plant tag IDs use ISA-5.1 suffixes (e.g. '.OP' = Operating Pressure, '.TI' = Temperature, '.FI' = Flow). Use the suffix directly (nameFilter: '.OP') rather than a human-readable term. If unsure of the suffix, omit nameFilter and filter the full result set yourself.",
    "If nameFilter returns 0 items, call again without nameFilter.",
    "Mode A returns a list of items with totalCount, returnedCount, and truncated (default limit 100, max 200). Use these fields when telling the user how many tags were returned vs how many exist on the blueprint.",
    "",
    `${buildVocabToolHint(customerVocabulary)}`,
  ].join("\n"),
  {
    nameFilter: {
      type: "string",
      description:
        "Case-insensitive substring on tag externalId or display name. Use ISA-5.1 suffixes (e.g. '.OP' for operating pressure, '.TI' for temperature). If 0 results, retry without this filter.",
    },
    limit: {
      type: "number",
      description: "Mode A only. Max TS items to return (1–200, default 100).",
    },
    includePrevious: {
      type: "boolean",
      description:
        "Mode A only. If true, fetch the immediately-preceding datapoint and compute delta (current minus previous).",
    },
    lookbackHours: {
      type: "number",
      description:
        "Mode B trigger. Hours to look back from now. Setting this switches the tool to historical exceedance mode. IMPORTANT: derive this value only from the user's stated time range in the current message (e.g. '2 weeks' → 336, '6 months' → 4380, '1 year' → 8760). Do NOT infer it from earlier conversation turns. If the user has not stated a time range in this message, ask them before calling in Mode B.",
    },
    datapointLimit: {
      type: "number",
      description:
        "Mode B only. Max raw datapoints per TS (1–1000, default 500). Use 1000 for windows longer than a month.",
    },
    ruleGroupName: {
      type: "string",
      description:
        "Mode B only. If provided, only rules from this named rule group are evaluated. If omitted, all rule groups assigned to each TS tag are used automatically.",
    },
    summaryOnly: {
      type: "boolean",
      description:
        "Mode B only. When true, omit per-point exceedances[] — return exceedanceCount plus firstExceedance/lastExceedance per tag. Use for discovery and summary-table questions. Default false only when user asks for every violation timestamp.",
    },
    violationsOnly: {
      type: "boolean",
      description:
        "Mode B only. When true, return only tags with exceedanceCount > 0. Combine with summaryOnly for operating-limit discovery questions.",
    },
  },
  []
);

/** Create-rule modal: minimal write + schema discovery (6 client tools; Atlas allows ~15 per session with server tools). */
export const BLUEPRINT_CREATE_RULE_TOOLS: ClientTool[] = [
  getViewPropertiesTool,
  createRuleGroupTool,
  createRuleBundleTool,
  assignRuleGroupToShapesTool,
  updateRuleTool,
  getBlueprintContextTool,
];

/** Reports modal: one-shot generation per run. Use get_blueprint_report_data only for risk data. */
export const BLUEPRINT_REPORT_TOOLS: ClientTool[] = [
  getBlueprintReportDataTool,
  getCommentThreadsTool,
];
