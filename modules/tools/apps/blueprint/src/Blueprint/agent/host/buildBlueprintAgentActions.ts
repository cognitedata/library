import { buildVocabToolHint } from "@/Blueprint/agent/customerVocabulary";
import {
  type AgentActionResult,
  errorResult,
  isAbortError,
  textResult,
  throwIfActionAborted,
  toolExecutionToAgentResult,
} from "@/Blueprint/agent/host/agentActionResult";
import { navigateToBlueprintShape } from "@/Blueprint/agent/host/navigateToBlueprintShape";
import { getCustomerVocabulary } from "@/config/loadCustomerConfig";
import type { CogniteOrnate } from "@/ornate";
import type { ToolExecutionResult } from "@/services/atlas-agent/toolHandlers";
import {
  type CustomAppAgentRuntimeContext,
  createAgentAction,
  type createAgentServer,
} from "@cognite/app-sdk";
import { z } from "zod";

type BlueprintAgentAction = Parameters<typeof createAgentServer>[0]["actions"][number];

export type BuildBlueprintAgentActionsDeps = {
  dispatchClientTool: (
    toolName: string,
    args: Record<string, unknown>
  ) => Promise<ToolExecutionResult | null>;
  getOrnateViewer: () => CogniteOrnate | null | undefined;
  requestSaveReport: (report: { title: string; markdown: string }) => void;
};

const VOCABULARY_HINT = buildVocabToolHint(getCustomerVocabulary());

function withVocabularyHint(...lines: string[]): string {
  return [...lines, VOCABULARY_HINT].filter(Boolean).join("\n");
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

async function runClientTool(
  deps: BuildBlueprintAgentActionsDeps,
  toolName: string,
  args: Record<string, unknown>,
  context: CustomAppAgentRuntimeContext | undefined
): Promise<AgentActionResult> {
  await throwIfActionAborted(context);
  let result: ToolExecutionResult | null;
  try {
    result = await deps.dispatchClientTool(toolName, args);
  } catch (error) {
    if (isAbortError(error)) throw error;
    return errorResult(errorMessage(error));
  }
  await throwIfActionAborted(context);
  return result
    ? toolExecutionToAgentResult(result)
    : errorResult("This action is not available on the open blueprint.");
}

/** Argument errors go back to the agent as text so it can correct the call. */
function withReadableArgumentErrors(action: BlueprintAgentAction): BlueprintAgentAction {
  return {
    ...action,
    invoke: async (args, context) => {
      try {
        return await action.invoke(args, context);
      } catch (error) {
        if (error instanceof z.ZodError) {
          return errorResult(`Invalid arguments for ${action.name}.\n${z.prettifyError(error)}`);
        }
        throw error;
      }
    },
  };
}

function clientToolAction(
  deps: BuildBlueprintAgentActionsDeps,
  spec: { name: string; toolName: string; description: string; parameters: z.ZodObject }
): BlueprintAgentAction {
  return withReadableArgumentErrors(
    createAgentAction({
      // Agent runtimes accept only letters, digits, "_" and "-" in action names.
      name: spec.name,
      description: spec.description,
      parameters: spec.parameters,
      handler: (args, _dependencies, context) => runClientTool(deps, spec.toolName, args, context),
    })
  );
}

const ruleGroupNameSchema = z
  .string()
  .describe("Exact rule group name from the blueprint summary resource");

const timeseriesValuesParameters = z.object({
  nameFilter: z
    .string()
    .describe(
      "Case-insensitive substring on tag externalId or display name. Use ISA-5.1 suffixes (e.g. '.OP' for operating pressure, '.TI' for temperature). If 0 results, retry without this filter."
    )
    .optional(),
  limit: z
    .number()
    .describe("Mode A only. Max time series tags to return (1–200, default 100).")
    .optional(),
  includePrevious: z
    .boolean()
    .describe(
      "Mode A only. If true, fetch the immediately-preceding datapoint and compute delta (current minus previous)."
    )
    .optional(),
  lookbackHours: z
    .number()
    .describe(
      "Mode B trigger. Hours to look back from now. Derive it only from the time range the user stated in the current message (e.g. '2 weeks' → 336, '6 months' → 4380, '1 year' → 8760), never from earlier turns. If the user has not stated a time range, ask before calling in Mode B."
    )
    .optional(),
  datapointLimit: z
    .number()
    .describe(
      "Mode B only. Max raw datapoints per time series (1–1000, default 500). Use 1000 for windows longer than a month."
    )
    .optional(),
  ruleGroupName: z
    .string()
    .describe(
      "Mode B only. If provided, only rules from this rule group are evaluated. If omitted, all rule groups assigned to each tag are used."
    )
    .optional(),
  summaryOnly: z
    .boolean()
    .describe(
      "Mode B only. When true, omit per-point exceedances[] and return exceedanceCount plus firstExceedance/lastExceedance per tag. Use for discovery and summary tables; use false only when the user asks for every violation timestamp."
    )
    .optional(),
  violationsOnly: z
    .boolean()
    .describe(
      "Mode B only. When true, return only tags with exceedanceCount > 0. Combine with summaryOnly for operating-limit discovery questions."
    )
    .optional(),
});

const assetGroupsParameters = z.object({
  pattern: z.string().describe("Optional filter substring for asset names").optional(),
  groupBy: z
    .enum(["name_prefix", "spatial"])
    .describe("name_prefix (default) or spatial (80px proximity)")
    .optional(),
});

const evaluateRuleGroupParameters = z.object({
  ruleGroupName: ruleGroupNameSchema,
  assetExternalIds: z
    .array(z.string())
    .describe(
      "Optional. Scope evaluation to these asset or time series externalIds: assets[].externalId from get_blueprint_asset_groups or matches[].externalId from a prior topN evaluate_rule_group. Required on follow-up evaluations in the same turn after topN."
    )
    .optional(),
  assetNames: z
    .array(z.string())
    .describe(
      "Optional. Scope to blueprint tags whose asset name matches these names exactly. If the user wrote 'label (CANONICAL)', use the canonical form in parentheses. The app resolves names to externalIds, so do not reuse externalIds from earlier in the conversation."
    )
    .optional(),
  topN: z
    .number()
    .describe(
      "Required for top/bottom/highest/lowest N questions. Return only the top N matches after sortByResolvedValueField (descending). Always combine with sortByResolvedValueField."
    )
    .optional(),
  sortByResolvedValueField: z
    .string()
    .describe(
      "Required for top-N questions. Sort matches by this resolvedValues field (numeric, descending) before topN. May fuzzy-match a similar key; check sortedByResolvedValueField in the response for the key used."
    )
    .optional(),
});

const intersectionParameters = z.object({
  conditions: z
    .array(
      z.object({
        ruleGroupName: ruleGroupNameSchema,
        ruleNameFilter: z
          .string()
          .describe(
            "For categorical rules: keep tags where the NAMED rule fired (case-insensitive). Use for 'Risk = 2', 'Likelihood = A', 'Criticality = High'."
          )
          .optional(),
        resolvedValueFilter: z
          .object({
            propertyKey: z
              .string()
              .describe("resolvedValues key from a prior evaluate_rule_group call")
              .optional(),
            gt: z.number().describe("Greater than").optional(),
            gte: z.number().describe("Greater than or equal").optional(),
            lt: z.number().describe("Less than").optional(),
            lte: z.number().describe("Less than or equal").optional(),
          })
          .describe(
            "For threshold rules: filter by resolved numeric value, e.g. {propertyKey: 'operatingPressure', gt: 500}."
          )
          .optional(),
      })
    )
    .describe("One entry per rule group condition"),
});

const commentThreadsParameters = z.object({
  assetName: z.string().describe("Optional asset or label substring filter").optional(),
});

const showOnBlueprintParameters = z.object({
  externalId: z
    .string()
    .trim()
    .min(1)
    .describe(
      "Asset or time series externalId (e.g. matches[].externalId from evaluate_rule_group), or its name such as a tag"
    ),
  kind: z
    .enum(["asset", "timeseries"])
    .describe("Only match asset links or only time series links; omit to match either")
    .optional(),
});

const saveAsReportParameters = z.object({
  title: z.string().trim().min(1).describe("Report name shown in the dialog; the user can edit it"),
  markdown: z.string().min(1).describe("Report body in Markdown"),
});

export function buildBlueprintAgentActions(
  deps: BuildBlueprintAgentActionsDeps
): BlueprintAgentAction[] {
  return [
    clientToolAction(deps, {
      name: "get_timeseries_values",
      toolName: "get_timeseries_values",
      description: withVocabularyHint(
        "Read time series values for the tags on the open blueprint.",
        "Mode A (no lookbackHours): the latest datapoint per time series tag; includePrevious adds the previous datapoint and the delta. Use for current readings and for which tags changed the most.",
        "Mode B (lookbackHours set): checks up to datapointLimit raw datapoints per tag in that window against the rule groups assigned to the tag and returns exceedances with timestamp, value, ruleName, ruleExpression and rule metadata (basis, reference, remediation). Tags without rule groups return noRuleGroups: true; say that no rules are assigned instead of claiming there were no violations. Check totalItemsWithExceedances.",
        "nameFilter is a plain text match on the tag externalId or name, not a semantic search. If it returns 0 items, call again without it.",
        "Results include totalCount, returnedCount and truncated; use them when stating counts."
      ),
      parameters: timeseriesValuesParameters,
    }),
    clientToolAction(deps, {
      name: "get_blueprint_asset_groups",
      toolName: "get_canvas_asset_groups",
      description: [
        "List groups of similar equipment on the open blueprint: parallel trains by name pattern (E-803A/B/C → group 'E-803') or spatial clusters. Call it when the user asks about parallel trains, similar equipment pairs or side-by-side comparisons.",
        "Each group lists its assets with externalId (pass to evaluate_rule_group assetExternalIds), alertingFill (red/orange highlight from enabled rule groups only), nearby time series tags, divergent: true when members differ, statusNote, matchedRule and assignedRuleGroupNames. For property or rule comparisons call evaluate_rule_group for each relevant rule group; alertingFill and statusNote alone are not enough.",
        "Returns up to 500 groups with totalCount, returnedCount and truncated.",
      ].join("\n"),
      parameters: assetGroupsParameters,
    }),
    clientToolAction(deps, {
      name: "evaluate_rule_group",
      toolName: "evaluate_rule_group",
      description: withVocabularyHint(
        "Evaluate ONE rule group against live data for its tags on the open blueprint; works for enabled and disabled groups. For questions that combine conditions from several rule groups use query_rule_group_intersection.",
        "Scalar groups return matches with name, externalId, matchedRule and resolvedValues (numbers; use them for finer thresholds within this group only). Relation groups (work orders, notifications, linked records) return isRelationGroup: true and relationCount per match; matches[].externalId is the asset on the blueprint.",
        "Top/bottom N by a value: you MUST pass topN and sortByResolvedValueField, because matches are otherwise sorted by name. After a topN call, pass matches[].externalId as assetExternalIds on every follow-up evaluate_rule_group in the same turn.",
        "For assets the user names, pass assetNames directly; the app resolves them.",
        'If the result says it is "still initializing", call again in a moment.',
        "Results include totalCount, returnedCount and truncated (only past 2000 matches; then ask the user to narrow the scope)."
      ),
      parameters: evaluateRuleGroupParameters,
    }),
    clientToolAction(deps, {
      name: "query_rule_group_intersection",
      toolName: "query_rule_group_intersection",
      description: [
        "Find equipment on the open blueprint that matches ALL of two or more conditions from different scalar rule groups. For a single rule group use evaluate_rule_group; do not pass relation rule groups.",
        "Use resolvedValueFilter for thresholds (gt, gte, lt, lte; no equals) and ruleNameFilter for categorical rules (the rule name that fired, as listed in availableRuleNames from evaluate_rule_group). Omit both for a plain intersection.",
        "Returns matchedShapes (already filtered; do not filter or re-rank them yourself), matchCount, summary and groupBreakdown. A group with a warning has bindings that do not resolve: do not retry. A group with 0 matches but shapesWithData > 0 simply had no matches.",
      ].join("\n"),
      parameters: intersectionParameters,
    }),
    clientToolAction(deps, {
      name: "get_comment_threads",
      toolName: "get_comment_threads",
      description:
        "List open comment threads on the open blueprint, newest first, optionally filtered by asset name. Each thread has its resource label, threadText (root comment plus replies), replyCount and rootCreatedAt. Returns up to 100 threads with totalCount, returnedCount and truncated; state the count when summarizing.",
      parameters: commentThreadsParameters,
    }),
    withReadableArgumentErrors(
      createAgentAction({
        name: "show_on_blueprint",
        description:
          "Select and zoom to the shape on the open blueprint that is linked to an asset or time series externalId. Use it when the user asks where equipment or a tag is on the blueprint.",
        parameters: showOnBlueprintParameters,
        handler: async ({ externalId, kind }, _dependencies, context) => {
          await throwIfActionAborted(context);
          const viewer = deps.getOrnateViewer();
          if (!viewer) {
            return errorResult("The blueprint is still loading. Try again in a moment.");
          }
          const shown = navigateToBlueprintShape(viewer, externalId, kind ?? "any");
          return shown
            ? textResult(`Selected and zoomed to the shape linked to "${externalId}".`)
            : textResult(`No shape on the open blueprint is linked to "${externalId}".`);
        },
      })
    ),
    withReadableArgumentErrors(
      createAgentAction({
        name: "save_as_report",
        description:
          "Open the app's Save report dialog prefilled with a report name and Markdown body. Nothing is saved until the user clicks Save in the dialog, so tell the user to review and save it.",
        parameters: saveAsReportParameters,
        handler: async ({ title, markdown }, _dependencies, context) => {
          await throwIfActionAborted(context);
          deps.requestSaveReport({ title, markdown });
          return textResult(
            "Opened the Save report dialog. The report is saved only when the user clicks Save."
          );
        },
      })
    ),
  ];
}
