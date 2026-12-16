import type { ShapeEvalRow } from "@/Blueprint/Blueprint/relation-eval-atom-merge";
import {
  blueprintCanvasShapeStats,
  handleGetBlueprintContext,
  handleGetRuleEvaluationSummary,
} from "@/Blueprint/agent/blueprintToolHandlers";
import type { AppSettings } from "@/Blueprint/service/app-settings.service";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import {
  type ShapeCommentResourceType,
  getShapeCommentResourceContext,
} from "@/Blueprint/utils/shapeCommentResourceLabel";
import type { CogniteOrnate } from "@/ornate";
import { flattenOrnateExport } from "@/ornate/ornate";

export const MAX_SUMMARIZED_SELECTED_SHAPES = 50;

export type BlueprintSummaryInput = {
  blueprintExternalId: string;
  blueprint: BlueprintDefinition | undefined;
  evaluation: ShapeEvalRow[] | undefined;
  appDmConfig: AppSettings;
  viewer: CogniteOrnate | null | undefined;
  selectedShapeIds: string[];
};

type SelectedShapeSummary = {
  name: string;
  kind: ShapeCommentResourceType;
  externalId?: string;
};

type BlueprintSummary = {
  blueprintExternalId: string;
  blueprintName: string;
  sheetCount: number;
  linkedAssetsCount: number;
  linkedTimeseriesCount: number;
  ruleStructure: unknown;
  ruleEvaluationSummary: unknown;
  selection: { count: number; shapes: SelectedShapeSummary[] };
};

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseToolJson(result: { ok: boolean; text: string }): unknown {
  if (!result.ok) return { error: result.text };
  try {
    return JSON.parse(result.text);
  } catch {
    return { raw: result.text };
  }
}

/** Per-shape id lists can run to thousands of ids the agent cannot use; keep the counts. */
function withoutShapeIds(evaluationSummary: unknown): unknown {
  if (!isRecord(evaluationSummary)) return evaluationSummary;
  const { byFill, unevaluatedShapeIds, ...rest } = evaluationSummary;
  const compactByFill = isRecord(byFill)
    ? Object.fromEntries(
        Object.entries(byFill).map(([fill, entry]) => {
          if (!isRecord(entry)) return [fill, entry];
          const { shapeIds: _shapeIds, ...counts } = entry;
          return [fill, counts];
        })
      )
    : byFill;
  return {
    ...rest,
    byFill: compactByFill,
    ...(Array.isArray(unevaluatedShapeIds)
      ? { unevaluatedShapeCount: unevaluatedShapeIds.length }
      : {}),
  };
}

function summarizeSelection(input: BlueprintSummaryInput): BlueprintSummary["selection"] {
  const ids = input.selectedShapeIds.filter(Boolean);
  const shapes = ids.slice(0, MAX_SUMMARIZED_SELECTED_SHAPES).map((shapeId) => {
    const { name, resourceType, externalId } = getShapeCommentResourceContext(
      shapeId,
      input.blueprint?.ornateShapes,
      input.viewer
    );
    return {
      name: name || "Unnamed shape",
      kind: resourceType,
      ...(externalId ? { externalId } : {}),
    };
  });
  return { count: ids.length, shapes };
}

export function buildBlueprintSummary(
  input: BlueprintSummaryInput
): BlueprintSummary | { error: string } {
  const { blueprint, evaluation, appDmConfig } = input;
  if (!blueprint) {
    return { error: "No blueprint is loaded yet." };
  }

  const stats = blueprintCanvasShapeStats(blueprint);
  const shapes = input.viewer?.export() ?? blueprint.ornateShapes ?? [];
  return {
    blueprintExternalId: input.blueprintExternalId,
    blueprintName: blueprint.name ?? "",
    sheetCount: flattenOrnateExport(shapes).filter((s) => s.attrs?.type === "FILE_URL").length,
    linkedAssetsCount: stats.withAsset,
    linkedTimeseriesCount: stats.withTimeseries,
    ruleStructure: parseToolJson(handleGetBlueprintContext(blueprint, evaluation, appDmConfig)),
    ruleEvaluationSummary: withoutShapeIds(
      parseToolJson(handleGetRuleEvaluationSummary(blueprint, evaluation))
    ),
    selection: summarizeSelection(input),
  };
}
