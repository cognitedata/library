import type { ShapeEvalRow } from "@/Blueprint/Blueprint/relation-eval-atom-merge";
import {
  blueprintCanvasShapeStats,
  getBlueprintContextData,
  getRuleEvaluationSummary,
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
  const { blueprint, evaluation } = input;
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
    ruleStructure: getBlueprintContextData(blueprint, evaluation),
    ruleEvaluationSummary: getRuleEvaluationSummary(blueprint, evaluation),
    selection: summarizeSelection(input),
  };
}
