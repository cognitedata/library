import { isTimeSeriesChip } from "@/Blueprint/utils/annotation-targets";
import type { LatestTimeSeriesValue } from "@/utils/timeseries";
import { formatValue } from "@/utils/timeseries";
import type Konva from "konva";

export type LatestPipelineState = "idle" | "loading" | "success" | "error";

export function latestPipelineStateFromQuery(q: {
  isPending: boolean;
  isSuccess: boolean;
  isError: boolean;
}): LatestPipelineState {
  if (q.isPending) return "loading";
  if (q.isError) return "error";
  if (q.isSuccess) return "success";
  return "idle";
}

export const OVERLAY_ID_PREFIX = "ts-value-overlay-";
export const OVERLAY_FONT_FAMILY = "Inter, system-ui, sans-serif";
export const MIN_OVERLAY_FONT_SIZE = 5;
export const MAX_OVERLAY_FONT_SIZE = 11;

export type TsBinding = {
  shapeId: string;
  externalId: string;
  space?: string;
  unit?: string;
};

export function collectBindings(stage: Konva.Stage | undefined): TsBinding[] {
  if (!stage) return [];
  const out: TsBinding[] = [];
  stage.find(".drawing").forEach((node) => {
    const ext = node.attrs?.coreTimeseriesExternalId;
    if (!ext || typeof ext !== "string") return;
    const unit = node.attrs?.coreTimeseriesUnit;
    const space = node.attrs?.coreTimeseriesSpace;
    out.push({
      shapeId: node.id(),
      externalId: ext,
      space: typeof space === "string" && space ? space : undefined,
      unit: typeof unit === "string" ? unit : undefined,
    });
  });
  return out;
}

export function compactNumericLabel(value: number, unit = "", decimals = 1): string {
  const abs = Math.abs(value);
  let core: string;
  if (abs >= 1_000_000) {
    core = `${(value / 1_000_000).toFixed(decimals)}M`;
  } else if (abs >= 1_000) {
    core = `${(value / 1_000).toFixed(decimals)}k`;
  } else if (abs >= 100) {
    core = value.toFixed(0);
  } else if (abs >= 10) {
    core = value.toFixed(Math.min(decimals, 1));
  } else {
    core = value.toFixed(decimals);
  }
  return unit ? `${core} ${unit}` : core;
}

export function uniqueCandidates(candidates: string[]): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const candidate of candidates) {
    if (!candidate || seen.has(candidate)) continue;
    seen.add(candidate);
    out.push(candidate);
  }
  return out;
}

/** Progressive label variants: full precision first, then shorter forms for tight shapes. */
export function buildLabelCandidates(
  latest: Pick<LatestTimeSeriesValue, "value"> | null | undefined,
  unit?: string
): string[] {
  if (!latest) return ["—"];

  const normalizedUnit = unit?.trim() ?? "";

  if (typeof latest.value === "number") {
    return uniqueCandidates([
      formatValue(latest.value, 2, normalizedUnit),
      formatValue(latest.value, 1, normalizedUnit),
      formatValue(latest.value, 0, normalizedUnit),
      compactNumericLabel(latest.value, normalizedUnit, 1),
      compactNumericLabel(latest.value, normalizedUnit, 0),
      compactNumericLabel(latest.value, "", 1),
      compactNumericLabel(latest.value, "", 0),
    ]);
  }

  const value = String(latest.value);
  const withUnit = normalizedUnit ? ` ${normalizedUnit}` : "";
  const candidates: string[] = [`${value}${withUnit}`];
  if (withUnit) candidates.push(value);

  const truncateSteps = [12, 8, 7, 6, 4, 3, 2, 1];
  for (const len of truncateSteps) {
    if (len >= value.length) continue;
    const cut = value.slice(0, len);
    candidates.push(`${cut}${withUnit}`);
    if (withUnit) candidates.push(cut);
  }

  return uniqueCandidates(candidates);
}

export function measureTextWidth(textNode: Konva.Text, text: string, fontSize: number): number {
  textNode.setAttrs({
    text,
    fontSize,
    wrap: "none",
    fontFamily: OVERLAY_FONT_FAMILY,
    fontStyle: "bold",
  });
  return textNode.width();
}

export function fitLabelToWidth(
  textNode: Konva.Text,
  candidates: string[],
  maxWidth: number,
  maxFontSize: number,
  minFontSize: number
): { text: string; fontSize: number } {
  const maxFont = Math.floor(maxFontSize);
  for (const candidate of candidates) {
    for (let fontSize = maxFont; fontSize >= minFontSize; fontSize--) {
      if (measureTextWidth(textNode, candidate, fontSize) <= maxWidth) {
        return { text: candidate, fontSize };
      }
    }
  }
  return {
    text: candidates[candidates.length - 1] ?? "—",
    fontSize: minFontSize,
  };
}

export function countUniqueTimeseriesOnStage(stage: Konva.Stage | undefined): number {
  if (!stage) return 0;
  const seen = new Set<string>();
  stage.find(".drawing").forEach((node) => {
    if (!isTimeSeriesChip(node.attrs)) return;
    seen.add(String(node.attrs.coreTimeseriesExternalId));
  });
  return seen.size;
}
