/**
 * Types and parsing for LLM-selected supplementary time series on the RCA canvas.
 */

import { extractJsonFromLlmContent } from '@/services/rcaCanvasLayoutTypes';

export interface TimeSeriesSelectionRef {
  space: string;
  externalId: string;
  reason?: string;
}

export interface TimeSeriesSelectionPlan {
  selectedTimeSeries: TimeSeriesSelectionRef[];
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

function parseSelectionRef(value: unknown): TimeSeriesSelectionRef | null {
  if (!isRecord(value)) return null;
  const { space, externalId, reason } = value;
  if (typeof space !== 'string' || typeof externalId !== 'string') {
    return null;
  }
  if (!space.trim() || !externalId.trim()) return null;

  return {
    space: space.trim(),
    externalId: externalId.trim(),
    ...(typeof reason === 'string' && reason.trim()
      ? { reason: reason.trim() }
      : {}),
  };
}

export function parseTimeSeriesSelectionPlan(raw: unknown): TimeSeriesSelectionPlan {
  if (!isRecord(raw) || !Array.isArray(raw.selectedTimeSeries)) {
    throw new Error(
      'Time series selection must be an object with a selectedTimeSeries array',
    );
  }

  const selectedTimeSeries: TimeSeriesSelectionRef[] = [];
  for (const entry of raw.selectedTimeSeries) {
    const parsed = parseSelectionRef(entry);
    if (parsed) selectedTimeSeries.push(parsed);
  }

  return { selectedTimeSeries };
}

export { extractJsonFromLlmContent };
