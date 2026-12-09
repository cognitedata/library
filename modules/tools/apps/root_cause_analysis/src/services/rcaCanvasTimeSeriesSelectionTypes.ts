/**
 * Types and parsing for LLM-selected supplementary time series on the RCA canvas.
 */

import { z } from "zod";
import {
	lenientArray,
	nonEmptyTrimmedString,
	optionalTrimmedString,
} from "@/services/rcaCanvasLayoutTypes";

interface TimeSeriesSelectionRef {
	space: string;
	externalId: string;
	reason?: string;
}

export interface TimeSeriesSelectionPlan {
	selectedTimeSeries: TimeSeriesSelectionRef[];
}

const selectionRefSchema = z
	.object({
		space: nonEmptyTrimmedString,
		externalId: nonEmptyTrimmedString,
		reason: optionalTrimmedString,
	})
	.transform(({ space, externalId, reason }) => ({
		space,
		externalId,
		...(reason ? { reason } : {}),
	}));

const selectionPlanSchema = z.object({
	selectedTimeSeries: lenientArray(selectionRefSchema),
});

export function parseTimeSeriesSelectionPlan(
	raw: unknown
): TimeSeriesSelectionPlan {
	const result = selectionPlanSchema.safeParse(raw);
	if (!result.success) {
		throw new Error(
			"Time series selection must be an object with a selectedTimeSeries array"
		);
	}
	return result.data;
}
