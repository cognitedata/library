/**
 * Types and parsing for LLM-generated RCA canvas layout plans.
 */

import { z } from "zod";
import { getCanvasConfig } from "@/canvas-builder/config";
import { defaultFdmCardProperties } from "@/canvas-builder/constants";
import type { CanvasItem } from "@/canvas-builder/types";
import type { ViewRef } from "@/services/views";

export const CANVAS_ITEM_TYPE = "fdmInstance" as const;
export const CANVAS_ANNOTATION_CONTAINER = "CanvasAnnotation" as const;

export function fdmInstanceItem(
	view: ViewRef,
	ref: { space: string; externalId: string },
	label?: string,
	extra?: Partial<CanvasItem>
): CanvasItem {
	return {
		type: CANVAS_ITEM_TYPE,
		containerId: getCanvasConfig().canvasInstanceContainerId,
		instanceExternalId: ref.externalId,
		instanceSpace: ref.space,
		viewExternalId: view.externalId,
		viewSpace: view.space,
		viewVersion: view.version,
		label,
		properties: defaultFdmCardProperties(),
		...extra,
	};
}

export type CanvasFdmResourceType =
	| "timeseries"
	| "file"
	| "workorder"
	| "asset";

interface RcaCanvasLayoutFdmRef {
	resourceType: CanvasFdmResourceType;
	space: string;
	externalId: string;
	label?: string;
}

/** One step in a 5-why chain. */
interface RcaCanvasLayoutStep {
	stepNumber: number;
	question: string;
	answer: string;
	fdmRefs: RcaCanvasLayoutFdmRef[];
	textOnlyEvidence?: string[];
	missingData?: string[];
}

/** A single RCA pathway (one canvas column). */
interface RcaCanvasLayoutRca {
	groupNumber: number;
	title: string;
	rootCauseStatement?: string;
	stickyNote?: { text: string };
	steps: RcaCanvasLayoutStep[];
}

export interface RcaCanvasLayoutPlan {
	rcas: RcaCanvasLayoutRca[];
	warnings?: string[];
}

export function lenientArray<T>(schema: z.ZodType<T>): z.ZodType<T[]> {
	return z.array(z.unknown()).transform((entries) => {
		const parsed: T[] = [];
		for (const entry of entries) {
			const result = schema.safeParse(entry);
			if (result.success) parsed.push(result.data);
		}
		return parsed;
	});
}

export const nonEmptyTrimmedString = z.string().trim().min(1);

export const optionalTrimmedString = z
	.unknown()
	.optional()
	.transform((val) => {
		if (typeof val !== "string") return undefined;
		const trimmed = val.trim();
		return trimmed.length > 0 ? trimmed : undefined;
	});

const optionalStringList = z
	.unknown()
	.optional()
	.transform((val) => {
		if (!Array.isArray(val)) return undefined;
		const items = val
			.filter((item): item is string => typeof item === "string")
			.map((item) => item.trim())
			.filter((item) => item.length > 0);
		return items.length > 0 ? items : undefined;
	});

const fdmRefSchema = z
	.object({
		resourceType: z.enum(["timeseries", "file", "workorder", "asset"]),
		space: nonEmptyTrimmedString,
		externalId: nonEmptyTrimmedString,
		label: optionalTrimmedString,
	})
	.transform(({ resourceType, space, externalId, label }) => ({
		resourceType,
		space,
		externalId,
		...(label ? { label } : {}),
	}));

const stepSchema = z
	.object({
		stepNumber: z.number(),
		question: z.string().trim(),
		answer: z.string().trim(),
		fdmRefs: lenientArray(fdmRefSchema).catch([]),
		textOnlyEvidence: optionalStringList,
		missingData: optionalStringList,
	})
	.transform(
		({
			stepNumber,
			question,
			answer,
			fdmRefs,
			textOnlyEvidence,
			missingData,
		}) => ({
			stepNumber,
			question,
			answer,
			fdmRefs,
			...(textOnlyEvidence ? { textOnlyEvidence } : {}),
			...(missingData ? { missingData } : {}),
		})
	);

const optionalStickyNote = z
	.unknown()
	.optional()
	.transform((val) => {
		const result = z.object({ text: nonEmptyTrimmedString }).safeParse(val);
		return result.success ? result.data : undefined;
	});

const numericCoerced = z.union([
	z.number().finite(),
	z
		.string()
		.trim()
		.regex(/^\d+$/)
		.transform((val) => Number(val)),
]);

const rcaSchema = z
	.object({
		groupNumber: numericCoerced,
		title: z.string().trim(),
		steps: lenientArray(stepSchema),
		rootCauseStatement: optionalTrimmedString,
		stickyNote: optionalStickyNote,
	})
	.transform(
		({ groupNumber, title, steps, rootCauseStatement, stickyNote }) => ({
			groupNumber,
			title,
			steps,
			...(rootCauseStatement ? { rootCauseStatement } : {}),
			...(stickyNote ? { stickyNote } : {}),
		})
	);

const rawLayoutPlanSchema = z.object({
	rcas: z.array(z.unknown()),
});

export function parseRcaCanvasLayoutPlan(raw: unknown): RcaCanvasLayoutPlan {
	const rawResult = rawLayoutPlanSchema.safeParse(raw);
	if (!rawResult.success) {
		throw new Error("Layout plan must be an object with an rcas array");
	}
	const rcas: RcaCanvasLayoutRca[] = [];
	let droppedRcas = 0;
	for (const entry of rawResult.data.rcas) {
		const parsed = rcaSchema.safeParse(entry);
		if (parsed.success) {
			rcas.push(parsed.data);
		} else {
			droppedRcas += 1;
		}
	}
	if (rcas.length === 0) {
		throw new Error("Layout plan must contain at least one RCA");
	}
	if (droppedRcas > 0) {
		return {
			rcas,
			warnings: [
				`Dropped ${droppedRcas} malformed RCA ${droppedRcas === 1 ? "row" : "rows"} from layout plan.`,
			],
		};
	}
	return { rcas };
}
