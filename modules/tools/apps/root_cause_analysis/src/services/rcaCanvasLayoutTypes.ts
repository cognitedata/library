/**
 * Types and parsing for LLM-generated RCA canvas layout plans.
 */

import { getCanvasConfig } from "@/canvas-builder/config";
import { defaultFdmCardProperties } from "@/canvas-builder/constants";
import type { CanvasItem } from "@/canvas-builder/types";
import type { ViewRef } from "@/services/views";
import { isRecord } from "@/utils/agentResponse";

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
}

function parseResourceType(value: unknown): CanvasFdmResourceType | null {
	if (
		value === "timeseries" ||
		value === "file" ||
		value === "workorder" ||
		value === "asset"
	) {
		return value;
	}
	return null;
}

function parseFdmRef(value: unknown): RcaCanvasLayoutFdmRef | null {
	if (!isRecord(value)) return null;
	const { resourceType, space, externalId, label } = value;
	const normalizedType = parseResourceType(resourceType);
	if (
		normalizedType === null ||
		typeof space !== "string" ||
		typeof externalId !== "string" ||
		!space.trim() ||
		!externalId.trim()
	) {
		return null;
	}
	return {
		resourceType: normalizedType,
		space: space.trim(),
		externalId: externalId.trim(),
		...(typeof label === "string" && label.trim()
			? { label: label.trim() }
			: {}),
	};
}

function parseStringList(value: unknown): string[] | undefined {
	if (!Array.isArray(value)) return undefined;
	const items: string[] = [];
	for (const item of value) {
		if (typeof item === "string" && item.trim()) {
			items.push(item.trim());
		}
	}
	return items.length > 0 ? items : undefined;
}

function parseStep(value: unknown): RcaCanvasLayoutStep | null {
	if (!isRecord(value)) return null;
	const stepNumber = value.stepNumber;
	const question = value.question;
	const answer = value.answer;
	if (
		typeof stepNumber !== "number" ||
		typeof question !== "string" ||
		typeof answer !== "string"
	) {
		return null;
	}

	const fdmRefs: RcaCanvasLayoutFdmRef[] = [];
	if (Array.isArray(value.fdmRefs)) {
		for (const ref of value.fdmRefs) {
			const parsed = parseFdmRef(ref);
			if (parsed) fdmRefs.push(parsed);
		}
	}

	const textOnlyEvidence = parseStringList(value.textOnlyEvidence);
	const missingData = parseStringList(value.missingData);

	return {
		stepNumber,
		question: question.trim(),
		answer: answer.trim(),
		fdmRefs,
		...(textOnlyEvidence ? { textOnlyEvidence } : {}),
		...(missingData ? { missingData } : {}),
	};
}

function parseRca(value: unknown): RcaCanvasLayoutRca | null {
	if (!isRecord(value)) return null;
	const groupNumber = value.groupNumber;
	const title = value.title;
	if (typeof groupNumber !== "number" || typeof title !== "string") {
		return null;
	}

	if (!Array.isArray(value.steps)) {
		return null;
	}

	const steps: RcaCanvasLayoutStep[] = [];
	for (const step of value.steps) {
		const parsed = parseStep(step);
		if (parsed) steps.push(parsed);
	}

	let stickyNote: { text: string } | undefined;
	if (isRecord(value.stickyNote) && typeof value.stickyNote.text === "string") {
		const text = value.stickyNote.text.trim();
		if (text) stickyNote = { text };
	}

	let rootCauseStatement: string | undefined;
	if (
		typeof value.rootCauseStatement === "string" &&
		value.rootCauseStatement.trim()
	) {
		rootCauseStatement = value.rootCauseStatement.trim();
	}

	return {
		groupNumber,
		title: title.trim(),
		steps,
		...(rootCauseStatement ? { rootCauseStatement } : {}),
		...(stickyNote ? { stickyNote } : {}),
	};
}

export function parseRcaCanvasLayoutPlan(raw: unknown): RcaCanvasLayoutPlan {
	if (!isRecord(raw) || !Array.isArray(raw.rcas)) {
		throw new Error("Layout plan must be an object with an rcas array");
	}

	const rcas: RcaCanvasLayoutRca[] = [];
	for (const rca of raw.rcas) {
		const parsed = parseRca(rca);
		if (parsed) rcas.push(parsed);
	}

	if (rcas.length === 0) {
		throw new Error("Layout plan must contain at least one RCA");
	}

	return { rcas };
}
