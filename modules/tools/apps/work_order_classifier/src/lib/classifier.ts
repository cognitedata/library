/**
 * Pure classifier logic – no CDF/SDK.
 * Ported from Python classifier_api and config_model.
 */

import type {
	ClassificationResult,
	ConfigData,
	FailureMode,
	RawAgentResponse,
} from "../types";

/**
 * Get a nested value from an object using comma- or dot-separated path.
 */
export function getNestedValue(
	obj: Record<string, unknown> | null | undefined,
	pathStr: string | null | undefined
): unknown {
	if (!pathStr || !obj) return null;
	const pathParts = pathStr.split(/[,.]/).map((p) => p.trim());
	let current: unknown = obj;
	for (const part of pathParts) {
		if (
			current != null &&
			typeof current === "object" &&
			Object.hasOwn(current, part)
		) {
			current = (current as Record<string, unknown>)[part];
		} else {
			return null;
		}
	}
	return current;
}

/**
 * Filter failure modes by asset class. Unknown/unspecified returns all.
 * Comparison with relevant_asset_classes is case-insensitive.
 */
export function filterFailureModesByAssetClass(
	failureModes: FailureMode[],
	assetClass: string | null | undefined
): FailureMode[] {
	const normalized = (assetClass ?? "").toString().toLowerCase().trim();
	if (!normalized || ["unknown", "unspecified", "error"].includes(normalized)) {
		return failureModes;
	}
	const matchClass = normalized;
	return failureModes.filter((mode) => {
		const classes = mode.relevant_asset_classes;
		if (!classes || classes.length === 0) return true;
		return classes.some(
			(c) => (c ?? "").toString().toLowerCase().trim() === matchClass
		);
	});
}

/**
 * Build the user message text for the agent (work order + failure modes list).
 */
export function constructAgentMessageText(
	text: string,
	failureModes: FailureMode[]
): string {
	const lines = failureModes.map(
		(fm) => `- ${fm.name} (ID: ${fm.externalId ?? "?"}): ${fm.description}`
	);
	return `Work Order Text:\n<work_order_text>\n${text}\n</work_order_text>\n\nAvailable Failure Modes:\n${lines.join("\n")}`;
}

/**
 * Find the end index of the balanced {...} block starting at `start`, or -1.
 * Only double quotes delimit strings, so apostrophes in prose never break matching.
 */
function findBalancedEnd(text: string, start: number): number {
	let depth = 0;
	let inString = false;
	let isEscaped = false;
	for (let i = start; i < text.length; i++) {
		const c = text[i];
		if (isEscaped) {
			isEscaped = false;
			continue;
		}
		if (inString) {
			if (c === "\\") isEscaped = true;
			else if (c === '"') inString = false;
			continue;
		}
		if (c === '"') inString = true;
		else if (c === "{") depth++;
		else if (c === "}") {
			depth--;
			if (depth === 0) return i;
		}
	}
	return -1;
}

/** Extract all top-level balanced {...} blocks from text. */
function extractJsonObjects(text: string): string[] {
	const blocks: string[] = [];
	let from = text.indexOf("{");
	while (from !== -1) {
		const end = findBalancedEnd(text, from);
		if (end === -1) {
			from = text.indexOf("{", from + 1);
			continue;
		}
		blocks.push(text.slice(from, end + 1));
		from = text.indexOf("{", end + 1);
	}
	return blocks;
}

function parseJsonObject(jsonText: string): Record<string, unknown> | null {
	try {
		const parsed: unknown = JSON.parse(jsonText);
		if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
			return parsed as Record<string, unknown>;
		}
	} catch {
		// Not JSON; the caller tries the next candidate.
	}
	return null;
}

/**
 * Pick the first candidate object with failure_mode_external_id or reasoning,
 * else the last parseable one. Returns null if no candidate parses.
 */
function pickClassificationObject(
	text: string
): Record<string, unknown> | null {
	const parsed = extractJsonObjects(text)
		.map(parseJsonObject)
		.filter((o): o is Record<string, unknown> => o !== null);
	return (
		parsed.find((o) => "failure_mode_external_id" in o || "reasoning" in o) ??
		parsed.at(-1) ??
		null
	);
}

/**
 * Extract classification result from raw agent response.
 * Scans all balanced JSON blocks so prose containing braces does not break parsing.
 */
export function extractClassificationResult(
	response: RawAgentResponse,
	findFailureModeById: (id: string) => FailureMode | null
): ClassificationResult {
	if (response.error) return { error: response.error };
	const text = response.text ?? "";
	try {
		const data =
			pickClassificationObject(text) ??
			(text.trim() ? (JSON.parse(text.trim()) as Record<string, unknown>) : {});
		if (!data || Object.keys(data).length === 0) {
			return { error: "Unable to classify" };
		}
		const rawId = data.failure_mode_external_id;
		const failureModeId =
			rawId != null && String(rawId).trim() !== ""
				? String(rawId).trim()
				: undefined;
		if (failureModeId === undefined) {
			const reasoning = (data.reasoning as string) ?? "";
			return {
				error: reasoning
					? `Not classifiable: ${reasoning}`
					: "Not classifiable",
			};
		}
		const failureMode = findFailureModeById(failureModeId);
		if (failureMode) {
			return {
				failure_mode_external_id: failureModeId,
				failure_mode_name: failureMode.name,
				reasoning: (data.reasoning as string) ?? "",
			};
		}
		return {
			error: `Unable to find failure_mode_external_id in ${JSON.stringify(data)}\nFull response: ${JSON.stringify(response)}`,
		};
	} catch (e) {
		return {
			error: `Invalid JSON response: ${e instanceof Error ? e.message : String(e)}`,
		};
	}
}

/**
 * Find failure mode by externalId.
 */
export function getFailureModeById(
	failureModes: FailureMode[],
	failureModeId: string
): FailureMode | null {
	const idStr = String(failureModeId ?? "").trim();
	if (!idStr) return null;
	return (
		failureModes.find((m) => (m.externalId ?? "").trim() === idStr) ?? null
	);
}

/**
 * Find failure mode by id from config (helper used by extractClassificationResult).
 */
export function findFailureModeByIdFromConfig(
	config: ConfigData,
	failureModeId: string
): FailureMode | null {
	return getFailureModeById(config.failure_modes, failureModeId);
}
