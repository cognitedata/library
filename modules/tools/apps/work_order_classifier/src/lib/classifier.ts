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
	const pathParts = pathStr.includes(",")
		? pathStr.split(",").map((p) => p.trim())
		: pathStr.split(".").map((p) => p.trim());
	let current: unknown = obj;
	for (const part of pathParts) {
		if (
			current != null &&
			typeof current === "object" &&
			part in (current as Record<string, unknown>)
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
 * Extract the first complete JSON object from text by brace matching.
 * Avoids capturing multiple blocks or trailing text that the greedy /\{[\s\S]*\}/
 * would include. Returns null if no balanced { } is found.
 */
function extractFirstJsonObject(text: string): string | null {
	const start = text.indexOf("{");
	if (start === -1) return null;
	let depth = 0;
	let inString: "'" | '"' | null = null;
	let isEscaped = false;
	for (let i = start; i < text.length; i++) {
		const c = text[i];
		if (isEscaped) {
			isEscaped = false;
			continue;
		}
		if (inString) {
			if (c === "\\") isEscaped = true;
			else if (c === inString) inString = null;
			continue;
		}
		if (c === '"' || c === "'") {
			inString = c;
			continue;
		}
		if (c === "{") depth++;
		else if (c === "}") {
			depth--;
			if (depth === 0) return text.slice(start, i + 1);
		}
	}
	return null;
}

/**
 * Extract classification result from raw agent response.
 * Uses brace-balanced extraction so a single JSON object is parsed even when
 * the agent returns multiple JSON-like blocks or extra text with braces.
 */
export function extractClassificationResult(
	response: RawAgentResponse,
	findFailureModeById: (id: string) => FailureMode | null
): ClassificationResult {
	const text = response.text ?? "";
	try {
		const jsonText = extractFirstJsonObject(text) ?? text.trim();
		const data = jsonText
			? (JSON.parse(jsonText) as Record<string, unknown>)
			: {};
		if (!data || Object.keys(data).length === 0) {
			return { error: "Unable to classify" };
		}
		const failureModeId = data.failure_mode_external_id as string | undefined;
		if (failureModeId == null) {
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
	const idStr = String(failureModeId);
	return failureModes.find((m) => (m.externalId ?? "") === idStr) ?? null;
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
