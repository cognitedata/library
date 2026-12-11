/**
 * Extracts and parses the first valid JSON value/object from agent reply text.
 * Returns null if no valid JSON can be parsed.
 */
export function parseJsonFromAgentResponse<T = unknown>(
	text: string
): T | null {
	const trimmed = text.trim();
	if (!trimmed) {
		return null;
	}

	try {
		return JSON.parse(trimmed) as T;
	} catch {
		// Fall through to balanced-brace scan for JSON embedded in prose or fences.
	}

	let searchFrom = 0;
	while (searchFrom < trimmed.length) {
		const start = trimmed.indexOf("{", searchFrom);
		if (start === -1) {
			return null;
		}

		let depth = 0;
		let inString = false;
		let escaped = false;

		for (let i = start; i < trimmed.length; i++) {
			const ch = trimmed[i];
			if (inString) {
				if (escaped) {
					escaped = false;
				} else if (ch === "\\") {
					escaped = true;
				} else if (ch === '"') {
					inString = false;
				}
				continue;
			}

			if (ch === '"') {
				inString = true;
			} else if (ch === "{") {
				depth++;
			} else if (ch === "}") {
				depth--;
				if (depth === 0) {
					try {
						return JSON.parse(trimmed.slice(start, i + 1)) as T;
					} catch {
						break;
					}
				}
			}
		}

		searchFrom = start + 1;
	}

	return null;
}

export function isRecord(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null;
}

export function toError(err: unknown): Error {
	return err instanceof Error ? err : new Error(String(err));
}
