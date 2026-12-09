export interface InstanceDirectRef {
	space: string;
	externalId: string;
}

export function instanceKey(ref: InstanceDirectRef): string {
	return `${ref.space}:${ref.externalId}`;
}

export function dedupeByKey<T>(
	items: readonly T[],
	keyFn: (item: T) => string
): T[] {
	const seen = new Set<string>();
	const results: T[] = [];
	for (const item of items) {
		const key = keyFn(item);
		if (seen.has(key)) continue;
		seen.add(key);
		results.push(item);
	}
	return results;
}

export function readTrimmedString(value: unknown): string | undefined {
	if (typeof value !== "string") return undefined;
	const trimmed = value.trim();
	return trimmed.length > 0 ? trimmed : undefined;
}

export function pickDisplayName(
	props: Record<string, unknown>,
	keys: readonly string[]
): string | undefined {
	for (const key of keys) {
		const value = props[key];
		const stringValue = readTrimmedString(value);
		if (stringValue) return stringValue;
		if (Array.isArray(value)) {
			for (const entry of value) {
				const entryString = readTrimmedString(entry);
				if (entryString) return entryString;
			}
		}
	}
	return undefined;
}

/**
 * Normalize a CDF direct-relation property value to space + externalId.
 */
export function parseInstanceDirectRef(
	value: unknown
): InstanceDirectRef | null {
	if (value == null) return null;

	if (typeof value === "object") {
		const obj = value as Record<string, unknown>;
		const space =
			(typeof obj.space === "string" && obj.space) ||
			(typeof obj.instanceSpace === "string" && obj.instanceSpace) ||
			null;
		const externalId =
			(typeof obj.externalId === "string" && obj.externalId.trim()) ||
			(typeof obj.external_id === "string" && obj.external_id.trim()) ||
			null;
		if (space && externalId) {
			return { space, externalId };
		}

		const nested = obj.instanceId ?? obj.instance_id;
		if (nested != null) {
			return parseInstanceDirectRef(nested);
		}
	}

	return null;
}
