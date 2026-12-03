import type { ViewReference } from "@/utils/cdf";

const VIEW_REFERENCE_PATTERN = /^([^:/\s]+):([^:/\s]+)\/([^:/\s]+)$/;

/** Splits a comma-separated string into trimmed, non-empty tokens. */
export function parseCommaSeparatedList(value: string): string[] {
	return value
		.split(",")
		.map((part) => part.trim())
		.filter(Boolean);
}

/** Parses `space:externalId/version, ...`; malformed entries are ignored. */
export function parseViewReferences(value: string): ViewReference[] {
	return parseCommaSeparatedList(value).flatMap((entry) => {
		const match = VIEW_REFERENCE_PATTERN.exec(entry);
		return match
			? [{ space: match[1], externalId: match[2], version: match[3] }]
			: [];
	});
}

/** Formats view references as `space:externalId/version, ...`. */
export function formatViewReferences(
	views: ViewReference[] | null | undefined
): string {
	return (views ?? [])
		.map((v) => `${v.space}:${v.externalId}/${v.version}`)
		.join(", ");
}
