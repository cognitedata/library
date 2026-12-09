const DATE_RANGE_PATTERN = /(\d{4}-\d{2}-\d{2})_(\d{4}-\d{2}-\d{2})/g;

/**
 * Find a `YYYY-MM-DD_YYYY-MM-DD` range that immediately follows `prefix` in `text`.
 * The prefix is compared as a literal string, never compiled into a regular expression.
 */
export function findDateRangeAfterPrefix(
	text: string,
	prefix: string,
	ignoreCase = false
): { start: string; end: string } | null {
	const normalize = (value: string) =>
		ignoreCase ? value.toLowerCase() : value;
	const normalizedPrefix = normalize(prefix);

	for (const match of text.matchAll(DATE_RANGE_PATTERN)) {
		const before = normalize(text.slice(0, match.index));
		if (before.endsWith(normalizedPrefix)) {
			return { start: match[1], end: match[2] };
		}
	}
	return null;
}
