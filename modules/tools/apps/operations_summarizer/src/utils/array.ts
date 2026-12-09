/**
 * Array helpers for sorting and selecting items by createdTime.
 */

/** Item with optional createdTime (number or Date). */
export interface WithCreatedTime {
	createdTime?: number | Date;
}

function toEpochMs(value: number | Date | undefined): number {
	if (value === undefined) return 0;
	return typeof value === "number" ? value : value.getTime();
}

/**
 * Returns a new array sorted by createdTime descending (newest first).
 */
export function sortByCreatedTimeDesc<T extends WithCreatedTime>(
	items: T[]
): T[] {
	return [...items].sort(
		(a, b) => toEpochMs(b.createdTime) - toEpochMs(a.createdTime)
	);
}
