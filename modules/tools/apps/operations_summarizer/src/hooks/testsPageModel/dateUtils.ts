import { findDateRangeAfterPrefix } from "@/utils/externalIdDates";
import { getOperationSummaryExternalIdPrefix } from "@/utils/summaryListQuery";

export function parseDatesFromExternalId(
	externalId: string
): { start: string; end: string } | null {
	return findDateRangeAfterPrefix(
		externalId,
		getOperationSummaryExternalIdPrefix()
	);
}

export function formatDateForInput(date: Date): string {
	return date.toISOString().split("T")[0];
}
