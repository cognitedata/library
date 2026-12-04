/**
 * Period, data type, and volume extraction from test report content.
 */

import { findDateRangeAfterPrefix } from "@/utils/externalIdDates";
import { getTestReportExternalIdPrefix } from "@/utils/summaryListQuery";

const DATA_TYPE_VOLUME_PATTERNS: ReadonlyArray<readonly RegExp[]> = [
	[/\*{0,2}Assets?:?\*{0,2}:?[ \t]*(\d+)/i, /(\d+)[ \t]+assets?/i],
	[/\*{0,2}Files?:?\*{0,2}:?[ \t]*(\d+)/i, /(\d+)[ \t]+files?/i],
	[/\*{0,2}Equipment:?\*{0,2}:?[ \t]*(\d+)/i, /(\d+)[ \t]+equipment/i],
	[
		/\*{0,2}Time[_\s]?Series:?\*{0,2}:?[ \t]*(\d+)/i,
		/(\d+)[ \t]+time[ \t]+series/i,
	],
	[
		/\*{0,2}Work[_\s]?Orders?:?\*{0,2}:?[ \t]*(\d+)/i,
		/(\d+)[ \t]+work[ \t]+orders?/i,
	],
];

/**
 * Extract total data volume from test report content.
 */
export function extractDataVolumeFromContent(content: string): number {
	const totalDataMatch = content.match(/Total\s*Data:\s*(\d+)/i);
	if (totalDataMatch) return Number.parseInt(totalDataMatch[1], 10);

	let total = 0;
	for (const typePatterns of DATA_TYPE_VOLUME_PATTERNS) {
		for (const pattern of typePatterns) {
			const match = content.match(pattern);
			if (match) {
				total += Number.parseInt(match[1], 10);
				break;
			}
		}
	}
	return total;
}

/**
 * Extract test period from content or external ID.
 */
export function extractPeriodFromContent(content: string): string {
	const dateRangeMatch = content.match(
		/date\s*range\s*\**:?\**\s*(\d{4}-\d{2}-\d{2})\s*(?:to|—|-)\s*(\d{4}-\d{2}-\d{2})/i
	);
	if (dateRangeMatch) return `${dateRangeMatch[1]} — ${dateRangeMatch[2]}`;

	const idRange = findDateRangeAfterPrefix(
		content,
		getTestReportExternalIdPrefix(),
		true
	);
	if (idRange) return `${idRange.start} — ${idRange.end}`;

	return "";
}

/**
 * Extract mentioned data types from content.
 */
export function extractDataTypesFromContent(content: string): string[] {
	const dataTypes: string[] = [];

	if (/assets?\s*[:(]/i.test(content) || /\d+\s*assets?/i.test(content)) {
		dataTypes.push("Assets");
	}
	if (/files?\s*[:(]/i.test(content) || /\d+\s*files?/i.test(content)) {
		dataTypes.push("Files");
	}
	if (/equipment\s*[:(]/i.test(content) || /\d+\s*equipment/i.test(content)) {
		dataTypes.push("Equipment");
	}
	if (
		/time\s*series\s*[:(]/i.test(content) ||
		/\d+\s*time\s*series/i.test(content)
	) {
		dataTypes.push("Time Series");
	}
	if (
		/work\s*orders?\s*[:(]/i.test(content) ||
		/\d+\s*work\s*orders?/i.test(content)
	) {
		dataTypes.push("Work Orders");
	}

	return dataTypes;
}
