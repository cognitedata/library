/**
 * Save test report to CDF. Used by Testing page; keeps save logic out of the component.
 */

import type { CogniteClient } from "@cognite/sdk";
import { getDisplayName, getSummarySpace } from "@/config/dataTypes";
import type {
	ComparisonTestResult,
	DataCounts,
	DataTypeName,
} from "@/types/operations";
import { DATA_COUNT_KEYS, VIEW_IDS } from "@/types/operations";
import { withCdfConcurrency } from "@/utils/cdfRequest";
import { logError } from "@/utils/errorHandling";
import { formatDateRangeDisplay } from "@/utils/formatting";
import {
	formatSummaryContentTypeBitmapLine,
	getTestReportExternalIdPrefix,
} from "@/utils/summaryListQuery";
import { applyTestReportStatsDelta } from "@/utils/testReportStatsRollup";

/**
 * Structured metrics stored in sourceContext so readers can avoid regex parsing.
 * The description field keeps the human-readable markdown as a rendering artifact.
 */
export interface TestReportMetrics {
	similarityScore: number;
	dataAccuracyScore: number;
	originalDataCounts: DataCounts;
	newDataCounts: DataCounts;
	periodStart: string;
	periodEnd: string;
	timestamp: string;
	baselineExternalId?: string;
	baselineSpace?: string;
}

/** Minimal SDK surface for `saveTestReportToCdf` (full `CogniteClient` satisfies this). */
type SaveTestReportClient = Pick<CogniteClient, "project"> & {
	instances: Pick<CogniteClient["instances"], "upsert" | "retrieve">;
};

interface SaveTestReportParams {
	sdk: SaveTestReportClient;
	testResult: ComparisonTestResult;
	testStartDate: string;
	testEndDate: string;
}

function dataTypesPresentInTestResult(
	tr: ComparisonTestResult
): DataTypeName[] {
	const out: DataTypeName[] = [];
	for (const k of Object.keys(tr.originalDataCounts) as DataTypeName[]) {
		if ((tr.originalDataCounts[k] ?? 0) > 0 || (tr.newDataCounts[k] ?? 0) > 0) {
			out.push(k);
		}
	}
	return out;
}

/**
 * Parse TestReportMetrics from the sourceContext field of a stored test report node.
 * Returns null for legacy nodes written before structured metrics were added.
 */
export function parseTestReportMetrics(
	sourceContext: string | undefined
): TestReportMetrics | null {
	if (!sourceContext?.trim()) return null;
	try {
		const parsed = JSON.parse(sourceContext) as unknown;
		if (typeof parsed !== "object" || parsed === null) return null;
		const m = parsed as Record<string, unknown>;
		if (
			typeof m.similarityScore !== "number" ||
			typeof m.dataAccuracyScore !== "number"
		) {
			return null;
		}
		return parsed as TestReportMetrics;
	} catch {
		return null;
	}
}

export interface SaveTestReportOutcome {
	externalId: string;
	/** False when the report was written but the dashboard stats rollup could not be updated. */
	statsUpdated: boolean;
}

/**
 * Save a test comparison report to CDF (getSummarySpace()) as a markdown node.
 *
 * The external id derives from the test run timestamp, so saving the same result again
 * rewrites the same node (no duplicate) and does not count it in the rollup twice.
 * A rollup failure after the write is reported via `statsUpdated: false`, not thrown.
 */
export async function saveTestReportToCdf(
	params: SaveTestReportParams
): Promise<SaveTestReportOutcome> {
	const { sdk, testResult, testStartDate, testEndDate } = params;

	const runIso = testResult.timestamp.toISOString();
	const currentDate = runIso.slice(0, 10);
	const currentTime = runIso.slice(11, 19).replace(/:/g, "-");
	const externalId = `${getTestReportExternalIdPrefix()}${testStartDate}_${testEndDate}_${currentDate}_${currentTime}`;
	const humanReadableName = `Test report, ${formatDateRangeDisplay(testStartDate, testEndDate)}`;

	const reportContent = `# Test Comparison Report

**Test Run:** ${testResult.timestamp.toISOString().slice(0, 19).replace("T", " ")}
**Date Range:** ${testStartDate} to ${testEndDate}
**Baseline Summary:** ${testResult.originalSummary.externalId}
**Similarity Score:** ${testResult.similarityScore.toFixed(1)}/100
**Data Accuracy Score:** ${testResult.dataAccuracyScore.toFixed(1)}/100

## Detailed Analysis

${testResult.comparisonAnalysis}

## Data Count Comparison

| Data Type | Original Count | New Count | Change | Status |
| --- | ---: | ---: | ---: | --- |
${DATA_COUNT_KEYS.map((k) => {
	const orig = testResult.originalDataCounts[k] || 0;
	const newVal = testResult.newDataCounts[k] || 0;
	const diff = newVal - orig;
	const status =
		orig === newVal
			? "✅ Same count"
			: diff > 0
				? "⚠️ Increased"
				: "⚠️ Decreased";
	return `| ${getDisplayName(k)} | ${orig} | ${newVal} | ${diff} | ${status} |`;
}).join("\n")}

## Original Summary

${testResult.originalContent || "No original summary content available."}

## New Summary

${testResult.newSummary || "No new summary content available."}
`;

	// The OPS:XXXXX\n prefix must lead the description field so instances.list
	// can filter by content type via a `prefix` search. Use
	// stripSummaryContentTypeBitmapLine when displaying the description.
	const typeBitmap = formatSummaryContentTypeBitmapLine(
		dataTypesPresentInTestResult(testResult)
	);

	// Structured metrics in sourceContext so stat readers can skip regex parsing.
	// The description keeps the human-readable markdown as a display artifact.
	const metrics: TestReportMetrics = {
		similarityScore: testResult.similarityScore,
		dataAccuracyScore: testResult.dataAccuracyScore,
		originalDataCounts: testResult.originalDataCounts,
		newDataCounts: testResult.newDataCounts,
		periodStart: testStartDate,
		periodEnd: testEndDate,
		timestamp: testResult.timestamp.toISOString(),
		baselineExternalId: testResult.originalSummary.externalId,
		baselineSpace: testResult.originalSummary.space,
	};

	const existing = await withCdfConcurrency(() =>
		sdk.instances.retrieve({
			items: [{ instanceType: "node", space: getSummarySpace(), externalId }],
		})
	);
	const isRetryOfSavedReport = existing.items.length > 0;

	await withCdfConcurrency(() =>
		sdk.instances.upsert({
			items: [
				{
					instanceType: "node",
					space: getSummarySpace(),
					externalId,
					sources: [
						{
							source: {
								type: "view",
								space: VIEW_IDS.SUMMARY_OUTPUT_FILE.space,
								externalId: VIEW_IDS.SUMMARY_OUTPUT_FILE.externalId,
								version: VIEW_IDS.SUMMARY_OUTPUT_FILE.version,
							},
							properties: {
								name: humanReadableName,
								description: `${typeBitmap}${reportContent}`,
								mimeType: "text/markdown",
								sourceContext: JSON.stringify(metrics),
								uploadedTime: runIso,
							},
						},
					],
				},
			],
		})
	);

	const volume = Object.values(testResult.newDataCounts).reduce(
		(sum, value) => sum + (value ?? 0),
		0
	);
	if (isRetryOfSavedReport) return { externalId, statsUpdated: true };

	try {
		await applyTestReportStatsDelta(sdk, {
			score: testResult.similarityScore,
			volume,
			direction: "add",
		});
	} catch (error) {
		logError(error, "Update test report stats after save");
		return { externalId, statsUpdated: false };
	}
	return { externalId, statsUpdated: true };
}
