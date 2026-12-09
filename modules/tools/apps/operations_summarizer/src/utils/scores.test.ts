import { describe, expect, it } from "vitest";
import * as scores from "./scores";
import {
	calculateDataAccuracyScore,
	extractDataCounts,
	extractSimilarityScore,
	normalizeSummaryTextForComparison,
} from "./scores";
import { getScoreCategory as specCategory } from "./testReportUtils/scoreDisplay";

describe("extractDataCounts", () => {
	it("extracts counts from summary text", () => {
		const text = "Assets (10). Files (5). Work Orders (3).";
		const counts = extractDataCounts(text);
		expect(counts.assets).toBe(10);
		expect(counts.files).toBe(5);
		expect(counts.work_orders).toBe(3);
	});
	it("returns zeros when no patterns match", () => {
		const counts = extractDataCounts("no numbers here");
		expect(counts).toEqual({
			assets: 0,
			files: 0,
			work_orders: 0,
			time_series: 0,
			equipment: 0,
		});
	});
});

describe("extractSimilarityScore", () => {
	it("extracts score from comparison text", () => {
		expect(extractSimilarityScore("similarity score: 85")).toBe(85);
		expect(extractSimilarityScore("Score: 90")).toBe(90);
		expect(extractSimilarityScore("85%")).toBe(85);
	});
	it("parses overall similarity line without percent sign", () => {
		expect(
			extractSimilarityScore(
				"5. OVERALL SIMILARITY SCORE (0-100): 100\nSome notes."
			)
		).toBe(100);
		expect(extractSimilarityScore("OVERALL SIMILARITY SCORE (0-100): 98")).toBe(
			98
		);
	});
	it("parses SIMILARITY_SCORE machine line", () => {
		expect(extractSimilarityScore("Analysis.\nSIMILARITY_SCORE: 100")).toBe(
			100
		);
	});
	it("clamps to 0-100", () => {
		expect(extractSimilarityScore("150%")).toBe(100);
	});
	it("returns null when no match", () => {
		expect(extractSimilarityScore("no score")).toBe(null);
	});
});

describe("normalizeSummaryTextForComparison", () => {
	it("normalizes CRLF and trims", () => {
		expect(normalizeSummaryTextForComparison("  a\r\nb  ")).toBe("a\nb");
	});
});

describe("C07 score tiers", () => {
	it("does not keep the legacy 85/75/60 tiers next to the spec tiers", () => {
		expect(Object.keys(scores)).not.toContain("getScoreCategory");
		expect(Object.keys(scores)).not.toContain("getScoreDisplay");
	});

	it("spec tiers are 90 / 70 (control)", () => {
		expect(specCategory(90)).toBe("excellent");
		expect(specCategory(89)).toBe("good");
		expect(specCategory(70)).toBe("good");
		expect(specCategory(69)).toBe("poor");
	});
});

describe("calculateDataAccuracyScore", () => {
	it("returns high score when counts match", () => {
		const orig = "Assets (10). Files (5).";
		const same = "Assets (10). Files (5).";
		const score = calculateDataAccuracyScore(orig, same);
		expect(score).toBeGreaterThanOrEqual(90);
	});
	it("scores close counts highly instead of 0", () => {
		const score = calculateDataAccuracyScore(
			"Assets (100). Files (50).",
			"Assets (102). Files (49). Work Orders (3)."
		);
		expect(score).toBeGreaterThanOrEqual(60);
	});
	it("returns lower score when counts differ", () => {
		const orig = "Assets (10). Files (5).";
		const diff = "Assets (5). Files (20).";
		const score = calculateDataAccuracyScore(orig, diff);
		expect(score).toBeLessThan(100);
	});
	it("scores below 70 when the only present data type has 100% count error (100 vs 0) (C19)", () => {
		const score = calculateDataAccuracyScore(
			"## Assets (100)\nSummary of 100 assets.",
			"## Assets (0)\nNo assets found."
		);
		expect(score).toBeLessThan(70);
	});
	it("skips absent (0 vs 0) data types instead of inflating the average (C19)", () => {
		const score = calculateDataAccuracyScore(
			"## Assets (100)\nAssets summary.",
			"## Assets (50)\nAssets summary."
		);
		// 50% diff -> countAccuracy 50, coverageScore 100 => 50*0.8 + 100*0.2 = 60
		expect(score).toBe(60);
	});
	it("returns 100 when both summaries have zero counts across all data types (C19)", () => {
		const score = calculateDataAccuracyScore(
			"No counts here.",
			"Still no counts here."
		);
		expect(score).toBe(100);
	});
});
