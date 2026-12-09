import { describe, expect, it } from "vitest";
import type { SummaryInstance } from "@/types/operations";
import {
	calculateTestReportStats,
	extractAccuracyFromContent,
	extractDataTypesFromContent,
	extractDataVolumeFromContent,
	extractPeriodFromContent,
	extractScoreFromContent,
	extractTestReportData,
	getScoreBadgeVariant,
	getScoreCategory,
	SCORE_THRESHOLDS,
	vividScoreBadgeClassName,
} from "./testReportUtils";

describe("SCORE_THRESHOLDS", () => {
	it("has EXCELLENT and GOOD thresholds", () => {
		expect(SCORE_THRESHOLDS.EXCELLENT).toBe(90);
		expect(SCORE_THRESHOLDS.GOOD).toBe(70);
	});
});

describe("extractScoreFromContent", () => {
	it("extracts Similarity Score: N/100", () => {
		expect(extractScoreFromContent("Similarity Score: 85/100")).toBe(85);
	});
	it("extracts emoji score format", () => {
		expect(extractScoreFromContent("🎉 90/100")).toBe(90);
	});
	it("extracts Score: N", () => {
		expect(extractScoreFromContent("Score: 75")).toBe(75);
	});
	it("extracts similarity_score: N", () => {
		expect(extractScoreFromContent("similarity_score: 80")).toBe(80);
	});
	it("extracts percentage", () => {
		expect(extractScoreFromContent("**Similarity Score:** 70%")).toBe(70);
	});
	it("returns null when no score exists, not 0", () => {
		expect(extractScoreFromContent("no score here")).toBeNull();
		expect(extractScoreFromContent("no numbers here")).toBeNull();
	});
	it("does not take an unrelated percentage as the score", () => {
		expect(extractScoreFromContent("Revenue grew 40% this week.")).toBeNull();
	});
});

describe("extractAccuracyFromContent", () => {
	it("extracts Data Accuracy Score N/100", () => {
		expect(extractAccuracyFromContent("Data Accuracy Score: 88/100")).toBe(88);
	});
	it("returns null when no accuracy line exists, not Similarity or 0", () => {
		expect(extractAccuracyFromContent("Similarity Score: 90/100")).toBeNull();
		expect(extractAccuracyFromContent("no scores here")).toBeNull();
	});
});

describe("extractDataVolumeFromContent", () => {
	it("extracts Total Data: N", () => {
		expect(extractDataVolumeFromContent("Total Data: 250")).toBe(250);
	});
	it("sums data type counts when patterns match", () => {
		const content = "10 assets. 5 files. 3 equipment.";
		expect(extractDataVolumeFromContent(content)).toBe(18);
	});
});

describe("extractPeriodFromContent", () => {
	it("extracts date range format", () => {
		expect(
			extractPeriodFromContent("Date Range: 2024-01-01 to 2024-01-31")
		).toContain("2024-01-01");
	});
	it("extracts from external ID format", () => {
		expect(
			extractPeriodFromContent("test_report_2024-01-01_2024-01-31")
		).toContain("2024-01-01");
	});
	it("returns empty string when no match", () => {
		expect(extractPeriodFromContent("no dates")).toBe("");
	});
});

describe("extractDataTypesFromContent", () => {
	it("detects data types from content", () => {
		const types = extractDataTypesFromContent("Assets (10). Files (5).");
		expect(types).toContain("Assets");
		expect(types).toContain("Files");
	});
});

describe("getScoreBadgeVariant", () => {
	it("returns success for >= 90", () => {
		expect(getScoreBadgeVariant(90)).toBe("success");
	});
	it("returns warning for >= 70", () => {
		expect(getScoreBadgeVariant(75)).toBe("warning");
	});
	it("returns error for < 70", () => {
		expect(getScoreBadgeVariant(50)).toBe("error");
	});
});

describe("vividScoreBadgeClassName", () => {
	// C40: emerald-600 / amber-600 with white text measured 3.65 / 3.57 (need 4.5).
	it("uses Aura success tokens (not emerald) for success", () => {
		const cls = vividScoreBadgeClassName("success");
		expect(cls).toContain("bg-success-foreground");
		expect(cls).toContain("text-success-background");
		expect(cls).not.toMatch(/emerald|text-white/);
	});
	it("uses Aura warning tokens (not amber) for warning", () => {
		const cls = vividScoreBadgeClassName("warning");
		expect(cls).toContain("bg-warning-foreground");
		expect(cls).toContain("text-warning-background");
		expect(cls).not.toMatch(/amber|text-white/);
	});
	it("returns red for error", () => {
		expect(vividScoreBadgeClassName("error")).toContain("red");
	});
});

describe("getScoreCategory", () => {
	it("returns excellent for >= 90", () => {
		expect(getScoreCategory(90)).toBe("excellent");
	});
	it("returns good for >= 70", () => {
		expect(getScoreCategory(70)).toBe("good");
	});
	it("returns poor for < 70", () => {
		expect(getScoreCategory(69)).toBe("poor");
	});
});

describe("calculateTestReportStats", () => {
	it("returns zeros for empty reports", () => {
		const stats = calculateTestReportStats([]);
		expect(stats.totalTests).toBe(0);
		expect(stats.averageScore).toBe(0);
	});

	it("computes stats from report instances", () => {
		const reports: SummaryInstance[] = [
			{
				externalId: "r1",
				space: "s",
				createdTime: 1,
				properties: {
					"cdf_cdm/CogniteFile/v1": {
						content: "Similarity Score: 80/100. Assets: 10. Files: 5.",
					},
				},
			},
			{
				externalId: "r2",
				space: "s",
				createdTime: 2,
				properties: {
					"cdf_cdm/CogniteFile/v1": {
						content: "Similarity Score: 100/100. Assets: 20.",
					},
				},
			},
		];
		const stats = calculateTestReportStats(reports);
		expect(stats.totalTests).toBe(2);
		expect(stats.averageScore).toBe(90);
	});
});

describe("extractTestReportData", () => {
	it("extracts name, content, score, date from report", () => {
		const report: SummaryInstance = {
			externalId: "test_1",
			space: "s",
			createdTime: Date.now(),
			properties: {
				"cdf_cdm/CogniteFile/v1": {
					name: "Report 1",
					content: "Similarity Score: 85/100. Data Accuracy: 90/100.",
				},
			},
		};
		const data = extractTestReportData(report, "Jan 1, 2024");
		expect(data.name).toBe("Report 1");
		expect(data.content).toContain("85");
		expect(data.score).toBe(85);
		expect(data.date).toBe("Jan 1, 2024");
	});

	it("returns accuracy: null when no accuracy line is present", () => {
		const report: SummaryInstance = {
			externalId: "test_no_acc",
			space: "s",
			createdTime: Date.now(),
			properties: {
				"cdf_cdm/CogniteFile/v1": {
					name: "Report No Accuracy",
					content: "Similarity Score: 85/100.",
				},
			},
		};
		const data = extractTestReportData(report, "Jan 1, 2024");
		expect(data.score).toBe(85);
		expect(data.accuracy).toBeNull();
	});
});
