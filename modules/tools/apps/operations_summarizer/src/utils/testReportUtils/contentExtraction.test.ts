import { describe, expect, it } from "vitest";
import { extractDataVolumeFromContent } from "./contentExtraction";

describe("extractDataVolumeFromContent (C14)", () => {
	it("sums identical counts across distinct data types without Set deduplication", () => {
		const content = "Assets: 5\nFiles: 5\nEquipment: 5\n";
		expect(extractDataVolumeFromContent(content)).toBe(15);
	});

	it("does not double-count overlapping patterns for the same data type", () => {
		const content =
			"**Assets**: 10\nFound 10 assets in range.\n**Files**: 10\n";
		expect(extractDataVolumeFromContent(content)).toBe(20);
	});

	it("prefers explicit Total Data when present", () => {
		expect(
			extractDataVolumeFromContent("Total Data: 42\nAssets: 5\nFiles: 5")
		).toBe(42);
	});
});
