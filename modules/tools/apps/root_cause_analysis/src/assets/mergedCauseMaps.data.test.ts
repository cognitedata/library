import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { expandCauseMaps } from "@/services/agent/navigateCauseMap";

const EXPECTED_CANONICAL_SHA256 =
	"3509b530af0528f08c067128e021a8c58b1015b9f1edba6056d37d71ecbd61b8";
const DATA_PATH = join(
	dirname(fileURLToPath(import.meta.url)),
	"merged_cause_maps.json"
);

describe("merged_cause_maps.json", () => {
	it("preserves exact canonical JSON content when expanded", () => {
		const canonical = JSON.stringify(expandCauseMaps());
		const hash = createHash("sha256").update(canonical).digest("hex");

		expect(hash).toBe(EXPECTED_CANONICAL_SHA256);
	});

	it("stays within normalized line count", () => {
		const raw = readFileSync(DATA_PATH, "utf8");
		const lineCount = raw.split(/\r?\n/).length;

		expect(lineCount).toBeLessThanOrEqual(1000);
	});
});
