import { describe, expect, it } from "vitest";

import { getAppConfig } from "@/app-config/load";
import {
	buildRcaPaiaResourceText,
	buildRcaPaiaVisibleSeedMessage,
} from "./rcaPaiaContext";

const { askAtlasContextPrefix, askAtlasContextSuffix, askAtlasSeedMessage } =
	getAppConfig().prompts;

describe(buildRcaPaiaResourceText.name, () => {
	it("wraps the RCA report with the configured Ask Atlas prefix and suffix", () => {
		const rcaText = "# Executive Summary\n\nBearing wear.";
		const text = buildRcaPaiaResourceText(rcaText);

		expect(text.startsWith(askAtlasContextPrefix)).toBe(true);
		expect(text).toContain(rcaText);
		expect(text.endsWith(askAtlasContextSuffix)).toBe(true);
		expect(text).toContain("--- RCA REPORT ---");
		expect(text).toContain("--- END RCA REPORT ---");
	});

	it("trims surrounding whitespace from the report body", () => {
		const text = buildRcaPaiaResourceText("  \n# Summary\n  ");
		expect(text).toContain("# Summary");
		expect(text).not.toContain("  \n# Summary\n  ");
	});

	it("throws when the report text is empty", () => {
		expect(() => buildRcaPaiaResourceText("")).toThrow(/required/i);
		expect(() => buildRcaPaiaResourceText("   ")).toThrow(/required/i);
	});
});

describe(buildRcaPaiaVisibleSeedMessage.name, () => {
	it("returns a short visible seed without embedding the report body", () => {
		const message = buildRcaPaiaVisibleSeedMessage();
		expect(message).toBe(askAtlasSeedMessage);
		expect(message).not.toContain("--- RCA REPORT ---");
	});
});
