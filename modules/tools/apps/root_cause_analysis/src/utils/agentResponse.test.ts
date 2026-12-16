import { describe, expect, it } from "vitest";

import { parseJsonFromAgentResponse, toError } from "@/utils/agentResponse";

describe(parseJsonFromAgentResponse.name, () => {
	it("parses JSON embedded in agent text", () => {
		const result = parseJsonFromAgentResponse<{ files: string[] }>(
			'Here is the result:\n{"files":["file-1"]}\nDone.'
		);

		expect(result).toEqual({ files: ["file-1"] });
	});

	it("parses plain JSON payloads", () => {
		expect(parseJsonFromAgentResponse<number[]>(" [1, 2] ")).toEqual([1, 2]);
	});

	it("parses fenced JSON followed by trailing prose containing a brace", () => {
		const result = parseJsonFromAgentResponse<{
			files: Array<{ space: string; externalId: string; name: string }>;
		}>(
			'```json\n{"files":[{"space":"s","externalId":"f1","name":"Manual"}]}\n```\nNote: see {appendix} for details.'
		);

		expect(result).toEqual({
			files: [{ space: "s", externalId: "f1", name: "Manual" }],
		});
	});

	it("handles nested braces and braces inside string literals", () => {
		const result = parseJsonFromAgentResponse<{
			outer: { inner: string; note: string };
		}>('Prefix {"outer":{"inner":"a}","note":"{b}"}} trailing {extra}');

		expect(result).toEqual({ outer: { inner: "a}", note: "{b}" } });
	});

	it("returns null on unparseable text", () => {
		expect(
			parseJsonFromAgentResponse("I could not find any data {sorry}")
		).toBeNull();
		expect(parseJsonFromAgentResponse("no json here")).toBeNull();
	});

	it("picks the last valid JSON object when prose contains an earlier example object", () => {
		const result = parseJsonFromAgentResponse<{
			files: Array<{ space: string; externalId: string }>;
		}>(
			'Example shape {"note":1}. Result: {"files":[{"space":"s","externalId":"f1"}]}'
		);

		expect(result).toEqual({
			files: [{ space: "s", externalId: "f1" }],
		});
	});
});

describe(toError.name, () => {
	it("returns Error instances unchanged", () => {
		const error = new Error("boom");
		expect(toError(error)).toBe(error);
	});

	it("wraps non-error values", () => {
		expect(toError("network down").message).toBe("network down");
	});
});
