import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
	createMockAppConfig,
	createMockAppConfigWithPrompts,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import { callJsonCompletion } from "@/services/callJsonCompletion";

const mockCallChatCompletions = vi.fn();

// Isolates JSON completion retry logic from real chat completions HTTP calls
vi.mock("@/services/chatCompletions", () => ({
	callChatCompletions: (...args: unknown[]) => mockCallChatCompletions(...args),
}));

beforeEach(() => {
	mockCallChatCompletions.mockReset();
});

afterEach(() => {
	installAppConfig(createMockAppConfig());
});

describe(callJsonCompletion.name, () => {
	it("sends system prompt from prompts.jsonOnlySystem and parses valid JSON", async () => {
		installAppConfig(
			createMockAppConfigWithPrompts({
				jsonOnlySystem: "Custom JSON-only system instruction.",
			})
		);
		mockCallChatCompletions.mockResolvedValue('{"value":42}');

		const result = await callJsonCompletion(
			{} as never,
			"proj",
			"Return a number",
			{
				maxTokens: 1000,
				temperature: 0,
				parse: (raw) => (raw as { value: number }).value,
			}
		);

		expect(result).toBe(42);
		expect(mockCallChatCompletions).toHaveBeenCalledOnce();
		expect(mockCallChatCompletions).toHaveBeenCalledWith({} as never, "proj", {
			messages: [
				{ role: "system", content: "Custom JSON-only system instruction." },
				{ role: "user", content: "Return a number" },
			],
			maxCompletionTokens: 1000,
			temperature: 0,
		});
	});

	it("retries once with prompts.jsonRetry when the first response is invalid JSON", async () => {
		installAppConfig(
			createMockAppConfigWithPrompts({
				jsonOnlySystem: "System JSON",
				jsonRetry: "Custom retry instruction.",
			})
		);
		mockCallChatCompletions
			.mockResolvedValueOnce("not json at all")
			.mockResolvedValueOnce('{"ok":true}');

		const result = await callJsonCompletion({} as never, "proj", "Prompt", {
			maxTokens: 500,
			temperature: 0,
			parse: (raw) => (raw as { ok: boolean }).ok,
		});

		expect(result).toBe(true);
		expect(mockCallChatCompletions).toHaveBeenCalledTimes(2);
		expect(mockCallChatCompletions).toHaveBeenNthCalledWith(
			2,
			{} as never,
			"proj",
			{
				messages: [
					{ role: "system", content: "System JSON" },
					{ role: "user", content: "Prompt\n\nCustom retry instruction." },
				],
				maxCompletionTokens: 500,
				temperature: 0,
			}
		);
	});
});
