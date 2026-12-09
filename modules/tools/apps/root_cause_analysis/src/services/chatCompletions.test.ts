import { type CogniteClient, HttpError } from "@cognite/sdk";
import { afterEach, describe, expect, it, vi } from "vitest";

import { createMockAppConfig } from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import { callChatCompletions } from "@/services/chatCompletions";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import { buildChatCompletionsPath } from "@/utils/api";

afterEach(() => {
	installAppConfig(createMockAppConfig());
	vi.restoreAllMocks();
});

describe(callChatCompletions.name, () => {
	it("posts with default options and returns the first choice content", async () => {
		const authenticate = vi.fn().mockResolvedValue("token");
		const post = vi.fn().mockResolvedValue({
			data: {
				choices: [{ message: { content: "Root cause identified." } }],
			},
		});
		const client = createMockCogniteClient({ authenticate, post });
		const messages = [
			{ role: "user" as const, content: "Analyze pump failure" },
		];

		const result = await callChatCompletions(client, "my-project", {
			messages,
		});

		expect(result).toBe("Root cause identified.");
		expect(authenticate).toHaveBeenCalledOnce();
		expect(post).toHaveBeenCalledWith(buildChatCompletionsPath("my-project"), {
			data: {
				messages,
				temperature: 1,
				stream: false,
				max_completion_tokens: 20000,
			},
		});
	});

	it("forwards custom temperature, stream, maxCompletionTokens, and model", async () => {
		const post = vi.fn().mockResolvedValue({
			data: {
				choices: [{ message: { content: "Summary" } }],
			},
		});
		const client = createMockCogniteClient({ post });
		const messages = [
			{ role: "system" as const, content: "Be concise." },
			{ role: "user" as const, content: "Summarize" },
		];

		const result = await callChatCompletions(client, "prod-project", {
			messages,
			temperature: 0.2,
			stream: true,
			maxCompletionTokens: 512,
			model: "gpt-4o",
		});

		expect(result).toBe("Summary");
		expect(post).toHaveBeenCalledWith(
			buildChatCompletionsPath("prod-project"),
			{
				data: {
					messages,
					temperature: 0.2,
					stream: true,
					max_completion_tokens: 512,
					model: "gpt-4o",
				},
			}
		);
	});

	it.each([
		{ label: "missing choices", data: {} },
		{ label: "empty choices", data: { choices: [] } },
		{ label: "missing message content", data: { choices: [{ message: {} }] } },
		{
			label: "whitespace-only content",
			data: { choices: [{ message: { content: "   \n\t " } }] },
		},
	])("throws when response has $label", async ({ data }) => {
		const post = vi.fn().mockResolvedValue({ data });
		const client = createMockCogniteClient({ post });

		await expect(
			callChatCompletions(client, "test-project", {
				messages: [{ role: "user", content: "Hello" }],
			})
		).rejects.toThrow("No response content received from chat completions");
	});

	it("propagates errors from the HTTP post call", async () => {
		const post = vi.fn().mockRejectedValue(new Error("Upstream 502"));
		const client = createMockCogniteClient({ post });

		await expect(
			callChatCompletions(client, "test-project", {
				messages: [{ role: "user", content: "Hello" }],
			})
		).rejects.toThrow("Upstream 502");
	});

	it("schedules through cdfTaskRunner and retries a 429 once then succeeds", async () => {
		const scheduleSpy = vi.spyOn(cdfTaskRunner, "schedule");
		const post = vi
			.fn()
			.mockRejectedValueOnce(
				new HttpError(
					429,
					{ error: { code: 429, message: "Too Many Requests" } },
					{ "retry-after": "0" }
				)
			)
			.mockResolvedValue({
				data: { choices: [{ message: { content: "{}" } }] },
			});
		const client = createMockCogniteClient({
			post: post as CogniteClient["post"],
		});

		await expect(
			callChatCompletions(client, "proj", {
				messages: [{ role: "user", content: "hi" }],
			})
		).resolves.toBe("{}");
		expect(scheduleSpy).toHaveBeenCalled();
		expect(post).toHaveBeenCalledTimes(2);
	});

	it("reads maxCompletionTokens, temperature, and optional model from config.llm.defaults", async () => {
		const base = createMockAppConfig();
		installAppConfig(
			createMockAppConfig({
				llm: {
					...base.llm,
					model: "custom-llm-model",
					defaults: { maxCompletionTokens: 4321, temperature: 0.42 },
				},
			})
		);
		const post = vi.fn().mockResolvedValue({
			data: { choices: [{ message: { content: "ok" } }] },
		});
		const client = createMockCogniteClient({ post });
		const messages = [{ role: "user" as const, content: "Hello" }];

		await callChatCompletions(client, "my-project", { messages });

		expect(post).toHaveBeenCalledWith(buildChatCompletionsPath("my-project"), {
			data: {
				messages,
				temperature: 0.42,
				stream: false,
				max_completion_tokens: 4321,
				model: "custom-llm-model",
			},
		});
	});
});
