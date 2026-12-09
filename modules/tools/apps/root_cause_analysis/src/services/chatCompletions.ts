/**
 * CDF Chat Completions API (OpenAI-compatible).
 */

import type { CogniteClient } from "@cognite/sdk";

import { resolveAppConfig } from "@/app-config/load";
import { aiPath, authenticatedPost } from "@/services/cdfHttp";
import { cdfTaskRunner } from "@/shared/utils/semaphore";

interface ChatCompletionMessage {
	role: "user" | "assistant" | "system";
	content: string;
}

export interface CallChatCompletionsOptions {
	messages: ChatCompletionMessage[];
	maxCompletionTokens?: number;
	temperature?: number;
	model?: string;
	stream?: boolean;
}

interface ChatCompletionResponse {
	choices?: Array<{
		message?: { content?: string };
	}>;
}

export async function callChatCompletions(
	client: CogniteClient,
	project: string,
	options: CallChatCompletionsOptions
): Promise<string> {
	const { llm } = resolveAppConfig();
	const path = aiPath(project, "openai/chat/completions");
	const model = options.model ?? llm.model;

	const body: Record<string, unknown> = {
		messages: options.messages,
		temperature: options.temperature ?? llm.defaults.temperature,
		stream: options.stream ?? false,
		max_completion_tokens:
			options.maxCompletionTokens ?? llm.defaults.maxCompletionTokens,
	};

	if (model) {
		body.model = model;
	}

	const response = await cdfTaskRunner.schedule(() =>
		authenticatedPost<ChatCompletionResponse>(client, path, {
			data: body,
		})
	);

	const content = response.data.choices?.[0]?.message?.content;
	if (!content?.trim()) {
		throw new Error("No response content received from chat completions");
	}

	return content;
}
