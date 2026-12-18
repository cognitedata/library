import type { CogniteClient } from "@cognite/sdk";

import { resolveAppConfig } from "@/app-config/load";
import type { AppConfig } from "@/app-config/types";
import { callChatCompletions } from "@/services/chatCompletions";
import { parseJsonFromAgentResponse } from "@/utils/agentResponse";

export interface CallJsonCompletionOptions<T> {
	maxTokens: number;
	temperature: number;
	parse: (raw: unknown) => T;
	config?: AppConfig;
}

export async function callJsonCompletion<T>(
	client: CogniteClient,
	project: string,
	prompt: string,
	options: CallJsonCompletionOptions<T>
): Promise<T> {
	const { prompts } = resolveAppConfig(options.config);

	const requestOnce = async (extraInstruction?: string): Promise<T> => {
		const content = await callChatCompletions(client, project, {
			messages: [
				{ role: "system", content: prompts.jsonOnlySystem },
				{
					role: "user",
					content: extraInstruction
						? `${prompt}\n\n${extraInstruction}`
						: prompt,
				},
			],
			maxCompletionTokens: options.maxTokens,
			temperature: options.temperature,
		});
		const raw = parseJsonFromAgentResponse(content);
		if (raw === null) {
			throw new Error("No JSON object found in LLM response");
		}
		return options.parse(raw);
	};

	try {
		return await requestOnce();
	} catch {
		return await requestOnce(prompts.jsonRetry);
	}
}
