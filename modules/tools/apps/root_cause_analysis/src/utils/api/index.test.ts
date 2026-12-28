import { describe, expect, it, vi } from "vitest";

import { aiPath, getClientConfig } from "@/services/cdfHttp";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import { buildChatCompletionsPath } from "@/utils/api";

describe(getClientConfig.name, () => {
	it("reads base URL and headers from the SDK client after authentication", async () => {
		const client = createMockCogniteClient({
			authenticate: vi.fn().mockResolvedValue("token"),
			getBaseUrl: () => "https://custom.cognitedata.com",
			getDefaultRequestHeaders: () => ({ Authorization: "Bearer token" }),
		});

		await expect(getClientConfig(client)).resolves.toEqual({
			baseUrl: "https://custom.cognitedata.com",
			headers: { Authorization: "Bearer token" },
		});
		expect(client.authenticate).toHaveBeenCalledOnce();
	});

	it("authenticates before reading headers", async () => {
		const client = createMockCogniteClient({
			authenticate: vi.fn().mockResolvedValue("token"),
			getBaseUrl: () => "https://api.cognitedata.com",
			getDefaultRequestHeaders: () => ({}),
		});

		await getClientConfig(client);

		expect(client.authenticate).toHaveBeenCalledOnce();
	});
});

describe("API path builders", () => {
	it("builds the chat completions path for a project", () => {
		expect(buildChatCompletionsPath("test-project")).toBe(
			"/api/v1/projects/test-project/ai/openai/chat/completions"
		);
	});

	it("builds arbitrary AI paths via aiPath", () => {
		expect(aiPath("test-project", "agents/byids")).toBe(
			"/api/v1/projects/test-project/ai/agents/byids"
		);
	});
});
