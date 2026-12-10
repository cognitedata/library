import { describe, expect, it, vi } from "vitest";

import { authenticatedPost, getClientConfig } from "@/services/cdfHttp";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";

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

describe(authenticatedPost.name, () => {
	it("authenticates before posting to CDF", async () => {
		const authenticate = vi.fn().mockResolvedValue("token");
		const post = vi.fn().mockResolvedValue({ data: { ok: true } });
		const client = createMockCogniteClient({
			authenticate,
			post,
		});

		await authenticatedPost(
			client,
			"/api/v1/projects/test-project/ai/agents/byids",
			{
				data: { items: [{ externalId: "agent_rca_analysis" }] },
				headers: { "cdf-version": "beta" },
			}
		);

		expect(authenticate).toHaveBeenCalledOnce();
		expect(post).toHaveBeenCalledWith(
			"/api/v1/projects/test-project/ai/agents/byids",
			{
				data: { items: [{ externalId: "agent_rca_analysis" }] },
				headers: { "cdf-version": "beta" },
			}
		);
	});

	it("forwards responseType to client.post", async () => {
		const post = vi.fn().mockResolvedValue({ data: "text" });
		const client = createMockCogniteClient({ post });

		await authenticatedPost(client, "/path", { responseType: "text" });

		expect(post).toHaveBeenCalledWith("/path", { responseType: "text" });
	});
});
