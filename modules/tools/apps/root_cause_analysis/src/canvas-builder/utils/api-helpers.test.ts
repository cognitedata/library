import { afterEach, describe, expect, it, vi } from "vitest";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";

import { cdfApiFetch, parseJsonResponse } from "./api-helpers";

afterEach(() => {
	vi.restoreAllMocks();
	vi.unstubAllGlobals();
});

describe("cdfApiFetch", () => {
	it("authenticates and passes token in Authorization header", async () => {
		const mockClient = createMockCogniteClient({
			authenticate: vi.fn().mockResolvedValue("test-token-abc"),
		});

		const mockFetch = vi
			.fn()
			.mockResolvedValue(new Response("{}", { status: 200 }));
		vi.stubGlobal("fetch", mockFetch);

		await cdfApiFetch(mockClient, "https://api.example.com/endpoint");

		const [, options] = mockFetch.mock.calls[0] as [string, RequestInit];
		const headers = options.headers as Record<string, string>;
		expect(headers.Authorization).toBe("Bearer test-token-abc");
		expect(headers["Content-Type"]).toBe("application/json");
		expect(headers["cdf-version"]).toBe("20250919-alpha");

		vi.unstubAllGlobals();
	});

	it("passes additional headers alongside auth headers", async () => {
		const mockClient = createMockCogniteClient({
			authenticate: vi.fn().mockResolvedValue("tok"),
		});

		const mockFetch = vi
			.fn()
			.mockResolvedValue(new Response("{}", { status: 200 }));
		vi.stubGlobal("fetch", mockFetch);

		await cdfApiFetch(mockClient, "https://api.example.com/ep", {
			method: "POST",
			headers: { "X-Custom": "value" },
		});

		const [, options] = mockFetch.mock.calls[0] as [string, RequestInit];
		const headers = options.headers as Record<string, string>;
		expect(headers["X-Custom"]).toBe("value");
		expect(options.method).toBe("POST");

		vi.unstubAllGlobals();
	});

	it("schedules through cdfTaskRunner and retries 429 responses", async () => {
		const scheduleSpy = vi.spyOn(cdfTaskRunner, "schedule");
		const mockClient = createMockCogniteClient({
			authenticate: vi.fn().mockResolvedValue("tok"),
		});
		const mockFetch = vi
			.fn()
			.mockResolvedValueOnce(
				new Response("rate limited", {
					status: 429,
					headers: { "Retry-After": "0" },
				})
			)
			.mockResolvedValueOnce(new Response('{"ok":true}', { status: 200 }));
		vi.stubGlobal("fetch", mockFetch);

		const response = await cdfApiFetch(
			mockClient,
			"https://api.cognitedata.com/api/v1/projects/p",
			{ method: "GET" }
		);

		expect(scheduleSpy).toHaveBeenCalled();
		expect(mockFetch).toHaveBeenCalledTimes(2);
		expect(response.status).toBe(200);
	});
});

describe("parseJsonResponse", () => {
	it("parses JSON from successful response", async () => {
		const response = new Response(JSON.stringify({ value: 42 }), {
			status: 200,
		});
		const result = await parseJsonResponse<{ value: number }>(response);
		expect(result.value).toBe(42);
	});

	it("throws on non-OK response", async () => {
		const response = new Response("Not Found", {
			status: 404,
			statusText: "Not Found",
		});
		await expect(parseJsonResponse(response)).rejects.toThrow(
			"API request failed"
		);
		await expect(parseJsonResponse(response)).rejects.toThrow("404");
	});
});
