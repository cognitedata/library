import { afterEach, describe, expect, it, vi } from "vitest";
import { mockClient } from "../testing/mockFactories";
import {
	buildAgentChatUrl,
	buildAgentsListUrl,
	createCDFHeaders,
	downloadCdfFileText,
	getClientConfig,
} from "../utils/api";
import { resetCdfRequestGate } from "./cdf-request";

const makeClient = () =>
	mockClient({
		project: "test-project",
		getBaseUrl: () => "https://api.example.com",
		getDefaultRequestHeaders: () => ({
			Authorization: "Bearer token",
			"x-cdp-project": "test-project",
		}),
	});

describe("getClientConfig", () => {
	it("extracts baseUrl, headers, and project", () => {
		const config = getClientConfig(makeClient());
		expect(config.baseUrl).toBe("https://api.example.com");
		expect(config.project).toBe("test-project");
		expect(config.headers.Authorization).toBe("Bearer token");
	});
});

describe("buildAgentChatUrl", () => {
	it("builds the correct URL", () => {
		expect(buildAgentChatUrl("my-proj", "https://api.cdf.com")).toBe(
			"https://api.cdf.com/api/v1/projects/my-proj/ai/internal/agents/chat"
		);
	});
});

describe("buildAgentsListUrl", () => {
	it("builds the correct URL", () => {
		expect(buildAgentsListUrl("my-proj", "https://api.cdf.com")).toBe(
			"https://api.cdf.com/api/v1/projects/my-proj/ai/agents"
		);
	});
});

describe("createCDFHeaders", () => {
	it("merges base headers with content-type and cdf-version", () => {
		const headers = createCDFHeaders({ Authorization: "Bearer t" });
		expect(headers.Authorization).toBe("Bearer t");
		expect(headers["Content-Type"]).toBe("application/json");
		expect(headers["cdf-version"]).toBe("alpha");
	});

	it("allows custom content-type", () => {
		const headers = createCDFHeaders({}, "text/plain");
		expect(headers["Content-Type"]).toBe("text/plain");
	});
});

describe("downloadCdfFileText", () => {
	afterEach(() => {
		vi.useRealTimers();
		vi.unstubAllGlobals();
		resetCdfRequestGate();
	});

	it("returns null when files array is empty", async () => {
		const client = mockClient({
			files: {
				retrieve: vi.fn().mockResolvedValue([]),
				getDownloadUrls: vi.fn(),
			},
		});

		const result = await downloadCdfFileText(client, "non-existent");
		expect(result).toBeNull();
		expect(client.files.getDownloadUrls).not.toHaveBeenCalled();
	});

	it("returns null when file has no id", async () => {
		const client = mockClient({
			files: {
				retrieve: vi.fn().mockResolvedValue([{ externalId: "f1" }]),
				getDownloadUrls: vi.fn(),
			},
		});

		expect(await downloadCdfFileText(client, "f1")).toBeNull();
	});

	it("returns null when no downloadUrl in links", async () => {
		const client = mockClient({
			files: {
				retrieve: vi.fn().mockResolvedValue([{ id: 42 }]),
				getDownloadUrls: vi.fn().mockResolvedValue([{}]),
			},
		});

		expect(await downloadCdfFileText(client, "f1")).toBeNull();
	});

	it("fetches and returns file text content", async () => {
		vi.stubGlobal(
			"fetch",
			vi.fn().mockResolvedValue({
				ok: true,
				text: () => Promise.resolve("file content"),
			})
		);

		const client = mockClient({
			files: {
				retrieve: vi.fn().mockResolvedValue([{ id: 99 }]),
				getDownloadUrls: vi
					.fn()
					.mockResolvedValue([{ downloadUrl: "https://cdn.example.com/file" }]),
			},
		});

		expect(await downloadCdfFileText(client, "my-file")).toBe("file content");
	});

	it("throws when download response is not ok", async () => {
		vi.stubGlobal(
			"fetch",
			vi.fn().mockResolvedValue({
				ok: false,
				status: 403,
			})
		);

		const client = mockClient({
			files: {
				retrieve: vi.fn().mockResolvedValue([{ id: 99 }]),
				getDownloadUrls: vi
					.fn()
					.mockResolvedValue([{ downloadUrl: "https://cdn.example.com/file" }]),
			},
		});

		await expect(downloadCdfFileText(client, "my-file")).rejects.toThrow(
			"HTTP 403"
		);
	});

	it("returns null when retrieve reports the file is missing", async () => {
		const client = mockClient({
			files: {
				retrieve: vi.fn().mockRejectedValue({ status: 404 }),
				getDownloadUrls: vi.fn(),
			},
		});

		expect(await downloadCdfFileText(client, "missing")).toBeNull();
		expect(client.files.getDownloadUrls).not.toHaveBeenCalled();
	});

	it("retries retrieve and the download fetch on HTTP 429", async () => {
		vi.useFakeTimers();
		const fetchMock = vi
			.fn()
			.mockResolvedValueOnce({
				status: 429,
				ok: false,
				headers: { get: () => "0" },
			})
			.mockResolvedValueOnce({
				ok: true,
				status: 200,
				headers: { get: () => null },
				text: () => Promise.resolve("file content"),
			});
		vi.stubGlobal("fetch", fetchMock);

		const retrieve = vi
			.fn()
			.mockRejectedValueOnce({ status: 429, headers: { "retry-after": "0" } })
			.mockResolvedValueOnce([{ id: 99 }]);
		const client = mockClient({
			files: {
				retrieve,
				getDownloadUrls: vi
					.fn()
					.mockResolvedValue([{ downloadUrl: "https://cdn.example.com/file" }]),
			},
		});

		const pending = downloadCdfFileText(client, "my-file");
		await vi.runAllTimersAsync();

		await expect(pending).resolves.toBe("file content");
		expect(retrieve).toHaveBeenCalledTimes(2);
		expect(fetchMock).toHaveBeenCalledTimes(2);
	});
});
