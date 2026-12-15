import type { CogniteClient } from "@cognite/sdk";
import { describe, expect, it, vi } from "vitest";
import {
  CDFAPIError,
  CDF_API_VERSION,
  MAX_MESSAGES_PER_TURN,
  buildAgentChatUrl,
  createAuthorizedHeaders,
  createCDFHeaders,
  getAgentAPIBaseUrl,
  getClientConfig,
  getDefaultCdfBaseUrl,
  handleAPIResponse,
  parseSSELine,
  parseSSEStream,
} from "./index";

describe("api constants", () => {
  it("exports expected constant values", () => {
    expect(CDF_API_VERSION).toBe("alpha");
    expect(getDefaultCdfBaseUrl()).toBe("https://api.cognitedata.com");
    expect(MAX_MESSAGES_PER_TURN).toBe(100);
  });
});

describe("getClientConfig", () => {
  it("uses SDK helper methods when present", () => {
    const client = {
      getBaseUrl: () => "https://custom.cognite.com",
      getDefaultRequestHeaders: () => ({ "x-test": "1" }),
    } as unknown as CogniteClient;

    expect(getClientConfig(client)).toEqual({
      baseUrl: "https://custom.cognite.com",
      headers: { "x-test": "1" },
    });
  });

  it("falls back to defaults when helpers are missing", () => {
    const client = {} as CogniteClient;
    expect(getClientConfig(client)).toEqual({
      baseUrl: getDefaultCdfBaseUrl(),
      headers: {},
    });
  });
});

describe("getAgentAPIBaseUrl", () => {
  it("returns baseUrl from client config", () => {
    const client = {
      getBaseUrl: () => "https://cluster.cognite.com",
    } as unknown as CogniteClient;
    expect(getAgentAPIBaseUrl(client)).toBe("https://cluster.cognite.com");
  });
});

describe("URL builders", () => {
  const baseUrl = "https://api.cognitedata.com";

  it("buildAgentChatUrl composes agent chat endpoint", () => {
    expect(buildAgentChatUrl({ project: "my-project", baseUrl })).toBe(
      `${baseUrl}/api/v1/projects/my-project/ai/internal/agents/chat`
    );
  });
});

describe("header builders", () => {
  it("createCDFHeaders merges base headers and cdf-version", () => {
    expect(createCDFHeaders({ Authorization: "Bearer t" })).toEqual({
      Authorization: "Bearer t",
      "Content-Type": "application/json",
      "cdf-version": CDF_API_VERSION,
    });
  });

  it("createCDFHeaders accepts custom content type", () => {
    expect(createCDFHeaders({}, "text/plain")).toMatchObject({
      "Content-Type": "text/plain",
      "cdf-version": CDF_API_VERSION,
    });
  });

  it("createAuthorizedHeaders adds bearer token and cdf-version", () => {
    expect(createAuthorizedHeaders("token-123", { "x-app": "bp" })).toEqual({
      "x-app": "bp",
      "Content-Type": "application/json",
      Authorization: "Bearer token-123",
      "cdf-version": CDF_API_VERSION,
    });
  });
});

describe("parseSSELine", () => {
  it("returns null for non-data lines", () => {
    expect(parseSSELine("event: message")).toBeNull();
    expect(parseSSELine("")).toBeNull();
  });

  it("parses [DONE] as done event", () => {
    expect(parseSSELine("data: [DONE]")).toEqual({ type: "done" });
  });

  it("returns null for invalid JSON", () => {
    expect(parseSSELine("data: {not-json")).toBeNull();
  });

  it("returns null when response field is missing", () => {
    expect(parseSSELine('data: {"foo":1}')).toBeNull();
  });

  it("parses progress, chunk, result, and error events", () => {
    const progress = parseSSELine('data: {"response":{"type":"progress","content":"Thinking..."}}');
    expect(progress).toMatchObject({ type: "progress", content: "Thinking..." });

    const chunk = parseSSELine('data: {"response":{"type":"responseChunk","content":"Hello"}}');
    expect(chunk).toMatchObject({ type: "responseChunk", content: "Hello" });

    const result = parseSSELine('data: {"response":{"type":"result","messages":[]},"extra":true}');
    expect(result).toMatchObject({ type: "result", messages: [] });
    expect(result?.data).toEqual({ response: { type: "result", messages: [] }, extra: true });

    const error = parseSSELine('data: {"response":{"type":"error","content":"fail"}}');
    expect(error).toMatchObject({ type: "error", content: "fail" });
  });
});

function sseResponse(chunks: string[]): Response {
  const encoder = new TextEncoder();
  let index = 0;
  const stream = new ReadableStream({
    pull(controller) {
      if (index < chunks.length) {
        controller.enqueue(encoder.encode(chunks[index++]));
      } else {
        controller.close();
      }
    },
  });
  return new Response(stream);
}

describe("parseSSEStream", () => {
  it("throws when response body is not readable", async () => {
    const response = new Response(null);
    await expect(parseSSEStream(response)).rejects.toThrow("Response body is not readable");
  });

  it("parses events across chunked lines and invokes callbacks", async () => {
    const onProgress = vi.fn();
    const onChunk = vi.fn();
    const onEvent = vi.fn();

    const response = sseResponse([
      'data: {"response":{"type":"progress","content":"Step 1"}}\n',
      'data: {"response":{"type":"responseChunk","content":"Hi"}}\n',
      'data: {"response":{"type":"result","answer":42}}\n',
    ]);

    const result = await parseSSEStream<{ answer: number }>(response, {
      onProgress,
      onChunk,
      onEvent,
    });

    expect(onProgress).toHaveBeenCalledWith("Step 1");
    expect(onChunk).toHaveBeenCalledWith("Hi");
    expect(onEvent).toHaveBeenCalledTimes(3);
    expect(result.finalResponse).toEqual({
      response: { type: "result", answer: 42 },
    });
    expect(result.events.map((e) => e.type)).toEqual(["progress", "responseChunk", "result"]);
  });

  it("buffers incomplete lines between chunks", async () => {
    const response = sseResponse([
      'data: {"response":{"type":"progress","content":"Part',
      'ial"}}\n',
    ]);

    const onProgress = vi.fn();
    await parseSSEStream(response, { onProgress });
    expect(onProgress).toHaveBeenCalledWith("Partial");
  });

  it("stops reading after done event", async () => {
    const response = sseResponse([
      'data: {"response":{"type":"progress","content":"A"}}\n',
      "data: [DONE]\n",
      'data: {"response":{"type":"progress","content":"B"}}\n',
    ]);

    const onProgress = vi.fn();
    const result = await parseSSEStream(response, { onProgress });
    expect(onProgress).toHaveBeenCalledTimes(1);
    expect(result.events.some((e) => e.type === "done")).toBe(true);
  });
});

describe("CDFAPIError", () => {
  it("sets name, message, status, statusText, and body", () => {
    const err = new CDFAPIError("failed", 403, "Forbidden", { code: "denied" });
    expect(err.name).toBe("CDFAPIError");
    expect(err.message).toBe("failed");
    expect(err.status).toBe(403);
    expect(err.statusText).toBe("Forbidden");
    expect(err.body).toEqual({ code: "denied" });
  });
});

describe("handleAPIResponse", () => {
  it("does not throw for ok responses", async () => {
    await expect(handleAPIResponse(new Response("ok", { status: 200 }))).resolves.toBeUndefined();
  });

  it("throws CDFAPIError with JSON body when response is not ok", async () => {
    const response = new Response(JSON.stringify({ error: "bad" }), {
      status: 400,
      statusText: "Bad Request",
    });

    await expect(handleAPIResponse(response)).rejects.toMatchObject({
      name: "CDFAPIError",
      status: 400,
      statusText: "Bad Request",
      body: { error: "bad" },
    });
  });

  it("falls back to text body when JSON parse fails", async () => {
    const response = {
      ok: false,
      status: 500,
      statusText: "Server Error",
      json: vi.fn().mockRejectedValue(new Error("not json")),
      text: vi.fn().mockResolvedValue("plain error"),
    } as unknown as Response;

    await expect(handleAPIResponse(response)).rejects.toMatchObject({
      status: 500,
      body: "plain error",
    });
  });

  it("uses null body when json and text reads fail", async () => {
    const response = {
      ok: false,
      status: 502,
      statusText: "Bad Gateway",
      json: vi.fn().mockRejectedValue(new Error("no json")),
      text: vi.fn().mockRejectedValue(new Error("no text")),
    } as unknown as Response;

    await expect(handleAPIResponse(response)).rejects.toMatchObject({
      status: 502,
      body: null,
    });
  });
});
