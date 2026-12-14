import { latestRuleEvaluationAtom } from "@/Blueprint/Blueprint/state";
import {
  dispatchBlueprintClientTool,
  prefetchReportDisplayNames,
} from "@/Blueprint/agent/blueprintToolHandlers";
import { BLUEPRINT_REPORT_TOOLS } from "@/Blueprint/agent/blueprintTools";
import { activeBlueprintAtom } from "@/Blueprint/state";
import { USER_SESSION_FAILED_MESSAGE } from "@/services/atlas-agent/cdfHelper";
import { makeBlueprintComment, makeBlueprintDefinition } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import {
  defaultTestAppConfigValue,
  renderHookWithProviders,
} from "@/test-utils/renderWithProviders";
import type { CogniteClient } from "@cognite/sdk";
import { act } from "@testing-library/react";
import { useSetRecoilState } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  type AgentSession,
  type AgentSessionReply,
  EMPTY_AGENT_REPLY_ERROR,
  useAgentChat,
} from "./useAgentChat";

// Static tool helpers have no injection seam; stubbed to observe dispatch and skip CDF lookups.
vi.mock("@/Blueprint/agent/blueprintToolHandlers", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/Blueprint/agent/blueprintToolHandlers")>();
  return {
    ...actual,
    dispatchBlueprintClientTool: vi.fn(),
    prefetchReportDisplayNames: vi.fn(),
  };
});

type ClientToolCall = { name: string; arguments: string };

function agentTurn(text: string, toolCall?: ClientToolCall) {
  return {
    ok: true,
    headers: { get: () => "application/json" },
    json: async () => ({
      response: {
        type: "result",
        cursor: "cursor-1",
        messages: [
          {
            role: "agent",
            content: { type: "text", text },
            ...(toolCall
              ? { actions: [{ type: "clientTool", id: "action-1", clientTool: toolCall }] }
              : {}),
          },
        ],
      },
    }),
  };
}

function agentReply(messages: Array<Record<string, unknown>>) {
  return {
    ok: true,
    headers: { get: () => "application/json" },
    json: async () => ({ response: { type: "result", cursor: "cursor-1", messages } }),
  };
}

function sentMessage(fetchMock: ReturnType<typeof vi.fn>, call: number): string {
  return JSON.parse(fetchMock.mock.calls[call][1].body).messages[0].content.text;
}

async function send(session: AgentSession, text: string): Promise<AgentSessionReply> {
  let reply: AgentSessionReply = { success: false, error: "not sent" };
  await act(async () => {
    reply = await session.sendRawMessage(text);
  });
  return reply;
}

const sdk = createMockCogniteClient();
const blueprint = makeBlueprintDefinition({ name: "Plant A" });
const evaluation = [{ shapeKey: "shape-1", output: [], errors: [] }];
const buildContextPreamble = vi.fn((intent: string) => `[Context ${intent}]`);

function renderChat(options: Partial<Parameters<typeof useAgentChat>[0]> = {}) {
  const view = renderHookWithProviders(() => {
    const setBlueprint = useSetRecoilState(activeBlueprintAtom);
    const setEvaluation = useSetRecoilState(latestRuleEvaluationAtom);
    const chat = useAgentChat({
      sdk,
      agentId: "blueprint-agent",
      buildContextPreamble,
      ...options,
    });
    return { chat, setBlueprint, setEvaluation };
  });
  act(() => {
    view.result.current.setBlueprint(blueprint);
    view.result.current.setEvaluation(evaluation);
  });
  return view;
}

describe("useAgentChat sessions", () => {
  let fetchMock: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    fetchMock = vi.fn();
    vi.stubGlobal("fetch", fetchMock);
    vi.mocked(dispatchBlueprintClientTool).mockResolvedValue({ ok: true, text: "tool output" });
    vi.mocked(prefetchReportDisplayNames).mockResolvedValue({
      ts: new Map([["ts-1", "Pressure"]]),
      assets: new Map(),
    });
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.clearAllMocks();
  });

  it("sends the preamble only with the first message of each session", async () => {
    fetchMock.mockResolvedValue(agentTurn("Answer"));
    const { result } = renderChat();

    const session = result.current.chat.createSession([]);
    await send(session, "Summarize the comments");
    await send(session, "And the open ones?");
    await send(result.current.chat.createSession([]), "Fresh question");

    expect(sentMessage(fetchMock, 0)).toBe("[Context default]\n\nSummarize the comments");
    expect(sentMessage(fetchMock, 1)).toBe("And the open ones?");
    expect(sentMessage(fetchMock, 2)).toBe("[Context default]\n\nFresh question");
  });

  it("returns the cleaned agent reply and registers the session's client tools", async () => {
    fetchMock.mockResolvedValue(agentTurn("# Blueprint Report: Plant A"));
    const { result } = renderChat();

    const reply = await send(
      result.current.chat.createSession(BLUEPRINT_REPORT_TOOLS),
      "generate report"
    );

    expect(reply).toEqual({ success: true, text: "# Blueprint Report: Plant A" });
    const body = JSON.parse(fetchMock.mock.calls[0][1].body);
    expect(body.agentId).toBe("blueprint-agent");
    expect(
      body.actions.map((tool: { clientTool: { name: string } }) => tool.clientTool.name)
    ).toEqual(BLUEPRINT_REPORT_TOOLS.map((tool) => tool.clientTool.name));
  });

  it("routes client tools with the open blueprint and the prefetched report names", async () => {
    fetchMock
      .mockResolvedValueOnce(agentTurn("", { name: "get_comment_threads", arguments: "{}" }))
      .mockResolvedValueOnce(agentTurn("Done"));
    const comments = new Map([["shape-1", [makeBlueprintComment()]]]);
    const getLiveOrnateExport = vi.fn(() => []);
    const { result } = renderChat({
      getLiveOrnateExport,
      getOpenCommentRootsByShapeId: () => comments,
      getCommentResourceLabel: (shapeId) => `Label ${shapeId}`,
    });

    await send(result.current.chat.createSession(BLUEPRINT_REPORT_TOOLS), "generate report");

    expect(prefetchReportDisplayNames).toHaveBeenCalledWith(
      blueprint,
      sdk,
      defaultTestAppConfigValue.config
    );
    const [toolName, args, context] = vi.mocked(dispatchBlueprintClientTool).mock.calls[0];
    expect(toolName).toBe("get_comment_threads");
    expect(args).toEqual({});
    expect(context).toMatchObject({
      blueprint,
      evaluation,
      appDmConfig: defaultTestAppConfigValue.config,
      sdk,
      getLiveOrnateExport,
      reportDisplayNameCache: { ts: new Map([["ts-1", "Pressure"]]), assets: new Map() },
    });
    expect(context.getOpenCommentRootsByShapeId?.()).toBe(comments);
    expect(context.getCommentResourceLabel?.("shape-1")).toBe("Label shape-1");
    expect(sentMessage(fetchMock, 1)).toBe("tool output");
  });

  it("falls back to empty comment context when the page provides none", async () => {
    fetchMock
      .mockResolvedValueOnce(agentTurn("", { name: "get_comment_threads", arguments: "{}" }))
      .mockResolvedValueOnce(agentTurn("Done"));
    const { result } = renderChat();

    await send(result.current.chat.createSession([]), "Any discussion?");

    const context = vi.mocked(dispatchBlueprintClientTool).mock.calls[0][2];
    expect(prefetchReportDisplayNames).not.toHaveBeenCalled();
    expect(context.reportDisplayNameCache).toBeNull();
    expect(context.getOpenCommentRootsByShapeId?.()).toEqual(new Map());
    expect(context.getCommentResourceLabel?.("shape-1")).toBe("");
  });

  it("reports progress while the agent works and clears it afterwards", async () => {
    let resolveTurn: (value: ReturnType<typeof agentTurn>) => void = () => {};
    fetchMock.mockReturnValue(
      new Promise((resolve) => {
        resolveTurn = resolve;
      })
    );
    const { result } = renderChat();

    let pending: Promise<unknown> = Promise.resolve();
    act(() => {
      pending = result.current.chat.createSession([]).sendRawMessage("Hello");
    });
    expect(result.current.chat.progress).toBe("Agent thinking");

    await act(async () => {
      resolveTurn(agentTurn("Hi"));
      await pending;
    });
    expect(result.current.chat.progress).toBeNull();
  });

  it("takes the answer from the message that has text, not only the first one", async () => {
    fetchMock.mockResolvedValue(
      agentReply([
        { role: "agent", content: { type: "text", text: "" } },
        { role: "agent", content: { type: "text", text: "# Blueprint Report: Plant A" } },
      ])
    );
    const { result } = renderChat();

    const reply = await send(result.current.chat.createSession([]), "generate report");

    expect(reply).toEqual({ success: true, text: "# Blueprint Report: Plant A" });
  });

  it("turns a reply without text into an error and logs its shape, never the content", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    fetchMock
      .mockResolvedValueOnce(agentTurn("", { name: "get_comment_threads", arguments: "{}" }))
      .mockResolvedValueOnce(agentTurn("   "));
    const { result } = renderChat();

    const reply = await send(result.current.chat.createSession([]), "generate report");

    expect(reply).toEqual({ success: false, error: EMPTY_AGENT_REPLY_ERROR });
    expect(warn).toHaveBeenCalledWith("[agent]", "Atlas replied without any text", {
      turns: 2,
      messages: [{ role: "agent", textLength: 3, actionTypes: [] }],
      toolResults: [{ tool: "get_comment_threads", ok: true, chars: "tool output".length }],
    });
    warn.mockRestore();
  });

  it("names action types it can't answer when the reply has no text", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    fetchMock.mockResolvedValue(
      agentReply([
        {
          role: "agent",
          content: { type: "text", text: "" },
          actions: [{ type: "somethingNew", id: "action-1" }],
        },
      ])
    );
    const { result } = renderChat();

    const reply = await send(result.current.chat.createSession([]), "Hello");

    expect(reply).toEqual({ success: false, error: EMPTY_AGENT_REPLY_ERROR });
    expect(warn).toHaveBeenCalledWith("[agent]", "Atlas replied without any text", {
      turns: 1,
      messages: [{ role: "agent", textLength: 0, actionTypes: ["somethingNew"] }],
      toolResults: [],
    });
    warn.mockRestore();
  });

  it("answers Atlas's user session request with a session nonce, then returns the text", async () => {
    const create = vi.fn().mockResolvedValue([{ id: 7, nonce: "nonce-1", status: "READY" }]);
    const sessionSdk = createMockCogniteClient({
      sessions: { create } as unknown as CogniteClient["sessions"],
    });
    fetchMock
      .mockResolvedValueOnce(
        agentReply([
          {
            role: "agent",
            content: { type: "text", text: "" },
            actions: [
              { type: "userSession", actionId: "session-1", userSession: { name: "Query" } },
            ],
          },
        ])
      )
      .mockResolvedValueOnce(agentTurn("# Blueprint Report: Plant A"));
    const { result } = renderChat({ sdk: sessionSdk });

    const reply = await send(result.current.chat.createSession([]), "generate report");

    expect(reply).toEqual({ success: true, text: "# Blueprint Report: Plant A" });
    expect(create).toHaveBeenCalledWith([{ tokenExchange: true }]);
    expect(JSON.parse(fetchMock.mock.calls[1][1].body).messages).toEqual([
      { role: "action", type: "userSession", actionId: "session-1", nonce: "nonce-1" },
    ]);
  });

  it("says why when a session for Atlas can't be created", async () => {
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const create = vi
      .fn()
      .mockRejectedValue(Object.assign(new Error("Forbidden"), { status: 403 }));
    const sessionSdk = createMockCogniteClient({
      sessions: { create } as unknown as CogniteClient["sessions"],
    });
    fetchMock.mockResolvedValue(
      agentReply([
        {
          role: "agent",
          content: { type: "text", text: "" },
          actions: [{ type: "userSession", actionId: "session-1" }],
        },
      ])
    );
    const { result } = renderChat({ sdk: sessionSdk });

    const reply = await send(result.current.chat.createSession([]), "generate report");

    expect(reply).toEqual({
      success: false,
      error: `Failed to chat with agent: ${USER_SESSION_FAILED_MESSAGE}`,
    });
    expect(fetchMock).toHaveBeenCalledTimes(1);
    warn.mockRestore();
  });

  it("returns readable errors instead of throwing", async () => {
    fetchMock.mockResolvedValue({ ok: false, status: 503, json: async () => ({}) });
    const { result } = renderChat();

    const reply = await send(result.current.chat.createSession([]), "Hello");

    expect(reply).toEqual({
      success: false,
      error: "Failed to chat with agent: Agent chat API error: 503 - {}",
    });
  });

  it("does not call the agent for blank input or without a client", async () => {
    const { result } = renderChat();
    const blank = await send(result.current.chat.createSession([]), "   ");
    const { result: noClient } = renderChat({ sdk: null });
    const offline = await send(noClient.current.chat.createSession([]), "Hi");

    expect(blank).toEqual({ success: false, error: "Cannot send message right now." });
    expect(offline).toEqual({ success: false, error: "Cannot send message right now." });
    expect(fetchMock).not.toHaveBeenCalled();
  });
});
