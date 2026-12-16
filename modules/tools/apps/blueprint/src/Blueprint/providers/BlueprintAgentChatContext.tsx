import { useBlueprintAgentId } from "@/Blueprint/agent/agent-availability-context";
import { useAgentChat } from "@/Blueprint/agent/useAgentChat";
import { useBlueprintAgentContext } from "@/Blueprint/agent/useBlueprintAgentContext";
import { useBlueprintContext } from "@/Blueprint/providers/BlueprintContextProvider";
import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { BlueprintComment } from "@/Blueprint/typings";
import type { Context } from "react";
import { type ReactNode, createContext, useCallback, useContext } from "react";

export type BlueprintAgentChatApi = ReturnType<typeof useAgentChat>;

/**
 * Vite HMR re-executes this module and would create a new `createContext()` identity on each reload.
 * Consumers then read a different Context object than the Provider, so `useContext` returns null.
 * Keep a single Context instance on `globalThis` across hot updates (pattern matches React dedupe notes in vite.config).
 */
const BLUEPRINT_AGENT_CHAT_CTX_KEY = "__BlueprintAgentChatContext_v1__";

function getBlueprintAgentChatContext(): Context<BlueprintAgentChatApi | null> {
  const g = globalThis as typeof globalThis & {
    [BLUEPRINT_AGENT_CHAT_CTX_KEY]?: Context<BlueprintAgentChatApi | null>;
  };
  let ctx = g[BLUEPRINT_AGENT_CHAT_CTX_KEY];
  if (!ctx) {
    ctx = createContext<BlueprintAgentChatApi | null>(null);
    g[BLUEPRINT_AGENT_CHAT_CTX_KEY] = ctx;
  }
  return ctx;
}

const BlueprintAgentChatContext = getBlueprintAgentChatContext();

export function BlueprintAgentChatProvider({
  getOpenCommentRootsByShapeId,
  getCommentResourceLabel,
  children,
}: {
  getOpenCommentRootsByShapeId?: () => Map<string, BlueprintComment[]>;
  getCommentResourceLabel?: (shapeId: string) => string;
  children: ReactNode;
}) {
  const { ornateViewer } = useBlueprintContext();
  const getLiveOrnateExport = useCallback(() => ornateViewer?.current?.export(), [ornateViewer]);
  const { buildContextPreamble } = useBlueprintAgentContext();
  const { client: sdk } = useServiceContext();
  const agentId = useBlueprintAgentId();

  const chat = useAgentChat({
    sdk,
    agentId,
    buildContextPreamble,
    getLiveOrnateExport,
    getOpenCommentRootsByShapeId,
    getCommentResourceLabel,
  });

  return (
    <BlueprintAgentChatContext.Provider value={chat}>{children}</BlueprintAgentChatContext.Provider>
  );
}

export function useBlueprintAgentChat(): BlueprintAgentChatApi {
  const ctx = useContext(BlueprintAgentChatContext);
  if (!ctx) {
    throw new Error("useBlueprintAgentChat must be used within BlueprintAgentChatProvider");
  }
  return ctx;
}
