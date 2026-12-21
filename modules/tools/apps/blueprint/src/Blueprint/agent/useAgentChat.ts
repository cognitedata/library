import { latestRuleEvaluationAtom } from "@/Blueprint/Blueprint/state";
import { cleanAgentResponse } from "@/Blueprint/agent/agentResponseFormatter";
import type { PreambleIntent, PreambleTargetHint } from "@/Blueprint/agent/blueprintAgentIntent";
import { dispatchBlueprintClientTool } from "@/Blueprint/agent/blueprintToolHandlers";
import { activeBlueprintAtom } from "@/Blueprint/state";
import type { BlueprintComment } from "@/Blueprint/typings";
import { useAppConfig } from "@/contexts/AppConfigContext";
import type { OrnateExport } from "@/ornate";
import type { ClientTool } from "@/services/atlas-agent/agentTools";
import { runAgentTurn } from "@/services/atlas-agent/cdfHelper";
import type { ToolExecutionResult } from "@/services/atlas-agent/toolHandlers";
import type { CogniteClient } from "@cognite/sdk";
import { useCallback, useEffect, useRef, useState } from "react";
import { useRecoilValue } from "recoil";

export type AgentSessionReply = { success: true; text: string } | { success: false; error: string };

/** Shown when Atlas ends its turn without any text (a blank answer is never a result). */
export const EMPTY_AGENT_REPLY_ERROR = "Atlas didn't return any text. Try again.";

export type AgentSession = {
  sendRawMessage: (rawText: string) => Promise<AgentSessionReply>;
};

/** One-shot Atlas sessions for the in-app AI (reports, comment summaries) on the open blueprint. */
export function useAgentChat(options: {
  sdk: CogniteClient | null;
  agentId: string;
  buildContextPreamble: (intent: PreambleIntent, targetHint?: PreambleTargetHint) => string;
  /** Live canvas export, so tools see unsaved shapes. */
  getLiveOrnateExport?: () => OrnateExport | undefined;
  /** Open (unresolved) root comments per shape for the report and comment tools. */
  getOpenCommentRootsByShapeId?: () => Map<string, BlueprintComment[]>;
  /** Human-readable anchor label for a shape (comments / report). */
  getCommentResourceLabel?: (shapeId: string) => string;
}) {
  const {
    sdk,
    agentId,
    buildContextPreamble,
    getLiveOrnateExport,
    getOpenCommentRootsByShapeId,
    getCommentResourceLabel,
  } = options;
  const blueprint = useRecoilValue(activeBlueprintAtom);
  const evaluation = useRecoilValue(latestRuleEvaluationAtom);
  const { config: appDmConfig } = useAppConfig();
  const [progress, setProgress] = useState<string | null>(null);

  const latest = useRef({
    blueprint,
    evaluation,
    appDmConfig,
    getOpenCommentRootsByShapeId,
    getCommentResourceLabel,
  });
  useEffect(() => {
    latest.current = {
      blueprint,
      evaluation,
      appDmConfig,
      getOpenCommentRootsByShapeId,
      getCommentResourceLabel,
    };
  });

  const routeBlueprintClientTool = useCallback(
    async (
      toolName: string,
      args: Record<string, unknown>
    ): Promise<ToolExecutionResult | null> => {
      if (!sdk) return null;
      const current = latest.current;
      return dispatchBlueprintClientTool(toolName, args, {
        blueprint: current.blueprint,
        evaluation: current.evaluation ?? undefined,
        appDmConfig: current.appDmConfig,
        sdk,
        getLiveOrnateExport,
        getOpenCommentRootsByShapeId: () => current.getOpenCommentRootsByShapeId?.() ?? new Map(),
        getCommentResourceLabel: (shapeId) => current.getCommentResourceLabel?.(shapeId) ?? "",
      });
    },
    [sdk, getLiveOrnateExport]
  );

  /** Each session sends the blueprint context preamble with its first message only. */
  const createSession = useCallback(
    (
      tools: ClientTool[],
      intent: PreambleIntent = tools.length > 0 ? "report" : "default"
    ): AgentSession => {
      let preambleSent = false;
      let cursor: string | undefined;

      const sendRawMessage = async (rawText: string): Promise<AgentSessionReply> => {
        const raw = rawText.trim();
        if (!raw || !sdk) {
          return { success: false, error: "Cannot send message right now." };
        }
        try {
          const messageBody = preambleSent ? raw : `${buildContextPreamble(intent)}\n\n${raw}`;
          preambleSent = true;
          const res = await runAgentTurn({
            client: sdk,
            agentId,
            userMessage: messageBody,
            cursor,
            onProgress: setProgress,
            extraClientTools: tools,
            routeClientTool: routeBlueprintClientTool,
          });
          cursor = res.cursor;
          const text = cleanAgentResponse(res.text);
          if (!text.trim()) return { success: false, error: EMPTY_AGENT_REPLY_ERROR };
          return { success: true, text };
        } catch (e) {
          return { success: false, error: e instanceof Error ? e.message : String(e) };
        } finally {
          setProgress(null);
        }
      };
      return { sendRawMessage };
    },
    [sdk, agentId, buildContextPreamble, routeBlueprintClientTool]
  );

  return { progress, createSession };
}
