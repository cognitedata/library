import type { ToolExecutionResult } from "@/services/atlas-agent/toolHandlers";
import type { CustomAppAgentRuntimeContext } from "@cognite/app-sdk";

type AgentContentPart = { type: "text"; text: string } | { type: "json"; data: unknown };

export type AgentActionResult = {
  content: AgentContentPart[];
};

/**
 * The host passes the runtime context across the iframe bridge, so the signal and even its
 * `aborted` flag can arrive as promises; awaiting both works for plain and bridged signals.
 * Fusion's host cannot send the AbortSignal itself across that bridge (reading it rejects with
 * "Unserializable return value"), so a signal that can't be read counts as not aborted.
 */
export async function throwIfActionAborted(
  context: CustomAppAgentRuntimeContext | undefined
): Promise<void> {
  let aborted = false;
  try {
    const signal = await context?.abortSignal;
    aborted = (await signal?.aborted) === true;
  } catch {
    return;
  }
  if (aborted) {
    throw new DOMException("The action was cancelled.", "AbortError");
  }
}

export function isAbortError(error: unknown): boolean {
  return error instanceof DOMException && error.name === "AbortError";
}

export function textResult(text: string): AgentActionResult {
  return { content: [{ type: "text", text }] };
}

export function errorResult(message: string): AgentActionResult {
  return textResult(`Error: ${message}`);
}

/** Only `text` is agent-facing; `data` repeats it for in-app use. */
export function toolExecutionToAgentResult(result: ToolExecutionResult): AgentActionResult {
  const text = result.text.trim();
  if (!result.ok) {
    return errorResult(text || "The action failed.");
  }
  return textResult(text || "Done.");
}
