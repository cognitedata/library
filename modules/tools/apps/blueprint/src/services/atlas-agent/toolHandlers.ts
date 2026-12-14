/**
 * Tool Handlers - client tool execution results
 *
 * @module toolHandlers
 */

export interface ToolExecutionResult {
  ok: boolean;
  text: string;
  data?: unknown[];
}

/** Reply for a client tool call that no router in the app handles. */
export function unavailableClientToolResult(toolName: string): ToolExecutionResult {
  return { ok: false, text: `Client tool "${toolName}" is not available in this app.` };
}
