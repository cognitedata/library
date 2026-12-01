/**
 * Extracts and parses the first JSON object from agent reply text.
 */
export function parseJsonFromAgentResponse<T = unknown>(text: string): T {
  const trimmed = text.trim();
  const jsonMatch = trimmed.match(/\{[\s\S]*\}/);
  const jsonStr = jsonMatch ? jsonMatch[0] : trimmed;
  return JSON.parse(jsonStr) as T;
}

export function toError(err: unknown): Error {
  return err instanceof Error ? err : new Error(String(err));
}
