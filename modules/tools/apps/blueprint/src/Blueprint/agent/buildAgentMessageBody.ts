import type { PreambleIntent } from "@/Blueprint/agent/blueprintAgentIntent";

/** Prepends blueprint preamble on the first send of an Atlas session; follow-ups are user text only. */
export function buildAgentMessageBody(
  raw: string,
  intent: PreambleIntent,
  preambleAlreadySent: boolean,
  buildContextPreamble: (intent: PreambleIntent) => string
): { messageBody: string; preambleSent: boolean } {
  const trimmed = raw.trim();
  if (preambleAlreadySent) {
    return { messageBody: trimmed, preambleSent: true };
  }
  return {
    messageBody: `${buildContextPreamble(intent)}\n\n${trimmed}`,
    preambleSent: true,
  };
}
