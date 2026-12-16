export type PreambleIntent = "report" | "write" | "default";

/** Scopes create-rule preamble to Asset vs Time Series views/bindings when detectable from the prompt. */
export type PreambleTargetHint = "asset" | "timeseries" | "both";

/** In-app sessions (reports, comment summaries); the create-rule modal forces `write` via buildContextPreamble directly. */
export function classifyIntent(raw: string): PreambleIntent {
  const t = raw.toLowerCase();
  if (/\b(report|risk summary|recommendations|generate report)\b/.test(t)) return "report";
  return "default";
}
