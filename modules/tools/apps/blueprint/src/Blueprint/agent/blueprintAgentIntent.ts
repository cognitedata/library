export type PreambleIntent = "report" | "write" | "default";

/** Scopes create-rule preamble to Asset vs Time Series views/bindings when detectable from the prompt. */
export type PreambleTargetHint = "asset" | "timeseries" | "both";
