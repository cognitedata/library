export const RCA_PAIA_CONTEXT_PREFIX =
  'You are an AI assistant helping the user understand and discuss the following Root Cause Analysis (RCA) report. ' +
  'Answer questions about the report concisely and accurately. Reference specific sections when relevant.\n\n' +
  '--- RCA REPORT ---\n';

export const RCA_PAIA_RESOURCE_SUFFIX = '\n--- END RCA REPORT ---';

export const RCA_PAIA_VISIBLE_SEED_MESSAGE =
  "I've opened the RCA report for this investigation. Read the current RCA draft resource for the full report, and then wait for my questions.";

export function buildRcaPaiaResourceText(rcaText: string): string {
  const trimmed = rcaText.trim();
  if (!trimmed) {
    throw new Error('RCA report text is required for PAIA resources.');
  }

  return `${RCA_PAIA_CONTEXT_PREFIX}${trimmed}${RCA_PAIA_RESOURCE_SUFFIX}`;
}

export function buildRcaPaiaVisibleSeedMessage(): string {
  return RCA_PAIA_VISIBLE_SEED_MESSAGE;
}
