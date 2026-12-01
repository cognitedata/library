const seededInvestigationSessionKeys = new Set<string>();

export function isPaiaSeededForInvestigation(sessionKey: string): boolean {
  return seededInvestigationSessionKeys.has(sessionKey);
}

export function markPaiaSeededForInvestigation(sessionKey: string): void {
  seededInvestigationSessionKeys.add(sessionKey);
}

/** Test helper — clears module-level PAIA seed tracking. */
export function clearPaiaSeededInvestigations(): void {
  seededInvestigationSessionKeys.clear();
}
