/** Agent domain vocabulary types and render helpers.
 *  Content loads from `customer/vocabulary.md` via `loadCustomerConfig` (see `customerConfigContext`).
 */

export interface DomainVocabulary {
  /** Acronym/abbreviation expansions — shown in preamble for question parsing. */
  abbreviations: Array<{ term: string; definition: string }>;
  /** Property ranking directions — shown in evaluate_rule_group for result sorting. */
  rankingHints: Array<{ property: string; ranking: string }>;
  /** Property → unit mappings — shown in evaluate_rule_group for value labelling. */
  unitMap: Array<{ property: string; unit: string }>;
}

/** Renders vocabulary as a preamble Terminology block.
 *  Returns [] when abbreviations is empty (safe to spread into out.push calls).
 */
export function buildTerminologyPreambleLines(vocab: DomainVocabulary): string[] {
  if (!vocab.abbreviations.length) return [];
  return [
    "",
    "Terminology:",
    ...vocab.abbreviations.map(({ term, definition }) => `- ${term} = ${definition}`),
  ];
}

/** Renders rankings + units as a tool-description suffix for evaluate_rule_group. */
export function buildVocabToolHint(vocab: DomainVocabulary): string {
  const parts: string[] = [];
  if (vocab.rankingHints.length) {
    const hints = vocab.rankingHints.map((h) => `${h.property}: ${h.ranking}`).join("; ");
    parts.push(`RANKINGS (higher = higher risk/likelihood): ${hints}.`);
  }
  if (vocab.unitMap.length) {
    const units = vocab.unitMap.map((u) => `${u.property} → ${u.unit}`).join("; ");
    parts.push(`UNITS: When reporting resolvedValues, append correct units: ${units}.`);
  }
  return parts.join("\n");
}
