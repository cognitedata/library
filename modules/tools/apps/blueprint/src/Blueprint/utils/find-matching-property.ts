/**
 * Find the best matching property name from available properties.
 * Uses fuzzy matching (exact → case-insensitive → substring).
 */
export function findMatchingPropertyName(
  requestedProperty: string,
  availableProperties: string[]
): string | undefined {
  if (availableProperties.includes(requestedProperty)) {
    return requestedProperty;
  }

  const lower = requestedProperty.toLowerCase();
  const candidates: { property: string; score: number }[] = [];

  for (const available of availableProperties) {
    const availLower = available.toLowerCase();

    if (availLower === lower) {
      candidates.push({ property: available, score: 100 });
    } else if (lower.length >= 3 && (availLower.includes(lower) || lower.includes(availLower))) {
      candidates.push({ property: available, score: 80 });
    } else if (
      lower.length > 6 &&
      availLower.length > 6 &&
      lower.substring(0, 6) === availLower.substring(0, 6)
    ) {
      candidates.push({ property: available, score: 70 });
    }
  }

  if (candidates.length > 0) {
    candidates.sort((a, b) => b.score - a.score);
    return candidates[0].property;
  }

  return undefined;
}
