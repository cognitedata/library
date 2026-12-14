import type { BlueprintDefinition } from "@/Blueprint/typings";

/**
 * `load` answers a blueprint that DMS does not hold with an "Untitled Blueprint" placeholder. The
 * service marks that object here, so callers can tell "nothing saved yet / deleted" from a real,
 * empty blueprint. Identity based: copies of the object are not marked.
 */
const missing = new WeakSet<object>();

export function markMissingBlueprint(definition: BlueprintDefinition): void {
  missing.add(definition);
}

export function isMissingBlueprint(definition: BlueprintDefinition | undefined): boolean {
  return definition !== undefined && missing.has(definition);
}
