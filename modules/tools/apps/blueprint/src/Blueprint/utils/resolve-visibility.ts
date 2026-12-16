import type { AccessType, BlueprintDefinition } from "@/Blueprint/typings";

/** Values that may carry legacy `accessType` and/or canonical `visibility`. */
export type VisibilitySource = {
  visibility?: BlueprintDefinition["visibility"];
  accessType?: AccessType;
};

/** Resolves canonical visibility, preferring `visibility` over deprecated `accessType`. */
export function resolveVisibility(def: VisibilitySource): AccessType {
  return def.visibility ?? def.accessType ?? "PRIVATE";
}

/** Canonical + legacy fields kept in sync for DMS persistence and BlueprintReference. */
export function visibilityAccessFields(def: VisibilitySource): {
  visibility: AccessType;
  accessType: AccessType;
} {
  const visibility = resolveVisibility(def);
  return { visibility, accessType: visibility };
}
