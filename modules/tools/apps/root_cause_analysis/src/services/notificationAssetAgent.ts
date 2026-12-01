/** Resolved primary asset properties for canvas catalog builders. */
export interface ResolvedAssetResult {
  space: string;
  external_id: string;
  properties: Record<string, string | number | boolean>;
}
