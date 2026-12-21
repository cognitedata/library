/**
 * DMS instance externalId helpers (256-byte limit for Cognite Data Modeling).
 * Browser-safe via Web Crypto (crypto.subtle).
 */

/** DMS instance externalId max length (Cognite enforces 1–256 bytes; ASCII treated as bytes here). */
export const DMS_MAX_EXTERNAL_ID_LEN = 256;

/** Max unhashed CanvasShape externalId length before switching to a SHA-256 suffix. */
export const MAX_CANVAS_SHAPE_EXTERNAL_ID_LEN = 130;

export async function sha256HexPrefix(input: string, hexChars: number): Promise<string> {
  const data = new TextEncoder().encode(input);
  const digest = await crypto.subtle.digest("SHA-256", data);
  const hex = Array.from(new Uint8Array(digest))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
  return hex.slice(0, hexChars);
}

/** Build a deterministic DMS externalId for a CanvasShape node. */
export async function buildCanvasShapeDmsExternalId(
  blueprintExternalId: string,
  ornateShapeId: string
): Promise<string> {
  const raw = `${blueprintExternalId}_shape_${ornateShapeId}`;
  if (raw.length <= MAX_CANVAS_SHAPE_EXTERNAL_ID_LEN) {
    return raw;
  }
  const h = await sha256HexPrefix(`${raw}\0cdf-canvas-shape`, 32);
  const compact = `${blueprintExternalId}_shape_${h}`;
  if (compact.length <= DMS_MAX_EXTERNAL_ID_LEN) {
    return compact;
  }
  return (await sha256HexPrefix(raw, 32)).slice(0, DMS_MAX_EXTERNAL_ID_LEN);
}

/** Clamp any blueprint-scoped node externalId to DMS limits (deterministic hash). */
export async function clampBlueprintNodeExternalId(
  preferred: string,
  stableKey: string
): Promise<string> {
  if (preferred.length <= DMS_MAX_EXTERNAL_ID_LEN) {
    return preferred;
  }
  const h = await sha256HexPrefix(`${stableKey}\0cdf-bp-node`, 32);
  const head = preferred.slice(0, 32);
  const candidate = `${head}_${h}`;
  if (candidate.length <= DMS_MAX_EXTERNAL_ID_LEN) {
    return candidate;
  }
  return `x_${h}`.slice(0, DMS_MAX_EXTERNAL_ID_LEN);
}
