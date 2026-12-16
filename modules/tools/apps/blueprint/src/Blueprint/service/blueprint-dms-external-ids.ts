/**
 * DMS instance externalId helpers (256-byte limit for Cognite Data Modeling).
 * Browser-safe via Web Crypto (crypto.subtle).
 */

/** DMS instance externalId max length (Cognite enforces 1–256 bytes; ASCII treated as bytes here). */
export const DMS_MAX_EXTERNAL_ID_LEN = 256;

/** Worst case: shapeExternalId + "_attr_" + sanitizeAttributeIdForExternalId (120). */
export const MAX_CANVAS_SHAPE_EXTERNAL_ID_LEN = DMS_MAX_EXTERNAL_ID_LEN - "_attr_".length - 120;

export async function sha256HexPrefix(input: string, hexChars: number): Promise<string> {
  const data = new TextEncoder().encode(input);
  const digest = await crypto.subtle.digest("SHA-256", data);
  const hex = Array.from(new Uint8Array(digest))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
  return hex.slice(0, hexChars);
}

/** Safe segment for CanvasShapeAttribute instance externalId suffix. */
export function sanitizeAttributeIdForExternalId(clientId: string): string {
  const s = clientId.replace(/[^a-zA-Z0-9_-]/g, "_");
  return s.length > 120 ? s.slice(0, 120) : s;
}

/**
 * CanvasShape.externalId must stay short enough that attribute nodes can append
 * "_attr_" + up to 120 chars and still be <= 256.
 */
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

export async function buildCanvasShapeAttributeDmsExternalId(
  shapeExternalId: string,
  attrClientId: string
): Promise<string> {
  const suffix = sanitizeAttributeIdForExternalId(attrClientId);
  let full = `${shapeExternalId}_attr_${suffix}`;
  if (full.length <= DMS_MAX_EXTERNAL_ID_LEN) {
    return full;
  }
  const h = await sha256HexPrefix(`${shapeExternalId}\0${attrClientId}\0cdf-canvas-shape-attr`, 32);
  full = `${shapeExternalId}_attr_${h}`;
  if (full.length <= DMS_MAX_EXTERNAL_ID_LEN) {
    return full;
  }
  const fallback = await sha256HexPrefix(`bp_attr\0${shapeExternalId}\0${attrClientId}`, 48);
  return `bp_attr_${fallback}`.slice(0, DMS_MAX_EXTERNAL_ID_LEN);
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
