/**
 * Width/height that leave a shape invisible and impossible to pick: NaN, Infinity or 0 (a save
 * used to store NaN as 0). Rectangles get the smallest real size back; texts and images drop the
 * value and size themselves again. Every other value and every other shape type is left as is.
 * Applied on load (`toKonva`) and on save (`sanitizeShapesForSave`, `shapesSignature`).
 */

/** Width/height a broken rectangle is given back, in canvas units. */
export const REPAIRED_SHAPE_SIZE = 1;

const SIZE_KEYS = ["width", "height"] as const;

/** How a broken size is repaired, per shape type. */
const REPAIR_BY_TYPE: Readonly<Record<string, "minimum" | "remove">> = {
  RECT: "minimum",
  TEXT: "remove",
  IMAGE: "remove",
};

export function isSizeKey(key: string): key is (typeof SIZE_KEYS)[number] {
  return key === "width" || key === "height";
}

/** True when `value` is a width/height that a shape of `type` needs repaired. */
export function isBrokenShapeSize(type: unknown, value: unknown): boolean {
  if (typeof type !== "string" || !(type in REPAIR_BY_TYPE)) return false;
  return typeof value === "number" && (!Number.isFinite(value) || value === 0);
}

/** What a broken width/height of a shape of `type` becomes; undefined means the value goes. */
export function repairedShapeSize(type: unknown): number | undefined {
  return REPAIR_BY_TYPE[String(type)] === "minimum" ? REPAIRED_SHAPE_SIZE : undefined;
}

/** `attrs` with a broken width/height repaired; the very same object when nothing needed it. */
export function withRepairedShapeSize<T extends Record<string, unknown>>(attrs: T): T {
  if (!SIZE_KEYS.some((key) => isBrokenShapeSize(attrs.type, attrs[key]))) return attrs;
  const repaired: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(attrs)) {
    if (!isSizeKey(key) || !isBrokenShapeSize(attrs.type, value)) {
      repaired[key] = value;
      continue;
    }
    const size = repairedShapeSize(attrs.type);
    if (size !== undefined) repaired[key] = size;
  }
  return repaired as T;
}
