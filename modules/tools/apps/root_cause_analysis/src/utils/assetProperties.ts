export type DisplayablePropertyValue =
  | string
  | number
  | boolean
  | Array<string | number | boolean>;

function isScalarValue(value: unknown): value is string | number | boolean {
  return value !== null && value !== undefined && typeof value !== 'object';
}

export function isDisplayableProperty(value: unknown): value is DisplayablePropertyValue {
  if (isScalarValue(value)) return true;
  if (!Array.isArray(value) || value.length === 0) return false;
  return value.every(isScalarValue);
}

export function formatDisplayableProperty(value: DisplayablePropertyValue): string {
  return Array.isArray(value) ? value.join(', ') : String(value);
}

export function extractScalarProperties(
  properties: Record<string, unknown>,
): Record<string, DisplayablePropertyValue> {
  return filterPreviewProperties(properties, null);
}

export function filterPreviewProperties(
  properties: Record<string, unknown>,
  displayProperties: readonly string[] | null,
): Record<string, DisplayablePropertyValue> {
  const result: Record<string, DisplayablePropertyValue> = {};

  if (displayProperties === null) {
    for (const [key, value] of Object.entries(properties)) {
      if (!isDisplayableProperty(value)) continue;
      result[key] = value;
    }
    return result;
  }

  for (const key of displayProperties) {
    const value = properties[key];
    if (!isDisplayableProperty(value)) continue;
    result[key] = value;
  }

  return result;
}
