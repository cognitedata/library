export const COLOR_RAMP_STORAGE_KEY = 'color-ramp-theme';

export const COLOR_RAMP_IDS = [
  'fjord',
  'nordic',
  'aurora',
  'dusk',
  'orange',
  'sky',
  'mountain',
] as const;

export type ColorRampId = (typeof COLOR_RAMP_IDS)[number];

export const DEFAULT_COLOR_RAMP_ID: ColorRampId = 'fjord';

export interface ColorRampOption {
  id: ColorRampId;
  label: string;
  description: string;
  swatchClassName: string;
}

export const COLOR_RAMP_OPTIONS: ColorRampOption[] = [
  {
    id: 'fjord',
    label: 'Fjord',
    description: 'Blue',
    swatchClassName: 'bg-decorative-foreground-fjord border-transparent',
  },
  {
    id: 'nordic',
    label: 'Nordic',
    description: 'Teal',
    swatchClassName: 'bg-decorative-foreground-nordic border-transparent',
  },
  {
    id: 'aurora',
    label: 'Aurora',
    description: 'Green',
    swatchClassName: 'bg-decorative-foreground-aurora border-transparent',
  },
  {
    id: 'dusk',
    label: 'Dusk',
    description: 'Purple',
    swatchClassName: 'bg-decorative-foreground-dusk border-transparent',
  },
  {
    id: 'orange',
    label: 'Orange',
    description: 'Warm',
    swatchClassName: 'bg-decorative-foreground-orange border-transparent',
  },
  {
    id: 'sky',
    label: 'Sky',
    description: 'Light blue',
    swatchClassName: 'bg-decorative-foreground-sky border-transparent',
  },
  {
    id: 'mountain',
    label: 'Mountain',
    description: 'Neutral',
    swatchClassName: 'bg-decorative-foreground-mountain border-transparent',
  },
];

export function isColorRampId(value: string | null | undefined): value is ColorRampId {
  return value != null && (COLOR_RAMP_IDS as readonly string[]).includes(value);
}

export function readStoredColorRampId(storage: Storage = window.localStorage): ColorRampId {
  try {
    const stored = storage.getItem(COLOR_RAMP_STORAGE_KEY);
    return isColorRampId(stored) ? stored : DEFAULT_COLOR_RAMP_ID;
  } catch {
    return DEFAULT_COLOR_RAMP_ID;
  }
}

export function applyColorRampToDocument(
  rampId: ColorRampId,
  doc: Document = document,
): void {
  doc.documentElement.dataset.colorRamp = rampId;
}

export function persistColorRampId(
  rampId: ColorRampId,
  storage: Storage = window.localStorage,
): void {
  try {
    storage.setItem(COLOR_RAMP_STORAGE_KEY, rampId);
  } catch {
    // Ignore quota / private-mode errors; in-memory selection still applies.
  }
}

export function bootstrapColorRampTheme(
  doc: Document = document,
  storage: Storage = window.localStorage,
): ColorRampId {
  const rampId = readStoredColorRampId(storage);
  applyColorRampToDocument(rampId, doc);
  return rampId;
}
