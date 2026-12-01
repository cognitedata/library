import { describe, expect, it, vi } from 'vitest';

import {
  COLOR_RAMP_OPTIONS,
  COLOR_RAMP_STORAGE_KEY,
  DEFAULT_COLOR_RAMP_ID,
  applyColorRampToDocument,
  bootstrapColorRampTheme,
  isColorRampId,
  persistColorRampId,
  readStoredColorRampId,
} from './colorRampTheme';

function createStorageMock(overrides: Partial<Storage> = {}): Storage {
  return {
    length: 0,
    clear: vi.fn(),
    getItem: vi.fn(() => null),
    key: vi.fn(),
    removeItem: vi.fn(),
    setItem: vi.fn(),
    ...overrides,
  } as Storage;
}

describe('colorRampTheme', () => {
  it('identifies valid ramp ids', () => {
    expect(isColorRampId('nordic')).toBe(true);
    expect(isColorRampId('aurora')).toBe(true);
    expect(isColorRampId('fjord')).toBe(true);
    expect(isColorRampId('invalid')).toBe(false);
    expect(isColorRampId(null)).toBe(false);
  });

  it('reads stored ramp from localStorage', () => {
    const getItem = vi.fn(() => 'sky');
    const storage = createStorageMock({ getItem });

    expect(readStoredColorRampId(storage)).toBe('sky');
    expect(getItem).toHaveBeenCalledWith(COLOR_RAMP_STORAGE_KEY);
  });

  it('falls back to default when storage is missing or invalid', () => {
    const missing = createStorageMock({ getItem: vi.fn(() => null) });
    const invalid = createStorageMock({ getItem: vi.fn(() => 'not-a-ramp') });

    expect(readStoredColorRampId(missing)).toBe(DEFAULT_COLOR_RAMP_ID);
    expect(readStoredColorRampId(invalid)).toBe(DEFAULT_COLOR_RAMP_ID);
  });

  it('persists ramp selection to localStorage', () => {
    const setItem = vi.fn();
    const storage = createStorageMock({ setItem });

    persistColorRampId('dusk', storage);

    expect(setItem).toHaveBeenCalledWith(COLOR_RAMP_STORAGE_KEY, 'dusk');
  });

  it('applies data-color-ramp on the document element', () => {
    const documentElement = { dataset: {} as DOMStringMap };
    const doc = { documentElement } as Document;

    applyColorRampToDocument('aurora', doc);

    expect(documentElement.dataset.colorRamp).toBe('aurora');
  });

  it('bootstraps stored ramp onto the document', () => {
    const documentElement = { dataset: {} as DOMStringMap };
    const doc = { documentElement } as Document;
    const storage = createStorageMock({ getItem: vi.fn(() => 'nordic') });

    const rampId = bootstrapColorRampTheme(doc, storage);

    expect(rampId).toBe('nordic');
    expect(documentElement.dataset.colorRamp).toBe('nordic');
  });

  it('uses darker Aura decorative foreground tokens for theme swatches', () => {
    for (const option of COLOR_RAMP_OPTIONS) {
      expect(option.swatchClassName).toContain(`bg-decorative-foreground-${option.id}`);
      expect(option.swatchClassName).not.toContain(`bg-decorative-background-${option.id}`);
    }
  });
});
