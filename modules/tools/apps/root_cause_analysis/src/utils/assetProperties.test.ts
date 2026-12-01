import { describe, expect, it } from 'vitest';

import {
  extractScalarProperties,
  filterPreviewProperties,
  formatDisplayableProperty,
  isDisplayableProperty,
} from './assetProperties';

describe('assetProperties', () => {
  it('treats scalars and non-empty scalar arrays as displayable', () => {
    expect(isDisplayableProperty('Pump')).toBe(true);
    expect(isDisplayableProperty(['P-1', 'P-2'])).toBe(true);
    expect(isDisplayableProperty([])).toBe(false);
    expect(isDisplayableProperty([{ externalId: 'x' }])).toBe(false);
    expect(isDisplayableProperty({ externalId: 'x' })).toBe(false);
    expect(isDisplayableProperty(null)).toBe(false);
    expect(isDisplayableProperty(undefined)).toBe(false);
  });

  it('formats scalar arrays as comma-separated values', () => {
    expect(formatDisplayableProperty(['P-1', 'P-2'])).toBe('P-1, P-2');
    expect(formatDisplayableProperty('Pump')).toBe('Pump');
  });

  it('extracts scalar and scalar-array properties when whitelist is null', () => {
    expect(
      extractScalarProperties({
        name: 'Pump',
        aliases: ['P-1', 'P-2'],
        path: [],
        equipClass: 'Pump',
        tags: { a: 1 },
      }),
    ).toEqual({
      name: 'Pump',
      aliases: ['P-1', 'P-2'],
      equipClass: 'Pump',
    });
  });

  it('filters to whitelisted displayable properties only', () => {
    expect(
      filterPreviewProperties(
        {
          name: 'Pump',
          aliases: ['P-1'],
          equipClass: 'Pump',
          path: [{ externalId: 'root' }],
          sourceId: 'SRC-1',
          parent: { externalId: 'root' },
        },
        ['aliases', 'equipClass', 'sourceId', 'path', 'missing'],
      ),
    ).toEqual({
      aliases: ['P-1'],
      equipClass: 'Pump',
      sourceId: 'SRC-1',
    });
  });
});
