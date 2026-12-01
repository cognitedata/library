import { describe, expect, it } from 'vitest';

import { mapNodeToResourceInstance, toCdfNode } from './cdf-helpers';

describe('toCdfNode', () => {
  it('returns the node when it has externalId and space strings', () => {
    const node = { externalId: 'id-001', space: 'sp' };
    expect(toCdfNode(node)).toEqual(node);
  });

  it('returns null for null input', () => {
    expect(toCdfNode(null)).toBeNull();
  });

  it('returns null for non-object input', () => {
    expect(toCdfNode('string')).toBeNull();
    expect(toCdfNode(42)).toBeNull();
  });

  it('returns null when externalId is missing', () => {
    expect(toCdfNode({ space: 'sp' })).toBeNull();
  });

  it('returns null when space is missing', () => {
    expect(toCdfNode({ externalId: 'id' })).toBeNull();
  });

  it('returns null when externalId is not a string', () => {
    expect(toCdfNode({ externalId: 123, space: 'sp' })).toBeNull();
  });
});

describe('mapNodeToResourceInstance', () => {
  const viewId = { space: 'sp', externalId: 'MyView', version: 'v1', type: 'view' as const };

  it('maps basic node fields', () => {
    const node = { externalId: 'eq-001', space: 'sp' };
    const result = mapNodeToResourceInstance(node, viewId);
    expect(result.externalId).toBe('eq-001');
    expect(result.space).toBe('sp');
  });

  it('extracts name from nested properties (space -> viewKey)', () => {
    const node = {
      externalId: 'eq-001',
      space: 'sp',
      properties: {
        sp: {
          'MyView/v1': { name: 'Pump A', description: 'Main pump' },
        },
      },
    };
    const result = mapNodeToResourceInstance(node, viewId);
    expect(result.name).toBe('Pump A');
    expect(result.description).toBe('Main pump');
  });

  it('extracts name from flat properties (viewKey only)', () => {
    const node = {
      externalId: 'eq-001',
      space: 'sp',
      properties: {
        'MyView/v1': { name: 'Compressor B' },
      },
    };
    const result = mapNodeToResourceInstance(node, viewId);
    expect(result.name).toBe('Compressor B');
  });

  it('returns undefined name when properties are absent', () => {
    const node = { externalId: 'eq-001', space: 'sp' };
    const result = mapNodeToResourceInstance(node, viewId);
    expect(result.name).toBeUndefined();
    expect(result.description).toBeUndefined();
  });

  it('includes full properties in result', () => {
    const node = {
      externalId: 'eq-001',
      space: 'sp',
      properties: {
        sp: { 'MyView/v1': { name: 'Tag A', status: 'active' } },
      },
    };
    const result = mapNodeToResourceInstance(node, viewId);
    expect(result.properties).toEqual({ name: 'Tag A', status: 'active' });
  });
});
