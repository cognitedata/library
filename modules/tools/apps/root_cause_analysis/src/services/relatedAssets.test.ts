import { describe, expect, it } from 'vitest';

import {
  hydrateRelatedAssetRefs,
  inferEntityTypeFromExternalId,
  normalizeEntityType,
  parseRelatedAssetsFromAgentPayload,
  RELATED_ENTITY_TYPE_DEFS,
  toFallbackEnrichedRelatedAsset,
} from './relatedAssets';

describe('RELATED_ENTITY_TYPE_DEFS', () => {
  it('defines asset and equipment rows for v1', () => {
    const types = RELATED_ENTITY_TYPE_DEFS.map((def) => def.entityType);
    expect(types).toContain('asset');
    expect(types).toContain('equipment');
  });
});

describe(normalizeEntityType.name, () => {
  it('maps agent type strings', () => {
    expect(normalizeEntityType('asset')).toBe('asset');
    expect(normalizeEntityType('functionalLocation')).toBe('floc');
    expect(normalizeEntityType('equipmentTag')).toBe('equipmentTag');
    expect(normalizeEntityType('equipment')).toBe('equipment');
  });
});

describe(inferEntityTypeFromExternalId.name, () => {
  it('infers equipment tags and equipment from external id prefixes', () => {
    expect(inferEntityTypeFromExternalId('EQTAG-53FT706')).toBe('equipmentTag');
    expect(inferEntityTypeFromExternalId('EQT-10900801')).toBe('equipment');
    expect(inferEntityTypeFromExternalId('CXR-CK1-53F706')).toBe('floc');
  });
});

describe(parseRelatedAssetsFromAgentPayload.name, () => {
  it('parses legacy related_assets with asset and equipment types', () => {
    const refs = parseRelatedAssetsFromAgentPayload({
      related_assets: [
        { space: 'sp', externalId: 'a1', type: 'asset' },
        { space: 'sp', externalId: 'eq1', type: 'equipment' },
      ],
    });
    expect(refs).toHaveLength(2);
    expect(refs[0].entityType).toBe('asset');
    expect(refs[1].entityType).toBe('equipment');
  });

  it('parses related_entities without type when external ids are present', () => {
    const refs = parseRelatedAssetsFromAgentPayload({
      related_entities: [
        { space: 'cdf_cdm', external_id: 'EQTAG-53FT706' },
        { space: 'cdf_cdm', external_id: 'EQT-10900801' },
      ],
    });
    expect(refs).toHaveLength(2);
    expect(refs[0].entityType).toBe('equipmentTag');
    expect(refs[1].entityType).toBe('equipment');
  });

  it('dedupes by space and externalId', () => {
    const refs = parseRelatedAssetsFromAgentPayload({
      related_entities: [
        { type: 'functionalLocation', space: 'sp', external_id: 'x' },
        { type: 'equipmentTag', space: 'sp', external_id: 'x' },
      ],
    });
    expect(refs).toHaveLength(1);
    expect(refs[0].entityType).toBe('floc');
  });

  it('parses nested related_entities object and primary_floc', () => {
    const refs = parseRelatedAssetsFromAgentPayload({
      primary_floc: { external_id: 'CXR-PF3-ANZ' },
      related_entities: {
        equipment: [{ space: 'sp', external_id: 'EQT-1' }],
        equipmentTags: [{ space: 'sp', external_id: 'EQTAG-1' }],
      },
      functional_locations: [{ space: 'sp', external_id: 'unit-1', type: 'functionalLocation' }],
    });

    expect(refs.map((ref) => ref.externalId)).toEqual(
      expect.arrayContaining(['CXR-PF3-ANZ', 'EQT-1', 'EQTAG-1', 'unit-1']),
    );
    expect(refs.find((ref) => ref.externalId === 'CXR-PF3-ANZ')?.entityType).toBe('floc');
  });
});

describe(hydrateRelatedAssetRefs.name, () => {
  it('fills missing space from navigation primary asset', () => {
    const hydrated = hydrateRelatedAssetRefs(
      [{ space: '', externalId: 'CXR-PF3-ANZ', entityType: 'floc' }],
      { space: 'cdf_cdm', externalId: 'CXR-PF3-ANZ' },
    );
    expect(hydrated[0].space).toBe('cdf_cdm');
  });
});

describe(toFallbackEnrichedRelatedAsset.name, () => {
  it('uses inferred type when agent omits type', () => {
    const enriched = toFallbackEnrichedRelatedAsset({
      space: 'cdf_cdm',
      externalId: 'EQTAG-53FT706',
    });
    expect(enriched.entityType).toBe('equipmentTag');
    expect(enriched.name).toBe('EQTAG-53FT706');
  });
});
