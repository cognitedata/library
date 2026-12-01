import { describe, expect, it } from 'vitest';

import {
  ALL_CDF_SOURCE_REF_TYPES,
  DATA_RETRIEVAL_REF_RESOURCE_DEFS,
  RCA_REF_RESOURCE_DEFS,
  RELATED_ENTITIES_AGENT_DEF,
  buildEvidenceRetrievalBucketPromptLines,
  buildEvidencePreviewTarget,
  cdfSourceRefTypeToCacheKind,
  cdfSourceRefTypeToInstanceKind,
  createEmptyParsedEvidence,
  createEmptyRemovedFromDataRetrieval,
  getEvidenceRetrievalAgentJsonKeys,
  getEvidenceTabMeta,
  getRefResourceDef,
  getRefResourceDefForPreviewTargetKind,
  hasAnyParsedEvidence,
  isInstancePreviewKind,
  isRelatedAssetSourceRefType,
  isRegistryCdfSourceRefType,
  parseEvidenceAgentPayload,
  parsedEvidenceCountForTab,
  previewTargetKindForRefResourceDef,
  rcaSourceRefAssetsFromEvidence,
  rcaSourceRefInstancesFromEvidence,
  sourceRefTypeToRelatedAssetInstanceType,
  tabKindForPreviewTargetKind,
} from './dataRetrievalTypes';

describe('dataRetrievalTypes', () => {
  it('defines unique ids and agent JSON keys', () => {
    const ids = DATA_RETRIEVAL_REF_RESOURCE_DEFS.map((d) => d.id);
    const keys = DATA_RETRIEVAL_REF_RESOURCE_DEFS.map((d) => d.agentJsonKey);
    expect(new Set(ids).size).toBe(ids.length);
    expect(new Set(keys).size).toBe(keys.length);
  });

  it('includes notifications with RCA feed flag', () => {
    const notifications = getRefResourceDef('notifications');
    expect(notifications.agentJsonKey).toBe('notifications');
    expect(notifications.feedsRca).toBe(true);
  });

  it('includes work orders with RCA feed flag', () => {
    const workOrders = getRefResourceDef('workOrders');
    expect(workOrders.agentJsonKey).toBe('work_orders');
    expect(workOrders.feedsRca).toBe(true);
  });

  it('maps notification cdf-source-ref to instance and cache kinds', () => {
    expect(cdfSourceRefTypeToInstanceKind('notification')).toBe('notification');
    expect(cdfSourceRefTypeToCacheKind('notification')).toBe('notifications');
  });

  it('maps work order cdf-source-ref to instance and cache kinds', () => {
    expect(cdfSourceRefTypeToInstanceKind('workorder')).toBe('workOrder');
    expect(cdfSourceRefTypeToCacheKind('workorder')).toBe('workOrders');
  });

  it('createEmptyParsedEvidence includes all ref lists', () => {
    const empty = createEmptyParsedEvidence();
    for (const def of DATA_RETRIEVAL_REF_RESOURCE_DEFS) {
      expect(empty[def.id]).toEqual([]);
    }
    expect(empty.assets).toEqual([]);
  });

  it('createEmptyRemovedFromDataRetrieval includes registry ids and assets', () => {
    const removed = createEmptyRemovedFromDataRetrieval();
    for (const def of DATA_RETRIEVAL_REF_RESOURCE_DEFS) {
      expect(removed[def.id]).toEqual([]);
    }
    expect(removed.assets).toEqual([]);
  });

  it('rcaSourceRefInstancesFromEvidence includes all feedsRca buckets', () => {
    const evidence = {
      ...createEmptyParsedEvidence(),
      workOrders: [{ space: 'cdf_idm', externalId: 'wo-1' }],
    };

    const instances = rcaSourceRefInstancesFromEvidence(evidence);
    for (const def of RCA_REF_RESOURCE_DEFS) {
      expect(instances[def.id]).toBe(evidence[def.id]);
    }
  });

  it('hasAnyParsedEvidence is true when any registry bucket or assets has items', () => {
    expect(hasAnyParsedEvidence(createEmptyParsedEvidence())).toBe(false);
    expect(
      hasAnyParsedEvidence({
        ...createEmptyParsedEvidence(),
        notifications: [{ space: 'cdf_idm', externalId: 'n1' }],
      }),
    ).toBe(true);
    expect(
      hasAnyParsedEvidence({
        ...createEmptyParsedEvidence(),
        assets: [{ space: 'cdf_cdm', externalId: 'a1', type: 'asset' }],
      }),
    ).toBe(true);
  });

  it('parsedEvidenceCountForTab counts registry buckets and assets', () => {
    const evidence = {
      ...createEmptyParsedEvidence(),
      files: [{ space: 's', externalId: 'f1' }],
      assets: [{ space: 's', externalId: 'a1', type: 'asset' as const }],
    };
    expect(parsedEvidenceCountForTab('files', evidence)).toBe(1);
    expect(parsedEvidenceCountForTab('assets', evidence)).toBe(1);
    expect(parsedEvidenceCountForTab('timeSeries', evidence)).toBe(0);
  });

  it('InstancePreviewKind covers instance-tier registry rows', () => {
    const instanceTierKinds = DATA_RETRIEVAL_REF_RESOURCE_DEFS.filter(
      (def) => def.preview.tier === 'instance',
    ).map((def) => def.instanceKind);

    expect(new Set(instanceTierKinds)).toEqual(new Set(['notification', 'workOrder']));
    for (const kind of instanceTierKinds) {
      expect(isInstancePreviewKind(kind)).toBe(true);
    }
    expect(isInstancePreviewKind('file')).toBe(false);
  });

  it('preview routing maps registry resources to preview targets and tabs', () => {
    expect(previewTargetKindForRefResourceDef(getRefResourceDef('files'))).toBe('file');
    expect(previewTargetKindForRefResourceDef(getRefResourceDef('timeSeries'))).toBe('timeSeries');
    expect(previewTargetKindForRefResourceDef(getRefResourceDef('notifications'))).toBe(
      'notification',
    );
    expect(previewTargetKindForRefResourceDef(getRefResourceDef('workOrders'))).toBe('workOrder');

    const ref = { space: 'sp', externalId: 'n1' };
    expect(buildEvidencePreviewTarget('notifications', ref)).toEqual({
      kind: 'notification',
      ref,
    });
    expect(tabKindForPreviewTargetKind('notification')).toBe('notifications');
    expect(getRefResourceDefForPreviewTargetKind('workOrder').id).toBe('workOrders');
  });

  it('every registry row and related assets define tab metadata', () => {
    for (const def of DATA_RETRIEVAL_REF_RESOURCE_DEFS) {
      expect(def.tab.label.length).toBeGreaterThan(0);
      expect(def.tab.emptyLabel.length).toBeGreaterThan(0);
      expect(def.tab.icon.length).toBeGreaterThan(0);
    }
    expect(getEvidenceTabMeta('assets').icon).toBe('tool');
  });

  it('classifies asset and equipment cdf-source-ref segments', () => {
    expect(isRelatedAssetSourceRefType('asset')).toBe(true);
    expect(isRelatedAssetSourceRefType('equipment')).toBe(true);
    expect(isRelatedAssetSourceRefType('file')).toBe(false);
    expect(isRegistryCdfSourceRefType('notification')).toBe(true);
    expect(isRegistryCdfSourceRefType('asset')).toBe(false);
    expect(sourceRefTypeToRelatedAssetInstanceType('equipment')).toBe('equipment');
  });

  it('ALL_CDF_SOURCE_REF_TYPES includes registry and related asset segments', () => {
    expect(ALL_CDF_SOURCE_REF_TYPES).toContain('asset');
    expect(ALL_CDF_SOURCE_REF_TYPES).toContain('equipment');
    expect(ALL_CDF_SOURCE_REF_TYPES).toContain('timeseries');
  });

  it('rcaSourceRefAssetsFromEvidence merges primary asset and evidence assets', () => {
    const evidence = {
      ...createEmptyParsedEvidence(),
      assets: [{ space: 'cdf_cdm', externalId: 'eq-1', type: 'equipment' as const }],
    };

    const refs = rcaSourceRefAssetsFromEvidence(evidence, {
      space: 'cdf_cdm',
      externalId: 'pump-1',
      name: 'Feed Pump',
    });

    expect(refs).toHaveLength(2);
    expect(refs[0]).toMatchObject({ externalId: 'pump-1', type: 'asset' });
    expect(refs[1]).toMatchObject({ externalId: 'eq-1', type: 'equipment' });
  });

  it('rcaSourceRefAssetsFromEvidence dedupes primary asset when already in evidence', () => {
    const evidence = {
      ...createEmptyParsedEvidence(),
      assets: [{ space: 'cdf_cdm', externalId: 'pump-1', type: 'asset' as const }],
    };

    const refs = rcaSourceRefAssetsFromEvidence(evidence, {
      space: 'cdf_cdm',
      externalId: 'pump-1',
      name: 'Feed Pump',
    });

    expect(refs).toHaveLength(1);
  });

  it('parseEvidenceAgentPayload loops registry buckets and related entities', () => {
    const parsed = parseEvidenceAgentPayload({
      files: [{ space: 's1', externalId: 'f1' }],
      related_entities: [{ space: 's1', externalId: 'eq1', type: 'equipment' }],
    });

    expect(parsed.files).toHaveLength(1);
    expect(parsed.assets[0]?.type).toBe('equipment');
  });

  it('parseEvidenceAgentPayload accepts legacy related_assets key', () => {
    const parsed = parseEvidenceAgentPayload({
      related_assets: [{ space: 's1', externalId: 'a1', type: 'asset' }],
    });

    expect(parsed.assets[0]?.type).toBe('asset');
  });

  it('getEvidenceRetrievalAgentJsonKeys includes related_entities', () => {
    const keys = getEvidenceRetrievalAgentJsonKeys();
    expect(keys).toContain('related_entities');
    expect(keys).toContain('files');
  });

  it('buildEvidenceRetrievalBucketPromptLines includes related entities line', () => {
    const lines = buildEvidenceRetrievalBucketPromptLines();
    expect(lines.some((line) => line.includes('related_entities'))).toBe(true);
    expect(lines).toHaveLength(DATA_RETRIEVAL_REF_RESOURCE_DEFS.length + 1);
  });

  it('RELATED_ENTITIES_AGENT_DEF maps to assets bucket', () => {
    expect(RELATED_ENTITIES_AGENT_DEF.parsedEvidenceKey).toBe('assets');
    expect(RELATED_ENTITIES_AGENT_DEF.agentJsonKeys).toContain('related_assets');
  });

  it('registry rows with feedsRca define rcaPrompt labels', () => {
    for (const def of RCA_REF_RESOURCE_DEFS) {
      expect(def.rcaPrompt?.sectionLabel.length).toBeGreaterThan(0);
      expect(def.rcaPrompt?.sourceRefLinkLabel.length).toBeGreaterThan(0);
    }
  });
});
