import { describe, expect, it } from 'vitest';

import type { ConfiguredLinkRunDto, ExclusionRuleDto, ExclusionRulesDto } from '../../types';
import { ALL_DIMENSION_IDS } from '../dimension/dimensionIds';

import { buildLastRuns } from './lastRuns';

const NEW = '2026-12-02T04:00:00.000Z';
const OLD = '2026-11-20T09:30:00.000Z';
const CORE = 'cdf_cdm:CogniteCore:v1';

describe(buildLastRuns.name, () => {
  it('does not let a time that cannot be read decide which links are the newest', () => {
    const link = (measuredAt: string, property: string) => ({ model: 'sp:M:v1', view: 'V', property, measuredAt });
    const { configured } = buildLastRuns(undefined, [link('not a date', 'bad'), link('2026-10-02T00:00:00.000Z', 'good')]);

    expect(configured.latestAt).toBe('2026-10-02T00:00:00.000Z');
    expect(configured.current.flatMap((view) => view.links.map((entry) => entry.property))).toEqual(['good']);
  });

  it('lists every dimension in the order of the dashboard, with the time of its run or none', () => {
    const { dimensions } = buildLastRuns({ files: NEW, 'model-3d': OLD }, []);

    expect(dimensions.map((entry) => entry.id)).toEqual(ALL_DIMENSION_IDS);
    expect(dimensions.find((entry) => entry.id === 'files')?.measuredAt).toBe(NEW);
    expect(dimensions.find((entry) => entry.id === 'model-3d')?.measuredAt).toBe(OLD);
    expect(dimensions.find((entry) => entry.id === 'maintenance')?.measuredAt).toBeNull();
  });

  it('has no dimension measured while the runs are read', () => {
    expect(buildLastRuns(undefined, []).dimensions.every((entry) => entry.measuredAt === null)).toBe(true);
  });

  it('puts the links of the newest configured run in blocks by model and view, in alphabetical order', () => {
    const { configured } = buildLastRuns({}, [
      link('CogniteEquipment', 'equipmentType', NEW),
      link('CogniteAsset', 'type', NEW),
      link('CogniteAsset', 'assetClass', NEW),
      link('Widget', 'owner', NEW, 'my_space:MyModel:v2'),
    ]);

    expect(configured.latestAt).toBe(NEW);
    expect(configured.older).toEqual([]);
    expect(configured.current).toEqual([
      { model: CORE, view: 'CogniteAsset', links: [{ property: 'assetClass', measuredAt: NEW }, { property: 'type', measuredAt: NEW }] },
      { model: CORE, view: 'CogniteEquipment', links: [{ property: 'equipmentType', measuredAt: NEW }] },
      { model: 'my_space:MyModel:v2', view: 'Widget', links: [{ property: 'owner', measuredAt: NEW }] },
    ]);
  });

  it('lists the links of an earlier run apart, each with its own time, and does not call them removed', () => {
    const { configured } = buildLastRuns({}, [
      link('CogniteAsset', 'type', NEW),
      link('CogniteAsset', 'assetClass', OLD),
      link('CogniteEquipment', 'equipmentType', OLD),
    ]);

    expect(configured.current.map((block) => block.links.map((entry) => entry.property))).toEqual([['type']]);
    expect(configured.older).toEqual([
      { model: CORE, view: 'CogniteAsset', links: [{ property: 'assetClass', measuredAt: OLD }] },
      { model: CORE, view: 'CogniteEquipment', links: [{ property: 'equipmentType', measuredAt: OLD }] },
    ]);
  });

  it('tells the newest run by time, not by how the times are written', () => {
    const { configured } = buildLastRuns({}, [
      link('CogniteAsset', 'type', '2026-12-02T04:00:00Z'),
      link('CogniteAsset', 'assetClass', '2026-12-02T04:00:00.000Z'),
      link('CogniteAsset', 'parent', '2026-12-02T03:00:00.000Z'),
    ]);

    expect(configured.current[0]?.links.map((entry) => entry.property)).toEqual(['assetClass', 'type']);
    expect(configured.older[0]?.links.map((entry) => entry.property)).toEqual(['parent']);
  });

  it('has no configured run when no link was measured', () => {
    expect(buildLastRuns({}, []).configured).toEqual({ latestAt: null, current: [], older: [], rules: NO_RULES });
  });
});

const NO_RULES = { applied: 0, deployment: 0, file: 0, unknown: 0 };

describe('the rules each result was measured under', () => {
  const rules: ExclusionRulesDto = {
    differs: true,
    groups: [
      {
        dimensionIds: ['files', 'maintenance'],
        configured: false,
        rules: [dtoRule('A', 'deployment'), dtoRule('B', 'file'), dtoRule('C', null), { ...dtoRule('S', 'file'), status: 'skipped' }],
      },
      { dimensionIds: [], configured: true, rules: [dtoRule('A', 'deployment')] },
    ],
  };

  it('counts the applied rules of a dimension by where they came from, and leaves skipped ones out', () => {
    const { dimensions } = buildLastRuns({ files: NEW }, [], rules);

    expect(dimensions.find((entry) => entry.id === 'files')?.rules).toEqual({ applied: 3, deployment: 1, file: 1, unknown: 1 });
    expect(dimensions.find((entry) => entry.id === 'maintenance')?.rules).toEqual({ applied: 3, deployment: 1, file: 1, unknown: 1 });
  });

  it('counts the rules of the configured metrics from their own set', () => {
    const { configured } = buildLastRuns({}, [link('CogniteAsset', 'type', NEW)], rules);

    expect(configured.rules).toEqual({ applied: 1, deployment: 1, file: 0, unknown: 0 });
  });

  it('has none for a dimension no set holds, and while the rules are read', () => {
    expect(buildLastRuns({}, [], rules).dimensions.find((entry) => entry.id === 'model-3d')?.rules).toEqual(NO_RULES);
    expect(buildLastRuns({}, [], undefined).dimensions[0]?.rules).toEqual(NO_RULES);
  });
});

function dtoRule(label: string, source: ExclusionRuleDto['source']): ExclusionRuleDto {
  return {
    label,
    appliesTo: 'assets',
    field: 'name',
    operator: 'startsWith',
    value: 'TEST_',
    status: 'applied',
    reason: null,
    source,
    excluded: 1,
    matchedNothing: false,
  };
}

function link(view: string, property: string, measuredAt: string, model = CORE): ConfiguredLinkRunDto {
  return { model, view, property, measuredAt };
}
