import { describe, expect, it } from 'vitest';

import type { ConfiguredLinkRunDto } from '../../types';
import { ALL_DIMENSION_IDS } from '../dimension/dimensionIds';

import { buildLastRuns } from './lastRuns';

const NEW = '2026-12-02T04:00:00.000Z';
const OLD = '2026-11-20T09:30:00.000Z';
const CORE = 'cdf_cdm:CogniteCore:v1';

describe(buildLastRuns.name, () => {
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
    expect(buildLastRuns({}, []).configured).toEqual({ latestAt: null, current: [], older: [] });
  });
});

function link(view: string, property: string, measuredAt: string, model = CORE): ConfiguredLinkRunDto {
  return { model, view, property, measuredAt };
}
