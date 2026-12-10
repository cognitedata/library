import { describe, expect, it } from 'vitest';

import type { DimensionId, ExclusionRuleDto, ExclusionRulesDto, RunExclusionRule } from '../../types';
import { ALL_DIMENSION_IDS } from '../dimension/dimensionIds';

import {
  compareLinks,
  deploymentRuleCount,
  describeSetup,
  isRuleUsed,
  KIND_DIMENSIONS,
  linksOfModels,
  linksOfRunConfiguration,
  requestOfSetup,
  toRunInput,
  validateRunSetup,
  type RunSetup,
  type SetupFile,
} from './runSetup';

const PUMP_OWNER = { model: 'sp:Plant:v1', link: 'Pump.owner' };
const PUMP_SITE = { model: 'sp:Plant:v1', link: 'Pump.site' };
const CORE_PARENT = { model: 'cdf_cdm:CogniteCore:v1', link: 'CogniteAsset.parent' };

const TEST_ASSETS = rule('Test assets', 'assets');
const SPARE_PUMPS = rule('Spare pumps', 'Pump');
const PLANT_PUMPS = rule('Plant pumps', 'sp:Plant:v1/Pump');
const OLD_FILES = rule('Old files', 'files');

const FILE: SetupFile = {
  models: [
    { model: 'sp:Plant:v1', links: ['Pump.owner', 'Pump.site'] },
    { model: 'cdf_cdm:CogniteCore:v1', links: ['CogniteAsset.parent'] },
  ],
  exclusionRules: [TEST_ASSETS, SPARE_PUMPS, PLANT_PUMPS, OLD_FILES],
};

describe(validateRunSetup.name, () => {
  it('finds nothing wrong with all the default dimensions and no file', () => {
    expect(validateRunSetup(setup(), null)).toEqual([]);
  });

  it('refuses a run that measures nothing, however nothing is written', () => {
    expect(validateRunSetup(setup({ dimensions: { kind: 'none' } }), FILE)).toEqual(['nothing-measured']);
    expect(
      validateRunSetup(setup({ dimensions: { kind: 'some', ids: [] }, configured: { kind: 'some', links: [] } }), FILE)
    ).toEqual(['nothing-measured']);
  });

  it('needs a file, with links, to measure the configured metrics', () => {
    const everything = setup({ configured: { kind: 'all' } });

    expect(validateRunSetup(everything, null)).toEqual(['configured-needs-file']);
    expect(validateRunSetup(everything, { models: [], exclusionRules: [] })).toEqual(['configured-needs-links']);
  });

  it('refuses a chosen link that the file does not have', () => {
    const chosen = setup({ configured: { kind: 'some', links: [PUMP_OWNER, { model: 'sp:Plant:v1', link: 'Pump.gone' }] } });

    expect(validateRunSetup(chosen, FILE)).toEqual(['link-not-in-file']);
  });

  it('refuses a ticked rule that the file does not have', () => {
    expect(validateRunSetup(setup({ ruleLabels: ['Old files', 'Nope'] }), FILE)).toEqual(['rule-not-in-file']);
    expect(validateRunSetup(setup({ ruleLabels: ['Old files'] }), null)).toEqual(['rule-not-in-file']);
  });

  it('reports every problem, not only the first', () => {
    const noFile = setup({ dimensions: { kind: 'none' }, configured: { kind: 'all' }, ruleLabels: ['Nope'] });
    const nothing = setup({ dimensions: { kind: 'none' }, ruleLabels: ['Nope'] });

    expect(validateRunSetup(noFile, null)).toEqual(['configured-needs-file', 'rule-not-in-file']);
    expect(validateRunSetup(nothing, FILE)).toEqual(['nothing-measured', 'rule-not-in-file']);
  });
});

describe(toRunInput.name, () => {
  it.each<{ name: string; given: Partial<RunSetup>; links: unknown; scope: unknown }>([
    {
      name: 'all dimensions, no configured metrics',
      given: {},
      links: [],
      scope: { dimensions: 'all', configured: false },
    },
    {
      name: 'all dimensions and all the file links',
      given: { configured: { kind: 'all' } },
      links: [
        { model: 'sp:Plant:v1', links: ['Pump.owner', 'Pump.site'] },
        { model: 'cdf_cdm:CogniteCore:v1', links: ['CogniteAsset.parent'] },
      ],
      scope: { dimensions: 'all', configured: true },
    },
    {
      name: 'some dimensions, no configured metrics',
      given: { dimensions: { kind: 'some', ids: ['files', 'time-series'] } },
      links: [],
      scope: { dimensions: ['files', 'time-series'], configured: false },
    },
    {
      name: 'some dimensions and some links, grouped by model',
      given: {
        dimensions: { kind: 'some', ids: ['files'] },
        configured: { kind: 'some', links: [PUMP_OWNER, CORE_PARENT, PUMP_SITE, PUMP_OWNER] },
      },
      links: [
        { model: 'sp:Plant:v1', links: ['Pump.owner', 'Pump.site'] },
        { model: 'cdf_cdm:CogniteCore:v1', links: ['CogniteAsset.parent'] },
      ],
      scope: { dimensions: ['files'], configured: true },
    },
    {
      name: 'no dimensions and all the links',
      given: { dimensions: { kind: 'none' }, configured: { kind: 'all' } },
      links: [
        { model: 'sp:Plant:v1', links: ['Pump.owner', 'Pump.site'] },
        { model: 'cdf_cdm:CogniteCore:v1', links: ['CogniteAsset.parent'] },
      ],
      scope: { dimensions: [], configured: true },
    },
    {
      name: 'no dimensions and one link',
      given: { dimensions: { kind: 'none' }, configured: { kind: 'some', links: [PUMP_SITE] } },
      links: [{ model: 'sp:Plant:v1', links: ['Pump.site'] }],
      scope: { dimensions: [], configured: true },
    },
  ])('maps $name to the input the workflow takes', ({ given, links, scope }) => {
    const input = toRunInput(setup(given), FILE);

    expect(input.extraLinks).toEqual(links);
    expect(input.scope).toEqual(scope);
  });

  it('refuses to start a run that measures nothing', () => {
    expect(() => toRunInput(setup({ dimensions: { kind: 'none' } }), FILE)).toThrow('nothing-measured');
  });

  it('refuses configured metrics without a file', () => {
    expect(() => toRunInput(setup({ configured: { kind: 'all' } }), null)).toThrow('configured-needs-file');
  });

  it('sends the ticked rules of the file, in the order of the file, and leaves the others out', () => {
    const input = toRunInput(setup({ ruleLabels: ['Old files', 'Test assets'] }), FILE);

    expect(input.exclusionRules.map((entry) => entry.label)).toEqual(['Test assets', 'Old files']);
  });

  it('sends the ticked rules with a run that measures no configured metrics', () => {
    const input = toRunInput(setup({ configured: { kind: 'none' }, ruleLabels: ['Test assets'] }), FILE);

    expect(input.scope).toEqual({ dimensions: 'all', configured: false });
    expect(input.exclusionRules).toEqual([TEST_ASSETS]);
  });

  it('sends no rules when none is ticked or there is no file', () => {
    expect(toRunInput(setup(), FILE).exclusionRules).toEqual([]);
    expect(toRunInput(setup(), null).exclusionRules).toEqual([]);
  });

  it('copies what it was given, so that the input can be changed without changing the file', () => {
    const listed = rule('Listed', 'assets', { value: ['a', 'b'], operator: 'in' });
    const file: SetupFile = { models: FILE.models, exclusionRules: [listed] };

    const input = toRunInput(setup({ ruleLabels: ['Listed'], configured: { kind: 'all' } }), file);

    expect(input.exclusionRules[0]).toEqual(listed);
    expect(input.exclusionRules[0]?.value).not.toBe(listed.value);
    expect(input.extraLinks[0]?.links).not.toBe(file.models[0]?.links);
  });
});

describe(linksOfModels.name, () => {
  it('lists the links of every model, each with its model', () => {
    expect(linksOfModels(FILE.models)).toEqual([PUMP_OWNER, PUMP_SITE, CORE_PARENT]);
  });
});

describe(linksOfRunConfiguration.name, () => {
  it('lists the links the latest run measured, with their models', () => {
    const links = linksOfRunConfiguration({
      runTimestamp: '2026-12-01T04:00:00Z',
      models: [
        { model: 'sp:Plant:v1', views: [{ view: 'Pump', properties: ['owner', 'site'] }, { view: 'Valve', properties: ['line'] }] },
        { model: 'cdf_cdm:CogniteCore:v1', views: [{ view: 'CogniteAsset', properties: ['parent'] }] },
      ],
    });

    expect(links).toEqual([PUMP_OWNER, PUMP_SITE, { model: 'sp:Plant:v1', link: 'Valve.line' }, CORE_PARENT]);
  });

  it('has none when there was no run, or it cannot be read', () => {
    expect(linksOfRunConfiguration(null)).toEqual([]);
    expect(linksOfRunConfiguration(undefined)).toEqual([]);
  });
});

describe(compareLinks.name, () => {
  it('says which links are new and which current ones the file leaves out', () => {
    const result = compareLinks([PUMP_OWNER, PUMP_SITE], [PUMP_OWNER, CORE_PARENT]);

    expect(result).toEqual({ added: [PUMP_SITE], notInFile: [CORE_PARENT] });
  });

  it('finds nothing to say about equal sets, whatever their order', () => {
    expect(compareLinks([PUMP_OWNER, PUMP_SITE], [PUMP_SITE, PUMP_OWNER])).toEqual({ added: [], notInFile: [] });
  });

  it('has every link of the file as new when nothing is current yet, and none left out', () => {
    expect(compareLinks([PUMP_OWNER], [])).toEqual({ added: [PUMP_OWNER], notInFile: [] });
  });

  it('counts a link once, however often it is listed', () => {
    expect(compareLinks([PUMP_OWNER, PUMP_OWNER], [CORE_PARENT, CORE_PARENT])).toEqual({
      added: [PUMP_OWNER],
      notInFile: [CORE_PARENT],
    });
  });

  it('tells two links of the same name in different models apart', () => {
    const other = { model: 'sp:Other:v1', link: 'Pump.owner' };

    expect(compareLinks([other], [PUMP_OWNER])).toEqual({ added: [other], notInFile: [PUMP_OWNER] });
  });
});

describe('the dimensions that count each kind of entity', () => {
  it('are the table of spec 001, section 5.1', () => {
    expect(KIND_DIMENSIONS).toEqual({
      assets: ['asset-hierarchy', 'time-series', 'model-3d'],
      equipment: ['equipment-asset'],
      timeSeries: ['time-series'],
      workOrders: ['maintenance'],
      notifications: ['maintenance'],
      files: ['files'],
      objects3d: ['model-3d'],
      annotations: ['file-annotation'],
    });
  });

  it('name only dimensions the dashboard has', () => {
    for (const dimensions of Object.values(KIND_DIMENSIONS)) {
      for (const id of dimensions) {
        expect(ALL_DIMENSION_IDS).toContain(id);
      }
    }
  });
});

describe(isRuleUsed.name, () => {
  it('is true for a rule on a kind when the run includes a dimension that counts it', () => {
    expect(isRuleUsed(TEST_ASSETS, setup(), null)).toBe(true);
    expect(isRuleUsed(OLD_FILES, setup({ dimensions: { kind: 'some', ids: ['files'] } }), null)).toBe(true);
  });

  it('is false for a rule on a kind when no dimension of the run counts it', () => {
    expect(isRuleUsed(OLD_FILES, setup({ dimensions: { kind: 'some', ids: ['time-series'] } }), null)).toBe(false);
    expect(isRuleUsed(OLD_FILES, setup({ dimensions: { kind: 'none' }, configured: { kind: 'all' } }), FILE)).toBe(
      false
    );
  });

  it('counts every dimension a kind feeds: assets are counted in three', () => {
    for (const id of ['asset-hierarchy', 'time-series', 'model-3d'] satisfies DimensionId[]) {
      expect(isRuleUsed(TEST_ASSETS, setup({ dimensions: { kind: 'some', ids: [id] } }), null)).toBe(true);
    }
    expect(isRuleUsed(TEST_ASSETS, setup({ dimensions: { kind: 'some', ids: ['maintenance'] } }), null)).toBe(false);
  });

  it('is true for a rule on a kind when a measured link is on its Core view', () => {
    const onlyTheLink = setup({ dimensions: { kind: 'none' }, configured: { kind: 'some', links: [CORE_PARENT] } });

    expect(isRuleUsed(TEST_ASSETS, onlyTheLink, FILE)).toBe(true);
  });

  it('is false for a rule on a kind when the link on its Core view is not measured', () => {
    const otherLink = setup({ dimensions: { kind: 'none' }, configured: { kind: 'some', links: [PUMP_OWNER] } });

    expect(isRuleUsed(TEST_ASSETS, otherLink, FILE)).toBe(false);
  });

  it('does not reach annotations through a link, because they are edges and not nodes', () => {
    const annotations = rule('Annotations', 'annotations');
    const link = { model: 'cdf_cdm:CogniteCore:v1', link: 'CogniteDiagramAnnotation.source' };
    const file: SetupFile = { models: [{ model: link.model, links: [link.link] }], exclusionRules: [annotations] };

    const onlyTheLink = setup({ dimensions: { kind: 'none' }, configured: { kind: 'all' } });

    expect(isRuleUsed(annotations, onlyTheLink, file)).toBe(false);
  });

  it('is true for a rule on a custom view only when a link on that view is measured', () => {
    const all = setup({ dimensions: { kind: 'none' }, configured: { kind: 'all' } });
    const site = setup({ dimensions: { kind: 'none' }, configured: { kind: 'some', links: [PUMP_SITE] } });
    const other = setup({ dimensions: { kind: 'none' }, configured: { kind: 'some', links: [CORE_PARENT] } });

    expect(isRuleUsed(SPARE_PUMPS, all, FILE)).toBe(true);
    expect(isRuleUsed(SPARE_PUMPS, site, FILE)).toBe(true);
    expect(isRuleUsed(SPARE_PUMPS, other, FILE)).toBe(false);
    expect(isRuleUsed(SPARE_PUMPS, setup(), FILE)).toBe(false); // the default dimensions do not read the file's views
  });

  it('names the model when the rule writes the view in full, and tells equal view names apart', () => {
    const all = setup({ dimensions: { kind: 'none' }, configured: { kind: 'all' } });
    const elsewhere: SetupFile = {
      models: [{ model: 'sp:Other:v1', links: ['Pump.owner'] }],
      exclusionRules: [PLANT_PUMPS],
    };

    expect(isRuleUsed(PLANT_PUMPS, all, FILE)).toBe(true);
    expect(isRuleUsed(PLANT_PUMPS, all, elsewhere)).toBe(false);
  });

  it('is false for a rule on something that is neither a kind nor a view of the file', () => {
    expect(isRuleUsed(rule('Unknown', 'widgets'), setup({ configured: { kind: 'all' } }), FILE)).toBe(false);
  });
});

describe(requestOfSetup.name, () => {
  it.each<{ name: string; given: Partial<RunSetup>; expected: unknown }>([
    { name: 'all dimensions without links', given: {}, expected: { kind: 'dimensions' } },
    { name: 'all dimensions with all links', given: { configured: { kind: 'all' } }, expected: { kind: 'everything' } },
    {
      name: 'no dimensions with all links',
      given: { dimensions: { kind: 'none' }, configured: { kind: 'all' } },
      expected: { kind: 'configured' },
    },
    {
      name: 'one dimension without links',
      given: { dimensions: { kind: 'some', ids: ['files'] } },
      expected: { kind: 'dimension', dimensionId: 'files' },
    },
    {
      name: 'some dimensions with some links',
      given: { dimensions: { kind: 'some', ids: ['files', 'maintenance'] }, configured: { kind: 'some', links: [PUMP_SITE] } },
      expected: { kind: 'selection', dimensionIds: ['files', 'maintenance'], links: [PUMP_SITE] },
    },
    {
      name: 'all dimensions with some links',
      given: { configured: { kind: 'some', links: [PUMP_SITE] } },
      expected: { kind: 'selection', dimensionIds: ALL_DIMENSION_IDS, links: [PUMP_SITE] },
    },
  ])('names $name as the kind of run the dashboard already knows', ({ given, expected }) => {
    expect(requestOfSetup(setup(given), FILE)).toEqual(expected);
  });
});

describe(deploymentRuleCount.name, () => {
  it('counts the rules of the deployment that the current runs applied, each once however many groups hold it', () => {
    const rules: ExclusionRulesDto = {
      differs: true,
      groups: [
        { dimensionIds: ['files'], configured: false, rules: [dtoRule('A', 'deployment'), dtoRule('F', 'file')] },
        { dimensionIds: ['maintenance'], configured: false, rules: [dtoRule('A', 'deployment'), dtoRule('B', 'deployment')] },
      ],
    };

    expect(deploymentRuleCount(rules)).toBe(2);
  });

  it('leaves out rules of the file, rules of unknown source and rules that were skipped', () => {
    const rules: ExclusionRulesDto = {
      differs: false,
      groups: [
        {
          dimensionIds: ['files'], configured: false,
          rules: [dtoRule('F', 'file'), dtoRule('U', null), { ...dtoRule('S', 'deployment'), status: 'skipped' }],
        },
      ],
    };

    expect(deploymentRuleCount(rules)).toBe(0);
  });

  it('is none while the rules are read or when they cannot be', () => {
    expect(deploymentRuleCount(undefined)).toBe(0);
    expect(deploymentRuleCount({ groups: [], differs: false })).toBe(0);
  });
});

describe(describeSetup.name, () => {
  it('counts what a run measures and the rules it sends', () => {
    const summary = describeSetup(
      setup({ configured: { kind: 'some', links: [PUMP_OWNER, PUMP_SITE] }, ruleLabels: ['Test assets'] }),
      FILE
    );

    expect(summary).toEqual({
      dimensions: 'all',
      dimensionCount: ALL_DIMENSION_IDS.length,
      links: 'some',
      linkCount: 2,
      ruleCount: 1,
    });
  });

  it('counts all the links of the file for all links, and none without a file', () => {
    expect(describeSetup(setup({ configured: { kind: 'all' } }), FILE)).toMatchObject({ links: 'all', linkCount: 3 });
    expect(describeSetup(setup({ configured: { kind: 'all' } }), null)).toMatchObject({ links: 'all', linkCount: 0 });
  });

  it('reads an empty choice as none', () => {
    const summary = describeSetup(
      setup({ dimensions: { kind: 'some', ids: [] }, configured: { kind: 'some', links: [] } }),
      FILE
    );

    expect(summary).toMatchObject({ dimensions: 'none', dimensionCount: 0, links: 'none', linkCount: 0 });
  });
});

function setup(given: Partial<RunSetup> = {}): RunSetup {
  return { dimensions: { kind: 'all' }, configured: { kind: 'none' }, ruleLabels: [], ...given };
}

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

function rule(label: string, appliesTo: string, overrides: Partial<RunExclusionRule> = {}): RunExclusionRule {
  return { label, appliesTo, field: 'name', operator: 'startsWith', value: 'TEST_', ...overrides };
}
