import { describe, expect, it } from 'vitest';

import type { RunConfigurationDto } from '../../types';

import {
  getRunCustomConfigDisabledReasonKey,
  hasPendingRunConfig,
  exclusionRulesOfFile,
  MAX_CONFIG_FILE_CHARS,
  MAX_FILE_RULES,
  parseRunConfigFile,
  runConfigModelsEqual,
  runConfigModelsFromLatestRun,
  toRunPayload,
  type RunConfigModel,
} from './runConfigFile';
import { RUN_CONFIG_FILE_EXAMPLE_YAML } from './runConfigFileExample';

const CORE = 'cdf_cdm:CogniteCore:v1';
const MODELS_ONLY_YAML = `- model: ${CORE}
  links:
    - CogniteAsset.type
    - CogniteEquipment.equipmentType
- model: my_space:MyModel:v2
  links:
    - MyView.owner
`;

describe(parseRunConfigFile.name, () => {
  it('reads a YAML file: a list of data models, each with its View.property links', () => {
    expect(parseRunConfigFile(MODELS_ONLY_YAML)).toEqual({
      ok: true,
      models: [
        { model: CORE, links: ['CogniteAsset.type', 'CogniteEquipment.equipmentType'] },
        { model: 'my_space:MyModel:v2', links: ['MyView.owner'] },
      ],
      exclusionRules: [],
    });
  });

  it('reads the same structure as JSON', () => {
    const json = JSON.stringify([{ model: CORE, links: ['CogniteAsset.type'] }]);

    expect(parseRunConfigFile(json)).toEqual({ ok: true, models: [{ model: CORE, links: ['CogniteAsset.type'] }], exclusionRules: [] });
  });

  it('trims the text it reads', () => {
    const file = `- model: "  ${CORE} "\n  links: ["  CogniteAsset.type "]`;

    expect(parseRunConfigFile(file)).toEqual({ ok: true, models: [{ model: CORE, links: ['CogniteAsset.type'] }], exclusionRules: [] });
  });

  it.each([
    ['', 'empty'],
    ['   \n# only a comment\n', 'empty'],
    ['[]', 'empty'],
    ['model: x', 'unknown-section'],
    ['models: x', 'section-not-a-list'],
    ['exclusionRules: {}', 'section-not-a-list'],
    ['models: []', 'empty'],
    ['{}', 'empty'],
    ['just text', 'not-a-list'],
    ['- just text', 'entry-not-a-mapping'],
    ['- links: [A.b]', 'model-missing'],
    ['- model: cdf_cdm:CogniteCore\n  links: [A.b]', 'model-format'],
    ['- model: a::v1\n  links: [A.b]', 'model-format'],
    [`- model: ${CORE}`, 'links-missing'],
    [`- model: ${CORE}\n  links: []`, 'links-missing'],
    [`- model: ${CORE}\n  links: [CogniteAsset]`, 'link-format'],
    [`- model: ${CORE}\n  links: [A.b.c]`, 'link-format'],
    [`- model: ${CORE}\n  links: [.type]`, 'link-format'],
    [`- model: ${CORE}\n  links: [3]`, 'link-format'],
    [`- model: ${CORE}\n  links: [A.b, A.b]`, 'link-duplicate'],
  ])('rejects %j with the problem %s', (text, code) => {
    const result = parseRunConfigFile(text);

    expect(result.ok).toBe(false);
    expect(result.ok ? [] : result.errors.map((error) => error.code)).toContain(code);
  });

  it('names the entry that is wrong, so the file can be fixed', () => {
    const result = parseRunConfigFile(`- model: ${CORE}\n  links: [A.b]\n- model: bad\n  links: [C.d]`);

    expect(result).toMatchObject({ ok: false, errors: [{ code: 'model-format', subject: 'bad' }] });
  });

  it('reports every problem, not only the first', () => {
    const result = parseRunConfigFile('- model: bad\n  links: [nope]');

    expect(result.ok ? [] : result.errors.map((error) => error.code)).toEqual(['model-format', 'link-format']);
  });

  it('rejects text that is neither YAML nor JSON', () => {
    const result = parseRunConfigFile('- model: [unclosed');

    expect(result).toMatchObject({ ok: false, errors: [{ code: 'unreadable' }] });
  });

  it('rejects a file that is too large to send with a run', () => {
    const result = parseRunConfigFile('#'.repeat(MAX_CONFIG_FILE_CHARS + 1));

    expect(result).toMatchObject({ ok: false, errors: [{ code: 'too-large' }] });
  });
});

const RULE = { label: 'Test assets', appliesTo: 'assets', field: 'name', operator: 'startsWith', value: 'TEST-' };

function withRules(rules: unknown): string {
  return JSON.stringify({ models: [{ model: CORE, links: ['CogniteAsset.type'] }], exclusionRules: rules });
}

describe('the exclusionRules section', () => {
  it('reads the example file with its rules', () => {
    const result = parseRunConfigFile(RUN_CONFIG_FILE_EXAMPLE_YAML);

    expect(result.ok && result.exclusionRules.map((rule) => rule.label)).toEqual(['Test assets', 'Not from PI']);
    expect(result.ok && result.models).toHaveLength(2);
  });

  it('is read next to the models, and a file may carry the rules alone', () => {
    expect(parseRunConfigFile(withRules([RULE]))).toEqual({
      ok: true,
      models: [{ model: CORE, links: ['CogniteAsset.type'] }],
      exclusionRules: [RULE],
    });
    expect(parseRunConfigFile(JSON.stringify({ exclusionRules: [RULE] }))).toEqual({
      ok: true,
      models: [],
      exclusionRules: [RULE],
    });
  });

  it('trims the text of a rule and drops the value of isEmpty and isNotEmpty', () => {
    const result = parseRunConfigFile(
      withRules([{ label: ' a ', appliesTo: ' assets', field: 'description ', operator: 'isEmpty', value: 'x' }])
    );

    expect(result.ok && result.exclusionRules).toEqual([
      { label: 'a', appliesTo: 'assets', field: 'description', operator: 'isEmpty' },
    ]);
  });

  it('takes a list for in, and a number or a true or false value where the operator compares one', () => {
    const result = parseRunConfigFile(
      withRules([
        { label: 'a', appliesTo: 'assets', field: 'source', operator: 'in', value: ['PI', 'SAP'] },
        { label: 'b', appliesTo: 'assets', field: 'tier', operator: 'greaterThan', value: 2 },
        { label: 'c', appliesTo: 'assets', field: 'isStep', operator: 'equals', value: false },
      ])
    );

    expect(result.ok && result.exclusionRules).toEqual([
      { label: 'a', appliesTo: 'assets', field: 'source', operator: 'in', value: ['PI', 'SAP'] },
      { label: 'b', appliesTo: 'assets', field: 'tier', operator: 'greaterThan', value: 2 },
      { label: 'c', appliesTo: 'assets', field: 'isStep', operator: 'equals', value: false },
    ]);
  });

  it('keeps a value of 0, and refuses true or false inside an in list', () => {
    const zero = parseRunConfigFile(withRules([{ ...RULE, operator: 'greaterThan', value: 0 }]));
    const flags = parseRunConfigFile(withRules([{ ...RULE, operator: 'in', value: [true] }]));

    expect(zero.ok && zero.exclusionRules[0]?.value).toBe(0);
    expect(flags.ok).toBe(false);
  });

  it('reads a section left empty (nothing under its name) as no entries', () => {
    expect(parseRunConfigFile('models:\nexclusionRules:\n  - label: a\n    appliesTo: assets\n    field: name\n    operator: isEmpty')).toMatchObject({
      ok: true,
      models: [],
    });
  });

  it.each([
    ['not a list', 'section-not-a-list', { a: 1 }],
    ['not a mapping', 'rule-not-a-mapping', ['text']],
    ['no label', 'rule-key-missing', [{ ...RULE, label: undefined }]],
    ['a blank field', 'rule-key-missing', [{ ...RULE, field: '  ' }]],
    ['no appliesTo', 'rule-key-missing', [{ ...RULE, appliesTo: undefined }]],
    ['an unknown operator', 'rule-operator-unknown', [{ ...RULE, operator: 'matches' }]],
    ['no value for startsWith', 'rule-value', [{ ...RULE, value: undefined }]],
    ['a blank value', 'rule-value', [{ ...RULE, value: '  ' }]],
    ['a list for equals', 'rule-value', [{ ...RULE, operator: 'equals', value: ['a'] }]],
    ['a text for in', 'rule-value', [{ ...RULE, operator: 'in', value: 'a' }]],
    ['an empty list for in', 'rule-value', [{ ...RULE, operator: 'in', value: [] }]],
    ['a mapping as the value', 'rule-value', [{ ...RULE, value: { a: 1 } }]],
    ['a label used twice', 'rule-label-duplicate', [RULE, { ...RULE, label: ' TEST ASSETS ' }]],
  ])('rejects a rule with %s as %s', (_name, code, rules) => {
    const result = parseRunConfigFile(withRules(rules));

    expect(result.ok).toBe(false);
    expect(result.ok ? [] : result.errors.map((error) => error.code)).toContain(code);
  });

  it('names the rule that is wrong, so the file can be fixed', () => {
    const result = parseRunConfigFile(withRules([RULE, { ...RULE, label: 'Bad', operator: 'matches' }]));

    expect(result).toMatchObject({ ok: false, errors: [{ code: 'rule-operator-unknown', subject: 'Bad: matches' }] });
  });

  it('names the problem without "undefined" or an empty label', () => {
    const noOperator = parseRunConfigFile(withRules([{ ...RULE, operator: undefined }]));
    const noLabel = parseRunConfigFile(withRules([{ ...RULE, label: undefined, field: undefined }]));

    expect(noOperator).toMatchObject({ errors: [{ code: 'rule-operator-unknown', subject: 'Test assets: operator' }] });
    expect(noLabel).toMatchObject({
      errors: [
        { code: 'rule-key-missing', subject: 'label' },
        { code: 'rule-key-missing', subject: 'field' },
      ],
    });
  });

  it('reports the problems of the models and of the rules together', () => {
    const result = parseRunConfigFile(
      JSON.stringify({ models: [{ model: 'bad', links: ['A.b'] }], exclusionRules: [{ ...RULE, operator: 'x' }] })
    );

    expect(result.ok ? [] : result.errors.map((error) => error.code)).toEqual(['model-format', 'rule-operator-unknown']);
  });

  it('rejects more rules than a run can hold', () => {
    const rules = Array.from({ length: MAX_FILE_RULES + 1 }, (_, index) => ({ ...RULE, label: `rule ${index}` }));

    expect(parseRunConfigFile(withRules(rules))).toMatchObject({ ok: false, errors: [{ code: 'too-many-rules' }] });
  });
});

describe(exclusionRulesOfFile.name, () => {
  it('is the rules of a file that reads, and none for a file that does not or for no file', () => {
    expect(exclusionRulesOfFile({ text: withRules([RULE]) })).toEqual([RULE]);
    expect(exclusionRulesOfFile({ text: 'not: [valid' })).toEqual([]);
    expect(exclusionRulesOfFile(null)).toEqual([]);
  });
});

describe(toRunPayload.name, () => {
  it('is the extraLinks the function takes in its payload', () => {
    expect(toRunPayload([{ model: CORE, links: ['CogniteAsset.type'] }])).toEqual({
      extraLinks: [{ model: CORE, links: ['CogniteAsset.type'] }],
    });
  });
});

describe(runConfigModelsFromLatestRun.name, () => {
  it('flattens views and properties into View.property links', () => {
    const configuration: RunConfigurationDto = {
      runTimestamp: '2026-10-15T17:45:27.000Z',
      models: [
        {
          model: CORE,
          views: [
            { view: 'CogniteAsset', properties: ['type', 'assetClass'] },
            { view: 'CogniteEquipment', properties: ['equipmentType'] },
          ],
        },
      ],
    };

    expect(runConfigModelsFromLatestRun(configuration)).toEqual([
      {
        model: CORE,
        links: ['CogniteAsset.type', 'CogniteAsset.assetClass', 'CogniteEquipment.equipmentType'],
      },
    ]);
  });
});

describe(runConfigModelsEqual.name, () => {
  const a: RunConfigModel[] = [
    { model: CORE, links: ['CogniteAsset.type', 'CogniteEquipment.equipmentType'] },
    { model: 'my_space:MyModel:v2', links: ['MyView.owner'] },
  ];

  it('treats the same models and links as equal regardless of order', () => {
    const shuffled: RunConfigModel[] = [
      { model: 'my_space:MyModel:v2', links: ['MyView.owner'] },
      { model: CORE, links: ['CogniteEquipment.equipmentType', 'CogniteAsset.type'] },
    ];

    expect(runConfigModelsEqual(a, shuffled)).toBe(true);
  });

  it('is false when a link differs', () => {
    expect(
      runConfigModelsEqual(a, [
        { model: CORE, links: ['CogniteAsset.type'] },
        { model: 'my_space:MyModel:v2', links: ['MyView.owner'] },
      ])
    ).toBe(false);
  });
});

describe(hasPendingRunConfig.name, () => {
  const models: RunConfigModel[] = [{ model: CORE, links: ['CogniteAsset.type'] }];

  it('is false while the latest run is still loading', () => {
    expect(hasPendingRunConfig(models, undefined)).toBe(false);
  });

  it('is true when no run has completed yet', () => {
    expect(hasPendingRunConfig(models, null)).toBe(true);
  });

  it('is false when the draft matches the latest run', () => {
    const latest: RunConfigurationDto = {
      runTimestamp: '2026-10-15T17:45:27.000Z',
      models: [{ model: CORE, views: [{ view: 'CogniteAsset', properties: ['type'] }] }],
    };

    expect(hasPendingRunConfig(models, latest)).toBe(false);
  });

  it('is true for a file with rules, which the latest run cannot be compared with yet', () => {
    const latest: RunConfigurationDto = {
      runTimestamp: '2026-10-15T17:45:27.000Z',
      models: [{ model: CORE, views: [{ view: 'CogniteAsset', properties: ['type'] }] }],
    };

    expect(hasPendingRunConfig(models, latest, true)).toBe(true);
    expect(hasPendingRunConfig(models, undefined, true)).toBe(false);
  });

  it('is true when the draft differs from the latest run', () => {
    const latest: RunConfigurationDto = {
      runTimestamp: '2026-10-15T17:45:27.000Z',
      models: [{ model: CORE, views: [{ view: 'CogniteAsset', properties: ['type'] }] }],
    };

    expect(hasPendingRunConfig([{ model: CORE, links: ['CogniteAsset.assetClass'] }], latest)).toBe(true);
  });
});

describe(getRunCustomConfigDisabledReasonKey.name, () => {
  const models: RunConfigModel[] = [{ model: CORE, links: ['CogniteAsset.type'] }];

  it('returns null when the run would be enabled', () => {
    expect(
      getRunCustomConfigDisabledReasonKey({
        models,
        configChangedSinceLatestRun: true,
        busy: false,
        runInProgress: false,
        otherRunInProgress: false,
        latestRunConfiguration: null,
      })
    ).toBe(null);
  });

  it('returns matchesLatest when the draft equals the latest run', () => {
    expect(
      getRunCustomConfigDisabledReasonKey({
        models,
        configChangedSinceLatestRun: false,
        busy: false,
        runInProgress: false,
        otherRunInProgress: false,
        latestRunConfiguration: {
          runTimestamp: '2026-10-15T17:45:27.000Z',
          models: [{ model: CORE, views: [{ view: 'CogniteAsset', properties: ['type'] }] }],
        },
      })
    ).toBe('configuration.run.disabled.matchesLatest');
  });

  it('returns loadingLatest while the latest run is still loading', () => {
    expect(
      getRunCustomConfigDisabledReasonKey({
        models,
        configChangedSinceLatestRun: false,
        busy: false,
        runInProgress: false,
        otherRunInProgress: false,
        latestRunConfiguration: undefined,
      })
    ).toBe('configuration.run.disabled.loadingLatest');
  });

  it('returns busy when a run is already in progress', () => {
    expect(
      getRunCustomConfigDisabledReasonKey({
        models,
        configChangedSinceLatestRun: true,
        busy: true,
        runInProgress: true,
        otherRunInProgress: false,
        latestRunConfiguration: null,
      })
    ).toBe('configuration.run.disabled.busy');
  });
});
