import { describe, expect, it } from 'vitest';

import {
  exclusionRulesOfFile,
  MAX_CONFIG_FILE_CHARS,
  MAX_FILE_RULES,
  parseRunConfigFile,
  toRunPayload,
  withFileBreakdowns,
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

describe('breakdowns', () => {
  const file = (breakdown: string): string => `models:
  - model: ${CORE}
    links: [CogniteTimeSeries.assets]
    breakdowns:
${breakdown}
`;

  it('reads a text breakdown, a number breakdown and a date breakdown under a model', () => {
    const yaml = file(`      - link: CogniteTimeSeries.assets
        by: CogniteTimeSeries.description
        top: 5
      - link: CogniteTimeSeries.assets
        by: CogniteTimeSeries.size
        boundaries: [10, 100]
      - link: CogniteTimeSeries.assets
        by: CogniteTimeSeries.createdTime
        boundaries: ["2020-01-01", "2024-01-01"]`);

    const result = parseRunConfigFile(yaml);

    expect(result).toMatchObject({ ok: true });
    expect(result.ok && result.models[0]?.breakdowns).toEqual([
      { link: 'CogniteTimeSeries.assets', by: 'CogniteTimeSeries.description', top: 5 },
      { link: 'CogniteTimeSeries.assets', by: 'CogniteTimeSeries.size', boundaries: [10, 100] },
      {
        link: 'CogniteTimeSeries.assets',
        by: 'CogniteTimeSeries.createdTime',
        boundaries: ['2020-01-01', '2024-01-01'],
      },
    ]);
  });

  it.each([
    ['a link that is not one of the model links', '- link: CogniteTimeSeries.other\n        by: CogniteTimeSeries.x', 'breakdown-link-unknown'],
    ['a property of another view', '- link: CogniteTimeSeries.assets\n        by: CogniteFile.x', 'breakdown-view-differs'],
    ['no by', '- link: CogniteTimeSeries.assets', 'breakdown-key-missing'],
    ['boundaries not ascending', '- link: CogniteTimeSeries.assets\n        by: CogniteTimeSeries.x\n        boundaries: [5, 1]', 'breakdown-boundaries'],
    ['boundaries of both kinds', '- link: CogniteTimeSeries.assets\n        by: CogniteTimeSeries.x\n        boundaries: [5, "2020-01-01"]', 'breakdown-boundaries'],
    ['a top of zero', '- link: CogniteTimeSeries.assets\n        by: CogniteTimeSeries.x\n        top: 0', 'breakdown-top'],
  ])('refuses %s', (_name, breakdown, code) => {
    const result = parseRunConfigFile(file(`      ${breakdown}`));

    expect(result).toMatchObject({ ok: false, errors: [{ code }] });
  });

  it('refuses the same link split by the same property twice, and names the pair', () => {
    const twice = file(
      '      - link: CogniteTimeSeries.assets\n        by: CogniteTimeSeries.x\n        boundaries: [5]\n      - link: CogniteTimeSeries.assets\n        by: CogniteTimeSeries.x\n        boundaries: [10]'
    );

    expect(parseRunConfigFile(twice)).toMatchObject({
      ok: false,
      errors: [{ code: 'breakdown-duplicate', subject: 'CogniteTimeSeries.assets by CogniteTimeSeries.x' }],
    });
  });

  it('refuses the pair again when a second entry of the same model lists it', () => {
    const again = `${file('      - link: CogniteTimeSeries.assets\n        by: CogniteTimeSeries.x')}
  - model: ${CORE}
    links: [CogniteTimeSeries.assets]
    breakdowns:
      - link: CogniteTimeSeries.assets
        by: CogniteTimeSeries.x
`;

    expect(parseRunConfigFile(again)).toMatchObject({ ok: false, errors: [{ code: 'breakdown-duplicate' }] });
  });

  it('accepts the same link split by different properties', () => {
    const different = file(
      '      - link: CogniteTimeSeries.assets\n        by: CogniteTimeSeries.x\n      - link: CogniteTimeSeries.assets\n        by: CogniteTimeSeries.y'
    );

    expect(parseRunConfigFile(different)).toMatchObject({ ok: true });
  });

  it('sends the breakdowns of every entry a model has in the file, for the links a run measures', () => {
    const models = [
      { model: CORE, links: ['A.assets'], breakdowns: [{ link: 'A.assets', by: 'A.plant' }] },
      { model: CORE, links: ['B.assets'], breakdowns: [{ link: 'B.assets', by: 'B.plant' }] },
    ];

    expect(withFileBreakdowns([{ model: CORE, links: ['B.assets'] }], models)).toEqual([
      { model: CORE, links: ['B.assets'], breakdowns: [{ link: 'B.assets', by: 'B.plant' }] },
    ]);
    expect(withFileBreakdowns([{ model: CORE, links: ['A.assets', 'B.assets'] }], models)).toEqual([
      {
        model: CORE,
        links: ['A.assets', 'B.assets'],
        breakdowns: [
          { link: 'A.assets', by: 'A.plant' },
          { link: 'B.assets', by: 'B.plant' },
        ],
      },
    ]);
  });

  it('sends the breakdowns of the links a run measures, and only those', () => {
    const models = [
      {
        model: CORE,
        links: ['CogniteTimeSeries.assets', 'CogniteFile.assets'],
        breakdowns: [
          { link: 'CogniteTimeSeries.assets', by: 'CogniteTimeSeries.description' },
          { link: 'CogniteFile.assets', by: 'CogniteFile.name' },
        ],
      },
    ];

    expect(withFileBreakdowns([{ model: CORE, links: ['CogniteFile.assets'] }], models)).toEqual([
      { model: CORE, links: ['CogniteFile.assets'], breakdowns: [{ link: 'CogniteFile.assets', by: 'CogniteFile.name' }] },
    ]);
    expect(toRunPayload(models).extraLinks[0]?.breakdowns).toHaveLength(2);
  });
});
