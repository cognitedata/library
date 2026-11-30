import { parse } from 'yaml';

import type { RunConfigurationDto, RunExclusionOperator, RunExclusionRule } from '../../types';
import { EXCLUSION_RULE_OPERATORS } from '../../types/quality';

/** One data model and the `View.property` links to measure in it. The same shape the run's `extraLinks` payload takes. */
export type RunConfigModel = {
  /** `space:externalId:version` */
  model: string;
  links: string[];
};

export type RunConfigErrorCode =
  | 'empty'
  | 'unreadable'
  | 'too-large'
  | 'not-a-list'
  | 'entry-not-a-mapping'
  | 'model-missing'
  | 'model-format'
  | 'links-missing'
  | 'link-format'
  | 'link-duplicate'
  | 'unknown-section'
  | 'section-not-a-list'
  | 'rule-not-a-mapping'
  | 'rule-key-missing'
  | 'rule-operator-unknown'
  | 'rule-value'
  | 'rule-label-duplicate'
  | 'too-many-rules';

export type RunConfigError = {
  code: RunConfigErrorCode;
  /** The text the problem is about, when there is one. */
  subject?: string;
};

export type RunConfigResult =
  | { ok: true; models: RunConfigModel[]; exclusionRules: RunExclusionRule[] }
  | { ok: false; errors: RunConfigError[] };

/** A run's payload is sent to a function call, so the file stays small. A real file is a few lines per model. */
export const MAX_CONFIG_FILE_CHARS = 100_000;

/**
 * A run holds at most this many rules in all (the function's own cap). The file's rules are checked against it here
 * so that a file that could never run is refused when it is read; the deployment's rules take their share too.
 */
export const MAX_FILE_RULES = 900;

const EMPTY: RunConfigResult = { ok: false, errors: [{ code: 'empty' }] };
const SECTIONS = ['models', 'exclusionRules'] as const;
const NO_VALUE_OPERATORS: readonly RunExclusionOperator[] = ['isEmpty', 'isNotEmpty'];

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isModelId(text: string): boolean {
  const parts = text.split(':');
  return parts.length === 3 && parts.every((part) => part.trim() !== '');
}

function isLink(text: string): boolean {
  const parts = text.split('.');
  return parts.length === 2 && parts.every((part) => part.trim() !== '');
}

function readEntry(entry: unknown, errors: RunConfigError[]): RunConfigModel | null {
  if (!isRecord(entry)) {
    errors.push({ code: 'entry-not-a-mapping', subject: String(entry) });
    return null;
  }
  const before = errors.length;
  const model = typeof entry.model === 'string' ? entry.model.trim() : '';
  if (model === '') {
    errors.push({ code: 'model-missing' });
  } else if (!isModelId(model)) {
    errors.push({ code: 'model-format', subject: model });
  }
  const rawLinks = entry.links;
  if (!Array.isArray(rawLinks) || rawLinks.length === 0) {
    errors.push({ code: 'links-missing', subject: model });
    return null;
  }
  const links: string[] = [];
  for (const raw of rawLinks) {
    const link = typeof raw === 'string' ? raw.trim() : '';
    if (!isLink(link)) {
      errors.push({ code: 'link-format', subject: String(raw) });
    } else if (links.includes(link)) {
      errors.push({ code: 'link-duplicate', subject: link });
    } else {
      links.push(link);
    }
  }
  return errors.length === before ? { model, links } : null;
}

function isOperator(text: unknown): text is RunExclusionOperator {
  return EXCLUSION_RULE_OPERATORS.some((operator) => operator === text);
}

function isScalar(value: unknown): value is string | number | boolean {
  return (
    (typeof value === 'string' && value.trim() !== '') ||
    (typeof value === 'number' && Number.isFinite(value)) ||
    typeof value === 'boolean'
  );
}

function readValue(operator: RunExclusionOperator, value: unknown): RunExclusionRule['value'] | null {
  if (operator === 'in') {
    const items: unknown[] = Array.isArray(value) ? value : [];
    const texts = items.filter((item): item is string | number => isScalar(item) && typeof item !== 'boolean');
    return texts.length > 0 && texts.length === items.length ? texts : null;
  }
  return isScalar(value) ? value : null;
}

function readRule(entry: unknown, errors: RunConfigError[]): RunExclusionRule | null {
  if (!isRecord(entry)) {
    errors.push({ code: 'rule-not-a-mapping', subject: String(entry) });
    return null;
  }
  const before = errors.length;
  const text = (key: string): string => (typeof entry[key] === 'string' ? entry[key].trim() : '');
  const label = text('label');
  const named = (problem: string): string => (label === '' ? problem : `${label}: ${problem}`);
  for (const key of ['label', 'appliesTo', 'field']) {
    if (text(key) === '') {
      errors.push({ code: 'rule-key-missing', subject: key === 'label' ? key : named(key) });
    }
  }
  const operator = entry.operator;
  if (!isOperator(operator)) {
    errors.push({ code: 'rule-operator-unknown', subject: named(typeof operator === 'string' ? operator : 'operator') });
    return null;
  }
  const base = { label, appliesTo: text('appliesTo'), field: text('field'), operator };
  if (NO_VALUE_OPERATORS.includes(operator)) {
    return errors.length === before ? base : null;
  }
  const value = readValue(operator, entry.value);
  if (value === null) {
    errors.push({ code: 'rule-value', subject: named(operator) });
    return null;
  }
  return errors.length === before ? { ...base, value } : null;
}

function readRules(section: unknown, errors: RunConfigError[]): RunExclusionRule[] {
  if (!Array.isArray(section)) {
    errors.push({ code: 'section-not-a-list', subject: 'exclusionRules' });
    return [];
  }
  if (section.length > MAX_FILE_RULES) {
    errors.push({ code: 'too-many-rules', subject: String(section.length) });
    return [];
  }
  const labels = new Set<string>();
  return section.flatMap((entry): RunExclusionRule[] => {
    const rule = readRule(entry, errors);
    if (rule === null) {
      return [];
    }
    const key = rule.label.toLowerCase();
    if (labels.has(key)) {
      errors.push({ code: 'rule-label-duplicate', subject: rule.label });
      return [];
    }
    labels.add(key);
    return [rule];
  });
}

function readModels(section: unknown, errors: RunConfigError[]): RunConfigModel[] {
  if (!Array.isArray(section)) {
    errors.push({ code: 'section-not-a-list', subject: 'models' });
    return [];
  }
  return section.flatMap((entry): RunConfigModel[] => {
    const read = readEntry(entry, errors);
    return read === null ? [] : [read];
  });
}

/**
 * Reads the config file: YAML or JSON (JSON is YAML). It is a list of data models with their links, or a mapping with
 * a `models` section (that list) and an `exclusionRules` section (the rules). Nothing is guessed: every problem is
 * reported so the file can be fixed, and the run is never started from a file that did not pass.
 */
export function parseRunConfigFile(text: string): RunConfigResult {
  if (text.length > MAX_CONFIG_FILE_CHARS) {
    return { ok: false, errors: [{ code: 'too-large' }] };
  }
  let document: unknown;
  try {
    document = parse(text);
  } catch (error) {
    return { ok: false, errors: [{ code: 'unreadable', subject: error instanceof Error ? error.message : undefined }] };
  }
  if (document === null || document === undefined) {
    return EMPTY;
  }
  const sections = Array.isArray(document) ? { models: document } : document;
  if (!isRecord(sections)) {
    return { ok: false, errors: [{ code: 'not-a-list' }] };
  }
  const errors: RunConfigError[] = Object.keys(sections)
    .filter((key) => !SECTIONS.some((section) => section === key))
    .map((key): RunConfigError => ({ code: 'unknown-section', subject: key }));
  // a section with nothing under its name (everything commented out) is an empty list
  const models = readModels(sections.models ?? [], errors);
  const exclusionRules = readRules(sections.exclusionRules ?? [], errors);
  if (errors.length > 0) {
    return { ok: false, errors };
  }
  return models.length === 0 && exclusionRules.length === 0 ? EMPTY : { ok: true, models, exclusionRules };
}

/** The rules of the stored file, for a run started with it: none when there is no file or it does not read. */
export function exclusionRulesOfFile(file: { text: string } | null): RunExclusionRule[] {
  const result = file === null ? null : parseRunConfigFile(file.text);
  return result?.ok === true ? result.exclusionRules : [];
}

/** The part of a run's payload the config file supplies. */
export function toRunPayload(models: readonly RunConfigModel[]): { extraLinks: RunConfigModel[] } {
  return { extraLinks: models.map((entry) => ({ model: entry.model, links: [...entry.links] })) };
}

/** Flattens the latest run's measured views into the same shape a config file produces. */
export function runConfigModelsFromLatestRun(configuration: RunConfigurationDto): RunConfigModel[] {
  return configuration.models.map((entry) => ({
    model: entry.model,
    links: entry.views.flatMap((view) => view.properties.map((property) => `${view.view}.${property}`)),
  }));
}

function normalizeModels(models: readonly RunConfigModel[]): RunConfigModel[] {
  return [...models]
    .map((entry) => ({ model: entry.model, links: [...entry.links].sort() }))
    .sort((left, right) => left.model.localeCompare(right.model));
}

/** True when both lists name the same models and links, ignoring order. */
export function runConfigModelsEqual(
  left: readonly RunConfigModel[],
  right: readonly RunConfigModel[]
): boolean {
  const a = normalizeModels(left);
  const b = normalizeModels(right);
  if (a.length !== b.length) {
    return false;
  }
  return a.every(
    (entry, index) =>
      entry.model === b[index]?.model &&
      entry.links.length === b[index]?.links.length &&
      entry.links.every((link, linkIndex) => link === b[index]?.links[linkIndex])
  );
}

/**
 * Whether the draft would start a run that differs from the latest completed run.
 * False while the latest run is still loading (`undefined`) or when the payloads match; a file with rules always counts.
 */
export function hasPendingRunConfig(
  models: readonly RunConfigModel[],
  latest: RunConfigurationDto | null | undefined,
  hasRules = false
): boolean {
  if (latest === undefined) {
    return false;
  }
  // The rules a run used are not part of what the latest run reports (yet), so a file with rules is always runnable.
  if (latest === null || hasRules) {
    return true;
  }
  return !runConfigModelsEqual(models, runConfigModelsFromLatestRun(latest));
}

/** i18n key explaining why Run custom configuration file is disabled; null when it would be enabled. */
export function getRunCustomConfigDisabledReasonKey(params: {
  models: readonly RunConfigModel[] | null;
  configChangedSinceLatestRun: boolean;
  busy: boolean;
  runInProgress: boolean;
  otherRunInProgress: boolean;
  latestRunConfiguration: RunConfigurationDto | null | undefined;
}): string | null {
  const {
    models,
    configChangedSinceLatestRun,
    busy,
    latestRunConfiguration,
  } = params;

  const enabled = configChangedSinceLatestRun && !busy && !params.runInProgress;
  if (enabled) {
    return null;
  }
  if (models === null) {
    return 'configuration.run.needsFile';
  }
  if (busy) {
    return 'configuration.run.disabled.busy';
  }
  if (latestRunConfiguration === undefined) {
    return 'configuration.run.disabled.loadingLatest';
  }
  if (!configChangedSinceLatestRun) {
    return 'configuration.run.disabled.matchesLatest';
  }
  return 'configuration.run.disabled.generic';
}
