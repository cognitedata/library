import { parse } from 'yaml';

import type { RunExclusionOperator, RunExclusionRule } from '../../types';
import { EXCLUSION_RULE_OPERATORS } from '../../types/quality';

/** One data model and the `View.property` links to measure in it. The same shape the run's `extraLinks` payload takes. */
export type RunConfigModel = {
  /** `space:externalId:version` */
  model: string;
  links: string[];
  /** Links whose coverage is also split by a property of the same view. Absent when the file names none. */
  breakdowns?: RunConfigBreakdown[];
};

/**
 * A link's coverage split by another property of its view: text by value, a number or a date by the ranges between
 * `boundaries`. The same shape the run's `extraLinks` payload takes.
 */
export type RunConfigBreakdown = {
  /** `View.property` of one of the model's links. */
  link: string;
  /** `View.property` of the property to split by, in the same view. */
  by: string;
  boundaries?: (number | string)[];
  /** For text: how many values get a bucket of their own; the rest are grouped. */
  top?: number;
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
  | 'breakdown-not-a-mapping'
  | 'breakdown-key-missing'
  | 'breakdown-link-unknown'
  | 'breakdown-view-differs'
  | 'breakdown-boundaries'
  | 'breakdown-top'
  | 'breakdown-duplicate'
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
  const breakdowns = readBreakdowns(entry.breakdowns, links, model, errors);
  if (errors.length !== before) {
    return null;
  }
  return breakdowns.length === 0 ? { model, links } : { model, links, breakdowns };
}

function isBoundaryList(value: unknown): value is (number | string)[] {
  if (!Array.isArray(value) || value.length === 0) {
    return false;
  }
  const numbers = value.every((item) => typeof item === 'number' && Number.isFinite(item));
  const dates = value.every((item) => typeof item === 'string' && !Number.isNaN(Date.parse(item)));
  const times = value.map((item) => (typeof item === 'number' ? item : Date.parse(String(item))));
  return (numbers || dates) && times.every((time, index) => index === 0 || time > (times[index - 1] ?? time));
}

function readBreakdowns(section: unknown, links: readonly string[], model: string, errors: RunConfigError[]): RunConfigBreakdown[] {
  if (section === undefined || section === null) {
    return [];
  }
  if (!Array.isArray(section)) {
    errors.push({ code: 'section-not-a-list', subject: `breakdowns (${model})` });
    return [];
  }
  const found: RunConfigBreakdown[] = [];
  const seen = new Set<string>();
  for (const item of section) {
    if (!isRecord(item)) {
      errors.push({ code: 'breakdown-not-a-mapping', subject: String(item) });
      continue;
    }
    const link = typeof item.link === 'string' ? item.link.trim() : '';
    const by = typeof item.by === 'string' ? item.by.trim() : '';
    const subject = link === '' ? by : link;
    if (!isLink(link) || !isLink(by)) {
      errors.push({ code: 'breakdown-key-missing', subject: link === '' || !isLink(link) ? 'link' : `${link}: by` });
    } else if (!links.includes(link)) {
      errors.push({ code: 'breakdown-link-unknown', subject: link });
    } else if (link.split('.')[0] !== by.split('.')[0]) {
      errors.push({ code: 'breakdown-view-differs', subject: `${link} by ${by}` });
    } else if (item.boundaries !== undefined && !isBoundaryList(item.boundaries)) {
      errors.push({ code: 'breakdown-boundaries', subject: `${subject} by ${by}` });
    } else if (item.top !== undefined && !(typeof item.top === 'number' && Number.isInteger(item.top) && item.top >= 1)) {
      errors.push({ code: 'breakdown-top', subject: `${subject} by ${by}` });
    } else if (seen.has(`${link}|${by}`)) {
      errors.push({ code: 'breakdown-duplicate', subject: `${link} by ${by}` });
    } else {
      seen.add(`${link}|${by}`);
      found.push({
        link,
        by,
        ...(item.boundaries === undefined ? {} : { boundaries: [...item.boundaries] }),
        ...(item.top === undefined ? {} : { top: item.top }),
      });
    }
  }
  return found;
}

/** A model entry as the run's payload carries it: its links, and the breakdowns of the links in `only` (all of them when omitted). */
export function toPayloadModel(entry: RunConfigModel, only: readonly string[] = entry.links): RunConfigModel {
  const links = entry.links.filter((link) => only.includes(link));
  const breakdowns = (entry.breakdowns ?? [])
    .filter((item) => links.includes(item.link))
    .map((item) => ({ ...item, ...(item.boundaries === undefined ? {} : { boundaries: [...item.boundaries] }) }));
  return breakdowns.length === 0 ? { model: entry.model, links: [...links] } : { model: entry.model, links: [...links], breakdowns };
}

/**
 * The models a run of some links sends: those links, each model carrying the file's breakdowns of them. A file can list a
 * model more than once, so the breakdowns come from every entry of the model, and only those of the selected links stay.
 */
export function withFileBreakdowns(selected: readonly RunConfigModel[], file: readonly RunConfigModel[] | null): RunConfigModel[] {
  return selected.map((entry) => {
    const breakdowns = (file ?? []).filter((candidate) => candidate.model === entry.model).flatMap((candidate) => candidate.breakdowns ?? []);
    return toPayloadModel({ ...entry, breakdowns }, entry.links);
  });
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
  const seen = new Set<string>();
  return section.flatMap((entry): RunConfigModel[] => {
    const read = readEntry(entry, errors);
    for (const item of read?.breakdowns ?? []) {
      const key = `${read?.model}|${item.link}|${item.by}`;
      if (seen.has(key)) {
        errors.push({ code: 'breakdown-duplicate', subject: `${item.link} by ${item.by}` });
      }
      seen.add(key);
    }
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
  return { extraLinks: models.map((entry) => toPayloadModel(entry)) };
}
