import type { RunInput } from '../../services/RunService';
import type { DimensionId, ExclusionRulesDto, RunConfigurationDto, RunExclusionRule } from '../../types';
import type { RunConfigModel } from '../configuration/runConfigFile';
import { toPayloadModel, withFileBreakdowns } from '../configuration/runConfigFile';
import { ALL_DIMENSION_IDS } from '../dimension/dimensionIds';

import { selectedLinksToRunConfigModels } from './configuredGroupRunRequest';
import type { RunRequest, SelectedLink } from './runRequest';

/** Which built-in dimensions a run measures. A list with nothing in it is the same as none. */
export type DimensionChoice =
  | { kind: 'all' }
  | { kind: 'some'; ids: readonly DimensionId[] }
  | { kind: 'none' };

/** Which links of the config file a run measures. A list with nothing in it is the same as none. */
export type ConfiguredChoice =
  | { kind: 'all' }
  | { kind: 'some'; links: readonly SelectedLink[] }
  | { kind: 'none' };

/** What a person chose for one run (spec 002, section 4). */
export type RunSetup = {
  dimensions: DimensionChoice;
  configured: ConfiguredChoice;
  /** The labels of the file's rules that are ticked. A rule of the file that is not ticked is left out of the run. */
  ruleLabels: readonly string[];
};

/** What the config file holds, as the parser reads it. */
export type SetupFile = {
  models: readonly RunConfigModel[];
  exclusionRules: readonly RunExclusionRule[];
};

export type SetupProblem =
  | 'nothing-measured'
  | 'configured-needs-file'
  | 'configured-needs-links'
  | 'link-not-in-file'
  | 'rule-not-in-file';

/**
 * The dimensions that count each kind of entity a rule can be for (spec 001, section 5.1; the function's own
 * `removed_by_rule` calls). An asset is counted in three dimensions: its hierarchy, the assets that have a time series
 * and the assets that have a 3D object.
 */
export const KIND_DIMENSIONS: Readonly<Record<string, readonly DimensionId[]>> = {
  assets: ['asset-hierarchy', 'time-series', 'model-3d'],
  equipment: ['equipment-asset'],
  timeSeries: ['time-series'],
  workOrders: ['maintenance'],
  notifications: ['maintenance'],
  files: ['files'],
  objects3d: ['model-3d'],
  annotations: ['file-annotation'],
};

/**
 * The Core view of each kind whose instances are nodes. A configured link on one of these views is a link on the
 * kind's own entities, so a rule for the kind reaches it. Annotations are edges and have none. The function matches the
 * view by its space as well; a link in the file names only the model and the view, so this is by the view's name.
 */
const CORE_VIEW_OF_KIND: Readonly<Record<string, string>> = {
  assets: 'CogniteAsset',
  equipment: 'CogniteEquipment',
  timeSeries: 'CogniteTimeSeries',
  workOrders: 'CogniteMaintenanceOrder',
  notifications: 'CogniteNotification',
  files: 'CogniteFile',
  objects3d: 'Cognite3DObject',
};

/** A link as one text, to tell links apart in sets. */
export const linkKey = ({ model, link }: SelectedLink): string => `${model}\n${link}`;

function unique(links: readonly SelectedLink[]): SelectedLink[] {
  return [...new Map(links.map((link) => [linkKey(link), link])).values()];
}

function viewOf({ link }: SelectedLink): string {
  return link.split('.')[0] ?? '';
}

/** The links of every model of the file, each with its model. */
export function linksOfModels(models: readonly RunConfigModel[]): SelectedLink[] {
  return models.flatMap(({ model, links }) => links.map((link) => ({ model, link })));
}

/** The links of a run's configuration (the links that are current on the dashboard), each with its model. */
export function linksOfRunConfiguration(configuration: RunConfigurationDto | null | undefined): SelectedLink[] {
  return (configuration?.models ?? []).flatMap(({ model, views }) =>
    views.flatMap(({ view, properties }) => properties.map((property) => ({ model, link: `${view}.${property}` })))
  );
}

/** How many rules of the deployment the current runs applied. A rule is counted once, however many groups hold it. */
export function deploymentRuleCount(rules: ExclusionRulesDto | undefined): number {
  const labels = (rules?.groups ?? [])
    .flatMap((group) => group.rules)
    .filter((rule) => rule.status === 'applied' && rule.source === 'deployment')
    .map((rule) => rule.label);
  return new Set(labels).size;
}

/** The built-in dimensions a setup measures. */
function measuredDimensions(setup: RunSetup): readonly DimensionId[] {
  switch (setup.dimensions.kind) {
    case 'all':
      return ALL_DIMENSION_IDS;
    case 'some':
      return [...new Set(setup.dimensions.ids)];
    case 'none':
      return [];
  }
}

/** The links of the file that a setup measures. */
function measuredLinks(setup: RunSetup, file: SetupFile | null): SelectedLink[] {
  switch (setup.configured.kind) {
    case 'all':
      return file === null ? [] : linksOfModels(file.models);
    case 'some':
      return unique(setup.configured.links);
    case 'none':
      return [];
  }
}

function choosesConfigured(setup: RunSetup): boolean {
  return setup.configured.kind === 'all' || (setup.configured.kind === 'some' && setup.configured.links.length > 0);
}

/** What is wrong with a setup. Nothing is wrong when the list is empty. */
export function validateRunSetup(setup: RunSetup, file: SetupFile | null): SetupProblem[] {
  const problems: SetupProblem[] = [];
  if (measuredDimensions(setup).length === 0 && !choosesConfigured(setup)) {
    problems.push('nothing-measured');
  }
  if (choosesConfigured(setup)) {
    if (file === null) {
      problems.push('configured-needs-file');
    } else if (setup.configured.kind === 'all' && linksOfModels(file.models).length === 0) {
      problems.push('configured-needs-links');
    } else if (setup.configured.kind === 'some') {
      const inFile = new Set(linksOfModels(file.models).map(linkKey));
      if (setup.configured.links.some((link) => !inFile.has(linkKey(link)))) {
        problems.push('link-not-in-file');
      }
    }
  }
  if (setup.ruleLabels.length > 0) {
    const inFile = new Set((file?.exclusionRules ?? []).map((rule) => rule.label));
    if (setup.ruleLabels.some((label) => !inFile.has(label))) {
      problems.push('rule-not-in-file');
    }
  }
  return problems;
}

function copyRule(rule: RunExclusionRule): RunExclusionRule {
  return { ...rule, ...(Array.isArray(rule.value) ? { value: [...rule.value] } : {}) };
}

function modelsToSend(setup: RunSetup, file: SetupFile | null): RunConfigModel[] {
  switch (setup.configured.kind) {
    case 'all':
      return (file?.models ?? []).map((entry) => toPayloadModel(entry));
    case 'some':
      return withFileBreakdowns(selectedLinksToRunConfigModels(setup.configured.links), file?.models ?? null);
    case 'none':
      return [];
  }
}

/**
 * The input the workflow is started with for a setup (spec 002, section 6.2). The ticked rules of the file go with the
 * run whether or not it measures configured metrics, so that they apply to the default dimensions too.
 *
 * @throws Error naming the problems when the setup is not valid; check it with `validateRunSetup` first.
 */
export function toRunInput(setup: RunSetup, file: SetupFile | null): RunInput {
  const problems = validateRunSetup(setup, file);
  if (problems.length > 0) {
    throw new Error(problems.join(', '));
  }
  const ticked = new Set(setup.ruleLabels);
  return {
    extraLinks: modelsToSend(setup, file),
    exclusionRules: (file?.exclusionRules ?? []).filter((rule) => ticked.has(rule.label)).map(copyRule),
    scope: {
      dimensions: setup.dimensions.kind === 'all' ? 'all' : [...measuredDimensions(setup)],
      configured: choosesConfigured(setup),
    },
  };
}

/**
 * What the run is for, as the kinds of run the dashboard already knows, so that the banner and the run status keep
 * their wording. Valid setups only.
 */
export function requestOfSetup(setup: RunSetup, file: SetupFile | null): RunRequest {
  const dimensionIds = measuredDimensions(setup);
  const [onlyDimension] = dimensionIds;
  const configured = choosesConfigured(setup);
  if (setup.dimensions.kind === 'all' && !configured) {
    return { kind: 'dimensions' };
  }
  if (setup.dimensions.kind === 'all' && setup.configured.kind === 'all') {
    return { kind: 'everything' };
  }
  if (dimensionIds.length === 0 && setup.configured.kind === 'all') {
    return { kind: 'configured' };
  }
  if (dimensionIds.length === 1 && onlyDimension !== undefined && !configured) {
    return { kind: 'dimension', dimensionId: onlyDimension };
  }
  return { kind: 'selection', dimensionIds, links: measuredLinks(setup, file) };
}

/**
 * How the links of the file compare with the links that are current on the dashboard now: the links the file has that
 * were never measured, and the current links the file does not have. Each link counts once.
 */
export function compareLinks(
  fileLinks: readonly SelectedLink[],
  currentLinks: readonly SelectedLink[]
): { added: SelectedLink[]; notInFile: SelectedLink[] } {
  const inFile = new Set(fileLinks.map(linkKey));
  const current = new Set(currentLinks.map(linkKey));
  return {
    added: unique(fileLinks).filter((link) => !current.has(linkKey(link))),
    notInFile: unique(currentLinks).filter((link) => !inFile.has(linkKey(link))),
  };
}

/**
 * Whether a rule has anything to act on in a run: a hint for the person, not a promise. The function's own warnings
 * ("matched nothing", "skipped") say what really happened.
 *
 * A rule for a kind acts when the run includes a dimension that counts the kind, or when a measured link is on the kind's
 * Core view. A rule for a view of the file acts when a measured link is on that view; written as `space:model:version/View`
 * it also names the model.
 */
export function isRuleUsed(rule: RunExclusionRule, setup: RunSetup, file: SetupFile | null): boolean {
  const links = measuredLinks(setup, file);
  if (Object.keys(KIND_DIMENSIONS).includes(rule.appliesTo)) {
    const measured = measuredDimensions(setup);
    const core = CORE_VIEW_OF_KIND[rule.appliesTo];
    return (
      (KIND_DIMENSIONS[rule.appliesTo] ?? []).some((id) => measured.includes(id)) ||
      (core !== undefined && links.some((link) => viewOf(link) === core))
    );
  }
  const split = rule.appliesTo.lastIndexOf('/');
  const model = split === -1 ? null : rule.appliesTo.slice(0, split);
  const view = split === -1 ? rule.appliesTo : rule.appliesTo.slice(split + 1);
  return links.some((link) => viewOf(link) === view && (model === null || link.model === model));
}

/** What a setup measures and sends, as numbers, for the one-sentence summary. */
export type SetupSummary = {
  dimensions: 'all' | 'some' | 'none';
  dimensionCount: number;
  links: 'all' | 'some' | 'none';
  linkCount: number;
  /** How many of the file's rules the run uses. */
  ruleCount: number;
};

export function describeSetup(setup: RunSetup, file: SetupFile | null): SetupSummary {
  const dimensions = measuredDimensions(setup);
  const links = measuredLinks(setup, file);
  const ticked = new Set(setup.ruleLabels);
  return {
    dimensions: dimensions.length === 0 ? 'none' : setup.dimensions.kind === 'all' ? 'all' : 'some',
    dimensionCount: dimensions.length,
    links: !choosesConfigured(setup) ? 'none' : setup.configured.kind === 'all' ? 'all' : 'some',
    linkCount: links.length,
    ruleCount: (file?.exclusionRules ?? []).filter((rule) => ticked.has(rule.label)).length,
  };
}
