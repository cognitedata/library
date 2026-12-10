import { createContext, useCallback, useContext, useMemo } from 'react';

import { interpolate } from '../../i18n/interpolate';
import { useLanguage } from '../../i18n/useLanguage';
import type { DimensionId } from '../../types';
import type { RunConfigResult } from '../configuration/runConfigFile';
import { useRunConfigFileViewModel } from '../configuration/useRunConfigFileViewModel';
import { ALL_DIMENSION_IDS } from '../dimension/dimensionIds';
import { useExclusionRules } from '../exclusions/useExclusionRules';

import type { SelectedLink } from './runRequest';
import {
  compareLinks,
  deploymentRuleCount,
  describeSetup,
  isRuleUsed,
  linkKey,
  linksOfModels,
  validateRunSetup,
  type RunSetup,
  type SetupFile,
} from './runSetup';
import { useRunSetupState, type ChoiceMode } from './runSetupContext';
import { useCurrentConfiguredLinks } from './useCurrentConfiguredLinks';
import { useRunLauncher } from './useRunLauncher';

/** The stored config file, as far as the dialog needs it. */
function useStoredConfigFile(): { fileName: string | null; result: RunConfigResult | null } {
  const { fileName, result } = useRunConfigFileViewModel();
  return { fileName, result };
}

const defaultDeps = {
  useRunConfigFile: useStoredConfigFile,
  useRunLauncher,
  useCurrentLinks: useCurrentConfiguredLinks,
  useRules: useExclusionRules,
};
export type RunSetupViewModelDeps = typeof defaultDeps;
export const RunSetupViewModelContext = createContext<RunSetupViewModelDeps>(defaultDeps);

export type SetupRule = { label: string; appliesTo: string; ticked: boolean; used: boolean };

export type RunSetupViewModel = {
  /** False where no run can be started (no workflow is deployed): the dialog then shows nothing. */
  available: boolean;
  t: (key: string) => string;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  dimensionMode: ChoiceMode;
  setDimensionMode: (mode: ChoiceMode) => void;
  dimensionIds: readonly DimensionId[];
  isDimensionSelected: (id: DimensionId) => boolean;
  toggleDimension: (id: DimensionId) => void;
  configuredMode: ChoiceMode;
  setConfiguredMode: (mode: ChoiceMode) => void;
  /** Whether the stored config file is missing, cannot be read, or can be used. */
  fileState: 'none' | 'invalid' | 'valid';
  fileName: string | null;
  fileLinks: readonly SelectedLink[];
  isLinkSelected: (link: SelectedLink) => boolean;
  toggleLink: (link: SelectedLink) => void;
  rules: readonly SetupRule[];
  /** How many rules of the deployment the latest run applied. */
  deploymentRules: number;
  toggleRule: (label: string) => void;
  /** The links of the file that are new and the current ones it leaves out; null when there is nothing to say. */
  comparison: { added: number; notInFile: number } | null;
  /** What is wrong with the setup, in words. Empty when it can be run. */
  problems: readonly string[];
  /** What the run does, in sentences. */
  summary: readonly string[];
  blocked: 'own' | 'other' | null;
  canStart: boolean;
  start: () => void;
};

export function useRunSetupViewModel(): RunSetupViewModel {
  const { useRunConfigFile, useRunLauncher: useLauncher, useCurrentLinks, useRules } = useContext(RunSetupViewModelContext);
  const { t } = useLanguage();
  const state = useRunSetupState();
  const { fileName, result } = useRunConfigFile();
  const launcher = useLauncher();
  const currentLinks = useCurrentLinks();
  const ruleGroups = useRules();

  const file = useMemo(
    (): SetupFile | null => (result?.ok === true ? { models: result.models, exclusionRules: result.exclusionRules } : null),
    [result]
  );
  const fileLinks = useMemo(() => (file === null ? [] : linksOfModels(file.models)), [file]);
  const { dimensionMode, dimensionIds, configuredMode, linkKeys, unticked, toggleLink, toggleRule, close } = state;

  const setup = useMemo((): RunSetup => {
    const ids = ALL_DIMENSION_IDS.filter((id) => dimensionIds.has(id));
    return {
      dimensions: dimensionMode === 'some' ? { kind: 'some', ids } : { kind: dimensionMode },
      configured:
        configuredMode === 'some'
          ? { kind: 'some', links: fileLinks.filter((link) => linkKeys.has(linkKey(link))) }
          : { kind: configuredMode },
      ruleLabels: (file?.exclusionRules ?? []).map((rule) => rule.label).filter((label) => !unticked.has(label)),
    };
  }, [dimensionMode, dimensionIds, configuredMode, fileLinks, linkKeys, file, unticked]);

  const rules = useMemo(
    () =>
      (file?.exclusionRules ?? []).map((rule) => ({
        label: rule.label,
        appliesTo: rule.appliesTo,
        ticked: !unticked.has(rule.label),
        used: isRuleUsed(rule, setup, file),
      })),
    [file, unticked, setup]
  );

  const comparison = useMemo(() => {
    // nothing measured yet is a comparison too (every link of the file is new); not knowing what is current is not
    if (configuredMode === 'none' || currentLinks === null) {
      return null;
    }
    const { added, notInFile } = compareLinks(fileLinks, currentLinks);
    return added.length === 0 && notInFile.length === 0 ? null : { added: added.length, notInFile: notInFile.length };
  }, [configuredMode, currentLinks, fileLinks]);

  const problems = useMemo(
    () => validateRunSetup(setup, file).map((problem) => t(`runSetup.problem.${problem}`)),
    [setup, file, t]
  );

  const summary = useMemo(() => {
    const described = describeSetup(setup, file);
    const count = String(described.dimensionCount);
    const links = String(described.linkCount);
    return [
      interpolate(t(`runSetup.summary.default.${described.dimensions}`), { count }),
      interpolate(t(`runSetup.summary.configured.${described.links}`), { count: links }),
      interpolate(t(described.ruleCount > 0 ? 'runSetup.summary.rules.some' : 'runSetup.summary.rules.none'), {
        count: String(described.ruleCount),
      }),
    ];
  }, [setup, file, t]);

  const blocked = launcher !== null && launcher.busy ? (launcher.otherRunInProgress ? 'other' : 'own') : null;
  const canStart = launcher !== null && blocked === null && problems.length === 0;
  const startSetup = launcher?.startSetup;
  const start = useCallback(() => {
    if (canStart && startSetup !== undefined) {
      startSetup(setup, file);
      close();
    }
  }, [canStart, startSetup, setup, file, close]);

  const onOpenChange = useCallback(
    (open: boolean) => {
      if (!open) {
        close();
      }
    },
    [close]
  );

  return {
    available: launcher !== null,
    t,
    open: state.open,
    onOpenChange,
    dimensionMode,
    setDimensionMode: state.setDimensionMode,
    dimensionIds: ALL_DIMENSION_IDS,
    isDimensionSelected: (id) => dimensionIds.has(id),
    toggleDimension: state.toggleDimension,
    configuredMode,
    setConfiguredMode: state.setConfiguredMode,
    fileState: file !== null ? 'valid' : fileName === null ? 'none' : 'invalid',
    fileName,
    fileLinks,
    isLinkSelected: (link) => linkKeys.has(linkKey(link)),
    toggleLink,
    rules,
    deploymentRules: deploymentRuleCount(ruleGroups),
    toggleRule,
    comparison,
    problems,
    summary,
    blocked,
    canStart,
    start,
  };
}
