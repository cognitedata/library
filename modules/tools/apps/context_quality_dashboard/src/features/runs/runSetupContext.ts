import { createContext, useContext } from 'react';

import type { DimensionId } from '../../types';

import type { SelectedLink } from './runRequest';
import type { ConfiguredChoice, DimensionChoice } from './runSetup';

export type ChoiceMode = 'all' | 'some' | 'none';

/** The choices a run setup opens with. What is left out is every dimension and no configured metrics. */
export type SetupPreset = {
  dimensions?: DimensionChoice;
  configured?: ConfiguredChoice;
};

/** What is picked in the run setup dialog, and whether it is open. Kept once, so that every part of the dialog sees it. */
export type RunSetupState = {
  open: boolean;
  dimensionMode: ChoiceMode;
  dimensionIds: ReadonlySet<DimensionId>;
  configuredMode: ChoiceMode;
  /** The chosen links, by `linkKey`. */
  linkKeys: ReadonlySet<string>;
  /** The labels of the file's rules that are not ticked: every rule is ticked when the dialog opens. */
  unticked: ReadonlySet<string>;
  openSetup: (preset?: SetupPreset) => void;
  close: () => void;
  setDimensionMode: (mode: ChoiceMode) => void;
  toggleDimension: (id: DimensionId) => void;
  setConfiguredMode: (mode: ChoiceMode) => void;
  toggleLink: (link: SelectedLink) => void;
  toggleRule: (label: string) => void;
};

export const RunSetupContext = createContext<RunSetupState | null>(null);

export function useRunSetupState(): RunSetupState {
  const value = useContext(RunSetupContext);
  if (value === null) {
    throw new Error('useRunSetupState needs a RunSetupProvider.');
  }
  return value;
}
