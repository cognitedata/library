import { useCallback, useMemo, useState, type ReactNode } from 'react';

import type { DimensionId } from '../../types';

import type { SelectedLink } from './runRequest';
import { linkKey } from './runSetup';
import { RunSetupContext, type ChoiceMode, type RunSetupState, type SetupPreset } from './runSetupContext';

function toggled<T>(set: ReadonlySet<T>, value: T): Set<T> {
  const next = new Set(set);
  if (!next.delete(value)) {
    next.add(value);
  }
  return next;
}

/** Holds the choices of the run setup dialog once, for the dialog and whatever opens it. */
export function RunSetupProvider({ children }: { children: ReactNode }) {
  const [open, setOpen] = useState(false);
  const [dimensionMode, setDimensionMode] = useState<ChoiceMode>('all');
  const [dimensionIds, setDimensionIds] = useState<ReadonlySet<DimensionId>>(new Set());
  const [configuredMode, setConfiguredMode] = useState<ChoiceMode>('none');
  const [linkKeys, setLinkKeys] = useState<ReadonlySet<string>>(new Set());
  const [unticked, setUnticked] = useState<ReadonlySet<string>>(new Set());

  const openSetup = useCallback((preset: SetupPreset = {}) => {
    const dimensions = preset.dimensions ?? { kind: 'all' };
    const configured = preset.configured ?? { kind: 'none' };
    setDimensionMode(dimensions.kind);
    setDimensionIds(new Set(dimensions.kind === 'some' ? dimensions.ids : []));
    setConfiguredMode(configured.kind);
    setLinkKeys(new Set(configured.kind === 'some' ? configured.links.map(linkKey) : []));
    setUnticked(new Set());
    setOpen(true);
  }, []);
  const close = useCallback(() => setOpen(false), []);
  const toggleDimension = useCallback((id: DimensionId) => setDimensionIds((held) => toggled(held, id)), []);
  const toggleLink = useCallback((link: SelectedLink) => setLinkKeys((held) => toggled(held, linkKey(link))), []);
  const toggleRule = useCallback((label: string) => setUnticked((held) => toggled(held, label)), []);

  const value = useMemo(
    (): RunSetupState => ({
      open,
      dimensionMode,
      dimensionIds,
      configuredMode,
      linkKeys,
      unticked,
      openSetup,
      close,
      setDimensionMode,
      toggleDimension,
      setConfiguredMode,
      toggleLink,
      toggleRule,
    }),
    [open, dimensionMode, dimensionIds, configuredMode, linkKeys, unticked, openSetup, close, toggleDimension, toggleLink, toggleRule]
  );
  return <RunSetupContext.Provider value={value}>{children}</RunSetupContext.Provider>;
}
