import { useCallback, useEffect, useMemo, useRef } from 'react';

import { useAppState } from '../../app/state/useAppState';
import { isBackendError } from '../../services/cdf/backendErrors';
import { useRunSetupState } from '../runs/runSetupContext';
import { isBuiltInAutoStartEnabled } from '../shell/firstRunOnboardingMode';
import { useQualityOperations } from '../shell/useQualityOperations';

import {
  deriveBuiltInOnboardingStatus,
  shouldAutoStartBuiltInRun,
  type BuiltInOnboardingStatus,
} from './builtInOnboardingStatus';
import { useRunConfigFileViewModel } from './useRunConfigFileViewModel';

export type FirstRunOnboardingStep = 'welcome';

export type FirstRunOnboardingViewModel = {
  step: FirstRunOnboardingStep;
  builtInStatus: BuiltInOnboardingStatus;
  builtInStatusMessageKey: string;
  builtInStatusLabelKey: string;
  welcomeSubtitleKey: string;
  builtInFailureDetail: { key: string; message: string } | null;
  autoStartEnabled: boolean;
  /** Opens the run setup, with the links of a valid config file chosen. */
  openRunSetup: () => void;
  /** Whether the Run setup button can be used: a workflow is deployed and no run is going on or starting. */
  runSetupEnabled: boolean;
  fileViewModel: ReturnType<typeof useRunConfigFileViewModel>;
  openRunDetails: () => void;
  t: (key: string) => string;
  viewBuiltInResults: () => void;
};

function builtInStatusLabelKey(status: BuiltInOnboardingStatus, autoStartEnabled: boolean): string {
  switch (status) {
    case 'running':
      return 'configuration.firstRunOnboarding.builtIn.statusLabel.running';
    case 'completed':
      return 'configuration.firstRunOnboarding.builtIn.statusLabel.completed';
    case 'failed':
      return 'configuration.firstRunOnboarding.builtIn.statusLabel.failed';
    case 'unavailable':
      return 'configuration.firstRunOnboarding.builtIn.statusLabel.unavailable';
    case 'pending':
      return autoStartEnabled
        ? 'configuration.firstRunOnboarding.builtIn.statusLabel.pending'
        : 'configuration.firstRunOnboarding.builtIn.statusLabel.notStarted';
  }
}

function welcomeSubtitleKey(status: BuiltInOnboardingStatus, autoStartEnabled: boolean): string {
  switch (status) {
    case 'pending':
      return autoStartEnabled
        ? 'configuration.firstRunOnboarding.welcome.subtitle.running'
        : 'configuration.firstRunOnboarding.welcome.subtitle.notStarted';
    case 'running':
      return 'configuration.firstRunOnboarding.welcome.subtitle.running';
    case 'completed':
      return 'configuration.firstRunOnboarding.welcome.subtitle.completed';
    case 'failed':
      return 'configuration.firstRunOnboarding.welcome.subtitle.failed';
    case 'unavailable':
      return 'configuration.firstRunOnboarding.welcome.subtitle.unavailable';
  }
}

function builtInStatusMessageKey(status: BuiltInOnboardingStatus, autoStartEnabled: boolean): string {
  switch (status) {
    case 'running':
      return 'configuration.firstRunOnboarding.builtIn.status.running';
    case 'completed':
      return 'configuration.firstRunOnboarding.builtIn.status.completed';
    case 'failed':
      return 'configuration.firstRunOnboarding.builtIn.status.failed';
    case 'unavailable':
      return 'configuration.firstRun.noRun';
    case 'pending':
      return autoStartEnabled
        ? 'configuration.firstRunOnboarding.builtIn.status.pending'
        : 'configuration.firstRunOnboarding.builtIn.status.notStarted';
  }
}

export function useFirstRunOnboardingViewModel(): FirstRunOnboardingViewModel {
  const { state, dispatch } = useAppState();
  const fileViewModel = useRunConfigFileViewModel();
  const { openSetup } = useRunSetupState();
  const operations = useQualityOperations();

  const hasNoRunYet =
    isBackendError(operations.runStatusError) &&
    operations.runStatusError.kind === 'no-completed-run';

  const builtInAutoRunAttempted = state.builtInAutoRunAttempted === true;
  const backendRunInProgress = operations.runStatus?.inProgress === true;

  const statusInput = useMemo(
    () => ({
      canRun: fileViewModel.canRun,
      hasNoRunYet,
      configPhase: fileViewModel.phase,
      configStartError: fileViewModel.startError,
      backendRunInProgress,
      builtInAutoRunAttempted,
    }),
    [
      backendRunInProgress,
      builtInAutoRunAttempted,
      fileViewModel.canRun,
      fileViewModel.phase,
      fileViewModel.startError,
      hasNoRunYet,
    ]
  );

  const builtInStatus = useMemo(() => deriveBuiltInOnboardingStatus(statusInput), [statusInput]);

  const autoStartEnabled = isBuiltInAutoStartEnabled();
  const autoStartIssued = useRef(false);
  useEffect(() => {
    if (!autoStartEnabled || autoStartIssued.current || !shouldAutoStartBuiltInRun(statusInput)) {
      return;
    }
    autoStartIssued.current = true;
    dispatch({ type: 'setBuiltInAutoRunAttempted', attempted: true });
    fileViewModel.runBuiltIn();
  }, [autoStartEnabled, dispatch, fileViewModel, statusInput]);

  // the person starts the run from the setup: with the links of a valid file chosen, or the default dimensions only
  const fileIsValid = fileViewModel.result?.ok === true;
  const openRunSetup = useCallback(() => {
    openSetup(fileIsValid ? { configured: { kind: 'all' } } : {});
  }, [fileIsValid, openSetup]);
  const runSetupEnabled =
    fileViewModel.canRun && builtInStatus !== 'running' && !(builtInStatus === 'pending' && autoStartEnabled);

  const builtInFailureDetail =
    builtInStatus === 'failed' && fileViewModel.startError !== null ? fileViewModel.startError : null;

  const openRunDetails = useCallback(() => {
    dispatch({ type: 'setRunNotesOpen', open: true });
  }, [dispatch]);

  const viewBuiltInResults = useCallback(() => {
    dispatch({ type: 'setPage', page: 'overview' });
  }, [dispatch]);

  return {
    step: 'welcome',
    builtInStatus,
    builtInStatusMessageKey: builtInStatusMessageKey(builtInStatus, autoStartEnabled),
    builtInStatusLabelKey: builtInStatusLabelKey(builtInStatus, autoStartEnabled),
    welcomeSubtitleKey: welcomeSubtitleKey(builtInStatus, autoStartEnabled),
    builtInFailureDetail,
    autoStartEnabled,
    openRunSetup,
    runSetupEnabled,
    fileViewModel,
    t: fileViewModel.t,
    openRunDetails,
    viewBuiltInResults,
  };
}
