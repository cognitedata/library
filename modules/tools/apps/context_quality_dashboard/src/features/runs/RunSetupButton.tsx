import { Button } from '@cognite/aura/components/button';
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@cognite/aura/components/tooltip';
import { useId } from 'react';

import { useLanguage } from '../../i18n/useLanguage';

import { useRunSetupState, type SetupPreset } from './runSetupContext';
import { useRunLauncher } from './useRunLauncher';

type RunSetupButtonProps = {
  /** The choices the run setup opens with. */
  preset: SetupPreset;
  label: string;
  /** Shown on the button while a run started from here is going on. */
  runningLabel?: string;
  /** A stable name for test ids. */
  testKey: string;
  variant?: 'default' | 'outline';
  size?: 'default' | 'sm' | 'lg' | 'icon';
  /** When false, the button stays visible but cannot open the setup. */
  runEnabled?: boolean;
  /** Shown on hover when the button is disabled. */
  disabledTooltip?: string | null;
};

/**
 * A button that opens the run setup with some choices already made. It starts nothing itself: the person sees what the
 * run will do and starts it there. It does not open while a run is going on, and says why.
 */
export function RunSetupButton({
  preset,
  label,
  runningLabel = label,
  testKey,
  variant = 'outline',
  size = 'sm',
  runEnabled = true,
  disabledTooltip = null,
}: RunSetupButtonProps) {
  const { t } = useLanguage();
  const launcher = useRunLauncher();
  const { openSetup } = useRunSetupState();
  const reasonId = useId();

  if (launcher === null) {
    return null;
  }

  const inProgress = launcher.phase === 'starting' || launcher.phase === 'running';
  if (inProgress) {
    return (
      <Button variant={variant} size={size} disabled data-testid={`run-button-${testKey}`}>
        <span className="inline-flex items-center gap-2">
          <span
            className="size-3.5 shrink-0 animate-spin rounded-full border-2 border-current border-t-transparent"
            aria-hidden
          />
          {runningLabel}
        </span>
      </Button>
    );
  }

  const disabled = launcher.busy || !runEnabled;
  const reason = !disabled
    ? null
    : disabledTooltip !== null && disabledTooltip !== ''
      ? disabledTooltip
      : t(launcher.busy ? 'run.busy.hint' : 'configuration.run.disabled.generic');

  const button = (
    <Button
      variant={variant}
      size={size}
      disabled={disabled}
      onClick={() => openSetup(preset)}
      data-testid={`run-button-${testKey}`}
      aria-describedby={reason === null ? undefined : reasonId}
    >
      {label}
    </Button>
  );
  if (reason === null) {
    return button;
  }
  return (
    <>
      <span id={reasonId} className="sr-only">
        {reason}
      </span>
      <TooltipProvider delayDuration={200}>
        <Tooltip>
          <TooltipTrigger
            render={<span className="inline-flex w-fit cursor-not-allowed" data-testid={`run-button-${testKey}-tooltip-trigger`} />}
          >
            {button}
          </TooltipTrigger>
          <TooltipContent className="max-w-sm text-pretty" data-testid={`run-button-${testKey}-disabled-tooltip`}>
            {reason}
          </TooltipContent>
        </Tooltip>
      </TooltipProvider>
    </>
  );
}
