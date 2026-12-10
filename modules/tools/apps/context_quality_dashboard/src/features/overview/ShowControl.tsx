import { Button } from '@cognite/aura/components/button';

import type { ShowChoice } from '../../app/state/types';

const CHOICES: readonly ShowChoice[] = ['both', 'default', 'configured'];

type ShowControlProps = {
  value: ShowChoice;
  onChange: (choice: ShowChoice) => void;
  t: (key: string) => string;
};

/** Which results to see: both kinds, the default dimensions, or the configured metrics. It changes only what is shown. */
export function ShowControl({ value, onChange, t }: ShowControlProps) {
  return (
    <div
      className="flex shrink-0 items-center gap-0.5 rounded-lg border border-border bg-card-background p-0.5"
      role="group"
      aria-label={t('show.label')}
      data-testid="show-control"
    >
      {CHOICES.map((choice) => (
        <Button
          key={choice}
          type="button"
          size="sm"
          variant={value === choice ? 'secondary' : 'ghost'}
          className="h-7 px-2.5"
          aria-pressed={value === choice}
          data-testid={`show-control-${choice}`}
          onClick={() => onChange(choice)}
        >
          {t(`show.${choice}`)}
        </Button>
      ))}
    </div>
  );
}
