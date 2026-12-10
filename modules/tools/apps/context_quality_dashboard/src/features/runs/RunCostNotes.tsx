import { IconBuilding, IconClock, IconInfoCircle } from '@cognite/aura/icons';
import type { ComponentType } from 'react';

/** What a person should know before starting a run: how long it takes, the load it puts on the project, that it cannot be cancelled. */
export function RunCostNotes({ t }: { t: (key: string) => string }) {
  return (
    <section className="space-y-3" aria-labelledby="run-cost-notes">
      <h3 id="run-cost-notes" className="text-sm font-medium text-foreground">
        {t('run.confirm.beforeYouStart')}
      </h3>
      <ul className="space-y-3">
        <NoteRow icon={IconClock} text={t('run.confirm.note.duration')} />
        <NoteRow icon={IconBuilding} text={t('run.confirm.note.load')} />
        <NoteRow icon={IconInfoCircle} text={t('run.confirm.note.noCancel')} />
      </ul>
    </section>
  );
}

function NoteRow({ icon: Icon, text }: { icon: ComponentType<{ className?: string }>; text: string }) {
  return (
    <li className="flex gap-3">
      <Icon className="mt-0.5 size-4 shrink-0 text-muted-foreground" aria-hidden />
      <span className="text-sm text-secondary-foreground">{text}</span>
    </li>
  );
}
