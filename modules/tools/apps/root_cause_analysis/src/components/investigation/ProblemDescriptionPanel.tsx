import { IconMessage } from '@tabler/icons-react';

import { cn } from '@/lib/utils';

export interface ProblemDescriptionPanelProps {
  description: string;
  className?: string;
}

export function ProblemDescriptionPanel({ description, className }: ProblemDescriptionPanelProps) {
  const trimmed = description.trim();
  if (!trimmed) return null;

  return (
    <div
      className={cn(
        'flex w-full items-start gap-2 rounded-lg border border-dashed border-border bg-muted/20 px-3 py-2.5',
        className,
      )}
    >
      <IconMessage className="mt-0.5 size-3.5 shrink-0 text-muted-foreground" aria-hidden />
      <div className="min-w-0 flex-1">
        <p className="text-xs font-medium text-muted-foreground">Problem description</p>
        <p className="mt-1 whitespace-pre-wrap text-sm leading-relaxed text-foreground">
          {trimmed}
        </p>
      </div>
    </div>
  );
}
