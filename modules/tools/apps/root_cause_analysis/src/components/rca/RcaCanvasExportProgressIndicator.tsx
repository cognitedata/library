import { Progress } from '@cognite/aura/components/progress';

import { cn } from '@/lib/utils';
import type { RcaCanvasExportProgress } from '@/services/rcaCanvasExportProgress';

export interface RcaCanvasExportProgressIndicatorProps {
  progress: RcaCanvasExportProgress;
  className?: string;
}

export function RcaCanvasExportProgressIndicator({
  progress,
  className,
}: RcaCanvasExportProgressIndicatorProps) {
  return (
    <div
      className={cn('flex flex-col gap-3', className)}
      role="status"
      aria-live="polite"
      aria-busy="true"
    >
      <p className="text-sm text-foreground">{progress.message}</p>
      <div className="canvas-export-progress">
        <Progress
          value={progress.percent}
          max={100}
          aria-label={progress.message}
        />
      </div>
    </div>
  );
}
