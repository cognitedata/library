import { IconBrain } from '@tabler/icons-react';

import { cn } from '@/lib/utils';

/** Compact loader for inline cause-map section affordances. */
export function AgentResolvingLoaderCompact({ className = '' }: { className?: string }) {
  return (
    <div
      className={cn(
        'flex flex-row items-center justify-center py-2 px-1 min-h-0',
        className,
      )}
    >
      <div className="relative w-[4.5rem] h-[4.5rem] shrink-0 scale-[0.72] origin-center">
        <div className="absolute inset-0 rounded-full border border-blue-400/20 agent-ring-expand" />
        <div className="absolute inset-0 rounded-full border border-blue-300/15 agent-ring-expand-delay" />
        <div className="absolute inset-2 rounded-full border border-blue-400/15 agent-orbit-ring" />
        <div className="absolute inset-4 rounded-full border border-blue-300/10 agent-orbit-ring-reverse" />
        <div className="absolute inset-2 agent-orbit-dot-1">
          <div className="absolute top-0 left-1/2 -translate-x-1/2 -translate-y-1/2 w-1.5 h-1.5 rounded-full bg-blue-500 shadow-[0_0_8px_rgba(59,130,246,0.5)]" />
        </div>
        <div className="absolute inset-0 flex items-center justify-center">
          <div className="w-9 h-9 rounded-full bg-blue-50 border border-blue-200 flex items-center justify-center agent-core-pulse">
            <IconBrain className="w-4 h-4 text-blue-600" />
          </div>
        </div>
      </div>
    </div>
  );
}

export function AgentResolvingLoader({
  message,
  statusMessages = [
    'Analyzing failure modes…',
    'Classifying root causes…',
    'Cross-referencing ISO 14224…',
    'Compiling RCA report…',
  ],
  className = '',
}: {
  message?: string | null;
  statusMessages?: string[];
  className?: string;
}) {
  const displayMessage = message ?? statusMessages[0];

  return (
    <div
      className={cn(
        'flex flex-col items-center justify-center min-h-[200px] relative overflow-hidden',
        className,
      )}
    >
      <AgentResolvingLoaderCompact />
      {displayMessage && (
        <p className="text-sm font-medium text-muted-foreground tracking-wide text-center max-w-md px-2 mt-2">
          {displayMessage}
        </p>
      )}
    </div>
  );
}
