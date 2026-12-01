import { Button } from '@cognite/aura/components/button';
import type { FallbackProps } from 'react-error-boundary';

export function AppErrorFallback({ error, resetErrorBoundary }: FallbackProps) {
  const message = error instanceof Error ? error.message : 'An unexpected error occurred';

  return (
    <div className="flex min-h-screen items-center justify-center bg-background p-8">
      <div
        role="alert"
        className="flex w-full max-w-lg flex-col gap-4 rounded-lg border border-destructive/30 bg-destructive/10 p-6"
      >
        <p className="text-sm font-medium text-destructive">Something went wrong</p>
        <p className="text-sm text-muted-foreground">{message}</p>
        <Button variant="secondary" className="self-start" onClick={resetErrorBoundary}>
          Try again
        </Button>
      </div>
    </div>
  );
}
