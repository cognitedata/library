import { Button } from "@cognite/cogs.js";
import { Component, type ErrorInfo, type ReactNode } from "react";

type ErrorBoundaryProps = {
  children: ReactNode;
  fallback?: ReactNode;
};

type ErrorBoundaryState = {
  hasError: boolean;
};

export function CanvasErrorFallback(): ReactNode {
  return (
    <div className="flex h-full flex-col items-center justify-center gap-4 text-destructive">
      <p className="m-0">The blueprint failed to load.</p>
      <Button type="primary" onClick={() => window.location.reload()}>
        Reload page
      </Button>
    </div>
  );
}

export class ErrorBoundary extends Component<ErrorBoundaryProps, ErrorBoundaryState> {
  state: ErrorBoundaryState = { hasError: false };

  static getDerivedStateFromError(): ErrorBoundaryState {
    return { hasError: true };
  }

  componentDidCatch(error: Error, errorInfo: ErrorInfo): void {
    console.error("Uncaught render error:", error, errorInfo);
  }

  render(): ReactNode {
    if (this.state.hasError) {
      return (
        this.props.fallback ?? (
          <div className="flex h-screen flex-col items-center justify-center gap-4 text-destructive">
            <p className="m-0">Something went wrong. Reload the page.</p>
            <Button type="primary" onClick={() => window.location.reload()}>
              Reload
            </Button>
          </div>
        )
      );
    }

    return this.props.children;
  }
}
