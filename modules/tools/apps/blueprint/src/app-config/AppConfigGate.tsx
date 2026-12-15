import { useCogniteSdk } from "@cognite/app-sdk/react";
import { type ReactNode, useEffect, useState } from "react";
import {
  AppConfigLoadError,
  type AppConfigService,
  createDmsAppConfigService,
} from "./AppConfigService";
import { SetupScreen } from "./SetupScreen";
import { installAppConfig } from "./load";

export interface AppConfigGateProps {
  children: ReactNode;
  service?: AppConfigService;
}

type GateState =
  | { status: "loading" }
  | { status: "ready" }
  | { status: "error"; message: string; issues: readonly string[] };

export function AppConfigGate({ children, service }: AppConfigGateProps) {
  const sdk = useCogniteSdk();
  const effectiveSdk = service ? undefined : sdk;
  const [state, setState] = useState<GateState>({ status: "loading" });

  useEffect(() => {
    const activeService =
      service ?? (effectiveSdk ? createDmsAppConfigService(effectiveSdk) : undefined);
    if (!activeService) return;

    let cancelled = false;
    setState({ status: "loading" });

    activeService
      .load()
      .then((config) => {
        if (cancelled) return;
        installAppConfig(config);
        setState({ status: "ready" });
      })
      .catch((error: unknown) => {
        if (cancelled) return;
        if (error instanceof AppConfigLoadError) {
          setState({ status: "error", message: error.message, issues: error.issues });
        } else {
          const message =
            error instanceof Error ? error.message : "Failed to load Blueprint config.";
          setState({ status: "error", message, issues: [] });
        }
      });

    return () => {
      cancelled = true;
    };
  }, [effectiveSdk, service]);

  if (state.status === "loading") {
    return (
      <div className="flex h-screen items-center justify-center text-muted-foreground">
        Loading Blueprint configuration…
      </div>
    );
  }

  if (state.status === "error") {
    return <SetupScreen message={state.message} issues={state.issues} />;
  }

  return <>{children}</>;
}
