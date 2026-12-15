/**
 * Main Application Component
 * Provides navigation between Home page and Blueprint canvas.
 */

import { AgentAvailabilityProvider } from "@/Blueprint/agent/AgentAvailabilityProvider";
import { useBlueprintAgentStatus } from "@/Blueprint/agent/agent-availability-context";
import { useActiveBlueprintAgent } from "@/Blueprint/agent/host/useActiveBlueprintAgent";
import { BlueprintOpsProgressToasts } from "@/Blueprint/components/BlueprintOpsProgressToasts/BlueprintOpsProgressToasts";
import { ServiceProvider } from "@/Blueprint/providers/ServiceProvider";
import { AppConfigGate } from "@/app-config";
import { CanvasErrorFallback, ErrorBoundary } from "@/components/ErrorBoundary";
import { ToastProvider } from "@/components/Toast";
import { Navigation } from "@/components/layout";
import { CustomerConfigProvider } from "@/config/customerConfigContext";
import { AppConfigProvider } from "@/contexts/AppConfigContext";
import { FeedbackProvider } from "@/contexts/FeedbackContext";
import { NavigationProvider, useNavigation } from "@/contexts/NavigationContext";
import { ProfilesProvider } from "@/contexts/ProfilesContext";
import { BlueprintRoute } from "@/pages/BlueprintRoute";
import { RuleLibraryPage } from "@/pages/RuleLibrary";
import { lazyWithRetry } from "@/utils/lazyWithRetry";
import { CogniteSdkProvider } from "@cognite/app-sdk/react";
import { Suspense, useEffect } from "react";
import { RecoilRoot } from "recoil";

// Non-critical routes lazy-loaded to reduce initial bundle size (~80 KB off cold load).
// Blueprint route stays eager — it's the canonical hot path.
// Rule Library is imported eagerly: Fusion / appfile hosting can 404 lazy chunks (stale
// cache or partial deploy) while the main bundle loads; inlining this route removes that
// network hop for a frequently used admin view.
// lazyWithRetry (not React.lazy directly): retries a stalled/truncated chunk fetch a few
// times before giving up — see src/utils/lazyWithRetry.ts and the never-blank design notes.
const Home = lazyWithRetry(() => import("@/pages/Home").then((m) => ({ default: m.Home })));
const Settings = lazyWithRetry(() =>
  import("@/pages/Settings").then((m) => ({ default: m.Settings }))
);
const ReportsPage = lazyWithRetry(() =>
  import("@/pages/ReportsPage").then((m) => ({ default: m.ReportsPage }))
);

function AppContent() {
  const { currentPage, activeBlueprintId, navigate } = useNavigation();
  const agentStatus = useBlueprintAgentStatus();
  useActiveBlueprintAgent();

  useEffect(() => {
    if (currentPage === "reports" && agentStatus === "unavailable") {
      navigate("home");
    }
  }, [currentPage, agentStatus, navigate]);

  return (
    <div className="h-screen flex flex-col">
      <Navigation />
      <main
        className={`flex-1 min-h-0 ${currentPage === "blueprint" ? "overflow-hidden" : "overflow-y-auto"}`}
      >
        {currentPage === "blueprint" && (
          <ErrorBoundary fallback={<CanvasErrorFallback />}>
            <BlueprintRoute key={activeBlueprintId ?? "none"} />
          </ErrorBoundary>
        )}
        {currentPage === "ruleLibrary" && <RuleLibraryPage />}
        {/*
          Each lazy page gets its own ErrorBoundary + Suspense: if a chunk fails to load even
          after lazyWithRetry's retries, only this page shows the Reload fallback rather than
          the whole app going blank/dead (see split_blueprint_bundle plan, Layer 3).
        */}
        {currentPage === "home" && (
          <ErrorBoundary>
            <Suspense fallback={null}>
              <Home />
            </Suspense>
          </ErrorBoundary>
        )}
        {currentPage === "settings" && (
          <ErrorBoundary>
            <Suspense fallback={null}>
              <Settings />
            </Suspense>
          </ErrorBoundary>
        )}
        {currentPage === "reports" && agentStatus === "available" && (
          <ErrorBoundary>
            <Suspense fallback={null}>
              <ReportsPage />
            </Suspense>
          </ErrorBoundary>
        )}
      </main>
    </div>
  );
}

function App() {
  return (
    <CogniteSdkProvider
      loadingFallback={
        <div className="flex h-screen items-center justify-center text-muted-foreground">
          Connecting to Cognite…
        </div>
      }
      errorFallback={
        <div className="flex h-screen items-center justify-center text-destructive">
          Failed to connect to Cognite. Reload the page or open the app from Fusion.
        </div>
      }
    >
      <ToastProvider>
        <BlueprintOpsProgressToasts />
        <ErrorBoundary>
          <AppConfigGate>
            <ServiceProvider>
              <FeedbackProvider>
                <CustomerConfigProvider>
                  <AppConfigProvider>
                    <AgentAvailabilityProvider>
                      <RecoilRoot>
                        <NavigationProvider>
                          <ProfilesProvider>
                            <AppContent />
                          </ProfilesProvider>
                        </NavigationProvider>
                      </RecoilRoot>
                    </AgentAvailabilityProvider>
                  </AppConfigProvider>
                </CustomerConfigProvider>
              </FeedbackProvider>
            </ServiceProvider>
          </AppConfigGate>
        </ErrorBoundary>
      </ToastProvider>
    </CogniteSdkProvider>
  );
}

export default App;
