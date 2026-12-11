import { CogniteSdkProvider, useCogniteSdk } from "@cognite/app-sdk/react";
import { AppSdkContext, useAppSdk } from "../sdk-context";
import { SdkManagerProvider } from "../shared/SdkManager";
import { StandaloneAuthProvider } from "../standalone-auth";

export { useAppSdk };

function LoadingScreen({ children }: { children: React.ReactNode }) {
  return (
    <div className="min-h-screen w-full flex items-center justify-center text-slate-500">
      {children}
    </div>
  );
}

function FlowsBridge({ children }: { children: React.ReactNode }) {
  const sdk = useCogniteSdk();
  return (
    <AppSdkContext.Provider value={{ sdk, isLoading: false }}>
      <SdkManagerProvider baseSdk={sdk} isLoading={false}>
        {children}
      </SdkManagerProvider>
    </AppSdkContext.Provider>
  );
}

export function AppAuthProvider({ children }: { children: React.ReactNode }) {
  const isStandalone = import.meta.env.VITE_STANDALONE === "true";

  if (isStandalone) {
    return <StandaloneAuthProvider>{children}</StandaloneAuthProvider>;
  }

  return (
    <CogniteSdkProvider
      loadingFallback={<LoadingScreen>Loading...</LoadingScreen>}
      errorFallback={<LoadingScreen>Failed to connect to Fusion</LoadingScreen>}
    >
      <FlowsBridge>{children}</FlowsBridge>
    </CogniteSdkProvider>
  );
}
