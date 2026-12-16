import type { ServiceContextType } from "@/Blueprint/providers/ServiceProvider";
import { ServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { IBlueprintDMSServiceStatic } from "@/Blueprint/service/IBlueprintDMSService";
import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import BlueprintDMSService from "@/Blueprint/service/blueprint-dms.service";
import type { User } from "@/Blueprint/typings";
import { AppConfigContext } from "@/contexts/app-config-context";
import type { CogniteClient } from "@cognite/sdk";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { screen } from "@testing-library/dom";
import {
  type RenderHookOptions,
  type RenderOptions,
  render as rtlRender,
  renderHook as rtlRenderHook,
} from "@testing-library/react";
import type { ReactElement, ReactNode } from "react";
import { useMemo } from "react";
import { RecoilRoot } from "recoil";
import { createMockCogniteClient } from "./mockClient";

/** Production-default config for tests — matches `AppConfigContext.test.tsx` loader shape. */
export const defaultTestAppConfigValue = {
  config: getAppSettingsFromNode(),
  application: {},
  accessControl: { superuserGroupIds: [] as string[], editorGroupIds: [] as string[] },
  isLoading: false,
  canEdit: false,
  setConfig: () => {},
  setAccessControl: () => {},
} as const;

/**
 * Synchronous app-config wrapper for tests. Uses `AppConfigContext` directly so
 * `vi.mock("@/contexts/AppConfigContext")` in individual tests is unaffected.
 */
function TestAppConfigProvider({ children }: { children: ReactNode }) {
  const value = useMemo(() => ({ ...defaultTestAppConfigValue }), []);
  return <AppConfigContext.Provider value={value}>{children}</AppConfigContext.Provider>;
}

export type RenderWithProvidersOptions = {
  queryClient?: QueryClient;
  mockClient?: CogniteClient;
  user?: User;
  blueprintService?: ServiceContextType["blueprintService"];
  dmsService?: IBlueprintDMSServiceStatic;
};

function buildServiceValue(options: RenderWithProvidersOptions = {}): ServiceContextType {
  const { mockClient, user, blueprintService, dmsService } = options;
  return {
    client: mockClient ?? createMockCogniteClient(),
    user,
    blueprintService,
    dmsService: dmsService ?? BlueprintDMSService,
  };
}

function createQueryClient(queryClient?: QueryClient): QueryClient {
  return (
    queryClient ??
    new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    })
  );
}

function TestProvidersWrapper({
  children,
  qc,
  serviceValue,
}: {
  children: ReactNode;
  qc: QueryClient;
  serviceValue: ServiceContextType;
}) {
  return (
    <QueryClientProvider client={qc}>
      <RecoilRoot>
        <ServiceContext.Provider value={serviceValue}>
          <TestAppConfigProvider>{children}</TestAppConfigProvider>
        </ServiceContext.Provider>
      </RecoilRoot>
    </QueryClientProvider>
  );
}

export function renderWithProviders(
  ui: ReactElement,
  options?: RenderWithProvidersOptions & Omit<RenderOptions, "wrapper">
) {
  const { queryClient, mockClient, user, blueprintService, dmsService, ...renderOptions } =
    options ?? {};
  const qc = createQueryClient(queryClient);
  const serviceValue = buildServiceValue({
    mockClient,
    user,
    blueprintService,
    dmsService,
  });

  function Wrapper({ children }: { children: ReactNode }) {
    return (
      <TestProvidersWrapper qc={qc} serviceValue={serviceValue}>
        {children}
      </TestProvidersWrapper>
    );
  }

  return rtlRender(ui, { wrapper: Wrapper, ...renderOptions });
}

export function renderHookWithProviders<Result, Props>(
  callback: (props: Props) => Result,
  options?: RenderWithProvidersOptions & Omit<RenderHookOptions<Props>, "wrapper">
) {
  const { queryClient, mockClient, user, blueprintService, dmsService, ...hookOptions } =
    options ?? {};
  const qc = createQueryClient(queryClient);
  const serviceValue = buildServiceValue({
    mockClient,
    user,
    blueprintService,
    dmsService,
  });

  function Wrapper({ children }: { children: ReactNode }) {
    return (
      <TestProvidersWrapper qc={qc} serviceValue={serviceValue}>
        {children}
      </TestProvidersWrapper>
    );
  }

  return rtlRenderHook(callback, { wrapper: Wrapper, ...hookOptions });
}

export { screen };
export { renderHook } from "@testing-library/react";
/** RTL render without app providers (escape hatch). */
export { render as renderWithoutProviders } from "@testing-library/react";
