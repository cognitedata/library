import { ServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { IAppSettingsService } from "@/Blueprint/service/IAppSettingsService";
import type { IBlueprintDMSServiceStatic } from "@/Blueprint/service/IBlueprintDMSService";
import {
  APP_SETTINGS_DEFAULTS,
  type AccessControlSettings,
  type AppSettings,
  type ApplicationSettings,
} from "@/Blueprint/service/app-settings.service";
import { getRuntimeProject } from "@/config/deployment";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import type { ReactNode } from "react";
import { RecoilRoot } from "recoil";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AppConfigProvider } from "./AppConfigContext";
import { useAppConfig } from "./app-config-context";

function makeAppSettings(partial: Partial<AppSettings>): AppSettings {
  return {
    ...APP_SETTINGS_DEFAULTS,
    ...partial,
  } as AppSettings;
}

function minimalDmsStub(loadAppConfig: ReturnType<typeof vi.fn>): IBlueprintDMSServiceStatic {
  const noop = vi.fn().mockResolvedValue(undefined);
  return {
    ensureBlueprintUser: noop,
    saveGlobalRuleGroup: noop,
    deleteGlobalRuleGroup: noop,
    saveGlobalRuleBundle: noop,
    deleteGlobalRuleBundle: noop,
    fetchGlobalRuleGroupFull: vi.fn().mockResolvedValue(null),
    fetchBundleMemberGroupIds: vi.fn().mockResolvedValue([]),
    loadAppConfig: loadAppConfig as IBlueprintDMSServiceStatic["loadAppConfig"],
    saveAppConfig: noop,
  };
}

function createWrapper(options: {
  mockClient?: CogniteClient;
  dmsService?: IBlueprintDMSServiceStatic;
  settingsLoader?: IAppSettingsService;
}) {
  const mockClient = options.mockClient ?? createMockCogniteClient({ project: "test-proj" });
  const loadAppConfig = vi.fn().mockResolvedValue(null);
  const dmsService = options.dmsService ?? minimalDmsStub(loadAppConfig);
  const serviceValue = {
    client: mockClient,
    user: undefined,
    blueprintService: undefined,
    dmsService,
  };

  const qc = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  });

  return function Wrapper({ children }: { children: ReactNode }) {
    return (
      <QueryClientProvider client={qc}>
        <RecoilRoot>
          <ServiceContext.Provider value={serviceValue}>
            <AppConfigProvider settingsLoader={options.settingsLoader}>
              {children}
            </AppConfigProvider>
          </ServiceContext.Provider>
        </RecoilRoot>
      </QueryClientProvider>
    );
  };
}

describe("AppConfigContext", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("populates config, application, accessControl from settingsLoader and finishes loading", async () => {
    const assetFromLoader: AppSettings = makeAppSettings({
      Asset: { space: "s1", externalId: "FromLoader", version: "v1" },
    });
    const application: ApplicationSettings = { agentExternalId: "agent-1" };
    const accessControl: AccessControlSettings = {
      superuserGroupIds: ["g1"],
      editorGroupIds: ["g2"],
    };
    const settingsLoader: IAppSettingsService = {
      load: vi.fn().mockResolvedValue({
        dataModelSettings: assetFromLoader,
        application,
        accessControl,
      }),
    };

    const { result } = renderHook(() => useAppConfig(), {
      wrapper: createWrapper({ settingsLoader }),
    });

    await waitFor(() => {
      expect(result.current.isLoading).toBe(false);
    });

    expect(result.current.config.Asset?.externalId).toBe("FromLoader");
    expect(settingsLoader.load).toHaveBeenCalledWith("test-proj");
    expect(getRuntimeProject()).toBe("test-proj");
    expect(result.current.application).toEqual(application);
    expect(result.current.accessControl).toEqual(accessControl);
  });

  it("prefers bundled view triplets when loadAppConfig returns DMS dataModelSettings", async () => {
    const fromLoader = makeAppSettings({
      Asset: { space: "json", externalId: "FromJson", version: "v1" },
    });
    const fromDms: AppSettings = makeAppSettings({
      Asset: { space: "dms", externalId: "FromDms", version: "v2" },
    });

    const loadAppConfig = vi.fn().mockResolvedValue({
      accessControl: { superuserGroupIds: [], editorGroupIds: [] },
      dataModelSettings: fromDms,
    });

    const settingsLoader: IAppSettingsService = {
      load: vi.fn().mockResolvedValue({
        dataModelSettings: fromLoader,
        application: {},
        accessControl: { superuserGroupIds: [], editorGroupIds: [] },
      }),
    };

    const { result } = renderHook(() => useAppConfig(), {
      wrapper: createWrapper({
        settingsLoader,
        dmsService: minimalDmsStub(loadAppConfig),
      }),
    });

    await waitFor(() => {
      expect(result.current.isLoading).toBe(false);
    });

    expect(result.current.config.Asset?.externalId).toBe("FromJson");
    expect(loadAppConfig).toHaveBeenCalled();
  });

  it("shows the access control roles come from: the DMS node over app.json", async () => {
    const loadAppConfig = vi.fn().mockResolvedValue({
      accessControl: { superuserGroupIds: ["dms-su"], editorGroupIds: ["dms-ed"] },
      dataModelSettings: null,
    });
    const settingsLoader: IAppSettingsService = {
      load: vi.fn().mockResolvedValue({
        dataModelSettings: makeAppSettings({}),
        application: {},
        accessControl: { superuserGroupIds: ["json-su"], editorGroupIds: ["json-ed"] },
      }),
    };

    const { result } = renderHook(() => useAppConfig(), {
      wrapper: createWrapper({ settingsLoader, dmsService: minimalDmsStub(loadAppConfig) }),
    });

    await waitFor(() => expect(result.current.isLoading).toBe(false));
    expect(result.current.accessControl).toEqual({
      superuserGroupIds: ["dms-su"],
      editorGroupIds: ["dms-ed"],
    });
  });

  it("keeps app.json access control when the DMS node can't be read", async () => {
    const loadAppConfig = vi.fn().mockRejectedValue(new Error("dms unavailable"));
    const accessControl = { superuserGroupIds: ["json-su"], editorGroupIds: [] };
    const settingsLoader: IAppSettingsService = {
      load: vi.fn().mockResolvedValue({
        dataModelSettings: makeAppSettings({}),
        application: {},
        accessControl,
      }),
    };

    const { result } = renderHook(() => useAppConfig(), {
      wrapper: createWrapper({ settingsLoader, dmsService: minimalDmsStub(loadAppConfig) }),
    });

    await waitFor(() => expect(result.current.isLoading).toBe(false));
    expect(result.current.accessControl).toEqual(accessControl);
  });

  it("keeps loader dataModelSettings when DMS loadAppConfig throws", async () => {
    const fromLoader = makeAppSettings({
      Asset: { space: "json", externalId: "KeptFromJson", version: "v1" },
    });

    const loadAppConfig = vi.fn().mockRejectedValue(new Error("dms unavailable"));

    const settingsLoader: IAppSettingsService = {
      load: vi.fn().mockResolvedValue({
        dataModelSettings: fromLoader,
        application: {},
        accessControl: { superuserGroupIds: [], editorGroupIds: [] },
      }),
    };

    const { result } = renderHook(() => useAppConfig(), {
      wrapper: createWrapper({
        settingsLoader,
        dmsService: minimalDmsStub(loadAppConfig),
      }),
    });

    await waitFor(() => {
      expect(result.current.isLoading).toBe(false);
    });

    expect(result.current.config.Asset?.externalId).toBe("KeptFromJson");
  });

  it("falls back to APP_SETTINGS_DEFAULTS when settingsLoader.load throws", async () => {
    const settingsLoader: IAppSettingsService = {
      load: vi.fn().mockRejectedValue(new Error("no app json")),
    };

    const { result } = renderHook(() => useAppConfig(), {
      wrapper: createWrapper({ settingsLoader }),
    });

    await waitFor(() => {
      expect(result.current.isLoading).toBe(false);
    });

    expect(result.current.config).toEqual(APP_SETTINGS_DEFAULTS);
    expect(result.current.application).toEqual({});
    expect(result.current.accessControl).toEqual({
      superuserGroupIds: [],
      editorGroupIds: [],
    });
  });

  it("throws when useAppConfig is used outside AppConfigProvider", () => {
    expect(() => renderHook(() => useAppConfig())).toThrow(
      "useAppConfig must be used within AppConfigProvider"
    );
  });

  it("updates view version from DMS views.list when version omitted in app.json", async () => {
    const fromLoader = makeAppSettings({
      "Time Series": { space: "sp_enterprise_schema", externalId: "AssetTag" },
    });

    const settingsLoader: IAppSettingsService = {
      load: vi.fn().mockResolvedValue({
        dataModelSettings: fromLoader,
        application: {},
        accessControl: { superuserGroupIds: [], editorGroupIds: [] },
      }),
    };

    const viewsList = vi.fn().mockReturnValue({
      autoPagingToArray: vi.fn().mockResolvedValue([
        { externalId: "AssetTag", version: "v3.2", space: "sp_enterprise_schema" },
        { externalId: "AssetTag", version: "v2", space: "sp_enterprise_schema" },
      ]),
    });
    const mockClient = createMockCogniteClient({
      views: { list: viewsList } as unknown as CogniteClient["views"],
    });

    const { result } = renderHook(() => useAppConfig(), {
      wrapper: createWrapper({ mockClient, settingsLoader }),
    });

    await waitFor(() => {
      expect(result.current.isLoading).toBe(false);
    });

    expect(result.current.config["Time Series"]?.version).toBe("v3.2");
    expect(viewsList).toHaveBeenCalledWith({
      space: "sp_enterprise_schema",
      allVersions: true,
    });
  });
});
