import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type { IAppSettingsService } from "@/Blueprint/service/IAppSettingsService";
import { resolveAccessControl } from "@/Blueprint/service/access-control";
import {
  APP_SETTINGS_DEFAULTS,
  AppSettingsService,
  mergeBundledAndDmsDataModelSettings,
} from "@/Blueprint/service/app-settings.service";
import { currentAppIdentity } from "@/config/app-identity";
import { setRuntimeProject } from "@/config/deployment";
import { createLogger } from "@/utils/logger";
import { type ReactNode, useEffect, useState } from "react";

import { AppConfigContext } from "./app-config-context";
import { resolveLatestViewVersions } from "./resolve-view-versions";

const log = createLogger("AppConfigContext");

export type { AppConfigContextType } from "./app-config-context";
// eslint-disable-next-line react-refresh/only-export-components
export { useAppConfig } from "./app-config-context";

export function AppConfigProvider({
  children,
  settingsLoader,
}: {
  children: ReactNode;
  settingsLoader?: IAppSettingsService;
}) {
  const { client, dmsService } = useServiceContext();
  const [config, setConfig] = useState(APP_SETTINGS_DEFAULTS);
  const [application, setApplication] = useState({});
  const [accessControl, setAccessControl] = useState({
    superuserGroupIds: [] as string[],
    editorGroupIds: [] as string[],
  });
  const [isLoading, setIsLoading] = useState(true);

  useEffect(() => {
    if (!client) return;
    let cancelled = false;

    async function load() {
      try {
        setRuntimeProject(client.project);
        // The tab and browser history use the app's name in this project, as Fusion does.
        document.title = currentAppIdentity(client.project).name;
        const appJson = await (settingsLoader ?? AppSettingsService).load(client.project);

        let dataModelSettings = appJson.dataModelSettings;
        let accessControl = appJson.accessControl;
        try {
          const dmsConfig = await dmsService.loadAppConfig(client);
          accessControl = resolveAccessControl(appJson.accessControl, dmsConfig);
          if (dmsConfig?.dataModelSettings) {
            dataModelSettings = mergeBundledAndDmsDataModelSettings(
              appJson.dataModelSettings,
              dmsConfig.dataModelSettings
            );
          } else if (
            dmsConfig?.fileInspectorFieldsFromDms?.length ||
            dmsConfig?.assetCardFieldsFromDms?.length
          ) {
            dataModelSettings = {
              ...dataModelSettings,
              ...(dmsConfig.fileInspectorFieldsFromDms?.length
                ? { fileInspectorFields: dmsConfig.fileInspectorFieldsFromDms }
                : {}),
              ...(dmsConfig.assetCardFieldsFromDms?.length
                ? { assetCardFields: dmsConfig.assetCardFieldsFromDms }
                : {}),
            };
          }
        } catch {
          // DMS unavailable or view not deployed — app.json values remain
        }

        try {
          dataModelSettings = await resolveLatestViewVersions(client, dataModelSettings);
        } catch {
          // View version resolution is best-effort — keep merged settings
        }

        if (cancelled) return;
        setConfig(dataModelSettings);
        setApplication(appJson.application);
        setAccessControl(accessControl);
        setIsLoading(false);
      } catch (error) {
        if (cancelled) return;
        log.error("[AppConfigProvider] Failed to load config:", error);
        setConfig(APP_SETTINGS_DEFAULTS);
        setApplication({});
        setAccessControl({ superuserGroupIds: [], editorGroupIds: [] });
        setIsLoading(false);
      }
    }

    load();
    return () => {
      cancelled = true;
    };
  }, [client, dmsService, settingsLoader]);

  return (
    <AppConfigContext.Provider
      value={{
        config,
        application,
        accessControl,
        isLoading,
        canEdit: false,
        setConfig,
        setAccessControl,
      }}
    >
      {children}
    </AppConfigContext.Provider>
  );
}
