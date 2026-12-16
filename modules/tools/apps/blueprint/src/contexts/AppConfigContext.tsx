import { useServiceContext } from "@/Blueprint/providers/ServiceProvider";
import type {
  AccessControlSettings,
  AppSettings,
  ApplicationSettings,
} from "@/Blueprint/service/app-settings.service";
import { type AppConfig, getAppConfig } from "@/app-config";
import { setRuntimeProject } from "@/config/deployment";
import { createLogger } from "@/utils/logger";
import { type ReactNode, useEffect, useState } from "react";

import { AppConfigContext } from "./app-config-context";
import { resolveLatestViewVersions } from "./resolve-view-versions";

const log = createLogger("AppConfigContext");

export type { AppConfigContextType } from "./app-config-context";
// eslint-disable-next-line react-refresh/only-export-components
export { useAppConfig } from "./app-config-context";

function buildAppSettingsFromNode(node: AppConfig): AppSettings {
  return {
    Asset: { ...node.dataModel.views.asset },
    "Time Series": { ...node.dataModel.views.timeSeries },
    File: { ...node.dataModel.views.file },
    fileInspectorFields: [...node.fields.fileInspectorFields],
    assetCardFields: [...node.fields.assetCardFields],
  };
}

function buildApplicationFromNode(node: AppConfig): ApplicationSettings {
  const agentId = node.agent.externalId.trim();
  return agentId ? { agentExternalId: agentId } : {};
}

function buildAccessControlFromNode(node: AppConfig): AccessControlSettings {
  return {
    superuserGroupIds: [...node.accessControl.superuserGroupIds],
    editorGroupIds: [...node.accessControl.editorGroupIds],
  };
}

export function AppConfigProvider({ children }: { children: ReactNode }) {
  const { client } = useServiceContext();
  const initialNode = getAppConfig();
  const [config, setConfig] = useState<AppSettings>(() => buildAppSettingsFromNode(initialNode));
  const [application, setApplication] = useState<ApplicationSettings>(() =>
    buildApplicationFromNode(initialNode)
  );
  const [accessControl, setAccessControl] = useState<AccessControlSettings>(() =>
    buildAccessControlFromNode(initialNode)
  );
  const [isLoading, setIsLoading] = useState(true);

  useEffect(() => {
    if (!client) return;
    let cancelled = false;

    async function load() {
      try {
        setRuntimeProject(client.project);
        const node = getAppConfig();
        document.title = node.app.name;

        let dataModelSettings = buildAppSettingsFromNode(node);
        try {
          dataModelSettings = await resolveLatestViewVersions(client, dataModelSettings);
        } catch {
          // View version resolution is best-effort — keep node settings
        }

        if (cancelled) return;
        setConfig(dataModelSettings);
        setApplication(buildApplicationFromNode(node));
        setAccessControl(buildAccessControlFromNode(node));
        setIsLoading(false);
      } catch (error) {
        if (cancelled) return;
        log.error("[AppConfigProvider] Failed to resolve config:", error);
        setIsLoading(false);
      }
    }

    load();
    return () => {
      cancelled = true;
    };
  }, [client]);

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
