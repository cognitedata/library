import type {
  AccessControlSettings,
  AppSettings,
  ApplicationSettings,
} from "@/Blueprint/service/app-settings.service";
import { createContext, useContext } from "react";

export type AppConfigContextType = {
  config: AppSettings;
  application: ApplicationSettings;
  accessControl: AccessControlSettings;
  isLoading: boolean;
  canEdit: boolean;
  setConfig: (next: AppSettings) => void;
  setAccessControl: (next: AccessControlSettings) => void;
};

/** Stable module for HMR — do not colocate with AppConfigProvider implementation. */
export const AppConfigContext = createContext<AppConfigContextType | undefined>(undefined);

export function useAppConfig(): AppConfigContextType {
  const context = useContext(AppConfigContext);
  if (!context) {
    throw new Error("useAppConfig must be used within AppConfigProvider");
  }
  return context;
}
