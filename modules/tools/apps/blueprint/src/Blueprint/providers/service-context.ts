import type { IBlueprintDMSServiceStatic } from "@/Blueprint/service/IBlueprintDMSService";
import type { IBlueprintService } from "@/Blueprint/service/IBlueprintService";
import type { User } from "@/Blueprint/typings";
import type { CogniteClient } from "@cognite/sdk";
import { createContext, useContext } from "react";

export type ServiceContextType = {
  client: CogniteClient;
  blueprintService?: IBlueprintService;
  dmsService: IBlueprintDMSServiceStatic;
  user?: User;
};

/** Stable module for HMR — do not colocate with ServiceProvider implementation. */
export const ServiceContext = createContext<ServiceContextType | undefined>(undefined);

export const useServiceContext = (): ServiceContextType => {
  const context = useContext(ServiceContext);
  if (context === undefined) {
    throw new Error("useServiceContext must be used within an ServiceProvider");
  }
  return context;
};
