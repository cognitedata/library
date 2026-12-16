import type { DomainVocabulary } from "@/Blueprint/agent/customerVocabulary";
import { type ReactNode, createContext, useContext } from "react";
import type { CustomerConfig } from "./customerConfig.types";
import { getLoadedCustomerConfig } from "./loadCustomerConfig";

export type CustomerConfigContextValue = Readonly<{
  config: CustomerConfig;
  vocabulary: DomainVocabulary;
  reportTemplate: string;
}>;

const CustomerConfigContext = createContext<CustomerConfigContextValue | undefined>(undefined);

export function CustomerConfigProvider({ children }: { children: ReactNode }) {
  const value = getLoadedCustomerConfig();
  return <CustomerConfigContext.Provider value={value}>{children}</CustomerConfigContext.Provider>;
}

export function useCustomerConfig(): CustomerConfigContextValue {
  const ctx = useContext(CustomerConfigContext);
  if (!ctx) {
    throw new Error("useCustomerConfig must be used within CustomerConfigProvider");
  }
  return ctx;
}
