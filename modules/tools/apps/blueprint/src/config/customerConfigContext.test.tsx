import { CustomerConfigProvider, useCustomerConfig } from "@/config/customerConfigContext";
import { renderHook } from "@testing-library/react";
import type { ReactNode } from "react";
import { describe, expect, it } from "vitest";

function wrapper({ children }: { children: ReactNode }) {
  return <CustomerConfigProvider>{children}</CustomerConfigProvider>;
}

describe("CustomerConfigContext", () => {
  it("exposes bundled customer config from getLoadedCustomerConfig", () => {
    const { result } = renderHook(() => useCustomerConfig(), { wrapper });

    expect(result.current.config.vocabularyFile).toBeTruthy();
    expect(result.current.config.reportTemplateFile).toBeTruthy();
    expect(result.current.vocabulary).toBeDefined();
    expect(typeof result.current.reportTemplate).toBe("string");
  });

  it("throws when useCustomerConfig is used outside provider", () => {
    expect(() => renderHook(() => useCustomerConfig())).toThrow(
      "useCustomerConfig must be used within CustomerConfigProvider"
    );
  });
});
