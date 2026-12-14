import {
  extractClusterFromBaseUrl,
  parseFusionHostFromUrl,
  parseFusionNavigationState,
  resolveFusionShareUrlConfig,
  serializeFusionNavigationState,
} from "@/contexts/fusionHostNavigation";
import { describe, expect, it } from "vitest";

describe("fusionHostNavigation", () => {
  it("serializes blueprint navigation state", () => {
    expect(serializeFusionNavigationState("blueprint", "bp-1")).toBe(
      JSON.stringify({ page: "blueprint", blueprintId: "bp-1" })
    );
  });

  it("parses blueprint state from Fusion initialState", () => {
    expect(
      parseFusionNavigationState(JSON.stringify({ page: "blueprint", blueprintId: "bp-2" }))
    ).toEqual({ page: "blueprint", blueprintId: "bp-2" });
  });

  it("returns null for malformed state", () => {
    expect(parseFusionNavigationState("{not-json")).toBeNull();
  });

  it("parses Fusion host details from a browser URL", () => {
    expect(
      parseFusionHostFromUrl(
        "https://acme.fusion.cognite.com/acme-dev/custom-apps/development/blueprint/3001?cluster=az-eastus-1.cognitedata.com&workspace=flows"
      )
    ).toEqual({
      subdomain: "acme",
      project: "acme-dev",
      cluster: "az-eastus-1.cognitedata.com",
      workspace: "flows",
    });
  });

  it("extracts cluster hostname from CDF base URL", () => {
    expect(extractClusterFromBaseUrl("https://az-eastus-1.cognitedata.com")).toBe(
      "az-eastus-1.cognitedata.com"
    );
  });

  it("resolves share URL config from host API and referrer", async () => {
    const config = await resolveFusionShareUrlConfig(
      {
        getProject: async () => "live-project",
        getBaseUrl: async () => "https://az-eastus-1.cognitedata.com",
      },
      "https://acme.fusion.cognite.com/acme-dev/custom-apps/app/blueprint?workspace=flows"
    );

    expect(config).toEqual({
      subdomain: "acme",
      project: "live-project",
      cluster: "az-eastus-1.cognitedata.com",
      workspace: "flows",
    });
  });
});
