import { installTestAppConfig } from "@/__mocks__/app-config";
import { setRuntimeProject } from "@/config/deployment";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  generate3DModelFusionUrl,
  generateBlueprintShareUrl,
  generateDmsAssetFusionUrl,
  generateDmsFileFusionUrl,
  generateDmsFileSearchUrl,
  generateDmsInstanceSearchUrl,
  generateDmsTimeseriesFusionUrl,
  generateFileFusionUrl,
  generateFilePreviewUrl,
  generateTimeseriesFusionUrl,
} from "./fusionUrl";

describe("fusionUrl generators", () => {
  beforeEach(() => {
    vi.stubGlobal("window", undefined);
    Object.defineProperty(document, "referrer", { value: "", configurable: true });
    setRuntimeProject(undefined);
    installTestAppConfig();
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    Object.defineProperty(document, "referrer", { value: "", configurable: true });
    setRuntimeProject(undefined);
    installTestAppConfig();
  });

  it("generateFileFusionUrl builds classic file search URL with preview hash", () => {
    const url = generateFileFusionUrl(123, {
      subdomain: "org",
      project: "proj",
      cluster: "c.cognitedata.com",
      searchQuery: "doc.pdf",
      openPreview: true,
    });
    expect(url).toContain("https://org.fusion.cognite.com/proj/search/file/123");
    expect(url).toContain("cluster=c.cognitedata.com");
    expect(url).toContain("#");
    expect(url).toContain("searchQuery");
    expect(url).toContain("preview_instance");
  });

  it("generateFileFusionUrl parses string fileId and skips preview when openPreview is false", () => {
    const url = generateFileFusionUrl("456", {
      subdomain: "org",
      project: "proj",
      cluster: "c.cognitedata.com",
      openPreview: false,
    });
    expect(url).toContain("/search/file/456");
    expect(url).not.toContain("#");
  });

  it("generateDmsFileFusionUrl encodes DMS explorer path", () => {
    const url = generateDmsFileFusionUrl("file/id", "inst-space", "view-sp", "v2", "FileView", {
      subdomain: "x",
      project: "p",
      cluster: "cl",
    });
    expect(url).toContain("/data-management/explorer/");
    expect(url).toContain(encodeURIComponent("file/id"));
  });

  it("generateDmsFileSearchUrl builds unified search path", () => {
    const url = generateDmsFileSearchUrl("f1", "sp", "vs", "v1", "CogniteFile", {
      subdomain: "x",
      project: "p",
      cluster: "cl",
    });
    expect(url).toContain("/search/file/");
    expect(url).toContain(encodeURIComponent("f1"));
  });

  it("generateDmsAssetFusionUrl builds asset search path", () => {
    const url = generateDmsAssetFusionUrl("a1", "sp", "vs", "v1", "AssetView", {
      subdomain: "x",
      project: "p",
      cluster: "cl",
    });
    expect(url).toContain("/search/asset/");
  });

  it("generateFilePreviewUrl delegates with fileName search query", () => {
    const url = generateFilePreviewUrl(99, "name.pdf", {
      subdomain: "x",
      project: "p",
      cluster: "cl",
    });
    expect(url).toContain("name.pdf");
    expect(url).toContain("preview_instance");
  });

  it("generateTimeseriesFusionUrl encodes numeric id", () => {
    const url = generateTimeseriesFusionUrl(42, {
      subdomain: "x",
      project: "p",
      cluster: "cl",
    });
    expect(url).toContain("/search/timeSeries/42");
  });

  it("generateDmsTimeseriesFusionUrl builds DMS timeseries search path", () => {
    const url = generateDmsTimeseriesFusionUrl("ts1", "sp", "vs", "v1", "TSView", {
      subdomain: "x",
      project: "p",
      cluster: "cl",
    });
    expect(url).toContain("/search/timeseries/");
  });

  it("generate3DModelFusionUrl includes revision when provided", () => {
    const withRev = generate3DModelFusionUrl(1, 2, {
      subdomain: "x",
      project: "p",
      cluster: "cl",
    });
    expect(withRev).toContain("/explore/3d/1/2");

    const noRev = generate3DModelFusionUrl(1, undefined, {
      subdomain: "x",
      project: "p",
      cluster: "cl",
    });
    expect(noRev).toContain("/explore/3d/1");
    expect(noRev).not.toContain("/explore/3d/1/");
  });

  it("generateDmsInstanceSearchUrl builds generic search path", () => {
    const url = generateDmsInstanceSearchUrl("wo-1", "isp", "vsp", "v1", "WorkOrder", {
      subdomain: "x",
      project: "p",
      cluster: "cl",
      workspace: "ws",
    });
    expect(url).toContain("/search/");
    expect(url).toContain("workspace=ws");
  });

  it("getDefaultConfig reads workspace from the Fusion window URL", () => {
    vi.stubGlobal("window", {
      location: {
        hostname: "myorg.fusion.cognite.com",
        pathname: "/my-project/search",
        search: "?cluster=custom.cognitedata.com&workspace=main",
      },
    });
    const url = generateFileFusionUrl(1, { openPreview: false });
    expect(url).toContain("https://myorg.fusion.cognite.com/my-project/");
    expect(url).toContain("cluster=custom.cognitedata.com");
    expect(url).toContain("workspace=main");
  });

  it("getDefaultConfig uses explicit workspace option over window workspace", () => {
    vi.stubGlobal("window", {
      location: {
        hostname: "myorg.fusion.cognite.com",
        pathname: "/my-project/search",
        search: "?cluster=custom.cognitedata.com&workspace=main",
      },
    });
    const url = generateFileFusionUrl(1, { openPreview: false, workspace: "custom-ws" });
    expect(url).toContain("workspace=custom-ws");
  });

  it("generateBlueprintShareUrl builds production custom-app URL with blueprintId", () => {
    // acme-dev sets no app name of its own: the app is "blueprint" there.
    const appExternalId = "blueprint";
    const url = generateBlueprintShareUrl(
      "bp-abc-123",
      {
        subdomain: "acme",
        project: "acme-dev",
        cluster: "az-eastus-1.cognitedata.com",
        workspace: "flows",
      },
      { isDevelopmentHost: false }
    );
    expect(url).toContain(
      `https://acme.fusion.cognite.com/acme-dev/custom-apps/app/${appExternalId}?`
    );
    expect(url).toContain("cluster=az-eastus-1.cognitedata.com");
    expect(url).toContain("workspace=flows");
    const params = new URLSearchParams(url.split("?")[1]);
    expect(params.get("customAppInternalState")).toBe(
      JSON.stringify({ page: "blueprint", blueprintId: "bp-abc-123" })
    );
  });

  it("generateBlueprintShareUrl builds dev custom-app URL when running on localhost", () => {
    const appExternalId = "blueprint";
    const url = generateBlueprintShareUrl(
      "bp-dev-1",
      {
        subdomain: "acme",
        project: "acme-dev",
        cluster: "az-eastus-1.cognitedata.com",
        workspace: "flows",
      },
      { isDevelopmentHost: true, developmentPort: "3001" }
    );
    expect(url).toContain(
      `https://acme.fusion.cognite.com/acme-dev/custom-apps/development/${appExternalId}/3001?`
    );
    const params = new URLSearchParams(url.split("?")[1]);
    expect(params.get("customAppInternalState")).toBe(
      JSON.stringify({ page: "blueprint", blueprintId: "bp-dev-1" })
    );
    expect(url).not.toContain("localhost");
  });

  it("generateBlueprintShareUrl links to the app's id in the link's project", () => {
    const link = (project: string) =>
      generateBlueprintShareUrl(
        "bp-1",
        { subdomain: "acme", project, cluster: "az-eastus-1.cognitedata.com" },
        { isDevelopmentHost: false }
      );
    installTestAppConfig({
      app: { name: "Plant app", externalId: "plant-app", description: "Plant app" },
    });
    expect(link("acme-plant")).toContain("/acme-plant/custom-apps/app/plant-app?");
    installTestAppConfig();
    expect(link("another-project")).toContain("/another-project/custom-apps/app/blueprint?");
  });

  describe("default link resolution from referrer, runtime project, and fallback org", () => {
    function withReferrer(referrer: string) {
      Object.defineProperty(document, "referrer", { value: referrer, configurable: true });
    }

    it("takes the org and cluster from the embedding Fusion page and project from runtimeProject", () => {
      setRuntimeProject("acme-prod");
      withReferrer(
        "https://globex.fusion.cognite.com/other-project/custom-apps?cluster=westeurope-1.cognitedata.com"
      );
      const url = generateDmsAssetFusionUrl("A-1", "inst", "sp", "v1", "Asset");
      expect(url).toContain("https://globex.fusion.cognite.com/acme-prod/");
      expect(url).toContain("cluster=westeurope-1.cognitedata.com");
    });

    it("falls back to fusion.fallbackOrganization from the config node when referrer has no org", () => {
      setRuntimeProject("acme-prod");
      installTestAppConfig({
        fusion: {
          hostSuffix: ".fusion.cognite.com",
          fallbackOrganization: "fallback-org",
          defaultBaseUrl: "https://api.cognitedata.com",
        },
      });
      const url = generateDmsAssetFusionUrl("A-1", "inst", "sp", "v1", "Asset");
      expect(url).toContain("https://fallback-org.fusion.cognite.com/acme-prod/");
      expect(url).not.toContain("cluster=");
    });

    it("links to plain Fusion, without a cluster, when both referrer and fallback org are empty", () => {
      setRuntimeProject("other-project");
      installTestAppConfig({
        fusion: {
          hostSuffix: ".fusion.cognite.com",
          fallbackOrganization: "",
          defaultBaseUrl: "https://api.cognitedata.com",
        },
      });
      const url = generateDmsAssetFusionUrl("A-1", "inst", "sp", "v1", "Asset");
      expect(url).toContain("https://fusion.cognite.com/other-project/");
      expect(url).not.toContain("cluster=");
    });
  });
});
