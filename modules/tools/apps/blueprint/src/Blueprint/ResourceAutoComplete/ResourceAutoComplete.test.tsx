import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { fireEvent } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ResourceAutoComplete } from "./ResourceAutoComplete";

const searchTimeSeries = vi.fn();
const searchAssets = vi.fn();
const retrieveTimeSeries = vi.fn();
const retrieveAssets = vi.fn();

// Collaborator is a static import with no injection seam; stubbed so test controls CDF search responses.
vi.mock("@/utils/cdf/cdm-helpers", () => ({
  searchTimeSeries: (...args: unknown[]) => searchTimeSeries(...args),
  searchAssets: (...args: unknown[]) => searchAssets(...args),
  retrieveTimeSeries: (...args: unknown[]) => retrieveTimeSeries(...args),
  retrieveAssets: (...args: unknown[]) => retrieveAssets(...args),
  cdmTimeSeriesToLegacy: (inst: { externalId: string; name?: string }) => ({
    externalId: inst.externalId,
    name: inst.name ?? inst.externalId,
    isString: false,
    metadata: {},
  }),
  cdmAssetToLegacy: (inst: { externalId: string; name?: string }) => ({
    externalId: inst.externalId,
    name: inst.name ?? inst.externalId,
    metadata: {},
  }),
}));

// Consumed via direct hook import; stubbed to provide mock SDK client without provider boilerplate.
vi.mock("@cognite/app-sdk/react", () => ({
  useCogniteSdk: () => createMockCogniteClient({ project: "p" }),
}));

// Consumed via a direct hook import; mocking it avoids building the full provider tree for this test.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({ config: getAppSettingsFromNode() }),
}));

describe("ResourceAutoComplete", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    searchTimeSeries.mockResolvedValue([]);
    searchAssets.mockResolvedValue([]);
    retrieveTimeSeries.mockResolvedValue([]);
    retrieveAssets.mockResolvedValue([]);
  });

  it("shows loading state in dropdown while searching", async () => {
    let resolveSearch!: (v: unknown[]) => void;
    searchAssets.mockImplementation(
      () =>
        new Promise((resolve) => {
          resolveSearch = resolve;
        })
    );

    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search assets"
        resourceType="ASSET"
        setSelectedResource={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    const input = screen.getByPlaceholderText("Search assets");
    await userEvent.type(input, "pump");
    expect(await screen.findByText("Loading...")).toBeInTheDocument();
    resolveSearch([]);
  });

  it("shows no results when search returns empty", async () => {
    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search assets"
        resourceType="ASSET"
        setSelectedResource={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    await userEvent.type(screen.getByPlaceholderText("Search assets"), "missing");
    expect(await screen.findByText("No results found")).toBeInTheDocument();
  });

  it("selects asset from dropdown and calls setSelectedResource", async () => {
    const setSelectedResource = vi.fn();
    searchAssets.mockResolvedValue([{ externalId: "asset-1", name: "Pump 101", space: "cdf_cdm" }]);

    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search assets"
        resourceType="ASSET"
        setSelectedResource={setSelectedResource}
      />,
      { mockClient: createMockCogniteClient() }
    );

    await userEvent.type(screen.getByPlaceholderText("Search assets"), "pump");
    await userEvent.click(await screen.findByText("Pump 101"));
    expect(setSelectedResource).toHaveBeenCalledWith(
      expect.objectContaining({ externalId: "asset-1", _dmsSpace: "cdf_cdm" })
    );
  });

  it("loads default timeseries value on mount", async () => {
    const setSelectedResource = vi.fn();
    retrieveTimeSeries.mockResolvedValue([
      { externalId: "ts-1", name: "Temperature", space: "cdf_cdm" },
    ]);

    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search TS"
        resourceType="TIMESERIES"
        defaultValue="ts-1"
        setSelectedResource={setSelectedResource}
      />,
      { mockClient: createMockCogniteClient() }
    );

    await vi.waitFor(() => {
      expect(setSelectedResource).toHaveBeenCalledWith(
        expect.objectContaining({ externalId: "ts-1" })
      );
    });
  });

  it("creates mock asset when defaultValue retrieval returns empty", async () => {
    const setSelectedResource = vi.fn();
    retrieveAssets.mockResolvedValue([]);

    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search assets"
        resourceType="ASSET"
        defaultValue="asset-missing"
        setSelectedResource={setSelectedResource}
      />,
      { mockClient: createMockCogniteClient() }
    );

    await vi.waitFor(() => {
      expect(setSelectedResource).toHaveBeenCalledWith(
        expect.objectContaining({ externalId: "asset-missing" })
      );
    });
  });

  it("searches and selects timeseries from dropdown", async () => {
    const setSelectedResource = vi.fn();
    searchTimeSeries.mockResolvedValue([
      { externalId: "ts-2", name: "Flow Rate", space: "cdf_cdm" },
    ]);

    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search TS"
        resourceType="TIMESERIES"
        setSelectedResource={setSelectedResource}
      />,
      { mockClient: createMockCogniteClient() }
    );

    await userEvent.type(screen.getByPlaceholderText("Search TS"), "flow");
    await userEvent.click(await screen.findByText("Flow Rate"));
    expect(setSelectedResource).toHaveBeenCalledWith(
      expect.objectContaining({ externalId: "ts-2", _dmsSpace: "cdf_cdm" })
    );
  });

  it("closes dropdown when clicking outside", async () => {
    searchAssets.mockResolvedValue([{ externalId: "a1", name: "Pump", space: "cdf_cdm" }]);
    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search assets"
        resourceType="ASSET"
        setSelectedResource={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    await userEvent.type(screen.getByPlaceholderText("Search assets"), "pump");
    expect(await screen.findByText("Pump")).toBeInTheDocument();

    fireEvent.mouseDown(document.body);
    await vi.waitFor(() => {
      expect(screen.queryByText("Pump")).not.toBeInTheDocument();
    });
  });

  it("creates mock timeseries when defaultValue retrieval returns empty", async () => {
    const setSelectedResource = vi.fn();
    retrieveTimeSeries.mockResolvedValue([]);

    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search TS"
        resourceType="TIMESERIES"
        defaultValue="ts-missing"
        setSelectedResource={setSelectedResource}
      />,
      { mockClient: createMockCogniteClient() }
    );

    await vi.waitFor(() => {
      expect(setSelectedResource).toHaveBeenCalledWith(
        expect.objectContaining({ externalId: "ts-missing" })
      );
    });
  });

  it("clears options when search input is emptied", async () => {
    searchAssets.mockResolvedValue([{ externalId: "a1", name: "Pump", space: "cdf_cdm" }]);
    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search assets"
        resourceType="ASSET"
        setSelectedResource={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    const input = screen.getByPlaceholderText("Search assets");
    await userEvent.type(input, "pump");
    expect(await screen.findByText("Pump")).toBeInTheDocument();
    await userEvent.clear(input);
    await vi.waitFor(() => {
      expect(screen.queryByText("Pump")).not.toBeInTheDocument();
    });
  });

  it("reopens dropdown on focus when options are prefilled", async () => {
    retrieveAssets.mockResolvedValue([{ externalId: "a1", name: "Pump", space: "cdf_cdm" }]);
    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search assets"
        resourceType="ASSET"
        defaultValue="a1"
        setSelectedResource={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    const input = await screen.findByDisplayValue("Pump");
    await userEvent.click(input);
    expect(await screen.findByText("Pump")).toBeInTheDocument();
  });

  it("handles search error gracefully", async () => {
    searchAssets.mockRejectedValue(new Error("search failed"));
    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search assets"
        resourceType="ASSET"
        setSelectedResource={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

    await userEvent.type(screen.getByPlaceholderText("Search assets"), "pump");
    await vi.waitFor(() => {
      expect(screen.queryByText("Loading...")).not.toBeInTheDocument();
    });
  });

  it("does not search when input is only whitespace", async () => {
    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search assets"
        resourceType="ASSET"
        setSelectedResource={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    await userEvent.type(screen.getByPlaceholderText("Search assets"), "   ");
    expect(searchAssets).not.toHaveBeenCalled();
  });

  it("shows externalId label when search result has no name", async () => {
    searchAssets.mockResolvedValue([{ externalId: "a-no-name", space: "cdf_cdm" }]);
    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search assets"
        resourceType="ASSET"
        setSelectedResource={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    await userEvent.type(screen.getByPlaceholderText("Search assets"), "anon");
    expect(await screen.findByText("a-no-name")).toBeInTheDocument();
  });

  it("warns and still selects when DMS space is missing on option", async () => {
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
    searchAssets.mockResolvedValue([{ externalId: "a1", name: "Pump", space: undefined }]);
    const setSelectedResource = vi.fn();
    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search assets"
        resourceType="ASSET"
        setSelectedResource={setSelectedResource}
      />,
      { mockClient: createMockCogniteClient() }
    );
    await userEvent.type(screen.getByPlaceholderText("Search assets"), "pump");
    await userEvent.click(await screen.findByText("Pump"));
    expect(setSelectedResource).toHaveBeenCalledWith(expect.objectContaining({ externalId: "a1" }));
    warnSpy.mockRestore();
  });

  it("handles defaultValue asset retrieve errors without mock fallback", async () => {
    retrieveAssets.mockRejectedValue(new Error("retrieve failed"));
    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search assets"
        resourceType="ASSET"
        defaultValue="asset-err"
        setSelectedResource={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    await vi.waitFor(() => {
      expect(retrieveAssets).toHaveBeenCalled();
    });
  });

  it("searches timeseries with unnamed fallback label", async () => {
    searchTimeSeries.mockResolvedValue([{ externalId: "ts-anon", space: "cdf_cdm" }]);
    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search TS"
        resourceType="TIMESERIES"
        setSelectedResource={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    await userEvent.type(screen.getByPlaceholderText("Search TS"), "flow");
    expect(await screen.findByText("ts-anon")).toBeInTheDocument();
  });

  it("clears options when search throws for the active query", async () => {
    searchAssets.mockRejectedValueOnce(new Error("search failed"));
    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search assets"
        resourceType="ASSET"
        setSelectedResource={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    await userEvent.type(screen.getByPlaceholderText("Search assets"), "pump");
    await vi.waitFor(() => {
      expect(searchAssets).toHaveBeenCalled();
    });
    expect(screen.queryByRole("option")).not.toBeInTheDocument();
  });

  it("updates dropdown position on scroll when menu is open", async () => {
    searchAssets.mockResolvedValue([{ externalId: "a1", name: "Pump", space: "cdf_cdm" }]);
    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search assets"
        resourceType="ASSET"
        setSelectedResource={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    await userEvent.type(screen.getByPlaceholderText("Search assets"), "pump");
    expect(await screen.findByText("Pump")).toBeInTheDocument();
    fireEvent.scroll(window);
    expect(screen.getByText("Pump")).toBeInTheDocument();
  });

  describe("matches", () => {
    const typeAndWait = async (placeholder: string, input: string) => {
      await userEvent.type(screen.getByPlaceholderText(placeholder), input);
    };

    it("lists one match per space and external id, with the id and description underneath", async () => {
      searchAssets.mockResolvedValue([
        { externalId: "E-401A", name: "E-401A", space: "sp1", description: "Feed cooler" },
        { externalId: "E-401A", name: "E-401A", space: "sp1", description: "Feed cooler" },
        { externalId: "E-401A-b", name: "E-401A", space: "sp1", parent: { externalId: "U-7" } },
        { externalId: "E-401A", name: "E-401A", space: "sp2" },
      ]);
      renderWithProviders(
        <ResourceAutoComplete
          placeholder="Search assets"
          resourceType="ASSET"
          setSelectedResource={vi.fn()}
        />,
        { mockClient: createMockCogniteClient() }
      );
      await typeAndWait("Search assets", "E-401");
      expect(await screen.findAllByText("E-401A")).toHaveLength(3);
      expect(screen.getByText("Feed cooler")).toBeInTheDocument();
      expect(screen.getByText("E-401A-b · Parent: U-7")).toBeInTheDocument();
    });

    it("marks what the sheet and the blueprint already use, used matches first", async () => {
      searchAssets.mockResolvedValue([
        { externalId: "on-sheet", name: "A on sheet", space: "sp" },
        { externalId: "elsewhere", name: "B elsewhere", space: "sp" },
        { externalId: "unused", name: "C unused", space: "sp" },
      ]);
      renderWithProviders(
        <ResourceAutoComplete
          placeholder="Search assets"
          resourceType="ASSET"
          usage={{
            onSheet: new Set(["sp:on-sheet"]),
            onBlueprint: new Set(["sp:on-sheet", "sp:elsewhere"]),
          }}
          setSelectedResource={vi.fn()}
        />,
        { mockClient: createMockCogniteClient() }
      );
      await typeAndWait("Search assets", "a");
      await screen.findByText("C unused");
      const titles = ["A on sheet", "B elsewhere", "C unused"].map((t) => screen.getByText(t));
      const order = titles
        .map((el) => el.closest("[data-resource-autocomplete='menu'] > div") as HTMLElement)
        .map((row) => row.textContent);
      expect(order[2]).not.toContain("On ");
      expect(order[1]).toContain("On blueprint");
      expect(order[0]).toContain("On this sheet");
      const rows = [...document.querySelectorAll("[data-resource-autocomplete='menu'] > div")];
      expect(rows.map((r) => r.textContent?.slice(0, 1))).toEqual(["A", "B", "C"]);
    });

    it("works for time series too", async () => {
      searchTimeSeries.mockResolvedValue([
        { externalId: "ts-a", name: "Flow", space: "sp", description: "Inlet flow", unit: "m3/h" },
        { externalId: "ts-b", name: "Pressure", space: "sp" },
      ]);
      renderWithProviders(
        <ResourceAutoComplete
          placeholder="Search TS"
          resourceType="TIMESERIES"
          usage={{ onSheet: new Set(), onBlueprint: new Set(["sp:ts-a"]) }}
          setSelectedResource={vi.fn()}
        />,
        { mockClient: createMockCogniteClient() }
      );
      await typeAndWait("Search TS", "f");
      expect(await screen.findByText("ts-a · Inlet flow")).toBeInTheDocument();
      const rows = [...document.querySelectorAll("[data-resource-autocomplete='menu'] > div")];
      expect(rows.map((r) => r.textContent?.slice(0, 1))).toEqual(["F", "P"]);
      expect(rows[0].textContent).toContain("On blueprint");
    });
  });

  it("centers the magnifier vertically inside the input", () => {
    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search"
        resourceType="ASSET"
        setSelectedResource={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    const rules = [...document.querySelectorAll("style")].map((el) => el.textContent).join("\n");
    expect(rules).toMatch(/translateY\(-50%\)/);
    expect(rules).toMatch(/top:\s*50%/);
    expect(rules).not.toMatch(/top:\s*33px/);
  });
});
