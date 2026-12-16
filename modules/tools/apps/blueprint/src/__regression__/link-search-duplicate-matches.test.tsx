import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { ResourceAutoComplete } from "@/Blueprint/ResourceAutoComplete/ResourceAutoComplete";

const searchAssets = vi.fn();
const retrieveAssets = vi.fn();

// Collaborator is a static import with no injection seam; stubbed so the test controls the search response.
vi.mock("@/utils/cdf/cdm-helpers", () => ({
  searchAssets: (...args: unknown[]) => searchAssets(...args),
  searchTimeSeries: vi.fn(async () => []),
  retrieveAssets: (...args: unknown[]) => retrieveAssets(...args),
  retrieveTimeSeries: vi.fn(async () => []),
  cdmTimeSeriesToLegacy: (inst: { externalId: string; name?: string }) => inst,
  cdmAssetToLegacy: (inst: { externalId: string; name?: string }) => ({
    externalId: inst.externalId,
    name: inst.name ?? inst.externalId,
    metadata: {},
  }),
}));

// Consumed via direct hook import; stubbed to provide a mock SDK client without provider boilerplate.
vi.mock("@cognite/app-sdk/react", () => ({
  useCogniteSdk: () => createMockCogniteClient({ project: "p" }),
}));

// Consumed via a direct hook import; mocking it avoids building the provider tree.
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({ config: getAppSettingsFromNode() }),
}));

/**
 * Regression: the asset link search listed "E-401A" four times with nothing to tell them apart.
 * A match now appears once per space and external id, and shows its external id and description.
 */
describe("link search duplicate matches", () => {
  it("shows a repeated match once and tells same-named matches apart", async () => {
    searchAssets.mockResolvedValue([
      { externalId: "E-401A", name: "E-401A", space: "sp", description: "Feed cooler" },
      { externalId: "E-401A", name: "E-401A", space: "sp", description: "Feed cooler" },
      { externalId: "UNIT1-E-401A", name: "E-401A", space: "sp", description: "Bottoms cooler" },
    ]);
    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search"
        resourceType="ASSET"
        setSelectedResource={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );
    await userEvent.type(screen.getByPlaceholderText("Search"), "E-401A");
    expect(await screen.findAllByText("E-401A")).toHaveLength(2);
    expect(screen.getByText("Feed cooler")).toBeInTheDocument();
    expect(screen.getByText("UNIT1-E-401A · Bottoms cooler")).toBeInTheDocument();
  });
});

/**
 * Regression: the link search listed unused assets first, capped at 20 before any usage sort, so
 * assets already on the blueprint were buried or missing. Used ones now come first (this sheet,
 * then blueprint or tagged), best match first inside each group, and used assets outside the
 * top hits are merged in by id.
 */
describe("link search order", () => {
  const renderSearch = (usage?: { onSheet: string[]; onBlueprint: string[] }) =>
    renderWithProviders(
      <ResourceAutoComplete
        placeholder="Search"
        resourceType="ASSET"
        usage={
          usage
            ? { onSheet: new Set(usage.onSheet), onBlueprint: new Set(usage.onBlueprint) }
            : undefined
        }
        setSelectedResource={vi.fn()}
      />,
      { mockClient: createMockCogniteClient() }
    );

  const rowTitles = () =>
    [...document.querySelectorAll("[data-resource-autocomplete='menu'] > div")].map(
      (row) => row.firstElementChild?.firstElementChild?.textContent
    );

  beforeEach(() => {
    searchAssets.mockReset();
    retrieveAssets.mockReset();
    retrieveAssets.mockResolvedValue([]);
  });

  it("lists this sheet, then blueprint, then the rest, best match first in each", async () => {
    searchAssets.mockResolvedValue([
      { externalId: "r-contains", name: "Big pump", space: "sp" },
      { externalId: "r-exact", name: "pump", space: "sp" },
      { externalId: "b-starts", name: "Pump B", space: "sp" },
      { externalId: "b-exact", name: "PUMP", space: "sp2" },
      { externalId: "s-contains", name: "Old pump", space: "sp" },
    ]);
    renderSearch({
      onSheet: ["sp:s-contains"],
      onBlueprint: ["sp:s-contains", "sp:b-starts", "sp2:b-exact"],
    });
    await userEvent.type(screen.getByPlaceholderText("Search"), "pump");
    await waitFor(() =>
      expect(rowTitles()).toEqual(["Old pump", "PUMP", "Pump B", "pump", "Big pump"])
    );
  });

  it("merges in used assets that matched but were outside the top hits", async () => {
    searchAssets.mockResolvedValue([{ externalId: "x1", name: "Pump X", space: "sp" }]);
    retrieveAssets.mockResolvedValue([
      { externalId: "deep", name: "Pump deep", space: "sp" },
      { externalId: "other", name: "Valve", space: "sp" },
    ]);
    renderSearch({ onSheet: [], onBlueprint: ["sp:deep", "sp:other"] });
    await userEvent.type(screen.getByPlaceholderText("Search"), "pump");
    await waitFor(() => expect(rowTitles()).toEqual(["Pump deep", "Pump X"]));
    expect(retrieveAssets.mock.calls[0][1]).toEqual(["deep", "other"]);
    expect(retrieveAssets.mock.calls[0][2]).toBe("sp");
  });

  it("loses nothing: same name, same id in two spaces, and case variants all stay", async () => {
    searchAssets.mockResolvedValue([
      { externalId: "a", name: "Pump", space: "sp" },
      { externalId: "b", name: "Pump", space: "sp" },
      { externalId: "a", name: "Pump", space: "other" },
      { externalId: "A", name: "Pump", space: "sp" },
      { externalId: "a", name: "Pump", space: "sp", description: "dup with detail" },
    ]);
    renderSearch({ onSheet: [], onBlueprint: [] });
    await userEvent.type(screen.getByPlaceholderText("Search"), "pump");
    await waitFor(() => expect(rowTitles()).toHaveLength(4));
    expect(screen.getByText("a · dup with detail")).toBeInTheDocument();
  });
});
