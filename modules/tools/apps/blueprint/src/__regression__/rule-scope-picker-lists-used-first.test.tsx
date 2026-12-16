import { RuleGroupScopeEditor } from "@/Blueprint/components/RuleGroupScopeEditor/RuleGroupScopeEditor";
import type { RuleGroupScopeDraft } from "@/Blueprint/components/RuleGroupScopeEditor/scope-draft";
import { useScopeCanvas } from "@/Blueprint/components/RuleGroupScopeEditor/useScopeCanvas";
import { getAppSettingsFromNode } from "@/Blueprint/service/app-settings.service";
import type { RuleGroup } from "@/Blueprint/typings";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

const searchTimeSeries = vi.fn();
const usedChip = {
  attrs: { id: "chip-1", coreTimeseriesExternalId: "used-ts", coreTimeseriesSpace: "sp" },
  id: () => "chip-1",
};
const viewer = {
  current: {
    layers: {
      main: {
        find: (predicate: (node: typeof usedChip) => boolean) => [usedChip].filter(predicate),
      },
    },
    transformer: { nodes: () => [], setSelectedNodes: vi.fn() },
  },
};

// The picker's CDF searches, SDK, config and canvas context, stubbed; searchTimeSeries is the one under test.
vi.mock("@/utils/cdf/cdm-helpers", () => ({
  searchAssets: vi.fn(async () => []),
  searchTimeSeries: (...args: unknown[]) => searchTimeSeries(...args),
  retrieveAssets: vi.fn(async () => []),
  retrieveTimeSeries: vi.fn(async () => []),
  cdmTimeSeriesToLegacy: (inst: { externalId: string; name?: string }) => inst,
  cdmAssetToLegacy: (inst: { externalId: string; name?: string }) => inst,
}));
vi.mock("@cognite/app-sdk/react", () => ({
  useCogniteSdk: () => createMockCogniteClient({ project: "p" }),
}));
vi.mock("@/contexts/AppConfigContext", () => ({
  useAppConfig: () => ({ config: getAppSettingsFromNode() }),
}));
vi.mock("@/Blueprint/providers/BlueprintContextProvider", () => ({
  useBlueprintContext: () => ({ ornateViewer: viewer }),
}));

const group = {
  id: "g",
  name: "Flow",
  rules: [
    {
      id: "r",
      type: "single",
      expression: "latest_value > 1",
      output: { fill: "red" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteTimeSeries",
          version: "v1",
          property: "latest_value",
          extractor: "CURRENT_VALUE",
        },
      ],
    },
  ],
} as RuleGroup;
const kinds = new Map([["cdf_cdm:CogniteTimeSeries/v1", "timeseries" as const]]);
const draft: RuleGroupScopeDraft = { mode: "specific", resources: [], unlinkedShapeKeys: [] };

function Editor() {
  const canvas = useScopeCanvas();
  return (
    <RuleGroupScopeEditor
      group={group}
      draft={draft}
      onChange={vi.fn()}
      kinds={kinds}
      canvas={canvas}
    />
  );
}

/**
 * Regression: the rule editor's time series picker got no usage, so series already on the
 * blueprint were not listed first. The group's "Applies to" search, which replaced it, orders like
 * the Inspector's link picker.
 */
describe("rule group scope search lists blueprint-used series first", () => {
  beforeEach(() => {
    searchTimeSeries.mockReset();
  });

  it("puts the series a shape is linked to above better matches", async () => {
    searchTimeSeries.mockResolvedValue([
      { externalId: "exact", name: "temp", space: "sp" },
      { externalId: "used-ts", name: "Old temp sensor", space: "sp" },
    ]);
    renderWithProviders(<Editor />, { mockClient: createMockCogniteClient() });
    await userEvent.type(screen.getByPlaceholderText("Search time series to add"), "temp");
    const rowTitles = () =>
      [...document.querySelectorAll("[data-resource-autocomplete='menu'] > div")].map(
        (row) => row.firstElementChild?.firstElementChild?.textContent
      );
    await waitFor(() => expect(rowTitles()).toEqual(["Old temp sensor", "temp"]));
  });
});
