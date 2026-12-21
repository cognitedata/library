import {
  BlueprintContext,
  blueprintContextDefaultValue,
} from "@/Blueprint/providers/BlueprintContextProvider";
import { activeBlueprintAtom } from "@/Blueprint/state";
import type { CogniteOrnate } from "@/ornate";
import { makeBlueprintDefinition, makeCanvasShape } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import type { MutableRefObject } from "react";
import { RecoilRoot } from "recoil";
import { describe, expect, it, vi } from "vitest";
import { SearchNavigator } from "./SearchNavigator";

vi.mock("@/Blueprint/hooks/useQuery/useSearchQuery", () => ({
  useSearchQuery: () => ({
    data: {
      files: [],
      assets: [{ externalId: "asset-on-canvas", id: 1, name: "Canvas Asset" }],
      timeseries: [],
    },
    isLoading: false,
  }),
}));

describe("SearchNavigator", () => {
  it("renders matching assets from search results", () => {
    const shapes = [
      makeCanvasShape({
        attrs: {
          id: "asset-shape-1",
          type: "RECT",
          coreAssetExternalId: "asset-on-canvas",
          coreAssetName: "Canvas Asset",
        },
      }),
    ];
    const ornateViewer = {
      current: { export: () => shapes } as unknown as CogniteOrnate,
    } as MutableRefObject<CogniteOrnate | undefined>;

    renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) =>
          set(activeBlueprintAtom, makeBlueprintDefinition({ ornateShapes: shapes }))
        }
      >
        <BlueprintContext.Provider value={{ ...blueprintContextDefaultValue, ornateViewer }}>
          <SearchNavigator
            searchString="Canvas"
            onAddFile={vi.fn()}
            canAddDocuments
            onShapeClicked={vi.fn()}
            onExistingFileClicked={vi.fn()}
          />
        </BlueprintContext.Provider>
      </RecoilRoot>,
      { mockClient: createMockCogniteClient() }
    );
    expect(screen.getByText("Canvas Asset")).toBeInTheDocument();
  });
});
