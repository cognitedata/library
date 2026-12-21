import {
  BlueprintContext,
  blueprintContextDefaultValue,
} from "@/Blueprint/providers/BlueprintContextProvider";
import type { ServiceContextType } from "@/Blueprint/providers/ServiceProvider";
import { activeBlueprintAtom } from "@/Blueprint/state";
import { selectedShapesAtom } from "@/ornate/state";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import Konva from "konva";
import { RecoilRoot } from "recoil";
import { describe, expect, it, vi } from "vitest";
import { Inspector } from "./Inspector";

vi.mock("@/Blueprint/hooks/useQuery/useRelationPropertiesQuery", () => ({
  useRelationPropertiesQuery: () => ({
    data: [{ identifier: "name", dmDisplayName: "Name", category: "scalar" }],
    isLoading: false,
    isError: false,
  }),
}));
vi.mock("@/Blueprint/hooks/useCardFieldPreferences", () => ({
  useCardFieldPreferences: () => ({
    visibleFields: [],
    toggleField: vi.fn(),
    isToggleBlocked: vi.fn(),
    showPicker: false,
    setShowPicker: vi.fn(),
  }),
}));
vi.mock("@/Blueprint/utils/getShapeFileOverlap", () => ({ getShapeFileOverlap: () => null }));

describe("Inspector", () => {
  it("renders empty state when no shapes are selected and shows selected shape info when selected", () => {
    const mockService = {
      getAccessRights: () => "WRITE",
    } as unknown as ServiceContextType["blueprintService"];
    const { container, unmount } = renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => {
          set(activeBlueprintAtom, makeBlueprintDefinition());
          set(selectedShapesAtom, []);
        }}
      >
        <BlueprintContext.Provider value={blueprintContextDefaultValue}>
          <Inspector onShapeClicked={vi.fn()} />
        </BlueprintContext.Provider>
      </RecoilRoot>,
      { mockClient: createMockCogniteClient(), blueprintService: mockService }
    );
    expect(container.firstChild).toBeNull();
    unmount();

    const rect = new Konva.Rect({
      id: "s1",
      type: "RECT",
      name: "drawing",
      coreAssetExternalId: "a1",
      coreAssetName: "Pump 1",
    });
    renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => {
          set(activeBlueprintAtom, makeBlueprintDefinition());
          set(selectedShapesAtom, [rect]);
        }}
      >
        <BlueprintContext.Provider value={blueprintContextDefaultValue}>
          <Inspector onShapeClicked={vi.fn()} />
        </BlueprintContext.Provider>
      </RecoilRoot>,
      { mockClient: createMockCogniteClient(), blueprintService: mockService }
    );
    expect(screen.getAllByText("Pump 1").length).toBeGreaterThanOrEqual(1);
  });
});
