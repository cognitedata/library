/**
 * REGRESSION: with many rule groups on a shape the user could not unlink its asset or time series.
 *
 * "Unlink" lived in an "Options" section at the very bottom of the Inspector, after the whole rule
 * list. The Data tab does not scroll while the Inspector shows and the Inspector did not scroll
 * itself, so a long rule list pushed Unlink (and the last rules) out of reach.
 *
 * LOCK: linking and unlinking live together in a Link section above the rules, and the Inspector
 * scrolls on its own so every rule stays reachable.
 */

import { Inspector } from "@/Blueprint/Inspector/Inspector";
import {
  BlueprintContext,
  blueprintContextDefaultValue,
} from "@/Blueprint/providers/BlueprintContextProvider";
import type { ServiceContextType } from "@/Blueprint/providers/ServiceProvider";
import { activeBlueprintAtom } from "@/Blueprint/state";
import type { RuleGroup } from "@/Blueprint/typings";
import type { CogniteOrnate } from "@/ornate";
import { selectedShapesAtom } from "@/ornate/state";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import Konva from "konva";
import type { MutableRefObject } from "react";
import { RecoilRoot } from "recoil";
import { describe, expect, it, vi } from "vitest";

// Card data hooks stubbed so the card renders without CDF.
vi.mock("@/Blueprint/hooks/useCardFieldPreferences", () => ({
  useCardFieldPreferences: () => ({
    visibleFields: [],
    toggleField: vi.fn(),
    showPicker: false,
    setShowPicker: vi.fn(),
  }),
}));

vi.mock("@/Blueprint/hooks/useQuery/useViewPropertiesQuery", () => ({
  useViewPropertiesQuery: () => ({ data: [], isLoading: false }),
}));

vi.mock("@/Blueprint/utils/getShapeFileOverlap", () => ({
  getShapeFileOverlap: () => null,
}));

const RULE_GROUP_COUNT = 30;

const ruleGroups = Array.from({ length: RULE_GROUP_COUNT }, (_, i) => ({
  id: `rg-${i}`,
  name: `Rule group ${i + 1}`,
  tags: ["ts-101"],
  rules: [{ id: `rule-${i}`, propertyBinding: [{ extractor: "CURRENT_VALUE" }] }],
  enabled: true,
})) as unknown as RuleGroup[];

function renderLinkedShape() {
  const node = new Konva.Rect({
    id: "linked-1",
    type: "RECT",
    coreTimeseriesExternalId: "ts-101",
    coreTimeseriesName: "Flow 101",
  });
  const ornateViewer = {
    current: {
      export: () => [],
      emitSaveEvent: vi.fn(),
      history: { commit: vi.fn(), refreshMeta: vi.fn() },
      transformer: { setSelectedNodes: vi.fn(), on: vi.fn(), off: vi.fn() },
      stage: { on: vi.fn(), off: vi.fn(), findOne: vi.fn() },
      layers: { main: { children: [], getChildren: () => [], find: () => [] } },
    } as unknown as CogniteOrnate,
  } as MutableRefObject<CogniteOrnate | undefined>;
  renderWithProviders(
    <RecoilRoot
      initializeState={({ set }) => {
        set(selectedShapesAtom, [node]);
        set(activeBlueprintAtom, {
          externalId: "bp-1",
          name: "BP",
          createdBy: { role: "editor" },
          lastOpened: Date.now(),
          nonPDFFiles: [],
          ornateShapes: [],
          timeSeriesTags: [],
          ruleGroups,
          shapeRuleGroups: { "linked-1": ruleGroups.map((group) => group.id) },
        });
      }}
    >
      <BlueprintContext.Provider value={{ ...blueprintContextDefaultValue, ornateViewer }}>
        <Inspector onShapeClicked={vi.fn()} />
      </BlueprintContext.Provider>
    </RecoilRoot>,
    {
      mockClient: createMockCogniteClient({ project: "p" }),
      user: { email: "editor@test.com", role: "editor" },
      blueprintService: {
        getAccessRights: () => "WRITE",
      } as unknown as ServiceContextType["blueprintService"],
    }
  );
  return { node };
}

describe("unlinking with many rule groups", () => {
  it("offers Unlink above the rule list, not after it", () => {
    renderLinkedShape();

    expect(screen.getByText(`Rule group ${RULE_GROUP_COUNT}`)).toBeInTheDocument();
    const unlink = screen.getByRole("button", { name: "Unlink" });
    const rules = screen.getByText("Rules");
    expect(unlink.compareDocumentPosition(rules) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(screen.queryByText("Options")).not.toBeInTheDocument();
  });

  it("scrolls the Inspector itself so the last rule stays reachable", () => {
    renderLinkedShape();

    const root = screen.getByRole("button", { name: "Back to navigation" }).parentElement;
    expect(root).toHaveClass("min-h-0", "flex-1", "overflow-y-auto");
    expect(root).not.toHaveClass("shrink-0");
  });

  it("unlinks from the top of a long Inspector", async () => {
    const { node } = renderLinkedShape();
    const { default: userEvent } = await import("@testing-library/user-event");

    await userEvent.click(screen.getByRole("button", { name: "Unlink" }));

    expect(node.attrs.coreTimeseriesExternalId).toBeUndefined();
  });
});
