/**
 * REGRESSION: one linked rectangle was filled when selected and one wasn't.
 *
 * LOCK: a rectangle linked to an asset and one linked to a time series both fill when selected
 * (magenta for the asset, navy for the time series, see linked-text-selection-wash.test.ts) and
 * look the same when deselected, whichever way they were linked (the Inspector's link path, which
 * re-selects the shape). The wash is never the fill a rule tint restores, and never the fill a
 * save writes.
 */
import { Inspector } from "@/Blueprint/Inspector/Inspector";
import {
  BlueprintContext,
  blueprintContextDefaultValue,
} from "@/Blueprint/providers/BlueprintContextProvider";
import type { ServiceContextType } from "@/Blueprint/providers/ServiceProvider";
import { activeBlueprintAtom } from "@/Blueprint/state";
import {
  ANNOTATION_DEFAULT_FILL,
  ANNOTATION_HOVER_FILL,
  setDiagramAnnotationSelection,
} from "@/Blueprint/utils/annotation-canvas";
import { TIME_SERIES_HOVER_FILL } from "@/Blueprint/utils/annotation-targets";
import { paintTsShapeUnderRuleTint } from "@/Blueprint/utils/canvas-rule-apply";
import { CogniteOrnate } from "@/ornate";
import { Rect } from "@/ornate/shapes";
import type { OrnateShapeConfig } from "@/ornate/shapes";
import { selectedShapesAtom } from "@/ornate/state";
import { mountOrnateContainer } from "@/test-utils/konva-mock";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import type { Asset, Timeseries } from "@cognite/sdk";
import { act } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type Konva from "konva";
import type { Node } from "konva/lib/Node";
import { useEffect } from "react";
import { RecoilRoot, useSetRecoilState } from "recoil";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// No view properties, and a plain stand-in for the resource search, so linking needs no CDF.
vi.mock("@/Blueprint/hooks/useQuery/useViewPropertiesQuery", () => ({
  useViewPropertiesQuery: () => ({ data: [], isLoading: false }),
}));

vi.mock("@/Blueprint/ResourceAutoComplete", () => ({
  ResourceAutoComplete: ({
    resourceType,
    setSelectedResource,
  }: {
    resourceType: "ASSET" | "TIMESERIES";
    setSelectedResource: (resource: Asset | Timeseries) => void;
  }) => (
    <button
      type="button"
      onClick={() =>
        setSelectedResource(
          resourceType === "ASSET"
            ? ({ externalId: "pump-1", name: "Pump 1", id: 1 } as Asset)
            : ({ externalId: "ts-1", name: "Flow", unit: "m3/h" } as Timeseries)
        )
      }
    >
      Pick {resourceType}
    </button>
  ),
}));

const SAVED_FILL = "rgba(247, 196, 49, 0.5)";

const drawnRect = (id: string, x: number) =>
  new Rect({
    id,
    x,
    y: 10,
    width: 40,
    height: 20,
    fill: SAVED_FILL,
    stroke: "black",
    strokeWidth: 8,
    userGenerated: true,
    name: "drawing",
  });

/** What the page does: mirror the stage selection into the atom and apply the wash. */
function SelectionBridge({ ornate }: { ornate: CogniteOrnate }) {
  const setSelected = useSetRecoilState(selectedShapesAtom);
  useEffect(() => {
    const { transformer, stage } = ornate;
    const sync = () => {
      setDiagramAnnotationSelection(stage, transformer.nodes());
      setSelected(transformer.nodes());
    };
    transformer.on("nodes-update", sync);
    return () => {
      transformer.off("nodes-update", sync);
    };
  }, [ornate, setSelected]);
  return null;
}

describe("selection fill of linked rectangles", () => {
  let ornate: CogniteOrnate;
  let first: Konva.Node;
  let second: Konva.Node;

  const fillOf = (node: Konva.Node) => node.getAttr("fill");
  const select = (...nodes: Konva.Node[]) =>
    act(() => ornate.transformer.setSelectedNodes(nodes as Node<OrnateShapeConfig>[]));
  const linkThroughInspector = async (node: Konva.Node, kind: "asset" | "timeseries") => {
    select(node);
    await userEvent.click(
      await screen.findByRole("button", {
        name: kind === "asset" ? /^(Link|Switch) to asset/ : /^(Link|Switch) to time series/,
      })
    );
    await userEvent.click(
      await screen.findByRole("button", {
        name: kind === "asset" ? "Pick ASSET" : "Pick TIMESERIES",
      })
    );
  };

  beforeEach(() => {
    mountOrnateContainer("linked-selection-fill");
    ornate = new CogniteOrnate({ container: "#linked-selection-fill" });
    ornate.history.rebase();
    const a = drawnRect("rect-a", 0);
    const b = drawnRect("rect-b", 100);
    ornate.addShape([a, b]);
    first = a.shape;
    second = b.shape;
    renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => {
          set(activeBlueprintAtom, {
            externalId: "bp-1",
            name: "BP",
            createdBy: { role: "editor" },
            lastOpened: Date.now(),
            nonPDFFiles: [],
            ornateShapes: [],
            timeSeriesTags: [],
            ruleGroups: [],
            shapeRuleGroups: {},
          });
        }}
      >
        <BlueprintContext.Provider
          value={{ ...blueprintContextDefaultValue, ornateViewer: { current: ornate } }}
        >
          <SelectionBridge ornate={ornate} />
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
  });

  afterEach(() => {
    ornate.destroy();
    document.body.innerHTML = "";
  });

  it("an asset rectangle and a time series rectangle both fill when selected, in their own colour", async () => {
    await linkThroughInspector(first, "asset");
    await linkThroughInspector(second, "timeseries");

    select(first);
    expect(fillOf(first)).toBe(ANNOTATION_HOVER_FILL);
    select(second);
    expect(fillOf(second)).toBe(TIME_SERIES_HOVER_FILL);
    expect(fillOf(first)).toBe(ANNOTATION_DEFAULT_FILL);
    select(first, second);
    expect(fillOf(first)).toBe(ANNOTATION_HOVER_FILL);
    expect(fillOf(second)).toBe(TIME_SERIES_HOVER_FILL);
    select();
    expect(fillOf(first)).toBe(ANNOTATION_DEFAULT_FILL);
    expect(fillOf(second)).toBe(ANNOTATION_DEFAULT_FILL);
  });

  it("linking a selected rectangle shows the wash at once, for either kind", async () => {
    await linkThroughInspector(first, "asset");
    expect(fillOf(first)).toBe(ANNOTATION_HOVER_FILL);
    await linkThroughInspector(second, "timeseries");
    expect(fillOf(second)).toBe(TIME_SERIES_HOVER_FILL);
  });

  it("switching a selected rectangle between asset and time series swaps the wash colour", async () => {
    await linkThroughInspector(first, "asset");
    expect(fillOf(first)).toBe(ANNOTATION_HOVER_FILL);
    await linkThroughInspector(first, "timeseries");
    expect(fillOf(first)).toBe(TIME_SERIES_HOVER_FILL);
    await linkThroughInspector(first, "asset");
    expect(fillOf(first)).toBe(ANNOTATION_HOVER_FILL);
  });

  it("never saves the wash, nor restores it after a rule tint", async () => {
    await linkThroughInspector(second, "timeseries");
    expect(fillOf(second)).toBe(TIME_SERIES_HOVER_FILL);

    paintTsShapeUnderRuleTint(second, true);
    expect(second.attrs._originalAttrs.fill).toBe(ANNOTATION_DEFAULT_FILL);
    paintTsShapeUnderRuleTint(second, false);
    select();
    expect(fillOf(second)).toBe(ANNOTATION_DEFAULT_FILL);

    select(second);
    const saved = ornate.exportNodes([second]);
    expect(JSON.stringify(saved)).not.toContain(ANNOTATION_HOVER_FILL);
    expect(JSON.stringify(saved)).not.toContain(TIME_SERIES_HOVER_FILL);
    expect(JSON.stringify(saved)).toContain(SAVED_FILL);
  });
});
