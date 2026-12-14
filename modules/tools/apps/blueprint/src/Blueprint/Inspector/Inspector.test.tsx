import {
  BlueprintContext,
  blueprintContextDefaultValue,
} from "@/Blueprint/providers/BlueprintContextProvider";
import type { ServiceContextType } from "@/Blueprint/providers/ServiceProvider";
import { activeBlueprintAtom } from "@/Blueprint/state";
import type { BlueprintDefinition } from "@/Blueprint/typings";
import {
  ANNOTATION_DEFAULT_STROKE,
  TIME_SERIES_CHIP_COLOR,
} from "@/Blueprint/utils/annotation-targets";
import { createBlueprintHistoryAdapter } from "@/Blueprint/utils/canvas-history-adapter";
import type { CogniteOrnate } from "@/ornate";
import { LOCKED_REASON } from "@/ornate/lock/frozen";
import { isTypingTarget } from "@/ornate/shortcuts/registry";
import { selectedShapesAtom } from "@/ornate/state";
import { makeCanvasShape, makeRule } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import type { Asset, Timeseries } from "@cognite/sdk";
import userEvent from "@testing-library/user-event";
import Konva from "konva";
import type { Node as KonvaNode } from "konva/lib/Node";
import type { MutableRefObject } from "react";
import { RecoilRoot, useRecoilState, useRecoilValue } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { Inspector } from "./Inspector";
import { collectLinkUsage } from "./link-usage";

// Real implementation, wrapped so tests can count how often the usage lists are collected.
vi.mock("./link-usage", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./link-usage")>();
  return { ...actual, collectLinkUsage: vi.fn(actual.collectLinkUsage) };
});

const cardFieldPrefsState = vi.hoisted(() => ({
  visibleFields: [] as string[],
  toggleField: vi.fn(),
  isToggleBlocked: vi.fn(),
  showPicker: false,
  setShowPicker: vi.fn(),
}));

// Consumed via a direct hook import; stubbed to provide static property schema without network queries.
vi.mock("@/Blueprint/hooks/useQuery/useViewPropertiesQuery", () => ({
  useViewPropertiesQuery: () => ({
    data: [
      { identifier: "name", dmDisplayName: "Name" },
      { identifier: "mimeType", dmDisplayName: "MIME type" },
      { identifier: "isActive", dmDisplayName: "Active" },
      { identifier: "tags", dmDisplayName: "Tags" },
      { identifier: "metadata", dmDisplayName: "Metadata" },
    ],
    isLoading: false,
  }),
}));

// Consumed via a direct hook import; stubbed so the test controls card field visibility and picker state.
vi.mock("@/Blueprint/hooks/useCardFieldPreferences", () => ({
  useCardFieldPreferences: () => cardFieldPrefsState,
}));

// Static geometry helper; stubbed to return deterministic overlap results without full canvas calculations.
vi.mock("@/Blueprint/utils/getShapeFileOverlap", () => ({
  getShapeFileOverlap: () => null,
}));

// Collaborator component has complex search UI; a light stub allows triggering asset or time series selection directly.
vi.mock("@/Blueprint/ResourceAutoComplete", () => ({
  ResourceAutoComplete: ({
    resourceType,
    setSelectedResource,
  }: {
    resourceType: "ASSET" | "TIMESERIES";
    setSelectedResource: (resource: Asset | Timeseries) => void;
  }) => (
    <>
      <input aria-label={`search ${resourceType}`} />
      {resourceType === "TIMESERIES" ? (
        <button
          type="button"
          data-testid="inspector-timeseries-search"
          onClick={() => {
            const picked: Partial<Timeseries> & { _dmsSpace?: string } = {
              externalId: "ts-1",
              name: "Flow 1",
              unit: "m3/h",
              metadata: { unitExternalId: "volume_flow_rate:m3-per-hr" },
              _dmsSpace: "ts-space",
            };
            setSelectedResource(picked as Timeseries);
          }}
        >
          Pick time series
        </button>
      ) : (
        <button
          type="button"
          data-testid="inspector-asset-search"
          onClick={() =>
            setSelectedResource({
              externalId: "pump-202",
              name: "Pump 202",
              id: 202,
            } as Asset)
          }
        >
          Pick asset
        </button>
      )}
    </>
  ),
}));

const unitCatalog = vi.hoisted(() => ({ current: new Map<string, string>() }));

// Units catalog is a session-wide CDF query; a per-test map stands in for it.
vi.mock("@/Blueprint/hooks/useQuery/useUnitCatalog", () => ({
  useUnitCatalog: () => unitCatalog.current,
}));

// Static data helper import; stubbed to return mocked file metadata without calling live CDF DMS APIs.
vi.mock("@/utils/cdf/cdm-helpers", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/utils/cdf/cdm-helpers")>();
  return {
    ...actual,
    retrieveFile: vi.fn().mockResolvedValue({
      externalId: "file-1",
      space: "cdf_cdm",
      name: "P&ID.pdf",
      mimeType: "application/pdf",
      isActive: true,
      tags: ["tag-a", "tag-b"],
      metadata: { revision: 3 },
    }),
  };
});

function mockShapeNode(attrs: Record<string, unknown>): KonvaNode {
  const setAttr = vi.fn((key: string, value: unknown) => {
    attrs[key] = value;
  });
  return {
    id: () => String(attrs.id ?? "shape-1"),
    attrs,
    getAttr: (key: string) => attrs[key],
    setAttr,
    getLayer: () => ({ batchDraw: vi.fn() }),
  } as unknown as KonvaNode;
}

function buildOrnateViewer(shapes: ReturnType<typeof makeCanvasShape>[], mainLayer?: Konva.Layer) {
  const transformer = {
    setSelectedNodes: vi.fn(),
    on: vi.fn(),
    off: vi.fn(),
  };
  const stage = {
    on: vi.fn(),
    off: vi.fn(),
    findOne: vi.fn((selector: string) => {
      const id = selector.replace("#", "");
      const match = shapes.find((s) => s.attrs.id === id);
      return match
        ? {
            attrs: match.attrs,
            getClientRect: () => ({ x: 0, y: 0, width: 10, height: 10 }),
          }
        : null;
    }),
  };
  return {
    current: {
      export: () => shapes,
      emitSaveEvent: vi.fn(),
      history: { commit: vi.fn(), refreshMeta: vi.fn() },
      transformer,
      stage,
      layers: {
        main: mainLayer ?? { children: [], getChildren: () => [], find: () => [] },
      },
    } as unknown as CogniteOrnate,
  } as MutableRefObject<CogniteOrnate | undefined>;
}

function renderInspector(
  nodes: KonvaNode[] = [],
  options?: {
    blueprint?: Record<string, unknown> | null;
    ornateShapes?: ReturnType<typeof makeCanvasShape>[];
    /** Adds a button that replaces the blueprint object, to force Inspector re-renders. */
    poke?: boolean;
    /** Real canvas layer, for tests that look at the shapes around the selection. */
    layer?: Konva.Layer;
  }
) {
  const onShapeClicked = vi.fn();
  const ornateShapes =
    options?.ornateShapes ??
    nodes.map((node) =>
      makeCanvasShape({
        attrs: {
          id: String((node.attrs as { id?: string }).id ?? "shape-1"),
          ...(node.attrs as Partial<import("@/ornate/shapes/types").OrnateShapeConfig>),
        },
      })
    );
  const ornateViewer = buildOrnateViewer(ornateShapes, options?.layer);

  return {
    onShapeClicked,
    ornateViewer,
    ...renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => {
          set(selectedShapesAtom, nodes);
          if (options?.blueprint !== null) {
            set(activeBlueprintAtom, {
              externalId: "bp-1",
              name: "BP",
              createdBy: { role: "editor" },
              lastOpened: Date.now(),
              nonPDFFiles: [],
              ornateShapes,
              timeSeriesTags: [],
              ruleGroups: [
                {
                  id: "rg-ts",
                  name: "TS rules",
                  tags: ["ts-1"],
                  rules: [],
                  enabled: true,
                },
              ],
              shapeRuleGroups: {},
              ...options?.blueprint,
            });
          }
        }}
      >
        <BlueprintContext.Provider value={{ ...blueprintContextDefaultValue, ornateViewer }}>
          <Inspector onShapeClicked={onShapeClicked} />
          <ActiveBlueprintProbe />
          {options?.poke ? <BlueprintPoke /> : null}
        </BlueprintContext.Provider>
      </RecoilRoot>,
      {
        mockClient: createMockCogniteClient({ project: "p" }),
        user: { email: "editor@test.com", role: "editor" },
        blueprintService: {
          getAccessRights: () => "WRITE",
        } as unknown as ServiceContextType["blueprintService"],
      }
    ),
  };
}

/** Latest `activeBlueprintAtom` value, so tests can check what the Inspector wrote. */
/** A rule reading an asset property, and one reading a time series' latest value. */
const ASSET_RULES = [
  makeRule({
    propertyBinding: [
      {
        space: "cdf_cdm",
        view: "CogniteAsset",
        version: "v1",
        property: "name",
        extractor: "CURRENT_VALUE",
      },
    ],
  }),
];
const TS_RULES = [
  makeRule({
    propertyBinding: [
      {
        space: "cdf_cdm",
        view: "CogniteTimeSeries",
        version: "v1",
        property: "latest_value",
        extractor: "CURRENT_VALUE",
      },
    ],
  }),
];

const latestBlueprint: { current?: BlueprintDefinition } = {};

/** Re-renders the Inspector with a new blueprint object, as any unrelated blueprint edit does. */
function BlueprintPoke() {
  const [, setBlueprint] = useRecoilState(activeBlueprintAtom);
  return (
    <button type="button" onClick={() => setBlueprint((prev) => (prev ? { ...prev } : prev))}>
      poke blueprint
    </button>
  );
}

function ActiveBlueprintProbe() {
  latestBlueprint.current = useRecoilValue(activeBlueprintAtom);
  return null;
}

describe("Inspector", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    cardFieldPrefsState.visibleFields = [];
    cardFieldPrefsState.showPicker = false;
    cardFieldPrefsState.setShowPicker = vi.fn((next?: boolean) => {
      cardFieldPrefsState.showPicker =
        typeof next === "boolean" ? next : !cardFieldPrefsState.showPicker;
    });
  });

  it("returns null when no shape is selected", () => {
    const { container } = renderInspector([]);
    expect(container.firstChild).toBeNull();
  });

  it("renders link-to-asset for an unlinked shape that is not a drawing", () => {
    renderInspector([
      mockShapeNode({
        id: "rect-1",
        type: "RECT",
        text: "Unlinked",
      }),
    ]);

    expect(screen.getByRole("button", { name: "Link to asset…" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Link to time series…" })).not.toBeInTheDocument();
  });

  it("reveals asset search when link to asset is clicked", async () => {
    renderInspector([
      mockShapeNode({
        id: "rect-1",
        type: "RECT",
        text: "Unlinked",
      }),
    ]);

    await userEvent.click(screen.getByRole("button", { name: "Link to asset…" }));
    expect(screen.getByTestId("inspector-asset-search")).toBeInTheDocument();
  });

  it("links the selected asset to the shape and exports blueprint", async () => {
    const user = userEvent.setup();
    const node = mockShapeNode({
      id: "rect-1",
      type: "RECT",
      text: "Unlinked",
    });
    const { ornateViewer } = renderInspector([node]);

    await user.click(screen.getByRole("button", { name: "Link to asset…" }));
    await user.click(screen.getByTestId("inspector-asset-search"));

    expect(node.setAttr).toHaveBeenCalledWith("coreAssetExternalId", "pump-202");
    expect(node.setAttr).toHaveBeenCalledWith("coreAssetName", "Pump 202");
    expect(node.setAttr).toHaveBeenCalledWith("text", "Pump 202");
    expect(ornateViewer.current?.emitSaveEvent).toHaveBeenCalledWith({ history: "Link resource" });
    // Not a drawing: it keeps linking the way it always has, without reselecting.
    expect(ornateViewer.current?.transformer.setSelectedNodes).not.toHaveBeenCalled();
  });

  it("renders linked asset name for asset-bound shape", () => {
    renderInspector([
      mockShapeNode({
        id: "asset-shape-1",
        type: "RECT",
        coreAssetExternalId: "pump-101",
        coreAssetName: "Pump 101",
      }),
    ]);

    // The title and the Link section's "Linked to" row.
    expect(screen.getAllByText("Pump 101")).toHaveLength(2);
    expect(screen.getByText("Linked to")).toBeInTheDocument();
    expect(screen.getByText("pump-101")).toBeInTheDocument();
  });

  it("renders timeseries name and label for timeseries-bound shape", () => {
    renderInspector([
      mockShapeNode({
        id: "ts-shape-1",
        type: "RECT",
        coreTimeseriesExternalId: "ts-1",
        coreTimeseriesName: "Pressure",
      }),
    ]);

    expect(screen.getAllByText("Pressure")).toHaveLength(2);
    expect(screen.getByText("ts-1")).toBeInTheDocument();
    expect(screen.getByText("Time Series")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Link to asset…" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Link to time series…" })).not.toBeInTheDocument();
  });

  it("renders file metadata for FILE_URL shapes", async () => {
    cardFieldPrefsState.visibleFields = ["name", "mimeType"];
    renderInspector([
      mockShapeNode({
        id: "file-shape-1",
        type: "FILE_URL",
        fileReference: { externalId: "file-1", space: "cdf_cdm" },
      }),
    ]);

    expect(await screen.findByText("P&ID.pdf")).toBeInTheDocument();
    expect(screen.getAllByText("application/pdf").length).toBeGreaterThan(0);
  });

  it("summarises a multi-selection instead of showing the first shape's details", () => {
    renderInspector([
      mockShapeNode({ id: "r1", type: "RECT", text: "First" }),
      mockShapeNode({ id: "r2", type: "RECT", text: "Second" }),
      mockShapeNode({ id: "t1", type: "TEXT", text: "Label" }),
    ]);

    expect(screen.getByText("3 items selected")).toBeInTheDocument();
    expect(screen.getByText("2 drawings, 1 text")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Back to navigation" })).toBeInTheDocument();
    // The summary sits above the link controls, so several shapes can still be linked at once.
    expect(screen.getByText("0 of 3 linked")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Link selected to asset…" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Unlink selected" })).not.toBeInTheDocument();
  });

  it("shows bulk unlink when a multi-selection starts with a sheet", () => {
    renderInspector([
      mockShapeNode({ id: "doc", type: "FILE_URL" }),
      mockShapeNode({ id: "r1", type: "RECT", coreAssetExternalId: "pump-1" }),
    ]);

    expect(screen.getByRole("button", { name: "Unlink selected" })).toBeInTheDocument();
  });

  it("says how many attached items a selected sheet carries", async () => {
    const layer = new Konva.Layer();
    const doc = new Konva.Group({
      id: "doc",
      type: "FILE_URL",
      fileReference: { externalId: "file-1", space: "cdf_cdm" },
    });
    layer.add(
      doc,
      new Konva.Rect({ id: "box-1", type: "RECT", parentFileId: "doc" }),
      new Konva.Rect({ id: "box-2", type: "RECT", parentFileId: "doc" })
    );
    renderInspector([doc], { layer });

    expect(await screen.findByTestId("inspector-attached-items")).toHaveTextContent(
      "Includes 2 attached items. They move and delete with the sheet."
    );
  });

  it("formats boolean, array, object, and null file field values", async () => {
    cardFieldPrefsState.visibleFields = ["isActive", "tags", "metadata", "name"];
    renderInspector([
      mockShapeNode({
        id: "file-shape-1",
        type: "FILE_URL",
        fileReference: { externalId: "file-1", space: "cdf_cdm" },
      }),
    ]);

    expect(await screen.findByText("Yes")).toBeInTheDocument();
    expect(screen.getByText("tag-a, tag-b")).toBeInTheDocument();
    expect(screen.getByText('{"revision":3}')).toBeInTheDocument();
  });

  it("labels file fields with their DMS names and formats them like the cards", async () => {
    const { retrieveFile } = await import("@/utils/cdf/cdm-helpers");
    vi.mocked(retrieveFile).mockResolvedValueOnce({
      externalId: "file-1",
      space: "cdf_cdm",
      name: "P&ID.pdf",
      mimeType: "application/pdf",
      isActive: false,
      tags: [true, { space: "sp", externalId: "area-1" }],
      metadata: { revision: 3 },
    } as never);
    cardFieldPrefsState.visibleFields = ["isActive", "tags", "mimeType"];
    renderInspector([
      mockShapeNode({
        id: "file-shape-1",
        type: "FILE_URL",
        fileReference: { externalId: "file-1", space: "cdf_cdm" },
      }),
    ]);

    expect(await screen.findByText("Active")).toBeInTheDocument();
    expect(screen.getByText("No")).toBeInTheDocument();
    expect(screen.getByText("Yes, area-1")).toBeInTheDocument();
    expect(screen.getByText("MIME type")).toBeInTheDocument();
    expect(screen.queryByText("Is Active")).not.toBeInTheDocument();
  });

  it("shows file load error when retrieveFile returns undefined", async () => {
    const { retrieveFile } = await import("@/utils/cdf/cdm-helpers");
    vi.mocked(retrieveFile).mockResolvedValueOnce(undefined);

    renderInspector([
      mockShapeNode({
        id: "file-missing",
        type: "FILE_URL",
        fileReference: { externalId: "missing", space: "cdf_cdm" },
      }),
    ]);

    expect(await screen.findByText("File not found")).toBeInTheDocument();
  });

  it("shows file load error when retrieveFile rejects", async () => {
    const { retrieveFile } = await import("@/utils/cdf/cdm-helpers");
    vi.mocked(retrieveFile).mockRejectedValueOnce(new Error("Network failure"));

    renderInspector([
      mockShapeNode({
        id: "file-error",
        type: "FILE_URL",
        fileReference: { externalId: "file-err", space: "cdf_cdm" },
      }),
    ]);

    expect(await screen.findByText("Network failure")).toBeInTheDocument();
  });

  it("shows loading state while file metadata is fetching", async () => {
    const { retrieveFile } = await import("@/utils/cdf/cdm-helpers");
    vi.mocked(retrieveFile).mockImplementation(
      () => new Promise(() => {}) as ReturnType<typeof retrieveFile>
    );

    renderInspector([
      mockShapeNode({
        id: "file-loading",
        type: "FILE_URL",
        fileReference: { externalId: "file-1", space: "cdf_cdm" },
      }),
    ]);

    expect(await screen.findByText("Loading file…")).toBeInTheDocument();
  });

  it("skips file metadata fetch when fileReference externalId is missing", () => {
    renderInspector([
      mockShapeNode({
        id: "file-no-ref",
        type: "FILE_URL",
        fileReference: { externalId: "", space: "cdf_cdm" },
      }),
    ]);
    expect(screen.queryByText("Loading file…")).not.toBeInTheDocument();
    expect(screen.queryByText("File not found")).not.toBeInTheDocument();
  });

  it("lists duplicate asset placements and navigates on row click", async () => {
    const user = userEvent.setup();
    const onShapeClicked = vi.fn();
    const shapes = [
      makeCanvasShape({
        attrs: {
          id: "asset-a",
          type: "RECT",
          coreAssetExternalId: "pump-101",
          coreAssetName: "Pump 101",
        },
      }),
      makeCanvasShape({
        attrs: {
          id: "asset-b",
          type: "RECT",
          coreAssetExternalId: "pump-101",
          coreAssetName: "Pump 101",
        },
      }),
    ];
    const ornateViewer = buildOrnateViewer(shapes);
    const selected = mockShapeNode(shapes[0]!.attrs);

    renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => {
          set(selectedShapesAtom, [selected]);
          set(activeBlueprintAtom, {
            externalId: "bp-1",
            name: "BP",
            createdBy: { role: "editor" },
            lastOpened: Date.now(),
            nonPDFFiles: [],
            ornateShapes: shapes,
            timeSeriesTags: [],
          });
        }}
      >
        <BlueprintContext.Provider value={{ ...blueprintContextDefaultValue, ornateViewer }}>
          <Inspector onShapeClicked={onShapeClicked} />
        </BlueprintContext.Provider>
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    );

    expect(screen.getByText(/Located in blueprint 2 times/)).toBeInTheDocument();
    await user.click(screen.getByText("Position 2"));
    expect(onShapeClicked).toHaveBeenCalledWith("asset-b");
  });

  it("clears selection when Back to navigation is clicked", async () => {
    const user = userEvent.setup();
    const { ornateViewer } = renderInspector([
      mockShapeNode({
        id: "asset-shape-1",
        type: "RECT",
        coreAssetExternalId: "pump-101",
        coreAssetName: "Pump 101",
      }),
    ]);

    await user.click(screen.getByRole("button", { name: "Back to navigation" }));
    expect(ornateViewer.current?.transformer.setSelectedNodes).toHaveBeenCalledWith([]);
  });

  it("unlinks linked asset and updates blueprint export", async () => {
    const user = userEvent.setup();
    const node = mockShapeNode({
      id: "asset-shape-1",
      type: "RECT",
      coreAssetExternalId: "pump-101",
      coreAssetName: "Pump 101",
    });
    renderInspector([node]);

    await user.click(screen.getByRole("button", { name: "Unlink" }));
    expect(node.setAttr).toHaveBeenCalledWith("coreAssetExternalId", undefined);
    expect(node.setAttr).toHaveBeenCalledWith("coreAssetName", undefined);
    expect(screen.queryByText("Pump 101")).not.toBeInTheDocument();
  });

  it("unlinks linked time series from shape", async () => {
    const user = userEvent.setup();
    const node = mockShapeNode({
      id: "ts-shape-1",
      type: "RECT",
      coreTimeseriesExternalId: "ts-1",
      coreTimeseriesName: "Pressure",
    });
    renderInspector([node]);

    await user.click(screen.getByRole("button", { name: "Unlink" }));
    expect(node.setAttr).toHaveBeenCalledWith("coreTimeseriesExternalId", undefined);
    expect(node.setAttr).toHaveBeenCalledWith("coreTimeseriesName", undefined);
    expect(screen.queryByText("Pressure")).not.toBeInTheDocument();
  });

  it("does not show an Options section; unlinking lives in the Link section", () => {
    renderInspector([
      mockShapeNode({
        id: "rect-1",
        type: "RECT",
        text: "Unlinked",
      }),
    ]);

    expect(screen.queryByText("Options")).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Unlink" })).not.toBeInTheDocument();
    expect(screen.queryByText("Linked to")).not.toBeInTheDocument();
  });

  it("toggles file inspector field picker", async () => {
    const user = userEvent.setup();
    cardFieldPrefsState.visibleFields = ["name"];
    renderInspector([
      mockShapeNode({
        id: "file-shape-1",
        type: "FILE_URL",
        fileReference: { externalId: "file-1", space: "cdf_cdm" },
      }),
    ]);

    const toggle = screen.getByRole("button", { name: /fields/i });
    await user.click(toggle);
    expect(cardFieldPrefsState.setShowPicker).toHaveBeenCalled();
  });

  it("syncs tagged rule groups when selecting a timeseries shape", async () => {
    renderInspector(
      [
        mockShapeNode({
          id: "ts-shape-1",
          type: "RECT",
          coreTimeseriesExternalId: "ts-1",
          coreTimeseriesName: "Pressure",
        }),
      ],
      {
        blueprint: {
          shapeRuleGroups: {},
          ruleGroups: [
            {
              id: "rg-ts",
              name: "TS rules",
              tags: ["ts-1"],
              rules: [],
              enabled: true,
            },
          ],
        },
      }
    );

    expect(screen.getAllByText("Pressure")).toHaveLength(2);
  });

  it("shows unlink control for asset-linked shapes", () => {
    renderInspector([
      mockShapeNode({
        id: "asset-shape-1",
        type: "RECT",
        coreAssetExternalId: "asset-1",
        coreAssetName: "Pump A",
      }),
    ]);
    expect(screen.getByRole("button", { name: "Unlink" })).toBeInTheDocument();
  });

  it("renders italic Shape label for unlinked shapes without names", () => {
    renderInspector([
      mockShapeNode({
        id: "rect-1",
        type: "RECT",
      }),
    ]);
    expect(screen.getByText("Shape")).toBeInTheDocument();
  });

  it("uses file externalId as display name when fileName is missing", async () => {
    cardFieldPrefsState.visibleFields = [];
    renderInspector([
      mockShapeNode({
        id: "file-shape-2",
        type: "FILE_URL",
        fileReference: { externalId: "file-ext-99", space: "cdf_cdm" },
      }),
    ]);
    // The title, and the sheet's file row in the Link section.
    expect(await screen.findAllByText("file-ext-99")).toHaveLength(2);
  });

  it("shows em dash for empty array file field values", async () => {
    const { retrieveFile } = await import("@/utils/cdf/cdm-helpers");
    vi.mocked(retrieveFile).mockResolvedValueOnce({
      externalId: "file-empty-tags",
      space: "cdf_cdm",
      name: "Empty tags",
      mimeType: "application/pdf",
      tags: [],
    } as never);
    cardFieldPrefsState.visibleFields = ["tags"];
    renderInspector([
      mockShapeNode({
        id: "file-empty",
        type: "FILE_URL",
        fileReference: { externalId: "file-empty-tags", space: "cdf_cdm" },
      }),
    ]);
    expect(await screen.findByText("—")).toBeInTheDocument();
  });

  it("formats non-Error retrieveFile failures as generic load error", async () => {
    const { retrieveFile } = await import("@/utils/cdf/cdm-helpers");
    vi.mocked(retrieveFile).mockRejectedValueOnce("timeout");

    renderInspector([
      mockShapeNode({
        id: "file-string-error",
        type: "FILE_URL",
        fileReference: { externalId: "file-err", space: "cdf_cdm" },
      }),
    ]);

    expect(await screen.findByText("Failed to load file")).toBeInTheDocument();
  });

  it("unlinking asset removes tagged rule groups from shapeRuleGroups", async () => {
    const user = userEvent.setup();
    const node = mockShapeNode({
      id: "asset-tagged",
      type: "RECT",
      coreAssetExternalId: "asset-tagged-1",
      coreAssetName: "Tagged pump",
    });
    renderInspector([node], {
      blueprint: {
        ruleGroups: [
          {
            id: "rg-tagged",
            name: "Asset rules",
            tags: ["asset-tagged-1"],
            rules: [],
            enabled: true,
          },
        ],
        shapeRuleGroups: { "asset-tagged": ["rg-tagged"] },
      },
    });

    await user.click(screen.getByRole("button", { name: "Unlink" }));
    expect(node.setAttr).toHaveBeenCalledWith("coreAssetExternalId", undefined);
    expect(latestBlueprint.current?.shapeRuleGroups).toEqual({});
  });

  it("shows shape display name from coreTimeseriesName when present", () => {
    const node = mockShapeNode({
      id: "ts-named",
      type: "RECT",
      coreTimeseriesExternalId: "ts-1",
      coreTimeseriesName: "Flow Rate",
    });
    renderInspector([node]);
    expect(screen.getAllByText("Flow Rate").length).toBeGreaterThan(0);
  });

  it("summarises multi-selected linked shapes and keeps the bulk unlink", () => {
    renderInspector([
      mockShapeNode({
        id: "shape-a",
        type: "RECT",
        coreAssetExternalId: "a1",
        coreAssetName: "Pump A",
      }),
      mockShapeNode({
        id: "shape-b",
        type: "RECT",
        coreAssetExternalId: "a2",
        coreAssetName: "Pump B",
      }),
    ]);
    expect(screen.getByText("2 items selected")).toBeInTheDocument();
    expect(screen.queryByText("Pump A")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Unlink selected" })).toBeInTheDocument();
  });

  it("renders asset inspector without rule outputs when evaluation is empty", () => {
    renderInspector(
      [
        mockShapeNode({
          id: "asset-no-rules",
          type: "RECT",
          coreAssetExternalId: "asset-1",
          coreAssetName: "Tank 1",
        }),
      ],
      {
        blueprint: {
          ruleGroups: [],
          shapeRuleGroups: {},
        },
      }
    );
    expect(screen.getAllByText("Tank 1").length).toBeGreaterThan(0);
    expect(screen.queryByText("Rule outputs")).not.toBeInTheDocument();
  });

  it("shows CardFieldPicker panel when showPicker is true", () => {
    cardFieldPrefsState.showPicker = true;
    cardFieldPrefsState.visibleFields = ["name"];
    renderInspector([
      mockShapeNode({
        id: "file-shape-1",
        type: "FILE_URL",
        fileReference: { externalId: "file-1", space: "cdf_cdm" },
      }),
    ]);
    expect(screen.getByText("Visible fields")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Choose visible fields" })).toBeInTheDocument();
  });

  it("closes file field picker when close button is clicked", async () => {
    const user = userEvent.setup();
    cardFieldPrefsState.showPicker = true;
    renderInspector([
      mockShapeNode({
        id: "file-close-picker",
        type: "FILE_URL",
        fileReference: { externalId: "file-1", space: "cdf_cdm" },
      }),
    ]);
    await user.click(screen.getByTitle("Close"));
    expect(cardFieldPrefsState.setShowPicker).toHaveBeenCalledWith(false);
  });

  it("never shows [object Object] for object metadata JSON can't encode", async () => {
    const circular: Record<string, unknown> = {};
    circular.self = circular;
    const { retrieveFile } = await import("@/utils/cdf/cdm-helpers");
    vi.mocked(retrieveFile).mockResolvedValueOnce({
      externalId: "file-circ",
      space: "cdf_cdm",
      metadata: circular,
    } as never);
    cardFieldPrefsState.visibleFields = ["metadata"];
    renderInspector([
      mockShapeNode({
        id: "file-circ",
        type: "FILE_URL",
        fileReference: { externalId: "file-circ", space: "cdf_cdm" },
      }),
    ]);
    expect(await screen.findByText("{…}")).toBeInTheDocument();
    expect(screen.queryByText("[object Object]")).not.toBeInTheDocument();
  });

  it("uses konva id for rule groups when ornate attrs id is blank", () => {
    const nodeAttrs = {
      id: "   ",
      type: "RECT",
      coreAssetExternalId: "asset-1",
      coreAssetName: "Legacy shape",
    };
    const node = {
      id: () => "konva-fallback-id",
      attrs: nodeAttrs,
      getAttr: (key: string) => nodeAttrs[key as keyof typeof nodeAttrs],
      setAttr: vi.fn(),
      getLayer: () => ({ batchDraw: vi.fn() }),
    } as unknown as KonvaNode;
    renderInspector([node], {
      blueprint: {
        ruleGroups: [{ id: "rg-k", name: "Konva keyed", tags: [], rules: [], enabled: true }],
        shapeRuleGroups: { "konva-fallback-id": ["rg-k"] },
      },
    });
    expect(screen.getAllByText("Legacy shape").length).toBeGreaterThan(0);
  });

  it("renders asset inspector without blueprint state", () => {
    renderInspector(
      [
        mockShapeNode({
          id: "asset-no-bp",
          type: "RECT",
          coreAssetExternalId: "asset-1",
          coreAssetName: "No blueprint",
        }),
      ],
      { blueprint: null }
    );
    expect(screen.getAllByText("No blueprint").length).toBeGreaterThan(0);
    expect(screen.queryByText("Rule outputs")).not.toBeInTheDocument();
  });

  it("unlink drops every group the link gave the shape, tagged or not", async () => {
    const user = userEvent.setup();
    const node = mockShapeNode({
      id: "asset-mixed-rules",
      type: "RECT",
      coreAssetExternalId: "asset-mixed-1",
      coreAssetName: "Mixed pump",
    });
    renderInspector([node], {
      blueprint: {
        ruleGroups: [
          {
            id: "rg-tagged",
            name: "Tagged rules",
            tags: ["asset-mixed-1"],
            rules: ASSET_RULES,
            enabled: true,
          },
          {
            id: "rg-untagged",
            name: "Manual rules",
            tags: [],
            rules: ASSET_RULES,
            enabled: true,
          },
        ],
        shapeRuleGroups: { "asset-mixed-rules": ["rg-tagged", "rg-untagged"] },
      },
    });

    await user.click(screen.getByRole("button", { name: "Unlink" }));
    expect(node.setAttr).toHaveBeenCalledWith("coreAssetExternalId", undefined);
    // An unlinked shape's groups are only what is stored for it; the link's derived entry goes.
    expect(latestBlueprint.current?.shapeRuleGroups).toEqual({});
  });

  it("shows file not found when retrieveFile returns null", async () => {
    const { retrieveFile } = await import("@/utils/cdf/cdm-helpers");
    vi.mocked(retrieveFile).mockResolvedValueOnce(null as never);
    renderInspector([
      mockShapeNode({
        id: "file-missing",
        type: "FILE_URL",
        fileReference: { externalId: "missing-file", space: "cdf_cdm" },
      }),
    ]);
    expect(await screen.findByText("File not found")).toBeInTheDocument();
  });
});

describe("Inspector linking of drawings", () => {
  // A group applies to the kinds its rules read (asset or time series) and to the resources its
  // tags name (every one when it has none).
  const ruleGroups = [
    { id: "rg-sheet", name: "Sheet rules", tags: [], rules: ASSET_RULES, enabled: true },
    { id: "rg-pump", name: "Pump rules", tags: ["pump-202"], rules: ASSET_RULES, enabled: true },
    { id: "rg-other", name: "Other asset", tags: ["pump-999"], rules: ASSET_RULES, enabled: true },
    { id: "rg-ts", name: "TS rules", tags: ["ts-1"], rules: TS_RULES, enabled: true },
  ];

  const drawnRect = (attrs: Record<string, unknown> = {}) =>
    new Konva.Rect({
      id: "drawn-1",
      type: "RECT",
      name: "drawing",
      userGenerated: true,
      x: 10,
      y: 10,
      width: 40,
      height: 20,
      fill: "rgba(247, 196, 49, 0.5)",
      stroke: "black",
      strokeWidth: 8,
      ...attrs,
    });

  beforeEach(() => {
    vi.clearAllMocks();
    latestBlueprint.current = undefined;
  });

  it("offers both links for an unlinked drawing", () => {
    renderInspector([drawnRect()]);
    expect(screen.getByRole("button", { name: "Link to asset…" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Link to time series…" })).toBeInTheDocument();
  });

  it("links a drawing to an asset: box look, the box rule groups, one undo step", async () => {
    const user = userEvent.setup();
    const node = drawnRect();
    const { ornateViewer } = renderInspector([node], {
      blueprint: { ruleGroups, shapeRuleGroups: {} },
    });

    await user.click(screen.getByRole("button", { name: "Link to asset…" }));
    await user.click(screen.getByTestId("inspector-asset-search"));

    expect(node.attrs).toMatchObject({
      coreAssetExternalId: "pump-202",
      coreAssetName: "Pump 202",
      manualLink: "asset",
      stroke: "#d46ce3",
      strokeWidth: 3,
      fill: "transparent",
      cornerRadius: 4,
    });
    expect(node.attrs.text).toBeUndefined();
    expect(latestBlueprint.current?.shapeRuleGroups).toEqual({
      "drawn-1": ["rg-sheet", "rg-pump"],
    });

    const viewer = ornateViewer.current!;
    const refreshMeta = vi.mocked(viewer.history.refreshMeta);
    const emitSaveEvent = vi.mocked(viewer.emitSaveEvent);
    expect(emitSaveEvent).toHaveBeenCalledTimes(1);
    expect(emitSaveEvent).toHaveBeenCalledWith({ history: "Link resource" });
    expect(refreshMeta.mock.invocationCallOrder[0]).toBeLessThan(
      emitSaveEvent.mock.invocationCallOrder[0]
    );
    expect(viewer.transformer.setSelectedNodes).toHaveBeenCalledWith([node]);
  });

  it("records the new rule groups with the step although React state has not caught up", async () => {
    const user = userEvent.setup();
    const node = drawnRect();
    const { ornateViewer } = renderInspector([node], {
      blueprint: { ruleGroups, shapeRuleGroups: {} },
    });
    const adapter = createBlueprintHistoryAdapter({
      getShapeRuleGroups: () => ({}),
      updateShapeRuleGroups: vi.fn(),
    });
    let recorded: unknown;
    vi.mocked(ornateViewer.current!.emitSaveEvent).mockImplementation(() => {
      recorded = adapter.captureMeta?.();
    });

    await user.click(screen.getByRole("button", { name: "Link to asset…" }));
    await user.click(screen.getByTestId("inspector-asset-search"));

    expect(recorded).toEqual({ "drawn-1": ["rg-sheet", "rg-pump"] });
    expect(adapter.captureMeta?.()).toEqual({});
  });

  it("links a drawing to a time series: navy outline, chip attrs, the series' groups", async () => {
    const user = userEvent.setup();
    const node = drawnRect();
    renderInspector([node], { blueprint: { ruleGroups, shapeRuleGroups: {} } });

    await user.click(screen.getByRole("button", { name: "Link to time series…" }));
    await user.click(screen.getByTestId("inspector-timeseries-search"));

    expect(node.attrs).toMatchObject({
      coreTimeseriesExternalId: "ts-1",
      coreTimeseriesSpace: "ts-space",
      coreTimeseriesName: "Flow 1",
      coreTimeseriesUnit: "m3/h",
      manualLink: "timeseries",
      stroke: "#1A1A2E",
      strokeWidth: 3,
      fill: "transparent",
    });
    expect(node.attrs.cornerRadius).toBeUndefined();
    expect(latestBlueprint.current?.shapeRuleGroups).toEqual({ "drawn-1": ["rg-ts"] });
    expect(screen.getByText("Time Series")).toBeInTheDocument();
  });

  it("linking a time series stores the unit's catalog symbol when the catalog knows it", async () => {
    unitCatalog.current = new Map([["volume_flow_rate:m3-per-hr", "m³/h"]]);
    try {
      const user = userEvent.setup();
      const node = drawnRect();
      renderInspector([node], { blueprint: { ruleGroups, shapeRuleGroups: {} } });

      await user.click(screen.getByRole("button", { name: "Link to time series…" }));
      await user.click(screen.getByTestId("inspector-timeseries-search"));

      expect(node.attrs.coreTimeseriesUnit).toBe("m³/h");
    } finally {
      unitCatalog.current = new Map();
    }
  });

  it("unlinking a drawing returns it to its saved style and drops the link's groups", async () => {
    const user = userEvent.setup();
    const node = drawnRect();
    const before = { ...node.attrs };
    const { ornateViewer } = renderInspector([node], {
      blueprint: { ruleGroups, shapeRuleGroups: { "drawn-1": ["rg-other"] } },
    });

    await user.click(screen.getByRole("button", { name: "Link to asset…" }));
    await user.click(screen.getByTestId("inspector-asset-search"));
    await user.click(screen.getByRole("button", { name: "Unlink" }));

    expect(node.attrs).toEqual(before);
    // The link replaced the stored entry with its derived groups; unlinking drops those (undo, not
    // unlink, brings the earlier entry back).
    expect(latestBlueprint.current?.shapeRuleGroups).toEqual({});
    expect(vi.mocked(ornateViewer.current!.emitSaveEvent)).toHaveBeenLastCalledWith({
      history: "Unlink resource",
    });
    expect(screen.getByRole("button", { name: "Link to time series…" })).toBeInTheDocument();
  });

  it("collects the link usage once per open search, not on every render", async () => {
    const user = userEvent.setup();
    renderInspector([drawnRect()], { poke: true });
    await user.click(screen.getByRole("button", { name: "Link to asset…" }));
    expect(collectLinkUsage).toHaveBeenCalledTimes(1);

    await user.click(screen.getByRole("button", { name: "poke blueprint" }));
    await user.click(screen.getByRole("button", { name: "poke blueprint" }));

    expect(collectLinkUsage).toHaveBeenCalledTimes(1);
  });

  it("labels the search with a visible heading above it", async () => {
    const user = userEvent.setup();
    renderInspector([drawnRect()]);
    await user.click(screen.getByRole("button", { name: "Link to time series…" }));
    const label = screen.getByText("Link to time series");
    expect(label.tagName).toBe("LABEL");
    expect(label).not.toHaveClass("sr-only");
  });

  it("lets a linked drawing switch to the other link type in one undo step", async () => {
    const user = userEvent.setup();
    const node = drawnRect();
    const { ornateViewer } = renderInspector([node], {
      blueprint: { ruleGroups, shapeRuleGroups: {} },
    });
    await user.click(screen.getByRole("button", { name: "Link to asset…" }));
    await user.click(screen.getByTestId("inspector-asset-search"));
    const emitSaveEvent = vi.mocked(ornateViewer.current!.emitSaveEvent);
    expect(emitSaveEvent).toHaveBeenCalledTimes(1);

    expect(screen.queryByRole("button", { name: "Switch to asset" })).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Switch to time series" }));
    expect(screen.getByText("Link to time series").tagName).toBe("LABEL");
    await user.click(screen.getByTestId("inspector-timeseries-search"));

    expect(node.attrs).toMatchObject({
      coreTimeseriesExternalId: "ts-1",
      manualLink: "timeseries",
    });
    expect(node.attrs.coreAssetExternalId).toBeUndefined();
    expect(latestBlueprint.current?.shapeRuleGroups).toEqual({ "drawn-1": ["rg-ts"] });
    expect(emitSaveEvent).toHaveBeenCalledTimes(2);
    expect(emitSaveEvent).toHaveBeenLastCalledWith({ history: "Link resource" });
    expect(screen.getByRole("button", { name: "Switch to asset" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Unlink" })).toBeInTheDocument();
  });

  it("offers no switch for shapes linked some other way", () => {
    renderInspector([
      new Konva.Rect({ id: "chip", type: "RECT", coreTimeseriesExternalId: "ts-1" }),
    ]);
    expect(screen.queryByRole("button", { name: /Link to/ })).not.toBeInTheDocument();
  });

  it("shows no link controls when the blueprint cannot be edited", () => {
    renderInspector([drawnRect()], { blueprint: null });
    expect(screen.queryByRole("button", { name: "Link to asset…" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Link to time series…" })).not.toBeInTheDocument();
  });
});

describe("Inspector Link section", () => {
  const ruleGroups = [
    { id: "rg-sheet", name: "Sheet rules", tags: [], rules: ASSET_RULES, enabled: true },
    { id: "rg-pump", name: "Pump rules", tags: ["pump-202"], rules: ASSET_RULES, enabled: true },
    { id: "rg-ts", name: "TS rules", tags: ["ts-1"], rules: TS_RULES, enabled: true },
  ];

  const drawnRect = (attrs: Record<string, unknown> = {}) =>
    new Konva.Rect({
      id: "drawn-1",
      type: "RECT",
      name: "drawing",
      userGenerated: true,
      x: 10,
      y: 10,
      width: 40,
      height: 20,
      stroke: "black",
      strokeWidth: 8,
      ...attrs,
    });

  const linkedDrawing = (attrs: Record<string, unknown> = {}) =>
    drawnRect({
      coreAssetExternalId: "pump-101",
      coreAssetName: "Pump 101",
      manualLink: "asset",
      ...attrs,
    });

  const emitSaveEventOf = (ornateViewer: MutableRefObject<CogniteOrnate | undefined>) =>
    vi.mocked(ornateViewer.current!.emitSaveEvent);

  beforeEach(() => {
    vi.clearAllMocks();
    latestBlueprint.current = undefined;
  });

  it("puts the Link section above Attached to and the rules", () => {
    renderInspector([linkedDrawing()]);

    const section = screen.getByRole("region", { name: "Link" });
    const attached = screen.getByText("Attached to", { selector: "label" });
    const rules = screen.getByText("Rules");
    const follows = (a: Node, b: Node) =>
      Boolean(a.compareDocumentPosition(b) & Node.DOCUMENT_POSITION_FOLLOWING);
    expect(follows(screen.getByRole("button", { name: "Back to navigation" }), section)).toBe(true);
    expect(follows(section, attached)).toBe(true);
    expect(follows(attached, rules)).toBe(true);
    expect(screen.queryByText("Options")).not.toBeInTheDocument();
  });

  it("scrolls the Inspector itself", () => {
    renderInspector([linkedDrawing()]);
    const root = screen.getByRole("button", { name: "Back to navigation" }).parentElement;
    expect(root).toHaveClass("min-h-0", "flex-1", "overflow-y-auto", "select-text");
    expect(root).not.toHaveClass("shrink-0");
  });

  it("shows the link in its colour: magenta for an asset, navy for a time series", () => {
    const { unmount } = renderInspector([linkedDrawing()]);
    expect(screen.getByText("pump-101").closest("[data-link-kind]")).toHaveStyle({
      borderLeftColor: ANNOTATION_DEFAULT_STROKE,
    });
    unmount();

    renderInspector([
      drawnRect({
        coreTimeseriesExternalId: "ts-9",
        coreTimeseriesName: "Flow 9",
        manualLink: "timeseries",
      }),
    ]);
    expect(screen.getByText("ts-9").closest("[data-link-kind]")).toHaveStyle({
      borderLeftColor: TIME_SERIES_CHIP_COLOR,
    });
  });

  it("offers the actions of a linked drawing: Change, the switch and Unlink", () => {
    renderInspector([linkedDrawing()]);
    expect(screen.getByRole("button", { name: "Change" })).toBeEnabled();
    expect(screen.getByRole("button", { name: "Switch to time series" })).toBeEnabled();
    expect(screen.getByRole("button", { name: "Unlink" })).toBeEnabled();
    expect(screen.queryByRole("button", { name: "Switch to asset" })).not.toBeInTheDocument();
  });

  it("offers only Unlink for a shape linked some other way", () => {
    renderInspector([
      new Konva.Rect({ id: "chip", type: "RECT", coreTimeseriesExternalId: "ts-1" }),
    ]);
    expect(screen.getByRole("button", { name: "Unlink" })).toBeEnabled();
    expect(screen.queryByRole("button", { name: "Change" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /^Link to/ })).not.toBeInTheDocument();
  });

  it("opens the search for the same kind on Change and relinks to the pick in one undo step", async () => {
    const user = userEvent.setup();
    const node = linkedDrawing();
    const { ornateViewer } = renderInspector([node], {
      blueprint: { ruleGroups, shapeRuleGroups: {} },
    });

    await user.click(screen.getByRole("button", { name: "Change" }));
    expect(screen.getByText("Link to asset").tagName).toBe("LABEL");
    expect(screen.getByTestId("inspector-asset-search")).toBeInTheDocument();
    expect(screen.queryByTestId("inspector-timeseries-search")).not.toBeInTheDocument();
    await user.click(screen.getByTestId("inspector-asset-search"));

    expect(node.attrs).toMatchObject({ coreAssetExternalId: "pump-202", manualLink: "asset" });
    expect(emitSaveEventOf(ornateViewer)).toHaveBeenCalledTimes(1);
    expect(emitSaveEventOf(ornateViewer)).toHaveBeenCalledWith({ history: "Link resource" });
    expect(latestBlueprint.current?.shapeRuleGroups).toEqual({
      "drawn-1": ["rg-sheet", "rg-pump"],
    });
    // The pick closes the search.
    expect(screen.queryByTestId("inspector-asset-search")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Change" })).toBeInTheDocument();
  });

  it("picking what the shape is already linked to changes nothing and records no step", async () => {
    const user = userEvent.setup();
    const { ornateViewer } = renderInspector([linkedDrawing({ coreAssetExternalId: "pump-202" })]);

    await user.click(screen.getByRole("button", { name: "Change" }));
    await user.click(screen.getByTestId("inspector-asset-search"));

    expect(emitSaveEventOf(ornateViewer)).not.toHaveBeenCalled();
    expect(screen.queryByTestId("inspector-asset-search")).not.toBeInTheDocument();
  });

  it("Cancel closes the search and keeps the blueprint selection", async () => {
    const user = userEvent.setup();
    const node = linkedDrawing();
    const { ornateViewer } = renderInspector([node]);

    await user.click(screen.getByRole("button", { name: "Change" }));
    await user.click(screen.getByRole("button", { name: "Cancel" }));

    expect(screen.queryByTestId("inspector-asset-search")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Unlink" })).toBeInTheDocument();
    expect(emitSaveEventOf(ornateViewer)).not.toHaveBeenCalled();
    expect(ornateViewer.current?.transformer.setSelectedNodes).not.toHaveBeenCalled();
    expect(node.attrs.coreAssetExternalId).toBe("pump-101");
  });

  it("focuses the search input, and Escape in it closes the search and keeps the selection", async () => {
    const user = userEvent.setup();
    const { ornateViewer } = renderInspector([drawnRect()]);

    await user.click(screen.getByRole("button", { name: "Link to asset…" }));
    const input = screen.getByLabelText("search ASSET");
    expect(input).toHaveFocus();
    // A typing target: the blueprint's own shortcuts leave an Escape typed here alone.
    expect(isTypingTarget(input)).toBe(true);
    await user.keyboard("{Escape}");

    expect(screen.queryByLabelText("search ASSET")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Link to asset…" })).toBeInTheDocument();
    expect(ornateViewer.current?.transformer.setSelectedNodes).not.toHaveBeenCalled();
    expect(emitSaveEventOf(ornateViewer)).not.toHaveBeenCalled();
  });

  it("switches the kind with one undo step and unlinks with another", async () => {
    const user = userEvent.setup();
    const node = linkedDrawing();
    const { ornateViewer } = renderInspector([node], {
      blueprint: { ruleGroups, shapeRuleGroups: {} },
    });

    await user.click(screen.getByRole("button", { name: "Switch to time series" }));
    await user.click(screen.getByTestId("inspector-timeseries-search"));
    expect(emitSaveEventOf(ornateViewer)).toHaveBeenCalledTimes(1);
    expect(node.attrs).toMatchObject({
      coreTimeseriesExternalId: "ts-1",
      manualLink: "timeseries",
    });
    expect(screen.getByText("ts-1")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Unlink" }));
    expect(emitSaveEventOf(ornateViewer)).toHaveBeenCalledTimes(2);
    expect(emitSaveEventOf(ornateViewer)).toHaveBeenLastCalledWith({ history: "Unlink resource" });
    expect(screen.queryByText("Linked to")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Link to asset…" })).toBeInTheDocument();
  });

  describe("multi-selection", () => {
    const five = () => [
      drawnRect({ id: "m1", coreAssetExternalId: "a1", manualLink: "asset" }),
      drawnRect({ id: "m2", coreAssetExternalId: "a2", manualLink: "asset" }),
      drawnRect({ id: "m3", coreAssetExternalId: "a3", manualLink: "asset" }),
      drawnRect({ id: "m4" }),
      drawnRect({ id: "m5" }),
    ];

    it("summarises how many are linked", () => {
      renderInspector(five());
      expect(screen.getByText("3 of 5 linked")).toBeInTheDocument();
      expect(screen.queryByText("Linked to")).not.toBeInTheDocument();
    });

    it("links every selected shape to one pick in one undo step", async () => {
      const user = userEvent.setup();
      const nodes = five();
      const { ornateViewer } = renderInspector(nodes);

      await user.click(screen.getByRole("button", { name: "Link selected to asset…" }));
      expect(screen.getByText("Link selected to asset").tagName).toBe("LABEL");
      await user.click(screen.getByTestId("inspector-asset-search"));

      for (const node of nodes) expect(node.attrs.coreAssetExternalId).toBe("pump-202");
      expect(emitSaveEventOf(ornateViewer)).toHaveBeenCalledTimes(1);
      expect(emitSaveEventOf(ornateViewer)).toHaveBeenCalledWith({ history: "Link resource" });
      expect(screen.getByText("5 of 5 linked")).toBeInTheDocument();
    });

    it("links the selection to a time series", async () => {
      const user = userEvent.setup();
      const nodes = five();
      renderInspector(nodes);

      await user.click(screen.getByRole("button", { name: "Link selected to time series…" }));
      await user.click(screen.getByTestId("inspector-timeseries-search"));

      for (const node of nodes) expect(node.attrs.coreTimeseriesExternalId).toBe("ts-1");
    });

    it("unlinks every selected shape in one undo step", async () => {
      const user = userEvent.setup();
      const nodes = five();
      const { ornateViewer } = renderInspector(nodes);

      await user.click(screen.getByRole("button", { name: "Unlink selected" }));

      for (const node of nodes) expect(node.attrs.coreAssetExternalId).toBeUndefined();
      expect(emitSaveEventOf(ornateViewer)).toHaveBeenCalledTimes(1);
      expect(emitSaveEventOf(ornateViewer)).toHaveBeenCalledWith({ history: "Unlink resource" });
      expect(screen.getByText("0 of 5 linked")).toBeInTheDocument();
      expect(screen.queryByRole("button", { name: "Unlink selected" })).not.toBeInTheDocument();
    });

    it("offers no unlink when none are linked", () => {
      renderInspector([drawnRect({ id: "n1" }), drawnRect({ id: "n2" })]);
      expect(screen.queryByRole("button", { name: "Unlink selected" })).not.toBeInTheDocument();
    });
  });

  describe("permissions", () => {
    it("shows what a viewer's shape is linked to, without actions", () => {
      renderInspector([linkedDrawing()], { blueprint: null });
      expect(screen.getByText("Linked to")).toBeInTheDocument();
      expect(screen.getByText("pump-101")).toBeInTheDocument();
      expect(screen.queryByRole("button", { name: "Change" })).not.toBeInTheDocument();
      expect(screen.queryByRole("button", { name: "Unlink" })).not.toBeInTheDocument();
      expect(screen.queryByRole("button", { name: /Link to/ })).not.toBeInTheDocument();
    });

    it("shows a viewer nothing for an unlinked shape", () => {
      renderInspector([drawnRect()], { blueprint: null });
      expect(screen.queryByRole("region", { name: "Link" })).not.toBeInTheDocument();
    });

    it("disables every action of a locked shape and says why", async () => {
      const user = userEvent.setup();
      const layer = new Konva.Layer();
      const node = linkedDrawing({ locked: true });
      layer.add(node);
      const { ornateViewer } = renderInspector([node], { layer });

      for (const name of ["Change", "Switch to time series", "Unlink"]) {
        expect(screen.getByRole("button", { name })).toBeDisabled();
      }
      expect(
        screen.getByRole("button", { name: "Unlink" }).closest("[data-disabled-reason]")
      ).toHaveAttribute("data-disabled-reason", LOCKED_REASON);
      await user.click(screen.getByRole("button", { name: "Unlink" }));
      expect(node.attrs.coreAssetExternalId).toBe("pump-101");
      expect(emitSaveEventOf(ornateViewer)).not.toHaveBeenCalled();
    });

    it("disables bulk actions while any selected shape is locked", () => {
      const layer = new Konva.Layer();
      const locked = drawnRect({
        id: "l1",
        locked: true,
        coreAssetExternalId: "a1",
        manualLink: "asset",
      });
      const free = drawnRect({ id: "l2" });
      layer.add(locked, free);
      renderInspector([locked, free], { layer });

      expect(screen.getByRole("button", { name: "Link selected to asset…" })).toBeDisabled();
      expect(screen.getByRole("button", { name: "Unlink selected" })).toBeDisabled();
    });

    it("enables the actions again when nothing is locked", () => {
      const layer = new Konva.Layer();
      const node = linkedDrawing();
      layer.add(node);
      renderInspector([node], { layer });
      expect(screen.getByRole("button", { name: "Unlink" })).toBeEnabled();
      const section = screen.getByRole("region", { name: "Link" });
      expect(section.querySelector("[data-disabled-reason]")).toBeNull();
    });

    it("lets a viewer open web links but not add, edit or remove them", async () => {
      const user = userEvent.setup();
      const openSpy = vi.spyOn(window, "open").mockImplementation(() => null);
      try {
        renderInspector([drawnRect({ links: [{ name: "Manual", url: "manual.example" }] })], {
          blueprint: null,
        });
        expect(screen.getByRole("region", { name: "Link" })).toBeInTheDocument();
        expect(screen.queryByRole("button", { name: "Add web link…" })).not.toBeInTheDocument();
        expect(screen.queryByRole("button", { name: "Edit link Manual" })).not.toBeInTheDocument();
        expect(
          screen.queryByRole("button", { name: "Remove link Manual" })
        ).not.toBeInTheDocument();
        await user.click(screen.getByRole("button", { name: "Manual" }));
        expect(openSpy).toHaveBeenCalledWith(
          "https://manual.example",
          "_blank",
          "noopener,noreferrer"
        );
      } finally {
        openSpy.mockRestore();
      }
    });

    it("disables the web link actions of a locked shape, but still opens its links", () => {
      const layer = new Konva.Layer();
      const node = drawnRect({ locked: true, links: [{ name: "A", url: "https://a.example" }] });
      layer.add(node);
      renderInspector([node], { layer });

      for (const name of ["Add web link…", "Edit link A", "Remove link A"]) {
        expect(screen.getByRole("button", { name })).toBeDisabled();
        expect(
          screen.getByRole("button", { name }).closest("[data-disabled-reason]")
        ).toHaveAttribute("data-disabled-reason", LOCKED_REASON);
      }
      expect(screen.getByRole("button", { name: "A" })).toBeEnabled();
    });
  });

  describe("web links", () => {
    it("adds a web link to the shape in one undo step", async () => {
      const user = userEvent.setup();
      const node = drawnRect();
      const { ornateViewer } = renderInspector([node]);

      await user.click(screen.getByRole("button", { name: "Add web link…" }));
      expect(screen.getByPlaceholderText("Name")).toHaveFocus();
      await user.type(screen.getByPlaceholderText("Name"), "Docs");
      await user.type(screen.getByPlaceholderText("URL"), "docs.example{Enter}");

      expect(node.attrs.links).toEqual([{ name: "Docs", url: "https://docs.example" }]);
      expect(emitSaveEventOf(ornateViewer)).toHaveBeenCalledTimes(1);
      expect(emitSaveEventOf(ornateViewer)).toHaveBeenCalledWith({ history: "Add link" });
      // Read back from the node: the new link is listed at once.
      expect(screen.getByRole("button", { name: "Docs" })).toBeInTheDocument();
    });

    it("edits and removes a link, one undo step each, and lists what the node holds", async () => {
      const user = userEvent.setup();
      const node = linkedDrawing({
        links: [
          { name: "A", url: "https://a.example" },
          { name: "B", url: "https://b.example" },
        ],
      });
      const { ornateViewer } = renderInspector([node]);

      await user.click(screen.getByRole("button", { name: "Edit link B" }));
      const url = screen.getByPlaceholderText("URL");
      expect(url).toHaveValue("https://b.example");
      await user.clear(url);
      await user.type(url, "b2.example");
      await user.click(screen.getByRole("button", { name: "Save link" }));
      expect(node.attrs.links).toEqual([
        { name: "A", url: "https://a.example" },
        { name: "B", url: "https://b2.example" },
      ]);
      expect(emitSaveEventOf(ornateViewer)).toHaveBeenLastCalledWith({ history: "Edit link" });

      await user.click(screen.getByRole("button", { name: "Remove link A" }));
      expect(node.attrs.links).toEqual([{ name: "B", url: "https://b2.example" }]);
      expect(emitSaveEventOf(ornateViewer)).toHaveBeenCalledTimes(2);
      expect(emitSaveEventOf(ornateViewer)).toHaveBeenLastCalledWith({ history: "Remove link" });
      expect(screen.queryByRole("button", { name: "A" })).not.toBeInTheDocument();

      // An undo rewrites the attr behind the panel's back; the next render reads it again.
      node.setAttr("links", [{ name: "C", url: "https://c.example" }]);
      await user.click(screen.getByRole("button", { name: "Add web link…" }));
      await user.click(screen.getByRole("button", { name: "Cancel" }));
      expect(screen.getByRole("button", { name: "C" })).toBeInTheDocument();
    });

    it("rejects an address that is not a web address, with the error text", async () => {
      const user = userEvent.setup();
      const node = drawnRect();
      renderInspector([node]);

      await user.click(screen.getByRole("button", { name: "Add web link…" }));
      expect(screen.getByRole("button", { name: "Add link" })).toBeDisabled();
      await user.type(screen.getByPlaceholderText("URL"), "javascript:alert(1){Enter}");
      expect(screen.getByRole("alert")).toHaveTextContent("Enter a web address like example.com");
      expect(screen.getByRole("button", { name: "Add link" })).toBeDisabled();
      expect(node.attrs.links).toBeUndefined();
    });

    it("Escape in the form closes only the form", async () => {
      const user = userEvent.setup();
      const { ornateViewer } = renderInspector([drawnRect()]);

      await user.click(screen.getByRole("button", { name: "Add web link…" }));
      expect(isTypingTarget(screen.getByPlaceholderText("URL"))).toBe(true);
      await user.keyboard("{Escape}");

      expect(screen.queryByPlaceholderText("URL")).not.toBeInTheDocument();
      expect(ornateViewer.current?.transformer.setSelectedNodes).not.toHaveBeenCalled();
    });
  });

  it("opens the linked resource in Search from the row's menu", async () => {
    const user = userEvent.setup();
    const openSpy = vi.spyOn(window, "open").mockImplementation(() => null);
    try {
      renderInspector([linkedDrawing({ coreAssetSpace: "asset-space" })]);
      await user.click(screen.getByRole("button", { name: "Open in Search" }));
      expect(openSpy).toHaveBeenCalledWith(
        expect.stringContaining("pump-101"),
        "_blank",
        "noopener,noreferrer"
      );
    } finally {
      openSpy.mockRestore();
    }
  });

  it("lays the actions out as one full-width column of the same buttons", () => {
    renderInspector([drawnRect()]);
    const actions = ["Link to asset…", "Link to time series…", "Add web link…"].map((name) =>
      screen.getByRole("button", { name })
    );
    for (const button of actions) {
      expect(button.className).toBe(actions[0].className);
      expect(button).toHaveClass("w-full", "text-left");
      // The tooltip box is there with or without a reason, so the column never changes shape.
      expect(button.parentElement).toHaveClass("block", "w-full");
    }
  });

  it("heads Link and Attached to with the same heading as Rules", () => {
    renderInspector([linkedDrawing()]);
    const headingOf = (text: string) =>
      screen.getByText(text).closest("[data-cogs-stub='Overline']") as HTMLElement;
    expect(headingOf("Link")).toBeInTheDocument();
    expect(headingOf("Attached to")).toBeInTheDocument();
    expect(headingOf("Rules")).toBeInTheDocument();
  });

  it("gives a sheet its file and web links, but no asset or time series link", async () => {
    renderInspector([
      mockShapeNode({ id: "doc", type: "FILE_URL", fileReference: { externalId: "f" } }),
    ]);
    await screen.findByText("Back to navigation");
    const section = screen.getByRole("region", { name: "Link" });
    expect(section.querySelector("[data-link-kind='file']")).toHaveTextContent("Sheet file");
    expect(screen.getByRole("button", { name: "Open in Search" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Add web link…" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /^Link to/ })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Unlink" })).not.toBeInTheDocument();
  });
});
