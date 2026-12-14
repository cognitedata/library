import {
  TIME_SERIES_LABEL_INLINE,
  TIME_SERIES_LABEL_TITLE,
} from "@/Blueprint/consts/timeSeriesLabel";
import {
  BlueprintContext,
  blueprintContextDefaultValue,
} from "@/Blueprint/providers/BlueprintContextProvider";
import { activeBlueprintAnnotationLabelsAtom, activeBlueprintAtom } from "@/Blueprint/state";
import type { CogniteOrnate, OrnateFileAnnotation } from "@/ornate";
import { makeBlueprintDefinition, makeCanvasShape } from "@/test-utils/factories";
import { createMockCogniteClient } from "@/test-utils/mockClient";
import { renderWithProviders, screen } from "@/test-utils/renderWithProviders";
import { waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { Shape, ShapeConfig } from "konva/lib/Shape";
import type { MutableRefObject } from "react";
import { RecoilRoot } from "recoil";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { Selector } from "./Selector";

function makeShape(attrs: Record<string, unknown>) {
  return {
    attrs,
    getClassName: () => "Rect",
    id: () => attrs.id,
  };
}

function renderSelector(options?: {
  shapes?: ReturnType<typeof makeShape>[];
  blueprintShapes?: ReturnType<typeof makeCanvasShape>[];
  annotationLabels?: OrnateFileAnnotation[];
  onOpenPopulateTimeSeries?: () => void;
  onOpenPopulateDocuments?: () => void;
}) {
  const onShapeClicked = vi.fn();
  const onExistingAssetClicked = vi.fn();
  const onExistingFileClicked = vi.fn();
  const onOpenPopulateTimeSeries = options?.onOpenPopulateTimeSeries;
  const onOpenPopulateDocuments = options?.onOpenPopulateDocuments;

  const ornateViewer = {
    current: {
      export: () => [],
      getNodeById: vi.fn(() => ({ id: () => "asset-1" })),
      transformer: { setSelectedNodes: vi.fn() },
    } as unknown as CogniteOrnate,
  } as MutableRefObject<CogniteOrnate | undefined>;

  const blueprint = makeBlueprintDefinition({
    ornateShapes: options?.blueprintShapes ?? [],
  });

  const shapes: Shape<ShapeConfig>[] =
    (options?.shapes as Shape<ShapeConfig>[] | undefined) ??
    ([
      makeShape({
        id: "asset-1",
        type: "RECT",
        coreAssetExternalId: "pump-a",
        coreAssetName: "Pump A",
      }),
      makeShape({
        id: "ts-1",
        type: "RECT",
        coreTimeseriesExternalId: "ti-100",
        coreTimeseriesName: "TI-100",
      }),
      makeShape({ id: "plain-1", type: "RECT" }),
    ] as unknown as Shape<ShapeConfig>[]);

  return {
    onShapeClicked,
    onExistingAssetClicked,
    onExistingFileClicked,
    onOpenPopulateTimeSeries,
    onOpenPopulateDocuments,
    ...renderWithProviders(
      <RecoilRoot
        initializeState={({ set }) => {
          set(activeBlueprintAtom, blueprint);
          set(activeBlueprintAnnotationLabelsAtom, options?.annotationLabels ?? []);
        }}
      >
        <BlueprintContext.Provider value={{ ...blueprintContextDefaultValue, ornateViewer }}>
          <Selector
            shapes={shapes}
            onShapeClicked={onShapeClicked}
            onExistingAssetClicked={onExistingAssetClicked}
            onExistingFileClicked={onExistingFileClicked}
            onOpenPopulateTimeSeries={onOpenPopulateTimeSeries}
            onOpenPopulateDocuments={onOpenPopulateDocuments}
          />
        </BlueprintContext.Provider>
      </RecoilRoot>,
      { mockClient: createMockCogniteClient({ project: "p" }) }
    ),
  };
}

describe("Selector", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("shows empty document state when no files on canvas", async () => {
    renderSelector();
    await userEvent.click(screen.getByRole("button", { name: /documents/i }));
    await waitFor(() => {
      expect(screen.getByText("No documents in blueprint")).toBeInTheDocument();
    });
  });

  it("lists blueprint documents and dedupes page suffix", async () => {
    renderSelector({
      blueprintShapes: [
        makeCanvasShape({
          attrs: {
            id: "file-1",
            type: "FILE_URL",
            fileName: "Manual.pdf",
            fileReference: { externalId: "doc-1", id: 1 },
            PDFCurrentPage: 1,
          },
        }),
        makeCanvasShape({
          attrs: {
            id: "file-2",
            type: "FILE_URL",
            fileName: "Manual.pdf",
            fileReference: { externalId: "doc-1", id: 1 },
            pageNumber: 2,
          },
        }),
      ],
    });
    await userEvent.click(screen.getByRole("button", { name: /documents/i }));
    await waitFor(() => {
      expect(screen.getAllByText(/Manual\.pdf/).length).toBeGreaterThan(0);
    });
    expect(screen.getByText(/Page 2/)).toBeInTheDocument();
  });

  it("renders interleaved documents grouped by first appearance with pages sorted in the DOM", async () => {
    const specs = [
      { doc: "A", page: 2 },
      { doc: "B", page: 1 },
      { doc: "A", page: 1 },
      { doc: "B", page: 3 },
      { doc: "A", page: 3 },
    ];
    renderSelector({
      blueprintShapes: specs.map(({ doc, page }, index) =>
        makeCanvasShape({
          attrs: {
            id: `shape-${index}`,
            type: "FILE_URL",
            fileName: `${doc}.pdf`,
            fileReference: { externalId: `doc-${doc}`, id: doc === "A" ? 10 : 20 },
            pageNumber: page,
          },
        })
      ),
    });
    await userEvent.click(screen.getByRole("button", { name: /documents/i }));
    await waitFor(() => {
      const labels = screen
        .getAllByTitle(/[AB]\.pdf · Page \d/)
        .map((el) => el.getAttribute("title"));
      expect(labels).toEqual([
        "A.pdf · Page 1",
        "A.pdf · Page 2",
        "A.pdf · Page 3",
        "B.pdf · Page 1",
        "B.pdf · Page 3",
      ]);
    });
  });

  it("shows the document rows once the Documents section opens", async () => {
    const { container } = renderSelector({
      blueprintShapes: [
        makeCanvasShape({
          attrs: {
            id: "file-1",
            type: "FILE_URL",
            fileName: "Doc.pdf",
            fileReference: { externalId: "doc-1", id: 1 },
          },
        }),
      ],
    });
    await userEvent.click(screen.getByRole("button", { name: /documents/i }));
    // The document rows mount two animation frames after the section opens; wait for them rather
    // than reading the DOM right after the click.
    await waitFor(
      () => expect(container.querySelector('[data-cogs-stub="Icon"]')).toBeInTheDocument(),
      { timeout: 5000 }
    );
    expect(await screen.findByText("Doc.pdf", undefined, { timeout: 5000 })).toBeInTheDocument();
  });

  it("lists asset-linked shapes and handles click", async () => {
    const { onShapeClicked } = renderSelector();
    await userEvent.click(screen.getByRole("button", { name: /assets/i }));
    expect(screen.getByText("Pump A")).toBeInTheDocument();
    await userEvent.click(screen.getByText("Pump A"));
    expect(onShapeClicked).toHaveBeenCalledWith("asset-1");
  });

  it("lists each asset-linked shape on its own row", async () => {
    renderSelector({
      shapes: [
        makeShape({
          id: "asset-1",
          type: "RECT",
          coreAssetExternalId: "pump-a",
          coreAssetName: "Pump A",
        }),
        makeShape({
          id: "asset-2",
          type: "RECT",
          coreAssetExternalId: "pump-b",
          coreAssetName: "Pump B",
        }),
      ] as never,
    });
    await userEvent.click(screen.getByRole("button", { name: /assets/i }));
    expect(screen.getByText("Pump A")).toBeInTheDocument();
    expect(screen.getByText("Pump B")).toBeInTheDocument();
    expect(screen.getAllByText("Pump A").length).toBe(1);
    expect(screen.getAllByText("Pump B").length).toBe(1);
  });

  it("lists timeseries shapes and disables add when no asset shapes", async () => {
    const onOpenPopulateTimeSeries = vi.fn();
    renderSelector({
      shapes: [
        makeShape({
          id: "ts-only",
          type: "RECT",
          coreTimeseriesExternalId: "ti-1",
          coreTimeseriesName: "TI Only",
        }),
      ] as never,
      onOpenPopulateTimeSeries,
    });
    const triggers = screen.getAllByRole("button", {
      name: new RegExp(TIME_SERIES_LABEL_TITLE, "i"),
    });
    await userEvent.click(triggers[0]!);
    expect(screen.getByText("TI Only")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: `Add ${TIME_SERIES_LABEL_INLINE}` })).toBeDisabled();
  });

  it("lists a shape linked to a time series under Shapes, not under time series", async () => {
    renderSelector({
      shapes: [
        makeShape({
          id: "linked-rect",
          type: "RECT",
          userGenerated: true,
          coreTimeseriesExternalId: "ti-9",
          coreTimeseriesName: "TI Linked",
          manualLink: "timeseries",
        }),
        makeShape({
          id: "chip",
          type: "RECT",
          coreTimeseriesExternalId: "ti-1",
          coreTimeseriesName: "TI Chip",
        }),
      ] as never,
    });
    const triggers = screen.getAllByRole("button", {
      name: new RegExp(TIME_SERIES_LABEL_TITLE, "i"),
    });
    await userEvent.click(triggers[0]!);
    expect(screen.getByText("TI Chip")).toBeInTheDocument();
    expect(screen.queryByText("TI Linked")).not.toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: /^shapes$/i }));
    expect(screen.getByText("Rectangle")).toBeInTheDocument();
  });

  it("enables add time series when asset shapes exist", async () => {
    const onOpenPopulateTimeSeries = vi.fn();
    renderSelector({ onOpenPopulateTimeSeries });
    const triggers = screen.getAllByRole("button", {
      name: new RegExp(TIME_SERIES_LABEL_TITLE, "i"),
    });
    await userEvent.click(triggers[0]!);
    const addBtn = screen.getByRole("button", { name: `Add ${TIME_SERIES_LABEL_INLINE}` });
    expect(addBtn).toBeEnabled();
    await userEvent.click(addBtn);
    expect(onOpenPopulateTimeSeries).toHaveBeenCalled();
  });

  it("shows other shapes section for unlinked shapes", async () => {
    renderSelector();
    await userEvent.click(screen.getByRole("button", { name: /^shapes$/i }));
    expect(screen.getByText("Rectangle")).toBeInTheDocument();
  });

  it("opens populate documents modal when add documents is clicked", async () => {
    const onOpenPopulateDocuments = vi.fn();
    renderSelector({ onOpenPopulateDocuments });
    await userEvent.click(screen.getByRole("button", { name: "Add documents" }));
    expect(onOpenPopulateDocuments).toHaveBeenCalled();
  });

  it("shows empty assets section when no asset-linked shapes exist", async () => {
    renderSelector({
      shapes: [makeShape({ id: "plain-1", type: "RECT" })] as never,
    });
    await userEvent.click(screen.getByRole("button", { name: /assets/i }));
    expect(screen.queryByText("Pump A")).not.toBeInTheDocument();
  });

  it("shows empty timeseries section when no timeseries shapes exist", async () => {
    renderSelector({
      shapes: [makeShape({ id: "plain-1", type: "RECT" })] as never,
    });
    const triggers = screen.getAllByRole("button", {
      name: new RegExp(TIME_SERIES_LABEL_TITLE, "i"),
    });
    await userEvent.click(triggers[0]!);
    expect(screen.queryByText("TI Only")).not.toBeInTheDocument();
  });

  it("shows empty shapes section when only linked shapes exist", async () => {
    renderSelector({
      shapes: [
        makeShape({
          id: "asset-1",
          type: "RECT",
          coreAssetExternalId: "pump-a",
          coreAssetName: "Pump A",
        }),
      ] as never,
    });
    const shapeTriggers = screen
      .getAllByRole("button")
      .filter((btn) => btn.textContent === "Shapes");
    await userEvent.click(shapeTriggers[0]!);
    expect(screen.queryByText("Rectangle")).not.toBeInTheDocument();
  });
});
